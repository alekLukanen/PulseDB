//! Streaming inserts, `insert into deploy.<name> [(cols)] select ... from deploy.<x>` and
//! `... from batch(deploy.<x>, n, 'interval')`, end-to-end through `pulse_client`.

mod common;

use std::sync::Arc;

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::Int64Type;

use common::functions::{record_schema, Counter, Echo};
use common::*;
use pulse::pulse_client::{ClientError, ResultStream, SqlResult};
use pulse::pulse_db::catalog::TaskState;

async fn sql_error(harness: &Harness, sql: &str) -> String {
    match harness.try_sql(sql).await {
        Err(ClientError::Sql(message)) => message,
        other => panic!("{sql}: expected an sql error, got {other:?}"),
    }
}

/// The single status of `sql`'s result.
async fn status(harness: &Harness, sql: &str) -> String {
    let results = harness.sql(sql).await;
    match results.as_slice() {
        [SqlResult::Status(status)] => status.clone(),
        other => panic!("{sql}: expected a status, got {other:?}"),
    }
}

/// `(id, kind, state, target, sql)` of every row of `show queries`.
async fn queries(harness: &Harness) -> Vec<(String, String, String, String, String)> {
    let results = harness.sql("show queries").await;
    let batch = match results.as_slice() {
        [SqlResult::Schema(_)] => return Vec::new(),
        [SqlResult::Schema(_), SqlResult::Batch(batch)] => batch.clone(),
        other => panic!("show queries: unexpected result {other:?}"),
    };
    let col = |i: usize, row: usize| batch.column(i).as_string::<i32>().value(row).to_string();
    (0..batch.num_rows())
        .map(|r| (col(0, r), col(1, r), col(2, r), col(3, r), col(4, r)))
        .collect()
}

/// The state of query `id` in `show queries`.
async fn query_state(harness: &Harness, id: &str) -> Option<String> {
    queries(harness)
        .await
        .into_iter()
        .find(|q| q.0 == id)
        .map(|q| q.2)
}

/// Waits until every task of `deployment` runs and its input queues exist.
async fn wait_for_input(harness: &Harness, deployment: &str) {
    let input = harness
        .db
        .scheduler
        .deployment_input(deployment)
        .expect("deployment input");
    wait_until(
        || {
            input.running_tasks() == 1
                && harness
                    .db
                    .scheduler
                    .deployment(deployment)
                    .is_some_and(|d| d.tasks.iter().all(|t| t.state == TaskState::Running))
        },
        TIMEOUT,
    )
    .await;
}

/// Opens a live tail of `select id from deploy.<deployment>` and reads its schema.
async fn tail(harness: &Harness, deployment: &str) -> ResultStream {
    let mut tail = harness
        .client
        .execute(&format!("select id, msg from deploy.{deployment}"))
        .await
        .expect("execute tail");
    match next(&mut tail).await {
        Some(SqlResult::Schema(schema)) => assert_eq!(schema.fields(), record_schema().fields()),
        other => panic!("expected a schema, got {other:?}"),
    }
    tail
}

async fn next(stream: &mut ResultStream) -> Option<SqlResult> {
    tokio::time::timeout(TIMEOUT, stream.message())
        .await
        .expect("result within timeout")
        .expect("result")
}

/// Reads batches from `tail` until at least `rows` rows arrived.
async fn read_rows(tail: &mut ResultStream, rows: usize) -> Vec<RecordBatch> {
    let mut batches = Vec::new();
    let mut count = 0;
    while count < rows {
        match next(tail).await {
            Some(SqlResult::Batch(batch)) => {
                count += batch.num_rows();
                batches.push(batch);
            }
            other => panic!("expected a batch, got {other:?}"),
        }
    }
    batches
}

fn ids(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect()
}

/// The query id at the end of a `... (streaming query <id>)` status.
fn query_id(status: &str) -> String {
    status
        .rsplit(' ')
        .next()
        .unwrap()
        .trim_end_matches(')')
        .to_string()
}

#[tokio::test]
async fn streaming_insert_passes_counter_rows_through_echo() {
    let harness = Harness::start(1).await;
    harness
        .sql("deploy counter(100) as c; deploy echo() as e")
        .await;
    wait_for_input(&harness, "e").await;
    let mut tail = tail(&harness, "e").await;

    let sql = "insert into deploy.e (id) select n from deploy.c where n >= 0";
    let registered = status(&harness, sql).await;
    assert!(
        registered.starts_with("streaming insert into deploy.e registered"),
        "{registered}"
    );
    let id = query_id(&registered);
    assert_eq!(
        queries(&harness).await,
        vec![(
            id.clone(),
            "streaming_insert".to_string(),
            "running".to_string(),
            "deploy.e".to_string(),
            sql.to_string()
        )]
    );
    let query = harness.db.catalog.query(&id).unwrap().expect("in catalog");
    assert_eq!(
        query.sources,
        vec![pulse::pulse_db::catalog::QueryEndpoint::Deployment(
            "c".into()
        )]
    );

    // The counter's rows show up in a live tail of echo, in order and with null `msg`.
    let batches = read_rows(&mut tail, 10).await;
    let ids = ids(&batches);
    assert!(ids.windows(2).all(|w| w[1] == w[0] + 1), "{ids:?}");
    assert!(batches
        .iter()
        .all(|b| b.column(1).null_count() == b.num_rows()));

    // `drop query` stops it; both deployments stay.
    assert_eq!(
        status(&harness, &format!("drop query {id}")).await,
        format!("dropped streaming query {id}")
    );
    assert!(queries(&harness).await.is_empty());
    assert!(harness.db.scheduler.deployment("c").is_some());
    assert!(harness.db.scheduler.deployment("e").is_some());
    drop(tail);
    harness.shutdown().await;
}

#[tokio::test]
async fn streaming_insert_from_batch_delivers_windows() {
    let harness = Harness::start(1).await;
    harness
        .sql("deploy counter(200) as c; deploy echo() as e")
        .await;
    wait_for_input(&harness, "e").await;
    let mut tail = tail(&harness, "e").await;

    status(
        &harness,
        "insert into deploy.e select n as id, 'w' as msg from batch(deploy.c, 5, '1 second')",
    )
    .await;
    let batches = read_rows(&mut tail, 20).await;
    // Each window is one insert, so echo emits it as one batch of up to 5 rows.
    assert!(
        batches.iter().all(|b| (1..=5).contains(&b.num_rows())),
        "{:?}",
        batches.iter().map(|b| b.num_rows()).collect::<Vec<_>>()
    );
    assert!(batches.iter().any(|b| b.num_rows() == 5));
    let ids = ids(&batches);
    assert!(ids.windows(2).all(|w| w[1] == w[0] + 1), "{ids:?}");
    for batch in &batches {
        let msgs = batch.column(1).as_string::<i32>();
        assert!((0..batch.num_rows()).all(|i| msgs.value(i) == "w"));
    }
    drop(tail);
    harness.shutdown().await;
}

#[tokio::test]
async fn dropping_either_deployment_stops_the_query() {
    let harness = Harness::start(1).await;
    harness
        .sql("deploy counter(100) as c; deploy echo() as e")
        .await;
    wait_for_input(&harness, "e").await;

    // Dropping the source.
    let id = query_id(&status(&harness, "insert into deploy.e (id) select n from deploy.c").await);
    assert_eq!(query_state(&harness, &id).await.as_deref(), Some("running"));
    harness.sql("drop deploy c").await;
    assert!(queries(&harness).await.is_empty());
    assert!(harness.db.catalog.query(&id).unwrap().is_none());
    assert!(harness.db.scheduler.deployment("e").is_some());

    // Dropping the target.
    harness.sql("deploy counter(100) as c2").await;
    let id = query_id(
        &status(
            &harness,
            "insert into deploy.e (id) select n from batch(deploy.c2, 10, '100 milliseconds')",
        )
        .await,
    );
    assert_eq!(query_state(&harness, &id).await.as_deref(), Some("running"));
    harness.sql("drop deploy e").await;
    assert!(queries(&harness).await.is_empty());
    assert!(harness.db.catalog.query(&id).unwrap().is_none());
    assert!(harness.db.scheduler.deployment("c2").is_some());
    harness.shutdown().await;
}

#[tokio::test]
async fn streaming_insert_pauses_while_the_target_has_no_running_task() {
    // No harness workers: the counter and echo run on separate workers, so echo's worker can
    // go away while the counter keeps running.
    let harness = Harness::start(0).await;
    let source = TestWorker::start(&harness.db.url, "source", vec![Arc::new(Counter)], 1000);
    let sink = TestWorker::start(&harness.db.url, "sink", vec![Arc::new(Echo)], 1000);
    wait_for_worker(&harness.db.registry, "source").await;
    wait_for_worker(&harness.db.registry, "sink").await;
    harness
        .sql("deploy counter(100) as c; deploy echo() as e")
        .await;
    wait_for_input(&harness, "e").await;

    let mut first = tail(&harness, "e").await;
    let id = query_id(&status(&harness, "insert into deploy.e (id) select n from deploy.c").await);
    read_rows(&mut first, 3).await;
    drop(first);

    // Echo's worker stops: the query pauses instead of failing.
    sink.stop().await;
    wait_until_async(
        || async { query_state(&harness, &id).await.as_deref() == Some("paused") },
        TIMEOUT,
    )
    .await;

    // A new worker runs echo again: the query resumes and rows flow.
    let sink = TestWorker::start(&harness.db.url, "sink-2", vec![Arc::new(Echo)], 1000);
    wait_for_input(&harness, "e").await;
    let mut second = tail(&harness, "e").await;
    let batches = read_rows(&mut second, 5).await;
    let ids = ids(&batches);
    assert!(ids.windows(2).all(|w| w[1] > w[0]), "{ids:?}");
    assert_eq!(query_state(&harness, &id).await.as_deref(), Some("running"));
    drop(second);

    sink.stop().await;
    source.stop().await;
    harness.shutdown().await;
}

#[tokio::test]
async fn schema_mismatches_and_bad_sources_are_rejected_when_created() {
    let harness = Harness::start(1).await;
    harness
        .sql("deploy counter(100) as c; deploy echo() as e")
        .await;
    harness
        .sql("create table t as (select n from batch(deploy.c, 10, '1 second'))")
        .await;
    let registered = queries(&harness).await.len();

    for (sql, expected) in [
        (
            "insert into deploy.e select n from deploy.c",
            "column n is not in the input schema of deployment e",
        ),
        (
            "insert into deploy.e (msg) select n from deploy.c",
            "column msg of deployment e has type Utf8, but the query outputs Int64",
        ),
        (
            "insert into deploy.e (id, msg) select n from deploy.c",
            "the query has 1 output column(s), but 2 column(s) are listed",
        ),
        (
            "insert into deploy.c select n from deploy.c",
            "no input schema",
        ),
        (
            "insert into deploy.nope (id) select n from deploy.c",
            "nope not found",
        ),
        (
            "insert into deploy.e (id) select n from nope",
            "unknown source: nope",
        ),
        (
            "insert into deploy.e (id) select n from read_files('x.json')",
            "requires a deploy.<name>, streaming table or batch(...) source",
        ),
        (
            "insert into deploy.e (id) select n from deploy.missing",
            "deploy.missing",
        ),
    ] {
        let message = sql_error(&harness, sql).await;
        assert!(message.contains(expected), "{sql}: {message}");
    }
    assert_eq!(queries(&harness).await.len(), registered);
    harness.shutdown().await;
}

#[tokio::test]
async fn streaming_inserts_that_close_a_loop_are_rejected() {
    let harness = Harness::start(1).await;
    harness.sql("deploy echo() as x; deploy echo() as y").await;

    // x into x.
    let message = sql_error(&harness, "insert into deploy.x select * from deploy.x").await;
    assert!(
        message.contains("would create a loop: deploy.x -> deploy.x"),
        "{message}"
    );
    assert!(queries(&harness).await.is_empty());

    // x into y, then y into x.
    status(&harness, "insert into deploy.y select * from deploy.x").await;
    let message = sql_error(
        &harness,
        "insert into deploy.x select * from batch(deploy.y, 10, '1 second')",
    )
    .await;
    assert!(
        message.contains("would create a loop: deploy.y -> deploy.x -> deploy.y"),
        "{message}"
    );
    let registered = queries(&harness).await;
    assert_eq!(registered.len(), 1);
    assert_eq!(registered[0].3, "deploy.y");
    harness.shutdown().await;
}
