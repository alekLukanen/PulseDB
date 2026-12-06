//! One-shot inserts, `insert into deploy.<name> [(cols)] values ...`, end-to-end through
//! `pulse_client`.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::Int64Type;

use common::functions::record_schema;
use common::*;
use pulse::pulse_client::{ClientError, ResultStream, SqlResult};
use pulse::pulse_db::catalog::TaskState;
use pulse::pulse_db::input::InputRouter;

async fn sql_error(harness: &Harness, sql: &str) -> String {
    match harness.try_sql(sql).await {
        Err(ClientError::Sql(message)) => message,
        other => panic!("{sql}: expected an sql error, got {other:?}"),
    }
}

/// Waits until the single task of `deployment` is running and has an input queue.
async fn wait_for_input(db: &TestDb, deployment: &str) -> Arc<InputRouter> {
    let input = db
        .scheduler
        .deployment_input(deployment)
        .expect("deployment input");
    wait_until(
        || {
            input.running_tasks() == 1
                && db
                    .scheduler
                    .deployment(deployment)
                    .is_some_and(|d| d.tasks.iter().all(|t| t.state == TaskState::Running))
        },
        TIMEOUT,
    )
    .await;
    input
}

async fn next(stream: &mut ResultStream) -> Option<SqlResult> {
    tokio::time::timeout(TIMEOUT, stream.message())
        .await
        .expect("result within timeout")
        .expect("result")
}

#[tokio::test]
async fn inserted_values_show_up_in_a_live_tail_of_echo() {
    let harness = Harness::start(1).await;
    harness.sql("deploy echo() as e").await;
    wait_for_input(&harness.db, "e").await;

    let mut tail = harness
        .client
        .execute("select id, msg from deploy.e")
        .await
        .expect("execute tail");
    match next(&mut tail).await {
        Some(SqlResult::Schema(schema)) => assert_eq!(schema.fields(), record_schema().fields()),
        other => panic!("expected a schema, got {other:?}"),
    }

    let results = harness
        .sql("insert into deploy.e (msg, id) values ('a', 1), ('b', 2); insert into deploy.e values (3, null)")
        .await;
    assert_eq!(
        results
            .iter()
            .map(|r| match r {
                SqlResult::Status(s) => s.clone(),
                other => panic!("expected a status, got {other:?}"),
            })
            .collect::<Vec<_>>(),
        vec![
            "inserted 2 row(s) into deploy.e".to_string(),
            "inserted 1 row(s) into deploy.e".to_string()
        ]
    );

    let mut rows: Vec<(i64, Option<String>)> = Vec::new();
    while rows.len() < 3 {
        let batch: RecordBatch = match next(&mut tail).await {
            Some(SqlResult::Batch(b)) => b,
            other => panic!("expected a batch, got {other:?}"),
        };
        let ids = batch.column(0).as_primitive::<Int64Type>();
        let msgs = batch.column(1).as_string::<i32>();
        for i in 0..batch.num_rows() {
            let msg = (!msgs.is_null(i)).then(|| msgs.value(i).to_string());
            rows.push((ids.value(i), msg));
        }
    }
    assert_eq!(
        rows,
        vec![
            (1, Some("a".to_string())),
            (2, Some("b".to_string())),
            (3, None)
        ]
    );
    drop(tail);
    harness.shutdown().await;
}

#[tokio::test]
async fn inserting_into_a_function_without_input_schema_errors() {
    let harness = Harness::start(1).await;
    harness.sql("deploy counter(1) as c").await;
    let message = sql_error(&harness, "insert into deploy.c values (1)").await;
    assert!(message.contains("no input schema"), "{message}");
    harness.shutdown().await;
}

#[tokio::test]
async fn inserting_into_an_unknown_deployment_errors() {
    let harness = Harness::start(1).await;
    let message = sql_error(&harness, "insert into deploy.nope values (1, 'a')").await;
    assert!(message.contains("nope not found"), "{message}");
    harness.shutdown().await;
}

#[tokio::test]
async fn inserting_without_a_running_task_fails_immediately() {
    let harness = Harness::start_with(HarnessConfig {
        max_tasks: 1,
        ..HarnessConfig::default()
    })
    .await;
    // `idle` takes the worker's only slot, so the echo task stays pending.
    harness.sql("deploy idle('1 minute') as busy").await;
    wait_until(
        || {
            harness
                .db
                .scheduler
                .deployment("busy")
                .is_some_and(|d| d.tasks[0].state == TaskState::Running)
        },
        TIMEOUT,
    )
    .await;
    harness.sql("deploy echo() as e").await;

    let started = Instant::now();
    let message = sql_error(&harness, "insert into deploy.e values (1, 'a')").await;
    assert!(message.contains("no running tasks"), "{message}");
    // Far below the default 30s insert timeout.
    assert!(started.elapsed() < Duration::from_secs(5));
    harness.shutdown().await;
}

#[tokio::test]
async fn inserting_into_a_task_that_never_reads_times_out() {
    let harness = Harness::start_with(HarnessConfig {
        task_input_buffer_batches: 1,
        insert_timeout_ms: 300,
        ..HarnessConfig::default()
    })
    .await;
    harness.sql("deploy never_reads() as n").await;
    wait_for_input(&harness.db, "n").await;

    // The gRPC stream and the worker buffer some batches before the one-batch queue stays
    // full, so insert ~16 KiB batches until one waits for space and times out.
    let values = (0..1000)
        .map(|i| format!("({i}, 'message number {i}')"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("insert into deploy.n values {values}");
    let mut timed_out = None;
    for _ in 0..2000 {
        let started = Instant::now();
        match harness.try_sql(&sql).await {
            Ok(_) => {}
            Err(ClientError::Sql(message)) => {
                timed_out = Some((message, started.elapsed()));
                break;
            }
            Err(e) => panic!("insert failed: {e}"),
        }
    }
    let (message, elapsed) = timed_out.expect("an insert into a task that never reads times out");
    assert!(message.contains("timed out"), "{message}");
    assert!(elapsed >= Duration::from_millis(300), "{elapsed:?}");
    assert!(elapsed < Duration::from_secs(5), "{elapsed:?}");
    harness.shutdown().await;
}

#[tokio::test]
async fn type_mismatches_and_bad_columns_error() {
    let harness = Harness::start(1).await;
    harness.sql("deploy echo() as e").await;
    wait_for_input(&harness.db, "e").await;

    let message = sql_error(&harness, "insert into deploy.e values ('one', 'a')").await;
    assert!(message.contains("column id has type Int64"), "{message}");
    let message = sql_error(&harness, "insert into deploy.e (id, msg) values (1, 2)").await;
    assert!(message.contains("column msg has type Utf8"), "{message}");
    let message = sql_error(&harness, "insert into deploy.e (id, other) values (1, 'a')").await;
    assert!(
        message.contains("column other is not in the input schema"),
        "{message}"
    );
    let message = sql_error(&harness, "insert into deploy.e values (1)").await;
    assert!(message.contains("has 1 value(s), expected 2"), "{message}");
    harness.shutdown().await;
}

#[tokio::test]
async fn insert_select_is_not_supported_yet() {
    let harness = Harness::start(1).await;
    harness.sql("deploy echo() as e").await;
    let message = sql_error(
        &harness,
        "insert into deploy.e select id, msg from deploy.x",
    )
    .await;
    assert!(
        message.contains("insert from select ... from deploy.x is not supported yet"),
        "{message}"
    );
    harness.shutdown().await;
}
