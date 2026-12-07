//! Streaming tables as stream sources (table followers): `create table ... as (select ... from
//! batch(<table>, n, 'interval'))` and `insert into deploy.<name> select ... from <table>`,
//! end-to-end through `pulse_client`.

mod common;

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{AsArray, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};

use common::*;
use pulse::pulse_client::{ClientError, ResultStream, SqlResult};
use pulse::pulse_db::catalog::TaskState;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

/// Creates the streaming table `src` (with one Int64 column `id`) directly in storage.
fn create_source(harness: &Harness) {
    harness
        .db
        .storage
        .create_table("src", schema(), true)
        .unwrap();
}

/// Commits `ids` to `src` as one commit.
async fn commit(harness: &Harness, ids: &[i64]) {
    let batch =
        RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(ids.to_vec()))]).unwrap();
    harness.db.storage.commit("src", &[batch]).await.unwrap();
}

async fn sql_error(harness: &Harness, sql: &str) -> String {
    match harness.try_sql(sql).await {
        Err(ClientError::Sql(message)) => message,
        other => panic!("{sql}: expected an sql error, got {other:?}"),
    }
}

/// The query id at the end of a `... (streaming query <id>)` status.
async fn start_query(harness: &Harness, sql: &str) -> String {
    let results = harness.sql(sql).await;
    let [SqlResult::Status(status)] = results.as_slice() else {
        panic!("{sql}: expected a status, got {results:?}");
    };
    status
        .rsplit_once("streaming query ")
        .and_then(|(_, rest)| rest.strip_suffix(')'))
        .unwrap_or_else(|| panic!("no query id in {status}"))
        .to_string()
}

/// The `id`s of every row of `select id from <table>`, in commit order.
async fn table_ids(harness: &Harness, table: &str) -> Vec<i64> {
    harness
        .sql(&format!("select id from {table}"))
        .await
        .iter()
        .filter_map(|r| match r {
            SqlResult::Batch(batch) => Some(batch.clone()),
            _ => None,
        })
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect()
}

async fn wait_for_ids(harness: &Harness, table: &str, expected: &[i64]) {
    wait_until_async(
        || async { table_ids(harness, table).await.len() >= expected.len() },
        TIMEOUT,
    )
    .await;
    assert_eq!(table_ids(harness, table).await, expected);
}

/// The saved cursor of query `id` for table `src`.
fn cursor(harness: &Harness, id: &str) -> Option<u64> {
    harness
        .db
        .catalog
        .query(id)
        .unwrap()
        .and_then(|q| q.cursors.get("src").copied())
}

async fn wait_for_cursor(harness: &Harness, id: &str, expected: u64) {
    wait_until(|| cursor(harness, id) == Some(expected), TIMEOUT).await;
}

#[tokio::test]
async fn a_follower_backfills_then_follows_new_commits_and_saves_its_cursor() {
    let harness = Harness::start(1).await;
    create_source(&harness);
    commit(&harness, &[1, 2]).await;
    commit(&harness, &[3]).await;

    let id = start_query(
        &harness,
        "create table dst as (select id from batch(src, 100, '50 milliseconds'))",
    )
    .await;
    let query = harness.db.catalog.query(&id).unwrap().unwrap();
    assert_eq!(query.sources.len(), 1);
    assert_eq!(query.sources[0].to_string(), "src");

    // The backfill arrives in commit order, then the cursor covers both commits.
    wait_for_ids(&harness, "dst", &[1, 2, 3]).await;
    wait_for_cursor(&harness, &id, 2).await;

    // New commits are followed as they land, and the cursor advances.
    commit(&harness, &[4]).await;
    wait_for_ids(&harness, "dst", &[1, 2, 3, 4]).await;
    wait_for_cursor(&harness, &id, 3).await;
    commit(&harness, &[5, 6]).await;
    wait_for_ids(&harness, "dst", &[1, 2, 3, 4, 5, 6]).await;
    wait_for_cursor(&harness, &id, 4).await;

    harness.shutdown().await;
}

#[tokio::test]
async fn a_commit_ts_filter_on_query_start_ts_delivers_only_new_rows() {
    let harness = Harness::start(1).await;
    create_source(&harness);
    commit(&harness, &[1, 2]).await;
    // Commit timestamps never decrease: let the clock move past the backfill's commits.
    tokio::time::sleep(Duration::from_millis(5)).await;

    let id = start_query(
        &harness,
        "create table dst as (select id from batch(src, 100, '50 milliseconds') as s \
         where s.__commit_ts > query_start_ts())",
    )
    .await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    commit(&harness, &[3]).await;
    wait_for_ids(&harness, "dst", &[3]).await;
    // The pruned backfill commit counts as delivered.
    wait_for_cursor(&harness, &id, 2).await;
    assert_eq!(table_ids(&harness, "dst").await, vec![3]);

    harness.shutdown().await;
}

/// Waits until every task of `deployment` runs and its input queue exists.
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

async fn next(stream: &mut ResultStream) -> Option<SqlResult> {
    tokio::time::timeout(TIMEOUT, stream.message())
        .await
        .expect("result within timeout")
        .expect("result")
}

/// Reads ids from a live tail until at least `rows` arrived.
async fn read_ids(tail: &mut ResultStream, rows: usize) -> Vec<i64> {
    let mut ids = Vec::new();
    while ids.len() < rows {
        match next(tail).await {
            Some(SqlResult::Batch(batch)) => {
                ids.extend(batch.column(0).as_primitive::<Int64Type>().values().iter())
            }
            other => panic!("expected a batch, got {other:?}"),
        }
    }
    ids
}

#[tokio::test]
async fn a_streaming_insert_follows_a_raw_table_source() {
    let harness = Harness::start(1).await;
    create_source(&harness);
    commit(&harness, &[1]).await;
    commit(&harness, &[2, 3]).await;
    harness.sql("deploy echo() as e").await;
    wait_for_input(&harness, "e").await;

    let mut tail = harness
        .client
        .execute("select id from deploy.e")
        .await
        .expect("execute tail");
    assert!(matches!(next(&mut tail).await, Some(SqlResult::Schema(_))));
    // The live tail subscribes before its schema is sent.

    let id = start_query(&harness, "insert into deploy.e (id) select id from src").await;
    assert_eq!(read_ids(&mut tail, 3).await, vec![1, 2, 3]);
    wait_for_cursor(&harness, &id, 2).await;

    commit(&harness, &[4]).await;
    assert_eq!(read_ids(&mut tail, 1).await, vec![4]);
    wait_for_cursor(&harness, &id, 3).await;

    drop(tail);
    harness.shutdown().await;
}

#[tokio::test]
async fn drop_table_stops_its_followers() {
    let harness = Harness::start(1).await;
    create_source(&harness);
    commit(&harness, &[1]).await;
    let id = start_query(
        &harness,
        "create table dst as (select id from batch(src, 100, '50 milliseconds'))",
    )
    .await;
    wait_for_ids(&harness, "dst", &[1]).await;

    let results = harness.sql("drop table src").await;
    assert!(
        matches!(results.as_slice(), [SqlResult::Status(s)] if s.contains(&id)),
        "{results:?}"
    );
    assert!(harness.db.catalog.query(&id).unwrap().is_none());
    // The follower's target is kept, and nothing reads the dropped table any more.
    assert_eq!(table_ids(&harness, "dst").await, vec![1]);
    let message = sql_error(&harness, "select * from src").await;
    assert!(message.contains("src"), "{message}");

    // Following an unknown table is an error.
    let message = sql_error(
        &harness,
        "create table other as (select id from batch(src, 10, '1 second'))",
    )
    .await;
    assert!(message.contains("unknown source: src"), "{message}");
    assert!(harness.db.catalog.table("other").unwrap().is_none());

    harness.shutdown().await;
}

#[tokio::test]
async fn a_loop_through_a_table_is_rejected() {
    let harness = Harness::start(1).await;
    harness.sql("deploy echo() as e").await;
    // deploy.e -> t
    start_query(
        &harness,
        "create table t as (select id, msg from batch(deploy.e, 10, '1 second'))",
    )
    .await;

    // t -> deploy.e closes the loop, raw or under batch().
    for sql in [
        "insert into deploy.e select * from t",
        "insert into deploy.e select * from batch(t, 10, '1 second')",
    ] {
        let message = sql_error(&harness, sql).await;
        assert!(
            message.contains("would create a loop: deploy.e -> t -> deploy.e")
                || message.contains("would create a loop: t -> deploy.e -> t"),
            "{sql}: {message}"
        );
    }
    assert_eq!(harness.db.catalog.snapshot().unwrap().queries.len(), 1);

    // t -> u is fine, but u -> deploy.e closes a longer loop.
    start_query(
        &harness,
        "create table u as (select id, msg from batch(t, 10, '1 second'))",
    )
    .await;
    let message = sql_error(&harness, "insert into deploy.e select * from u").await;
    assert!(message.contains("would create a loop"), "{message}");
    assert!(
        message.contains("deploy.e") && message.contains(" u"),
        "{message}"
    );
    assert_eq!(harness.db.catalog.snapshot().unwrap().queries.len(), 2);

    harness.shutdown().await;
}
