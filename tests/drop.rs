//! `drop query <id>` and `drop table t`, end-to-end through `pulse_client`.

mod common;

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::UInt64Type;

use common::*;
use pulse::pulse_client::{ClientError, SqlResult};

/// The single batch of a `show` statement's result (`None` when it has no rows).
async fn show(harness: &Harness, sql: &str) -> Option<RecordBatch> {
    let results = harness.sql(sql).await;
    match results.as_slice() {
        [SqlResult::Schema(_)] => None,
        [SqlResult::Schema(_), SqlResult::Batch(batch)] => Some(batch.clone()),
        other => panic!("{sql}: unexpected result {other:?}"),
    }
}

/// `(commit_count, row_count)` of table `name` from `show tables`.
async fn table_counts(harness: &Harness, name: &str) -> Option<(u64, u64)> {
    let tables = show(harness, "show tables").await?;
    (0..tables.num_rows())
        .find(|&i| tables.column(0).as_string::<i32>().value(i) == name)
        .map(|i| {
            (
                tables.column(2).as_primitive::<UInt64Type>().value(i),
                tables.column(3).as_primitive::<UInt64Type>().value(i),
            )
        })
}

/// The id of the only streaming query, from `show queries`.
async fn only_query_id(harness: &Harness) -> String {
    let queries = show(harness, "show queries").await.expect("a query");
    assert_eq!(queries.num_rows(), 1);
    queries.column(0).as_string::<i32>().value(0).to_string()
}

async fn status(harness: &Harness, sql: &str) -> String {
    let results = harness.sql(sql).await;
    match results.as_slice() {
        [SqlResult::Status(status)] => status.clone(),
        other => panic!("{sql}: expected a status, got {other:?}"),
    }
}

async fn sql_error(harness: &Harness, sql: &str) -> String {
    match harness.try_sql(sql).await {
        Err(ClientError::Sql(message)) => message,
        other => panic!("{sql}: expected an sql error, got {other:?}"),
    }
}

/// Starts `create table evens as ...` over `counter` deployment `c` and waits for a commit.
async fn start_evens(harness: &Harness) -> String {
    harness.sql("deploy counter(200) as c").await;
    harness
        .sql("create table evens as (select n from batch(deploy.c, 5, '200 milliseconds'))")
        .await;
    wait_until_async(
        || async { matches!(table_counts(harness, "evens").await, Some((c, _)) if c >= 1) },
        TIMEOUT,
    )
    .await;
    only_query_id(harness).await
}

#[tokio::test]
async fn drop_query_stops_the_query_and_the_table_keeps_its_rows() {
    let harness = Harness::start(1).await;
    let id = start_evens(&harness).await;

    let message = status(&harness, &format!("drop query {id}")).await;
    assert_eq!(message, format!("dropped streaming query {id}"));
    assert!(show(&harness, "show queries").await.is_none());

    // The table and its rows stay, and no more commits land.
    let (commits, rows) = table_counts(&harness, "evens").await.expect("table kept");
    assert!(commits >= 1 && rows >= 1);
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;
    assert_eq!(table_counts(&harness, "evens").await, Some((commits, rows)));
    let results = harness.sql("select * from evens").await;
    let read: usize = results
        .iter()
        .map(|r| match r {
            SqlResult::Batch(b) => b.num_rows(),
            _ => 0,
        })
        .sum();
    assert_eq!(read as u64, rows);
    // The deployment is untouched.
    let deployments = show(&harness, "show deployments").await.expect("c");
    assert_eq!(deployments.column(0).as_string::<i32>().value(0), "c");

    harness.shutdown().await;
}

#[tokio::test]
async fn drop_table_stops_its_writer_and_removes_files_and_catalog_entry() {
    let harness = Harness::start(1).await;
    let id = start_evens(&harness).await;
    let dir = harness.db.data_dir().join("tables/evens");
    assert!(dir.exists());

    let message = status(&harness, "drop table evens").await;
    assert_eq!(
        message,
        format!("dropped table evens (stopped streaming queries {id})")
    );
    assert!(show(&harness, "show tables").await.is_none());
    assert!(show(&harness, "show queries").await.is_none());
    assert!(harness.db.catalog.table("evens").unwrap().is_none());
    assert!(!dir.exists());
    // Nothing is written after the drop.
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;
    assert!(!dir.exists());
    assert!(harness.db.catalog.table("evens").unwrap().is_none());

    harness.shutdown().await;
}

#[tokio::test]
async fn dropping_unknown_tables_and_queries_errors() {
    let harness = Harness::start(1).await;
    let message = sql_error(&harness, "drop table nope").await;
    assert!(message.contains("table 'nope' not found"), "{message}");
    let message = sql_error(&harness, "drop query 0123abcd").await;
    assert!(
        message.contains("streaming query '0123abcd' not found"),
        "{message}"
    );
    harness.shutdown().await;
}
