//! Streaming `create table ... as (select ... from batch(deploy.<name>, n, 'interval'))`,
//! `show tables` and `show queries`, end-to-end through `pulse_client`.

mod common;

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::{Int64Type, UInt64Type};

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
            assert!(
                tables.column(1).as_boolean().value(i),
                "{name} is streaming"
            );
            (
                tables.column(2).as_primitive::<UInt64Type>().value(i),
                tables.column(3).as_primitive::<UInt64Type>().value(i),
            )
        })
}

async fn sql_error(harness: &Harness, sql: &str) -> String {
    match harness.try_sql(sql).await {
        Err(ClientError::Sql(message)) => message,
        other => panic!("{sql}: expected an sql error, got {other:?}"),
    }
}

#[tokio::test]
async fn create_table_as_commits_windows_until_the_deployment_is_dropped() {
    let harness = Harness::start(1).await;
    harness.sql("deploy counter(200) as c").await;

    let sql = "create table evens as (select n, n * 2 as doubled \
               from batch(deploy.c, 5, '200 milliseconds') where n >= 0)";
    let results = harness.sql(sql).await;
    let [SqlResult::Status(status)] = results.as_slice() else {
        panic!("expected a status, got {results:?}");
    };
    assert!(status.starts_with("created table evens"), "{status}");

    // `show queries` lists the running query.
    let queries = show(&harness, "show queries").await.expect("a query");
    assert_eq!(queries.num_rows(), 1);
    let id = queries.column(0).as_string::<i32>().value(0).to_string();
    assert!(status.contains(&id), "{status}");
    assert_eq!(
        queries.column(1).as_string::<i32>().value(0),
        "create_table_as"
    );
    assert_eq!(queries.column(2).as_string::<i32>().value(0), "running");
    assert_eq!(queries.column(3).as_string::<i32>().value(0), "evens");
    assert_eq!(queries.column(4).as_string::<i32>().value(0), sql);

    // Commits land and the row count grows.
    wait_until_async(
        || async { matches!(table_counts(&harness, "evens").await, Some((c, _)) if c >= 1) },
        TIMEOUT,
    )
    .await;
    let (_, first_rows) = table_counts(&harness, "evens").await.unwrap();
    wait_until_async(
        || async {
            matches!(table_counts(&harness, "evens").await,
                Some((c, rows)) if c >= 3 && rows > first_rows)
        },
        TIMEOUT,
    )
    .await;

    // Every window respects the row limit and the projection.
    let table = harness.db.catalog.table("evens").unwrap().unwrap();
    assert!(table.streaming);
    assert!(table.commits.iter().all(|c| (1..=5).contains(&c.row_count)));
    let batches = harness.db.storage.read_table("evens").await.unwrap();
    for batch in &batches {
        assert_eq!(batch.schema().field(1).name(), "doubled");
        let n = batch.column(0).as_primitive::<Int64Type>();
        let doubled = batch.column(1).as_primitive::<Int64Type>();
        for i in 0..batch.num_rows() {
            assert_eq!(doubled.value(i), n.value(i) * 2);
        }
    }
    let values: Vec<i64> = batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect();
    assert!(values.windows(2).all(|w| w[0] < w[1]), "{values:?}");

    // Dropping the deployment stops the query; the table and its files remain.
    harness.sql("drop deploy c").await;
    assert!(show(&harness, "show queries").await.is_none());
    // A commit in flight when the query was stopped may still land.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let (commits, _) = table_counts(&harness, "evens").await.expect("table kept");
    let files = std::fs::read_dir(harness.db.data_dir().join("tables/evens"))
        .unwrap()
        .count();
    assert!(files as u64 >= commits);
    let committed = harness.db.catalog.table("evens").unwrap().unwrap().commits;
    for commit in &committed {
        for file in &commit.files {
            assert!(harness.db.data_dir().join(file).exists(), "{file}");
        }
    }
    // No more commits after the query stopped.
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    let (after, _) = table_counts(&harness, "evens").await.unwrap();
    assert_eq!(after, committed.len() as u64);

    harness.shutdown().await;
}

#[tokio::test]
async fn create_table_as_rejects_existing_tables_and_non_batch_sources() {
    let harness = Harness::start(1).await;
    harness.sql("deploy counter(50) as c").await;
    harness
        .sql("create table t as (select * from batch(deploy.c, 10, '1 second'))")
        .await;

    let message = sql_error(
        &harness,
        "create table t as (select * from batch(deploy.c, 10, '1 second'))",
    )
    .await;
    assert!(message.contains("table 't' already exists"), "{message}");

    let message = sql_error(&harness, "create table u as (select * from deploy.c)").await;
    assert!(
        message.contains("requires a batch(...) source"),
        "{message}"
    );
    let message = sql_error(&harness, "create table u as (select * from t)").await;
    assert!(
        message.contains("requires a batch(...) source"),
        "{message}"
    );

    // Only `t` and its query exist.
    let tables = show(&harness, "show tables").await.unwrap();
    assert_eq!(tables.num_rows(), 1);
    assert_eq!(tables.column(0).as_string::<i32>().value(0), "t");
    assert_eq!(show(&harness, "show queries").await.unwrap().num_rows(), 1);

    harness.shutdown().await;
}
