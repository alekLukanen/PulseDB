//! Startup restore (`docs/ARCHITECTURE.md` §11): a node restarted on the same `data_dir`
//! re-creates its deployments and restarts its streaming queries, end-to-end through
//! `pulse_client`.

mod common;

use std::sync::Arc;

use arrow::array::{AsArray, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};

use common::*;
use pulse::pulse_client::SqlResult;
use pulse::pulse_db::catalog::{StreamingQuery, TaskState};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

/// Commits `ids` to the streaming table `src` as one commit.
async fn commit(harness: &Harness, ids: &[i64]) {
    let batch =
        RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(ids.to_vec()))]).unwrap();
    harness.db.storage.commit("src", &[batch]).await.unwrap();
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

/// The `Int64` values of column `column` of every row of `select <column> from <table>`.
async fn table_ints(harness: &Harness, table: &str, column: &str) -> Vec<i64> {
    harness
        .sql(&format!("select {column} from {table}"))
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
        || async { table_ints(harness, table, "id").await.len() >= expected.len() },
        TIMEOUT,
    )
    .await;
    assert_eq!(table_ints(harness, table, "id").await, expected);
}

/// The given columns of every row of a `show ...` statement, as strings.
async fn show(harness: &Harness, sql: &str, columns: &[&str]) -> Vec<Vec<String>> {
    let batches: Vec<RecordBatch> = harness
        .sql(sql)
        .await
        .into_iter()
        .filter_map(|r| match r {
            SqlResult::Batch(batch) => Some(batch),
            _ => None,
        })
        .collect();
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            rows.push(
                columns
                    .iter()
                    .map(|name| {
                        let column = batch.column_by_name(name).expect("column");
                        arrow::util::display::array_value_to_string(column, row).unwrap()
                    })
                    .collect(),
            );
        }
    }
    rows
}

async fn queries(harness: &Harness) -> Vec<StreamingQuery> {
    harness
        .db
        .catalog
        .snapshot()
        .unwrap()
        .queries
        .into_values()
        .collect()
}

fn commit_count(harness: &Harness, table: &str) -> usize {
    harness
        .db
        .catalog
        .table(table)
        .unwrap()
        .map_or(0, |t| t.commits.len())
}

fn all_running(harness: &Harness, deployment: &str) -> bool {
    harness
        .db
        .scheduler
        .deployment(deployment)
        .is_some_and(|d| d.tasks.iter().all(|t| t.state == TaskState::Running))
}

#[tokio::test]
async fn a_restarted_node_restores_deployments_and_streaming_queries() {
    let harness = Harness::start(1).await;
    harness
        .db
        .storage
        .create_table("src", schema(), true)
        .unwrap();
    commit(&harness, &[1, 2]).await;
    commit(&harness, &[3]).await;

    // A deployment and a `create table ... as` over its stream.
    harness.sql("deploy counter(100) as c").await;
    let counts = start_query(
        &harness,
        "create table counts as (select n from batch(deploy.c, 100, '20 milliseconds'))",
    )
    .await;
    // A table follower: `src` copied into `copy`.
    let copy = start_query(
        &harness,
        "create table copy as (select id from batch(src, 100, '20 milliseconds'))",
    )
    .await;
    // A streaming insert following `src` into `echo`, whose output lands in `echoed`.
    harness.sql("deploy echo() as e").await;
    let echoed = start_query(
        &harness,
        "create table echoed as (select id from batch(deploy.e, 100, '20 milliseconds'))",
    )
    .await;
    let insert = start_query(&harness, "insert into deploy.e (id) select id from src").await;

    wait_for_ids(&harness, "copy", &[1, 2, 3]).await;
    wait_for_ids(&harness, "echoed", &[1, 2, 3]).await;
    wait_until(|| commit_count(&harness, "counts") > 0, TIMEOUT).await;
    let saved_cursor = |harness: &Harness, id: &str| {
        harness
            .db
            .catalog
            .query(id)
            .unwrap()
            .and_then(|q| q.cursors.get("src").copied())
    };
    wait_until(
        || saved_cursor(&harness, &copy) == Some(2) && saved_cursor(&harness, &insert) == Some(2),
        TIMEOUT,
    )
    .await;

    let deployments_sql = "show deployments";
    let deployment_cols = ["name", "function", "task_count"];
    let queries_cols = ["id", "kind", "target", "sql"];
    let tables_cols = ["name", "streaming"];
    let deployments_before = show(&harness, deployments_sql, &deployment_cols).await;
    let queries_before = show(&harness, "show queries", &queries_cols).await;
    let tables_before = show(&harness, "show tables", &tables_cols).await;
    let catalog_queries_before = queries(&harness).await;
    assert_eq!(deployments_before.len(), 2);
    assert_eq!(queries_before.len(), 4);
    assert_eq!(tables_before.len(), 4);
    let task_ids_before: Vec<_> = harness
        .db
        .catalog
        .snapshot()
        .unwrap()
        .deployments
        .values()
        .flat_map(|d| d.tasks.iter().map(|t| t.task_id))
        .collect();

    let harness = harness.restart().await;

    // The graceful shutdown left the catalog consistent: same queries (with their
    // `query_start_ts` and cursors), and the same deployments and tasks.
    assert_eq!(queries(&harness).await, catalog_queries_before);
    let task_ids_after: Vec<_> = harness
        .db
        .catalog
        .snapshot()
        .unwrap()
        .deployments
        .values()
        .flat_map(|d| d.tasks.iter().map(|t| t.task_id))
        .collect();
    assert_eq!(task_ids_after, task_ids_before);

    assert_eq!(
        show(&harness, deployments_sql, &deployment_cols).await,
        deployments_before
    );
    assert_eq!(
        show(&harness, "show queries", &queries_cols).await,
        queries_before
    );
    assert_eq!(
        show(&harness, "show tables", &tables_cols).await,
        tables_before
    );
    // Every restored query runs (the streaming insert may be paused until `e` runs).
    for state in show(&harness, "show queries", &["state"]).await {
        assert!(
            state[0] == "running" || state[0] == "paused",
            "unexpected state {state:?}"
        );
    }

    // Once the workers are back the tasks are placed again and new commits arrive.
    wait_until(
        || all_running(&harness, "c") && all_running(&harness, "e"),
        TIMEOUT,
    )
    .await;
    let counts_before = commit_count(&harness, "counts");
    wait_until(|| commit_count(&harness, "counts") > counts_before, TIMEOUT).await;
    assert!(harness.db.catalog.query(&counts).unwrap().is_some());

    // The followers resume after their cursors: nothing at or before commit 2 is resent.
    commit(&harness, &[4]).await;
    wait_for_ids(&harness, "copy", &[1, 2, 3, 4]).await;
    wait_for_ids(&harness, "echoed", &[1, 2, 3, 4]).await;
    wait_until(
        || saved_cursor(&harness, &copy) == Some(3) && saved_cursor(&harness, &insert) == Some(3),
        TIMEOUT,
    )
    .await;
    assert!(harness.db.catalog.query(&echoed).unwrap().is_some());

    // `query_start_ts` kept its saved value.
    for (after, before) in queries(&harness).await.iter().zip(&catalog_queries_before) {
        assert_eq!(after.id, before.id);
        assert_eq!(after.query_start_ts, before.query_start_ts);
    }

    harness.shutdown().await;
}

#[tokio::test]
async fn restored_tasks_stay_pending_until_a_worker_registers_the_function() {
    let harness = Harness::start(1).await;
    harness.sql("deploy counter(10) as c").await;
    wait_until(|| all_running(&harness, "c"), TIMEOUT).await;
    let harness = harness
        .restart_with(HarnessConfig {
            workers: 0,
            ..HarnessConfig::default()
        })
        .await;

    // No worker: the task is pending, and the catalog says so.
    let deployment = harness.db.scheduler.deployment("c").expect("restored");
    assert_eq!(deployment.tasks.len(), 1);
    assert_eq!(deployment.tasks[0].state, TaskState::Pending);
    assert_eq!(deployment.tasks[0].worker, None);
    let stored = harness.db.catalog.deployment("c").unwrap().unwrap();
    assert_eq!(stored.tasks[0].state, TaskState::Pending);
    assert_eq!(stored.tasks[0].worker, None);

    // A worker registering `counter` gets it.
    let worker = TestWorker::start(&harness.db.url, "late", functions::all(), 1000);
    wait_until(|| all_running(&harness, "c"), TIMEOUT).await;

    worker.stop().await;
    harness.shutdown().await;
}
