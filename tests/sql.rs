//! `ExecuteSql` end-to-end: an in-process node queried through `pulse_client`.

mod common;

use std::sync::Arc;

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::{DataType, SchemaRef, UInt32Type, UInt64Type};
use tokio_stream::StreamExt;
use tokio_util::sync::CancellationToken;

use common::*;
use pulse::pulse_client::{connect, ClientError, SqlResult};
use pulse::pulse_db::catalog::TaskState;
use pulse::pulse_worker::function::{ArgType, ScalarValue, TaskContext, TaskError, TaskFunction};

const HEARTBEAT_MS: u64 = 50;
const MISSED_LIMIT: u32 = 3;

/// `sleeper(n)` runs until cancelled.
struct Sleeper;

#[tonic::async_trait]
impl TaskFunction for Sleeper {
    fn name(&self) -> &str {
        "sleeper"
    }
    fn arg_types(&self) -> Vec<ArgType> {
        vec![ArgType::Int64]
    }
    fn output_schema(&self) -> Option<SchemaRef> {
        None
    }
    fn input_schema(&self) -> Option<SchemaRef> {
        None
    }
    async fn run(
        &self,
        _ctx: TaskContext,
        _args: Vec<ScalarValue>,
        ct: CancellationToken,
    ) -> Result<(), TaskError> {
        ct.cancelled().await;
        Ok(())
    }
}

fn column_names(schema: &SchemaRef) -> Vec<&str> {
    schema.fields().iter().map(|f| f.name().as_str()).collect()
}

fn expect_schema(result: &SqlResult) -> &SchemaRef {
    match result {
        SqlResult::Schema(schema) => schema,
        other => panic!("expected a schema, got {other:?}"),
    }
}

fn expect_batch(result: &SqlResult) -> &RecordBatch {
    match result {
        SqlResult::Batch(batch) => batch,
        other => panic!("expected a batch, got {other:?}"),
    }
}

#[tokio::test]
async fn show_deployments_on_a_fresh_db_is_empty() {
    let db = TestDb::start(HEARTBEAT_MS, MISSED_LIMIT).await;
    let client = connect(db.url.clone()).await.unwrap();

    let results = client
        .execute("show deployments; show tasks;")
        .await
        .unwrap()
        .collect_all()
        .await
        .unwrap();
    assert_eq!(results.len(), 2);
    let deployments = expect_schema(&results[0]);
    assert_eq!(
        column_names(deployments),
        ["name", "function", "task_count", "running_count"]
    );
    assert_eq!(deployments.field(2).data_type(), &DataType::UInt64);
    let tasks = expect_schema(&results[1]);
    assert_eq!(
        column_names(tasks),
        ["deployment", "task_id", "state", "worker", "restarts"]
    );

    db.stop().await;
}

#[tokio::test]
async fn show_deployments_and_tasks_list_a_deployment() {
    let db = TestDb::start(HEARTBEAT_MS, MISSED_LIMIT).await;
    let worker = TestWorker::start(&db.url, "w1", vec![Arc::new(Sleeper)], 1000);
    let worker_id = wait_for_worker(&db.registry, "w1").await;
    db.scheduler
        .create_deployment(
            "d",
            "sleeper",
            vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]],
        )
        .unwrap();
    wait_until(
        || {
            db.scheduler
                .deployment("d")
                .is_some_and(|d| d.tasks.iter().all(|t| t.state == TaskState::Running))
        },
        TIMEOUT,
    )
    .await;

    // Without a scheme; the client adds `http://`.
    let addr = db.url.trim_start_matches("http://").to_string();
    let client = connect(addr).await.unwrap();
    // The stream API yields the same results as `message`.
    let results: Vec<SqlResult> = client
        .execute("SHOW DEPLOYMENTS;\nshow tasks -- all of them\n;")
        .await
        .unwrap()
        .map(|r| r.unwrap())
        .collect()
        .await;
    assert_eq!(results.len(), 4);

    expect_schema(&results[0]);
    let deployments = expect_batch(&results[1]);
    assert_eq!(deployments.num_rows(), 1);
    assert_eq!(deployments.column(0).as_string::<i32>().value(0), "d");
    assert_eq!(deployments.column(1).as_string::<i32>().value(0), "sleeper");
    assert_eq!(
        deployments.column(2).as_primitive::<UInt64Type>().value(0),
        2
    );
    assert_eq!(
        deployments.column(3).as_primitive::<UInt64Type>().value(0),
        2
    );

    expect_schema(&results[2]);
    let tasks = expect_batch(&results[3]);
    let info = db.scheduler.deployment("d").unwrap();
    assert_eq!(tasks.num_rows(), 2);
    for (i, task) in info.tasks.iter().enumerate() {
        assert_eq!(tasks.column(0).as_string::<i32>().value(i), "d");
        assert_eq!(
            tasks.column(1).as_string::<i32>().value(i),
            task.task_id.to_string()
        );
        assert_eq!(tasks.column(2).as_string::<i32>().value(i), "running");
        assert!(tasks.column(3).is_valid(i));
        assert_eq!(
            tasks.column(3).as_string::<i32>().value(i),
            worker_id.to_string()
        );
        assert_eq!(tasks.column(4).as_primitive::<UInt32Type>().value(i), 0);
    }

    worker.stop().await;
    db.stop().await;
}

#[tokio::test]
async fn unsupported_statement_returns_an_error_and_stops() {
    let db = TestDb::start(HEARTBEAT_MS, MISSED_LIMIT).await;
    let client = connect(db.url.clone()).await.unwrap();

    let mut results = client
        .execute("show deployments; drop everything; show tasks;")
        .await
        .unwrap();
    let first = results.message().await.unwrap().unwrap();
    assert_eq!(column_names(expect_schema(&first))[0], "name");
    match results.message().await {
        Err(ClientError::Sql(message)) => {
            assert_eq!(message, "unsupported statement: drop everything")
        }
        other => panic!("expected an sql error, got {other:?}"),
    }
    // `show tasks` was not run.
    assert!(results.message().await.unwrap().is_none());

    db.stop().await;
}

#[tokio::test]
async fn select_reads_a_table_snapshot() {
    let db = TestDb::start(HEARTBEAT_MS, MISSED_LIMIT).await;
    let client = connect(db.url.clone()).await.unwrap();

    let schema = Arc::new(arrow::datatypes::Schema::new(vec![
        arrow::datatypes::Field::new("id", DataType::Int64, false),
    ]));
    db.storage.create_table("t", schema.clone(), true).unwrap();
    for ids in [vec![1i64, 2, 3], vec![4, 5], vec![6]] {
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(arrow::array::Int64Array::from(ids))],
        )
        .unwrap();
        db.storage.commit("t", &[batch]).await.unwrap();
    }

    let results = client
        .execute("select id from t where id > 1 limit 4;")
        .await
        .unwrap()
        .collect_all()
        .await
        .unwrap();
    assert_eq!(column_names(expect_schema(&results[0])), ["id"]);
    let ids: Vec<i64> = results[1..]
        .iter()
        .flat_map(|r| {
            expect_batch(r)
                .column(0)
                .as_primitive::<arrow::datatypes::Int64Type>()
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(ids, [2, 3, 4, 5]);

    match client
        .execute("select * from nope;")
        .await
        .unwrap()
        .collect_all()
        .await
    {
        Err(ClientError::Sql(message)) => assert_eq!(message, "unknown source: nope"),
        other => panic!("expected an sql error, got {other:?}"),
    }

    db.stop().await;
}
