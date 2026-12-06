//! Live tails, `select ... from deploy.<name> [where ...] [limit n]`, end-to-end through
//! `pulse_client`.

mod common;

use std::sync::Arc;

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use tokio_util::sync::CancellationToken;

use common::*;
use pulse::pkg::test_utils::int64_batch;
use pulse::pulse_client::{connect, ClientError, ResultStream, SqlResult};
use pulse::pulse_db::exchange::{Exchange, SubscriberMode};
use pulse::pulse_worker::function::{ArgType, ScalarValue, TaskContext, TaskError, TaskFunction};

/// `flood()` emits 64 KiB batches of column `v` as fast as it can until cancelled.
struct Flood;

#[tonic::async_trait]
impl TaskFunction for Flood {
    fn name(&self) -> &str {
        "flood"
    }
    fn arg_types(&self) -> Vec<ArgType> {
        vec![]
    }
    fn output_schema(&self) -> Option<SchemaRef> {
        Some(Arc::new(Schema::new(vec![Field::new(
            "v",
            DataType::Int64,
            false,
        )])))
    }
    fn input_schema(&self) -> Option<SchemaRef> {
        None
    }
    async fn run(
        &self,
        ctx: TaskContext,
        _args: Vec<ScalarValue>,
        ct: CancellationToken,
    ) -> Result<(), TaskError> {
        let batch = int64_batch("v", &vec![7; 8192]);
        loop {
            tokio::select! {
                _ = ct.cancelled() => return Ok(()),
                emitted = ctx.emit(batch.clone()) => emitted?,
            }
        }
    }
}

fn exchange(harness_db: &TestDb, name: &str) -> Arc<dyn Exchange> {
    harness_db
        .scheduler
        .exchanges()
        .get(name)
        .expect("deployment exchange")
}

async fn next(stream: &mut ResultStream) -> Option<SqlResult> {
    tokio::time::timeout(TIMEOUT, stream.message())
        .await
        .expect("result within timeout")
        .expect("result")
}

/// Starts a tail and waits for its schema (sent once it has subscribed).
async fn start_tail(harness: &Harness, sql: &str) -> (ResultStream, SchemaRef) {
    let mut stream = harness.client.execute(sql).await.expect("execute");
    match next(&mut stream).await {
        Some(SqlResult::Schema(schema)) => (stream, schema),
        other => panic!("expected a schema, got {other:?}"),
    }
}

/// The `n` values of every batch in `results`.
fn counter_values(results: &[SqlResult]) -> Vec<i64> {
    results
        .iter()
        .filter_map(|r| match r {
            SqlResult::Batch(b) => Some(b),
            _ => None,
        })
        .flat_map(|b: &RecordBatch| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect()
}

async fn sql_error(harness: &Harness, sql: &str) -> String {
    match harness.try_sql(sql).await {
        Err(ClientError::Sql(message)) => message,
        other => panic!("{sql}: expected an sql error, got {other:?}"),
    }
}

#[tokio::test]
async fn limit_returns_exactly_that_many_rows() {
    let harness = Harness::start(1).await;
    harness.sql("deploy counter(200) as c").await;

    let results = tokio::time::timeout(TIMEOUT, harness.try_sql("select * from deploy.c limit 5"))
        .await
        .expect("tail ends at its limit")
        .unwrap();
    match &results[0] {
        SqlResult::Schema(schema) => assert_eq!(schema.field(0).name(), "n"),
        other => panic!("expected a schema, got {other:?}"),
    }
    let values = counter_values(&results);
    assert_eq!(values.len(), 5);
    assert!(values.windows(2).all(|w| w[0] < w[1]), "{values:?}");
    // The subscription is gone once the tail ends.
    wait_until(
        || exchange(&harness.db, "c").subscriber_count() == 0,
        TIMEOUT,
    )
    .await;

    harness.shutdown().await;
}

#[tokio::test]
async fn where_filter_is_applied() {
    let harness = Harness::start(1).await;
    harness.sql("deploy counter(200) as c").await;

    let results = tokio::time::timeout(
        TIMEOUT,
        harness.try_sql("select n * 10 as tens from deploy.c where n / 2 * 2 = n limit 4"),
    )
    .await
    .expect("tail ends at its limit")
    .unwrap();
    let SqlResult::Schema(schema) = &results[0] else {
        panic!("expected a schema, got {:?}", results[0]);
    };
    assert_eq!(schema.field(0).name(), "tens");
    let values = counter_values(&results);
    assert_eq!(values.len(), 4);
    assert!(values.iter().all(|v| v % 20 == 0), "{values:?}");

    harness.shutdown().await;
}

#[tokio::test]
async fn cancelling_the_client_stream_drops_the_subscription() {
    let harness = Harness::start(1).await;
    harness.sql("deploy counter(200) as c").await;
    let exchange = exchange(&harness.db, "c");

    let (mut stream, _) = start_tail(&harness, "select * from deploy.c").await;
    assert_eq!(exchange.subscriber_count(), 1);
    assert!(matches!(next(&mut stream).await, Some(SqlResult::Batch(_))));

    drop(stream);
    wait_until(|| exchange.subscriber_count() == 0, TIMEOUT).await;

    harness.shutdown().await;
}

#[tokio::test]
async fn dropping_the_deployment_ends_the_tail() {
    let harness = Harness::start(1).await;
    harness.sql("deploy counter(200) as c").await;

    let (mut stream, _) = start_tail(&harness, "select * from deploy.c").await;
    assert!(matches!(next(&mut stream).await, Some(SqlResult::Batch(_))));

    harness.sql("drop deploy c").await;
    let rest = tokio::time::timeout(TIMEOUT, stream.collect_all())
        .await
        .expect("tail ends after drop deploy")
        .expect("tail ends without an error");
    assert!(
        rest.iter().all(|r| matches!(r, SqlResult::Batch(_))),
        "{rest:?}"
    );

    harness.shutdown().await;
}

#[tokio::test]
async fn slow_tail_does_not_block_producers_and_reports_dropped_batches() {
    let db = TestDb::start(50, 3).await;
    let mut functions = functions::all();
    functions.push(Arc::new(Flood));
    let worker = TestWorker::start(&db.url, "w", functions, 1000);
    wait_for_worker(&db.registry, "w").await;
    let client = connect(db.url.clone()).await.unwrap();
    client
        .execute("deploy flood() as f")
        .await
        .unwrap()
        .collect_all()
        .await
        .unwrap();
    let exchange = exchange(&db, "f");

    // Start the tail, then stop reading it.
    let mut tail = client.execute("select * from deploy.f").await.unwrap();
    assert!(matches!(next(&mut tail).await, Some(SqlResult::Schema(_))));

    // A blocking subscriber on the same exchange keeps receiving far more than every buffer
    // between the exchange and the idle tail client can hold.
    let mut blocking = exchange.subscribe(SubscriberMode::Blocking).unwrap();
    for _ in 0..1000 {
        let batch = tokio::time::timeout(TIMEOUT, blocking.next())
            .await
            .expect("blocking subscriber starved by a slow tail")
            .expect("exchange open");
        assert_eq!(batch.num_rows(), 8192);
    }
    drop(blocking);

    client
        .execute("drop deploy f")
        .await
        .unwrap()
        .collect_all()
        .await
        .unwrap();
    let rest = tokio::time::timeout(TIMEOUT, tail.collect_all())
        .await
        .expect("tail ends after drop deploy")
        .expect("tail ends without an error");
    let Some(SqlResult::Status(status)) = rest.last() else {
        panic!("expected a trailing status");
    };
    let dropped: u64 = status
        .strip_suffix(" batch(es) dropped because the client was slow")
        .unwrap_or_else(|| panic!("unexpected status {status:?}"))
        .parse()
        .unwrap();
    assert!(dropped > 0);

    worker.stop().await;
    db.stop().await;
}

#[tokio::test]
async fn unknown_deployment_and_function_without_output_schema_error() {
    let harness = Harness::start(1).await;

    assert_eq!(
        sql_error(&harness, "select * from deploy.nope").await,
        "unknown source: deploy.nope"
    );

    harness.sql("deploy idle('1 minute') as i").await;
    assert_eq!(
        sql_error(&harness, "select * from deploy.i").await,
        "source error: deployment i cannot be queried: function idle has no output schema"
    );

    harness.shutdown().await;
}
