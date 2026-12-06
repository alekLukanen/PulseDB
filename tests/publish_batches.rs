//! `PublishBatches` end-to-end: task output flows from workers into deployment exchanges.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;

use common::*;
use pulse::pkg::arrow_ipc::encode_batch;
use pulse::pkg::test_utils::int64_batch;
use pulse::pulse_db::catalog::TaskState;
use pulse::pulse_db::exchange::{Subscriber, SubscriberMode};
use pulse::pulse_db::rpc::v1::proto::pulse::{
    pulse_worker_client::PulseWorkerClient, PublishBatchesRequest, PublishBatchesResponse,
};
use pulse::pulse_db::scheduler::task_scheduler::DeploymentInfo;
use pulse::pulse_worker::function::{ArgType, ScalarValue, TaskContext, TaskError, TaskFunction};

const HEARTBEAT_MS: u64 = 50;
const MISSED_LIMIT: u32 = 3;

fn output_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]))
}

/// `counter(n)` waits for `go`, emits batches `[0]`..`[n-1]` and returns.
struct Counter {
    go: Arc<Notify>,
}

#[tonic::async_trait]
impl TaskFunction for Counter {
    fn name(&self) -> &str {
        "counter"
    }
    fn arg_types(&self) -> Vec<ArgType> {
        vec![ArgType::Int64]
    }
    fn output_schema(&self) -> Option<SchemaRef> {
        Some(output_schema())
    }
    fn input_schema(&self) -> Option<SchemaRef> {
        None
    }
    async fn run(
        &self,
        ctx: TaskContext,
        args: Vec<ScalarValue>,
        _ct: CancellationToken,
    ) -> Result<(), TaskError> {
        let ScalarValue::Int64(n) = args[0] else {
            return Err(TaskError::InvalidArgs("expected an int64".into()));
        };
        self.go.notified().await;
        for i in 0..n {
            ctx.emit(int64_batch("v", &[i])).await?;
        }
        Ok(())
    }
}

/// `flood()` emits large batches until cancelled, counting the emits that completed.
struct Flood {
    emitted: Arc<AtomicUsize>,
}

#[tonic::async_trait]
impl TaskFunction for Flood {
    fn name(&self) -> &str {
        "flood"
    }
    fn arg_types(&self) -> Vec<ArgType> {
        vec![]
    }
    fn output_schema(&self) -> Option<SchemaRef> {
        Some(output_schema())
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
        // 64 KiB per batch.
        let batch = int64_batch("v", &vec![7; 8192]);
        loop {
            tokio::select! {
                _ = ct.cancelled() => return Ok(()),
                emitted = ctx.emit(batch.clone()) => emitted?,
            }
            self.emitted.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// `idle()` emits nothing and runs until cancelled.
struct Idle;

#[tonic::async_trait]
impl TaskFunction for Idle {
    fn name(&self) -> &str {
        "idle"
    }
    fn arg_types(&self) -> Vec<ArgType> {
        vec![]
    }
    fn output_schema(&self) -> Option<SchemaRef> {
        Some(output_schema())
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

fn states(info: &DeploymentInfo) -> Vec<TaskState> {
    info.tasks.iter().map(|t| t.state).collect()
}

async fn wait_for_states(db: &TestDb, name: &str, expected: Vec<TaskState>) {
    wait_until(
        || {
            db.scheduler
                .deployment(name)
                .is_some_and(|i| states(&i) == expected)
        },
        TIMEOUT,
    )
    .await;
}

fn subscribe(db: &TestDb, deployment: &str) -> Box<dyn Subscriber> {
    db.scheduler
        .exchanges()
        .get(deployment)
        .expect("deployment exchange")
        .subscribe(SubscriberMode::Blocking)
        .expect("subscribe")
}

async fn next_batch(sub: &mut Box<dyn Subscriber>) -> RecordBatch {
    tokio::time::timeout(TIMEOUT, sub.next())
        .await
        .expect("batch within timeout")
        .expect("exchange open")
}

fn values(batch: &RecordBatch) -> Vec<i64> {
    let col = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("int64 column");
    (0..col.len()).map(|i| col.value(i)).collect()
}

type PublishCall = JoinHandle<Result<tonic::Response<PublishBatchesResponse>, tonic::Status>>;

/// Opens a `PublishBatches` call as if from a worker and sends `first`.
async fn open_publish(
    url: &str,
    first: PublishBatchesRequest,
) -> (mpsc::Sender<PublishBatchesRequest>, PublishCall) {
    let mut client = PulseWorkerClient::connect(url.to_string())
        .await
        .expect("connect");
    let (tx, rx) = mpsc::channel(4);
    tx.send(first).await.unwrap();
    let call = tokio::spawn(async move { client.publish_batches(ReceiverStream::new(rx)).await });
    (tx, call)
}

async fn call_error(call: PublishCall) -> tonic::Status {
    tokio::time::timeout(TIMEOUT, call)
        .await
        .expect("call ends within timeout")
        .unwrap()
        .expect_err("call is rejected")
}

fn request(task_id: &str, worker_id: &str, batch: Option<&RecordBatch>) -> PublishBatchesRequest {
    PublishBatchesRequest {
        task_id: task_id.to_string(),
        worker_id: worker_id.to_string(),
        batch: batch.map(|b| encode_batch(b).unwrap()).unwrap_or_default(),
    }
}

/// Starts a worker running `idle`, deploys one task of it and returns the worker and task ids.
async fn idle_task(db: &TestDb, name: &str) -> (TestWorker, uuid::Uuid, uuid::Uuid) {
    let worker = TestWorker::start(&db.url, name, vec![Arc::new(Idle)], 1000);
    let worker_id = wait_for_worker(&db.registry, name).await;
    let info = db
        .scheduler
        .create_deployment("d", "idle", vec![vec![]])
        .unwrap();
    wait_for_states(db, "d", vec![TaskState::Running]).await;
    (worker, worker_id, info.tasks[0].task_id)
}

#[tokio::test]
async fn emitted_batches_reach_the_exchange() {
    let db = TestDb::start(HEARTBEAT_MS, MISSED_LIMIT).await;
    let go = Arc::new(Notify::new());
    let worker = TestWorker::start(
        &db.url,
        "w",
        vec![Arc::new(Counter { go: go.clone() })],
        1000,
    );
    wait_for_worker(&db.registry, "w").await;

    db.scheduler
        .create_deployment("d", "counter", vec![vec![ScalarValue::Int64(5)]])
        .unwrap();
    let mut sub = subscribe(&db, "d");
    go.notify_one();

    for i in 0..5 {
        assert_eq!(values(&next_batch(&mut sub).await), vec![i]);
    }
    wait_for_states(&db, "d", vec![TaskState::Finished]).await;

    // Dropping the deployment closes its exchange.
    db.scheduler.drop_deployment("d").unwrap();
    assert!(db.scheduler.exchanges().get("d").is_none());
    assert!(sub.next().await.is_none());

    worker.stop().await;
    db.stop().await;
}

#[tokio::test]
async fn subscriber_that_never_reads_blocks_emit() {
    let db = TestDb::start(HEARTBEAT_MS, MISSED_LIMIT).await;
    let emitted = Arc::new(AtomicUsize::new(0));
    let worker = TestWorker::start(
        &db.url,
        "w",
        vec![Arc::new(Flood {
            emitted: emitted.clone(),
        })],
        1000,
    );
    wait_for_worker(&db.registry, "w").await;

    db.scheduler
        .create_deployment("d", "flood", vec![vec![]])
        .unwrap();
    let mut sub = subscribe(&db, "d");

    // Once the buffers fill, `emit` blocks and the count stops growing.
    let mut last = usize::MAX;
    let mut stable = 0;
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while stable < 3 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "emit never blocked; {} batches emitted",
            emitted.load(Ordering::SeqCst)
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        let now = emitted.load(Ordering::SeqCst);
        stable = if now == last { stable + 1 } else { 0 };
        last = now;
    }
    // The subscriber queue (16) filled before the task stalled.
    assert!(last >= 16, "only {last} batches emitted");

    // Reading lets the task continue.
    for _ in 0..32 {
        next_batch(&mut sub).await;
    }
    wait_until(|| emitted.load(Ordering::SeqCst) > last, TIMEOUT).await;

    db.scheduler.drop_deployment("d").unwrap();
    worker.stop().await;
    db.stop().await;
}

#[tokio::test]
async fn stream_for_unknown_or_stopped_task_is_rejected() {
    let db = TestDb::start(HEARTBEAT_MS, MISSED_LIMIT).await;
    let (worker, worker_id, task_id) = idle_task(&db, "w").await;
    let (worker_id, task_id) = (worker_id.to_string(), task_id.to_string());
    let batch = int64_batch("v", &[1]);

    // Unknown task.
    let unknown = uuid::Uuid::new_v4().to_string();
    let (_tx, call) = open_publish(&db.url, request(&unknown, &worker_id, Some(&batch))).await;
    assert_eq!(
        call_error(call).await.code(),
        tonic::Code::FailedPrecondition
    );

    // A running task, but not on the claimed worker.
    let other = uuid::Uuid::new_v4().to_string();
    let (_tx, call) = open_publish(&db.url, request(&task_id, &other, Some(&batch))).await;
    assert_eq!(
        call_error(call).await.code(),
        tonic::Code::FailedPrecondition
    );

    // Not a uuid.
    let (_tx, call) = open_publish(&db.url, request("nope", &worker_id, Some(&batch))).await;
    assert_eq!(call_error(call).await.code(), tonic::Code::InvalidArgument);

    // A stopped task.
    db.scheduler.drop_deployment("d").unwrap();
    let (_tx, call) = open_publish(&db.url, request(&task_id, &worker_id, Some(&batch))).await;
    assert_eq!(
        call_error(call).await.code(),
        tonic::Code::FailedPrecondition
    );

    worker.stop().await;
    db.stop().await;
}

#[tokio::test]
async fn batch_with_wrong_schema_is_rejected() {
    let db = TestDb::start(HEARTBEAT_MS, MISSED_LIMIT).await;
    let (worker, worker_id, task_id) = idle_task(&db, "w").await;
    let mut sub = subscribe(&db, "d");

    let good = int64_batch("v", &[1]);
    let (tx, call) = open_publish(
        &db.url,
        request(&task_id.to_string(), &worker_id.to_string(), Some(&good)),
    )
    .await;
    assert_eq!(values(&next_batch(&mut sub).await), vec![1]);

    let bad = int64_batch("other", &[2]);
    tx.send(request("", "", Some(&bad))).await.unwrap();
    assert_eq!(call_error(call).await.code(), tonic::Code::InvalidArgument);

    db.scheduler.drop_deployment("d").unwrap();
    worker.stop().await;
    db.stop().await;
}

#[tokio::test]
async fn stream_ends_when_the_deployment_is_dropped() {
    let db = TestDb::start(HEARTBEAT_MS, MISSED_LIMIT).await;
    let (worker, worker_id, task_id) = idle_task(&db, "w").await;

    // A header-only first message opens the stream without publishing.
    let (_tx, call) = open_publish(
        &db.url,
        request(&task_id.to_string(), &worker_id.to_string(), None),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!call.is_finished());

    db.scheduler.drop_deployment("d").unwrap();
    assert_eq!(call_error(call).await.code(), tonic::Code::Aborted);

    worker.stop().await;
    db.stop().await;
}
