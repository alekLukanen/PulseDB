//! `WorkerSession` end-to-end: an in-process node and workers.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_util::sync::CancellationToken;

use common::*;
use pulse::pulse_db::rpc::v1::convert::TaskState;
use pulse::pulse_db::rpc::v1::proto::pulse::{
    db_message, pulse_worker_client::PulseWorkerClient, worker_message, Register, WorkerMessage,
};
use pulse::pulse_worker::function::{ArgType, ScalarValue, TaskContext, TaskError, TaskFunction};
use pulse::pulse_worker::worker::instance::WorkerError;

const HEARTBEAT_MS: u64 = 50;
const MISSED_LIMIT: u32 = 3;

fn value_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]))
}

/// `counter(n)` emits the values `0..n`.
struct Counter;

#[tonic::async_trait]
impl TaskFunction for Counter {
    fn name(&self) -> &str {
        "counter"
    }
    fn arg_types(&self) -> Vec<ArgType> {
        vec![ArgType::Int64]
    }
    fn output_schema(&self) -> Option<SchemaRef> {
        Some(value_schema())
    }
    fn input_schema(&self) -> Option<SchemaRef> {
        None
    }
    async fn run(
        &self,
        ctx: TaskContext,
        args: Vec<ScalarValue>,
        ct: CancellationToken,
    ) -> Result<(), TaskError> {
        let [ScalarValue::Int64(n)] = args.as_slice() else {
            return Err(TaskError::InvalidArgs(format!("{args:?}")));
        };
        for i in 0..*n {
            if ct.is_cancelled() {
                break;
            }
            let batch =
                RecordBatch::try_new(value_schema(), vec![Arc::new(Int64Array::from(vec![i]))])
                    .map_err(|e| TaskError::Failed(e.to_string()))?;
            ctx.emit(batch).await?;
        }
        Ok(())
    }
}

/// Same name as [`Counter`] but a different signature.
struct OtherCounter;

#[tonic::async_trait]
impl TaskFunction for OtherCounter {
    fn name(&self) -> &str {
        "counter"
    }
    fn arg_types(&self) -> Vec<ArgType> {
        vec![ArgType::Utf8]
    }
    fn output_schema(&self) -> Option<SchemaRef> {
        Some(value_schema())
    }
    fn input_schema(&self) -> Option<SchemaRef> {
        None
    }
    async fn run(
        &self,
        _ctx: TaskContext,
        _args: Vec<ScalarValue>,
        _ct: CancellationToken,
    ) -> Result<(), TaskError> {
        Ok(())
    }
}

/// Runs until cancelled, then records that it saw the cancellation.
struct WaitForCancel(Arc<AtomicBool>);

#[tonic::async_trait]
impl TaskFunction for WaitForCancel {
    fn name(&self) -> &str {
        "wait"
    }
    fn arg_types(&self) -> Vec<ArgType> {
        vec![]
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
        self.0.store(true, Ordering::SeqCst);
        Ok(())
    }
}

struct Panics;

#[tonic::async_trait]
impl TaskFunction for Panics {
    fn name(&self) -> &str {
        "panics"
    }
    fn arg_types(&self) -> Vec<ArgType> {
        vec![]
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
        _ct: CancellationToken,
    ) -> Result<(), TaskError> {
        panic!("boom");
    }
}

/// Ignores cancellation.
struct Stubborn;

#[tonic::async_trait]
impl TaskFunction for Stubborn {
    fn name(&self) -> &str {
        "stubborn"
    }
    fn arg_types(&self) -> Vec<ArgType> {
        vec![]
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
        _ct: CancellationToken,
    ) -> Result<(), TaskError> {
        tokio::time::sleep(Duration::from_secs(3600)).await;
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn registered_worker_appears_with_its_functions() {
    let db = TestDb::start(HEARTBEAT_MS, MISSED_LIMIT).await;
    let worker = TestWorker::start(
        &db.url,
        "w1",
        vec![Arc::new(Counter), Arc::new(Panics)],
        10_000,
    );

    let id = wait_for_worker(&db.registry, "w1").await;
    let info = db.registry.get(id).unwrap();
    assert_eq!(info.max_tasks, 8);
    let names: Vec<_> = info.functions.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(names, vec!["counter", "panics"]);
    assert_eq!(info.functions[0], Counter.signature());

    // Heartbeats keep the worker connected well past the timeout.
    tokio::time::sleep(Duration::from_millis(
        HEARTBEAT_MS * MISSED_LIMIT as u64 * 4,
    ))
    .await;
    assert!(db.registry.get(id).is_some());

    worker.stop().await;
    wait_until(|| db.registry.workers().is_empty(), TIMEOUT).await;
    db.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn conflicting_signature_is_rejected() {
    let db = TestDb::start(HEARTBEAT_MS, MISSED_LIMIT).await;
    let first = TestWorker::start(&db.url, "w1", vec![Arc::new(Counter)], 10_000);
    wait_for_worker(&db.registry, "w1").await;

    let second = TestWorker::start(&db.url, "w2", vec![Arc::new(OtherCounter)], 10_000);
    let result = tokio::time::timeout(TIMEOUT, second.handle)
        .await
        .expect("rejected worker returns")
        .unwrap();
    match result {
        Err(WorkerError::RegistrationRejected(reason)) => {
            assert!(reason.contains("counter"), "{reason}")
        }
        other => panic!("expected rejection, got {other:?}"),
    }
    assert_eq!(db.registry.workers().len(), 1);

    first.stop().await;
    db.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_without_heartbeats_is_removed() {
    let db = TestDb::start(HEARTBEAT_MS, MISSED_LIMIT).await;

    // A raw session that registers and then never sends a heartbeat.
    let mut client = PulseWorkerClient::connect(db.url.clone()).await.unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    tx.send(WorkerMessage {
        msg: Some(worker_message::Msg::Register(Register {
            name: "silent".into(),
            max_tasks: 1,
            functions: vec![],
        })),
    })
    .unwrap();
    let mut inbound = client
        .worker_session(UnboundedReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    let registered = match inbound.message().await.unwrap().unwrap().msg {
        Some(db_message::Msg::Registered(r)) => r,
        other => panic!("unexpected {other:?}"),
    };
    assert_eq!(registered.heartbeat_interval_ms, HEARTBEAT_MS);
    let id: uuid::Uuid = registered.worker_id.parse().unwrap();
    let start = Instant::now();
    assert!(db.registry.get(id).is_some());

    wait_until(|| db.registry.get(id).is_none(), TIMEOUT).await;
    assert!(start.elapsed() >= Duration::from_millis(HEARTBEAT_MS * MISSED_LIMIT as u64 / 2));
    // The node ends the stream once the worker is lost.
    let end = tokio::time::timeout(TIMEOUT, inbound.message())
        .await
        .unwrap();
    assert!(matches!(end, Ok(None) | Err(_)));
    drop(tx);

    db.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn start_task_runs_and_stop_task_cancels() {
    let db = TestDb::start(HEARTBEAT_MS, MISSED_LIMIT).await;
    let cancelled = Arc::new(AtomicBool::new(false));
    let worker = TestWorker::start(
        &db.url,
        "w1",
        vec![
            Arc::new(Counter),
            Arc::new(WaitForCancel(cancelled.clone())),
        ],
        10_000,
    );
    let id = wait_for_worker(&db.registry, "w1").await;
    let mut events = db.registry.subscribe();

    // Runs to completion. It emits nothing: the task is not part of a deployment, so the node
    // would reject its output stream.
    let task = uuid::Uuid::new_v4();
    db.registry
        .start_task(id, task, "dep", "counter", &[ScalarValue::Int64(0)])
        .unwrap();
    assert_eq!(
        next_status(&mut events, task).await,
        (TaskState::Running, None)
    );
    assert_eq!(
        next_status(&mut events, task).await,
        (TaskState::Finished, None)
    );
    assert_eq!(db.registry.get(id).unwrap().running_tasks, 0);

    // Runs until stopped.
    let task = uuid::Uuid::new_v4();
    db.registry
        .start_task(id, task, "dep", "wait", &[])
        .unwrap();
    assert_eq!(
        next_status(&mut events, task).await,
        (TaskState::Running, None)
    );
    assert_eq!(db.registry.get(id).unwrap().running_tasks, 1);
    db.registry.stop_task(id, task).unwrap();
    assert_eq!(
        next_status(&mut events, task).await,
        (TaskState::Finished, None)
    );
    assert!(cancelled.load(Ordering::SeqCst));

    worker.stop().await;
    db.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn panicking_task_is_reported_failed() {
    let db = TestDb::start(HEARTBEAT_MS, MISSED_LIMIT).await;
    let worker = TestWorker::start(&db.url, "w1", vec![Arc::new(Panics)], 10_000);
    let id = wait_for_worker(&db.registry, "w1").await;
    let mut events = db.registry.subscribe();

    let task = uuid::Uuid::new_v4();
    db.registry
        .start_task(id, task, "dep", "panics", &[])
        .unwrap();
    assert_eq!(
        next_status(&mut events, task).await,
        (TaskState::Running, None)
    );
    let (state, error) = next_status(&mut events, task).await;
    assert_eq!(state, TaskState::Failed);
    let error = error.unwrap();
    assert!(
        error.contains("panicked") && error.contains("boom"),
        "{error}"
    );

    // The worker keeps its session.
    assert!(db.registry.get(id).is_some());
    worker.stop().await;
    db.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn task_ignoring_cancellation_is_aborted_after_grace() {
    let db = TestDb::start(HEARTBEAT_MS, MISSED_LIMIT).await;
    let grace_ms = 200;
    let worker = TestWorker::start(&db.url, "w1", vec![Arc::new(Stubborn)], grace_ms);
    let id = wait_for_worker(&db.registry, "w1").await;
    let mut events = db.registry.subscribe();

    let task = uuid::Uuid::new_v4();
    db.registry
        .start_task(id, task, "dep", "stubborn", &[])
        .unwrap();
    assert_eq!(
        next_status(&mut events, task).await,
        (TaskState::Running, None)
    );
    let stopped_at = Instant::now();
    db.registry.stop_task(id, task).unwrap();
    let (state, error) = next_status(&mut events, task).await;
    assert!(stopped_at.elapsed() >= Duration::from_millis(grace_ms));
    assert_eq!(state, TaskState::Failed);
    assert!(error.unwrap().contains("aborted"));

    worker.stop().await;
    db.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn dropped_session_cancels_tasks_and_worker_reconnects() {
    let db = TestDb::start(HEARTBEAT_MS, MISSED_LIMIT).await;
    let cancelled = Arc::new(AtomicBool::new(false));
    let worker = TestWorker::start(
        &db.url,
        "w1",
        vec![Arc::new(WaitForCancel(cancelled.clone()))],
        10_000,
    );
    let id = wait_for_worker(&db.registry, "w1").await;
    let mut events = db.registry.subscribe();

    let task = uuid::Uuid::new_v4();
    db.registry
        .start_task(id, task, "dep", "wait", &[])
        .unwrap();
    assert_eq!(
        next_status(&mut events, task).await,
        (TaskState::Running, None)
    );

    // The node drops the session.
    assert!(db.registry.remove(id));
    wait_until(|| cancelled.load(Ordering::SeqCst), TIMEOUT).await;

    // The worker re-registers as a new worker.
    wait_until(
        || {
            db.registry
                .workers()
                .iter()
                .any(|w| w.name == "w1" && w.id != id)
        },
        TIMEOUT,
    )
    .await;
    assert!(db.registry.get(id).is_none());
    assert_eq!(db.registry.workers().len(), 1);

    worker.stop().await;
    db.stop().await;
}
