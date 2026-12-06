//! `SubscribeInput` end-to-end: batches sent through a deployment's input router reach its
//! running tasks' `recv_input`.

mod common;

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use common::functions::record_schema;
use common::*;
use pulse::pkg::test_utils::int64_batch;
use pulse::pulse_db::catalog::TaskState;
use pulse::pulse_db::exchange::SubscriberMode;
use pulse::pulse_db::input::{InputError, InputRouter};
use pulse::pulse_db::rpc::v1::proto::pulse::{
    pulse_worker_client::PulseWorkerClient, SubscribeInputRequest,
};
use pulse::pulse_worker::function::{ArgType, ScalarValue, TaskContext, TaskError, TaskFunction};

/// A batch of [`record_schema`] with ids `ids`.
fn records(ids: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        record_schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(
                ids.iter().map(|i| format!("msg {i}")).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

fn ids(batch: &RecordBatch) -> Vec<i64> {
    let col = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("int64 id column");
    (0..col.len()).map(|i| col.value(i)).collect()
}

/// Waits until every task of `deployment` is running and has an input queue.
async fn wait_for_input(db: &TestDb, deployment: &str, tasks: usize) -> Arc<InputRouter> {
    let input = db
        .scheduler
        .deployment_input(deployment)
        .expect("deployment input");
    wait_until(
        || {
            input.running_tasks() == tasks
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

/// `recorder()` records `(task_id, id)` for every inserted row, until cancelled.
struct Recorder {
    seen: Arc<Mutex<Vec<(uuid::Uuid, i64)>>>,
}

#[tonic::async_trait]
impl TaskFunction for Recorder {
    fn name(&self) -> &str {
        "recorder"
    }
    fn arg_types(&self) -> Vec<ArgType> {
        vec![]
    }
    fn output_schema(&self) -> Option<SchemaRef> {
        None
    }
    fn input_schema(&self) -> Option<SchemaRef> {
        Some(record_schema())
    }
    async fn run(
        &self,
        mut ctx: TaskContext,
        _args: Vec<ScalarValue>,
        ct: CancellationToken,
    ) -> Result<(), TaskError> {
        loop {
            let batch = tokio::select! {
                _ = ct.cancelled() => return Ok(()),
                batch = ctx.recv_input() => match batch {
                    Some(batch) => batch,
                    None => return Ok(()),
                },
            };
            let task_id = ctx.task_id();
            let mut seen = self.seen.lock().unwrap();
            seen.extend(ids(&batch).into_iter().map(|id| (task_id, id)));
        }
    }
}

/// `gated()` reads one inserted batch per permit of `permits`, counting them, until cancelled.
struct Gated {
    permits: Arc<Semaphore>,
    read: Arc<AtomicUsize>,
}

#[tonic::async_trait]
impl TaskFunction for Gated {
    fn name(&self) -> &str {
        "gated"
    }
    fn arg_types(&self) -> Vec<ArgType> {
        vec![]
    }
    fn output_schema(&self) -> Option<SchemaRef> {
        None
    }
    fn input_schema(&self) -> Option<SchemaRef> {
        Some(record_schema())
    }
    async fn run(
        &self,
        mut ctx: TaskContext,
        _args: Vec<ScalarValue>,
        ct: CancellationToken,
    ) -> Result<(), TaskError> {
        loop {
            tokio::select! {
                _ = ct.cancelled() => return Ok(()),
                permit = self.permits.acquire() => permit.expect("semaphore open").forget(),
            }
            tokio::select! {
                _ = ct.cancelled() => return Ok(()),
                batch = ctx.recv_input() => match batch {
                    Some(_) => { self.read.fetch_add(1, Ordering::SeqCst); }
                    None => return Ok(()),
                },
            }
        }
    }
}

#[tokio::test]
async fn echo_receives_batches_sent_through_the_router() {
    let h = Harness::start(1).await;
    h.db.scheduler
        .create_deployment("e", "echo", vec![vec![]])
        .unwrap();
    let input = wait_for_input(&h.db, "e", 1).await;
    let mut sub =
        h.db.scheduler
            .exchanges()
            .get("e")
            .expect("exchange")
            .subscribe(SubscriberMode::Blocking)
            .unwrap();

    for n in 0..3 {
        input.send(records(&[n, n + 10])).await.unwrap();
    }
    for n in 0..3 {
        let batch = tokio::time::timeout(TIMEOUT, sub.next())
            .await
            .expect("echoed batch within timeout")
            .expect("exchange open");
        assert_eq!(batch, records(&[n, n + 10]));
    }
    h.shutdown().await;
}

#[tokio::test]
async fn batches_alternate_between_two_tasks() {
    let db = TestDb::start(50, 3).await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let worker = TestWorker::start(
        &db.url,
        "w",
        vec![Arc::new(Recorder { seen: seen.clone() })],
        1000,
    );
    wait_for_worker(&db.registry, "w").await;
    db.scheduler
        .create_deployment("r", "recorder", vec![vec![]; 2])
        .unwrap();
    let input = wait_for_input(&db, "r", 2).await;

    for id in 0..6 {
        input.send(records(&[id])).await.unwrap();
    }
    wait_until(|| seen.lock().unwrap().len() == 6, TIMEOUT).await;

    let mut by_task: HashMap<uuid::Uuid, Vec<i64>> = HashMap::new();
    for (task, id) in seen.lock().unwrap().iter() {
        by_task.entry(*task).or_default().push(*id);
    }
    let order = input.task_ids();
    assert_eq!(by_task[&order[0]], vec![0, 2, 4]);
    assert_eq!(by_task[&order[1]], vec![1, 3, 5]);

    worker.stop().await;
    db.stop().await;
}

#[tokio::test]
async fn full_queue_makes_sending_wait_until_the_task_reads() {
    let db = TestDb::start_with_input_buffer(50, 3, 1000, 60000, 1).await;
    let permits = Arc::new(Semaphore::new(0));
    let read = Arc::new(AtomicUsize::new(0));
    let worker = TestWorker::start(
        &db.url,
        "w",
        vec![Arc::new(Gated {
            permits: permits.clone(),
            read: read.clone(),
        })],
        1000,
    );
    wait_for_worker(&db.registry, "w").await;
    db.scheduler
        .create_deployment("g", "gated", vec![vec![]])
        .unwrap();
    let input = wait_for_input(&db, "g", 1).await;

    // ~16 KiB per batch, so the stream and worker buffers fill after a few batches.
    let big = records(&(0..1000).collect::<Vec<_>>());
    let mut blocked = false;
    for _ in 0..2000 {
        if tokio::time::timeout(Duration::from_millis(200), input.send(big.clone()))
            .await
            .is_err()
        {
            blocked = true;
            break;
        }
    }
    assert!(
        blocked,
        "sending never waited although the task reads nothing"
    );
    assert_eq!(read.load(Ordering::SeqCst), 0);

    let sender = input.clone();
    let mut pending = tokio::spawn(async move { sender.send(records(&[1])).await });
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut pending)
            .await
            .is_err(),
        "send must wait while the queue is full"
    );

    permits.add_permits(100_000);
    tokio::time::timeout(TIMEOUT, pending)
        .await
        .expect("send completes once the task reads")
        .unwrap()
        .unwrap();
    assert!(read.load(Ordering::SeqCst) > 0);

    worker.stop().await;
    db.stop().await;
}

#[tokio::test]
async fn sending_without_running_tasks_reports_it() {
    let h = Harness::start_with(HarnessConfig {
        max_tasks: 1,
        ..HarnessConfig::default()
    })
    .await;
    // `idle` takes the worker's only slot, so the echo task stays pending.
    h.sql("deploy idle('1 minute') as busy").await;
    wait_until(
        || {
            h.db.scheduler
                .deployment("busy")
                .is_some_and(|d| d.tasks[0].state == TaskState::Running)
        },
        TIMEOUT,
    )
    .await;
    h.db.scheduler
        .create_deployment("e", "echo", vec![vec![]])
        .unwrap();
    let input = h.db.scheduler.deployment_input("e").unwrap();
    assert!(matches!(
        input.send(records(&[1])).await,
        Err(InputError::NoRunningTasks(name)) if name == "e"
    ));
    h.shutdown().await;
}

#[tokio::test]
async fn wrong_schema_batch_is_rejected() {
    let h = Harness::start(1).await;
    h.db.scheduler
        .create_deployment("e", "echo", vec![vec![]])
        .unwrap();
    let input = wait_for_input(&h.db, "e", 1).await;
    assert!(matches!(
        input.send(int64_batch("n", &[1, 2])).await,
        Err(InputError::SchemaMismatch { .. })
    ));

    // A deployment whose function has no input schema accepts no input.
    h.db.scheduler
        .create_deployment("c", "counter", vec![vec![ScalarValue::Int64(10)]])
        .unwrap();
    assert!(h.db.scheduler.deployment_input("c").is_err());
    h.shutdown().await;
}

#[tokio::test]
async fn subscribe_input_rejects_tasks_not_running_on_the_worker() {
    let h = Harness::start(1).await;
    h.db.scheduler
        .create_deployment("e", "echo", vec![vec![]])
        .unwrap();
    let input = wait_for_input(&h.db, "e", 1).await;
    let task_id = h.db.scheduler.deployment("e").unwrap().tasks[0].task_id;
    // Once a batch comes back through echo, the worker holds the task's input stream.
    let mut sub =
        h.db.scheduler
            .exchanges()
            .get("e")
            .expect("exchange")
            .subscribe(SubscriberMode::Blocking)
            .unwrap();
    input.send(records(&[1])).await.unwrap();
    tokio::time::timeout(TIMEOUT, sub.next())
        .await
        .expect("echoed batch within timeout")
        .expect("exchange open");

    let mut client = PulseWorkerClient::connect(h.db.url.clone())
        .await
        .expect("connect");
    // Another worker id: the task does not run there.
    let status = client
        .subscribe_input(SubscribeInputRequest {
            task_id: task_id.to_string(),
            worker_id: uuid::Uuid::new_v4().to_string(),
        })
        .await
        .expect_err("rejected");
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);

    // The real worker already holds the task's input.
    let status = client
        .subscribe_input(SubscribeInputRequest {
            task_id: task_id.to_string(),
            worker_id: h.worker_ids[0].to_string(),
        })
        .await
        .expect_err("rejected");
    assert_eq!(status.code(), tonic::Code::AlreadyExists);
    h.shutdown().await;
}
