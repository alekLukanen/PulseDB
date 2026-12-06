//! Task scheduler end-to-end: an in-process node and workers running test functions.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arrow::datatypes::SchemaRef;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use common::*;
use pulse::pulse_db::catalog::TaskState;
use pulse::pulse_db::scheduler::task_scheduler::{DeploymentInfo, TaskEvent};
use pulse::pulse_worker::function::{ArgType, ScalarValue, TaskContext, TaskError, TaskFunction};
use pulse::pulse_worker::worker::instance::WorkerError;

const HEARTBEAT_MS: u64 = 50;
const MISSED_LIMIT: u32 = 3;

/// Counts the tasks running on one worker and the most that ran at once.
#[derive(Default)]
struct Load {
    running: AtomicUsize,
    peak: AtomicUsize,
    starts: AtomicUsize,
}

/// `sleeper(n)` runs until cancelled.
struct Sleeper {
    load: Arc<Load>,
}

impl Sleeper {
    fn create() -> (Arc<dyn TaskFunction>, Arc<Load>) {
        let load = Arc::new(Load::default());
        (Arc::new(Self { load: load.clone() }), load)
    }
}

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
        self.load.starts.fetch_add(1, Ordering::SeqCst);
        let now = self.load.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.load.peak.fetch_max(now, Ordering::SeqCst);
        ct.cancelled().await;
        self.load.running.fetch_sub(1, Ordering::SeqCst);
        Ok(())
    }
}

/// Same name as [`Sleeper`] but a different signature.
struct OtherSleeper;

#[tonic::async_trait]
impl TaskFunction for OtherSleeper {
    fn name(&self) -> &str {
        "sleeper"
    }
    fn arg_types(&self) -> Vec<ArgType> {
        vec![ArgType::Utf8]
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

/// `fail()` returns an error right away.
struct Fail;

#[tonic::async_trait]
impl TaskFunction for Fail {
    fn name(&self) -> &str {
        "fail"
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
        Err(TaskError::Failed("boom".to_string()))
    }
}

/// `done()` returns `Ok` right away.
struct Done {
    starts: Arc<AtomicUsize>,
}

#[tonic::async_trait]
impl TaskFunction for Done {
    fn name(&self) -> &str {
        "done"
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
        self.starts.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

fn sleeper_args(n: usize) -> Vec<Vec<ScalarValue>> {
    (0..n).map(|i| vec![ScalarValue::Int64(i as i64)]).collect()
}

fn states(info: &DeploymentInfo) -> Vec<TaskState> {
    info.tasks.iter().map(|t| t.state).collect()
}

fn count(info: &DeploymentInfo, state: TaskState) -> usize {
    info.tasks.iter().filter(|t| t.state == state).count()
}

async fn wait_for_deployment(db: &TestDb, name: &str, cond: impl Fn(&DeploymentInfo) -> bool) {
    wait_until(
        || db.scheduler.deployment(name).as_ref().is_some_and(&cond),
        TIMEOUT,
    )
    .await;
}

#[tokio::test]
async fn tasks_spread_to_least_loaded_worker_within_max_tasks() {
    let db = TestDb::start(HEARTBEAT_MS, MISSED_LIMIT).await;
    let (f1, load1) = Sleeper::create();
    let (f2, load2) = Sleeper::create();
    let w1 = TestWorker::start_with_max_tasks(&db.url, "w1", vec![f1], 1000, 2);
    let w2 = TestWorker::start_with_max_tasks(&db.url, "w2", vec![f2], 1000, 3);
    let id1 = wait_for_worker(&db.registry, "w1").await;
    let id2 = wait_for_worker(&db.registry, "w2").await;

    db.scheduler
        .create_deployment("d", "sleeper", sleeper_args(4))
        .unwrap();
    wait_until(
        || load1.running.load(Ordering::SeqCst) + load2.running.load(Ordering::SeqCst) == 4,
        TIMEOUT,
    )
    .await;
    // Least loaded first, so both workers run two tasks.
    assert_eq!(load1.running.load(Ordering::SeqCst), 2);
    assert_eq!(load2.running.load(Ordering::SeqCst), 2);
    let info = db.scheduler.deployment("d").unwrap();
    assert_eq!(count(&info, TaskState::Running), 4);
    assert_eq!(
        info.tasks.iter().filter(|t| t.worker == Some(id1)).count(),
        2
    );

    // Three more: only w2 has one slot left, so two stay pending.
    db.scheduler
        .create_deployment("e", "sleeper", sleeper_args(3))
        .unwrap();
    wait_for_deployment(&db, "e", |info| count(info, TaskState::Running) == 1).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let info = db.scheduler.deployment("e").unwrap();
    assert_eq!(count(&info, TaskState::Pending), 2);
    assert_eq!(
        info.tasks
            .iter()
            .find(|t| t.worker.is_some())
            .unwrap()
            .worker,
        Some(id2)
    );
    assert!(load1.peak.load(Ordering::SeqCst) <= 2);
    assert!(load2.peak.load(Ordering::SeqCst) <= 3);
    for w in db.registry.workers() {
        assert!(w.running_tasks <= w.max_tasks as usize);
    }

    w1.stop().await;
    w2.stop().await;
    db.stop().await;
}

#[tokio::test]
async fn pending_task_starts_when_an_eligible_worker_connects() {
    let db = TestDb::start(HEARTBEAT_MS, MISSED_LIMIT).await;
    let (f1, _load1) = Sleeper::create();
    // The function is known, but the only worker has no spare capacity.
    let w1 = TestWorker::start_with_max_tasks(&db.url, "w1", vec![f1], 1000, 1);
    wait_for_worker(&db.registry, "w1").await;
    db.scheduler
        .create_deployment("busy", "sleeper", sleeper_args(1))
        .unwrap();
    wait_for_deployment(&db, "busy", |i| states(i) == vec![TaskState::Running]).await;

    db.scheduler
        .create_deployment("d", "sleeper", sleeper_args(1))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        states(&db.scheduler.deployment("d").unwrap()),
        vec![TaskState::Pending]
    );
    assert_eq!(
        db.catalog.deployment("d").unwrap().unwrap().tasks[0].state,
        TaskState::Pending
    );

    let (f2, load2) = Sleeper::create();
    let w2 = TestWorker::start(&db.url, "w2", vec![f2], 1000);
    let id2 = wait_for_worker(&db.registry, "w2").await;
    wait_for_deployment(&db, "d", |i| states(i) == vec![TaskState::Running]).await;
    assert_eq!(
        db.scheduler.deployment("d").unwrap().tasks[0].worker,
        Some(id2)
    );
    wait_until(|| load2.running.load(Ordering::SeqCst) == 1, TIMEOUT).await;

    w1.stop().await;
    w2.stop().await;
    db.stop().await;
}

#[tokio::test]
async fn failing_task_restarts_with_growing_delays() {
    let db = TestDb::start_with_backoff(HEARTBEAT_MS, MISSED_LIMIT, 100, 2000).await;
    let mut events = db.scheduler.subscribe();
    let w = TestWorker::start(&db.url, "w", vec![Arc::new(Fail)], 1000);
    wait_for_worker(&db.registry, "w").await;
    db.scheduler
        .create_deployment("d", "fail", vec![vec![]])
        .unwrap();

    let mut starts = Vec::new();
    tokio::time::timeout(TIMEOUT, async {
        while starts.len() < 4 {
            match events.recv().await.unwrap() {
                TaskEvent::Started { .. } => starts.push(Instant::now()),
                TaskEvent::Stopped { state, error, .. } => {
                    assert_eq!(state, TaskState::Failed);
                    assert!(error.unwrap().contains("boom"));
                }
            }
        }
    })
    .await
    .expect("four starts");

    let gaps: Vec<Duration> = starts.windows(2).map(|w| w[1] - w[0]).collect();
    assert!(gaps[0] >= Duration::from_millis(100), "{gaps:?}");
    assert!(gaps[1] >= Duration::from_millis(200), "{gaps:?}");
    assert!(gaps[2] >= Duration::from_millis(400), "{gaps:?}");
    assert!(gaps[2] > gaps[0], "{gaps:?}");
    assert!(db.scheduler.deployment("d").unwrap().tasks[0].restarts >= 3);

    w.stop().await;
    db.stop().await;
}

#[tokio::test]
async fn finished_task_is_not_restarted() {
    let db = TestDb::start_with_backoff(HEARTBEAT_MS, MISSED_LIMIT, 10, 100).await;
    let starts = Arc::new(AtomicUsize::new(0));
    let w = TestWorker::start(
        &db.url,
        "w",
        vec![Arc::new(Done {
            starts: starts.clone(),
        })],
        1000,
    );
    wait_for_worker(&db.registry, "w").await;
    db.scheduler
        .create_deployment("d", "done", vec![vec![]])
        .unwrap();
    wait_for_deployment(&db, "d", |i| states(i) == vec![TaskState::Finished]).await;

    tokio::time::sleep(Duration::from_millis(300)).await;
    let info = db.scheduler.deployment("d").unwrap();
    assert_eq!(states(&info), vec![TaskState::Finished]);
    assert_eq!(info.tasks[0].worker, None);
    assert_eq!(starts.load(Ordering::SeqCst), 1);
    // The deployment stays until dropped.
    assert_eq!(
        db.catalog.deployment("d").unwrap().unwrap().tasks[0].state,
        TaskState::Finished
    );

    w.stop().await;
    db.stop().await;
}

#[tokio::test]
async fn conflicting_registration_is_accepted_after_drop_and_disconnect() {
    let db = TestDb::start(HEARTBEAT_MS, MISSED_LIMIT).await;
    let (f, _load) = Sleeper::create();
    let old = TestWorker::start(&db.url, "old", vec![f], 1000);
    wait_for_worker(&db.registry, "old").await;
    db.scheduler
        .create_deployment("d", "sleeper", sleeper_args(1))
        .unwrap();
    wait_for_deployment(&db, "d", |i| states(i) == vec![TaskState::Running]).await;

    // The old worker leaves, but the deployment still holds the persisted signature.
    old.stop().await;
    wait_until(|| db.registry.workers().is_empty(), TIMEOUT).await;
    let rejected = TestWorker::start(&db.url, "new", vec![Arc::new(OtherSleeper)], 1000);
    let res = tokio::time::timeout(TIMEOUT, rejected.handle)
        .await
        .expect("rejected worker ends")
        .unwrap();
    match res {
        Err(WorkerError::RegistrationRejected(reason)) => assert!(reason.contains("sleeper")),
        other => panic!("expected a rejection, got {other:?}"),
    }

    db.scheduler.drop_deployment("d").unwrap();
    assert!(db.catalog.function("sleeper").unwrap().is_none());
    let new = TestWorker::start(&db.url, "new", vec![Arc::new(OtherSleeper)], 1000);
    wait_for_worker(&db.registry, "new").await;
    assert_eq!(
        db.catalog.function("sleeper").unwrap().unwrap().arg_types,
        vec![pulse::pulse_db::catalog::ArgType::Utf8]
    );

    new.stop().await;
    db.stop().await;
}

#[tokio::test]
async fn stopped_worker_tasks_move_to_another_worker() {
    let db = TestDb::start(HEARTBEAT_MS, MISSED_LIMIT).await;
    let mut events = db.scheduler.subscribe();
    let (f1, load1) = Sleeper::create();
    let w1 = TestWorker::start(&db.url, "w1", vec![f1], 1000);
    let id1 = wait_for_worker(&db.registry, "w1").await;
    db.scheduler
        .create_deployment("d", "sleeper", sleeper_args(3))
        .unwrap();
    wait_until(|| load1.running.load(Ordering::SeqCst) == 3, TIMEOUT).await;

    let (f2, load2) = Sleeper::create();
    let w2 = TestWorker::start(&db.url, "w2", vec![f2], 1000);
    let id2 = wait_for_worker(&db.registry, "w2").await;
    // The worker shuts down: its session ends and its tasks are cancelled.
    w1.stop().await;

    wait_for_deployment(&db, "d", |i| {
        i.tasks
            .iter()
            .all(|t| t.state == TaskState::Running && t.worker == Some(id2))
    })
    .await;
    wait_until(|| load2.running.load(Ordering::SeqCst) == 3, TIMEOUT).await;

    let mut lost = 0;
    while let Ok(event) = events.try_recv() {
        if let TaskEvent::Stopped {
            worker_id,
            state: TaskState::Pending,
            ..
        } = event
        {
            assert_eq!(worker_id, id1);
            lost += 1;
        }
    }
    assert_eq!(lost, 3);

    w2.stop().await;
    db.stop().await;
}

#[tokio::test]
async fn drop_deployment_stops_tasks_and_removes_it_from_the_catalog() {
    let db = TestDb::start(HEARTBEAT_MS, MISSED_LIMIT).await;
    let (f, load) = Sleeper::create();
    let w = TestWorker::start(&db.url, "w", vec![f], 1000);
    wait_for_worker(&db.registry, "w").await;
    db.scheduler
        .create_deployment("d", "sleeper", sleeper_args(3))
        .unwrap();
    wait_until(|| load.running.load(Ordering::SeqCst) == 3, TIMEOUT).await;
    assert_eq!(db.catalog.deployment("d").unwrap().unwrap().tasks.len(), 3);

    db.scheduler.drop_deployment("d").unwrap();
    wait_until(|| load.running.load(Ordering::SeqCst) == 0, TIMEOUT).await;
    assert!(db.catalog.deployment("d").unwrap().is_none());
    assert!(db.scheduler.deployment("d").is_none());
    assert!(db.scheduler.deployments().is_empty());
    wait_until(|| db.registry.workers()[0].running_tasks == 0, TIMEOUT).await;
    // Nothing is restarted after the drop.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(load.starts.load(Ordering::SeqCst), 3);

    w.stop().await;
    db.stop().await;
}
