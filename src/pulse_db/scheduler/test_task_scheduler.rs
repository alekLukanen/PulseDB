use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::registry::*;
use super::task_scheduler::*;
use crate::pkg::test_utils::TestContext;
use crate::pulse_db::catalog::{self, Catalog, TaskState};
use crate::pulse_db::exchange::{ExchangeRegistry, DEFAULT_SUBSCRIBER_BUFFER_BATCHES};
use crate::pulse_db::input::InputError;
use crate::pulse_db::rpc::v1::convert::TaskState as Reported;
use crate::pulse_db::rpc::v1::proto::pulse::{db_message, DbMessage};
use crate::pulse_worker::function::{ArgType, FunctionSignature, ScalarValue};

const TIMEOUT: Duration = Duration::from_secs(5);

fn sig(name: &str, arg_types: Vec<ArgType>) -> FunctionSignature {
    FunctionSignature {
        name: name.to_string(),
        arg_types,
        output_schema: None,
        input_schema: None,
    }
}

type Rx = mpsc::UnboundedReceiver<Result<DbMessage, tonic::Status>>;

struct Fixture {
    _ctx: TestContext,
    catalog: Arc<Catalog>,
    registry: WorkerRegistry,
    scheduler: TaskScheduler,
    ct: CancellationToken,
}

impl Fixture {
    fn new(config: SchedulerConfig) -> Self {
        let ctx = TestContext::new();
        let catalog = Arc::new(Catalog::load(ctx.temp_dir()).unwrap());
        let registry = WorkerRegistry::with_catalog(catalog.clone());
        let scheduler = TaskScheduler::new(
            registry.clone(),
            catalog.clone(),
            Arc::new(ExchangeRegistry::new(DEFAULT_SUBSCRIBER_BUFFER_BATCHES)),
            config,
        );
        let ct = CancellationToken::new();
        let run = scheduler.clone();
        let run_ct = ct.clone();
        tokio::spawn(async move { run.run(run_ct).await });
        Self {
            _ctx: ctx,
            catalog,
            registry,
            scheduler,
            ct,
        }
    }

    fn worker(&self, max_tasks: u32, functions: Vec<FunctionSignature>) -> (uuid::Uuid, Rx) {
        let (tx, rx) = mpsc::unbounded_channel();
        let id = self
            .registry
            .register(
                "w".into(),
                max_tasks,
                functions,
                tx,
                CancellationToken::new(),
            )
            .unwrap();
        (id, rx)
    }

    fn task_states(&self, deployment: &str) -> Vec<TaskState> {
        self.scheduler
            .deployment(deployment)
            .unwrap()
            .tasks
            .iter()
            .map(|t| t.state)
            .collect()
    }

    async fn wait_for(&self, mut cond: impl FnMut(&Self) -> bool) {
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        while !cond(self) {
            assert!(tokio::time::Instant::now() < deadline, "condition not met");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.ct.cancel();
    }
}

/// Next `StartTask` task id sent to a fake worker.
async fn next_start(rx: &mut Rx) -> uuid::Uuid {
    loop {
        let msg = tokio::time::timeout(TIMEOUT, rx.recv())
            .await
            .expect("message within timeout")
            .expect("channel open")
            .unwrap();
        if let Some(db_message::Msg::StartTask(s)) = msg.msg {
            return s.task_id.parse().unwrap();
        }
    }
}

#[test]
fn backoff_doubles_and_caps() {
    let config = SchedulerConfig {
        restart_backoff_base: Duration::from_millis(1000),
        restart_backoff_max: Duration::from_millis(60000),
        ..SchedulerConfig::default()
    };
    let delays: Vec<_> = (0..8).map(|n| config.backoff(n).as_millis()).collect();
    assert_eq!(
        delays,
        vec![1000, 2000, 4000, 8000, 16000, 32000, 60000, 60000]
    );
    assert_eq!(config.backoff(200), Duration::from_millis(60000));
}

#[test]
fn backoff_resets_after_running_for_the_max() {
    let config = SchedulerConfig::default();
    assert_eq!(
        config.next_failure(3, Duration::from_secs(1)),
        (Duration::from_millis(8000), 4)
    );
    assert_eq!(
        config.next_failure(3, Duration::from_secs(60)),
        (Duration::from_millis(1000), 1)
    );
}

#[tokio::test]
async fn create_validates_function_and_args() {
    let f = Fixture::new(SchedulerConfig::default());
    assert!(matches!(
        f.scheduler.create_deployment("d", "f", vec![vec![]]),
        Err(SchedulerError::UnknownFunction(_))
    ));
    let (_w, _rx) = f.worker(2, vec![sig("f", vec![ArgType::Int64])]);
    assert!(matches!(
        f.scheduler.create_deployment("", "f", vec![]),
        Err(SchedulerError::EmptyDeploymentName)
    ));
    assert!(matches!(
        f.scheduler.create_deployment("d", "f", vec![]),
        Err(SchedulerError::NoTasks(_))
    ));
    assert!(matches!(
        f.scheduler
            .create_deployment("d", "f", vec![vec![ScalarValue::Bool(true)]]),
        Err(SchedulerError::ArgTypeMismatch { task: 0, .. })
    ));
    f.scheduler
        .create_deployment("d", "f", vec![vec![ScalarValue::Int64(1)]])
        .unwrap();
    assert!(matches!(
        f.scheduler
            .create_deployment("d", "f", vec![vec![ScalarValue::Int64(1)]]),
        Err(SchedulerError::DeploymentExists(_))
    ));
    let deployment = f.catalog.deployment("d").unwrap().unwrap();
    assert_eq!(deployment.function, "f");
    assert_eq!(
        deployment.tasks[0].args,
        vec![catalog::ScalarValue::Int64(1)]
    );
}

#[tokio::test]
async fn placement_prefers_least_loaded_then_lowest_id() {
    let f = Fixture::new(SchedulerConfig::default());
    let (a, mut rx_a) = f.worker(2, vec![sig("f", vec![])]);
    let (b, mut rx_b) = f.worker(2, vec![sig("f", vec![])]);
    let (_c, _rx_c) = f.worker(8, vec![sig("other", vec![])]);
    let (low, high) = if a < b { (a, b) } else { (b, a) };

    f.scheduler
        .create_deployment("d", "f", vec![vec![]; 5])
        .unwrap();
    f.wait_for(|f| {
        f.task_states("d")
            .iter()
            .filter(|s| **s == TaskState::Running)
            .count()
            == 4
    })
    .await;

    let info = f.scheduler.deployment("d").unwrap();
    // Tasks alternate between the two workers, starting with the lower id.
    let workers: Vec<_> = info.tasks.iter().map(|t| t.worker).collect();
    assert_eq!(
        workers,
        vec![Some(low), Some(high), Some(low), Some(high), None]
    );
    assert_eq!(info.tasks[4].state, TaskState::Pending);
    for w in f.registry.workers() {
        assert!(w.running_tasks <= w.max_tasks as usize);
    }

    // Capacity frees up when a task ends, and the pending task takes it.
    let mut started = Vec::new();
    for _ in 0..2 {
        started.push(next_start(&mut rx_a).await);
        started.push(next_start(&mut rx_b).await);
    }
    f.registry
        .report_task_status(a, next_task_on(&f, a), Reported::Finished, None);
    let placed = next_start(&mut rx_a).await;
    assert_eq!(placed, info.tasks[4].task_id);
    assert!(!started.contains(&placed));

    // The catalog records task states and workers.
    f.wait_for(|f| {
        let d = f.catalog.deployment("d").unwrap().unwrap();
        d.tasks
            .iter()
            .filter(|t| t.state == TaskState::Running && t.worker.is_some())
            .count()
            == 4
            && d.tasks.iter().any(|t| t.state == TaskState::Finished)
    })
    .await;
}

fn next_task_on(f: &Fixture, worker: uuid::Uuid) -> uuid::Uuid {
    f.scheduler
        .deployment("d")
        .unwrap()
        .tasks
        .iter()
        .find(|t| t.worker == Some(worker))
        .unwrap()
        .task_id
}

#[tokio::test]
async fn failed_task_restarts_with_backoff_and_finished_is_final() {
    let f = Fixture::new(SchedulerConfig {
        restart_backoff_base: Duration::from_millis(50),
        restart_backoff_max: Duration::from_millis(400),
        ..SchedulerConfig::default()
    });
    let mut events = f.scheduler.subscribe();
    let (w, mut rx) = f.worker(1, vec![sig("f", vec![])]);
    f.scheduler
        .create_deployment("d", "f", vec![vec![]])
        .unwrap();

    let task = next_start(&mut rx).await;
    let mut last = tokio::time::Instant::now();
    let mut gaps = Vec::new();
    for _ in 0..3 {
        f.registry
            .report_task_status(w, task, Reported::Failed, Some("boom".into()));
        assert_eq!(next_start(&mut rx).await, task);
        let now = tokio::time::Instant::now();
        gaps.push(now - last);
        last = now;
    }
    assert!(gaps[0] >= Duration::from_millis(50), "{gaps:?}");
    assert!(gaps[1] >= Duration::from_millis(100), "{gaps:?}");
    assert!(gaps[2] >= Duration::from_millis(200), "{gaps:?}");
    assert_eq!(f.scheduler.deployment("d").unwrap().tasks[0].restarts, 3);

    f.registry
        .report_task_status(w, task, Reported::Finished, None);
    f.wait_for(|f| f.task_states("d") == vec![TaskState::Finished])
        .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(rx.try_recv().is_err(), "finished task was restarted");
    assert_eq!(f.task_states("d"), vec![TaskState::Finished]);

    let mut saw_failed = false;
    while let Ok(event) = events.try_recv() {
        if let TaskEvent::Stopped {
            state: TaskState::Failed,
            error,
            ..
        } = event
        {
            assert_eq!(error.as_deref(), Some("boom"));
            saw_failed = true;
        }
    }
    assert!(saw_failed);
}

#[tokio::test]
async fn lost_worker_tasks_are_rescheduled_immediately() {
    let f = Fixture::new(SchedulerConfig {
        restart_backoff_base: Duration::from_secs(60),
        restart_backoff_max: Duration::from_secs(60),
        ..SchedulerConfig::default()
    });
    let mut events = f.scheduler.subscribe();
    let (a, mut rx_a) = f.worker(4, vec![sig("f", vec![])]);
    f.scheduler
        .create_deployment("d", "f", vec![vec![]; 2])
        .unwrap();
    next_start(&mut rx_a).await;
    next_start(&mut rx_a).await;

    let (b, mut rx_b) = f.worker(4, vec![sig("f", vec![])]);
    assert!(f.registry.remove(a));
    next_start(&mut rx_b).await;
    next_start(&mut rx_b).await;
    f.wait_for(|f| {
        f.scheduler
            .deployment("d")
            .unwrap()
            .tasks
            .iter()
            .all(|t| t.worker == Some(b) && t.state == TaskState::Running)
    })
    .await;

    let mut lost = 0;
    while let Ok(event) = events.try_recv() {
        if let TaskEvent::Stopped {
            worker_id,
            state: TaskState::Pending,
            ..
        } = event
        {
            assert_eq!(worker_id, a);
            lost += 1;
        }
    }
    assert_eq!(lost, 2);
}

#[tokio::test]
async fn drop_stops_tasks_and_forgets_unused_signature() {
    let f = Fixture::new(SchedulerConfig::default());
    let (a, mut rx) = f.worker(4, vec![sig("f", vec![ArgType::Int64])]);
    f.scheduler
        .create_deployment("d", "f", vec![vec![ScalarValue::Int64(1)]])
        .unwrap();
    let task = next_start(&mut rx).await;

    // The deployment keeps the signature after the only worker leaves.
    assert!(f.registry.remove(a));
    assert!(f.catalog.function("f").unwrap().is_some());
    let (tx, _rx2) = mpsc::unbounded_channel();
    assert_eq!(
        f.registry
            .register(
                "w2".into(),
                4,
                vec![sig("f", vec![ArgType::Utf8])],
                tx,
                CancellationToken::new()
            )
            .unwrap_err(),
        RegistryError::SignatureConflict {
            function: "f".into()
        }
    );

    let (b, mut rx_b) = f.worker(4, vec![sig("f", vec![ArgType::Int64])]);
    assert_eq!(next_start(&mut rx_b).await, task);
    f.scheduler.drop_deployment("d").unwrap();
    match rx_b.recv().await.unwrap().unwrap().msg {
        Some(db_message::Msg::StopTask(s)) => assert_eq!(s.task_id, task.to_string()),
        other => panic!("unexpected {other:?}"),
    }
    assert!(f.scheduler.deployment("d").is_none());
    assert!(f.catalog.deployment("d").unwrap().is_none());
    assert!(matches!(
        f.scheduler.drop_deployment("d"),
        Err(SchedulerError::DeploymentNotFound(_))
    ));
    // Still advertised by a connected worker.
    assert!(f.catalog.function("f").unwrap().is_some());
    assert!(f.registry.remove(b));
    assert!(f.catalog.function("f").unwrap().is_none());
    f.worker(4, vec![sig("f", vec![ArgType::Utf8])]);
}

fn input_sig(name: &str) -> FunctionSignature {
    FunctionSignature {
        name: name.to_string(),
        arg_types: vec![],
        output_schema: None,
        input_schema: Some(crate::pkg::test_utils::test_schema()),
    }
}

#[tokio::test]
async fn running_tasks_get_input_queues_until_they_stop() {
    let f = Fixture::new(SchedulerConfig::default());
    let (w, mut rx) = f.worker(4, vec![input_sig("f"), sig("g", vec![])]);
    f.scheduler
        .create_deployment("d", "f", vec![vec![]; 2])
        .unwrap();
    f.scheduler
        .create_deployment("e", "g", vec![vec![]])
        .unwrap();
    let mut started = vec![next_start(&mut rx).await, next_start(&mut rx).await];
    started.push(next_start(&mut rx).await);

    let input = f.scheduler.deployment_input("d").unwrap();
    f.wait_for(|_| input.running_tasks() == 2).await;
    assert!(matches!(
        f.scheduler.deployment_input("e"),
        Err(SchedulerError::NoInputSchema(_))
    ));
    assert!(matches!(
        f.scheduler.deployment_input("missing"),
        Err(SchedulerError::DeploymentNotFound(_))
    ));

    // Inserted batches reach the tasks' queues round-robin.
    let ids = input.task_ids();
    let mut receivers: Vec<_> = ids
        .iter()
        .map(|id| f.scheduler.task_input(w, *id).unwrap().receiver)
        .collect();
    assert!(matches!(
        f.scheduler.task_input(w, ids[0]),
        Err(SchedulerError::Input(InputError::AlreadySubscribed(_)))
    ));
    assert!(matches!(
        f.scheduler.task_input(uuid::Uuid::new_v4(), ids[0]),
        Err(SchedulerError::TaskNotRunning { .. })
    ));
    let batch = crate::pkg::test_utils::test_batch();
    input.send(batch.clone()).await.unwrap();
    input.send(batch.clone()).await.unwrap();
    assert!(receivers[0].try_recv().is_ok());
    assert!(receivers[1].try_recv().is_ok());

    // A task that stops loses its queue and its subscription ends.
    f.registry
        .report_task_status(w, ids[0], Reported::Finished, None);
    f.wait_for(|_| input.running_tasks() == 1).await;
    assert!(receivers[0].recv().await.is_none());

    // Dropping the deployment closes the router.
    f.scheduler.drop_deployment("d").unwrap();
    assert!(input.is_closed());
    assert!(receivers[1].recv().await.is_none());
    assert!(matches!(
        input.send(batch).await,
        Err(InputError::Closed(_))
    ));
}

#[tokio::test]
async fn shutdown_leaves_tasks_pending_and_restore_places_them_again() {
    let f = Fixture::new(SchedulerConfig::default());
    let (a, mut rx) = f.worker(4, vec![sig("f", vec![ArgType::Int64])]);
    f.scheduler
        .create_deployment(
            "d",
            "f",
            vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]],
        )
        .unwrap();
    let first = next_start(&mut rx).await;
    let second = next_start(&mut rx).await;
    f.wait_for(|f| f.task_states("d") == vec![TaskState::Running; 2])
        .await;
    // One task finished before the node stopped: it is never restarted.
    f.registry
        .report_task_status(a, second, Reported::Finished, None);
    f.wait_for(|f| f.task_states("d").contains(&TaskState::Finished))
        .await;

    // Stopping the scheduler stops the running task and records it as pending.
    f.ct.cancel();
    match rx.recv().await.unwrap().unwrap().msg {
        Some(db_message::Msg::StopTask(s)) => assert_eq!(s.task_id, first.to_string()),
        other => panic!("unexpected {other:?}"),
    }
    let stored = |catalog: &Catalog| {
        let d = catalog.deployment("d").unwrap().unwrap();
        d.tasks
            .iter()
            .map(|t| (t.task_id, t.state, t.worker.clone()))
            .collect::<Vec<_>>()
    };
    let mut expected = vec![
        (first, TaskState::Pending, None),
        (second, TaskState::Finished, None),
    ];
    expected.sort_by_key(|t| t.0);
    let mut actual = stored(&f.catalog);
    actual.sort_by_key(|t| t.0);
    assert_eq!(actual, expected);

    // A new node on the same catalog restores the deployment with the same tasks and args.
    let catalog = Arc::new(Catalog::load(f._ctx.temp_dir()).unwrap());
    let registry = WorkerRegistry::with_catalog(catalog.clone());
    let exchanges = Arc::new(ExchangeRegistry::new(DEFAULT_SUBSCRIBER_BUFFER_BATCHES));
    let scheduler = TaskScheduler::new(
        registry.clone(),
        catalog.clone(),
        exchanges.clone(),
        SchedulerConfig::default(),
    );
    assert_eq!(scheduler.restore().unwrap(), vec!["d".to_string()]);
    assert!(exchanges.get("d").is_some());
    let info = scheduler.deployment("d").unwrap();
    assert_eq!(info.function, "f");
    let task = |id| info.tasks.iter().find(|t| t.task_id == id).unwrap();
    assert_eq!(task(first).state, TaskState::Pending);
    assert_eq!(task(first).args, vec![ScalarValue::Int64(1)]);
    assert_eq!(task(second).state, TaskState::Finished);
    // Restoring twice does nothing.
    assert!(scheduler.restore().unwrap().is_empty());

    // The pending task is placed once a worker registering the function connects.
    let ct = CancellationToken::new();
    let run = scheduler.clone();
    let run_ct = ct.clone();
    tokio::spawn(async move { run.run(run_ct).await });
    let (tx, mut rx) = mpsc::unbounded_channel();
    registry
        .register(
            "w".into(),
            4,
            vec![sig("f", vec![ArgType::Int64])],
            tx,
            CancellationToken::new(),
        )
        .unwrap();
    assert_eq!(next_start(&mut rx).await, first);
    ct.cancel();
}
