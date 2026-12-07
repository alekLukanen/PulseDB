//! Places deployment tasks on workers and keeps them running (see `docs/ARCHITECTURE.md` §7).

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use thiserror::Error;
use tokio::sync::{broadcast, mpsc, Notify};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::pulse_db::catalog::{self, Catalog, CatalogError, TaskState, TaskUpdate};
use crate::pulse_db::exchange::{Exchange, ExchangeRegistry};
use crate::pulse_db::input::{InputError, InputRouter, DEFAULT_TASK_INPUT_BUFFER_BATCHES};
use crate::pulse_db::rpc::v1::convert::TaskState as ReportedState;
use crate::pulse_db::scheduler::convert::{
    scalar_from_catalog, scalar_to_catalog, signature_from_catalog,
};
use crate::pulse_db::scheduler::registry::{RegistryError, RegistryEvent, WorkerRegistry};
use crate::pulse_worker::function::{ArgType, ScalarValue};

/// Capacity of the task event channel. Slow subscribers miss events (see
/// [`broadcast::Receiver`]).
const EVENT_CAPACITY: usize = 1024;

#[derive(Debug, Clone)]
pub struct SchedulerConfig {
    /// Delay before a failed task is restarted the first time; doubles per failure.
    pub restart_backoff_base: Duration,
    /// Cap on the restart delay. A task that runs this long resets its backoff.
    pub restart_backoff_max: Duration,
    /// Size of each running task's input queue, in batches.
    pub task_input_buffer_batches: usize,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            restart_backoff_base: Duration::from_millis(1000),
            restart_backoff_max: Duration::from_millis(60000),
            task_input_buffer_batches: DEFAULT_TASK_INPUT_BUFFER_BATCHES,
        }
    }
}

impl SchedulerConfig {
    /// Delay before the restart that follows `failures` earlier consecutive failures:
    /// `base * 2^failures`, capped at the max.
    pub fn backoff(&self, failures: u32) -> Duration {
        let factor = 1u32.checked_shl(failures).unwrap_or(u32::MAX);
        self.restart_backoff_base
            .saturating_mul(factor)
            .min(self.restart_backoff_max)
    }

    /// The restart delay after a failure, and the new consecutive failure count. A task that
    /// ran for at least the max delay starts over at the base delay.
    pub fn next_failure(&self, failures: u32, ran_for: Duration) -> (Duration, u32) {
        let failures = if ran_for >= self.restart_backoff_max {
            0
        } else {
            failures
        };
        (self.backoff(failures), failures.saturating_add(1))
    }
}

#[derive(Debug, Error)]
pub enum SchedulerError {
    #[error("deployment name must be non-empty")]
    EmptyDeploymentName,
    #[error("deployment {0} must have at least one task")]
    NoTasks(String),
    #[error("deployment {0} already exists")]
    DeploymentExists(String),
    #[error("deployment {0} not found")]
    DeploymentNotFound(String),
    #[error("function {0} is not registered")]
    UnknownFunction(String),
    #[error("task {task} of function {function} expects args {expected:?}, got {actual:?}")]
    ArgTypeMismatch {
        function: String,
        task: usize,
        expected: Vec<ArgType>,
        actual: Vec<ArgType>,
    },
    #[error("task {task_id} is not running on worker {worker_id}")]
    TaskNotRunning { task_id: Uuid, worker_id: Uuid },
    #[error("function {0} has no output schema")]
    NoOutputSchema(String),
    #[error("deployment {0} has no exchange")]
    NoExchange(String),
    #[error("function {0} has no input schema")]
    NoInputSchema(String),
    #[error(transparent)]
    Input(#[from] InputError),
    #[error("catalog error: {0}")]
    Catalog(#[from] CatalogError),
}

/// Where a running task's output goes; see [`TaskScheduler::task_output`].
#[derive(Clone)]
pub struct TaskOutput {
    pub deployment: String,
    /// The function's output schema; published batches must have its fields.
    pub output_schema: SchemaRef,
    pub exchange: Arc<dyn Exchange>,
    /// Cancelled once the task stops running on the worker (it finished, failed or was
    /// stopped, its worker was lost, or its deployment was dropped).
    pub stopped: CancellationToken,
}

/// The input queue of a running task; see [`TaskScheduler::task_input`].
pub struct TaskInput {
    pub deployment: String,
    /// The function's input schema; every queued batch has its fields.
    pub input_schema: SchemaRef,
    /// Batches routed to the task. Ends once the task's queue is removed.
    pub receiver: mpsc::Receiver<RecordBatch>,
    /// Cancelled once the task stops running on the worker.
    pub stopped: CancellationToken,
}

/// A deployment's output stream; see [`TaskScheduler::deployment_output`].
#[derive(Clone)]
pub struct DeploymentOutput {
    pub function: String,
    /// The function's output schema; every batch in the exchange has its fields.
    pub output_schema: SchemaRef,
    pub exchange: Arc<dyn Exchange>,
}

/// A task lifecycle change on a worker.
#[derive(Debug, Clone, PartialEq)]
pub enum TaskEvent {
    /// `StartTask` was sent to the worker.
    Started {
        deployment: String,
        task_id: Uuid,
        worker_id: Uuid,
    },
    /// The task no longer runs on the worker. `state` is the task's new state: `Finished`,
    /// `Failed`, `Pending` (the worker was lost) or `Stopped` (the deployment was dropped).
    Stopped {
        deployment: String,
        task_id: Uuid,
        worker_id: Uuid,
        state: TaskState,
        error: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct TaskInfo {
    pub task_id: Uuid,
    pub args: Vec<ScalarValue>,
    pub state: TaskState,
    /// Worker the task runs on, if any.
    pub worker: Option<Uuid>,
    /// Times the task was restarted after a failure.
    pub restarts: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DeploymentInfo {
    pub name: String,
    pub function: String,
    pub tasks: Vec<TaskInfo>,
}

struct TaskEntry {
    deployment: String,
    function: String,
    args: Vec<ScalarValue>,
    state: TaskState,
    worker: Option<Uuid>,
    restarts: u32,
    /// Consecutive failures, for the backoff.
    failures: u32,
    started_at: Option<Instant>,
    /// When a `Failed` task becomes `Pending` again.
    retry_at: Option<Instant>,
    /// Set while the task runs on a worker; cancelled when it stops running there.
    running: Option<CancellationToken>,
    /// The deployment's input router; holds the task's input queue while it runs.
    input: Arc<InputRouter>,
}

impl TaskEntry {
    /// Marks the task as no longer running on its worker and removes its input queue.
    fn stop_running(&mut self, task_id: Uuid) {
        if let Some(ct) = self.running.take() {
            ct.cancel();
        }
        self.input.remove_task(task_id);
    }
}

struct DeploymentEntry {
    function: String,
    output_schema: Option<SchemaRef>,
    input: Arc<InputRouter>,
    tasks: Vec<Uuid>,
}

#[derive(Default)]
struct State {
    deployments: BTreeMap<String, DeploymentEntry>,
    tasks: HashMap<Uuid, TaskEntry>,
    /// Tasks whose state or worker changed since the catalog was last updated.
    dirty: Vec<Uuid>,
}

struct Inner {
    registry: WorkerRegistry,
    catalog: Arc<Catalog>,
    exchanges: Arc<ExchangeRegistry>,
    config: SchedulerConfig,
    state: Mutex<State>,
    events: broadcast::Sender<TaskEvent>,
    wake: Notify,
    /// Subscribed at construction so no registry event is missed before `run` starts.
    registry_events: Mutex<Option<broadcast::Receiver<RegistryEvent>>>,
}

/// Creates, drops and lists deployments, and places their tasks on workers. Cheap to clone.
/// Placement, restarts and rescheduling happen in [`TaskScheduler::run`].
#[derive(Clone)]
pub struct TaskScheduler {
    inner: Arc<Inner>,
}

impl TaskScheduler {
    /// Each deployment gets an exchange in `exchanges` while it exists.
    pub fn new(
        registry: WorkerRegistry,
        catalog: Arc<Catalog>,
        exchanges: Arc<ExchangeRegistry>,
        config: SchedulerConfig,
    ) -> Self {
        let (events, _) = broadcast::channel(EVENT_CAPACITY);
        let registry_events = registry.subscribe();
        Self {
            inner: Arc::new(Inner {
                registry,
                catalog,
                exchanges,
                config,
                state: Mutex::new(State::default()),
                events,
                wake: Notify::new(),
                registry_events: Mutex::new(Some(registry_events)),
            }),
        }
    }

    /// The registry of connected workers.
    pub fn registry(&self) -> &WorkerRegistry {
        &self.inner.registry
    }

    /// The deployments' exchanges, keyed by deployment name.
    pub fn exchanges(&self) -> &Arc<ExchangeRegistry> {
        &self.inner.exchanges
    }

    /// Receives every task event emitted after this call.
    pub fn subscribe(&self) -> broadcast::Receiver<TaskEvent> {
        self.inner.events.subscribe()
    }

    /// Creates a deployment of `function` with one task per entry of `task_args`, and its
    /// exchange. The function must have a signature in the catalog and every arg list must match
    /// its arg types. The tasks start `Pending` and are placed by [`TaskScheduler::run`].
    pub fn create_deployment(
        &self,
        name: &str,
        function: &str,
        task_args: Vec<Vec<ScalarValue>>,
    ) -> Result<DeploymentInfo, SchedulerError> {
        if name.is_empty() {
            return Err(SchedulerError::EmptyDeploymentName);
        }
        if task_args.is_empty() {
            return Err(SchedulerError::NoTasks(name.to_string()));
        }
        let func = self
            .inner
            .catalog
            .function(function)?
            .ok_or_else(|| SchedulerError::UnknownFunction(function.to_string()))?;
        let sig = signature_from_catalog(&func);
        for (i, args) in task_args.iter().enumerate() {
            let actual: Vec<_> = args.iter().map(|a| a.arg_type()).collect();
            if actual != sig.arg_types {
                return Err(SchedulerError::ArgTypeMismatch {
                    function: function.to_string(),
                    task: i,
                    expected: sig.arg_types.clone(),
                    actual,
                });
            }
        }

        let tasks: Vec<(Uuid, Vec<ScalarValue>)> = task_args
            .into_iter()
            .map(|args| (Uuid::new_v4(), args))
            .collect();
        let deployment = catalog::Deployment {
            name: name.to_string(),
            function: function.to_string(),
            tasks: tasks
                .iter()
                .map(|(task_id, args)| catalog::Task {
                    task_id: *task_id,
                    args: args.iter().map(scalar_to_catalog).collect(),
                    state: TaskState::Pending,
                    worker: None,
                })
                .collect(),
        };

        let mut state = self.lock();
        if state.deployments.contains_key(name) {
            return Err(SchedulerError::DeploymentExists(name.to_string()));
        }
        match self
            .inner
            .catalog
            .create_deployment_with_function(func, deployment)
        {
            Ok(()) => {}
            Err(CatalogError::DeploymentExists(name)) => {
                return Err(SchedulerError::DeploymentExists(name))
            }
            Err(err) => return Err(err.into()),
        }
        let input = Arc::new(InputRouter::new(
            name,
            sig.input_schema.clone(),
            self.inner.config.task_input_buffer_batches,
        ));
        let mut ids = Vec::with_capacity(tasks.len());
        for (task_id, args) in tasks {
            ids.push(task_id);
            state.tasks.insert(
                task_id,
                TaskEntry {
                    deployment: name.to_string(),
                    function: function.to_string(),
                    args,
                    state: TaskState::Pending,
                    worker: None,
                    restarts: 0,
                    failures: 0,
                    started_at: None,
                    retry_at: None,
                    running: None,
                    input: input.clone(),
                },
            );
        }
        state.deployments.insert(
            name.to_string(),
            DeploymentEntry {
                function: function.to_string(),
                output_schema: sig.output_schema.clone(),
                input,
                tasks: ids,
            },
        );
        if let Err(err) = self.inner.exchanges.create(name) {
            warn!("exchange of deployment {}: {}", name, err);
        }
        let info = deployment_info(&state, name).expect("deployment was just inserted");
        drop(state);
        info!(
            "created deployment {} of {} with {} task(s)",
            name,
            function,
            info.tasks.len()
        );
        self.inner.wake.notify_one();
        Ok(info)
    }

    /// Re-creates the deployments recorded in the catalog by an earlier run of the node (see
    /// `docs/ARCHITECTURE.md` §11): each gets its input router and exchange back, and every
    /// task that had not finished becomes `Pending` with no worker, so [`TaskScheduler::run`]
    /// places it once a worker that registered the function connects. `Finished` tasks stay
    /// finished (they are never restarted). The new task states are recorded in the catalog.
    /// Deployments already known here are skipped. Returns the names of the restored
    /// deployments.
    pub fn restore(&self) -> Result<Vec<String>, SchedulerError> {
        let catalog_state = self.inner.catalog.snapshot()?;
        let mut state = self.lock();
        let mut restored = Vec::new();
        for deployment in catalog_state.deployments.into_values() {
            let name = deployment.name;
            if state.deployments.contains_key(&name) {
                continue;
            }
            let Some(func) = catalog_state.functions.get(&deployment.function) else {
                warn!(
                    "cannot restore deployment {}: function {} is not in the catalog",
                    name, deployment.function
                );
                continue;
            };
            let sig = signature_from_catalog(func);
            let input = Arc::new(InputRouter::new(
                &name,
                sig.input_schema.clone(),
                self.inner.config.task_input_buffer_batches,
            ));
            let mut ids = Vec::with_capacity(deployment.tasks.len());
            for task in deployment.tasks {
                let task_state = match task.state {
                    TaskState::Finished => TaskState::Finished,
                    _ => TaskState::Pending,
                };
                if task_state != task.state || task.worker.is_some() {
                    state.dirty.push(task.task_id);
                }
                ids.push(task.task_id);
                state.tasks.insert(
                    task.task_id,
                    TaskEntry {
                        deployment: name.clone(),
                        function: deployment.function.clone(),
                        args: task.args.iter().map(scalar_from_catalog).collect(),
                        state: task_state,
                        worker: None,
                        restarts: 0,
                        failures: 0,
                        started_at: None,
                        retry_at: None,
                        running: None,
                        input: input.clone(),
                    },
                );
            }
            state.deployments.insert(
                name.clone(),
                DeploymentEntry {
                    function: deployment.function.clone(),
                    output_schema: sig.output_schema.clone(),
                    input,
                    tasks: ids,
                },
            );
            if let Err(err) = self.inner.exchanges.create(&name) {
                warn!("exchange of deployment {}: {}", name, err);
            }
            info!("restored deployment {} of {}", name, deployment.function);
            restored.push(name);
        }
        self.flush(&mut state);
        drop(state);
        self.inner.wake.notify_one();
        Ok(restored)
    }

    /// Sends `StopTask` for every running task of the deployment, closes its input router,
    /// closes and removes its exchange and removes it from the catalog. Its function's signature is forgotten if
    /// nothing else uses it.
    pub fn drop_deployment(&self, name: &str) -> Result<(), SchedulerError> {
        let mut state = self.lock();
        let known = state.deployments.contains_key(name);
        match self.inner.catalog.drop_deployment(name) {
            Ok(_) => {}
            // Kept in memory after the catalog lost it (e.g. a catalog write failed).
            Err(CatalogError::DeploymentNotFound(_)) if known => {}
            Err(CatalogError::DeploymentNotFound(name)) => {
                return Err(SchedulerError::DeploymentNotFound(name))
            }
            Err(err) => return Err(err.into()),
        }
        if let Some(entry) = state.deployments.remove(name) {
            entry.input.close();
            for task_id in entry.tasks {
                let Some(mut task) = state.tasks.remove(&task_id) else {
                    continue;
                };
                task.stop_running(task_id);
                let Some(worker_id) = task.worker else {
                    continue;
                };
                if let Err(err) = self.inner.registry.stop_task(worker_id, task_id) {
                    debug!("cannot stop task {}: {}", task_id, err);
                }
                self.emit(TaskEvent::Stopped {
                    deployment: name.to_string(),
                    task_id,
                    worker_id,
                    state: TaskState::Stopped,
                    error: None,
                });
            }
        }
        self.inner.exchanges.remove(name);
        drop(state);
        info!("dropped deployment {}", name);
        self.inner.registry.forget_unused_signatures();
        Ok(())
    }

    /// All deployments created since the node started, sorted by name.
    pub fn deployments(&self) -> Vec<DeploymentInfo> {
        let state = self.lock();
        state
            .deployments
            .keys()
            .filter_map(|name| deployment_info(&state, name))
            .collect()
    }

    pub fn deployment(&self, name: &str) -> Option<DeploymentInfo> {
        deployment_info(&self.lock(), name)
    }

    /// The function, output schema and exchange of deployment `name`, for consumers of its
    /// stream (live tails). Errors if the deployment is unknown, its function has no output
    /// schema or it has no exchange.
    pub fn deployment_output(&self, name: &str) -> Result<DeploymentOutput, SchedulerError> {
        let state = self.lock();
        let deployment = state
            .deployments
            .get(name)
            .ok_or_else(|| SchedulerError::DeploymentNotFound(name.to_string()))?;
        let output_schema = deployment
            .output_schema
            .clone()
            .ok_or_else(|| SchedulerError::NoOutputSchema(deployment.function.clone()))?;
        let exchange = self
            .inner
            .exchanges
            .get(name)
            .ok_or_else(|| SchedulerError::NoExchange(name.to_string()))?;
        Ok(DeploymentOutput {
            function: deployment.function.clone(),
            output_schema,
            exchange,
        })
    }

    /// The input router of deployment `name`, for inserts. Errors if the deployment is unknown
    /// or its function has no input schema.
    pub fn deployment_input(&self, name: &str) -> Result<Arc<InputRouter>, SchedulerError> {
        let state = self.lock();
        let deployment = state
            .deployments
            .get(name)
            .ok_or_else(|| SchedulerError::DeploymentNotFound(name.to_string()))?;
        if deployment.input.input_schema().is_none() {
            return Err(SchedulerError::NoInputSchema(deployment.function.clone()));
        }
        Ok(deployment.input.clone())
    }

    /// The input queue of a task that is running on `worker_id`, for its `SubscribeInput`
    /// stream. The queue can be taken once per task run.
    pub fn task_input(&self, worker_id: Uuid, task_id: Uuid) -> Result<TaskInput, SchedulerError> {
        let state = self.lock();
        let not_running = || SchedulerError::TaskNotRunning { task_id, worker_id };
        let task = state.tasks.get(&task_id).ok_or_else(not_running)?;
        let stopped = match &task.running {
            Some(ct) if task.state == TaskState::Running && task.worker == Some(worker_id) => {
                ct.clone()
            }
            _ => return Err(not_running()),
        };
        let input_schema = task
            .input
            .input_schema()
            .cloned()
            .ok_or_else(|| SchedulerError::NoInputSchema(task.function.clone()))?;
        let receiver = task.input.take_receiver(task_id)?;
        Ok(TaskInput {
            deployment: task.deployment.clone(),
            input_schema,
            receiver,
            stopped,
        })
    }

    /// The output target of a task that is running on `worker_id`, for its `PublishBatches`
    /// stream.
    pub fn task_output(
        &self,
        worker_id: Uuid,
        task_id: Uuid,
    ) -> Result<TaskOutput, SchedulerError> {
        let state = self.lock();
        let not_running = || SchedulerError::TaskNotRunning { task_id, worker_id };
        let task = state.tasks.get(&task_id).ok_or_else(not_running)?;
        let stopped = match &task.running {
            Some(ct) if task.state == TaskState::Running && task.worker == Some(worker_id) => {
                ct.clone()
            }
            _ => return Err(not_running()),
        };
        let deployment = state
            .deployments
            .get(&task.deployment)
            .ok_or_else(not_running)?;
        let output_schema = deployment
            .output_schema
            .clone()
            .ok_or_else(|| SchedulerError::NoOutputSchema(deployment.function.clone()))?;
        let exchange = self
            .inner
            .exchanges
            .get(&task.deployment)
            .ok_or_else(|| SchedulerError::NoExchange(task.deployment.clone()))?;
        Ok(TaskOutput {
            deployment: task.deployment.clone(),
            output_schema,
            exchange,
            stopped,
        })
    }

    /// Places pending tasks, restarts failed ones and reschedules tasks of lost workers until
    /// `ct` is cancelled.
    pub async fn run(&self, ct: CancellationToken) {
        let taken = self
            .inner
            .registry_events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        let mut events = taken.unwrap_or_else(|| self.inner.registry.subscribe());

        loop {
            self.tick(None);
            let next_retry = self.next_retry();
            tokio::select! {
                _ = ct.cancelled() => break,
                _ = self.inner.wake.notified() => {}
                _ = sleep_until_opt(next_retry) => {}
                event = events.recv() => match event {
                    Ok(event) => self.tick(Some(event)),
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        warn!("scheduler missed {} registry events; reconciling", n);
                        self.reconcile();
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                },
            }
        }
        self.release_tasks();
    }

    /// On shutdown: stops every running task on its worker and records it as `Pending` with
    /// no worker (a failed task as `Pending` too), so the catalog says what the next start
    /// will do with it.
    fn release_tasks(&self) {
        let mut state = self.lock();
        let State { tasks, dirty, .. } = &mut *state;
        for (task_id, task) in tasks.iter_mut() {
            if !matches!(task.state, TaskState::Running | TaskState::Failed) {
                continue;
            }
            if let Some(worker_id) = task.worker {
                if let Err(err) = self.inner.registry.stop_task(worker_id, *task_id) {
                    debug!("cannot stop task {}: {}", task_id, err);
                }
            }
            task.state = TaskState::Pending;
            task.worker = None;
            task.started_at = None;
            task.retry_at = None;
            task.stop_running(*task_id);
            dirty.push(*task_id);
        }
        self.flush(&mut state);
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.inner.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn emit(&self, event: TaskEvent) {
        // An error only means there are no subscribers.
        let _ = self.inner.events.send(event);
    }

    fn next_retry(&self) -> Option<Instant> {
        self.lock().tasks.values().filter_map(|t| t.retry_at).min()
    }

    /// Applies `event`, makes due failed tasks pending, places pending tasks and records the
    /// changes in the catalog.
    fn tick(&self, event: Option<RegistryEvent>) {
        let mut state = self.lock();
        match event {
            Some(RegistryEvent::WorkerLost { worker_id }) => {
                self.worker_lost(&mut state, worker_id)
            }
            Some(RegistryEvent::TaskStatus {
                worker_id,
                task_id,
                state: reported,
                error,
            }) => self.task_status(&mut state, worker_id, task_id, reported, error),
            Some(RegistryEvent::WorkerRegistered { .. }) | None => {}
        }
        self.promote_due(&mut state);
        self.place_pending(&mut state);
        self.flush(&mut state);
    }

    /// Treats running tasks whose worker is no longer connected as lost.
    fn reconcile(&self) {
        let connected: Vec<Uuid> = self
            .inner
            .registry
            .workers()
            .into_iter()
            .map(|w| w.id)
            .collect();
        let mut state = self.lock();
        let mut lost: Vec<Uuid> = state
            .tasks
            .values()
            .filter(|t| t.state == TaskState::Running)
            .filter_map(|t| t.worker)
            .filter(|w| !connected.contains(w))
            .collect();
        lost.sort();
        lost.dedup();
        for worker_id in lost {
            self.worker_lost(&mut state, worker_id);
        }
        drop(state);
        self.tick(None);
    }

    fn worker_lost(&self, state: &mut State, worker_id: Uuid) {
        let mut moved = Vec::new();
        for (task_id, task) in state.tasks.iter_mut() {
            if task.state == TaskState::Running && task.worker == Some(worker_id) {
                task.state = TaskState::Pending;
                task.worker = None;
                task.started_at = None;
                task.stop_running(*task_id);
                moved.push((*task_id, task.deployment.clone()));
            }
        }
        if !moved.is_empty() {
            info!(
                "worker {} lost; rescheduling {} task(s)",
                worker_id,
                moved.len()
            );
        }
        for (task_id, deployment) in moved {
            state.dirty.push(task_id);
            self.emit(TaskEvent::Stopped {
                deployment,
                task_id,
                worker_id,
                state: TaskState::Pending,
                error: Some("worker lost".to_string()),
            });
        }
    }

    fn task_status(
        &self,
        state: &mut State,
        worker_id: Uuid,
        task_id: Uuid,
        reported: ReportedState,
        error: Option<String>,
    ) {
        let Some(task) = state.tasks.get_mut(&task_id) else {
            return;
        };
        // Ignore reports for a placement the scheduler has already moved on from.
        if task.state != TaskState::Running || task.worker != Some(worker_id) {
            return;
        }
        let now = Instant::now();
        match reported {
            ReportedState::Running => return,
            ReportedState::Finished => {
                info!("task {} of {} finished", task_id, task.deployment);
                task.state = TaskState::Finished;
            }
            ReportedState::Failed => {
                let ran_for = task
                    .started_at
                    .map(|s| now.saturating_duration_since(s))
                    .unwrap_or_default();
                let (delay, failures) = self.inner.config.next_failure(task.failures, ran_for);
                task.failures = failures;
                task.state = TaskState::Failed;
                task.retry_at = Some(now + delay);
                warn!(
                    "task {} of {} failed ({}); restarting in {:?}",
                    task_id,
                    task.deployment,
                    error.as_deref().unwrap_or("no error"),
                    delay
                );
            }
        }
        task.worker = None;
        task.started_at = None;
        task.stop_running(task_id);
        let event = TaskEvent::Stopped {
            deployment: task.deployment.clone(),
            task_id,
            worker_id,
            state: task.state,
            error,
        };
        state.dirty.push(task_id);
        self.emit(event);
    }

    fn promote_due(&self, state: &mut State) {
        let now = Instant::now();
        let State { tasks, dirty, .. } = state;
        for (task_id, task) in tasks.iter_mut() {
            if task.state == TaskState::Failed && task.retry_at.is_some_and(|at| at <= now) {
                task.state = TaskState::Pending;
                task.retry_at = None;
                task.restarts += 1;
                dirty.push(*task_id);
            }
        }
    }

    /// Places each pending task on the eligible worker running the fewest tasks, ties broken
    /// by worker id. A worker is eligible if it registered the function and runs fewer than
    /// `max_tasks` tasks.
    fn place_pending(&self, state: &mut State) {
        let State {
            deployments,
            tasks,
            dirty,
        } = state;
        let pending: Vec<Uuid> = deployments
            .values()
            .flat_map(|d| d.tasks.iter())
            .filter(|id| tasks.get(id).map(|t| t.state) == Some(TaskState::Pending))
            .copied()
            .collect();
        if pending.is_empty() {
            return;
        }
        let mut workers = self.inner.registry.workers();
        let now = Instant::now();
        for task_id in pending {
            let Some(task) = tasks.get_mut(&task_id) else {
                continue;
            };
            loop {
                let Some(worker) = workers
                    .iter_mut()
                    .filter(|w| {
                        w.running_tasks < w.max_tasks as usize
                            && w.functions.iter().any(|f| f.name == task.function)
                    })
                    .min_by_key(|w| (w.running_tasks, w.id))
                else {
                    break;
                };
                match self.inner.registry.start_task(
                    worker.id,
                    task_id,
                    &task.deployment,
                    &task.function,
                    &task.args,
                ) {
                    Ok(()) => {
                        worker.running_tasks += 1;
                        task.state = TaskState::Running;
                        task.worker = Some(worker.id);
                        task.started_at = Some(now);
                        task.running = Some(CancellationToken::new());
                        task.input.add_task(task_id);
                        info!(
                            "task {} of {} placed on worker {}",
                            task_id, task.deployment, worker.id
                        );
                        dirty.push(task_id);
                        self.emit(TaskEvent::Started {
                            deployment: task.deployment.clone(),
                            task_id,
                            worker_id: worker.id,
                        });
                        break;
                    }
                    Err(err) => {
                        // Skip this worker for the rest of the pass; the task stays pending if
                        // no other worker takes it.
                        warn!(
                            "cannot start task {} on worker {}: {}",
                            task_id, worker.id, err
                        );
                        if matches!(err, RegistryError::UnknownWorker(_)) {
                            worker.max_tasks = 0;
                        } else {
                            worker.functions.retain(|f| f.name != task.function);
                        }
                    }
                }
            }
        }
    }

    /// Records the dirty tasks' states and workers in the catalog.
    fn flush(&self, state: &mut State) {
        if state.dirty.is_empty() {
            return;
        }
        let mut dirty = std::mem::take(&mut state.dirty);
        dirty.sort();
        dirty.dedup();
        let updates: Vec<TaskUpdate> = dirty
            .into_iter()
            .filter_map(|task_id| {
                state.tasks.get(&task_id).map(|t| TaskUpdate {
                    deployment: t.deployment.clone(),
                    task_id,
                    state: t.state,
                    worker: t.worker.map(|w| w.to_string()),
                })
            })
            .collect();
        if let Err(err) = self.inner.catalog.update_tasks(&updates) {
            warn!("cannot record task states in the catalog: {}", err);
        }
    }
}

async fn sleep_until_opt(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

fn deployment_info(state: &State, name: &str) -> Option<DeploymentInfo> {
    let entry = state.deployments.get(name)?;
    Some(DeploymentInfo {
        name: name.to_string(),
        function: entry.function.clone(),
        tasks: entry
            .tasks
            .iter()
            .filter_map(|id| {
                state.tasks.get(id).map(|t| TaskInfo {
                    task_id: *id,
                    args: t.args.clone(),
                    state: t.state,
                    worker: t.worker,
                    restarts: t.restarts,
                })
            })
            .collect(),
    })
}
