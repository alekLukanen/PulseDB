//! Shared harness for end-to-end tests: an in-process node and workers.
//!
//! [`Harness`] starts a node, `N` workers with the standard [`functions`] registered and a
//! `pulse_client`, and [`Harness::shutdown`] stops them through their `CancellationToken`s.
//! [`TestDb`] and [`TestWorker`] start the pieces on their own for tests that need custom
//! functions or settings.

#![allow(dead_code)]

pub mod functions;

use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use pulse::pkg::test_utils::TestContext;
use pulse::pulse_client::{connect, ClientError, PulseClient, SqlResult};
use pulse::pulse_db::catalog::Catalog;
use pulse::pulse_db::db::worker::config::{LogLevel as DbLogLevel, WorkerConfig as DbConfig};
use pulse::pulse_db::db::worker::instance::Worker as Db;
use pulse::pulse_db::rpc::v1::convert::TaskState;
use pulse::pulse_db::scheduler::registry::{RegistryEvent, WorkerRegistry};
use pulse::pulse_db::scheduler::task_scheduler::TaskScheduler;
use pulse::pulse_db::storage::TableStorage;
use pulse::pulse_worker::function::TaskFunction;
use pulse::pulse_worker::worker::config::{LogLevel, WorkerConfig};
use pulse::pulse_worker::worker::instance::{Worker, WorkerError};

pub const TIMEOUT: Duration = Duration::from_secs(10);

/// Polls `cond` until it is true; panics after `timeout`.
pub async fn wait_until<F: FnMut() -> bool>(mut cond: F, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    while !cond() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "condition not met within {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Polls the async `cond` until it is true; panics after `timeout`.
pub async fn wait_until_async<F, Fut>(mut cond: F, timeout: Duration)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    while !cond().await {
        assert!(
            tokio::time::Instant::now() < deadline,
            "condition not met within {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A node running in-process on a free port.
pub struct TestDb {
    pub registry: WorkerRegistry,
    pub scheduler: TaskScheduler,
    pub catalog: Arc<Catalog>,
    /// The node's table storage, for writing tables directly.
    pub storage: Arc<TableStorage>,
    /// Address for workers, e.g. `http://127.0.0.1:1234`.
    pub url: String,
    pub ct: CancellationToken,
    handle: JoinHandle<()>,
    /// Owns the node's data dir.
    _ctx: TestContext,
}

impl TestDb {
    pub async fn start(heartbeat_interval_ms: u64, heartbeat_missed_limit: u32) -> Self {
        Self::start_with_backoff(heartbeat_interval_ms, heartbeat_missed_limit, 1000, 60000).await
    }

    pub async fn start_with_backoff(
        heartbeat_interval_ms: u64,
        heartbeat_missed_limit: u32,
        restart_backoff_base_ms: u64,
        restart_backoff_max_ms: u64,
    ) -> Self {
        Self::start_with_input_buffer(
            heartbeat_interval_ms,
            heartbeat_missed_limit,
            restart_backoff_base_ms,
            restart_backoff_max_ms,
            16,
        )
        .await
    }

    /// Like [`TestDb::start_with_backoff`], with `task_input_buffer_batches` set.
    pub async fn start_with_input_buffer(
        heartbeat_interval_ms: u64,
        heartbeat_missed_limit: u32,
        restart_backoff_base_ms: u64,
        restart_backoff_max_ms: u64,
        task_input_buffer_batches: usize,
    ) -> Self {
        Self::start_with_input(
            heartbeat_interval_ms,
            heartbeat_missed_limit,
            restart_backoff_base_ms,
            restart_backoff_max_ms,
            task_input_buffer_batches,
            30000,
        )
        .await
    }

    /// Like [`TestDb::start_with_input_buffer`], with `insert_timeout_ms` set.
    pub async fn start_with_input(
        heartbeat_interval_ms: u64,
        heartbeat_missed_limit: u32,
        restart_backoff_base_ms: u64,
        restart_backoff_max_ms: u64,
        task_input_buffer_batches: usize,
        insert_timeout_ms: u64,
    ) -> Self {
        Self::start_in(
            TestContext::new(),
            heartbeat_interval_ms,
            heartbeat_missed_limit,
            restart_backoff_base_ms,
            restart_backoff_max_ms,
            task_input_buffer_batches,
            insert_timeout_ms,
        )
        .await
    }

    /// Like [`TestDb::start_with_input`], on the data dir of `ctx` (which may hold the
    /// catalog of an earlier node).
    pub async fn start_in(
        ctx: TestContext,
        heartbeat_interval_ms: u64,
        heartbeat_missed_limit: u32,
        restart_backoff_base_ms: u64,
        restart_backoff_max_ms: u64,
        task_input_buffer_batches: usize,
        insert_timeout_ms: u64,
    ) -> Self {
        // Bind port 0 and hand the listener to the node, so parallel tests never race for a
        // port between probing it and binding it.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind node listener");
        let addr = listener.local_addr().expect("node listener address");
        let db = Db::new(DbConfig {
            log_level: DbLogLevel::INFO,
            server_address: addr.to_string(),
            data_dir: ctx.temp_dir().to_string_lossy().into_owned(),
            heartbeat_interval_ms,
            heartbeat_missed_limit,
            exchange_subscriber_buffer_batches: 16,
            restart_backoff_base_ms,
            restart_backoff_max_ms,
            task_input_buffer_batches,
            insert_timeout_ms,
        })
        .expect("create db");
        let registry = db.registry().clone();
        let scheduler = db.scheduler().clone();
        let catalog = db.catalog().clone();
        let storage = db.storage().clone();
        let ct = CancellationToken::new();
        let run_ct = ct.clone();
        let handle = tokio::spawn(async move {
            db.run_with_listener(listener, run_ct)
                .await
                .expect("db run");
        });
        Self {
            registry,
            scheduler,
            catalog,
            storage,
            url: format!("http://{addr}"),
            ct,
            handle,
            _ctx: ctx,
        }
    }

    /// The node's temp data dir, removed when the `TestDb` is dropped.
    pub fn data_dir(&self) -> PathBuf {
        self._ctx.temp_dir().to_path_buf()
    }

    pub async fn stop(self) {
        self.ct.cancel();
        let _ = tokio::time::timeout(TIMEOUT, self.handle).await;
    }
}

/// A worker running in-process.
pub struct TestWorker {
    pub ct: CancellationToken,
    pub handle: JoinHandle<Result<(), WorkerError>>,
}

impl TestWorker {
    pub fn start(
        url: &str,
        name: &str,
        functions: Vec<Arc<dyn TaskFunction>>,
        task_stop_grace_ms: u64,
    ) -> Self {
        Self::start_with_max_tasks(url, name, functions, task_stop_grace_ms, 8)
    }

    pub fn start_with_max_tasks(
        url: &str,
        name: &str,
        functions: Vec<Arc<dyn TaskFunction>>,
        task_stop_grace_ms: u64,
        max_tasks: u32,
    ) -> Self {
        let mut worker = Worker::new(WorkerConfig {
            log_level: LogLevel::INFO,
            server_address: url.to_string(),
            name: name.to_string(),
            max_tasks,
            task_stop_grace_ms,
        });
        for f in functions {
            worker = worker.register(f).expect("register function");
        }
        let ct = CancellationToken::new();
        let run_ct = ct.clone();
        let handle = tokio::spawn(async move { worker.run(run_ct).await });
        Self { ct, handle }
    }

    pub async fn stop(self) {
        self.ct.cancel();
        let _ = tokio::time::timeout(TIMEOUT, self.handle).await;
    }
}

/// Waits for a connected worker named `name` and returns its id.
pub async fn wait_for_worker(registry: &WorkerRegistry, name: &str) -> uuid::Uuid {
    let mut id = None;
    wait_until(
        || {
            id = registry
                .workers()
                .into_iter()
                .find(|w| w.name == name)
                .map(|w| w.id);
            id.is_some()
        },
        TIMEOUT,
    )
    .await;
    id.unwrap()
}

/// Waits for the next status event of `task_id`.
pub async fn next_status(
    events: &mut tokio::sync::broadcast::Receiver<RegistryEvent>,
    task_id: uuid::Uuid,
) -> (TaskState, Option<String>) {
    tokio::time::timeout(TIMEOUT, async {
        loop {
            match events.recv().await.expect("registry events") {
                RegistryEvent::TaskStatus {
                    task_id: id,
                    state,
                    error,
                    ..
                } if id == task_id => return (state, error),
                _ => {}
            }
        }
    })
    .await
    .expect("task status within timeout")
}

/// Settings for [`Harness::start_with`].
#[derive(Debug, Clone)]
pub struct HarnessConfig {
    /// Number of workers, named `worker-0`..`worker-{n-1}`.
    pub workers: usize,
    pub heartbeat_interval_ms: u64,
    pub heartbeat_missed_limit: u32,
    pub restart_backoff_base_ms: u64,
    pub restart_backoff_max_ms: u64,
    pub max_tasks: u32,
    pub task_stop_grace_ms: u64,
    /// Per-task input queue size, in batches.
    pub task_input_buffer_batches: usize,
    /// One-shot insert timeout.
    pub insert_timeout_ms: u64,
}

impl Default for HarnessConfig {
    fn default() -> Self {
        Self {
            workers: 1,
            heartbeat_interval_ms: 50,
            heartbeat_missed_limit: 3,
            restart_backoff_base_ms: 1000,
            restart_backoff_max_ms: 60000,
            max_tasks: 8,
            task_stop_grace_ms: 1000,
            task_input_buffer_batches: 16,
            insert_timeout_ms: 30000,
        }
    }
}

/// A node, connected workers running the standard [`functions`] and a client.
pub struct Harness {
    pub db: TestDb,
    pub workers: Vec<TestWorker>,
    /// Ids of `workers`, in the same order.
    pub worker_ids: Vec<uuid::Uuid>,
    pub client: PulseClient,
    config: HarnessConfig,
}

impl Harness {
    /// Starts a node and `workers` workers with default settings.
    pub async fn start(workers: usize) -> Self {
        Self::start_with(HarnessConfig {
            workers,
            ..HarnessConfig::default()
        })
        .await
    }

    /// Starts a node and the workers, and waits until every worker is connected.
    pub async fn start_with(config: HarnessConfig) -> Self {
        Self::start_in(TestContext::new(), config).await
    }

    /// Like [`Harness::start_with`], with the node's data dir in `ctx`.
    async fn start_in(ctx: TestContext, config: HarnessConfig) -> Self {
        let db = TestDb::start_in(
            ctx,
            config.heartbeat_interval_ms,
            config.heartbeat_missed_limit,
            config.restart_backoff_base_ms,
            config.restart_backoff_max_ms,
            config.task_input_buffer_batches,
            config.insert_timeout_ms,
        )
        .await;
        let workers: Vec<TestWorker> = (0..config.workers)
            .map(|i| {
                TestWorker::start_with_max_tasks(
                    &db.url,
                    &Self::worker_name(i),
                    functions::all(),
                    config.task_stop_grace_ms,
                    config.max_tasks,
                )
            })
            .collect();
        let mut worker_ids = Vec::with_capacity(workers.len());
        for i in 0..workers.len() {
            worker_ids.push(wait_for_worker(&db.registry, &Self::worker_name(i)).await);
        }
        let client = connect(db.url.clone()).await.expect("connect client");
        Self {
            db,
            workers,
            worker_ids,
            client,
            config,
        }
    }

    /// Name of the `i`th worker.
    pub fn worker_name(i: usize) -> String {
        format!("worker-{i}")
    }

    /// Runs `sql` and returns every result; panics on an error.
    pub async fn sql(&self, sql: &str) -> Vec<SqlResult> {
        self.try_sql(sql)
            .await
            .unwrap_or_else(|e| panic!("sql {sql:?} failed: {e}"))
    }

    /// Runs `sql` and returns every result, or the first error.
    pub async fn try_sql(&self, sql: &str) -> Result<Vec<SqlResult>, ClientError> {
        self.client.execute(sql).await?.collect_all().await
    }

    /// Shuts everything down like [`Harness::shutdown`], keeping the node's data dir, then
    /// starts a new node on it (which restores the catalog), new workers and a new client.
    pub async fn restart(self) -> Self {
        let config = self.config.clone();
        self.restart_with(config).await
    }

    /// Like [`Harness::restart`], with new settings (e.g. a different number of workers).
    pub async fn restart_with(self, config: HarnessConfig) -> Self {
        let ctx = self.stop().await;
        Self::start_in(ctx, config).await
    }

    /// Cancels the workers, then the node, and waits for each to stop. Panics if one fails
    /// or does not stop within [`TIMEOUT`]. The node's data dir is removed afterwards.
    pub async fn shutdown(self) {
        drop(self.stop().await);
    }

    /// Like [`Harness::shutdown`], returning the node's data dir instead of removing it.
    async fn stop(self) -> TestContext {
        let Harness { db, workers, .. } = self;
        for worker in &workers {
            worker.ct.cancel();
        }
        for (i, worker) in workers.into_iter().enumerate() {
            let result = tokio::time::timeout(TIMEOUT, worker.handle)
                .await
                .unwrap_or_else(|_| panic!("worker {i} did not stop within {TIMEOUT:?}"))
                .unwrap_or_else(|e| panic!("worker {i} panicked: {e}"));
            if let Err(e) = result {
                panic!("worker {i} failed: {e}");
            }
        }
        let TestDb {
            ct, handle, _ctx, ..
        } = db;
        ct.cancel();
        tokio::time::timeout(TIMEOUT, handle)
            .await
            .unwrap_or_else(|_| panic!("node did not stop within {TIMEOUT:?}"))
            .unwrap_or_else(|e| panic!("node panicked: {e}"));
        _ctx
    }
}
