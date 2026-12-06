//! Shared harness for end-to-end tests: an in-process node and workers.

#![allow(dead_code)]

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use pulse::pkg::test_utils::{free_port, TestContext};
use pulse::pulse_db::catalog::Catalog;
use pulse::pulse_db::db::worker::config::{LogLevel as DbLogLevel, WorkerConfig as DbConfig};
use pulse::pulse_db::db::worker::instance::Worker as Db;
use pulse::pulse_db::rpc::v1::convert::TaskState;
use pulse::pulse_db::scheduler::registry::{RegistryEvent, WorkerRegistry};
use pulse::pulse_db::scheduler::task_scheduler::TaskScheduler;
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
        let ctx = TestContext::new();
        let port = free_port();
        let db = Db::new(DbConfig {
            log_level: DbLogLevel::INFO,
            server_address: format!("127.0.0.1:{port}"),
            data_dir: ctx.temp_dir().to_string_lossy().into_owned(),
            heartbeat_interval_ms,
            heartbeat_missed_limit,
            exchange_subscriber_buffer_batches: 16,
            restart_backoff_base_ms,
            restart_backoff_max_ms,
        })
        .expect("create db");
        let registry = db.registry().clone();
        let scheduler = db.scheduler().clone();
        let catalog = db.catalog().clone();
        let ct = CancellationToken::new();
        let run_ct = ct.clone();
        let handle = tokio::spawn(async move {
            db.run(run_ct).await.expect("db run");
        });
        wait_until_async(
            || async move {
                tokio::net::TcpStream::connect(("127.0.0.1", port))
                    .await
                    .is_ok()
            },
            TIMEOUT,
        )
        .await;
        Self {
            registry,
            scheduler,
            catalog,
            url: format!("http://127.0.0.1:{port}"),
            ct,
            handle,
            _ctx: ctx,
        }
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
