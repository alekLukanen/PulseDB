use std::sync::{Arc, Mutex};

use arrow::array::{Array, AsArray};
use arrow::datatypes::{UInt32Type, UInt64Type};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::deploy::DeploymentDropHook;
use super::executor::*;
use crate::pkg::test_utils::TestContext;
use crate::pulse_db::catalog::Catalog;
use crate::pulse_db::exchange::{ExchangeRegistry, DEFAULT_SUBSCRIBER_BUFFER_BATCHES};
use crate::pulse_db::scheduler::registry::WorkerRegistry;
use crate::pulse_db::scheduler::task_scheduler::{SchedulerConfig, TaskScheduler};
use crate::pulse_db::storage::TableStorage;
use crate::pulse_worker::function::{ArgType, FunctionSignature, ScalarValue};

struct Fixture {
    _ctx: TestContext,
    registry: WorkerRegistry,
    scheduler: TaskScheduler,
    catalog: Arc<Catalog>,
    engine: SqlEngine,
}

/// Records the deployments it is told were dropped.
#[derive(Default)]
struct RecordingHook(Mutex<Vec<String>>);

impl DeploymentDropHook for RecordingHook {
    fn deployment_dropped(&self, name: &str) {
        self.0.lock().unwrap().push(name.to_string());
    }
}

impl Fixture {
    fn new() -> Self {
        let ctx = TestContext::new();
        let catalog = Arc::new(Catalog::load(ctx.temp_dir()).unwrap());
        let registry = WorkerRegistry::with_catalog(catalog.clone());
        let scheduler = TaskScheduler::new(
            registry.clone(),
            catalog.clone(),
            Arc::new(ExchangeRegistry::new(DEFAULT_SUBSCRIBER_BUFFER_BATCHES)),
            SchedulerConfig::default(),
        );
        let storage = Arc::new(TableStorage::new(catalog.clone()).unwrap());
        let engine = SqlEngine::new(scheduler.clone(), storage.clone());
        Self {
            _ctx: ctx,
            registry,
            scheduler,
            catalog,
            engine,
        }
    }

    /// Registers a worker with `f(int64)` and creates deployment `d` with two tasks (not
    /// placed: the scheduler loop is not running).
    fn deploy(&self) {
        let (tx, _rx) = mpsc::unbounded_channel();
        self.registry
            .register(
                "w".into(),
                4,
                vec![FunctionSignature {
                    name: "f".into(),
                    arg_types: vec![ArgType::Int64],
                    output_schema: None,
                    input_schema: None,
                }],
                tx,
                CancellationToken::new(),
            )
            .unwrap();
        self.scheduler
            .create_deployment(
                "d",
                "f",
                vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]],
            )
            .unwrap();
    }

    fn engine_catalog_has_no_deployments(&self) -> bool {
        self.catalog.snapshot().unwrap().deployments.is_empty()
    }

    async fn run(&self, sql: &str) -> (Vec<SqlOutput>, Result<(), SqlError>) {
        self.run_with(sql, &CancellationToken::new()).await
    }

    async fn run_with(
        &self,
        sql: &str,
        ct: &CancellationToken,
    ) -> (Vec<SqlOutput>, Result<(), SqlError>) {
        let (tx, mut rx) = mpsc::channel(64);
        let res = self.engine.execute(sql, &tx, ct).await;
        drop(tx);
        let mut out = Vec::new();
        while let Some(o) = rx.recv().await {
            out.push(o);
        }
        (out, res)
    }
}

#[tokio::test]
async fn show_deployments_on_a_fresh_db_is_empty_with_columns() {
    let fx = Fixture::new();
    let (out, res) = fx.run("show deployments;").await;
    res.unwrap();
    assert_eq!(out, vec![SqlOutput::Schema(deployments_schema())]);

    let (out, res) = fx.run("show tasks").await;
    res.unwrap();
    assert_eq!(out, vec![SqlOutput::Schema(tasks_schema())]);
}

#[tokio::test]
async fn show_deployments_and_tasks_list_a_deployment() {
    let fx = Fixture::new();
    fx.deploy();
    let (out, res) = fx.run("show deployments; show tasks;").await;
    res.unwrap();
    assert_eq!(out.len(), 4);

    assert_eq!(out[0], SqlOutput::Schema(deployments_schema()));
    let SqlOutput::Batch(deployments) = &out[1] else {
        panic!("expected a batch, got {:?}", out[1]);
    };
    assert_eq!(deployments.num_rows(), 1);
    assert_eq!(deployments.column(0).as_string::<i32>().value(0), "d");
    assert_eq!(deployments.column(1).as_string::<i32>().value(0), "f");
    assert_eq!(
        deployments.column(2).as_primitive::<UInt64Type>().value(0),
        2
    );
    assert_eq!(
        deployments.column(3).as_primitive::<UInt64Type>().value(0),
        0
    );

    assert_eq!(out[2], SqlOutput::Schema(tasks_schema()));
    let SqlOutput::Batch(tasks) = &out[3] else {
        panic!("expected a batch, got {:?}", out[3]);
    };
    let info = fx.scheduler.deployment("d").unwrap();
    assert_eq!(tasks.num_rows(), 2);
    for (i, task) in info.tasks.iter().enumerate() {
        assert_eq!(tasks.column(0).as_string::<i32>().value(i), "d");
        assert_eq!(
            tasks.column(1).as_string::<i32>().value(i),
            task.task_id.to_string()
        );
        assert_eq!(tasks.column(2).as_string::<i32>().value(i), "pending");
        assert!(tasks.column(3).is_null(i));
        assert_eq!(tasks.column(4).as_primitive::<UInt32Type>().value(i), 0);
    }
}

#[tokio::test]
async fn unsupported_statement_stops_execution() {
    let fx = Fixture::new();
    let (out, res) = fx.run("show deployments; show tables; show tasks;").await;
    assert_eq!(out, vec![SqlOutput::Schema(deployments_schema())]);
    let err = res.unwrap_err();
    assert!(matches!(err, SqlError::Parse(_)), "{err:?}");
    assert_eq!(err.to_string(), "unsupported statement: show tables");
}

#[tokio::test]
async fn cancelled_execution_runs_nothing() {
    let fx = Fixture::new();
    let ct = CancellationToken::new();
    ct.cancel();
    let (out, res) = fx.run_with("show deployments;", &ct).await;
    assert!(out.is_empty());
    assert!(matches!(res, Err(SqlError::Cancelled)));
}

#[tokio::test]
async fn closed_output_stops_execution() {
    let fx = Fixture::new();
    let (tx, rx) = mpsc::channel(1);
    drop(rx);
    let res = fx
        .engine
        .execute("show deployments;", &tx, &CancellationToken::new())
        .await;
    assert!(matches!(res, Err(SqlError::OutputClosed)));
}

#[tokio::test]
async fn deploy_creates_a_one_task_deployment() {
    let fx = Fixture::new();
    fx.deploy();
    let (out, res) = fx.run("DEPLOY f(7) AS Mine;").await;
    res.unwrap();
    assert_eq!(out, vec![SqlOutput::Status("deployed f as mine".into())]);
    let info = fx.scheduler.deployment("mine").unwrap();
    assert_eq!(info.function, "f");
    assert_eq!(info.tasks.len(), 1);
    assert_eq!(info.tasks[0].args, vec![ScalarValue::Int64(7)]);
    assert!(fx.scheduler.exchanges().get("mine").is_some());
}

#[tokio::test]
async fn deploy_errors_are_reported_and_create_nothing() {
    let fx = Fixture::new();
    fx.deploy();
    for (sql, message) in [
        ("deploy f() as x", "function f expects 1 argument(s), got 0"),
        (
            "deploy f('a') as x",
            "argument 1 of f must be an integer, got string 'a'",
        ),
        (
            "deploy g(1) as x",
            "no connected worker has registered function g",
        ),
        ("deploy f(1) as d", "deployment d already exists"),
    ] {
        let (out, res) = fx.run(sql).await;
        assert!(out.is_empty(), "{sql}: {out:?}");
        assert_eq!(res.unwrap_err().to_string(), message, "{sql}");
    }
    assert!(fx.scheduler.deployment("x").is_none());
}

#[tokio::test]
async fn deploy_needs_a_connected_worker() {
    let fx = Fixture::new();
    fx.deploy();
    let worker = fx.registry.workers()[0].id;
    fx.registry.remove(worker);
    let (_, res) = fx.run("deploy f(1) as x").await;
    assert_eq!(
        res.unwrap_err().to_string(),
        "no connected worker has registered function f"
    );
}

#[tokio::test]
async fn drop_deploy_removes_the_deployment_and_calls_the_hook() {
    let mut fx = Fixture::new();
    let hook = Arc::new(RecordingHook::default());
    fx.engine = fx.engine.clone().with_drop_hook(hook.clone());
    fx.deploy();
    let (out, res) = fx.run("drop deploy D;").await;
    res.unwrap();
    assert_eq!(out, vec![SqlOutput::Status("dropped deployment d".into())]);
    assert!(fx.scheduler.deployment("d").is_none());
    assert!(fx.scheduler.exchanges().get("d").is_none());
    assert!(fx.engine_catalog_has_no_deployments());
    assert_eq!(*hook.0.lock().unwrap(), vec!["d".to_string()]);

    let (_, res) = fx.run("drop deploy d").await;
    assert_eq!(res.unwrap_err().to_string(), "deployment d not found");
    assert_eq!(hook.0.lock().unwrap().len(), 1);
}
