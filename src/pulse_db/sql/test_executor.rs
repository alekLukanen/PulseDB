use std::sync::{Arc, Mutex};

use arrow::array::{Array, AsArray};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, UInt32Type, UInt64Type};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::deploy::DeploymentDropHook;
use super::executor::*;
use super::streaming::QueryState;
use crate::pkg::test_utils::{int64_batch, TestContext};
use crate::pulse_db::catalog::Catalog;
use crate::pulse_db::catalog::QueryEndpoint;
use crate::pulse_db::exchange::{ExchangeRegistry, DEFAULT_SUBSCRIBER_BUFFER_BATCHES};
use crate::pulse_db::scheduler::registry::WorkerRegistry;
use crate::pulse_db::scheduler::task_scheduler::{SchedulerConfig, TaskScheduler};
use crate::pulse_db::storage::TableStorage;
use crate::pulse_worker::function::{ArgType, FunctionSignature, ScalarValue};
use arrow::record_batch::RecordBatch;

struct Fixture {
    _ctx: TestContext,
    registry: WorkerRegistry,
    scheduler: TaskScheduler,
    catalog: Arc<Catalog>,
    storage: Arc<TableStorage>,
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
            storage,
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

    /// Registers a worker with `g()` emitting Int64 column `n` and creates deployment `c`
    /// (not placed). Batches can be published straight into its exchange.
    fn deploy_counter(&self) {
        let (tx, _rx) = mpsc::unbounded_channel();
        self.registry
            .register(
                "wc".into(),
                4,
                vec![FunctionSignature {
                    name: "g".into(),
                    arg_types: vec![],
                    output_schema: Some(Arc::new(Schema::new(vec![Field::new(
                        "n",
                        DataType::Int64,
                        false,
                    )]))),
                    input_schema: None,
                }],
                tx,
                CancellationToken::new(),
            )
            .unwrap();
        self.scheduler
            .create_deployment("c", "g", vec![vec![]])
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
    let (out, res) = fx.run("show deployments; show bogus; show tasks;").await;
    assert_eq!(out, vec![SqlOutput::Schema(deployments_schema())]);
    let err = res.unwrap_err();
    assert!(matches!(err, SqlError::Parse(_)), "{err:?}");
    assert_eq!(err.to_string(), "unsupported statement: show bogus");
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

/// The single batch of a `show` result.
fn show_batch(out: &[SqlOutput]) -> RecordBatch {
    match out {
        [SqlOutput::Schema(_), SqlOutput::Batch(batch)] => batch.clone(),
        other => panic!("expected a schema and a batch, got {other:?}"),
    }
}

async fn wait_for(mut cond: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while !cond() {
        assert!(tokio::time::Instant::now() < deadline, "condition not met");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn show_tables_and_queries_on_a_fresh_db_are_empty_with_columns() {
    let fx = Fixture::new();
    let (out, res) = fx.run("show tables; show queries").await;
    res.unwrap();
    assert_eq!(
        out,
        vec![
            SqlOutput::Schema(tables_schema()),
            SqlOutput::Schema(queries_schema())
        ]
    );
}

#[tokio::test]
async fn create_table_as_commits_each_window_until_the_deployment_is_dropped() {
    let fx = Fixture::new();
    fx.deploy_counter();
    let sql =
        "create table t as (select n * 10 as m from batch(deploy.c, 3, '1 hour') where n <> 4)";
    let (out, res) = fx.run(sql).await;
    res.unwrap();
    let [SqlOutput::Status(status)] = out.as_slice() else {
        panic!("expected a status, got {out:?}");
    };
    let id = fx
        .catalog
        .snapshot()
        .unwrap()
        .queries
        .into_keys()
        .next()
        .unwrap();
    assert_eq!(status, &format!("created table t (streaming query {id})"));

    let table = fx.catalog.table("t").unwrap().unwrap();
    assert!(table.streaming);
    assert_eq!(table.schema.fields().len(), 1);
    assert_eq!(table.schema.field(0).name(), "m");
    let query = fx.catalog.query(&id).unwrap().unwrap();
    assert_eq!(query.sql, sql);
    assert_eq!(
        query.sources,
        vec![QueryEndpoint::Deployment("c".to_string())]
    );
    assert_eq!(query.target, QueryEndpoint::Table("t".to_string()));

    // The query subscribed as a blocking subscriber.
    let exchange = fx.scheduler.exchanges().get("c").unwrap();
    assert_eq!(exchange.subscriber_count(), 1);
    exchange.publish(int64_batch("n", &[1, 2])).await.unwrap();
    exchange
        .publish(int64_batch("n", &[3, 4, 5, 6, 7]))
        .await
        .unwrap();
    // Windows of 3 rows: [1 2 3], [4 5 6] (4 filtered out); 7 stays buffered.
    wait_for(|| fx.catalog.table("t").unwrap().unwrap().commits.len() == 2).await;
    let rows = fx.storage.read_table("t").await.unwrap();
    let values: Vec<i64> = rows
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect();
    assert_eq!(values, vec![10, 20, 30, 50, 60]);

    let (out, res) = fx.run("show tables; show queries").await;
    res.unwrap();
    let tables = show_batch(&out[..2]);
    assert_eq!(tables.column(0).as_string::<i32>().value(0), "t");
    assert!(tables.column(1).as_boolean().value(0));
    assert_eq!(tables.column(2).as_primitive::<UInt64Type>().value(0), 2);
    assert_eq!(tables.column(3).as_primitive::<UInt64Type>().value(0), 5);
    let queries = show_batch(&out[2..]);
    assert_eq!(queries.num_rows(), 1);
    assert_eq!(queries.column(0).as_string::<i32>().value(0), id);
    assert_eq!(
        queries.column(1).as_string::<i32>().value(0),
        "create_table_as"
    );
    assert_eq!(queries.column(2).as_string::<i32>().value(0), "running");
    assert_eq!(queries.column(3).as_string::<i32>().value(0), "t");
    assert_eq!(queries.column(4).as_string::<i32>().value(0), sql);

    // Dropping the deployment stops and removes the query; the table is kept.
    let (_, res) = fx.run("drop deploy c").await;
    res.unwrap();
    assert!(fx.catalog.snapshot().unwrap().queries.is_empty());
    assert_eq!(
        fx.engine.streaming_queries().state(&id),
        QueryState::Stopped
    );
    assert!(fx.catalog.table("t").unwrap().is_some());
    wait_for(|| exchange.subscriber_count() == 0).await;
}

#[tokio::test]
async fn create_table_as_errors_create_nothing() {
    let fx = Fixture::new();
    fx.deploy_counter();
    fx.storage
        .create_table("existing", Arc::new(Schema::empty()), true)
        .unwrap();
    for (sql, message) in [
        (
            "create table existing as select * from batch(deploy.c, 1, '1 second')",
            "catalog error: table 'existing' already exists",
        ),
        (
            "create table t as select * from deploy.c",
            "create table ... as requires a batch(...) source in v1, got deploy.c",
        ),
        (
            "create table t as select * from existing",
            "create table ... as requires a batch(...) source in v1, got existing",
        ),
        (
            "create table t as select * from batch(a.b, 1, '1 second')",
            "unsupported in v1: batch() source a.b (only deploy.<name> streams and streaming tables are supported)",
        ),
        (
            "create table t as select * from batch(deploy.c, 0, '1 second')",
            "source error: batch() n must be an integer greater than 0, got 0",
        ),
        (
            "create table t as select * from batch(deploy.nope, 1, '1 second')",
            "unknown source: deploy.nope",
        ),
        (
            "create table t as select nope from batch(deploy.c, 1, '1 second')",
            "unknown column: nope",
        ),
    ] {
        let (out, res) = fx.run(sql).await;
        assert!(out.is_empty(), "{sql}: {out:?}");
        assert_eq!(res.unwrap_err().to_string(), message, "{sql}");
    }
    let state = fx.catalog.snapshot().unwrap();
    assert_eq!(state.tables.keys().collect::<Vec<_>>(), vec!["existing"]);
    assert!(state.queries.is_empty());
    assert_eq!(
        fx.scheduler
            .exchanges()
            .get("c")
            .unwrap()
            .subscriber_count(),
        0
    );
}

/// Creates `create table t as ...` over deployment `c` and returns the query's id.
async fn create_t(fx: &Fixture) -> String {
    let (_, res) = fx
        .run("create table t as (select n from batch(deploy.c, 2, '1 hour'))")
        .await;
    res.unwrap();
    fx.catalog
        .snapshot()
        .unwrap()
        .queries
        .into_keys()
        .next()
        .unwrap()
}

#[tokio::test]
async fn drop_query_stops_the_query_and_keeps_its_table() {
    let fx = Fixture::new();
    fx.deploy_counter();
    let id = create_t(&fx).await;
    let exchange = fx.scheduler.exchanges().get("c").unwrap();
    exchange.publish(int64_batch("n", &[1, 2])).await.unwrap();
    wait_for(|| fx.catalog.table("t").unwrap().unwrap().commits.len() == 1).await;

    let (out, res) = fx.run(&format!("drop query {}", id.to_uppercase())).await;
    res.unwrap();
    assert_eq!(
        out,
        vec![SqlOutput::Status(format!("dropped streaming query {id}"))]
    );
    assert!(fx.catalog.snapshot().unwrap().queries.is_empty());
    assert_eq!(
        fx.engine.streaming_queries().state(&id),
        QueryState::Stopped
    );
    // The subscription is released at once: the query's task has ended.
    assert_eq!(exchange.subscriber_count(), 0);
    let table = fx.catalog.table("t").unwrap().unwrap();
    assert_eq!(table.commits.len(), 1);
    assert_eq!(fx.storage.read_table("t").await.unwrap()[0].num_rows(), 2);

    let (out, res) = fx.run(&format!("drop query {id}")).await;
    assert!(out.is_empty());
    assert_eq!(
        res.unwrap_err().to_string(),
        format!("catalog error: streaming query '{id}' not found")
    );
}

#[tokio::test]
async fn drop_table_stops_its_queries_and_deletes_the_table() {
    let fx = Fixture::new();
    fx.deploy_counter();
    let id = create_t(&fx).await;
    let exchange = fx.scheduler.exchanges().get("c").unwrap();
    exchange.publish(int64_batch("n", &[1, 2])).await.unwrap();
    wait_for(|| fx.catalog.table("t").unwrap().unwrap().commits.len() == 1).await;
    let dir = fx.catalog.data_dir().join("tables/t");
    assert!(dir.exists());

    let (out, res) = fx.run("drop table T").await;
    res.unwrap();
    assert_eq!(
        out,
        vec![SqlOutput::Status(format!(
            "dropped table t (stopped streaming queries {id})"
        ))]
    );
    let state = fx.catalog.snapshot().unwrap();
    assert!(state.tables.is_empty());
    assert!(state.queries.is_empty());
    assert_eq!(
        fx.engine.streaming_queries().state(&id),
        QueryState::Stopped
    );
    assert_eq!(exchange.subscriber_count(), 0);
    assert!(!dir.exists());
    // The deployment is untouched.
    assert!(fx.scheduler.deployment("c").is_some());

    // A table without queries is dropped too; unknown tables error.
    fx.storage
        .create_table("plain", Arc::new(Schema::empty()), false)
        .unwrap();
    let (out, res) = fx.run("drop table plain").await;
    res.unwrap();
    assert_eq!(out, vec![SqlOutput::Status("dropped table plain".into())]);
    let (out, res) = fx.run("drop table t").await;
    assert!(out.is_empty());
    assert_eq!(
        res.unwrap_err().to_string(),
        "catalog error: table 't' not found"
    );
}
