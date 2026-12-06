//! Runs the statements of one `ExecuteSql` request.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{ArrayRef, StringArray, UInt32Array, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use thiserror::Error;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::pulse_db::catalog::{Catalog, CatalogError, Clock, SystemClock, TaskState};
use crate::pulse_db::scheduler::task_scheduler::{SchedulerError, TaskScheduler};
use crate::pulse_db::sql::deploy::{convert_args, DeployError, DeploymentDropHook, NoDependents};
use crate::pulse_db::sql::expr::EvalContext;
use crate::pulse_db::sql::insert::{values_batch, InsertError, DEFAULT_INSERT_TIMEOUT};
use crate::pulse_db::sql::live_tail::DeploymentSources;
use crate::pulse_db::sql::parser::{parse_statement, split_statements, ParseError, Statement};
use crate::pulse_db::sql::planner::{plan_select, PlanError, SourceRef, SourceRegistry};
use crate::pulse_db::sql::table_source::TableSources;
use crate::pulse_db::storage::TableStorage;

/// One item of a statement's result.
#[derive(Debug, Clone, PartialEq)]
pub enum SqlOutput {
    /// Sent once before a result's batches.
    Schema(SchemaRef),
    Batch(RecordBatch),
    Status(String),
}

#[derive(Debug, Error)]
pub enum SqlError {
    #[error("{0}")]
    Parse(#[from] ParseError),
    #[error("arrow error: {0}")]
    Arrow(#[from] ArrowError),
    #[error("catalog error: {0}")]
    Catalog(#[from] CatalogError),
    #[error("{0}")]
    Scheduler(#[from] SchedulerError),
    #[error("{0}")]
    Deploy(#[from] DeployError),
    #[error("{0}")]
    Plan(#[from] PlanError),
    #[error("{0}")]
    Insert(#[from] InsertError),
    #[error("statement cancelled")]
    Cancelled,
    #[error("result receiver closed")]
    OutputClosed,
}

/// Executes SQL against the node's scheduler and catalog. Cheap to clone.
#[derive(Clone)]
pub struct SqlEngine {
    scheduler: TaskScheduler,
    catalog: Arc<Catalog>,
    drop_hook: Arc<dyn DeploymentDropHook>,
    sources: SourceRegistry,
    clock: Arc<dyn Clock>,
    insert_timeout: Duration,
}

impl SqlEngine {
    /// An engine whose `drop deploy` hook is [`NoDependents`]. `select` queries can read
    /// tables in `storage` (snapshots) and `deploy.<name>` (live tails). The catalog is the
    /// storage's catalog.
    pub fn new(scheduler: TaskScheduler, storage: Arc<TableStorage>) -> Self {
        let catalog = storage.catalog().clone();
        let sources = SourceRegistry::new()
            .with_tables(Arc::new(TableSources::new(storage)))
            .with_deployments(Arc::new(DeploymentSources::new(scheduler.clone())));
        Self {
            scheduler,
            catalog,
            drop_hook: Arc::new(NoDependents),
            sources,
            clock: Arc::new(SystemClock),
            insert_timeout: DEFAULT_INSERT_TIMEOUT,
        }
    }

    /// Replaces the clock `now()` is read from (the system clock by default).
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// Sets how long a one-shot `insert ... values` may wait for input queue space (30s by
    /// default).
    pub fn with_insert_timeout(mut self, timeout: Duration) -> Self {
        self.insert_timeout = timeout;
        self
    }

    /// Replaces the hook `drop deploy` calls to stop dependent streaming queries.
    pub fn with_drop_hook(mut self, hook: Arc<dyn DeploymentDropHook>) -> Self {
        self.drop_hook = hook;
        self
    }

    /// Runs the `;`-separated statements of `sql` in order, sending their results to `out`.
    /// Stops at the first error, which is returned; later statements are not run. Cancelling
    /// `ct` cancels the running statement and returns [`SqlError::Cancelled`].
    pub async fn execute(
        &self,
        sql: &str,
        out: &mpsc::Sender<SqlOutput>,
        ct: &CancellationToken,
    ) -> Result<(), SqlError> {
        for text in split_statements(sql)? {
            if ct.is_cancelled() {
                return Err(SqlError::Cancelled);
            }
            let statement = parse_statement(&text)?;
            self.run(statement, out, ct).await?;
        }
        Ok(())
    }

    async fn run(
        &self,
        statement: Statement,
        out: &mpsc::Sender<SqlOutput>,
        ct: &CancellationToken,
    ) -> Result<(), SqlError> {
        let batch = match statement {
            Statement::ShowDeployments => show_deployments(&self.deployments()?)?,
            Statement::ShowTasks => show_tasks(&self.deployments()?)?,
            Statement::Deploy {
                function,
                args,
                name,
            } => {
                self.deploy(&function, &args, &name)?;
                let status = format!("deployed {function} as {name}");
                return send(out, ct, SqlOutput::Status(status)).await;
            }
            Statement::DropDeploy { name } => {
                self.drop_deploy(&name)?;
                let status = format!("dropped deployment {name}");
                return send(out, ct, SqlOutput::Status(status)).await;
            }
            Statement::Select(query) => return self.select(&query, out, ct).await,
            Statement::Insert {
                deployment,
                columns,
                rows,
            } => {
                let count = self
                    .insert(&deployment, columns.as_deref(), &rows, ct)
                    .await?;
                let status = format!("inserted {count} row(s) into deploy.{deployment}");
                return send(out, ct, SqlOutput::Status(status)).await;
            }
        };
        send(out, ct, SqlOutput::Schema(batch.schema())).await?;
        if batch.num_rows() > 0 {
            send(out, ct, SqlOutput::Batch(batch)).await?;
        }
        Ok(())
    }

    /// `select ... from <source> [where ...] [limit n]`. For a table this is a snapshot of the
    /// commits it has when the query starts, with `now()` fixed for the query. For
    /// `deploy.<name>` this is a live
    /// tail: it streams rows until the limit is reached, `ct` is cancelled or the deployment is
    /// dropped, with `now()` evaluated once per incoming batch. If batches were dropped because
    /// the consumer was slow, the result ends with a `Status` reporting how many. The source
    /// (the exchange subscription) is released whenever this returns.
    async fn select(
        &self,
        query: &sqlparser::ast::Query,
        out: &mpsc::Sender<SqlOutput>,
        ct: &CancellationToken,
    ) -> Result<(), SqlError> {
        let ctx = EvalContext::new(self.clock.now_micros());
        let planned = tokio::select! {
            _ = ct.cancelled() => return Err(SqlError::Cancelled),
            planned = plan_select(query, &self.sources, ctx) => planned?,
        };
        // `now()` is evaluated once per snapshot query and once per incoming batch for streams;
        // `query_start_ts()` is fixed when the query starts.
        let mut pipeline = match planned.source_ref() {
            SourceRef::Table { .. } => planned,
            _ => {
                // `query_start_ts()` stays the time the query started.
                let clock = self.clock.clone();
                planned.with_context_fn(Box::new(move || ctx.with_now(clock.now_micros())))
            }
        };
        send(out, ct, SqlOutput::Schema(pipeline.schema().clone())).await?;
        loop {
            let batch = tokio::select! {
                _ = ct.cancelled() => return Err(SqlError::Cancelled),
                batch = pipeline.next_batch() => batch?,
            };
            let Some(batch) = batch else {
                break;
            };
            send(out, ct, SqlOutput::Batch(batch)).await?;
        }
        let dropped = pipeline.dropped_batches();
        if dropped > 0 {
            let status = format!("{dropped} batch(es) dropped because the client was slow");
            send(out, ct, SqlOutput::Status(status)).await?;
        }
        Ok(())
    }

    /// `deploy function(args) as name`: a one-task deployment. The function must be registered
    /// by a connected worker and the args must be literals matching its signature.
    fn deploy(
        &self,
        function: &str,
        args: &[sqlparser::ast::Expr],
        name: &str,
    ) -> Result<(), SqlError> {
        let signature = self
            .scheduler
            .registry()
            .workers()
            .into_iter()
            .find_map(|w| w.functions.into_iter().find(|f| f.name == function))
            .ok_or_else(|| DeployError::UnknownFunction(function.to_string()))?;
        let values = convert_args(function, &signature.arg_types, args)?;
        self.scheduler
            .create_deployment(name, function, vec![values])?;
        Ok(())
    }

    /// `insert into deploy.<deployment> [(columns)] values ...`: builds one batch with the
    /// function's input schema and queues it for the next running task, round-robin. Returns
    /// the number of rows once the batch is queued (not processed). Waits while the queue is
    /// full, up to the insert timeout; errors right away if no task is running.
    async fn insert(
        &self,
        deployment: &str,
        columns: Option<&[String]>,
        rows: &[Vec<sqlparser::ast::Expr>],
        ct: &CancellationToken,
    ) -> Result<usize, SqlError> {
        let router = self.scheduler.deployment_input(deployment)?;
        let schema = router
            .input_schema()
            .cloned()
            .ok_or_else(|| SchedulerError::NoInputSchema(deployment.to_string()))?;
        let batch = values_batch(deployment, &schema, columns, rows)?;
        let count = batch.num_rows();
        tokio::select! {
            _ = ct.cancelled() => Err(SqlError::Cancelled),
            sent = tokio::time::timeout(self.insert_timeout, router.send(batch)) => match sent {
                Ok(sent) => sent.map(|()| count).map_err(|e| InsertError::from(e).into()),
                Err(_) => Err(InsertError::Timeout {
                    deployment: deployment.to_string(),
                    timeout: self.insert_timeout,
                }
                .into()),
            },
        }
    }

    /// `drop deploy name`: stops the tasks, closes and removes the exchange, removes the
    /// deployment from the catalog, then lets the hook stop dependent streaming queries.
    fn drop_deploy(&self, name: &str) -> Result<(), SqlError> {
        self.scheduler.drop_deployment(name)?;
        self.drop_hook.deployment_dropped(name);
        Ok(())
    }

    /// Deployments known to the scheduler, plus those only in the catalog (created by an
    /// earlier run of the node), sorted by name.
    fn deployments(&self) -> Result<Vec<DeploymentRow>, SqlError> {
        let mut rows: BTreeMap<String, DeploymentRow> = BTreeMap::new();
        for d in self.catalog.snapshot()?.deployments.into_values() {
            let tasks = d
                .tasks
                .into_iter()
                .map(|t| TaskRow {
                    task_id: t.task_id,
                    state: t.state,
                    worker: t.worker,
                    restarts: 0,
                })
                .collect();
            rows.insert(
                d.name.clone(),
                DeploymentRow {
                    name: d.name,
                    function: d.function,
                    tasks,
                },
            );
        }
        for d in self.scheduler.deployments() {
            let tasks = d
                .tasks
                .into_iter()
                .map(|t| TaskRow {
                    task_id: t.task_id,
                    state: t.state,
                    worker: t.worker.map(|w| w.to_string()),
                    restarts: t.restarts,
                })
                .collect();
            rows.insert(
                d.name.clone(),
                DeploymentRow {
                    name: d.name,
                    function: d.function,
                    tasks,
                },
            );
        }
        Ok(rows.into_values().collect())
    }
}

async fn send(
    out: &mpsc::Sender<SqlOutput>,
    ct: &CancellationToken,
    item: SqlOutput,
) -> Result<(), SqlError> {
    tokio::select! {
        _ = ct.cancelled() => Err(SqlError::Cancelled),
        sent = out.send(item) => sent.map_err(|_| SqlError::OutputClosed),
    }
}

struct DeploymentRow {
    name: String,
    function: String,
    tasks: Vec<TaskRow>,
}

struct TaskRow {
    task_id: Uuid,
    state: TaskState,
    worker: Option<String>,
    restarts: u32,
}

pub fn task_state_name(state: TaskState) -> &'static str {
    match state {
        TaskState::Pending => "pending",
        TaskState::Running => "running",
        TaskState::Finished => "finished",
        TaskState::Failed => "failed",
        TaskState::Stopped => "stopped",
    }
}

/// Columns of `show deployments`.
pub fn deployments_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("function", DataType::Utf8, false),
        Field::new("task_count", DataType::UInt64, false),
        Field::new("running_count", DataType::UInt64, false),
    ]))
}

/// Columns of `show tasks`.
pub fn tasks_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("deployment", DataType::Utf8, false),
        Field::new("task_id", DataType::Utf8, false),
        Field::new("state", DataType::Utf8, false),
        Field::new("worker", DataType::Utf8, true),
        Field::new("restarts", DataType::UInt32, false),
    ]))
}

fn show_deployments(rows: &[DeploymentRow]) -> Result<RecordBatch, ArrowError> {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|d| d.name.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|d| d.function.as_str()),
        )),
        Arc::new(UInt64Array::from_iter_values(
            rows.iter().map(|d| d.tasks.len() as u64),
        )),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|d| {
            d.tasks
                .iter()
                .filter(|t| t.state == TaskState::Running)
                .count() as u64
        }))),
    ];
    RecordBatch::try_new(deployments_schema(), columns)
}

fn show_tasks(rows: &[DeploymentRow]) -> Result<RecordBatch, ArrowError> {
    let tasks: Vec<(&str, &TaskRow)> = rows
        .iter()
        .flat_map(|d| d.tasks.iter().map(move |t| (d.name.as_str(), t)))
        .collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(tasks.iter().map(|(d, _)| *d))),
        Arc::new(StringArray::from_iter_values(
            tasks.iter().map(|(_, t)| t.task_id.to_string()),
        )),
        Arc::new(StringArray::from_iter_values(
            tasks.iter().map(|(_, t)| task_state_name(t.state)),
        )),
        Arc::new(StringArray::from_iter(
            tasks.iter().map(|(_, t)| t.worker.as_deref()),
        )),
        Arc::new(UInt32Array::from_iter_values(
            tasks.iter().map(|(_, t)| t.restarts),
        )),
    ];
    RecordBatch::try_new(tasks_schema(), columns)
}
