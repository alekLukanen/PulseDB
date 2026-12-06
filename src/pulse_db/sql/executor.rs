//! Runs the statements of one `ExecuteSql` request.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, StringArray, UInt32Array, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use thiserror::Error;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::pulse_db::catalog::{Catalog, CatalogError, TaskState};
use crate::pulse_db::scheduler::task_scheduler::TaskScheduler;
use crate::pulse_db::sql::parser::{parse_statement, split_statements, ParseError, Statement};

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
}

impl SqlEngine {
    pub fn new(scheduler: TaskScheduler, catalog: Arc<Catalog>) -> Self {
        Self { scheduler, catalog }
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
        };
        send(out, ct, SqlOutput::Schema(batch.schema())).await?;
        if batch.num_rows() > 0 {
            send(out, ct, SqlOutput::Batch(batch)).await?;
        }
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
