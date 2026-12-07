use std::collections::BTreeMap;

use arrow::datatypes::SchemaRef;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::schema_serde;

/// Timestamp in microseconds since the Unix epoch (UTC).
pub type TimestampMicros = i64;

/// Type of a function argument.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ArgType {
    Int64,
    Float64,
    Utf8,
    Bool,
    Timestamp,
    Interval,
}

/// A literal argument value of a task.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ScalarValue {
    Int64(i64),
    Float64(f64),
    Utf8(String),
    Bool(bool),
    /// Microseconds since the Unix epoch (UTC).
    Timestamp(TimestampMicros),
    Interval {
        months: i32,
        days: i32,
        nanos: i64,
    },
}

/// A function registered by workers, identified by name.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Function {
    pub name: String,
    pub arg_types: Vec<ArgType>,
    /// `None` means `INSERT` into deployments of this function is rejected.
    #[serde(with = "schema_serde::option")]
    pub input_schema: Option<SchemaRef>,
    /// `None` means the function emits nothing.
    #[serde(with = "schema_serde::option")]
    pub output_schema: Option<SchemaRef>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TaskState {
    Pending,
    Running,
    Finished,
    Failed,
    Stopped,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Task {
    pub task_id: Uuid,
    pub args: Vec<ScalarValue>,
    pub state: TaskState,
    /// Worker the task is assigned to, if any.
    pub worker: Option<String>,
}

/// New state and worker of one task, for [`Catalog::update_tasks`](super::Catalog::update_tasks).
#[derive(Debug, Clone, PartialEq)]
pub struct TaskUpdate {
    pub deployment: String,
    pub task_id: Uuid,
    pub state: TaskState,
    pub worker: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Deployment {
    pub name: String,
    pub function: String,
    pub tasks: Vec<Task>,
}

/// One committed batch of Parquet data in a table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Commit {
    /// Starts at 1 and increases by 1 per commit within a table.
    pub commit_seq: u64,
    /// Never decreases within a table.
    pub commit_ts: TimestampMicros,
    /// Parquet file paths, relative to `data_dir`.
    pub files: Vec<String>,
    pub row_count: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Table {
    pub name: String,
    #[serde(with = "schema_serde")]
    pub schema: SchemaRef,
    pub streaming: bool,
    pub commits: Vec<Commit>,
}

impl Table {
    /// A table with no commits.
    pub fn new(name: impl Into<String>, schema: SchemaRef, streaming: bool) -> Self {
        Self {
            name: name.into(),
            schema,
            streaming,
            commits: Vec::new(),
        }
    }

    pub fn last_commit(&self) -> Option<&Commit> {
        self.commits.last()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum QueryKind {
    CreateTableAs,
    StreamingInsert,
}

/// A source or target of a streaming query.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum QueryEndpoint {
    Deployment(String),
    Table(String),
}

impl std::fmt::Display for QueryEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            QueryEndpoint::Deployment(name) => write!(f, "deploy.{name}"),
            QueryEndpoint::Table(name) => f.write_str(name),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StreamingQuery {
    pub id: String,
    pub sql: String,
    pub kind: QueryKind,
    /// Fixed when the query is created.
    pub query_start_ts: TimestampMicros,
    pub sources: Vec<QueryEndpoint>,
    pub target: QueryEndpoint,
    /// Table source name to the last fully delivered `commit_seq`.
    pub cursors: BTreeMap<String, u64>,
}

/// Everything the catalog holds; this is what `catalog.json` contains.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CatalogState {
    pub functions: BTreeMap<String, Function>,
    pub deployments: BTreeMap<String, Deployment>,
    pub tables: BTreeMap<String, Table>,
    pub queries: BTreeMap<String, StreamingQuery>,
}
