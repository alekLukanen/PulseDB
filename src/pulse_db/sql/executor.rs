//! Runs the statements of one `ExecuteSql` request.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{ArrayRef, BooleanArray, StringArray, UInt32Array, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use thiserror::Error;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::pulse_db::catalog::{
    Catalog, CatalogError, Clock, QueryEndpoint, QueryKind, StreamingQuery, SystemClock, Table,
    TaskState,
};
use crate::pulse_db::exchange::SubscriberMode;
use crate::pulse_db::scheduler::task_scheduler::{SchedulerError, TaskScheduler};
use crate::pulse_db::sql::batch::{stream_source, BatchArgs, BatchSources};
use crate::pulse_db::sql::deploy::{
    convert_args, convert_columns, DeployError, DeploymentDropHook,
};
use crate::pulse_db::sql::expr::EvalContext;
use crate::pulse_db::sql::insert::{
    values_batch, InsertError, InsertMapping, DEFAULT_INSERT_TIMEOUT,
};
use crate::pulse_db::sql::live_tail::DeploymentSources;
use crate::pulse_db::sql::parser::{parse_statement, split_statements, ParseError, Statement};
use crate::pulse_db::sql::planner::{
    plan_select, select_source, PlanError, SelectPipeline, SourceRef, SourceRegistry,
};
use crate::pulse_db::sql::read_files::{ReadFiles, READ_FILES};
use crate::pulse_db::sql::streaming::{QueryState, StreamingQueries};
use crate::pulse_db::sql::table_follower::TableFollowers;
use crate::pulse_db::sql::table_source::TableSources;
use crate::pulse_db::storage::{StorageError, TableStorage};
use crate::pulse_worker::function::FunctionSignature;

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
    #[error("storage error: {0}")]
    Storage(#[from] StorageError),
    #[error("create table ... as requires a batch(...) source in v1, got {0}")]
    CreateTableAsSource(String),
    #[error(
        "insert ... select requires a deploy.<name>, streaming table or batch(...) source in v1, got {0}"
    )]
    StreamingInsertSource(String),
    #[error("streaming query {0}: its statement does not match its kind or target")]
    RestoreMismatch(String),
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
    storage: Arc<TableStorage>,
    drop_hook: Arc<dyn DeploymentDropHook>,
    sources: SourceRegistry,
    /// Sources of streaming queries: `deploy.<name>` over blocking subscriptions, streaming
    /// tables through table followers, and `batch(...)` of either.
    streaming_sources: SourceRegistry,
    queries: StreamingQueries,
    clock: Arc<dyn Clock>,
    insert_timeout: Duration,
}

impl SqlEngine {
    /// An engine whose `drop deploy` hook stops the streaming queries that depend on the
    /// dropped deployment. `select` queries can read tables in `storage` (snapshots),
    /// `deploy.<name>` (live tails) and files on the node (`read_files(...)`, relative paths
    /// against the working directory); `create table ... as` writes to tables in `storage`. The
    /// catalog is the storage's catalog. Streaming queries run until the engine's shutdown
    /// token (see [`SqlEngine::with_shutdown`]) is cancelled.
    pub fn new(scheduler: TaskScheduler, storage: Arc<TableStorage>) -> Self {
        let catalog = storage.catalog().clone();
        let sources = SourceRegistry::new()
            .with_tables(Arc::new(TableSources::new(storage.clone())))
            .with_deployments(Arc::new(DeploymentSources::new(scheduler.clone())))
            .with_table_function(READ_FILES, Arc::new(ReadFiles::new()));
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        let streaming_sources = streaming_sources(&scheduler, &storage, &clock, &BTreeMap::new());
        let queries = StreamingQueries::new(storage.clone(), CancellationToken::new());
        Self {
            scheduler,
            catalog,
            storage,
            drop_hook: Arc::new(queries.clone()),
            sources,
            streaming_sources,
            queries,
            clock,
            insert_timeout: DEFAULT_INSERT_TIMEOUT,
        }
    }

    /// Streaming queries started by this engine stop when `shutdown` is cancelled (they stay
    /// in the catalog). Call before running any statement; this also resets the `drop deploy`
    /// hook to the engine's streaming queries.
    pub fn with_shutdown(mut self, shutdown: CancellationToken) -> Self {
        self.queries = StreamingQueries::new(self.storage.clone(), shutdown);
        self.drop_hook = Arc::new(self.queries.clone());
        self
    }

    /// The streaming queries started by this engine.
    pub fn streaming_queries(&self) -> &StreamingQueries {
        &self.queries
    }

    /// Resolves relative `read_files(...)` paths against `dir` instead of the working
    /// directory.
    pub fn with_read_files_base_dir(mut self, dir: impl Into<std::path::PathBuf>) -> Self {
        self.sources = self
            .sources
            .with_table_function(READ_FILES, Arc::new(ReadFiles::with_base_dir(dir)));
        self
    }

    /// Replaces the clock `now()` is read from (the system clock by default).
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.streaming_sources =
            streaming_sources(&self.scheduler, &self.storage, &clock, &BTreeMap::new());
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
            Statement::ShowTables => show_tables(&self.catalog.snapshot()?.tables)?,
            Statement::ShowQueries => {
                let queries = self.catalog.snapshot()?.queries;
                show_queries(&queries, &self.queries)?
            }
            Statement::CreateTableAs { name, query, sql } => {
                let id = self.create_table_as(&name, &query, &sql, ct).await?;
                let status = format!("created table {name} (streaming query {id})");
                return send(out, ct, SqlOutput::Status(status)).await;
            }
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
            Statement::DropTable { name } => {
                let stopped = self.drop_table(&name).await?;
                let status = match stopped.len() {
                    0 => format!("dropped table {name}"),
                    _ => format!(
                        "dropped table {name} (stopped streaming queries {})",
                        stopped.join(", ")
                    ),
                };
                return send(out, ct, SqlOutput::Status(status)).await;
            }
            Statement::DropQuery { id } => {
                self.queries.drop_query(&id).await?;
                let status = format!("dropped streaming query {id}");
                return send(out, ct, SqlOutput::Status(status)).await;
            }
            Statement::Select(query) => return self.select(&query, out, ct).await,
            Statement::InsertSelect {
                deployment,
                columns,
                query,
                sql,
            } => {
                let id = self
                    .streaming_insert(&deployment, columns.as_deref(), &query, &sql, ct)
                    .await?;
                let status = format!(
                    "streaming insert into deploy.{deployment} registered (streaming query {id})"
                );
                return send(out, ct, SqlOutput::Status(status)).await;
            }
            Statement::SelectDeploy {
                function,
                name,
                query,
            } => {
                let tasks = self.select_deploy(&function, &name, &query, ct).await?;
                select_deploy_result(&name, tasks)?
            }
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
    /// commits it has when the query starts, with `now()` fixed for the query; `read_files(...)`
    /// also has `now()` fixed. For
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
            SourceRef::TableFunction { name, .. } if name == READ_FILES => planned,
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

    /// `create table <name> as (select ... from batch(<source>, n, 'interval') [where ...])`,
    /// where the source is `deploy.x` or a streaming table: subscribes to the deployment's
    /// exchange as a blocking subscriber (or opens a table follower), creates the streaming
    /// table with the query's output schema, records the query in the catalog and starts it in
    /// the background. Returns the query's id once it is registered. Errors if the table
    /// exists or the source is not `batch(...)`.
    async fn create_table_as(
        &self,
        name: &str,
        query: &sqlparser::ast::Query,
        sql: &str,
        ct: &CancellationToken,
    ) -> Result<String, SqlError> {
        if self.catalog.table(name)?.is_some() {
            return Err(CatalogError::TableExists(name.to_string()).into());
        }
        let source = match select_source(query)? {
            source @ SourceRef::TableFunction { .. } => stream_endpoint(source)?,
            other => return Err(SqlError::CreateTableAsSource(other.to_string())),
        };

        let query_start_ts = self.clock.now_micros();
        let pipeline = self
            .plan_streaming(query, query_start_ts, &BTreeMap::new(), ct)
            .await?;

        self.storage
            .create_table(name, pipeline.schema().clone(), true)?;
        let query = StreamingQuery {
            id: self.new_query_id()?,
            sql: sql.to_string(),
            kind: QueryKind::CreateTableAs,
            query_start_ts,
            sources: vec![source],
            target: QueryEndpoint::Table(name.to_string()),
            cursors: BTreeMap::new(),
        };
        if let Err(err) = self.catalog.create_query(query.clone()) {
            // The table has no commits (and no files) yet.
            if let Err(drop_err) = self.catalog.drop_table(name) {
                tracing::warn!(table = name, error = %drop_err, "cannot remove table");
            }
            return Err(err.into());
        }
        self.queries
            .start_create_table_as(&query, name.to_string(), pipeline);
        // A source table dropped while the query was being registered stopped its queries
        // before this one was in the catalog.
        if let Some(err) = self.dropped_source_table(&query)? {
            self.queries.stop_and_remove(&query.id);
            return Err(err);
        }
        Ok(query.id)
    }

    /// `insert into deploy.<deployment> [(columns)] select ... from <source> [where ...]`,
    /// where the source is `deploy.x` or a streaming table (each batch passed through) or
    /// `batch(<source>, n, 'interval')` (one insert per window): subscribes to the source's
    /// exchange as a blocking subscriber (or opens a table follower), checks the query's output schema against the target's input
    /// schema, records the query in the catalog and starts it in the background. Returns the
    /// query's id once it is registered.
    async fn streaming_insert(
        &self,
        deployment: &str,
        columns: Option<&[String]>,
        query: &sqlparser::ast::Query,
        sql: &str,
        ct: &CancellationToken,
    ) -> Result<String, SqlError> {
        let router = self.scheduler.deployment_input(deployment)?;
        let input_schema = router
            .input_schema()
            .cloned()
            .ok_or_else(|| SchedulerError::NoInputSchema(deployment.to_string()))?;
        let source = match select_source(query)? {
            SourceRef::Deployment { name } => QueryEndpoint::Deployment(name),
            SourceRef::Table { name } => QueryEndpoint::Table(name),
            source @ SourceRef::TableFunction { .. } => {
                stream_endpoint(source).map_err(|e| match e {
                    SqlError::CreateTableAsSource(s) => SqlError::StreamingInsertSource(s),
                    other => other,
                })?
            }
        };

        let query_start_ts = self.clock.now_micros();
        let pipeline = self
            .plan_streaming(query, query_start_ts, &BTreeMap::new(), ct)
            .await?;
        let mapping = InsertMapping::new(deployment, &input_schema, columns, pipeline.schema())?;

        let query = StreamingQuery {
            id: self.new_query_id()?,
            sql: sql.to_string(),
            kind: QueryKind::StreamingInsert,
            query_start_ts,
            sources: vec![source],
            target: QueryEndpoint::Deployment(deployment.to_string()),
            cursors: BTreeMap::new(),
        };
        self.catalog.create_query(query.clone())?;
        self.queries
            .start_streaming_insert(&query, router.clone(), mapping, pipeline);
        // A deployment dropped while the query was being registered ran its drop hook before
        // the query was in the catalog.
        let dropped = if router.is_closed() {
            Some(deployment)
        } else {
            match &query.sources[0] {
                QueryEndpoint::Deployment(name) if self.scheduler.deployment(name).is_none() => {
                    Some(name.as_str())
                }
                _ => None,
            }
        };
        if let Some(name) = dropped {
            self.queries.stop_and_remove(&query.id);
            return Err(SchedulerError::DeploymentNotFound(name.to_string()).into());
        }
        if let Some(err) = self.dropped_source_table(&query)? {
            self.queries.stop_and_remove(&query.id);
            return Err(err);
        }
        Ok(query.id)
    }

    /// Plans the `select` of a streaming query over the streaming sources. `now()` is
    /// evaluated once per batch (or window); `query_start_ts()` stays `query_start_ts`, the
    /// time the query was created (the catalog's `StreamingQuery::query_start_ts`). Table
    /// followers start after their table's entry in `cursors` (from the first commit if none).
    async fn plan_streaming(
        &self,
        query: &sqlparser::ast::Query,
        query_start_ts: i64,
        cursors: &BTreeMap<String, u64>,
        ct: &CancellationToken,
    ) -> Result<SelectPipeline, SqlError> {
        let restored;
        let sources = if cursors.is_empty() {
            &self.streaming_sources
        } else {
            restored = streaming_sources(&self.scheduler, &self.storage, &self.clock, cursors);
            &restored
        };
        let planned = tokio::select! {
            _ = ct.cancelled() => return Err(SqlError::Cancelled),
            planned = plan_select(query, sources, EvalContext::new(query_start_ts)) => planned?,
        };
        let clock = self.clock.clone();
        let start_ctx = EvalContext::new(query_start_ts);
        Ok(planned.with_context_fn(Box::new(move || start_ctx.with_now(clock.now_micros()))))
    }

    /// Restarts every streaming query recorded in the catalog by an earlier run of the node
    /// (see `docs/ARCHITECTURE.md` §11), with its saved `query_start_ts`; table followers
    /// resume after the query's saved cursors. The query's deployments must have been
    /// restored in the scheduler first ([`TaskScheduler::restore`]). A query that cannot be
    /// restarted (its statement no longer plans, e.g. a source is missing) is logged and stays
    /// in the catalog as `stopped`. Queries already running here are skipped. Returns the ids
    /// of the restarted queries.
    pub async fn restore_queries(&self) -> Result<Vec<String>, SqlError> {
        let ct = CancellationToken::new();
        let mut restored = Vec::new();
        for query in self.catalog.snapshot()?.queries.into_values() {
            if self.queries.state(&query.id) != QueryState::Stopped {
                continue;
            }
            match self.restore_query(&query, &ct).await {
                Ok(()) => {
                    tracing::info!(query = %query.id, "restored streaming query");
                    restored.push(query.id);
                }
                Err(err) => {
                    tracing::error!(query = %query.id, error = %err, "cannot restore streaming query")
                }
            }
        }
        Ok(restored)
    }

    /// Re-plans the persisted statement of `query` and starts it.
    async fn restore_query(
        &self,
        query: &StreamingQuery,
        ct: &CancellationToken,
    ) -> Result<(), SqlError> {
        match (parse_statement(&query.sql)?, query.kind, &query.target) {
            (
                Statement::CreateTableAs {
                    name,
                    query: select,
                    ..
                },
                QueryKind::CreateTableAs,
                QueryEndpoint::Table(target),
            ) if &name == target => {
                if self.catalog.table(&name)?.is_none() {
                    return Err(CatalogError::TableNotFound(name).into());
                }
                let pipeline = self
                    .plan_streaming(&select, query.query_start_ts, &query.cursors, ct)
                    .await?;
                self.queries.start_create_table_as(query, name, pipeline);
                Ok(())
            }
            (
                Statement::InsertSelect {
                    deployment,
                    columns,
                    query: select,
                    ..
                },
                QueryKind::StreamingInsert,
                QueryEndpoint::Deployment(target),
            ) if &deployment == target => {
                let router = self.scheduler.deployment_input(&deployment)?;
                let input_schema = router
                    .input_schema()
                    .cloned()
                    .ok_or_else(|| SchedulerError::NoInputSchema(deployment.clone()))?;
                let pipeline = self
                    .plan_streaming(&select, query.query_start_ts, &query.cursors, ct)
                    .await?;
                let mapping = InsertMapping::new(
                    &deployment,
                    &input_schema,
                    columns.as_deref(),
                    pipeline.schema(),
                )?;
                self.queries
                    .start_streaming_insert(query, router, mapping, pipeline);
                Ok(())
            }
            _ => Err(SqlError::RestoreMismatch(query.id.clone())),
        }
    }

    /// The error to report if a source table of `query` no longer exists.
    fn dropped_source_table(&self, query: &StreamingQuery) -> Result<Option<SqlError>, SqlError> {
        for source in &query.sources {
            if let QueryEndpoint::Table(name) = source {
                if self.catalog.table(name)?.is_none() {
                    return Ok(Some(CatalogError::TableNotFound(name.clone()).into()));
                }
            }
        }
        Ok(None)
    }

    /// A short id not used by any streaming query in the catalog.
    fn new_query_id(&self) -> Result<String, SqlError> {
        loop {
            let id = Uuid::new_v4().simple().to_string()[..8].to_string();
            if self.catalog.query(&id)?.is_none() {
                return Ok(id);
            }
        }
    }

    /// `deploy function(args) as name`: a one-task deployment. The function must be registered
    /// by a connected worker and the args must be literals matching its signature.
    fn deploy(
        &self,
        function: &str,
        args: &[sqlparser::ast::Expr],
        name: &str,
    ) -> Result<(), SqlError> {
        let signature = self.signature(function)?;
        let values = convert_args(function, &signature.arg_types, args)?;
        self.scheduler
            .create_deployment(name, function, vec![values])?;
        Ok(())
    }

    /// `select deploy(function(exprs), 'name') from <source> [where] [limit n]`: runs the query
    /// (whose projection is the function's args), converts every row's values to the
    /// function's arg types and creates one deployment with one task per row. Returns the
    /// number of tasks. Nothing is created if the name exists, the function is unknown, the
    /// query selects no rows or any row's args do not match the signature.
    async fn select_deploy(
        &self,
        function: &str,
        name: &str,
        query: &sqlparser::ast::Query,
        ct: &CancellationToken,
    ) -> Result<usize, SqlError> {
        let signature = self.signature(function)?;
        if self.scheduler.deployment(name).is_some() || self.catalog.deployment(name)?.is_some() {
            return Err(SchedulerError::DeploymentExists(name.to_string()).into());
        }
        let ctx = EvalContext::new(self.clock.now_micros());
        let mut pipeline = tokio::select! {
            _ = ct.cancelled() => return Err(SqlError::Cancelled),
            planned = plan_select(query, &self.sources, ctx) => planned?,
        };
        if pipeline.schema().fields().len() != signature.arg_types.len() {
            return Err(DeployError::ArgCount {
                function: function.to_string(),
                expected: signature.arg_types.len(),
                actual: pipeline.schema().fields().len(),
            }
            .into());
        }
        let mut task_args = Vec::new();
        loop {
            let batch = tokio::select! {
                _ = ct.cancelled() => return Err(SqlError::Cancelled),
                batch = pipeline.next_batch() => batch?,
            };
            let Some(batch) = batch else {
                break;
            };
            task_args.extend(convert_columns(
                function,
                &signature.arg_types,
                batch.columns(),
                task_args.len() + 1,
            )?);
        }
        if task_args.is_empty() {
            return Err(DeployError::NoRows(name.to_string()).into());
        }
        let count = task_args.len();
        self.scheduler
            .create_deployment(name, function, task_args)?;
        Ok(count)
    }

    /// The signature of `function` as registered by a connected worker.
    fn signature(&self, function: &str) -> Result<FunctionSignature, SqlError> {
        Ok(self
            .scheduler
            .registry()
            .workers()
            .into_iter()
            .find_map(|w| w.functions.into_iter().find(|f| f.name == function))
            .ok_or_else(|| DeployError::UnknownFunction(function.to_string()))?)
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

    /// `drop table name`: stops the streaming queries writing to or reading from the table
    /// (waiting for any commit in flight), removes the table from the catalog and deletes its
    /// files. Returns the ids of the stopped queries. Errors if the table does not exist.
    async fn drop_table(&self, name: &str) -> Result<Vec<String>, SqlError> {
        if self.catalog.table(name)?.is_none() {
            return Err(CatalogError::TableNotFound(name.to_string()).into());
        }
        let stopped = self
            .queries
            .stop_queries_of(&QueryEndpoint::Table(name.to_string()))
            .await?;
        self.storage.drop_table(name).await?;
        Ok(stopped)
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

/// The sources of streaming queries: `deploy.<name>` over blocking subscriptions, streaming
/// tables through table followers (pruning with `clock`'s `now()`), and `batch(...)` of either.
/// Table followers start after their table's entry in `cursors`.
fn streaming_sources(
    scheduler: &TaskScheduler,
    storage: &Arc<TableStorage>,
    clock: &Arc<dyn Clock>,
    cursors: &BTreeMap<String, u64>,
) -> SourceRegistry {
    let blocking = Arc::new(DeploymentSources::with_mode(
        scheduler.clone(),
        SubscriberMode::Blocking,
    ));
    let followers = Arc::new(
        TableFollowers::with_clock(storage.clone(), clock.clone()).with_cursors(cursors.clone()),
    );
    let streams = SourceRegistry::new()
        .with_deployments(blocking.clone())
        .with_tables(followers.clone());
    streams
        .clone()
        .with_table_function("batch", Arc::new(BatchSources::new(Arc::new(streams))))
}

/// The endpoint read by a `batch(<source>, n, 'interval')` source: a deployment or a table.
/// Errors with [`SqlError::CreateTableAsSource`] for other table functions.
fn stream_endpoint(source: SourceRef) -> Result<QueryEndpoint, SqlError> {
    match source {
        SourceRef::TableFunction { name, args } if name == "batch" => {
            let source = BatchArgs::from_exprs(&args)
                .map_err(|e| PlanError::Source(Box::new(e)))?
                .source;
            match stream_source(&source)? {
                SourceRef::Deployment { name } => Ok(QueryEndpoint::Deployment(name)),
                SourceRef::Table { name } => Ok(QueryEndpoint::Table(name)),
                other => Err(SqlError::CreateTableAsSource(other.to_string())),
            }
        }
        other => Err(SqlError::CreateTableAsSource(other.to_string())),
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

/// Columns of the result of `select deploy(...)`.
pub fn select_deploy_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("task_count", DataType::UInt64, false),
    ]))
}

/// The one-row result of `select deploy(...)`: the deployment's name and task count.
fn select_deploy_result(name: &str, tasks: usize) -> Result<RecordBatch, ArrowError> {
    RecordBatch::try_new(
        select_deploy_schema(),
        vec![
            Arc::new(StringArray::from(vec![name])),
            Arc::new(UInt64Array::from(vec![tasks as u64])),
        ],
    )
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

/// Columns of `show tables`.
pub fn tables_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("streaming", DataType::Boolean, false),
        Field::new("commit_count", DataType::UInt64, false),
        Field::new("row_count", DataType::UInt64, false),
    ]))
}

/// Columns of `show queries`.
pub fn queries_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("kind", DataType::Utf8, false),
        Field::new("state", DataType::Utf8, false),
        Field::new("target", DataType::Utf8, false),
        Field::new("sql", DataType::Utf8, false),
    ]))
}

pub fn query_kind_name(kind: QueryKind) -> &'static str {
    match kind {
        QueryKind::CreateTableAs => "create_table_as",
        QueryKind::StreamingInsert => "streaming_insert",
    }
}

fn endpoint_name(endpoint: &QueryEndpoint) -> String {
    endpoint.to_string()
}

/// One row per table, sorted by name.
fn show_tables(tables: &BTreeMap<String, Table>) -> Result<RecordBatch, ArrowError> {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            tables.values().map(|t| t.name.as_str()),
        )),
        Arc::new(BooleanArray::from_iter(
            tables.values().map(|t| Some(t.streaming)),
        )),
        Arc::new(UInt64Array::from_iter_values(
            tables.values().map(|t| t.commits.len() as u64),
        )),
        Arc::new(UInt64Array::from_iter_values(
            tables
                .values()
                .map(|t| t.commits.iter().map(|c| c.row_count).sum::<u64>()),
        )),
    ];
    RecordBatch::try_new(tables_schema(), columns)
}

/// One row per streaming query in the catalog, sorted by id, with its state on this node.
fn show_queries(
    queries: &BTreeMap<String, StreamingQuery>,
    running: &StreamingQueries,
) -> Result<RecordBatch, ArrowError> {
    let states: Vec<QueryState> = queries.keys().map(|id| running.state(id)).collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            queries.values().map(|q| q.id.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            queries.values().map(|q| query_kind_name(q.kind)),
        )),
        Arc::new(StringArray::from_iter_values(
            states.iter().map(|s| s.name()),
        )),
        Arc::new(StringArray::from_iter_values(
            queries.values().map(|q| endpoint_name(&q.target)),
        )),
        Arc::new(StringArray::from_iter_values(
            queries.values().map(|q| q.sql.as_str()),
        )),
    ];
    RecordBatch::try_new(queries_schema(), columns)
}
