//! Persisted streaming queries (see `docs/ARCHITECTURE.md` §4.4 and §10.3).
//!
//! [`StreamingQueries`] runs each registered query as a tokio task. A `CreateTableAs` query
//! reads its planned [`SelectPipeline`] (a `batch(...)` source subscribed to the deployment's
//! exchange as a blocking subscriber, so it backpressures the deployment's tasks) and writes
//! every output batch (one window, filtered and projected) as one commit to its table. A
//! `StreamingInsert` query reads its pipeline (a `deploy.<name>` source, each batch passed
//! through, or a `batch(...)` source, one window per batch), both subscribed as blocking
//! subscribers, and sends every output batch through the target deployment's
//! [`InputRouter`]: it waits while the target's input queues are full (backpressuring the
//! source exchange) and pauses while the target has no running task, never timing out.
//!
//! A source can also be a streaming table, read by a table follower (raw or under `batch()`,
//! see `sql::table_follower`): after each batch is delivered (committed or sent), the last
//! fully delivered `commit_seq` of the table is saved as the query's cursor in the catalog.
//!
//! A query is stopped and removed from the catalog when one of its endpoints (a source or
//! its target) is dropped: a deployment ([`DeploymentDropHook`]) or a table
//! ([`StreamingQueries::stop_queries_of`]), or when the query itself is dropped
//! ([`StreamingQueries::drop_query`]). These work over the endpoints recorded in the catalog,
//! whatever the query's kind. A table a query wrote is kept unless the table is dropped.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info};

use super::deploy::DeploymentDropHook;
use super::insert::InsertMapping;
use super::planner::SelectPipeline;
use crate::pulse_db::catalog::{CatalogError, QueryEndpoint, StreamingQuery};
use crate::pulse_db::input::{InputError, InputRouter};
use crate::pulse_db::storage::TableStorage;

/// The runtime state of a streaming query, shown by `show queries`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryState {
    /// Its task is running.
    Running,
    /// A streaming insert waiting for its target deployment to have a running task.
    Paused,
    /// Its source ended (or its `limit` was reached).
    Finished,
    /// It stopped with an error.
    Failed,
    /// In the catalog but not running on this node (registered by an earlier run).
    Stopped,
}

impl QueryState {
    pub fn name(self) -> &'static str {
        match self {
            QueryState::Running => "running",
            QueryState::Paused => "paused",
            QueryState::Finished => "finished",
            QueryState::Failed => "failed",
            QueryState::Stopped => "stopped",
        }
    }
}

struct Entry {
    ct: CancellationToken,
    state: QueryState,
    /// The query's tokio task; it never stops in the middle of a commit.
    task: Option<JoinHandle<()>>,
}

/// The cursor of a query's table source: the last `commit_seq` saved in the catalog.
struct Cursor {
    table: String,
    saved: u64,
}

impl Cursor {
    /// The cursor of `query`'s table source, if it reads a table.
    fn of(query: &StreamingQuery) -> Option<Self> {
        query.sources.iter().find_map(|source| match source {
            QueryEndpoint::Table(table) => Some(Self {
                table: table.clone(),
                saved: query.cursors.get(table).copied().unwrap_or(0),
            }),
            QueryEndpoint::Deployment(_) => None,
        })
    }
}

struct Inner {
    storage: Arc<TableStorage>,
    shutdown: CancellationToken,
    queries: Mutex<HashMap<String, Entry>>,
}

/// The streaming queries running on this node. Cheap to clone.
#[derive(Clone)]
pub struct StreamingQueries {
    inner: Arc<Inner>,
}

impl StreamingQueries {
    /// Queries write to tables in `storage`; cancelling `shutdown` stops every query (they
    /// stay in the catalog).
    pub fn new(storage: Arc<TableStorage>, shutdown: CancellationToken) -> Self {
        Self {
            inner: Arc::new(Inner {
                storage,
                shutdown,
                queries: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// The runtime state of query `id`: [`QueryState::Stopped`] if it is not known here.
    pub fn state(&self, id: &str) -> QueryState {
        self.lock()
            .get(id)
            .map_or(QueryState::Stopped, |entry| entry.state)
    }

    /// Runs the `CreateTableAs` query `query` (already recorded in the catalog) in the
    /// background: each batch of `pipeline` is committed to `table` until the pipeline ends,
    /// fails or the query is stopped.
    pub fn start_create_table_as(
        &self,
        query: &StreamingQuery,
        table: String,
        mut pipeline: SelectPipeline,
    ) {
        let id = query.id.clone();
        let mut cursor = Cursor::of(query);
        let ct = self.inner.shutdown.child_token();
        // Spawned while holding the lock so the entry exists before the task can update it.
        let mut queries = self.lock();
        let this = self.clone();
        let task_id = id.clone();
        let task_ct = ct.clone();
        let task = tokio::spawn(async move {
            let id = task_id;
            let ct = task_ct;
            info!(query = %id, table = %table, "streaming query started");
            let state = loop {
                let batch = tokio::select! {
                    _ = ct.cancelled() => break None,
                    batch = pipeline.next_batch() => batch,
                };
                match batch {
                    Ok(Some(batch)) => {
                        // A commit is not interrupted, so it is all-or-nothing.
                        if let Err(err) = this.inner.storage.commit(&table, &[batch]).await {
                            error!(query = %id, table = %table, error = %err, "commit failed");
                            break Some(QueryState::Failed);
                        }
                        this.save_cursor(&id, &mut cursor, &pipeline);
                    }
                    Ok(None) => break Some(QueryState::Finished),
                    Err(err) => {
                        error!(query = %id, error = %err, "streaming query failed");
                        break Some(QueryState::Failed);
                    }
                }
            };
            match state {
                Some(state) => {
                    this.set_state(&id, state);
                    info!(query = %id, state = state.name(), "streaming query ended");
                }
                None => info!(query = %id, "streaming query stopped"),
            }
        });
        queries.insert(
            id,
            Entry {
                ct,
                state: QueryState::Running,
                task: Some(task),
            },
        );
    }

    /// Runs the `StreamingInsert` query `query` (already recorded in the catalog) in the
    /// background: each non-empty batch of `pipeline` is mapped onto the target's input schema
    /// with `mapping` and sent through `router`, the target deployment's input router, until
    /// the pipeline ends, fails, the target is dropped or the query is stopped. A send waits
    /// for queue space; while the target has no running task the query is
    /// [`QueryState::Paused`] and holds the batch until a task runs.
    pub fn start_streaming_insert(
        &self,
        query: &StreamingQuery,
        router: Arc<InputRouter>,
        mapping: InsertMapping,
        mut pipeline: SelectPipeline,
    ) {
        let id = query.id.clone();
        let mut cursor = Cursor::of(query);
        let ct = self.inner.shutdown.child_token();
        // Spawned while holding the lock so the entry exists before the task can update it.
        let mut queries = self.lock();
        let this = self.clone();
        let task_id = id.clone();
        let task_ct = ct.clone();
        let task = tokio::spawn(async move {
            let id = task_id;
            let ct = task_ct;
            let target = router.deployment().to_string();
            info!(query = %id, target = %target, "streaming insert started");
            let state = loop {
                let batch = tokio::select! {
                    _ = ct.cancelled() => break None,
                    batch = pipeline.next_batch() => batch,
                };
                let batch = match batch {
                    Ok(Some(batch)) => batch,
                    Ok(None) => break Some(QueryState::Finished),
                    Err(err) => {
                        error!(query = %id, error = %err, "streaming insert failed");
                        break Some(QueryState::Failed);
                    }
                };
                if batch.num_rows() == 0 {
                    continue;
                }
                let batch = match mapping.map(&batch) {
                    Ok(batch) => batch,
                    Err(err) => {
                        error!(query = %id, error = %err, "streaming insert failed");
                        break Some(QueryState::Failed);
                    }
                };
                let sent = tokio::select! {
                    _ = ct.cancelled() => break None,
                    sent = this.send_waiting(&id, &router, batch) => sent,
                };
                if let Err(err) = sent {
                    match err {
                        InputError::Closed(_) => {
                            info!(query = %id, target = %target, "streaming insert target dropped")
                        }
                        err => error!(query = %id, error = %err, "streaming insert failed"),
                    }
                    break Some(QueryState::Failed);
                }
                this.save_cursor(&id, &mut cursor, &pipeline);
            };
            match state {
                Some(state) => {
                    this.set_state(&id, state);
                    info!(query = %id, state = state.name(), "streaming insert ended");
                }
                None => info!(query = %id, "streaming insert stopped"),
            }
        });
        queries.insert(
            id,
            Entry {
                ct,
                state: QueryState::Running,
                task: Some(task),
            },
        );
    }

    /// Sends `batch` through `router`, waiting for queue space, and while the target has no
    /// running task marks query `id` [`QueryState::Paused`] and waits for one.
    async fn send_waiting(
        &self,
        id: &str,
        router: &InputRouter,
        batch: arrow::record_batch::RecordBatch,
    ) -> Result<(), InputError> {
        loop {
            // Cloning a batch only clones its column `Arc`s.
            match router.send(batch.clone()).await {
                Err(InputError::NoRunningTasks(_)) => {
                    info!(query = %id, target = router.deployment(), "streaming insert paused: no running task");
                    self.set_state(id, QueryState::Paused);
                    let waited = router.wait_for_tasks().await;
                    self.set_state(id, QueryState::Running);
                    waited?;
                    info!(query = %id, target = router.deployment(), "streaming insert resumed");
                }
                sent => return sent,
            }
        }
    }

    /// Saves the pipeline's table-follower progress as query `id`'s cursor once it moves
    /// forward; called after a batch is delivered to the target.
    fn save_cursor(&self, id: &str, cursor: &mut Option<Cursor>, pipeline: &SelectPipeline) {
        let (Some(cursor), Some(through)) = (cursor.as_mut(), pipeline.delivered_through()) else {
            return;
        };
        if through <= cursor.saved {
            return;
        }
        match self
            .inner
            .storage
            .catalog()
            .set_query_cursor(id, &cursor.table, through)
        {
            Ok(()) => {
                debug!(query = %id, table = %cursor.table, commit_seq = through, "saved cursor");
                cursor.saved = through;
            }
            // At-least-once: the next save covers it; a dropped query is stopped anyway.
            Err(err) => debug!(query = %id, error = %err, "cannot save cursor"),
        }
    }

    fn set_state(&self, id: &str, state: QueryState) {
        if let Some(entry) = self.lock().get_mut(id) {
            entry.state = state;
        }
    }

    /// `drop query <id>`: stops query `id` if it runs here, waits for its task to end (so no
    /// commit is in flight), then removes it from the catalog. Its target is kept. Errors
    /// with [`CatalogError::QueryNotFound`] if the catalog has no such query.
    pub async fn drop_query(&self, id: &str) -> Result<(), CatalogError> {
        if self.inner.storage.catalog().query(id)?.is_none() {
            return Err(CatalogError::QueryNotFound(id.to_string()));
        }
        self.stop(id).await;
        self.inner.storage.catalog().drop_query(id)?;
        info!(query = %id, "dropped streaming query");
        Ok(())
    }

    /// Stops and removes every query that has `endpoint` as a source or as its target,
    /// waiting for their tasks to end. Returns the ids of the removed queries.
    pub async fn stop_queries_of(
        &self,
        endpoint: &QueryEndpoint,
    ) -> Result<Vec<String>, CatalogError> {
        let ids = self.dependents(endpoint)?;
        for id in &ids {
            self.stop(id).await;
            self.remove_from_catalog(id);
        }
        Ok(ids)
    }

    /// The ids of the queries in the catalog reading from or writing to `endpoint`.
    fn dependents(&self, endpoint: &QueryEndpoint) -> Result<Vec<String>, CatalogError> {
        Ok(self
            .inner
            .storage
            .catalog()
            .snapshot()?
            .queries
            .into_values()
            .filter(|q| q.sources.contains(endpoint) || &q.target == endpoint)
            .map(|q| q.id)
            .collect())
    }

    /// Cancels query `id` if it runs here and waits for its task to end.
    async fn stop(&self, id: &str) {
        let entry = self.lock().remove(id);
        if let Some(entry) = entry {
            entry.ct.cancel();
            if let Some(task) = entry.task {
                if let Err(err) = task.await {
                    error!(query = %id, error = %err, "streaming query task panicked");
                }
            }
        }
    }

    fn remove_from_catalog(&self, id: &str) -> bool {
        match self.inner.storage.catalog().drop_query(id) {
            Ok(_) => true,
            Err(err) => {
                debug!(query = %id, error = %err, "cannot remove streaming query");
                false
            }
        }
    }

    /// Stops query `id` if it runs here (without waiting for its task) and removes it from
    /// the catalog. Returns whether it was in the catalog.
    pub fn stop_and_remove(&self, id: &str) -> bool {
        if let Some(entry) = self.lock().remove(id) {
            entry.ct.cancel();
        }
        self.remove_from_catalog(id)
    }

    /// Graceful shutdown: cancels every query running here and waits for their tasks to
    /// end, so no commit or cursor save is in flight. The queries stay in the catalog (with
    /// their saved cursors) and are restarted on the next start.
    pub async fn shutdown(&self) {
        let entries: Vec<(String, Entry)> = self.lock().drain().collect();
        for (_, entry) in &entries {
            entry.ct.cancel();
        }
        for (id, entry) in entries {
            if let Some(task) = entry.task {
                if let Err(err) = task.await {
                    error!(query = %id, error = %err, "streaming query task panicked");
                }
            }
        }
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, Entry>> {
        // The map is only touched by short critical sections that cannot panic.
        self.inner
            .queries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl DeploymentDropHook for StreamingQueries {
    /// Stops and removes every query reading from or writing to deployment `name`.
    fn deployment_dropped(&self, name: &str) {
        let dependent = match self.dependents(&QueryEndpoint::Deployment(name.to_string())) {
            Ok(ids) => ids,
            Err(err) => {
                error!(deployment = name, error = %err, "cannot read streaming queries");
                return;
            }
        };
        for id in dependent {
            if self.stop_and_remove(&id) {
                info!(query = %id, deployment = name, "stopped streaming query of dropped deployment");
            }
        }
    }
}
