//! Persisted streaming queries (see `docs/ARCHITECTURE.md` §4.4 and §10.3).
//!
//! [`StreamingQueries`] runs each registered query as a tokio task. A `CreateTableAs` query
//! reads its planned [`SelectPipeline`] (a `batch(...)` source subscribed to the deployment's
//! exchange as a blocking subscriber, so it backpressures the deployment's tasks) and writes
//! every output batch (one window, filtered and projected) as one commit to its table.
//!
//! A query is stopped and removed from the catalog when its source deployment is dropped
//! ([`DeploymentDropHook`]); the table it wrote is kept.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info};

use super::deploy::DeploymentDropHook;
use super::planner::SelectPipeline;
use crate::pulse_db::catalog::{QueryEndpoint, StreamingQuery};
use crate::pulse_db::storage::TableStorage;

/// The runtime state of a streaming query, shown by `show queries`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryState {
    /// Its task is running.
    Running,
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
            QueryState::Finished => "finished",
            QueryState::Failed => "failed",
            QueryState::Stopped => "stopped",
        }
    }
}

struct Entry {
    ct: CancellationToken,
    state: QueryState,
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
        let ct = self.inner.shutdown.child_token();
        self.lock().insert(
            id.clone(),
            Entry {
                ct: ct.clone(),
                state: QueryState::Running,
            },
        );
        let this = self.clone();
        tokio::spawn(async move {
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
                    if let Some(entry) = this.lock().get_mut(&id) {
                        entry.state = state;
                    }
                    info!(query = %id, state = state.name(), "streaming query ended");
                }
                None => info!(query = %id, "streaming query stopped"),
            }
        });
    }

    /// Stops query `id` if it runs here and removes it from the catalog. Returns whether it
    /// was in the catalog.
    pub fn stop_and_remove(&self, id: &str) -> bool {
        if let Some(entry) = self.lock().remove(id) {
            entry.ct.cancel();
        }
        match self.inner.storage.catalog().drop_query(id) {
            Ok(_) => true,
            Err(err) => {
                debug!(query = %id, error = %err, "cannot remove streaming query");
                false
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
        let dependent: Vec<String> = match self.inner.storage.catalog().snapshot() {
            Ok(state) => {
                let endpoint = QueryEndpoint::Deployment(name.to_string());
                state
                    .queries
                    .into_values()
                    .filter(|q| q.sources.contains(&endpoint) || q.target == endpoint)
                    .map(|q| q.id)
                    .collect()
            }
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
