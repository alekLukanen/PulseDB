use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use thiserror::Error;

use super::clock::{Clock, SystemClock};
use super::graph::{DependencyGraph, QueryLoop};
use super::model::*;

/// Manifest file name inside `data_dir`.
pub const MANIFEST_FILE: &str = "catalog.json";
/// Temporary file written before being renamed over [`MANIFEST_FILE`].
pub const MANIFEST_TMP_FILE: &str = "catalog.json.tmp";

#[derive(Debug, Error)]
pub enum CatalogError {
    #[error("I/O error occurred: {0}")]
    Io(#[from] io::Error),
    #[error("Serde error occurred: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("function '{0}' is already registered with a different signature")]
    FunctionSignatureConflict(String),
    #[error("function '{0}' not found")]
    FunctionNotFound(String),
    #[error("deployment '{0}' already exists")]
    DeploymentExists(String),
    #[error("deployment '{0}' not found")]
    DeploymentNotFound(String),
    #[error("table '{0}' already exists")]
    TableExists(String),
    #[error("table '{0}' not found")]
    TableNotFound(String),
    #[error("streaming query '{0}' already exists")]
    QueryExists(String),
    #[error("streaming query '{0}' not found")]
    QueryNotFound(String),
    #[error("streaming query would create a loop: {0}")]
    QueryLoop(QueryLoop),
    #[error("catalog lock poisoned")]
    LockPoisoned,
}

/// The node's catalog: in-memory state behind a lock, persisted to `<data_dir>/catalog.json`.
///
/// Every mutation is written to disk (temp file, fsync, rename) before it returns. If the write
/// fails, the in-memory state is left unchanged.
pub struct Catalog {
    data_dir: PathBuf,
    clock: Arc<dyn Clock>,
    state: Mutex<CatalogState>,
}

impl std::fmt::Debug for Catalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Catalog")
            .field("data_dir", &self.data_dir)
            .finish_non_exhaustive()
    }
}

impl Catalog {
    /// Load the catalog from `data_dir` using the system clock. A missing manifest means an
    /// empty catalog; a leftover temp file is ignored. `data_dir` is created if needed.
    pub fn load(data_dir: impl Into<PathBuf>) -> Result<Self, CatalogError> {
        Self::load_with_clock(data_dir, Arc::new(SystemClock))
    }

    /// Like [`Catalog::load`] with an injected clock for commit timestamps.
    pub fn load_with_clock(
        data_dir: impl Into<PathBuf>,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, CatalogError> {
        let data_dir = data_dir.into();
        fs::create_dir_all(&data_dir)?;
        let state = match fs::read(data_dir.join(MANIFEST_FILE)) {
            Ok(bytes) => serde_json::from_slice(&bytes)?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => CatalogState::default(),
            Err(e) => return Err(e.into()),
        };
        Ok(Self {
            data_dir,
            clock,
            state: Mutex::new(state),
        })
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub fn manifest_path(&self) -> PathBuf {
        self.data_dir.join(MANIFEST_FILE)
    }

    /// A copy of the whole catalog state.
    pub fn snapshot(&self) -> Result<CatalogState, CatalogError> {
        Ok(self.lock()?.clone())
    }

    pub fn function(&self, name: &str) -> Result<Option<Function>, CatalogError> {
        Ok(self.lock()?.functions.get(name).cloned())
    }

    pub fn deployment(&self, name: &str) -> Result<Option<Deployment>, CatalogError> {
        Ok(self.lock()?.deployments.get(name).cloned())
    }

    pub fn table(&self, name: &str) -> Result<Option<Table>, CatalogError> {
        Ok(self.lock()?.tables.get(name).cloned())
    }

    pub fn query(&self, id: &str) -> Result<Option<StreamingQuery>, CatalogError> {
        Ok(self.lock()?.queries.get(id).cloned())
    }

    // ----- functions -----

    /// Record a function signature. Returns `true` if it was added, `false` if an identical
    /// signature was already recorded. A different signature under the same name is rejected.
    pub fn register_function(&self, function: Function) -> Result<bool, CatalogError> {
        let mut guard = self.lock()?;
        if let Some(existing) = guard.functions.get(&function.name) {
            if *existing == function {
                return Ok(false);
            }
            return Err(CatalogError::FunctionSignatureConflict(function.name));
        }
        self.commit(&mut guard, |state| {
            state.functions.insert(function.name.clone(), function);
            Ok(true)
        })
    }

    /// Drop a function signature unless a deployment uses it. Returns `true` if it was dropped,
    /// `false` if it is in use or not recorded.
    pub fn drop_function_if_unused(&self, name: &str) -> Result<bool, CatalogError> {
        let mut guard = self.lock()?;
        if !guard.functions.contains_key(name)
            || guard.deployments.values().any(|d| d.function == name)
        {
            return Ok(false);
        }
        self.commit(&mut guard, |state| {
            state.functions.remove(name);
            Ok(true)
        })
    }

    pub fn drop_function(&self, name: &str) -> Result<Function, CatalogError> {
        self.mutate(|state| {
            state
                .functions
                .remove(name)
                .ok_or_else(|| CatalogError::FunctionNotFound(name.to_string()))
        })
    }

    // ----- deployments -----

    pub fn create_deployment(&self, deployment: Deployment) -> Result<(), CatalogError> {
        self.mutate(|state| {
            if state.deployments.contains_key(&deployment.name) {
                return Err(CatalogError::DeploymentExists(deployment.name));
            }
            state
                .deployments
                .insert(deployment.name.clone(), deployment);
            Ok(())
        })
    }

    /// Create a deployment and record its function's signature in one mutation, so the
    /// signature cannot be forgotten in between. A different signature under the same name is
    /// rejected.
    pub fn create_deployment_with_function(
        &self,
        function: Function,
        deployment: Deployment,
    ) -> Result<(), CatalogError> {
        self.mutate(|state| {
            if state.deployments.contains_key(&deployment.name) {
                return Err(CatalogError::DeploymentExists(deployment.name));
            }
            match state.functions.get(&function.name) {
                Some(existing) if *existing != function => {
                    return Err(CatalogError::FunctionSignatureConflict(function.name));
                }
                Some(_) => {}
                None => {
                    state.functions.insert(function.name.clone(), function);
                }
            }
            state
                .deployments
                .insert(deployment.name.clone(), deployment);
            Ok(())
        })
    }

    /// Set the state and worker of several tasks in one mutation. Updates for deployments or
    /// tasks that are not in the catalog are ignored.
    pub fn update_tasks(&self, updates: &[TaskUpdate]) -> Result<(), CatalogError> {
        if updates.is_empty() {
            return Ok(());
        }
        self.mutate(|state| {
            for update in updates {
                let task = state
                    .deployments
                    .get_mut(&update.deployment)
                    .and_then(|d| d.tasks.iter_mut().find(|t| t.task_id == update.task_id));
                if let Some(task) = task {
                    task.state = update.state;
                    task.worker = update.worker.clone();
                }
            }
            Ok(())
        })
    }

    pub fn drop_deployment(&self, name: &str) -> Result<Deployment, CatalogError> {
        self.mutate(|state| {
            state
                .deployments
                .remove(name)
                .ok_or_else(|| CatalogError::DeploymentNotFound(name.to_string()))
        })
    }

    // ----- tables -----

    pub fn create_table(&self, table: Table) -> Result<(), CatalogError> {
        self.mutate(|state| {
            if state.tables.contains_key(&table.name) {
                return Err(CatalogError::TableExists(table.name));
            }
            state.tables.insert(table.name.clone(), table);
            Ok(())
        })
    }

    pub fn drop_table(&self, name: &str) -> Result<Table, CatalogError> {
        self.mutate(|state| {
            state
                .tables
                .remove(name)
                .ok_or_else(|| CatalogError::TableNotFound(name.to_string()))
        })
    }

    /// Append a commit to a table, assigning the next `commit_seq` (starting at 1) and
    /// `commit_ts = max(previous commit_ts, now)`.
    pub fn append_commit(
        &self,
        table: &str,
        files: Vec<String>,
        row_count: u64,
    ) -> Result<Commit, CatalogError> {
        let now = self.clock.now_micros();
        self.mutate(|state| {
            let table = state
                .tables
                .get_mut(table)
                .ok_or_else(|| CatalogError::TableNotFound(table.to_string()))?;
            let (commit_seq, commit_ts) = match table.last_commit() {
                Some(last) => (last.commit_seq + 1, last.commit_ts.max(now)),
                None => (1, now),
            };
            let commit = Commit {
                commit_seq,
                commit_ts,
                files,
                row_count,
            };
            table.commits.push(commit.clone());
            Ok(commit)
        })
    }

    // ----- streaming queries -----

    /// Registers a streaming query. Errors with [`CatalogError::QueryLoop`] if its edges would
    /// close a loop in the [`DependencyGraph`] of the catalog's streaming queries; the check and
    /// the insert happen under one lock, so concurrent statements cannot close a loop together.
    pub fn create_query(&self, query: StreamingQuery) -> Result<(), CatalogError> {
        self.mutate(|state| {
            if state.queries.contains_key(&query.id) {
                return Err(CatalogError::QueryExists(query.id));
            }
            let graph = DependencyGraph::from_queries(state.queries.values());
            if let Some(found) = graph.loop_with(&query.sources, &query.target) {
                return Err(CatalogError::QueryLoop(found));
            }
            state.queries.insert(query.id.clone(), query);
            Ok(())
        })
    }

    pub fn drop_query(&self, id: &str) -> Result<StreamingQuery, CatalogError> {
        self.mutate(|state| {
            state
                .queries
                .remove(id)
                .ok_or_else(|| CatalogError::QueryNotFound(id.to_string()))
        })
    }

    /// Record `commit_seq` as the last fully delivered commit of `source` for a query.
    pub fn set_query_cursor(
        &self,
        id: &str,
        source: &str,
        commit_seq: u64,
    ) -> Result<(), CatalogError> {
        self.mutate(|state| {
            let query = state
                .queries
                .get_mut(id)
                .ok_or_else(|| CatalogError::QueryNotFound(id.to_string()))?;
            query.cursors.insert(source.to_string(), commit_seq);
            Ok(())
        })
    }

    // ----- internals -----

    fn lock(&self) -> Result<MutexGuard<'_, CatalogState>, CatalogError> {
        self.state.lock().map_err(|_| CatalogError::LockPoisoned)
    }

    fn mutate<R>(
        &self,
        f: impl FnOnce(&mut CatalogState) -> Result<R, CatalogError>,
    ) -> Result<R, CatalogError> {
        let mut guard = self.lock()?;
        self.commit(&mut guard, f)
    }

    /// Apply `f` to a copy of the state, persist the copy, then replace the in-memory state.
    fn commit<R>(
        &self,
        guard: &mut MutexGuard<'_, CatalogState>,
        f: impl FnOnce(&mut CatalogState) -> Result<R, CatalogError>,
    ) -> Result<R, CatalogError> {
        let mut next = (**guard).clone();
        let out = f(&mut next)?;
        self.save(&next)?;
        **guard = next;
        Ok(out)
    }

    fn save(&self, state: &CatalogState) -> Result<(), CatalogError> {
        let bytes = serde_json::to_vec_pretty(state)?;
        let tmp = self.data_dir.join(MANIFEST_TMP_FILE);
        {
            let mut file = File::create(&tmp)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
        }
        fs::rename(&tmp, self.manifest_path())?;
        sync_dir(&self.data_dir)?;
        Ok(())
    }
}

/// Make the rename durable by syncing the directory entry (a no-op where unsupported).
fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(dir)?.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
    Ok(())
}
