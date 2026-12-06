//! Table sources for snapshot `select`s (see `docs/ARCHITECTURE.md` §10.2).
//!
//! [`TableSources`] resolves [`SourceRef::Table`] by taking the table's commit list from the
//! catalog when the query starts. Only those commits are read, in `commit_seq` order, one commit
//! at a time through [`TableStorage`]; commits added later are never seen, even for streaming
//! tables. An unknown table is a [`PlanError::UnknownSource`].

use std::collections::VecDeque;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;

use super::planner::{BatchSource, BoxFuture, PlanError, SourceRef, SourceResolver};
use crate::pulse_db::catalog::Commit;
use crate::pulse_db::storage::TableStorage;

/// Opens snapshot sources over the tables of a [`TableStorage`].
#[derive(Clone)]
pub struct TableSources {
    storage: Arc<TableStorage>,
}

impl TableSources {
    pub fn new(storage: Arc<TableStorage>) -> Self {
        Self { storage }
    }

    /// Snapshots the commit list of `name` as it is now.
    pub fn open(&self, name: &str) -> Result<TableSource, PlanError> {
        let table = self
            .storage
            .catalog()
            .table(name)
            .map_err(|e| PlanError::Source(Box::new(e)))?
            .ok_or_else(|| PlanError::UnknownSource(name.to_string()))?;
        let mut commits = table.commits;
        commits.sort_by_key(|c| c.commit_seq);
        Ok(TableSource {
            storage: self.storage.clone(),
            schema: table.schema,
            commits: commits.into(),
            pending: VecDeque::new(),
        })
    }
}

impl SourceResolver for TableSources {
    fn resolve<'a>(
        &'a self,
        source: &'a SourceRef,
    ) -> BoxFuture<'a, Result<Box<dyn BatchSource>, PlanError>> {
        let res = match source {
            SourceRef::Table { name } => {
                self.open(name).map(|s| Box::new(s) as Box<dyn BatchSource>)
            }
            other => Err(PlanError::UnknownSource(other.to_string())),
        };
        Box::pin(async move { res })
    }
}

/// A snapshot of a table's commits. Each commit's files are read only when its batches are
/// needed, so a query that stops early (a `limit`) does not read the rest.
pub struct TableSource {
    storage: Arc<TableStorage>,
    schema: SchemaRef,
    /// Commits not read yet, in `commit_seq` order.
    commits: VecDeque<Commit>,
    /// Batches of the last commit read, not yet returned.
    pending: VecDeque<RecordBatch>,
}

impl TableSource {
    /// The `commit_seq`s of the commits not read yet.
    pub fn remaining_commits(&self) -> Vec<u64> {
        self.commits.iter().map(|c| c.commit_seq).collect()
    }
}

impl BatchSource for TableSource {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn next_batch(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>, PlanError>> {
        Box::pin(async move {
            loop {
                if let Some(batch) = self.pending.pop_front() {
                    return Ok(Some(batch));
                }
                let Some(commit) = self.commits.pop_front() else {
                    return Ok(None);
                };
                let batches = self
                    .storage
                    .read_commits(&self.schema, std::slice::from_ref(&commit))
                    .await
                    .map_err(|e| PlanError::Source(Box::new(e)))?;
                self.pending.extend(batches);
            }
        })
    }
}
