//! Streaming tables as stream sources: table followers (see `docs/ARCHITECTURE.md` §10.7).
//!
//! A [`TableFollower`] is the source of a streaming statement that reads a streaming table, raw
//! (`insert into deploy.y select ... from t`) or under `batch(t, n, 'interval')`. It first
//! **backfills** the table's existing commits in `commit_seq` order, then **follows** new
//! commits as they land, using the [`TableStorage::subscribe`] commit notifications. While the
//! table gets no new commits (no writer) it idles; it ends when the table is dropped.
//!
//! Like snapshot table sources, rows carry the hidden columns `__commit_seq` and `__commit_ts`,
//! and commits are **pruned** with the prunable conjuncts of the query's `where` predicate
//! (see [`prune_commits`]), so `where t.__commit_ts > query_start_ts()` only reads commits made
//! after the query was created. For followers, `now()` in a pruning conjunct is the time the
//! commits are listed.
//!
//! **Cursor:** a follower reports, through [`BatchSource::delivered_through`], the last
//! `commit_seq` all of whose rows it has returned. Streaming queries save that as the query's
//! cursor once the batches are delivered to the target, and a follower can resume after a
//! saved cursor ([`TableFollowers::open_after`], or [`TableFollowers::with_cursors`] for a
//! restored query).

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use sqlparser::ast::Expr;
use tokio::sync::watch;

use super::expr::EvalContext;
use super::planner::{BatchSource, BoxFuture, PlanError, Scan, SourceRef, SourceResolver};
use super::table_source::prune_commits;
use crate::pulse_db::catalog::{Clock, Commit, SystemClock};
use crate::pulse_db::storage::{hidden, TableStorage};

/// Opens [`TableFollower`]s over the streaming tables of a [`TableStorage`]. It resolves
/// [`SourceRef::Table`]; an unknown table is a [`PlanError::UnknownSource`] and a table that is
/// not streaming is [`PlanError::Unsupported`].
#[derive(Clone)]
pub struct TableFollowers {
    storage: Arc<TableStorage>,
    clock: Arc<dyn Clock>,
    /// Saved cursors by table name: a resolved follower of one of these tables starts after
    /// its cursor (a restored streaming query).
    cursors: BTreeMap<String, u64>,
}

impl TableFollowers {
    /// Followers whose pruning `now()` is read from the system clock.
    pub fn new(storage: Arc<TableStorage>) -> Self {
        Self::with_clock(storage, Arc::new(SystemClock))
    }

    /// Followers whose pruning `now()` is read from `clock`.
    pub fn with_clock(storage: Arc<TableStorage>, clock: Arc<dyn Clock>) -> Self {
        Self {
            storage,
            clock,
            cursors: BTreeMap::new(),
        }
    }

    /// Followers that the resolver opens after the saved `cursors` (table name to the last
    /// fully delivered `commit_seq`), for restoring a streaming query.
    pub fn with_cursors(mut self, cursors: BTreeMap<String, u64>) -> Self {
        self.cursors = cursors;
        self
    }

    /// A follower of table `name` from its first commit.
    pub fn open(
        &self,
        name: &str,
        filter: Option<&Expr>,
        ctx: EvalContext,
    ) -> Result<TableFollower, PlanError> {
        self.open_after(name, 0, filter, ctx)
    }

    /// A follower of table `name` that starts after commit `cursor` (0: from the first
    /// commit), pruning commits with `filter` (see the module docs).
    pub fn open_after(
        &self,
        name: &str,
        cursor: u64,
        filter: Option<&Expr>,
        ctx: EvalContext,
    ) -> Result<TableFollower, PlanError> {
        let table = self
            .storage
            .catalog()
            .table(name)
            .map_err(|e| PlanError::Source(Box::new(e)))?
            .ok_or_else(|| PlanError::UnknownSource(name.to_string()))?;
        if !table.streaming {
            return Err(PlanError::Unsupported(format!(
                "following table {name}, which is not a streaming table"
            )));
        }
        // Commits are listed on the first `next_batch`, after subscribing, so a commit made
        // in between is not missed.
        let notifications = self
            .storage
            .subscribe(name)
            .map_err(|e| PlanError::Source(Box::new(e)))?;
        Ok(TableFollower {
            storage: self.storage.clone(),
            clock: self.clock.clone(),
            table: name.to_string(),
            schema: hidden::with_hidden_fields(&table.schema),
            table_schema: table.schema,
            filter: filter.cloned(),
            ctx,
            notifications,
            listed_through: cursor,
            delivered_through: cursor,
            current: cursor,
            commits: VecDeque::new(),
            pending: VecDeque::new(),
        })
    }
}

impl SourceResolver for TableFollowers {
    fn resolve<'a>(
        &'a self,
        source: &'a SourceRef,
    ) -> BoxFuture<'a, Result<Box<dyn BatchSource>, PlanError>> {
        self.resolve_scan(
            source,
            Scan {
                filter: None,
                ctx: EvalContext::new(self.clock.now_micros()),
            },
        )
    }

    fn resolve_scan<'a>(
        &'a self,
        source: &'a SourceRef,
        scan: Scan<'a>,
    ) -> BoxFuture<'a, Result<Box<dyn BatchSource>, PlanError>> {
        let res = match source {
            SourceRef::Table { name } => self
                .open_after(
                    name,
                    self.cursors.get(name).copied().unwrap_or(0),
                    scan.filter,
                    scan.ctx,
                )
                .map(|s| Box::new(s) as Box<dyn BatchSource>),
            other => Err(PlanError::UnknownSource(other.to_string())),
        };
        Box::pin(async move { res })
    }
}

/// Backfills a streaming table's commits, then follows new ones; see the module docs.
/// `next_batch` is cancel safe: a commit is only taken off the queue once it has been read.
pub struct TableFollower {
    storage: Arc<TableStorage>,
    clock: Arc<dyn Clock>,
    table: String,
    /// The table's schema followed by the hidden columns.
    schema: SchemaRef,
    /// The table's schema, as stored in Parquet.
    table_schema: SchemaRef,
    filter: Option<Expr>,
    /// The query's context; `now()` is replaced with the clock's time when pruning.
    ctx: EvalContext,
    notifications: watch::Receiver<u64>,
    /// Every commit up to this `commit_seq` has been listed (queued or pruned).
    listed_through: u64,
    /// Every commit up to this `commit_seq` has had all of its batches returned (or was pruned).
    delivered_through: u64,
    /// The `commit_seq` of the batches in `pending`.
    current: u64,
    /// Listed commits not read yet, in `commit_seq` order.
    commits: VecDeque<Commit>,
    /// Batches of the commit being returned.
    pending: VecDeque<RecordBatch>,
}

impl TableFollower {
    /// The followed table.
    pub fn table(&self) -> &str {
        &self.table
    }

    /// Queues the commits recorded after `listed_through`, minus the pruned ones. Returns
    /// `false` if the table no longer exists.
    fn list_new_commits(&mut self) -> Result<bool, PlanError> {
        let Some(table) = self
            .storage
            .catalog()
            .table(&self.table)
            .map_err(|e| PlanError::Source(Box::new(e)))?
        else {
            return Ok(false);
        };
        let mut new: Vec<Commit> = table
            .commits
            .into_iter()
            .filter(|c| c.commit_seq > self.listed_through)
            .collect();
        if new.is_empty() {
            return Ok(true);
        }
        new.sort_by_key(|c| c.commit_seq);
        self.listed_through = new.last().map_or(self.listed_through, |c| c.commit_seq);
        if let Some(filter) = &self.filter {
            let ctx = self.ctx.with_now(self.clock.now_micros());
            new = prune_commits(new, filter, &ctx);
        }
        self.commits.extend(new);
        Ok(true)
    }

    /// Advances `delivered_through` once every batch handed out so far is done: up to the
    /// last listed commit when nothing is queued, else up to the commit just finished.
    fn mark_progress(&mut self) {
        if !self.pending.is_empty() {
            return;
        }
        let through = match self.commits.front() {
            None => self.listed_through,
            Some(next) => next.commit_seq.saturating_sub(1).max(self.current),
        };
        self.delivered_through = self.delivered_through.max(through);
    }
}

impl BatchSource for TableFollower {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn next_batch(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>, PlanError>> {
        Box::pin(async move {
            loop {
                if let Some(batch) = self.pending.pop_front() {
                    self.mark_progress();
                    return Ok(Some(batch));
                }
                if let Some(commit) = self.commits.front().cloned() {
                    let batches = self
                        .storage
                        .read_commits_with_hidden(&self.table_schema, std::slice::from_ref(&commit))
                        .await
                        .map_err(|e| PlanError::Source(Box::new(e)))?;
                    self.commits.pop_front();
                    self.current = commit.commit_seq;
                    self.pending
                        .extend(batches.into_iter().filter(|b| b.num_rows() > 0));
                    self.mark_progress();
                    continue;
                }
                // Mark the latest notification seen before listing, so a commit recorded
                // after the listing wakes us up.
                self.notifications.borrow_and_update();
                if !self.list_new_commits()? {
                    return Ok(None);
                }
                self.mark_progress();
                if !self.commits.is_empty() {
                    continue;
                }
                // Idle until the next commit; the channel closes when the table is dropped.
                if self.notifications.changed().await.is_err() {
                    return Ok(None);
                }
            }
        })
    }

    fn delivered_through(&self) -> Option<u64> {
        Some(self.delivered_through)
    }
}
