//! Table sources for snapshot `select`s (see `docs/ARCHITECTURE.md` §10.2).
//!
//! [`TableSources`] resolves [`SourceRef::Table`] by taking the table's commit list from the
//! catalog when the query starts. Only those commits are read, in `commit_seq` order, one commit
//! at a time through [`TableStorage`]; commits added later are never seen, even for streaming
//! tables. An unknown table is a [`PlanError::UnknownSource`].
//!
//! Rows carry the hidden columns `__commit_seq` and `__commit_ts`, filled in from their commit
//! (see [`hidden`]); `select *` leaves them out. **Commit pruning:** the conjuncts (`and`) of the
//! `where` predicate that compare a hidden column with a literal, `now()` or `query_start_ts()`
//! (or `±` arithmetic of those, e.g. `now() - interval '1 hour'`) are evaluated once per commit
//! when the query starts, and commits for which one is false or null are dropped from the
//! snapshot, so their files are never read. Every other predicate is only evaluated row by row,
//! and the whole predicate is still applied to every row that is read.

use std::collections::VecDeque;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, TimestampMicrosecondArray, UInt64Array};
use arrow::datatypes::{Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use sqlparser::ast::{BinaryOperator, Expr, FunctionArguments, Ident, ObjectNamePart, Value};

use super::expr::EvalContext;
use super::planner::{BatchSource, BoxFuture, PlanError, Scan, SourceRef, SourceResolver};
use super::projection::filter_mask;
use crate::pulse_db::catalog::Commit;
use crate::pulse_db::storage::hidden::{self, COMMIT_SEQ_COLUMN, COMMIT_TS_COLUMN};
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
        self.open_pruned(name, None, &EvalContext::new(0))
    }

    /// Snapshots the commit list of `name` as it is now, leaving out the commits that `filter`
    /// excludes through its prunable conjuncts on the hidden columns (see the module docs).
    pub fn open_pruned(
        &self,
        name: &str,
        filter: Option<&Expr>,
        ctx: &EvalContext,
    ) -> Result<TableSource, PlanError> {
        let table = self
            .storage
            .catalog()
            .table(name)
            .map_err(|e| PlanError::Source(Box::new(e)))?
            .ok_or_else(|| PlanError::UnknownSource(name.to_string()))?;
        let mut commits = table.commits;
        commits.sort_by_key(|c| c.commit_seq);
        if let Some(filter) = filter {
            commits = prune_commits(commits, filter, ctx);
        }
        Ok(TableSource {
            storage: self.storage.clone(),
            schema: hidden::with_hidden_fields(&table.schema),
            table_schema: table.schema,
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
        self.resolve_scan(
            source,
            Scan {
                filter: None,
                ctx: EvalContext::new(0),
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
                .open_pruned(name, scan.filter, &scan.ctx)
                .map(|s| Box::new(s) as Box<dyn BatchSource>),
            other => Err(PlanError::UnknownSource(other.to_string())),
        };
        Box::pin(async move { res })
    }
}

/// Keeps the commits (in order) for which every prunable conjunct of `filter` is true.
pub fn prune_commits(commits: Vec<Commit>, filter: &Expr, ctx: &EvalContext) -> Vec<Commit> {
    let mut conjuncts = Vec::new();
    split_and(filter, &mut conjuncts);
    let prunable: Vec<&Expr> = conjuncts.into_iter().filter(|c| is_prunable(c)).collect();
    if prunable.is_empty() || commits.is_empty() {
        return commits;
    }

    let schema = Arc::new(Schema::new(vec![
        hidden::commit_seq_field(),
        hidden::commit_ts_field(),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(UInt64Array::from_iter_values(
            commits.iter().map(|c| c.commit_seq),
        )),
        Arc::new(
            TimestampMicrosecondArray::from_iter_values(commits.iter().map(|c| c.commit_ts))
                .with_timezone("UTC"),
        ),
    ];
    let batch = match RecordBatch::try_new(schema, columns) {
        Ok(batch) => batch,
        Err(_) => return commits,
    };

    let mut keep = vec![true; commits.len()];
    for conjunct in prunable {
        // Pruning is only an optimization: if a conjunct cannot be evaluated here, read
        // everything and let the row filter decide (and report the error).
        let Ok(mask) = filter_mask(conjunct, &batch, ctx) else {
            continue;
        };
        for (i, k) in keep.iter_mut().enumerate() {
            // False or null: no row of this commit can pass the `and`.
            *k &= mask.is_valid(i) && mask.value(i);
        }
    }
    commits
        .into_iter()
        .zip(keep)
        .filter_map(|(c, k)| k.then_some(c))
        .collect()
}

fn split_and<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    match expr {
        Expr::Nested(inner) => split_and(inner, out),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            split_and(left, out);
            split_and(right, out);
        }
        other => out.push(other),
    }
}

/// A comparison between a hidden column and a constant (in either order).
fn is_prunable(expr: &Expr) -> bool {
    let Expr::BinaryOp { left, op, right } = expr else {
        return false;
    };
    let comparison = matches!(
        op,
        BinaryOperator::Eq
            | BinaryOperator::NotEq
            | BinaryOperator::Lt
            | BinaryOperator::LtEq
            | BinaryOperator::Gt
            | BinaryOperator::GtEq
    );
    comparison
        && ((is_hidden_column(left) && is_constant(right))
            || (is_constant(left) && is_hidden_column(right)))
}

fn is_hidden_column(expr: &Expr) -> bool {
    let ident: &Ident = match expr {
        Expr::Nested(inner) => return is_hidden_column(inner),
        Expr::Identifier(ident) => ident,
        Expr::CompoundIdentifier(parts) => match parts.as_slice() {
            [_, ident] => ident,
            _ => return false,
        },
        _ => return false,
    };
    [COMMIT_SEQ_COLUMN, COMMIT_TS_COLUMN]
        .iter()
        .any(|name| match ident.quote_style {
            Some(_) => ident.value == *name,
            None => ident.value.eq_ignore_ascii_case(name),
        })
}

/// A literal, `now()`, `query_start_ts()`, or `+`/`-` of those (e.g. with an interval).
fn is_constant(expr: &Expr) -> bool {
    match expr {
        Expr::Nested(inner) => is_constant(inner),
        Expr::Value(value) => !matches!(value.value, Value::Placeholder(_)),
        Expr::Interval(_) => true,
        Expr::UnaryOp { expr, .. } => is_constant(expr),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Plus | BinaryOperator::Minus,
            right,
        } => is_constant(left) && is_constant(right),
        Expr::Function(function) => {
            let no_args = match &function.args {
                FunctionArguments::None => true,
                FunctionArguments::List(list) => list.args.is_empty(),
                FunctionArguments::Subquery(_) => false,
            };
            no_args
                && matches!(
                    function.name.0.as_slice(),
                    [ObjectNamePart::Identifier(ident)]
                        if ident.value.eq_ignore_ascii_case("now")
                            || ident.value.eq_ignore_ascii_case("query_start_ts")
                )
        }
        _ => false,
    }
}

/// A snapshot of a table's commits. Each commit's files are read only when its batches are
/// needed, so a query that stops early (a `limit`) does not read the rest.
pub struct TableSource {
    storage: Arc<TableStorage>,
    /// The table's schema followed by the hidden columns.
    schema: SchemaRef,
    /// The table's schema, as stored in Parquet.
    table_schema: SchemaRef,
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
                    .read_commits_with_hidden(&self.table_schema, std::slice::from_ref(&commit))
                    .await
                    .map_err(|e| PlanError::Source(Box::new(e)))?;
                self.pending.extend(batches);
            }
        })
    }
}
