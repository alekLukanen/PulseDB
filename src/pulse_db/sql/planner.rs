//! Planner for single-source `select` queries (see `docs/ARCHITECTURE.md` §10.4).
//!
//! [`plan_select`] turns a sqlparser [`Query`] into a [`SelectPipeline`]: a source, then the
//! `where` filter, then the projection, then the `limit`. Sources are opened through a
//! [`SourceResolver`]: a [`SourceRegistry`] plugs in providers for tables, deployment streams
//! (`deploy.<name>`) and table functions (`batch(...)`, `read_files(...)`), which are implemented
//! separately. Anything outside the v1 subset (joins, `group by`, `order by`, aggregates,
//! subqueries, multiple sources, ...) is rejected with [`PlanError::Unsupported`].

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use sqlparser::ast::{
    Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, Ident, InTarget,
    LimitClause, ObjectNamePart, Query, Select, SelectItem, SelectItemQualifiedWildcardKind,
    SetExpr, TableFactor, TableWithJoins, Value,
};
use thiserror::Error;

use super::expr::{EvalContext, ExprError};
use super::projection::{filter_batch, filter_mask, Projection};

/// A boxed, `Send` future, used so the source traits stay object safe.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// An error from a source, kept opaque so each source can use its own error type.
pub type SourceError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Debug, Error)]
pub enum PlanError {
    #[error("unsupported in v1: {0}")]
    Unsupported(String),
    #[error("unknown source: {0}")]
    UnknownSource(String),
    #[error("invalid limit: {0}")]
    InvalidLimit(String),
    #[error(transparent)]
    Expr(#[from] ExprError),
    #[error("source error: {0}")]
    Source(SourceError),
}

/// An async stream of record batches, all matching [`BatchSource::schema`].
pub trait BatchSource: Send {
    /// The schema of every batch the source yields.
    fn schema(&self) -> SchemaRef;

    /// The next batch, or `None` once the source is exhausted. Should be cancel safe: the
    /// `batch()` windower (`sql::batch::Windower`) drops a pending call when a window's
    /// interval elapses, and no batch may be lost by doing so.
    fn next_batch(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>, PlanError>>;

    /// Batches the source skipped so far because its consumer was slow (lossy deployment
    /// streams); 0 for sources that never drop.
    fn dropped_batches(&self) -> u64 {
        0
    }

    /// For table followers: assuming every batch returned so far has been delivered, the last
    /// `commit_seq` of the followed table all of whose rows are delivered (the query's
    /// cursor). `None` for sources that do not follow a table.
    fn delivered_through(&self) -> Option<u64> {
        None
    }
}

impl<S: BatchSource + ?Sized> BatchSource for Box<S> {
    fn schema(&self) -> SchemaRef {
        (**self).schema()
    }

    fn next_batch(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>, PlanError>> {
        (**self).next_batch()
    }

    fn dropped_batches(&self) -> u64 {
        (**self).dropped_batches()
    }

    fn delivered_through(&self) -> Option<u64> {
        (**self).delivered_through()
    }
}

/// The `from` relation of a query.
#[derive(Debug, Clone, PartialEq)]
pub enum SourceRef {
    /// A table, `from t`.
    Table { name: String },
    /// A deployment stream, `from deploy.x`.
    Deployment { name: String },
    /// A table function, `from f(args)`. The name is lowercase.
    TableFunction { name: String, args: Vec<Expr> },
}

impl fmt::Display for SourceRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SourceRef::Table { name } => write!(f, "{name}"),
            SourceRef::Deployment { name } => write!(f, "deploy.{name}"),
            SourceRef::TableFunction { name, args } => {
                let args = args
                    .iter()
                    .map(|a| a.to_string())
                    .collect::<Vec<_>>()
                    .join(", ");
                write!(f, "{name}({args})")
            }
        }
    }
}

/// What the planner knows about a query when it opens the source, so the source can skip data
/// the query would filter out anyway (table sources prune commits on the hidden columns). The
/// `where` filter is still applied to every batch the source yields, so a source may ignore this.
#[derive(Debug, Clone, Copy)]
pub struct Scan<'a> {
    /// The query's `where` predicate, if any. Its column qualifiers are already checked.
    pub filter: Option<&'a Expr>,
    /// The context the query starts with (`now()` and `query_start_ts()`).
    pub ctx: EvalContext,
}

/// Opens a [`BatchSource`] for a [`SourceRef`].
pub trait SourceResolver: Send + Sync {
    fn resolve<'a>(
        &'a self,
        source: &'a SourceRef,
    ) -> BoxFuture<'a, Result<Box<dyn BatchSource>, PlanError>>;

    /// Opens `source` for a query described by `scan`. Defaults to [`resolve`](Self::resolve),
    /// ignoring `scan`.
    fn resolve_scan<'a>(
        &'a self,
        source: &'a SourceRef,
        scan: Scan<'a>,
    ) -> BoxFuture<'a, Result<Box<dyn BatchSource>, PlanError>> {
        let _ = scan;
        self.resolve(source)
    }
}

/// A [`SourceResolver`] assembled from pluggable providers. A source with no provider is an
/// [`PlanError::UnknownSource`]; providers return the same error for names they do not know.
#[derive(Default, Clone)]
pub struct SourceRegistry {
    tables: Option<Arc<dyn SourceResolver>>,
    deployments: Option<Arc<dyn SourceResolver>>,
    table_functions: HashMap<String, Arc<dyn SourceResolver>>,
}

impl SourceRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the provider for [`SourceRef::Table`].
    pub fn with_tables(mut self, provider: Arc<dyn SourceResolver>) -> Self {
        self.tables = Some(provider);
        self
    }

    /// Sets the provider for [`SourceRef::Deployment`].
    pub fn with_deployments(mut self, provider: Arc<dyn SourceResolver>) -> Self {
        self.deployments = Some(provider);
        self
    }

    /// Registers the provider for the table function `name` (case-insensitive).
    pub fn with_table_function(mut self, name: &str, provider: Arc<dyn SourceResolver>) -> Self {
        self.table_functions
            .insert(name.to_ascii_lowercase(), provider);
        self
    }
}

impl SourceRegistry {
    fn provider(&self, source: &SourceRef) -> Option<&Arc<dyn SourceResolver>> {
        match source {
            SourceRef::Table { .. } => self.tables.as_ref(),
            SourceRef::Deployment { .. } => self.deployments.as_ref(),
            SourceRef::TableFunction { name, .. } => self.table_functions.get(name),
        }
    }
}

impl SourceResolver for SourceRegistry {
    fn resolve<'a>(
        &'a self,
        source: &'a SourceRef,
    ) -> BoxFuture<'a, Result<Box<dyn BatchSource>, PlanError>> {
        match self.provider(source) {
            Some(provider) => provider.resolve(source),
            None => no_provider(source),
        }
    }

    fn resolve_scan<'a>(
        &'a self,
        source: &'a SourceRef,
        scan: Scan<'a>,
    ) -> BoxFuture<'a, Result<Box<dyn BatchSource>, PlanError>> {
        match self.provider(source) {
            Some(provider) => provider.resolve_scan(source, scan),
            None => no_provider(source),
        }
    }
}

fn no_provider<'a>(source: &SourceRef) -> BoxFuture<'a, Result<Box<dyn BatchSource>, PlanError>> {
    let err = match source {
        SourceRef::TableFunction { name, .. } => {
            PlanError::UnknownSource(format!("table function {name}"))
        }
        other => PlanError::UnknownSource(other.to_string()),
    };
    Box::pin(async move { Err(err) })
}

/// Supplies the [`EvalContext`] for each source batch (the value of `now()`; `query_start_ts()`
/// should stay the same for the whole query).
pub type ContextFn = Box<dyn FnMut() -> EvalContext + Send>;

/// The plan for one `select`: source, then filter, then projection, then limit.
pub struct SelectPipeline {
    source: Box<dyn BatchSource>,
    source_ref: SourceRef,
    filter: Option<Expr>,
    projection: Projection,
    remaining: Option<u64>,
    context: ContextFn,
    done: bool,
    /// Set when the `limit` cut a source batch short: the source's progress before that batch.
    truncated_through: Option<Option<u64>>,
}

impl fmt::Debug for SelectPipeline {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SelectPipeline")
            .field("source", &self.source_ref)
            .field("filter", &self.filter)
            .field("projection", &self.projection)
            .field("remaining", &self.remaining)
            .field("done", &self.done)
            .finish()
    }
}

impl SelectPipeline {
    /// The output schema.
    pub fn schema(&self) -> &SchemaRef {
        self.projection.schema()
    }

    /// The query's source.
    pub fn source_ref(&self) -> &SourceRef {
        &self.source_ref
    }

    /// The `limit`, if any, still left to produce.
    pub fn remaining(&self) -> Option<u64> {
        self.remaining
    }

    /// Batches the source dropped so far because the query was slow; see
    /// [`BatchSource::dropped_batches`].
    pub fn dropped_batches(&self) -> u64 {
        self.source.dropped_batches()
    }

    /// For a table follower source: the last `commit_seq` all of whose rows have been
    /// delivered, assuming every batch this pipeline returned so far has been delivered (see
    /// [`BatchSource::delivered_through`]). `None` for other sources.
    pub fn delivered_through(&self) -> Option<u64> {
        match self.truncated_through {
            Some(through) => through,
            None => self.source.delivered_through(),
        }
    }

    /// Replaces the fixed context given to [`plan_select`] with one taken from `context` for
    /// each source batch (per incoming batch for raw streams, per window for `batch()`).
    pub fn with_context_fn(mut self, context: ContextFn) -> Self {
        self.context = context;
        self
    }

    /// The next non-empty output batch, or `None` once the source is exhausted or the `limit`
    /// is reached. After the limit is reached the source is never polled again.
    pub async fn next_batch(&mut self) -> Result<Option<RecordBatch>, PlanError> {
        loop {
            if self.done || self.remaining == Some(0) {
                self.done = true;
                return Ok(None);
            }
            let before = self.source.delivered_through();
            let Some(batch) = self.source.next_batch().await? else {
                self.done = true;
                return Ok(None);
            };
            if batch.num_rows() == 0 {
                continue;
            }
            let ctx = (self.context)();
            let batch = match &self.filter {
                Some(predicate) => filter_batch(predicate, &batch, &ctx)?,
                None => batch,
            };
            if batch.num_rows() == 0 {
                continue;
            }
            let batch = match self.remaining {
                Some(remaining) if (batch.num_rows() as u64) > remaining => {
                    self.truncated_through = Some(before);
                    batch.slice(0, remaining as usize)
                }
                _ => batch,
            };
            if let Some(remaining) = self.remaining.as_mut() {
                *remaining -= batch.num_rows() as u64;
            }
            return Ok(Some(self.projection.project(&batch, &ctx)?));
        }
    }
}

/// Checks a parsed `select` against the v1 subset and returns its source without opening it.
pub fn select_source(query: &Query) -> Result<SourceRef, PlanError> {
    let select = check_query(query)?;
    let (source, _) = check_from(&select.from)?;
    Ok(source)
}

/// Plans `query`: checks it against the v1 subset, opens its source through `resolver` and binds
/// the filter and projection to the source schema. `ctx` is used for every batch unless replaced
/// with [`SelectPipeline::with_context_fn`].
pub async fn plan_select(
    query: &Query,
    resolver: &dyn SourceResolver,
    ctx: EvalContext,
) -> Result<SelectPipeline, PlanError> {
    let select = check_query(query)?;
    let (source_ref, qualifiers) = check_from(&select.from)?;
    let filter = select.selection.clone();
    if let Some(predicate) = &filter {
        check_expr(predicate, &qualifiers)?;
    }
    for item in &select.projection {
        check_select_item(item, &qualifiers)?;
    }
    let remaining = limit(query)?;

    let scan = Scan {
        filter: filter.as_ref(),
        ctx,
    };
    let source = resolver.resolve_scan(&source_ref, scan).await?;
    let schema = source.schema();
    if let Some(predicate) = &filter {
        // Type-check the predicate before any data flows.
        filter_mask(predicate, &RecordBatch::new_empty(schema.clone()), &ctx)?;
    }
    let projection = Projection::new(&select.projection, &schema)?;

    Ok(SelectPipeline {
        source,
        source_ref,
        filter,
        projection,
        remaining,
        context: Box::new(move || ctx),
        done: false,
        truncated_through: None,
    })
}

fn unsupported(what: impl Into<String>) -> PlanError {
    PlanError::Unsupported(what.into())
}

fn check_query(query: &Query) -> Result<&Select, PlanError> {
    if query.with.is_some() {
        return Err(unsupported("with (common table expressions)"));
    }
    if query.order_by.is_some() {
        return Err(unsupported("order by"));
    }
    if query.fetch.is_some() {
        return Err(unsupported("fetch"));
    }
    if !query.locks.is_empty() {
        return Err(unsupported("locking clauses"));
    }
    if query.for_clause.is_some() || query.settings.is_some() || query.format_clause.is_some() {
        return Err(unsupported(format!("query clause in {query}")));
    }
    if !query.pipe_operators.is_empty() {
        return Err(unsupported("pipe operators"));
    }
    let select = match query.body.as_ref() {
        SetExpr::Select(select) => select,
        SetExpr::Query(_) => return Err(unsupported("subqueries")),
        SetExpr::SetOperation { op, .. } => return Err(unsupported(format!("{op}"))),
        other => return Err(unsupported(format!("query {other}"))),
    };

    if select.distinct.is_some() {
        return Err(unsupported("distinct"));
    }
    match &select.group_by {
        GroupByExpr::Expressions(exprs, modifiers) if exprs.is_empty() && modifiers.is_empty() => {}
        _ => return Err(unsupported("group by")),
    }
    if select.having.is_some() {
        return Err(unsupported("having"));
    }
    if !select.named_window.is_empty() {
        return Err(unsupported("window"));
    }
    if !select.sort_by.is_empty() {
        return Err(unsupported("sort by"));
    }
    if !select.cluster_by.is_empty() || !select.distribute_by.is_empty() {
        return Err(unsupported("cluster by / distribute by"));
    }
    if select.top.is_some() {
        return Err(unsupported("top"));
    }
    if select.into.is_some() {
        return Err(unsupported("select into"));
    }
    if select.exclude.is_some()
        || select.select_modifiers.is_some()
        || !select.optimizer_hints.is_empty()
        || !select.lateral_views.is_empty()
        || select.prewhere.is_some()
        || !select.connect_by.is_empty()
        || select.qualify.is_some()
        || select.value_table_mode.is_some()
    {
        return Err(unsupported(format!("select clause in {select}")));
    }
    Ok(select)
}

/// Returns the source and the qualifiers column references may use: the alias if given, else
/// the table or deployment name (table functions need an alias to be qualified).
fn check_from(from: &[TableWithJoins]) -> Result<(SourceRef, Vec<Ident>), PlanError> {
    let relation = match from {
        [] => return Err(unsupported("select without a from clause")),
        [relation] => relation,
        _ => return Err(unsupported("multiple sources")),
    };
    if !relation.joins.is_empty() {
        return Err(unsupported("joins"));
    }
    let TableFactor::Table {
        name,
        alias,
        args,
        with_hints,
        version,
        with_ordinality,
        partitions,
        json_path,
        sample,
        index_directives,
        inheritance,
    } = &relation.relation
    else {
        return Err(match &relation.relation {
            TableFactor::Derived { .. } => unsupported("subqueries"),
            TableFactor::NestedJoin { .. } => unsupported("joins"),
            other => unsupported(format!("source {other}")),
        });
    };
    if !with_hints.is_empty()
        || version.is_some()
        || *with_ordinality
        || !partitions.is_empty()
        || json_path.is_some()
        || sample.is_some()
        || !index_directives.is_empty()
        || inheritance.is_some()
    {
        return Err(unsupported(format!("source {}", relation.relation)));
    }
    if let Some(alias) = alias {
        if !alias.columns.is_empty() {
            return Err(unsupported(format!("column aliases in {alias}")));
        }
    }

    let parts = name
        .0
        .iter()
        .map(|part| match part {
            ObjectNamePart::Identifier(ident) => Ok(ident),
            other => Err(unsupported(format!("source name {other}"))),
        })
        .collect::<Result<Vec<_>, _>>()?;

    let (source, default_qualifier) = match args {
        Some(args) => {
            let [ident] = parts.as_slice() else {
                return Err(PlanError::UnknownSource(format!("table function {name}")));
            };
            if args.settings.is_some() {
                return Err(unsupported(format!("source {}", relation.relation)));
            }
            let args = args
                .args
                .iter()
                .map(|arg| match arg {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                        check_no_subquery(expr)?;
                        Ok(expr.clone())
                    }
                    other => Err(unsupported(format!("table function argument {other}"))),
                })
                .collect::<Result<Vec<_>, _>>()?;
            let source = SourceRef::TableFunction {
                name: ident.value.to_ascii_lowercase(),
                args,
            };
            (source, None)
        }
        None => match parts.as_slice() {
            [table] => (
                SourceRef::Table {
                    name: normalize_ident(table),
                },
                Some((*table).clone()),
            ),
            [schema, deployment] if schema.value.eq_ignore_ascii_case("deploy") => (
                SourceRef::Deployment {
                    name: normalize_ident(deployment),
                },
                Some((*deployment).clone()),
            ),
            _ => return Err(PlanError::UnknownSource(name.to_string())),
        },
    };
    let qualifiers = match alias {
        Some(alias) => vec![alias.name.clone()],
        None => default_qualifier.into_iter().collect(),
    };
    Ok((source, qualifiers))
}

fn limit(query: &Query) -> Result<Option<u64>, PlanError> {
    let limit = match &query.limit_clause {
        None => return Ok(None),
        Some(LimitClause::LimitOffset {
            limit,
            offset: None,
            limit_by,
        }) if limit_by.is_empty() => limit,
        Some(LimitClause::LimitOffset {
            offset: Some(_), ..
        })
        | Some(LimitClause::OffsetCommaLimit { .. }) => return Err(unsupported("offset")),
        Some(other) => return Err(unsupported(format!("limit clause{other}"))),
    };
    let Some(limit) = limit else {
        return Ok(None);
    };
    match limit {
        Expr::Value(value) => match &value.value {
            Value::Number(n, _) => n
                .parse::<u64>()
                .map(Some)
                .map_err(|_| PlanError::InvalidLimit(limit.to_string())),
            Value::Null => Ok(None),
            _ => Err(PlanError::InvalidLimit(limit.to_string())),
        },
        _ => Err(PlanError::InvalidLimit(limit.to_string())),
    }
}

fn check_select_item(item: &SelectItem, qualifiers: &[Ident]) -> Result<(), PlanError> {
    match item {
        SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
            check_expr(expr, qualifiers)
        }
        SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(name), _) => {
            match name.0.as_slice() {
                [ObjectNamePart::Identifier(ident)] => check_qualifier(ident, qualifiers),
                _ => Err(unsupported(format!("select item {item}"))),
            }
        }
        SelectItem::QualifiedWildcard(..) => Err(unsupported(format!("select item {item}"))),
        _ => Ok(()),
    }
}

fn check_qualifier(qualifier: &Ident, qualifiers: &[Ident]) -> Result<(), PlanError> {
    let name = normalize_ident(qualifier);
    if qualifiers.iter().any(|q| normalize_ident(q) == name) {
        Ok(())
    } else {
        Err(ExprError::UnknownColumn(format!("unknown qualifier {qualifier}")).into())
    }
}

/// Rejects aggregates and subqueries, and checks column qualifiers, in the expressions the
/// engine supports. Other expressions are rejected by the engine when the plan is bound.
fn check_expr(expr: &Expr, qualifiers: &[Ident]) -> Result<(), PlanError> {
    match expr {
        Expr::CompoundIdentifier(parts) => match parts.as_slice() {
            [qualifier, _] => check_qualifier(qualifier, qualifiers),
            _ => Ok(()),
        },
        Expr::Nested(inner)
        | Expr::IsNull(inner)
        | Expr::IsNotNull(inner)
        | Expr::UnaryOp { expr: inner, .. }
        | Expr::Cast { expr: inner, .. } => check_expr(inner, qualifiers),
        Expr::BinaryOp { left, right, .. } => {
            check_expr(left, qualifiers)?;
            check_expr(right, qualifiers)
        }
        Expr::Function(function) => {
            check_function(function)?;
            if let FunctionArguments::List(list) = &function.args {
                for arg in &list.args {
                    if let FunctionArg::Unnamed(FunctionArgExpr::Expr(arg)) = arg {
                        check_expr(arg, qualifiers)?;
                    }
                }
            }
            Ok(())
        }
        other => check_no_subquery(other),
    }
}

fn check_no_subquery(expr: &Expr) -> Result<(), PlanError> {
    match expr {
        Expr::Subquery(_)
        | Expr::Exists { .. }
        | Expr::In {
            target: InTarget::Subquery(_) | InTarget::Table { .. },
            ..
        } => Err(unsupported("subqueries")),
        _ => Ok(()),
    }
}

const AGGREGATES: &[&str] = &[
    "count",
    "sum",
    "avg",
    "min",
    "max",
    "array_agg",
    "string_agg",
    "stddev",
    "stddev_pop",
    "stddev_samp",
    "variance",
    "var_pop",
    "var_samp",
    "bool_and",
    "bool_or",
    "every",
    "any_value",
    "first_value",
    "last_value",
];

fn check_function(function: &Function) -> Result<(), PlanError> {
    if function.over.is_some() {
        return Err(unsupported(format!("window functions ({function})")));
    }
    if let FunctionArguments::Subquery(_) = function.args {
        return Err(unsupported("subqueries"));
    }
    if let [ObjectNamePart::Identifier(ident)] = function.name.0.as_slice() {
        if AGGREGATES.contains(&ident.value.to_ascii_lowercase().as_str())
            || function.filter.is_some()
            || !function.within_group.is_empty()
        {
            return Err(unsupported(format!("aggregates ({function})")));
        }
    }
    Ok(())
}

/// Unquoted identifiers are case-insensitive and normalised to lowercase.
fn normalize_ident(ident: &Ident) -> String {
    match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_lowercase(),
    }
}
