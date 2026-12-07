//! The `batch(source, n, 'interval')` windowing operator and its arguments (see
//! `docs/ARCHITECTURE.md` §10.5).
//!
//! [`Windower`] reads any planner [`BatchSource`] (an exchange subscriber through
//! [`SubscriberSource`], or a streaming table follower) and yields [`Window`]s: a window flushes when it holds `n` rows or when `interval`
//! has elapsed since it opened (its first row was buffered), whichever comes first. Input
//! batches are split so no window exceeds `n` rows, empty windows are never yielded, and the
//! remaining rows are flushed when the source ends. The source's `next_batch` must be cancel
//! safe: the windower drops a pending call when a window's interval elapses.

use std::collections::VecDeque;
use std::time::Duration;

use arrow::compute::concat_batches;
use arrow::compute::kernels::cast_utils::parse_interval_month_day_nano;
use arrow::datatypes::{IntervalMonthDayNano, SchemaRef};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use sqlparser::ast::{Expr, FunctionArg, FunctionArgExpr, UnaryOperator, Value};
use thiserror::Error;
use tokio::sync::mpsc;
use tokio::time::Instant;

use super::deploy::interval_value;
use super::parser::name;
use super::planner::{BatchSource, BoxFuture, PlanError, Scan, SourceRef, SourceResolver};
use crate::pulse_db::exchange::Subscriber;

const NANOS_PER_DAY: i128 = 86_400 * 1_000_000_000;

#[derive(Debug, Error, PartialEq)]
pub enum BatchArgError {
    #[error("batch() expects 3 arguments (source, n, 'interval'), got {0}")]
    ArgCount(usize),
    #[error("batch() arguments must not be named, got {0}")]
    NamedArg(String),
    #[error("batch() source must be a stream name such as deploy.x, got {0}")]
    Source(String),
    #[error("batch() n must be an integer greater than 0, got {0}")]
    Rows(String),
    #[error(
        "batch() interval must be an interval string such as '5 seconds', got {actual}: {reason}"
    )]
    Interval { actual: String, reason: String },
}

/// The checked arguments of `batch(source, n, 'interval')`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchArgs {
    /// The source name, lowercased and dot-joined (`deploy.special_api_stream`).
    pub source: String,
    /// Maximum rows per window (> 0).
    pub rows: usize,
    /// Maximum time a window stays open (> 0).
    pub interval: Duration,
}

impl BatchArgs {
    /// Checks the args of a `batch(...)` table function: a stream name, an integer `n > 0`
    /// (underscores such as `10_000` allowed) and an interval given as a string (`'5 seconds'`)
    /// or an `interval '...'` literal. The interval must be positive and may not use months or
    /// years.
    pub fn from_args(args: &[FunctionArg]) -> Result<Self, BatchArgError> {
        let exprs = args
            .iter()
            .map(|arg| match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Ok(expr),
                FunctionArg::Unnamed(other) => Err(BatchArgError::Source(other.to_string())),
                named => Err(BatchArgError::NamedArg(named.to_string())),
            })
            .collect::<Result<Vec<_>, _>>()?;
        Self::from_exprs(&exprs)
    }

    /// Like [`BatchArgs::from_args`], for the argument expressions of a planner
    /// [`SourceRef::TableFunction`].
    pub fn from_exprs<E: std::borrow::Borrow<Expr>>(exprs: &[E]) -> Result<Self, BatchArgError> {
        let [source, rows, interval] = exprs else {
            return Err(BatchArgError::ArgCount(exprs.len()));
        };
        let (source, rows, interval) = (source.borrow(), rows.borrow(), interval.borrow());
        Ok(Self {
            source: source_name(source)?,
            rows: row_count(rows)?,
            interval: interval_duration(interval)?,
        })
    }
}

fn source_name(expr: &Expr) -> Result<String, BatchArgError> {
    let idents = match expr {
        Expr::Identifier(ident) => vec![ident.clone()],
        Expr::CompoundIdentifier(idents) => idents.clone(),
        other => return Err(BatchArgError::Source(other.to_string())),
    };
    let parts = idents
        .into_iter()
        .map(name)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| BatchArgError::Source(e.to_string()))?;
    Ok(parts.join("."))
}

fn row_count(expr: &Expr) -> Result<usize, BatchArgError> {
    let invalid = || BatchArgError::Rows(expr.to_string());
    let text = match expr {
        Expr::Nested(inner) => return row_count(inner),
        Expr::Value(v) => match &v.value {
            Value::Number(text, _) => text,
            _ => return Err(invalid()),
        },
        Expr::UnaryOp {
            op: UnaryOperator::Plus,
            expr: inner,
        } => return row_count(inner),
        _ => return Err(invalid()),
    };
    let digits = text.replace('_', "");
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    match digits.parse::<usize>() {
        Ok(n) if n > 0 => Ok(n),
        _ => Err(invalid()),
    }
}

fn interval_duration(expr: &Expr) -> Result<Duration, BatchArgError> {
    let invalid = |reason: String| BatchArgError::Interval {
        actual: expr.to_string(),
        reason,
    };
    let value = match expr {
        Expr::Nested(inner) => return interval_duration(inner),
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) => {
                parse_interval_month_day_nano(s).map_err(|e| invalid(e.to_string()))?
            }
            _ => return Err(invalid("not a string".to_string())),
        },
        Expr::Interval(interval) => interval_value(interval)
            .ok_or_else(|| invalid("not a literal".to_string()))?
            .map_err(invalid)?,
        _ => return Err(invalid("not a literal".to_string())),
    };
    to_duration(value).map_err(invalid)
}

/// A fixed-length duration from an interval: months (and years) have no fixed length and are
/// rejected; a day counts as 24 hours. The result must be positive.
pub fn to_duration(value: IntervalMonthDayNano) -> Result<Duration, String> {
    if value.months != 0 {
        return Err("months and years are not supported".to_string());
    }
    let nanos = value.days as i128 * NANOS_PER_DAY + value.nanoseconds as i128;
    if nanos <= 0 {
        return Err("must be greater than 0".to_string());
    }
    u64::try_from(nanos)
        .map(Duration::from_nanos)
        .map_err(|_| "too large".to_string())
}

/// Resolves the `batch(source, n, 'interval')` table function: checks the args, opens the
/// inner source through `streams` and windows it. Each window is yielded as one batch by a
/// [`WindowSource`]. The inner source is a deployment stream, `deploy.<name>`, or a streaming
/// table (a table follower), opened with the query's [`Scan`] so a follower can prune commits.
pub struct BatchSources {
    streams: std::sync::Arc<dyn SourceResolver>,
}

impl BatchSources {
    /// `streams` opens the inner `deploy.<name>` sources (lossy for ad-hoc queries, blocking
    /// for persisted streaming queries) and table sources (followers for streaming queries).
    pub fn new(streams: std::sync::Arc<dyn SourceResolver>) -> Self {
        Self { streams }
    }

    async fn open(
        &self,
        args: &[Expr],
        scan: Scan<'_>,
    ) -> Result<WindowSource<Box<dyn BatchSource>>, PlanError> {
        let args = BatchArgs::from_exprs(args).map_err(|e| PlanError::Source(Box::new(e)))?;
        let inner = stream_source(&args.source)?;
        let source = self.streams.resolve_scan(&inner, scan).await?;
        Ok(WindowSource::new(Windower::from_args(source, &args)))
    }
}

/// The source named by a `batch()` source argument: `deploy.<name>` or a table name.
pub fn stream_source(source: &str) -> Result<SourceRef, PlanError> {
    match source.split_once('.') {
        Some(("deploy", name)) if !name.contains('.') => Ok(SourceRef::Deployment {
            name: name.to_string(),
        }),
        None => Ok(SourceRef::Table {
            name: source.to_string(),
        }),
        _ => Err(PlanError::Unsupported(format!(
            "batch() source {source} (only deploy.<name> streams and streaming tables are supported)"
        ))),
    }
}

impl SourceResolver for BatchSources {
    fn resolve<'a>(
        &'a self,
        source: &'a SourceRef,
    ) -> BoxFuture<'a, Result<Box<dyn BatchSource>, PlanError>> {
        self.resolve_scan(
            source,
            Scan {
                filter: None,
                ctx: super::expr::EvalContext::new(0),
            },
        )
    }

    fn resolve_scan<'a>(
        &'a self,
        source: &'a SourceRef,
        scan: Scan<'a>,
    ) -> BoxFuture<'a, Result<Box<dyn BatchSource>, PlanError>> {
        Box::pin(async move {
            match source {
                SourceRef::TableFunction { name, args } if name == "batch" => self
                    .open(args, scan)
                    .await
                    .map(|s| Box::new(s) as Box<dyn BatchSource>),
                other => Err(PlanError::UnknownSource(other.to_string())),
            }
        })
    }
}

/// A [`BatchSource`] yielding each [`Window`] of a [`Windower`] as one batch, so a planner
/// pipeline filters and projects a window as one unit (with one `now()`).
pub struct WindowSource<S> {
    windower: Windower<S>,
}

impl<S: BatchSource> WindowSource<S> {
    pub fn new(windower: Windower<S>) -> Self {
        Self { windower }
    }
}

impl<S: BatchSource> BatchSource for WindowSource<S> {
    fn schema(&self) -> SchemaRef {
        self.windower.schema()
    }

    fn next_batch(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>, PlanError>> {
        Box::pin(async move {
            match self.windower.next_window().await? {
                Some(window) => Ok(Some(
                    window
                        .concat()
                        .map_err(|e| PlanError::Source(Box::new(e)))?,
                )),
                None => Ok(None),
            }
        })
    }

    fn dropped_batches(&self) -> u64 {
        self.windower.dropped_batches()
    }

    fn delivered_through(&self) -> Option<u64> {
        self.windower.delivered_through()
    }
}

/// A [`BatchSource`] over an exchange [`Subscriber`]. Cancel safe when the subscriber's `next`
/// is (the in-memory exchange's subscribers are).
pub struct SubscriberSource {
    schema: SchemaRef,
    subscriber: Box<dyn Subscriber>,
}

impl SubscriberSource {
    /// `schema` is the schema of every batch the subscriber yields.
    pub fn new(schema: SchemaRef, subscriber: Box<dyn Subscriber>) -> Self {
        Self { schema, subscriber }
    }
}

impl BatchSource for SubscriberSource {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn next_batch(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>, PlanError>> {
        Box::pin(async move { Ok(self.subscriber.next().await) })
    }

    fn dropped_batches(&self) -> u64 {
        self.subscriber.dropped_batches()
    }
}

/// A cancel-safe [`BatchSource`] over an mpsc channel of batches.
pub struct ChannelSource {
    schema: SchemaRef,
    receiver: mpsc::Receiver<RecordBatch>,
}

impl ChannelSource {
    /// `schema` is the schema of every batch sent on the channel.
    pub fn new(schema: SchemaRef, receiver: mpsc::Receiver<RecordBatch>) -> Self {
        Self { schema, receiver }
    }
}

impl BatchSource for ChannelSource {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn next_batch(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>, PlanError>> {
        Box::pin(async move { Ok(self.receiver.recv().await) })
    }
}

/// One window: at least one row and at most `n`, as the (non-empty) batches it was built from.
#[derive(Debug, Clone)]
pub struct Window {
    batches: Vec<RecordBatch>,
    num_rows: usize,
}

impl Window {
    pub fn batches(&self) -> &[RecordBatch] {
        &self.batches
    }

    pub fn into_batches(self) -> Vec<RecordBatch> {
        self.batches
    }

    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    /// The window as one batch (with the first batch's schema).
    pub fn concat(&self) -> Result<RecordBatch, ArrowError> {
        concat_batches(&self.batches[0].schema(), &self.batches)
    }
}

/// Groups the batches of a [`BatchSource`] into [`Window`]s; see the module docs.
pub struct Windower<S> {
    source: S,
    rows: usize,
    interval: Duration,
    /// Rows read from the source but not yet in a window (the rest of a split batch).
    pending: VecDeque<RecordBatch>,
    window: Vec<RecordBatch>,
    window_rows: usize,
    /// When the open window must flush; `None` while it is empty.
    deadline: Option<Instant>,
    ended: bool,
    /// The source's [`BatchSource::delivered_through`] before its last batch was read.
    before_last_batch: Option<u64>,
    /// The source's progress covered by the windows yielded so far.
    yielded_through: Option<u64>,
}

impl<S: BatchSource> Windower<S> {
    /// The schema of every window's batches (the source's).
    pub fn schema(&self) -> SchemaRef {
        self.source.schema()
    }

    /// Batches the source dropped so far because its consumer was slow.
    pub fn dropped_batches(&self) -> u64 {
        self.source.dropped_batches()
    }

    /// For a table follower source: the last `commit_seq` all of whose rows are in the windows
    /// yielded so far (see [`BatchSource::delivered_through`]).
    pub fn delivered_through(&self) -> Option<u64> {
        self.yielded_through
    }

    /// Panics if `rows` is 0; [`BatchArgs`] guarantees it is not.
    pub fn new(source: S, rows: usize, interval: Duration) -> Self {
        assert!(rows > 0, "batch window size must be greater than 0");
        Self {
            source,
            rows,
            interval,
            pending: VecDeque::new(),
            window: Vec::new(),
            window_rows: 0,
            deadline: None,
            ended: false,
            before_last_batch: None,
            yielded_through: None,
        }
    }

    pub fn from_args(source: S, args: &BatchArgs) -> Self {
        Self::new(source, args.rows, args.interval)
    }

    /// The next window, or `None` once the source has ended and every row was yielded.
    /// A source error is returned as is; the open window is kept, so calling again continues
    /// from where the source left off. Cancel safe: dropping the returned future loses no rows.
    pub async fn next_window(&mut self) -> Result<Option<Window>, PlanError> {
        loop {
            while let Some(batch) = self.pending.pop_front() {
                self.buffer(batch);
                if self.window_rows == self.rows {
                    return Ok(self.flush());
                }
            }
            if self.ended {
                return Ok(self.flush());
            }
            let deadline = self.deadline;
            let before = self.source.delivered_through();
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline.unwrap_or_else(Instant::now)),
                    if deadline.is_some() => return Ok(self.flush()),
                batch = self.source.next_batch() => match batch? {
                    Some(batch) => {
                        self.before_last_batch = before;
                        self.pending.push_back(batch);
                    }
                    None => self.ended = true,
                },
            }
        }
    }

    /// Adds as much of `batch` to the open window as fits; the rest goes back to `pending`.
    fn buffer(&mut self, batch: RecordBatch) {
        let rows = batch.num_rows();
        if rows == 0 {
            return;
        }
        let take = rows.min(self.rows - self.window_rows);
        if take < rows {
            self.pending.push_front(batch.slice(take, rows - take));
        }
        if self.deadline.is_none() {
            self.deadline = Some(Instant::now() + self.interval);
        }
        self.window.push(batch.slice(0, take));
        self.window_rows += take;
    }

    /// Yields the open window, if it has rows, and starts a new one.
    fn flush(&mut self) -> Option<Window> {
        self.deadline = None;
        if self.window_rows == 0 {
            return None;
        }
        // Rows left in `pending` (the rest of the last source batch) are not in this window,
        // so only the progress made before that batch is covered.
        self.yielded_through = if self.pending.is_empty() {
            self.source.delivered_through()
        } else {
            self.before_last_batch
        };
        let num_rows = std::mem::take(&mut self.window_rows);
        Some(Window {
            batches: std::mem::take(&mut self.window),
            num_rows,
        })
    }
}
