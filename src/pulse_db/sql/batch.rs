//! The `batch(source, n, 'interval')` windowing operator and its arguments (see
//! `docs/ARCHITECTURE.md` §10.5).
//!
//! [`Windower`] reads any planner [`BatchSource`] (an exchange subscriber through
//! [`SubscriberSource`], later a streaming table follower) and yields [`Window`]s: a window flushes when it holds `n` rows or when `interval`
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
use super::planner::{BatchSource, BoxFuture, PlanError};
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
        let [source, rows, interval] = exprs.as_slice() else {
            return Err(BatchArgError::ArgCount(exprs.len()));
        };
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
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline.unwrap_or_else(Instant::now)),
                    if deadline.is_some() => return Ok(self.flush()),
                batch = self.source.next_batch() => match batch? {
                    Some(batch) => self.pending.push_back(batch),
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
        let num_rows = std::mem::take(&mut self.window_rows);
        Some(Window {
            batches: std::mem::take(&mut self.window),
            num_rows,
        })
    }
}
