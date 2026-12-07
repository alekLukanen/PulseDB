//! Standard test functions every [`Harness`](super::Harness) worker registers.
//!
//! - `counter(rows_per_second)` emits one-row batches `n = 0, 1, 2, ...` at the given rate
//!   until cancelled.
//! - `echo()` emits every batch inserted into it unchanged (input and output schema
//!   [`record_schema`]).
//! - `fail()` returns an error right away.
//! - `idle(period)` takes an `Interval` and runs until cancelled without emitting.
//! - `tagged(tag, rows_per_second, period)` emits one-row batches `(tag, n)` with
//!   `n = 0, 1, 2, ...` at the given rate until cancelled; `period` (an `Interval`) is unused.
//! - `never_reads()` accepts inserts ([`record_schema`]) but never reads them, and runs until
//!   cancelled.

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

use pulse::pkg::test_utils::int64_batch;
use pulse::pulse_worker::function::{ArgType, ScalarValue, TaskContext, TaskError, TaskFunction};

/// Column of the batches `counter` emits.
pub const COUNTER_COLUMN: &str = "n";
/// Error message of `fail`.
pub const FAIL_MESSAGE: &str = "fail always fails";

/// The standard functions.
pub fn all() -> Vec<Arc<dyn TaskFunction>> {
    vec![
        Arc::new(Counter),
        Arc::new(Echo),
        Arc::new(Fail),
        Arc::new(Idle),
        Arc::new(NeverReads),
        Arc::new(Tagged),
    ]
}

/// Output schema of `counter`: a single non-null Int64 column `n`.
pub fn counter_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        COUNTER_COLUMN,
        DataType::Int64,
        false,
    )]))
}

/// Input schema of `echo` and `never_reads`, and output schema of `echo`.
pub fn record_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("msg", DataType::Utf8, true),
    ]))
}

/// `counter(rows_per_second)`: emits `[0]`, `[1]`, ... at `rows_per_second` until cancelled.
pub struct Counter;

#[tonic::async_trait]
impl TaskFunction for Counter {
    fn name(&self) -> &str {
        "counter"
    }
    fn arg_types(&self) -> Vec<ArgType> {
        vec![ArgType::Int64]
    }
    fn output_schema(&self) -> Option<SchemaRef> {
        Some(counter_schema())
    }
    fn input_schema(&self) -> Option<SchemaRef> {
        None
    }
    async fn run(
        &self,
        ctx: TaskContext,
        args: Vec<ScalarValue>,
        ct: CancellationToken,
    ) -> Result<(), TaskError> {
        let rate = match args.as_slice() {
            [ScalarValue::Int64(rate)] if *rate > 0 => *rate as u64,
            _ => {
                return Err(TaskError::InvalidArgs(
                    "counter expects a positive rows_per_second".into(),
                ))
            }
        };
        let mut ticks = tokio::time::interval(Duration::from_nanos(1_000_000_000 / rate));
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        for n in 0i64.. {
            tokio::select! {
                _ = ct.cancelled() => return Ok(()),
                _ = ticks.tick() => {}
            }
            tokio::select! {
                _ = ct.cancelled() => return Ok(()),
                emitted = ctx.emit(int64_batch(COUNTER_COLUMN, &[n])) => emitted?,
            }
        }
        Ok(())
    }
}

/// `echo()`: emits every inserted batch unchanged until cancelled.
pub struct Echo;

#[tonic::async_trait]
impl TaskFunction for Echo {
    fn name(&self) -> &str {
        "echo"
    }
    fn arg_types(&self) -> Vec<ArgType> {
        vec![]
    }
    fn output_schema(&self) -> Option<SchemaRef> {
        Some(record_schema())
    }
    fn input_schema(&self) -> Option<SchemaRef> {
        Some(record_schema())
    }
    async fn run(
        &self,
        mut ctx: TaskContext,
        _args: Vec<ScalarValue>,
        ct: CancellationToken,
    ) -> Result<(), TaskError> {
        loop {
            let batch = tokio::select! {
                _ = ct.cancelled() => return Ok(()),
                batch = ctx.recv_input() => match batch {
                    Some(batch) => batch,
                    None => return Ok(()),
                },
            };
            tokio::select! {
                _ = ct.cancelled() => return Ok(()),
                emitted = ctx.emit(batch) => emitted?,
            }
        }
    }
}

/// `fail()`: returns an error right away.
pub struct Fail;

#[tonic::async_trait]
impl TaskFunction for Fail {
    fn name(&self) -> &str {
        "fail"
    }
    fn arg_types(&self) -> Vec<ArgType> {
        vec![]
    }
    fn output_schema(&self) -> Option<SchemaRef> {
        None
    }
    fn input_schema(&self) -> Option<SchemaRef> {
        None
    }
    async fn run(
        &self,
        _ctx: TaskContext,
        _args: Vec<ScalarValue>,
        _ct: CancellationToken,
    ) -> Result<(), TaskError> {
        Err(TaskError::Failed(FAIL_MESSAGE.into()))
    }
}

/// `idle(period)`: takes an `Interval` and runs until cancelled without emitting.
pub struct Idle;

#[tonic::async_trait]
impl TaskFunction for Idle {
    fn name(&self) -> &str {
        "idle"
    }
    fn arg_types(&self) -> Vec<ArgType> {
        vec![ArgType::Interval]
    }
    fn output_schema(&self) -> Option<SchemaRef> {
        None
    }
    fn input_schema(&self) -> Option<SchemaRef> {
        None
    }
    async fn run(
        &self,
        _ctx: TaskContext,
        args: Vec<ScalarValue>,
        ct: CancellationToken,
    ) -> Result<(), TaskError> {
        if !matches!(args.as_slice(), [ScalarValue::Interval(_)]) {
            return Err(TaskError::InvalidArgs("idle expects an interval".into()));
        }
        ct.cancelled().await;
        Ok(())
    }
}

/// `never_reads()`: has an input schema but never reads its input; runs until cancelled.
pub struct NeverReads;

#[tonic::async_trait]
impl TaskFunction for NeverReads {
    fn name(&self) -> &str {
        "never_reads"
    }
    fn arg_types(&self) -> Vec<ArgType> {
        vec![]
    }
    fn output_schema(&self) -> Option<SchemaRef> {
        None
    }
    fn input_schema(&self) -> Option<SchemaRef> {
        Some(record_schema())
    }
    async fn run(
        &self,
        _ctx: TaskContext,
        _args: Vec<ScalarValue>,
        ct: CancellationToken,
    ) -> Result<(), TaskError> {
        ct.cancelled().await;
        Ok(())
    }
}

/// Output schema of `tagged`: non-null columns `tag` (Utf8) and `n` (Int64).
pub fn tagged_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("tag", DataType::Utf8, false),
        Field::new(COUNTER_COLUMN, DataType::Int64, false),
    ]))
}

/// `tagged(tag, rows_per_second, period)`: emits `[(tag, 0)]`, `[(tag, 1)]`, ... at
/// `rows_per_second` until cancelled. `period` must be an interval and is otherwise unused.
pub struct Tagged;

#[tonic::async_trait]
impl TaskFunction for Tagged {
    fn name(&self) -> &str {
        "tagged"
    }
    fn arg_types(&self) -> Vec<ArgType> {
        vec![ArgType::Utf8, ArgType::Int64, ArgType::Interval]
    }
    fn output_schema(&self) -> Option<SchemaRef> {
        Some(tagged_schema())
    }
    fn input_schema(&self) -> Option<SchemaRef> {
        None
    }
    async fn run(
        &self,
        ctx: TaskContext,
        args: Vec<ScalarValue>,
        ct: CancellationToken,
    ) -> Result<(), TaskError> {
        let (tag, rate) = match args.as_slice() {
            [ScalarValue::Utf8(tag), ScalarValue::Int64(rate), ScalarValue::Interval(_)]
                if *rate > 0 =>
            {
                (tag.clone(), *rate as u64)
            }
            _ => {
                return Err(TaskError::InvalidArgs(
                    "tagged expects a tag, a positive rows_per_second and an interval".into(),
                ))
            }
        };
        let mut ticks = tokio::time::interval(Duration::from_nanos(1_000_000_000 / rate));
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        for n in 0i64.. {
            tokio::select! {
                _ = ct.cancelled() => return Ok(()),
                _ = ticks.tick() => {}
            }
            let batch = RecordBatch::try_new(
                tagged_schema(),
                vec![
                    Arc::new(StringArray::from(vec![tag.as_str()])),
                    Arc::new(Int64Array::from(vec![n])),
                ],
            )
            .expect("tagged batch");
            tokio::select! {
                _ = ct.cancelled() => return Ok(()),
                emitted = ctx.emit(batch) => emitted?,
            }
        }
        Ok(())
    }
}
