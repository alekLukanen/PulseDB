use arrow::datatypes::{IntervalMonthDayNano, SchemaRef};
use thiserror::Error;

/// Type of a function argument.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ArgType {
    Int64,
    Float64,
    Utf8,
    Bool,
    /// Microseconds since the Unix epoch, UTC.
    Timestamp,
    Interval,
}

/// A literal argument value passed to a task.
#[derive(Debug, Clone, PartialEq)]
pub enum ScalarValue {
    Int64(i64),
    Float64(f64),
    Utf8(String),
    Bool(bool),
    /// Microseconds since the Unix epoch, UTC.
    Timestamp(i64),
    Interval(IntervalMonthDayNano),
}

impl ScalarValue {
    pub fn arg_type(&self) -> ArgType {
        match self {
            ScalarValue::Int64(_) => ArgType::Int64,
            ScalarValue::Float64(_) => ArgType::Float64,
            ScalarValue::Utf8(_) => ArgType::Utf8,
            ScalarValue::Bool(_) => ArgType::Bool,
            ScalarValue::Timestamp(_) => ArgType::Timestamp,
            ScalarValue::Interval(_) => ArgType::Interval,
        }
    }
}

/// Name, argument types and schemas of a registered function.
#[derive(Debug, Clone, PartialEq)]
pub struct FunctionSignature {
    pub name: String,
    pub arg_types: Vec<ArgType>,
    pub output_schema: Option<SchemaRef>,
    pub input_schema: Option<SchemaRef>,
}

#[derive(Debug, Error)]
pub enum TaskError {
    #[error("function has no output schema, so it cannot emit batches")]
    NoOutputSchema,
    #[error("emitted batch schema {actual:?} does not match output schema {expected:?}")]
    SchemaMismatch {
        expected: SchemaRef,
        actual: SchemaRef,
    },
    #[error("task output is closed")]
    OutputClosed,
    #[error("invalid arguments: {0}")]
    InvalidArgs(String),
    #[error("task failed: {0}")]
    Failed(String),
}
