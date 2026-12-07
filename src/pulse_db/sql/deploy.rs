//! Argument checking for `deploy f(args) as name` and `select deploy(f(exprs), 'name') ...`,
//! and the hook `drop deploy` calls (see `docs/ARCHITECTURE.md` §10.2 and §10.3).

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::compute::cast;
use arrow::compute::kernels::cast_utils::{
    parse_interval_month_day_nano, string_to_timestamp_nanos,
};
use arrow::datatypes::{
    DataType, Float64Type, Int64Type, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit,
    TimeUnit, TimestampMicrosecondType,
};
use arrow::util::display::array_value_to_string;
use sqlparser::ast::{Expr, Interval, UnaryOperator, Value};
use thiserror::Error;

use crate::pulse_worker::function::{ArgType, ScalarValue};

#[derive(Debug, Error, PartialEq)]
pub enum DeployError {
    #[error("no connected worker has registered function {0}")]
    UnknownFunction(String),
    #[error("function {function} expects {expected} argument(s), got {actual}")]
    ArgCount {
        function: String,
        expected: usize,
        actual: usize,
    },
    #[error("argument {index} of {function} must be a literal, got {actual}")]
    NotLiteral {
        function: String,
        index: usize,
        actual: String,
    },
    #[error("argument {index} of {function} must be {expected}, got {actual}")]
    ArgType {
        function: String,
        index: usize,
        expected: &'static str,
        actual: String,
    },
    #[error(
        "argument {index} of {function} must be {expected}, got invalid value {actual}: {reason}"
    )]
    InvalidValue {
        function: String,
        index: usize,
        expected: &'static str,
        actual: String,
        reason: String,
    },
    #[error("row {row}: {source}")]
    Row {
        row: usize,
        source: Box<DeployError>,
    },
    #[error("select deploy(...) for {0} selected no rows, so no deployment was created")]
    NoRows(String),
}

/// Called after `drop deploy` removed a deployment, to stop the streaming queries that read
/// from it or insert into it. Tables they created are kept.
pub trait DeploymentDropHook: Send + Sync {
    fn deployment_dropped(&self, name: &str);
}

/// The default hook: nothing depends on deployments yet.
pub struct NoDependents;

impl DeploymentDropHook for NoDependents {
    fn deployment_dropped(&self, _name: &str) {}
}

/// The SQL spelling of an arg type, for error messages.
pub fn arg_type_name(t: ArgType) -> &'static str {
    match t {
        ArgType::Int64 => "an integer",
        ArgType::Float64 => "a float",
        ArgType::Utf8 => "a string",
        ArgType::Bool => "a boolean",
        ArgType::Timestamp => "a timestamp",
        ArgType::Interval => "an interval",
    }
}

/// A literal expression.
pub(crate) enum Literal {
    Int(i64),
    Float(f64),
    Str(String),
    Bool(bool),
    Null,
    Interval(Result<IntervalMonthDayNano, String>),
}

impl Literal {
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Literal::Int(_) => "integer",
            Literal::Float(_) => "float",
            Literal::Str(_) => "string",
            Literal::Bool(_) => "boolean",
            Literal::Null => "null",
            Literal::Interval(_) => "interval",
        }
    }
}

/// Converts the args of `deploy function(args)` to values of `arg_types`. They must be
/// literals and match in number and type. Integers are accepted for floats, strings such as
/// `'1 minute'` for intervals, and strings (`'2024-01-01T00:00:00Z'`) or integer microseconds
/// for timestamps.
pub fn convert_args(
    function: &str,
    arg_types: &[ArgType],
    args: &[Expr],
) -> Result<Vec<ScalarValue>, DeployError> {
    if args.len() != arg_types.len() {
        return Err(DeployError::ArgCount {
            function: function.to_string(),
            expected: arg_types.len(),
            actual: args.len(),
        });
    }
    args.iter()
        .zip(arg_types)
        .enumerate()
        .map(|(i, (expr, t))| convert_arg(function, i + 1, *t, expr))
        .collect()
}

fn convert_arg(
    function: &str,
    index: usize,
    expected: ArgType,
    expr: &Expr,
) -> Result<ScalarValue, DeployError> {
    let literal = literal(expr).ok_or_else(|| DeployError::NotLiteral {
        function: function.to_string(),
        index,
        actual: expr.to_string(),
    })?;
    let invalid = |reason: String| DeployError::InvalidValue {
        function: function.to_string(),
        index,
        expected: arg_type_name(expected),
        actual: expr.to_string(),
        reason,
    };
    Ok(match (expected, literal) {
        (ArgType::Int64, Literal::Int(v)) => ScalarValue::Int64(v),
        (ArgType::Float64, Literal::Int(v)) => ScalarValue::Float64(v as f64),
        (ArgType::Float64, Literal::Float(v)) => ScalarValue::Float64(v),
        (ArgType::Utf8, Literal::Str(v)) => ScalarValue::Utf8(v),
        (ArgType::Bool, Literal::Bool(v)) => ScalarValue::Bool(v),
        (ArgType::Interval, Literal::Str(v)) => ScalarValue::Interval(
            parse_interval_month_day_nano(&v).map_err(|e| invalid(e.to_string()))?,
        ),
        (ArgType::Interval, Literal::Interval(v)) => ScalarValue::Interval(v.map_err(invalid)?),
        (ArgType::Timestamp, Literal::Int(v)) => ScalarValue::Timestamp(v),
        (ArgType::Timestamp, Literal::Str(v)) => ScalarValue::Timestamp(
            string_to_timestamp_nanos(&v)
                .map_err(|e| invalid(e.to_string()))?
                .div_euclid(1_000),
        ),
        (_, other) => {
            return Err(DeployError::ArgType {
                function: function.to_string(),
                index,
                expected: arg_type_name(expected),
                actual: format!("{} {}", other.kind(), expr),
            })
        }
    })
}

/// The literal `expr` is, if it is one.
pub(crate) fn literal(expr: &Expr) -> Option<Literal> {
    match expr {
        Expr::Nested(inner) => literal(inner),
        Expr::Value(v) => match &v.value {
            Value::Number(text, _) => number(text, false),
            Value::SingleQuotedString(s) => Some(Literal::Str(s.clone())),
            Value::Boolean(b) => Some(Literal::Bool(*b)),
            Value::Null => Some(Literal::Null),
            _ => None,
        },
        Expr::UnaryOp {
            op: op @ (UnaryOperator::Minus | UnaryOperator::Plus),
            expr: inner,
        } => match inner.as_ref() {
            Expr::Value(v) => match &v.value {
                Value::Number(text, _) => number(text, *op == UnaryOperator::Minus),
                _ => None,
            },
            _ => None,
        },
        Expr::Interval(interval) => Some(Literal::Interval(interval_value(interval)?)),
        _ => None,
    }
}

fn number(text: &str, negative: bool) -> Option<Literal> {
    let text = if negative {
        format!("-{text}")
    } else {
        text.to_string()
    };
    if let Ok(v) = text.parse::<i64>() {
        Some(Literal::Int(v))
    } else {
        text.parse::<f64>().ok().map(Literal::Float)
    }
}

/// The value of an `interval '...'` literal; `None` if it is not a literal.
pub(crate) fn interval_value(interval: &Interval) -> Option<Result<IntervalMonthDayNano, String>> {
    if interval.last_field.is_some()
        || interval.leading_precision.is_some()
        || interval.fractional_seconds_precision.is_some()
    {
        return Some(Err(format!("unsupported interval {interval}")));
    }
    let mut text = match interval.value.as_ref() {
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) | Value::Number(s, _) => s.clone(),
            _ => return None,
        },
        _ => return None,
    };
    if let Some(field) = &interval.leading_field {
        text = format!("{text} {field}");
    }
    Some(parse_interval_month_day_nano(&text).map_err(|e| e.to_string()))
}

/// Converts the evaluated args of `select deploy(function(exprs), ...)`, one column per arg,
/// to one arg list per row. Every value must match `arg_types` as in [`convert_args`]:
/// integers are accepted for floats, strings for intervals, and strings or integer
/// microseconds for timestamps; nulls are rejected. `first_row` is the 1-based number of the
/// first row, used in errors ([`DeployError::Row`]).
pub fn convert_columns(
    function: &str,
    arg_types: &[ArgType],
    columns: &[ArrayRef],
    first_row: usize,
) -> Result<Vec<Vec<ScalarValue>>, DeployError> {
    if columns.len() != arg_types.len() {
        return Err(DeployError::ArgCount {
            function: function.to_string(),
            expected: arg_types.len(),
            actual: columns.len(),
        });
    }
    let rows = columns.first().map_or(0, |c| c.len());
    let mut values: Vec<Vec<ScalarValue>> = (0..rows)
        .map(|_| Vec::with_capacity(columns.len()))
        .collect();
    for (i, (column, t)) in columns.iter().zip(arg_types).enumerate() {
        let column_values = convert_column(function, i + 1, *t, column, first_row)?;
        for (row, value) in values.iter_mut().zip(column_values) {
            row.push(value);
        }
    }
    Ok(values)
}

/// The values of one arg column, converted to `expected`.
fn convert_column(
    function: &str,
    index: usize,
    expected: ArgType,
    column: &ArrayRef,
    first_row: usize,
) -> Result<Vec<ScalarValue>, DeployError> {
    if column.is_empty() {
        return Ok(Vec::new());
    }
    let data_type = column.data_type();
    let row_error = |row: usize, source: DeployError| DeployError::Row {
        row: first_row + row,
        source: Box::new(source),
    };
    let type_error = |row: usize| {
        let actual = if column.is_null(row) {
            "null".to_string()
        } else {
            let value = array_value_to_string(column, row).unwrap_or_default();
            format!("{data_type} {value}")
        };
        row_error(
            row,
            DeployError::ArgType {
                function: function.to_string(),
                index,
                expected: arg_type_name(expected),
                actual,
            },
        )
    };
    let invalid = |row: usize, reason: String| {
        row_error(
            row,
            DeployError::InvalidValue {
                function: function.to_string(),
                index,
                expected: arg_type_name(expected),
                actual: array_value_to_string(column, row).unwrap_or_default(),
                reason,
            },
        )
    };
    let is_string = matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    );
    // The column cast to the canonical type of its kind, or `None` if `expected` does not
    // accept it.
    let target = match expected {
        ArgType::Int64 if data_type.is_integer() => Some(DataType::Int64),
        ArgType::Float64 if data_type.is_integer() || data_type.is_floating() => {
            Some(DataType::Float64)
        }
        ArgType::Utf8 | ArgType::Interval | ArgType::Timestamp if is_string => Some(DataType::Utf8),
        ArgType::Bool if *data_type == DataType::Boolean => Some(DataType::Boolean),
        ArgType::Interval if matches!(data_type, DataType::Interval(_)) => {
            Some(DataType::Interval(IntervalUnit::MonthDayNano))
        }
        ArgType::Timestamp if data_type.is_integer() => Some(DataType::Int64),
        // Keeps the time zone, so the values stay UTC microseconds.
        ArgType::Timestamp => match data_type {
            DataType::Timestamp(_, tz) => {
                Some(DataType::Timestamp(TimeUnit::Microsecond, tz.clone()))
            }
            _ => None,
        },
        _ => None,
    };
    let Some(target) = target else {
        return Err(type_error(0));
    };
    let cast_column = cast(column, &target).map_err(|e| invalid(0, e.to_string()))?;
    let mut values = Vec::with_capacity(column.len());
    for row in 0..column.len() {
        // A null in the source, or a value the cast could not represent.
        if column.is_null(row) || cast_column.is_null(row) {
            return Err(type_error(row));
        }
        let value = match (expected, &target) {
            (ArgType::Int64, _) => {
                ScalarValue::Int64(cast_column.as_primitive::<Int64Type>().value(row))
            }
            (ArgType::Float64, _) => {
                ScalarValue::Float64(cast_column.as_primitive::<Float64Type>().value(row))
            }
            (ArgType::Utf8, _) => {
                ScalarValue::Utf8(cast_column.as_string::<i32>().value(row).to_string())
            }
            (ArgType::Bool, _) => ScalarValue::Bool(cast_column.as_boolean().value(row)),
            (ArgType::Interval, DataType::Utf8) => ScalarValue::Interval(
                parse_interval_month_day_nano(cast_column.as_string::<i32>().value(row))
                    .map_err(|e| invalid(row, e.to_string()))?,
            ),
            (ArgType::Interval, _) => ScalarValue::Interval(
                cast_column
                    .as_primitive::<IntervalMonthDayNanoType>()
                    .value(row),
            ),
            (ArgType::Timestamp, DataType::Utf8) => ScalarValue::Timestamp(
                string_to_timestamp_nanos(cast_column.as_string::<i32>().value(row))
                    .map_err(|e| invalid(row, e.to_string()))?
                    .div_euclid(1_000),
            ),
            (ArgType::Timestamp, DataType::Int64) => {
                ScalarValue::Timestamp(cast_column.as_primitive::<Int64Type>().value(row))
            }
            (ArgType::Timestamp, _) => ScalarValue::Timestamp(
                cast_column
                    .as_primitive::<TimestampMicrosecondType>()
                    .value(row),
            ),
        };
        values.push(value);
    }
    Ok(values)
}
