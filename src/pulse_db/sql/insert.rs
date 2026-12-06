//! Building the batch of a one-shot `insert into deploy.<name> [(cols)] values ...` (see
//! `docs/ARCHITECTURE.md` §10.6).

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{
    new_null_array, ArrayRef, BooleanArray, Float64Array, Int64Array, IntervalMonthDayNanoArray,
    StringArray, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray,
};
use arrow::compute::kernels::cast_utils::{
    parse_interval_month_day_nano, string_to_timestamp_nanos,
};
use arrow::compute::{cast_with_options, CastOptions};
use arrow::datatypes::{DataType, IntervalMonthDayNano, IntervalUnit, SchemaRef, TimeUnit};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use sqlparser::ast::Expr;
use thiserror::Error;

use crate::pulse_db::input::InputError;
use crate::pulse_db::sql::deploy::{literal, Literal};

/// Default one-shot insert timeout (`insert_timeout_ms`).
pub const DEFAULT_INSERT_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Error)]
pub enum InsertError {
    #[error("column {column} is not in the input schema of deployment {deployment}")]
    UnknownColumn { deployment: String, column: String },
    #[error("column {0} is listed more than once")]
    DuplicateColumn(String),
    #[error("row {row} has {actual} value(s), expected {expected}")]
    RowLength {
        row: usize,
        expected: usize,
        actual: usize,
    },
    #[error("column {0} is not nullable and has no value")]
    MissingColumn(String),
    #[error("row {row}: column {column} is not nullable, got null")]
    NullValue { row: usize, column: String },
    #[error("row {row}: value for column {column} must be a literal, got {actual}")]
    NotLiteral {
        row: usize,
        column: String,
        actual: String,
    },
    #[error("row {row}: column {column} has type {expected}, got {actual}")]
    TypeMismatch {
        row: usize,
        column: String,
        expected: DataType,
        actual: String,
    },
    #[error("row {row}: invalid value {actual} for column {column} of type {expected}: {reason}")]
    InvalidValue {
        row: usize,
        column: String,
        expected: DataType,
        actual: String,
        reason: String,
    },
    #[error("column {column} has type {data_type}, which insert ... values does not support")]
    UnsupportedType { column: String, data_type: DataType },
    #[error(
        "insert into deploy.{deployment} timed out after {timeout:?} waiting for input queue space"
    )]
    Timeout {
        deployment: String,
        timeout: Duration,
    },
    #[error(transparent)]
    Input(#[from] InputError),
    #[error("arrow error: {0}")]
    Arrow(#[from] ArrowError),
}

/// Builds one batch with `schema` (the deployment's input schema) from the `values` rows.
/// With a column list, columns are matched by name and omitted columns are null (an error if
/// not nullable); without one, every row has one value per schema column, in order. Values
/// must be literals and are converted to the column types.
pub fn values_batch(
    deployment: &str,
    schema: &SchemaRef,
    columns: Option<&[String]>,
    rows: &[Vec<Expr>],
) -> Result<RecordBatch, InsertError> {
    // For each listed position, the schema column it fills.
    let targets: Vec<usize> = match columns {
        None => (0..schema.fields().len()).collect(),
        Some(columns) => {
            let mut targets = Vec::with_capacity(columns.len());
            for column in columns {
                let index = schema
                    .index_of(column)
                    .map_err(|_| InsertError::UnknownColumn {
                        deployment: deployment.to_string(),
                        column: column.clone(),
                    })?;
                if targets.contains(&index) {
                    return Err(InsertError::DuplicateColumn(column.clone()));
                }
                targets.push(index);
            }
            targets
        }
    };
    for (i, row) in rows.iter().enumerate() {
        if row.len() != targets.len() {
            return Err(InsertError::RowLength {
                row: i + 1,
                expected: targets.len(),
                actual: row.len(),
            });
        }
    }
    let arrays = schema
        .fields()
        .iter()
        .enumerate()
        .map(
            |(index, field)| match targets.iter().position(|t| *t == index) {
                Some(position) => {
                    let values: Vec<&Expr> = rows.iter().map(|row| &row[position]).collect();
                    let array = column_array(field.name(), field.data_type(), &values)?;
                    if !field.is_nullable() {
                        if let Some(row) = (0..array.len()).find(|i| array.is_null(*i)) {
                            return Err(InsertError::NullValue {
                                row: row + 1,
                                column: field.name().clone(),
                            });
                        }
                    }
                    Ok(array)
                }
                None if field.is_nullable() => Ok(new_null_array(field.data_type(), rows.len())),
                None => Err(InsertError::MissingColumn(field.name().clone())),
            },
        )
        .collect::<Result<Vec<ArrayRef>, InsertError>>()?;
    Ok(RecordBatch::try_new(schema.clone(), arrays)?)
}

/// Converts the literal `values` of one column to an array of `data_type`. Integers are
/// accepted for floats; strings and integers (in the column's unit) for timestamps; strings
/// and `interval` literals for intervals; strings for dates. Integers that do not fit the
/// column type are invalid.
fn column_array(
    column: &str,
    data_type: &DataType,
    values: &[&Expr],
) -> Result<ArrayRef, InsertError> {
    let literals = values
        .iter()
        .enumerate()
        .map(|(i, expr)| {
            literal(expr).ok_or_else(|| InsertError::NotLiteral {
                row: i + 1,
                column: column.to_string(),
                actual: expr.to_string(),
            })
        })
        .collect::<Result<Vec<Literal>, InsertError>>()?;
    let mismatch = |row: usize, lit: &Literal| InsertError::TypeMismatch {
        row: row + 1,
        column: column.to_string(),
        expected: data_type.clone(),
        actual: format!("{} {}", lit.kind(), values[row]),
    };
    let invalid = |row: usize, reason: String| InsertError::InvalidValue {
        row: row + 1,
        column: column.to_string(),
        expected: data_type.clone(),
        actual: values[row].to_string(),
        reason,
    };
    // Each value as `T`, `None` for null; anything else is a type mismatch.
    macro_rules! collect {
        ($t:ty, |$row:ident, $lit:ident| $convert:expr) => {
            literals
                .iter()
                .enumerate()
                .map(|($row, $lit)| -> Result<Option<$t>, InsertError> {
                    match $lit {
                        Literal::Null => Ok(None),
                        _ => $convert.map(Some),
                    }
                })
                .collect::<Result<Vec<Option<$t>>, InsertError>>()?
        };
    }
    let int = |row: usize, lit: &Literal| match lit {
        Literal::Int(v) => Ok(*v),
        other => Err(mismatch(row, other)),
    };
    // Casts an array to `data_type`, reporting the first value that does not convert.
    let cast = |array: ArrayRef| -> Result<ArrayRef, InsertError> {
        let options = CastOptions {
            safe: true,
            ..Default::default()
        };
        let cast = cast_with_options(&array, data_type, &options)
            .map_err(|e| invalid(0, e.to_string()))?;
        if let Some(row) = (0..cast.len()).find(|i| cast.is_null(*i) && !array.is_null(*i)) {
            let reason = format!("does not fit {data_type}");
            return Err(invalid(row, reason));
        }
        Ok(cast)
    };

    Ok(match data_type {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => {
            let values = collect!(i64, |row, lit| int(row, lit));
            cast(Arc::new(Int64Array::from(values)))?
        }
        DataType::Float32 | DataType::Float64 => {
            let values = collect!(f64, |row, lit| match lit {
                Literal::Int(v) => Ok(*v as f64),
                Literal::Float(v) => Ok(*v),
                other => Err(mismatch(row, other)),
            });
            cast(Arc::new(Float64Array::from(values)))?
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let values = collect!(String, |row, lit| match lit {
                Literal::Str(v) => Ok(v.clone()),
                other => Err(mismatch(row, other)),
            });
            cast(Arc::new(StringArray::from(values)))?
        }
        DataType::Boolean => {
            let values = collect!(bool, |row, lit| match lit {
                Literal::Bool(v) => Ok(*v),
                other => Err(mismatch(row, other)),
            });
            Arc::new(BooleanArray::from(values))
        }
        DataType::Date32 | DataType::Date64 => {
            let values = collect!(String, |row, lit| match lit {
                Literal::Str(v) => Ok(v.clone()),
                other => Err(mismatch(row, other)),
            });
            cast(Arc::new(StringArray::from(values)))?
        }
        DataType::Timestamp(unit, tz) => {
            let per_second: i64 = match unit {
                TimeUnit::Second => 1,
                TimeUnit::Millisecond => 1_000,
                TimeUnit::Microsecond => 1_000_000,
                TimeUnit::Nanosecond => 1_000_000_000,
            };
            let values = collect!(i64, |row, lit| match lit {
                Literal::Int(v) => Ok(*v),
                Literal::Str(v) => string_to_timestamp_nanos(v)
                    .map(|nanos| nanos.div_euclid(1_000_000_000 / per_second))
                    .map_err(|e| invalid(row, e.to_string())),
                other => Err(mismatch(row, other)),
            });
            match unit {
                TimeUnit::Second => {
                    Arc::new(TimestampSecondArray::from(values).with_timezone_opt(tz.clone()))
                }
                TimeUnit::Millisecond => {
                    Arc::new(TimestampMillisecondArray::from(values).with_timezone_opt(tz.clone()))
                }
                TimeUnit::Microsecond => {
                    Arc::new(TimestampMicrosecondArray::from(values).with_timezone_opt(tz.clone()))
                }
                TimeUnit::Nanosecond => {
                    Arc::new(TimestampNanosecondArray::from(values).with_timezone_opt(tz.clone()))
                }
            }
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            let values = collect!(IntervalMonthDayNano, |row, lit| match lit {
                Literal::Str(v) =>
                    parse_interval_month_day_nano(v).map_err(|e| invalid(row, e.to_string())),
                Literal::Interval(v) => v.clone().map_err(|e| invalid(row, e)),
                other => Err(mismatch(row, other)),
            });
            Arc::new(IntervalMonthDayNanoArray::from(values))
        }
        other => {
            return Err(InsertError::UnsupportedType {
                column: column.to_string(),
                data_type: other.clone(),
            })
        }
    })
}
