//! Expression evaluation over Arrow record batches (see `docs/ARCHITECTURE.md` §10.4).
//!
//! Adapted from ChapterhouseDB's `compute_value`
//! (`src/handlers/operator_handler/operators/record_utils/compute_value.rs` in
//! <https://github.com/alekLukanen/ChapterhouseDB>) and extended for the v1 subset: column refs
//! (optionally qualified) and literals, `+ - * /`, comparisons, `and`/`or`/`not`,
//! `is [not] null`, `interval '...'` literals and timestamp ± interval, `cast`, `lower`, `upper`
//! `now()` and `query_start_ts()`.
//!
//! Every expression evaluates to an array with one value per input row. Nulls propagate (SQL
//! three-valued logic for `and`/`or`), and type errors are returned as [`ExprError`]s.

use std::sync::Arc;

use arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, BooleanArray, Float64Array, Int64Array,
    IntervalMonthDayNanoArray, StringArray, TimestampMicrosecondArray,
};
use arrow::compute::kernels::{boolean, cmp, numeric};
use arrow::compute::{can_cast_types, cast_with_options, CastOptions};
use arrow::datatypes::{DataType, IntervalUnit, TimeUnit};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use sqlparser::ast::{
    BinaryOperator, CastKind, DataType as SqlDataType, Expr, Function, FunctionArg,
    FunctionArgExpr, FunctionArguments, Ident, Interval, ObjectNamePart, UnaryOperator, Value,
};
use thiserror::Error;

use crate::pulse_db::catalog::StreamingQuery;

#[derive(Debug, Error)]
pub enum ExprError {
    #[error("unknown column: {0}")]
    UnknownColumn(String),
    #[error("ambiguous column: {0}")]
    AmbiguousColumn(String),
    #[error("type error: {0}")]
    Type(String),
    #[error("invalid literal: {0}")]
    InvalidLiteral(String),
    #[error("unsupported expression: {0}")]
    Unsupported(String),
    #[error(transparent)]
    Arrow(#[from] ArrowError),
}

/// Values fixed by the caller for one unit of evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EvalContext {
    /// The value of `now()`, in microseconds since the Unix epoch. It is set by the caller (once
    /// per window, batch or snapshot query) and never read from the clock here.
    pub now_micros: i64,
    /// The value of `query_start_ts()`, in microseconds since the Unix epoch: the time the query
    /// was created. It stays the same for the whole life of a query (for streaming queries it is
    /// the catalog's `StreamingQuery::query_start_ts`).
    pub query_start_micros: i64,
}

impl EvalContext {
    /// The context of a query that starts at `now_micros`: `now()` and `query_start_ts()` are
    /// both `now_micros`.
    pub fn new(now_micros: i64) -> Self {
        Self {
            now_micros,
            query_start_micros: now_micros,
        }
    }

    /// The context of a persisted streaming query at `now_micros`, with `query_start_ts()` taken
    /// from the catalog so it does not move when the query restarts.
    pub fn for_streaming_query(query: &StreamingQuery, now_micros: i64) -> Self {
        Self::new(now_micros).with_query_start(query.query_start_ts)
    }

    /// The same context with `query_start_ts()` set to `query_start_micros`.
    pub fn with_query_start(self, query_start_micros: i64) -> Self {
        Self {
            query_start_micros,
            ..self
        }
    }

    /// The same query (same `query_start_ts()`) with `now()` moved to `now_micros`, for the next
    /// unit of work.
    pub fn with_now(self, now_micros: i64) -> Self {
        Self { now_micros, ..self }
    }
}

/// The Arrow type of `now()` and of SQL `timestamp` casts.
pub fn timestamp_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

/// The Arrow type of `interval` literals and SQL `interval` casts.
pub fn interval_type() -> DataType {
    DataType::Interval(IntervalUnit::MonthDayNano)
}

/// Evaluates `expr` against `batch`, returning one value per row.
pub fn evaluate(
    expr: &Expr,
    batch: &RecordBatch,
    ctx: &EvalContext,
) -> Result<ArrayRef, ExprError> {
    Evaluator { batch, ctx }.eval(expr)
}

/// Resolves a column reference (`col` or `qualifier.col`) to its index in `batch`'s schema. The
/// qualifier is not checked here; that is up to the planner.
pub fn resolve_column(
    parts: &[Ident],
    batch_schema: &arrow::datatypes::Schema,
) -> Result<usize, ExprError> {
    let ident = match parts {
        [ident] | [_, ident] => ident,
        _ => {
            return Err(ExprError::Unsupported(format!(
                "column reference {}",
                display_parts(parts)
            )))
        }
    };
    let fields = batch_schema.fields();
    if let Some(index) = fields.iter().position(|f| f.name() == &ident.value) {
        return Ok(index);
    }
    if ident.quote_style.is_none() {
        let mut matches = fields
            .iter()
            .enumerate()
            .filter(|(_, f)| f.name().eq_ignore_ascii_case(&ident.value));
        if let Some((index, _)) = matches.next() {
            if matches.next().is_some() {
                return Err(ExprError::AmbiguousColumn(ident.value.clone()));
            }
            return Ok(index);
        }
    }
    Err(ExprError::UnknownColumn(display_parts(parts)))
}

fn display_parts(parts: &[Ident]) -> String {
    parts
        .iter()
        .map(|p| p.to_string())
        .collect::<Vec<_>>()
        .join(".")
}

struct Evaluator<'a> {
    batch: &'a RecordBatch,
    ctx: &'a EvalContext,
}

impl Evaluator<'_> {
    fn rows(&self) -> usize {
        self.batch.num_rows()
    }

    fn eval(&self, expr: &Expr) -> Result<ArrayRef, ExprError> {
        match expr {
            Expr::Identifier(ident) => self.column(std::slice::from_ref(ident)),
            Expr::CompoundIdentifier(parts) => self.column(parts),
            Expr::Value(value) => self.literal(&value.value),
            Expr::Nested(inner) => self.eval(inner),
            Expr::BinaryOp { left, op, right } => self.binary(left, op, right),
            Expr::UnaryOp { op, expr } => self.unary(op, expr),
            Expr::IsNull(inner) => Ok(Arc::new(boolean::is_null(self.eval(inner)?.as_ref())?)),
            Expr::IsNotNull(inner) => {
                Ok(Arc::new(boolean::is_not_null(self.eval(inner)?.as_ref())?))
            }
            Expr::Interval(interval) => self.interval(interval),
            Expr::Cast {
                kind,
                expr,
                data_type,
                format: None,
            } => self.cast(kind, expr, data_type),
            Expr::Function(function) => self.function(function),
            other => Err(ExprError::Unsupported(other.to_string())),
        }
    }

    fn column(&self, parts: &[Ident]) -> Result<ArrayRef, ExprError> {
        let index = resolve_column(parts, self.batch.schema_ref())?;
        Ok(self.batch.column(index).clone())
    }

    fn literal(&self, value: &Value) -> Result<ArrayRef, ExprError> {
        let n = self.rows();
        Ok(match value {
            Value::Number(text, _) => {
                if let Ok(v) = text.parse::<i64>() {
                    Arc::new(Int64Array::from_value(v, n))
                } else if let Ok(v) = text.parse::<f64>() {
                    Arc::new(Float64Array::from_value(v, n))
                } else {
                    return Err(ExprError::InvalidLiteral(text.clone()));
                }
            }
            Value::SingleQuotedString(s) => {
                Arc::new(StringArray::from_iter_values(std::iter::repeat_n(s, n)))
            }
            Value::Boolean(b) => Arc::new(BooleanArray::from(vec![*b; n])),
            Value::Null => new_null_array(&DataType::Null, n),
            other => return Err(ExprError::Unsupported(format!("literal {other}"))),
        })
    }

    fn interval(&self, interval: &Interval) -> Result<ArrayRef, ExprError> {
        if interval.last_field.is_some()
            || interval.leading_precision.is_some()
            || interval.fractional_seconds_precision.is_some()
        {
            return Err(ExprError::Unsupported(format!("{interval}")));
        }
        let mut text = match interval.value.as_ref() {
            Expr::Value(v) => match &v.value {
                Value::SingleQuotedString(s) | Value::Number(s, _) => s.clone(),
                _ => return Err(ExprError::InvalidLiteral(format!("{interval}"))),
            },
            _ => return Err(ExprError::Unsupported(format!("{interval}"))),
        };
        if let Some(field) = &interval.leading_field {
            text = format!("{text} {field}");
        }
        let value = arrow::compute::kernels::cast_utils::parse_interval_month_day_nano(&text)
            .map_err(|e| ExprError::InvalidLiteral(format!("interval '{text}': {e}")))?;
        Ok(Arc::new(IntervalMonthDayNanoArray::from_value(
            value,
            self.rows(),
        )))
    }

    fn binary(
        &self,
        left: &Expr,
        op: &BinaryOperator,
        right: &Expr,
    ) -> Result<ArrayRef, ExprError> {
        let l = self.eval(left)?;
        let r = self.eval(right)?;
        match op {
            BinaryOperator::Plus
            | BinaryOperator::Minus
            | BinaryOperator::Multiply
            | BinaryOperator::Divide => arithmetic(op, &l, &r),
            BinaryOperator::Eq
            | BinaryOperator::NotEq
            | BinaryOperator::Lt
            | BinaryOperator::LtEq
            | BinaryOperator::Gt
            | BinaryOperator::GtEq => compare(op, &l, &r),
            BinaryOperator::And | BinaryOperator::Or => {
                let l = as_boolean(&l, op)?;
                let r = as_boolean(&r, op)?;
                let out = if *op == BinaryOperator::And {
                    boolean::and_kleene(&l, &r)?
                } else {
                    boolean::or_kleene(&l, &r)?
                };
                Ok(Arc::new(out))
            }
            other => Err(ExprError::Unsupported(format!("operator {other}"))),
        }
    }

    fn unary(&self, op: &UnaryOperator, expr: &Expr) -> Result<ArrayRef, ExprError> {
        let value = self.eval(expr)?;
        match op {
            UnaryOperator::Not => Ok(Arc::new(boolean::not(&as_boolean(&value, op)?)?)),
            UnaryOperator::Minus | UnaryOperator::Plus => {
                let value = match value.data_type() {
                    DataType::Null => cast_to(&value, &DataType::Int64)?,
                    t if is_integer(t) => cast_to(&value, &DataType::Int64)?,
                    t if is_float(t) => cast_to(&value, &DataType::Float64)?,
                    DataType::Interval(_) => value,
                    t => return Err(ExprError::Type(format!("cannot apply unary {op} to {t}"))),
                };
                if *op == UnaryOperator::Minus {
                    Ok(numeric::neg(value.as_ref())?)
                } else {
                    Ok(value)
                }
            }
            other => Err(ExprError::Unsupported(format!("operator {other}"))),
        }
    }

    fn cast(
        &self,
        kind: &CastKind,
        expr: &Expr,
        data_type: &SqlDataType,
    ) -> Result<ArrayRef, ExprError> {
        let target = arrow_type(data_type)?;
        let value = self.eval(expr)?;
        if !can_cast_types(value.data_type(), &target) {
            return Err(ExprError::Type(format!(
                "cannot cast {} to {data_type}",
                value.data_type()
            )));
        }
        let options = CastOptions {
            safe: matches!(kind, CastKind::TryCast | CastKind::SafeCast),
            ..Default::default()
        };
        Ok(cast_with_options(&value, &target, &options)?)
    }

    fn function(&self, function: &Function) -> Result<ArrayRef, ExprError> {
        let name = match function.name.0.as_slice() {
            [ObjectNamePart::Identifier(ident)] => ident.value.to_ascii_lowercase(),
            _ => {
                return Err(ExprError::Unsupported(format!(
                    "function {}",
                    function.name
                )))
            }
        };
        if function.uses_odbc_syntax
            || !matches!(function.parameters, FunctionArguments::None)
            || !function.within_group.is_empty()
            || function.filter.is_some()
            || function.null_treatment.is_some()
            || function.over.is_some()
        {
            return Err(ExprError::Unsupported(function.to_string()));
        }
        let args = function_args(function)?;
        match (name.as_str(), args.as_slice()) {
            ("now", []) => Ok(Arc::new(
                TimestampMicrosecondArray::from_value(self.ctx.now_micros, self.rows())
                    .with_timezone("UTC"),
            )),
            ("query_start_ts", []) => Ok(Arc::new(
                TimestampMicrosecondArray::from_value(self.ctx.query_start_micros, self.rows())
                    .with_timezone("UTC"),
            )),
            ("lower" | "upper", [arg]) => {
                let value = self.eval(arg)?;
                let value = match value.data_type() {
                    DataType::Utf8 => value,
                    DataType::Null | DataType::LargeUtf8 | DataType::Utf8View => {
                        cast_to(&value, &DataType::Utf8)?
                    }
                    t => {
                        return Err(ExprError::Type(format!(
                            "{name}() expects a string, got {t}"
                        )))
                    }
                };
                let strings = value.as_string::<i32>();
                let out: StringArray = if name == "lower" {
                    strings.iter().map(|v| v.map(str::to_lowercase)).collect()
                } else {
                    strings.iter().map(|v| v.map(str::to_uppercase)).collect()
                };
                Ok(Arc::new(out))
            }
            ("now" | "query_start_ts" | "lower" | "upper", _) => Err(ExprError::Type(format!(
                "wrong number of arguments to {name}(): {}",
                args.len()
            ))),
            _ => Err(ExprError::Unsupported(format!(
                "function {}",
                function.name
            ))),
        }
    }
}

fn function_args(function: &Function) -> Result<Vec<&Expr>, ExprError> {
    let list = match &function.args {
        FunctionArguments::List(list) => list,
        FunctionArguments::None => return Ok(Vec::new()),
        FunctionArguments::Subquery(_) => return Err(ExprError::Unsupported(function.to_string())),
    };
    if list.duplicate_treatment.is_some() || !list.clauses.is_empty() {
        return Err(ExprError::Unsupported(function.to_string()));
    }
    list.args
        .iter()
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Ok(e),
            _ => Err(ExprError::Unsupported(function.to_string())),
        })
        .collect()
}

/// Maps a SQL type name in `cast` to the Arrow type it produces.
pub fn arrow_type(data_type: &SqlDataType) -> Result<DataType, ExprError> {
    use SqlDataType as T;
    Ok(match data_type {
        T::TinyInt(_)
        | T::SmallInt(_)
        | T::MediumInt(_)
        | T::Int(_)
        | T::Integer(_)
        | T::BigInt(_)
        | T::Int2(_)
        | T::Int4(_)
        | T::Int8(_)
        | T::Int16
        | T::Int32
        | T::Int64 => DataType::Int64,
        T::Float(_)
        | T::Float4
        | T::Float8
        | T::Float32
        | T::Float64
        | T::Real
        | T::Double(_)
        | T::DoublePrecision => DataType::Float64,
        T::Char(_)
        | T::Character(_)
        | T::Varchar(_)
        | T::CharVarying(_)
        | T::CharacterVarying(_)
        | T::Nvarchar(_)
        | T::Text
        | T::String(_) => DataType::Utf8,
        T::Bool | T::Boolean => DataType::Boolean,
        T::Timestamp(_, _) | T::TimestampNtz(_) | T::Datetime(_) => timestamp_type(),
        T::Interval {
            fields: None,
            precision: None,
        } => interval_type(),
        other => return Err(ExprError::Unsupported(format!("cast to {other}"))),
    })
}

fn is_integer(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    )
}

fn is_float(t: &DataType) -> bool {
    matches!(t, DataType::Float16 | DataType::Float32 | DataType::Float64)
}

fn is_numeric(t: &DataType) -> bool {
    is_integer(t) || is_float(t)
}

fn is_string(t: &DataType) -> bool {
    matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
}

fn cast_to(value: &ArrayRef, target: &DataType) -> Result<ArrayRef, ExprError> {
    if value.data_type() == target {
        return Ok(value.clone());
    }
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    Ok(cast_with_options(value, target, &options)?)
}

/// Replaces an untyped null (a `null` literal) with a null of the other side's type.
fn coerce_nulls(l: &ArrayRef, r: &ArrayRef) -> Result<(ArrayRef, ArrayRef), ExprError> {
    match (l.data_type(), r.data_type()) {
        (DataType::Null, DataType::Null) => Ok((l.clone(), r.clone())),
        (DataType::Null, t) => Ok((new_null_array(t, l.len()), r.clone())),
        (t, DataType::Null) => Ok((l.clone(), new_null_array(t, r.len()))),
        _ => Ok((l.clone(), r.clone())),
    }
}

/// Casts two numeric arrays to a common type: `Float64` if either is a float, else `Int64`.
fn coerce_numeric(l: &ArrayRef, r: &ArrayRef) -> Result<(ArrayRef, ArrayRef), ExprError> {
    let target = if is_float(l.data_type()) || is_float(r.data_type()) {
        DataType::Float64
    } else {
        DataType::Int64
    };
    Ok((cast_to(l, &target)?, cast_to(r, &target)?))
}

fn arithmetic(op: &BinaryOperator, l: &ArrayRef, r: &ArrayRef) -> Result<ArrayRef, ExprError> {
    let (l, r) = coerce_nulls(l, r)?;
    let (lt, rt) = (l.data_type().clone(), r.data_type().clone());
    let type_error = || ExprError::Type(format!("cannot apply {op} to {lt} and {rt}"));
    let (l, r) = match (&lt, &rt) {
        (DataType::Null, DataType::Null) => return Ok(new_null_array(&DataType::Null, l.len())),
        (a, b) if is_numeric(a) && is_numeric(b) => coerce_numeric(&l, &r)?,
        (DataType::Timestamp(_, _), DataType::Interval(_))
        | (DataType::Interval(_), DataType::Interval(_))
            if matches!(op, BinaryOperator::Plus | BinaryOperator::Minus) =>
        {
            (l, r)
        }
        (DataType::Interval(_), DataType::Timestamp(_, _)) if *op == BinaryOperator::Plus => (l, r),
        (DataType::Timestamp(_, _), DataType::Timestamp(_, _)) if *op == BinaryOperator::Minus => {
            let r = cast_to(&r, &lt)?;
            (l, r)
        }
        _ => return Err(type_error()),
    };
    let out = match op {
        BinaryOperator::Plus => numeric::add(&l, &r)?,
        BinaryOperator::Minus => numeric::sub(&l, &r)?,
        BinaryOperator::Multiply => numeric::mul(&l, &r)?,
        BinaryOperator::Divide => numeric::div(&l, &r)?,
        _ => return Err(type_error()),
    };
    Ok(out)
}

fn compare(op: &BinaryOperator, l: &ArrayRef, r: &ArrayRef) -> Result<ArrayRef, ExprError> {
    let (l, r) = coerce_nulls(l, r)?;
    let (lt, rt) = (l.data_type().clone(), r.data_type().clone());
    let (l, r) = match (&lt, &rt) {
        (DataType::Null, DataType::Null) => return Ok(new_null_array(&DataType::Boolean, l.len())),
        (a, b) if is_numeric(a) && is_numeric(b) => coerce_numeric(&l, &r)?,
        (a, b) if is_string(a) && is_string(b) => {
            (cast_to(&l, &DataType::Utf8)?, cast_to(&r, &DataType::Utf8)?)
        }
        (DataType::Timestamp(_, _), DataType::Timestamp(_, _)) => {
            let r = cast_to(&r, &lt)?;
            (l, r)
        }
        (DataType::Timestamp(_, _), b) if is_string(b) => {
            let r = cast_to(&r, &lt)?;
            (l, r)
        }
        (a, DataType::Timestamp(_, _)) if is_string(a) => {
            let l = cast_to(&l, &rt)?;
            (l, r)
        }
        (DataType::Boolean, DataType::Boolean) => (l, r),
        (DataType::Interval(_), DataType::Interval(_)) if lt == rt => (l, r),
        _ => return Err(ExprError::Type(format!("cannot compare {lt} {op} {rt}"))),
    };
    let out = match op {
        BinaryOperator::Eq => cmp::eq(&l, &r)?,
        BinaryOperator::NotEq => cmp::neq(&l, &r)?,
        BinaryOperator::Lt => cmp::lt(&l, &r)?,
        BinaryOperator::LtEq => cmp::lt_eq(&l, &r)?,
        BinaryOperator::Gt => cmp::gt(&l, &r)?,
        BinaryOperator::GtEq => cmp::gt_eq(&l, &r)?,
        other => return Err(ExprError::Unsupported(format!("operator {other}"))),
    };
    Ok(Arc::new(out))
}

fn as_boolean(value: &ArrayRef, op: &dyn std::fmt::Display) -> Result<BooleanArray, ExprError> {
    match value.data_type() {
        DataType::Boolean => Ok(value.as_boolean().clone()),
        DataType::Null => Ok(BooleanArray::new_null(value.len())),
        t => Err(ExprError::Type(format!("{op} expects a boolean, got {t}"))),
    }
}
