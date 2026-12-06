//! Conversions between the catalog's persisted types and the function API types.

use arrow::datatypes::IntervalMonthDayNano;

use crate::pulse_db::catalog;
use crate::pulse_worker::function::{ArgType, FunctionSignature, ScalarValue};

pub fn arg_type_to_catalog(t: ArgType) -> catalog::ArgType {
    match t {
        ArgType::Int64 => catalog::ArgType::Int64,
        ArgType::Float64 => catalog::ArgType::Float64,
        ArgType::Utf8 => catalog::ArgType::Utf8,
        ArgType::Bool => catalog::ArgType::Bool,
        ArgType::Timestamp => catalog::ArgType::Timestamp,
        ArgType::Interval => catalog::ArgType::Interval,
    }
}

pub fn arg_type_from_catalog(t: catalog::ArgType) -> ArgType {
    match t {
        catalog::ArgType::Int64 => ArgType::Int64,
        catalog::ArgType::Float64 => ArgType::Float64,
        catalog::ArgType::Utf8 => ArgType::Utf8,
        catalog::ArgType::Bool => ArgType::Bool,
        catalog::ArgType::Timestamp => ArgType::Timestamp,
        catalog::ArgType::Interval => ArgType::Interval,
    }
}

pub fn scalar_to_catalog(value: &ScalarValue) -> catalog::ScalarValue {
    match value {
        ScalarValue::Int64(v) => catalog::ScalarValue::Int64(*v),
        ScalarValue::Float64(v) => catalog::ScalarValue::Float64(*v),
        ScalarValue::Utf8(v) => catalog::ScalarValue::Utf8(v.clone()),
        ScalarValue::Bool(v) => catalog::ScalarValue::Bool(*v),
        ScalarValue::Timestamp(v) => catalog::ScalarValue::Timestamp(*v),
        ScalarValue::Interval(v) => catalog::ScalarValue::Interval {
            months: v.months,
            days: v.days,
            nanos: v.nanoseconds,
        },
    }
}

pub fn scalar_from_catalog(value: &catalog::ScalarValue) -> ScalarValue {
    match value {
        catalog::ScalarValue::Int64(v) => ScalarValue::Int64(*v),
        catalog::ScalarValue::Float64(v) => ScalarValue::Float64(*v),
        catalog::ScalarValue::Utf8(v) => ScalarValue::Utf8(v.clone()),
        catalog::ScalarValue::Bool(v) => ScalarValue::Bool(*v),
        catalog::ScalarValue::Timestamp(v) => ScalarValue::Timestamp(*v),
        catalog::ScalarValue::Interval {
            months,
            days,
            nanos,
        } => ScalarValue::Interval(IntervalMonthDayNano::new(*months, *days, *nanos)),
    }
}

pub fn signature_to_catalog(sig: &FunctionSignature) -> catalog::Function {
    catalog::Function {
        name: sig.name.clone(),
        arg_types: sig
            .arg_types
            .iter()
            .map(|t| arg_type_to_catalog(*t))
            .collect(),
        input_schema: sig.input_schema.clone(),
        output_schema: sig.output_schema.clone(),
    }
}

pub fn signature_from_catalog(function: &catalog::Function) -> FunctionSignature {
    FunctionSignature {
        name: function.name.clone(),
        arg_types: function
            .arg_types
            .iter()
            .map(|t| arg_type_from_catalog(*t))
            .collect(),
        input_schema: function.input_schema.clone(),
        output_schema: function.output_schema.clone(),
    }
}
