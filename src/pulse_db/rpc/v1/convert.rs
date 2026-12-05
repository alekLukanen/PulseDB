//! Conversions between the generated proto types and the function API types.

use arrow::datatypes::IntervalMonthDayNano;
use thiserror::Error;

use crate::pkg::arrow_ipc::{self, ArrowIpcError};
use crate::pulse_db::rpc::v1::proto::pulse as proto;
use crate::pulse_worker::function::{ArgType, FunctionSignature, ScalarValue};

#[derive(Debug, Error)]
pub enum ConvertError {
    #[error("unknown or unspecified arg type: {0}")]
    InvalidArgType(i32),
    #[error("unknown or unspecified task state: {0}")]
    InvalidTaskState(i32),
    #[error("scalar value is not set")]
    MissingScalarValue,
    #[error("invalid uuid {0:?}: {1}")]
    InvalidUuid(String, uuid::Error),
    #[error("invalid schema for function {function}: {source}")]
    InvalidSchema {
        function: String,
        source: ArrowIpcError,
    },
}

/// State of a task as reported by its worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskState {
    Running,
    Finished,
    Failed,
}

pub fn arg_type_to_proto(t: ArgType) -> proto::ArgType {
    match t {
        ArgType::Int64 => proto::ArgType::Int64,
        ArgType::Float64 => proto::ArgType::Float64,
        ArgType::Utf8 => proto::ArgType::Utf8,
        ArgType::Bool => proto::ArgType::Bool,
        ArgType::Timestamp => proto::ArgType::Timestamp,
        ArgType::Interval => proto::ArgType::Interval,
    }
}

pub fn arg_type_from_proto(value: i32) -> Result<ArgType, ConvertError> {
    match proto::ArgType::try_from(value) {
        Ok(proto::ArgType::Int64) => Ok(ArgType::Int64),
        Ok(proto::ArgType::Float64) => Ok(ArgType::Float64),
        Ok(proto::ArgType::Utf8) => Ok(ArgType::Utf8),
        Ok(proto::ArgType::Bool) => Ok(ArgType::Bool),
        Ok(proto::ArgType::Timestamp) => Ok(ArgType::Timestamp),
        Ok(proto::ArgType::Interval) => Ok(ArgType::Interval),
        Ok(proto::ArgType::Unspecified) | Err(_) => Err(ConvertError::InvalidArgType(value)),
    }
}

pub fn task_state_to_proto(state: TaskState) -> proto::TaskState {
    match state {
        TaskState::Running => proto::TaskState::Running,
        TaskState::Finished => proto::TaskState::Finished,
        TaskState::Failed => proto::TaskState::Failed,
    }
}

pub fn task_state_from_proto(value: i32) -> Result<TaskState, ConvertError> {
    match proto::TaskState::try_from(value) {
        Ok(proto::TaskState::Running) => Ok(TaskState::Running),
        Ok(proto::TaskState::Finished) => Ok(TaskState::Finished),
        Ok(proto::TaskState::Failed) => Ok(TaskState::Failed),
        Ok(proto::TaskState::Unspecified) | Err(_) => Err(ConvertError::InvalidTaskState(value)),
    }
}

pub fn scalar_to_proto(value: &ScalarValue) -> proto::ScalarValue {
    use proto::scalar_value::Value;
    let value = match value {
        ScalarValue::Int64(v) => Value::Int64Value(*v),
        ScalarValue::Float64(v) => Value::Float64Value(*v),
        ScalarValue::Utf8(v) => Value::Utf8Value(v.clone()),
        ScalarValue::Bool(v) => Value::BoolValue(*v),
        ScalarValue::Timestamp(v) => Value::TimestampValue(*v),
        ScalarValue::Interval(v) => Value::IntervalValue(proto::IntervalValue {
            months: v.months,
            days: v.days,
            nanoseconds: v.nanoseconds,
        }),
    };
    proto::ScalarValue { value: Some(value) }
}

pub fn scalar_from_proto(value: &proto::ScalarValue) -> Result<ScalarValue, ConvertError> {
    use proto::scalar_value::Value;
    Ok(
        match value
            .value
            .as_ref()
            .ok_or(ConvertError::MissingScalarValue)?
        {
            Value::Int64Value(v) => ScalarValue::Int64(*v),
            Value::Float64Value(v) => ScalarValue::Float64(*v),
            Value::Utf8Value(v) => ScalarValue::Utf8(v.clone()),
            Value::BoolValue(v) => ScalarValue::Bool(*v),
            Value::TimestampValue(v) => ScalarValue::Timestamp(*v),
            Value::IntervalValue(v) => {
                ScalarValue::Interval(IntervalMonthDayNano::new(v.months, v.days, v.nanoseconds))
            }
        },
    )
}

pub fn scalars_from_proto(values: &[proto::ScalarValue]) -> Result<Vec<ScalarValue>, ConvertError> {
    values.iter().map(scalar_from_proto).collect()
}

pub fn signature_to_proto(
    sig: &FunctionSignature,
) -> Result<proto::FunctionSignature, ConvertError> {
    let encode = |schema: &Option<arrow::datatypes::SchemaRef>| {
        schema
            .as_ref()
            .map(arrow_ipc::encode_schema)
            .transpose()
            .map_err(|source| ConvertError::InvalidSchema {
                function: sig.name.clone(),
                source,
            })
    };
    Ok(proto::FunctionSignature {
        name: sig.name.clone(),
        arg_types: sig
            .arg_types
            .iter()
            .map(|t| arg_type_to_proto(*t) as i32)
            .collect(),
        input_schema: encode(&sig.input_schema)?,
        output_schema: encode(&sig.output_schema)?,
    })
}

pub fn signature_from_proto(
    sig: &proto::FunctionSignature,
) -> Result<FunctionSignature, ConvertError> {
    let decode = |bytes: &Option<Vec<u8>>| {
        bytes
            .as_deref()
            .map(arrow_ipc::decode_schema)
            .transpose()
            .map_err(|source| ConvertError::InvalidSchema {
                function: sig.name.clone(),
                source,
            })
    };
    Ok(FunctionSignature {
        name: sig.name.clone(),
        arg_types: sig
            .arg_types
            .iter()
            .map(|t| arg_type_from_proto(*t))
            .collect::<Result<_, _>>()?,
        input_schema: decode(&sig.input_schema)?,
        output_schema: decode(&sig.output_schema)?,
    })
}

pub fn parse_uuid(s: &str) -> Result<uuid::Uuid, ConvertError> {
    uuid::Uuid::parse_str(s).map_err(|e| ConvertError::InvalidUuid(s.to_string(), e))
}
