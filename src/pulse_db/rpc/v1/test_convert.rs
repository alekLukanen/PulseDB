use arrow::datatypes::IntervalMonthDayNano;

use super::convert::*;
use super::proto::pulse as proto;
use crate::pkg::test_utils::test_schema;
use crate::pulse_worker::function::{ArgType, FunctionSignature, ScalarValue};

#[test]
fn scalar_round_trip() {
    let values = [
        ScalarValue::Int64(-5),
        ScalarValue::Float64(1.5),
        ScalarValue::Utf8("hi".into()),
        ScalarValue::Bool(true),
        ScalarValue::Timestamp(1_000),
        ScalarValue::Interval(IntervalMonthDayNano::new(1, 2, 3)),
    ];
    for v in values {
        assert_eq!(scalar_from_proto(&scalar_to_proto(&v)).unwrap(), v);
    }
}

#[test]
fn scalar_without_value_is_rejected() {
    let err = scalar_from_proto(&proto::ScalarValue { value: None }).unwrap_err();
    assert!(matches!(err, ConvertError::MissingScalarValue));
}

#[test]
fn signature_round_trip() {
    let sig = FunctionSignature {
        name: "f".into(),
        arg_types: vec![
            ArgType::Int64,
            ArgType::Float64,
            ArgType::Utf8,
            ArgType::Bool,
            ArgType::Timestamp,
            ArgType::Interval,
        ],
        output_schema: Some(test_schema()),
        input_schema: None,
    };
    let encoded = signature_to_proto(&sig).unwrap();
    assert!(encoded.input_schema.is_none());
    assert_eq!(signature_from_proto(&encoded).unwrap(), sig);
}

#[test]
fn signature_with_bad_schema_or_arg_type_is_rejected() {
    let bad_schema = proto::FunctionSignature {
        name: "f".into(),
        arg_types: vec![],
        input_schema: Some(b"garbage".to_vec()),
        output_schema: None,
    };
    assert!(matches!(
        signature_from_proto(&bad_schema),
        Err(ConvertError::InvalidSchema { .. })
    ));
    let bad_arg = proto::FunctionSignature {
        name: "f".into(),
        arg_types: vec![proto::ArgType::Unspecified as i32],
        input_schema: None,
        output_schema: None,
    };
    assert!(matches!(
        signature_from_proto(&bad_arg),
        Err(ConvertError::InvalidArgType(0))
    ));
}

#[test]
fn task_state_round_trip() {
    for s in [TaskState::Running, TaskState::Finished, TaskState::Failed] {
        assert_eq!(
            task_state_from_proto(task_state_to_proto(s) as i32).unwrap(),
            s
        );
    }
    assert!(task_state_from_proto(0).is_err());
    assert!(task_state_from_proto(99).is_err());
}
