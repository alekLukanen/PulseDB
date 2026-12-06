use arrow::datatypes::IntervalMonthDayNano;
use sqlparser::ast::Expr;
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

use super::deploy::*;
use crate::pulse_worker::function::{ArgType, ScalarValue};

fn exprs(list: &str) -> Vec<Expr> {
    let dialect = GenericDialect {};
    let mut parser = Parser::new(&dialect).try_with_sql(list).unwrap();
    parser.parse_comma_separated(Parser::parse_expr).unwrap()
}

fn convert(types: &[ArgType], list: &str) -> Result<Vec<ScalarValue>, DeployError> {
    convert_args("f", types, &exprs(list))
}

const MINUTE_NANOS: i64 = 60_000_000_000;

#[test]
fn converts_literals_of_every_type() {
    let values = convert(
        &[
            ArgType::Int64,
            ArgType::Float64,
            ArgType::Float64,
            ArgType::Utf8,
            ArgType::Bool,
            ArgType::Timestamp,
            ArgType::Timestamp,
        ],
        "-5, 2, 1.5, 'a''b', TRUE, '1970-01-01T00:00:01Z', 42",
    )
    .unwrap();
    assert_eq!(
        values,
        vec![
            ScalarValue::Int64(-5),
            ScalarValue::Float64(2.0),
            ScalarValue::Float64(1.5),
            ScalarValue::Utf8("a'b".into()),
            ScalarValue::Bool(true),
            ScalarValue::Timestamp(1_000_000),
            ScalarValue::Timestamp(42),
        ]
    );
}

#[test]
fn interval_strings_and_literals_are_converted() {
    let minute = ScalarValue::Interval(IntervalMonthDayNano::new(0, 0, MINUTE_NANOS));
    let types = [ArgType::Interval, ArgType::Interval, ArgType::Interval];
    assert_eq!(
        convert(
            &types,
            "'1 minute', interval '1 minute', interval '1' minute"
        )
        .unwrap(),
        vec![minute.clone(), minute.clone(), minute]
    );
    let err = convert(&[ArgType::Interval], "'soon'").unwrap_err();
    assert!(
        matches!(err, DeployError::InvalidValue { index: 1, .. }),
        "{err:?}"
    );
    assert!(
        err.to_string()
            .starts_with("argument 1 of f must be an interval, got invalid value 'soon': "),
        "{err}"
    );
}

#[test]
fn wrong_count_is_an_error() {
    assert_eq!(
        convert_args("f", &[ArgType::Int64], &[]),
        Err(DeployError::ArgCount {
            function: "f".into(),
            expected: 1,
            actual: 0
        })
    );
    assert_eq!(
        convert(&[ArgType::Int64], "1, 2").unwrap_err().to_string(),
        "function f expects 1 argument(s), got 2"
    );
}

#[test]
fn wrong_type_is_an_error() {
    let err = convert(&[ArgType::Int64, ArgType::Int64], "1, 'x'").unwrap_err();
    assert_eq!(
        err.to_string(),
        "argument 2 of f must be an integer, got string 'x'"
    );
    for (t, list) in [
        (ArgType::Int64, "1.5"),
        (ArgType::Utf8, "1"),
        (ArgType::Bool, "'true'"),
        (ArgType::Int64, "null"),
        (ArgType::Utf8, "interval '1 minute'"),
    ] {
        let err = convert(&[t], list).unwrap_err();
        assert!(
            matches!(err, DeployError::ArgType { .. }),
            "{list}: {err:?}"
        );
    }
}

#[test]
fn non_literals_are_an_error() {
    for list in ["1 + 1", "x", "now()", "-x"] {
        let err = convert(&[ArgType::Int64], list).unwrap_err();
        assert_eq!(
            err,
            DeployError::NotLiteral {
                function: "f".into(),
                index: 1,
                actual: list.into()
            }
        );
    }
}
