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

mod columns {
    use std::sync::Arc;

    use arrow::array::{
        ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray,
        TimestampMicrosecondArray,
    };
    use arrow::datatypes::IntervalMonthDayNano;

    use super::super::deploy::*;
    use super::MINUTE_NANOS;
    use crate::pulse_worker::function::{ArgType, ScalarValue};

    fn strings(values: &[Option<&str>]) -> ArrayRef {
        Arc::new(StringArray::from(values.to_vec()))
    }

    #[test]
    fn converts_each_row_to_an_arg_list() {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(Int64Array::from(vec![3, 4])),
            strings(&[Some("a"), Some("b")]),
            Arc::new(BooleanArray::from(vec![true, false])),
            strings(&[Some("1 minute"), Some("2 minutes")]),
            strings(&[Some("1970-01-01T00:00:01Z"), Some("1970-01-01T00:00:02Z")]),
            Arc::new(TimestampMicrosecondArray::from(vec![5, 6]).with_timezone("UTC")),
            Arc::new(Float64Array::from(vec![0.5, 1.5])),
        ];
        let types = [
            ArgType::Int64,
            ArgType::Float64,
            ArgType::Utf8,
            ArgType::Bool,
            ArgType::Interval,
            ArgType::Timestamp,
            ArgType::Timestamp,
            ArgType::Float64,
        ];
        let rows = convert_columns("f", &types, &columns, 1).unwrap();
        let minutes = |m| ScalarValue::Interval(IntervalMonthDayNano::new(0, 0, m * MINUTE_NANOS));
        assert_eq!(
            rows,
            vec![
                vec![
                    ScalarValue::Int64(1),
                    ScalarValue::Float64(3.0),
                    ScalarValue::Utf8("a".into()),
                    ScalarValue::Bool(true),
                    minutes(1),
                    ScalarValue::Timestamp(1_000_000),
                    ScalarValue::Timestamp(5),
                    ScalarValue::Float64(0.5),
                ],
                vec![
                    ScalarValue::Int64(2),
                    ScalarValue::Float64(4.0),
                    ScalarValue::Utf8("b".into()),
                    ScalarValue::Bool(false),
                    minutes(2),
                    ScalarValue::Timestamp(2_000_000),
                    ScalarValue::Timestamp(6),
                    ScalarValue::Float64(1.5),
                ],
            ]
        );
    }

    #[test]
    fn bad_values_name_the_row() {
        let err = convert_columns(
            "f",
            &[ArgType::Utf8, ArgType::Interval],
            &[
                strings(&[Some("a"), Some("b")]),
                strings(&[Some("1 minute"), Some("soon")]),
            ],
            10,
        )
        .unwrap_err();
        assert!(
            err.to_string().starts_with(
                "row 11: argument 2 of f must be an interval, got invalid value soon: "
            ),
            "{err}"
        );

        let err =
            convert_columns("f", &[ArgType::Utf8], &[strings(&[Some("a"), None])], 1).unwrap_err();
        assert_eq!(
            err.to_string(),
            "row 2: argument 1 of f must be a string, got null"
        );

        let err = convert_columns("f", &[ArgType::Int64], &[strings(&[Some("7")])], 1).unwrap_err();
        assert_eq!(
            err.to_string(),
            "row 1: argument 1 of f must be an integer, got Utf8 7"
        );

        let err = convert_columns("f", &[ArgType::Int64, ArgType::Int64], &[strings(&[])], 1)
            .unwrap_err();
        assert_eq!(err.to_string(), "function f expects 2 argument(s), got 1");
    }
}
