use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Int64Array, StringArray, TimestampMicrosecondArray,
};
use arrow::datatypes::{
    DataType, Field, Float64Type, Int64Type, IntervalMonthDayNano, IntervalMonthDayNanoType,
    Schema, TimestampMicrosecondType,
};
use arrow::record_batch::RecordBatch;
use sqlparser::ast::Expr;
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

use super::expr::*;
use crate::pkg::test_utils::test_batch;

const MINUTE_MICROS: i64 = 60 * 1_000_000;

pub(super) fn parse(sql: &str) -> Expr {
    Parser::new(&GenericDialect {})
        .try_with_sql(sql)
        .unwrap()
        .parse_expr()
        .unwrap_or_else(|e| panic!("parse {sql}: {e}"))
}

fn ctx() -> EvalContext {
    EvalContext::new(1_000_000_000)
}

fn eval(sql: &str) -> ArrayRef {
    evaluate(&parse(sql), &test_batch(), &ctx()).unwrap_or_else(|e| panic!("eval {sql}: {e}"))
}

fn eval_err(sql: &str) -> ExprError {
    match evaluate(&parse(sql), &test_batch(), &ctx()) {
        Ok(v) => panic!("expected error for {sql}, got {v:?}"),
        Err(e) => e,
    }
}

fn ints(a: &ArrayRef) -> Vec<Option<i64>> {
    assert_eq!(a.data_type(), &DataType::Int64);
    a.as_primitive::<Int64Type>().iter().collect()
}

fn floats(a: &ArrayRef) -> Vec<Option<f64>> {
    assert_eq!(a.data_type(), &DataType::Float64);
    a.as_primitive::<Float64Type>().iter().collect()
}

fn bools(a: &ArrayRef) -> Vec<Option<bool>> {
    assert_eq!(a.data_type(), &DataType::Boolean);
    a.as_boolean().iter().collect()
}

fn strings(a: &ArrayRef) -> Vec<Option<String>> {
    assert_eq!(a.data_type(), &DataType::Utf8);
    a.as_string::<i32>()
        .iter()
        .map(|v| v.map(str::to_string))
        .collect()
}

fn timestamps(a: &ArrayRef) -> Vec<Option<i64>> {
    assert_eq!(a.data_type(), &timestamp_type());
    a.as_primitive::<TimestampMicrosecondType>()
        .iter()
        .collect()
}

fn s(v: &str) -> Option<String> {
    Some(v.to_string())
}

#[test]
fn column_refs_plain_qualified_and_case_insensitive() {
    assert_eq!(ints(&eval("id")), vec![Some(1), None, Some(3), Some(4)]);
    assert_eq!(ints(&eval("t.id")), vec![Some(1), None, Some(3), Some(4)]);
    assert_eq!(ints(&eval("ID")), vec![Some(1), None, Some(3), Some(4)]);
    assert!(matches!(eval_err("missing"), ExprError::UnknownColumn(_)));
    assert!(matches!(eval_err("\"ID\""), ExprError::UnknownColumn(_)));
    assert!(matches!(eval_err("a.b.id"), ExprError::Unsupported(_)));
}

#[test]
fn ambiguous_case_insensitive_column_is_an_error() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("Ab", DataType::Int64, false),
        Field::new("aB", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![2])),
        ],
    )
    .unwrap();
    let err = evaluate(&parse("ab"), &batch, &ctx()).unwrap_err();
    assert!(matches!(err, ExprError::AmbiguousColumn(_)));
    let exact = evaluate(&parse("\"aB\""), &batch, &ctx()).unwrap();
    assert_eq!(ints(&exact), vec![Some(2)]);
}

#[test]
fn literals() {
    assert_eq!(ints(&eval("7")), vec![Some(7); 4]);
    assert_eq!(floats(&eval("2.5")), vec![Some(2.5); 4]);
    assert_eq!(strings(&eval("'x'")), vec![s("x"); 4]);
    assert_eq!(bools(&eval("true")), vec![Some(true); 4]);
    let null = eval("null");
    assert_eq!(null.data_type(), &DataType::Null);
    assert_eq!(null.len(), 4);
}

#[test]
fn arithmetic_with_null_propagation_and_coercion() {
    assert_eq!(ints(&eval("id + 1")), vec![Some(2), None, Some(4), Some(5)]);
    assert_eq!(ints(&eval("id - 1")), vec![Some(0), None, Some(2), Some(3)]);
    assert_eq!(ints(&eval("id * 2")), vec![Some(2), None, Some(6), Some(8)]);
    assert_eq!(ints(&eval("id / 2")), vec![Some(0), None, Some(1), Some(2)]);
    assert_eq!(
        floats(&eval("id + value")),
        vec![Some(2.5), None, None, Some(8.5)]
    );
    assert_eq!(
        floats(&eval("value / 2")),
        vec![Some(0.75), Some(1.25), None, Some(2.25)]
    );
    assert_eq!(
        ints(&eval("(id + 1) * 2")),
        vec![Some(4), None, Some(8), Some(10)]
    );
    assert_eq!(ints(&eval("-id")), vec![Some(-1), None, Some(-3), Some(-4)]);
    assert_eq!(ints(&eval("id + null")), vec![None; 4]);
}

#[test]
fn arithmetic_errors() {
    assert!(matches!(eval_err("id / 0"), ExprError::Arrow(_)));
    assert!(matches!(
        eval_err("9223372036854775807 + id"),
        ExprError::Arrow(_)
    ));
    assert!(matches!(eval_err("name + 1"), ExprError::Type(_)));
    assert!(matches!(eval_err("flag * 2"), ExprError::Type(_)));
    assert!(matches!(eval_err("ts * 2"), ExprError::Type(_)));
    assert!(matches!(eval_err("-name"), ExprError::Type(_)));
}

#[test]
fn comparisons() {
    assert_eq!(
        bools(&eval("id = 3")),
        vec![Some(false), None, Some(true), Some(false)]
    );
    assert_eq!(
        bools(&eval("id <> 3")),
        vec![Some(true), None, Some(false), Some(true)]
    );
    assert_eq!(
        bools(&eval("id < 3")),
        vec![Some(true), None, Some(false), Some(false)]
    );
    assert_eq!(
        bools(&eval("id <= 3")),
        vec![Some(true), None, Some(true), Some(false)]
    );
    assert_eq!(
        bools(&eval("id > 3")),
        vec![Some(false), None, Some(false), Some(true)]
    );
    assert_eq!(
        bools(&eval("id >= 3")),
        vec![Some(false), None, Some(true), Some(true)]
    );
    // Int64 against Float64 compares as Float64.
    assert_eq!(
        bools(&eval("value > id")),
        vec![Some(true), None, None, Some(true)]
    );
    assert_eq!(
        bools(&eval("name = 'b'")),
        vec![Some(false), Some(true), Some(false), None]
    );
    assert_eq!(
        bools(&eval("flag = true")),
        vec![None, Some(true), Some(false), Some(true)]
    );
    assert_eq!(bools(&eval("id = null")), vec![None; 4]);
    // A string compared with a timestamp is parsed as a timestamp.
    assert_eq!(
        bools(&eval("ts > '1970-01-01T00:00:00.002Z'")),
        vec![Some(false), None, Some(true), Some(true)]
    );
}

#[test]
fn comparison_type_errors() {
    assert!(matches!(eval_err("name = 1"), ExprError::Type(_)));
    assert!(matches!(eval_err("flag > 1"), ExprError::Type(_)));
    assert!(matches!(eval_err("ts = 1"), ExprError::Type(_)));
    // A string that is not a timestamp fails to cast.
    assert!(matches!(eval_err("ts > 'nope'"), ExprError::Arrow(_)));
}

#[test]
fn boolean_logic_uses_three_valued_nulls() {
    // flag is [null, true, false, true]
    assert_eq!(
        bools(&eval("flag and true")),
        vec![None, Some(true), Some(false), Some(true)]
    );
    assert_eq!(bools(&eval("flag and false")), vec![Some(false); 4]);
    assert_eq!(bools(&eval("flag or true")), vec![Some(true); 4]);
    assert_eq!(
        bools(&eval("flag or false")),
        vec![None, Some(true), Some(false), Some(true)]
    );
    assert_eq!(
        bools(&eval("not flag")),
        vec![None, Some(false), Some(true), Some(false)]
    );
    assert_eq!(
        bools(&eval("id > 1 and name is not null")),
        vec![Some(false), None, Some(true), Some(false)]
    );
    assert_eq!(bools(&eval("null or true")), vec![Some(true); 4]);
}

#[test]
fn boolean_type_errors() {
    assert!(matches!(eval_err("id and true"), ExprError::Type(_)));
    assert!(matches!(eval_err("flag or 'x'"), ExprError::Type(_)));
    assert!(matches!(eval_err("not id"), ExprError::Type(_)));
}

#[test]
fn is_null_and_is_not_null() {
    assert_eq!(
        bools(&eval("id is null")),
        vec![Some(false), Some(true), Some(false), Some(false)]
    );
    assert_eq!(
        bools(&eval("name is not null")),
        vec![Some(true), Some(true), Some(true), Some(false)]
    );
    assert_eq!(bools(&eval("null is null")), vec![Some(true); 4]);
    assert_eq!(
        bools(&eval("(id + value) is null")),
        vec![Some(false), Some(true), Some(true), Some(false)]
    );
}

#[test]
fn interval_literals() {
    let five_minutes = eval("interval '5 minutes'");
    assert_eq!(five_minutes.data_type(), &interval_type());
    let values: Vec<_> = five_minutes
        .as_primitive::<IntervalMonthDayNanoType>()
        .iter()
        .collect();
    assert_eq!(
        values,
        vec![Some(IntervalMonthDayNano::new(0, 0, 5 * 60 * 1_000_000_000)); 4]
    );

    let with_field = eval("interval '5' minute");
    assert_eq!(with_field.as_ref(), five_minutes.as_ref());
    let months = eval("interval '1 month 2 days'");
    assert_eq!(
        months.as_primitive::<IntervalMonthDayNanoType>().value(0),
        IntervalMonthDayNano::new(1, 2, 0)
    );
    assert!(matches!(
        eval_err("interval 'soon'"),
        ExprError::InvalidLiteral(_)
    ));
}

#[test]
fn timestamp_plus_and_minus_interval() {
    assert_eq!(
        timestamps(&eval("ts + interval '1 second'")),
        vec![Some(1_001_000), None, Some(1_003_000), Some(1_004_000)]
    );
    assert_eq!(
        timestamps(&eval("interval '1 second' + ts")),
        vec![Some(1_001_000), None, Some(1_003_000), Some(1_004_000)]
    );
    assert_eq!(
        timestamps(&eval("ts - interval '1 millisecond'")),
        vec![Some(0), None, Some(2_000), Some(3_000)]
    );
    assert!(matches!(
        eval_err("interval '1 second' - ts"),
        ExprError::Type(_)
    ));
}

#[test]
fn now_comes_from_the_context() {
    assert_eq!(timestamps(&eval("now()")), vec![Some(1_000_000_000); 4]);
    assert_eq!(timestamps(&eval("NOW()")), vec![Some(1_000_000_000); 4]);
    let other = evaluate(&parse("now()"), &test_batch(), &EvalContext::new(42)).unwrap();
    assert_eq!(timestamps(&other), vec![Some(42); 4]);
    assert!(matches!(eval_err("now(1)"), ExprError::Type(_)));
}

#[test]
fn query_start_ts_comes_from_the_context_and_stays_fixed() {
    // A new query starts now.
    assert_eq!(
        timestamps(&eval("query_start_ts()")),
        vec![Some(1_000_000_000); 4]
    );
    let ctx = EvalContext::new(100).with_query_start(7);
    let start = evaluate(&parse("QUERY_START_TS()"), &test_batch(), &ctx).unwrap();
    assert_eq!(timestamps(&start), vec![Some(7); 4]);

    // Moving `now()` to the next unit of work keeps `query_start_ts()`.
    let later = ctx.with_now(500);
    let now = evaluate(&parse("now()"), &test_batch(), &later).unwrap();
    let start = evaluate(&parse("query_start_ts()"), &test_batch(), &later).unwrap();
    assert_eq!(timestamps(&now), vec![Some(500); 4]);
    assert_eq!(timestamps(&start), vec![Some(7); 4]);
    assert!(matches!(eval_err("query_start_ts(1)"), ExprError::Type(_)));
}

#[test]
fn query_start_ts_of_a_streaming_query_is_saved_in_the_catalog() {
    use std::collections::BTreeMap;

    use crate::pkg::test_utils::TestContext;
    use crate::pulse_db::catalog::{Catalog, QueryEndpoint, QueryKind, StreamingQuery};

    let test = TestContext::new();
    let started = 1_700_000_000_000_000;
    let catalog = Catalog::load(test.temp_dir()).unwrap();
    catalog
        .create_query(StreamingQuery {
            id: "q1".to_string(),
            sql: "insert into deploy.d select * from t".to_string(),
            kind: QueryKind::StreamingInsert,
            query_start_ts: started,
            sources: vec![QueryEndpoint::Table("t".to_string())],
            target: QueryEndpoint::Deployment("d".to_string()),
            cursors: BTreeMap::new(),
        })
        .unwrap();
    drop(catalog);

    // After a restart, the query's `query_start_ts()` is still the saved value.
    let reloaded = Catalog::load(test.temp_dir()).unwrap();
    let query = reloaded.query("q1").unwrap().unwrap();
    let ctx = EvalContext::for_streaming_query(&query, started + 60 * MINUTE_MICROS);
    let start = evaluate(&parse("query_start_ts()"), &test_batch(), &ctx).unwrap();
    let now = evaluate(&parse("now()"), &test_batch(), &ctx).unwrap();
    assert_eq!(timestamps(&start), vec![Some(started); 4]);
    assert_eq!(
        timestamps(&now),
        vec![Some(started + 60 * MINUTE_MICROS); 4]
    );
}

#[test]
fn created_ts_within_last_five_minutes_of_fixed_now() {
    let now = 1_700_000_000_000_000;
    let schema = Arc::new(Schema::new(vec![Field::new(
        "created_ts",
        timestamp_type(),
        true,
    )]));
    let created: ArrayRef = Arc::new(
        TimestampMicrosecondArray::from(vec![
            Some(now - 10 * MINUTE_MICROS),
            Some(now - 5 * MINUTE_MICROS),
            Some(now - 5 * MINUTE_MICROS + 1),
            Some(now),
            None,
        ])
        .with_timezone("UTC"),
    );
    let batch = RecordBatch::try_new(schema, vec![created]).unwrap();
    let result = evaluate(
        &parse("created_ts > now() - interval '5 minutes'"),
        &batch,
        &EvalContext::new(now),
    )
    .unwrap();
    assert_eq!(
        bools(&result),
        vec![Some(false), Some(false), Some(true), Some(true), None]
    );
}

#[test]
fn casts() {
    assert_eq!(
        strings(&eval("cast(id as varchar)")),
        vec![s("1"), None, s("3"), s("4")]
    );
    assert_eq!(
        floats(&eval("cast(id as double)")),
        vec![Some(1.0), None, Some(3.0), Some(4.0)]
    );
    assert_eq!(
        ints(&eval("cast(value as bigint)")),
        vec![Some(1), Some(2), None, Some(4)]
    );
    assert_eq!(ints(&eval("cast('12' as int)")), vec![Some(12); 4]);
    assert_eq!(
        ints(&eval("id::bigint")),
        vec![Some(1), None, Some(3), Some(4)]
    );
    assert_eq!(ints(&eval("cast(null as bigint)")), vec![None; 4]);
    assert_eq!(bools(&eval("cast('true' as boolean)")), vec![Some(true); 4]);
    assert_eq!(
        timestamps(&eval("cast('1970-01-01T00:00:01Z' as timestamp)")),
        vec![Some(1_000_000); 4]
    );
    assert_eq!(
        eval("cast('5 minutes' as interval)").as_ref(),
        eval("interval '5 minutes'").as_ref()
    );
    // try_cast turns failures into nulls.
    assert_eq!(ints(&eval("try_cast('x' as bigint)")), vec![None; 4]);
}

#[test]
fn cast_errors() {
    assert!(matches!(
        eval_err("cast('x' as bigint)"),
        ExprError::Arrow(_)
    ));
    assert!(matches!(
        eval_err("cast(id as date)"),
        ExprError::Unsupported(_)
    ));
    assert!(matches!(
        eval_err("cast(interval '1 day' as boolean)"),
        ExprError::Type(_)
    ));
}

#[test]
fn lower_and_upper() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "message",
        DataType::Utf8,
        true,
    )]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(vec![Some("Hello World"), None]))],
    )
    .unwrap();
    let lower = evaluate(&parse("lower(message)"), &batch, &ctx()).unwrap();
    assert_eq!(strings(&lower), vec![s("hello world"), None]);
    let upper = evaluate(&parse("UPPER(message)"), &batch, &ctx()).unwrap();
    assert_eq!(strings(&upper), vec![s("HELLO WORLD"), None]);
    assert_eq!(strings(&eval("upper(null)")), vec![None; 4]);
    assert!(matches!(eval_err("lower(id)"), ExprError::Type(_)));
    assert!(matches!(eval_err("lower(name, name)"), ExprError::Type(_)));
}

#[test]
fn unsupported_expressions_are_errors() {
    for sql in [
        "coalesce(id, 1)",
        "count(id)",
        "id in (1, 2)",
        "name like 'a%'",
        "case when flag then 1 end",
        "id % 2",
        "(select 1)",
    ] {
        assert!(
            matches!(eval_err(sql), ExprError::Unsupported(_)),
            "{sql} should be unsupported"
        );
    }
}

#[test]
fn empty_batch_evaluates_to_empty_arrays() {
    let batch = RecordBatch::new_empty(test_batch().schema());
    let out = evaluate(&parse("lower(name) = 'a' and id / 0 > 1"), &batch, &ctx()).unwrap();
    assert_eq!(out.len(), 0);
    assert_eq!(out.data_type(), &DataType::Boolean);
}

#[test]
fn results_have_one_value_per_row() {
    let batch = test_batch();
    let out = evaluate(&parse("1"), &batch, &ctx()).unwrap();
    assert_eq!(out.len(), batch.num_rows());
    let expected: ArrayRef = Arc::new(BooleanArray::from(vec![true; 4]));
    assert_eq!(eval("1 = 1").as_ref(), expected.as_ref());
}
