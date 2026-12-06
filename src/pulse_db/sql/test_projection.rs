use std::sync::Arc;

use arrow::array::{Array, AsArray, StringArray, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use sqlparser::ast::{SelectItem, SetExpr, Statement};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

use super::expr::{interval_type, timestamp_type, EvalContext, ExprError};
use super::projection::*;
use super::test_expr::parse;
use crate::pkg::test_utils::{test_batch, test_schema};

const MINUTE_MICROS: i64 = 60 * 1_000_000;

fn select_items(sql: &str) -> Vec<SelectItem> {
    let statements = Parser::parse_sql(&GenericDialect {}, sql).unwrap();
    let Statement::Query(query) = &statements[0] else {
        panic!("not a query: {sql}");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("not a select: {sql}");
    };
    select.projection.clone()
}

fn projection(sql: &str, schema: &SchemaRef) -> Result<Projection, ExprError> {
    Projection::new(&select_items(sql), schema)
}

fn ctx() -> EvalContext {
    EvalContext::new(1_000_000)
}

fn names_and_types(schema: &Schema) -> Vec<(String, DataType)> {
    schema
        .fields()
        .iter()
        .map(|f| (f.name().clone(), f.data_type().clone()))
        .collect()
}

#[test]
fn filter_mask_and_batch_drop_false_and_null_rows() {
    let batch = test_batch();
    let predicate = parse("id > 1");
    let mask = filter_mask(&predicate, &batch, &ctx()).unwrap();
    assert_eq!(
        mask.iter().collect::<Vec<_>>(),
        vec![Some(false), None, Some(true), Some(true)]
    );
    let filtered = filter_batch(&predicate, &batch, &ctx()).unwrap();
    assert_eq!(filtered.schema(), batch.schema());
    assert_eq!(
        filtered
            .column(0)
            .as_primitive::<Int64Type>()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(3), Some(4)]
    );
}

#[test]
fn filter_by_null_literal_keeps_nothing() {
    let filtered = filter_batch(&parse("null"), &test_batch(), &ctx()).unwrap();
    assert_eq!(filtered.num_rows(), 0);
}

#[test]
fn filter_requires_a_boolean() {
    let err = filter_batch(&parse("id + 1"), &test_batch(), &ctx()).unwrap_err();
    assert!(matches!(err, ExprError::Type(_)));
}

#[test]
fn filter_uses_now_from_the_context() {
    let now = 1_700_000_000_000_000;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("created_ts", timestamp_type(), false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["old", "new"])),
            Arc::new(
                TimestampMicrosecondArray::from(vec![now - 6 * MINUTE_MICROS, now - MINUTE_MICROS])
                    .with_timezone("UTC"),
            ),
        ],
    )
    .unwrap();
    let predicate = parse("created_ts > now() - interval '5 minutes'");
    let filtered = filter_batch(&predicate, &batch, &EvalContext::new(now)).unwrap();
    let ids: Vec<_> = filtered.column(0).as_string::<i32>().iter().collect();
    assert_eq!(ids, vec![Some("new")]);
    // A later `now` moves the window past both rows.
    let later = filter_batch(
        &predicate,
        &batch,
        &EvalContext::new(now + 10 * MINUTE_MICROS),
    )
    .unwrap();
    assert_eq!(later.num_rows(), 0);
}

#[test]
fn projection_schema_names_types_and_aliases() {
    let p = projection(
        "select id, t.name, value * 2, lower(name) as Lower_Name, \"Quoted\" , \
         now() as at, interval '1 day' as d, id > 1 flag2, cast(id as varchar) from t",
        &Arc::new(Schema::new(
            test_schema()
                .fields()
                .iter()
                .map(|f| f.as_ref().clone())
                .chain([Field::new("Quoted", DataType::Boolean, false)])
                .collect::<Vec<_>>(),
        )),
    )
    .unwrap();
    assert_eq!(
        names_and_types(p.schema()),
        vec![
            ("id".to_string(), DataType::Int64),
            ("name".to_string(), DataType::Utf8),
            ("value * 2".to_string(), DataType::Float64),
            ("lower_name".to_string(), DataType::Utf8),
            ("Quoted".to_string(), DataType::Boolean),
            ("at".to_string(), timestamp_type()),
            ("d".to_string(), interval_type()),
            ("flag2".to_string(), DataType::Boolean),
            ("CAST(id AS VARCHAR)".to_string(), DataType::Utf8),
        ]
    );
    // Column references keep the input field's nullability; computed columns are nullable.
    assert!(!p.schema().field(4).is_nullable());
    assert!(p.schema().field(2).is_nullable());
}

#[test]
fn quoted_alias_keeps_its_case() {
    let p = projection("select id as \"MyId\" from t", &test_schema()).unwrap();
    assert_eq!(p.schema().field(0).name(), "MyId");
}

#[test]
fn wildcard_expands_to_every_input_column() {
    let schema = test_schema();
    let p = projection("select *, id + 1 as next from t", &schema).unwrap();
    let mut expected = names_and_types(&schema);
    expected.push(("next".to_string(), DataType::Int64));
    assert_eq!(names_and_types(p.schema()), expected);

    let q = projection("select t.* from t", &schema).unwrap();
    assert_eq!(q.schema().as_ref(), schema.as_ref());
}

#[test]
fn project_evaluates_into_the_output_schema() {
    let batch = test_batch();
    let p = projection(
        "select id, upper(name) as up, now() as at from t",
        &batch.schema(),
    )
    .unwrap();
    let out = p.project(&batch, &ctx()).unwrap();
    assert_eq!(out.schema(), *p.schema());
    assert_eq!(out.num_rows(), 4);
    assert_eq!(
        out.column(1).as_string::<i32>().iter().collect::<Vec<_>>(),
        vec![Some("A"), Some("B"), Some("C"), None]
    );
    assert_eq!(out.column(2).null_count(), 0);

    let empty = p
        .project(&RecordBatch::new_empty(batch.schema()), &ctx())
        .unwrap();
    assert_eq!(empty.num_rows(), 0);
    assert_eq!(empty.schema(), *p.schema());
}

#[test]
fn projection_errors() {
    let schema = test_schema();
    assert!(matches!(
        projection("select missing from t", &schema).unwrap_err(),
        ExprError::UnknownColumn(_)
    ));
    assert!(matches!(
        projection("select name + 1 from t", &schema).unwrap_err(),
        ExprError::Type(_)
    ));
    assert!(matches!(
        projection("select count(id) from t", &schema).unwrap_err(),
        ExprError::Unsupported(_)
    ));
    assert!(matches!(
        projection("select * exclude (id) from t", &schema).unwrap_err(),
        ExprError::Unsupported(_)
    ));
}

#[test]
fn project_reports_runtime_errors() {
    let batch = test_batch();
    let p = projection("select id / 0 as boom from t", &batch.schema()).unwrap();
    assert!(matches!(
        p.project(&batch, &ctx()).unwrap_err(),
        ExprError::Arrow(_)
    ));
}
