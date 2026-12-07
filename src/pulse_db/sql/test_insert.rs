use std::sync::Arc;

use arrow::array::{Array, AsArray};
use arrow::datatypes::{
    DataType, Field, Float32Type, Int32Type, Int64Type, IntervalUnit, Schema, SchemaRef, TimeUnit,
    TimestampMillisecondType,
};

use super::insert::*;
use super::parser::{parse_statement, Statement};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("msg", DataType::Utf8, true),
        Field::new("score", DataType::Float32, true),
    ]))
}

/// Parses `insert into deploy.d ...` and builds its batch against `schema`.
fn build(schema: &SchemaRef, sql: &str) -> Result<arrow::record_batch::RecordBatch, InsertError> {
    match parse_statement(sql).unwrap() {
        Statement::Insert {
            deployment,
            columns,
            rows,
        } => values_batch(&deployment, schema, columns.as_deref(), &rows),
        other => panic!("expected an insert, got {other:?}"),
    }
}

#[test]
fn positional_values_fill_every_column() {
    let batch = build(
        &schema(),
        "insert into deploy.d values (1, 'a', 1.5), (2, null, 3)",
    )
    .unwrap();
    assert_eq!(batch.schema(), schema());
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(
        batch.column(0).as_primitive::<Int32Type>().values(),
        &[1, 2]
    );
    let msg = batch.column(1).as_string::<i32>();
    assert_eq!(msg.value(0), "a");
    assert!(msg.is_null(1));
    assert_eq!(
        batch.column(2).as_primitive::<Float32Type>().values(),
        &[1.5, 3.0]
    );
}

#[test]
fn column_list_maps_by_name_and_omitted_nullable_columns_are_null() {
    let batch = build(&schema(), "insert into deploy.d (msg, id) values ('x', 7)").unwrap();
    assert_eq!(batch.column(0).as_primitive::<Int32Type>().value(0), 7);
    assert_eq!(batch.column(1).as_string::<i32>().value(0), "x");
    assert!(batch.column(2).is_null(0));
}

#[test]
fn omitted_non_nullable_column_errors() {
    let err = build(&schema(), "insert into deploy.d (msg) values ('x')").unwrap_err();
    assert!(
        matches!(&err, InsertError::MissingColumn(c) if c == "id"),
        "{err}"
    );
}

#[test]
fn null_in_non_nullable_column_errors() {
    let err = build(&schema(), "insert into deploy.d (id) values (1), (null)").unwrap_err();
    assert!(
        matches!(&err, InsertError::NullValue { row: 2, column } if column == "id"),
        "{err}"
    );
}

#[test]
fn unknown_and_duplicate_columns_error() {
    let err = build(&schema(), "insert into deploy.d (id, nope) values (1, 2)").unwrap_err();
    assert!(matches!(err, InsertError::UnknownColumn { .. }), "{err}");
    let err = build(&schema(), "insert into deploy.d (id, ID) values (1, 2)").unwrap_err();
    assert!(matches!(err, InsertError::DuplicateColumn(_)), "{err}");
}

#[test]
fn row_length_must_match() {
    let err = build(&schema(), "insert into deploy.d values (1, 'a')").unwrap_err();
    assert!(
        matches!(
            err,
            InsertError::RowLength {
                row: 1,
                expected: 3,
                actual: 2
            }
        ),
        "{err}"
    );
}

#[test]
fn type_mismatches_error() {
    let err = build(&schema(), "insert into deploy.d (id) values ('one')").unwrap_err();
    assert!(
        matches!(&err, InsertError::TypeMismatch { row: 1, column, .. } if column == "id"),
        "{err}"
    );
    let err = build(&schema(), "insert into deploy.d (id, msg) values (1, 2)").unwrap_err();
    assert!(matches!(err, InsertError::TypeMismatch { .. }), "{err}");
    let err = build(&schema(), "insert into deploy.d (id) values (1.5)").unwrap_err();
    assert!(matches!(err, InsertError::TypeMismatch { .. }), "{err}");
}

#[test]
fn integers_out_of_range_are_invalid() {
    let err = build(
        &schema(),
        "insert into deploy.d (id) values (1), (5000000000)",
    )
    .unwrap_err();
    assert!(
        matches!(err, InsertError::InvalidValue { row: 2, .. }),
        "{err}"
    );
}

#[test]
fn non_literals_error() {
    let err = build(&schema(), "insert into deploy.d (id) values (1 + 1)").unwrap_err();
    assert!(matches!(err, InsertError::NotLiteral { .. }), "{err}");
}

#[test]
fn timestamps_bools_and_intervals_convert() {
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), true),
        Field::new("ok", DataType::Boolean, true),
        Field::new(
            "every",
            DataType::Interval(IntervalUnit::MonthDayNano),
            true,
        ),
        Field::new("n", DataType::Int64, true),
    ]));
    let batch = build(
        &schema,
        "insert into deploy.d values \
         ('1970-01-01T00:00:01Z', true, '1 minute', -3), \
         (2500, false, interval '2 seconds', null)",
    )
    .unwrap();
    assert_eq!(
        batch
            .column(0)
            .as_primitive::<TimestampMillisecondType>()
            .values(),
        &[1000, 2500]
    );
    let ok = batch.column(1).as_boolean();
    assert!(ok.value(0) && !ok.value(1));
    assert_eq!(batch.column(2).null_count(), 0);
    let n = batch.column(3).as_primitive::<Int64Type>();
    assert_eq!(n.value(0), -3);
    assert!(n.is_null(1));

    let err = build(&schema, "insert into deploy.d (ts) values ('not a time')").unwrap_err();
    assert!(matches!(err, InsertError::InvalidValue { .. }), "{err}");
}

fn output(fields: Vec<Field>) -> SchemaRef {
    Arc::new(Schema::new(fields))
}

#[test]
fn mapping_matches_output_columns_by_name_and_fills_nulls() {
    let out = output(vec![
        Field::new("score", DataType::Float32, true),
        Field::new("id", DataType::Int32, false),
    ]);
    let mapping = InsertMapping::new("d", &schema(), None, &out).unwrap();
    assert_eq!(mapping.schema(), &schema());
    let batch = arrow::record_batch::RecordBatch::try_new(
        out,
        vec![
            Arc::new(arrow::array::Float32Array::from(vec![Some(0.5), None])),
            Arc::new(arrow::array::Int32Array::from(vec![1, 2])),
        ],
    )
    .unwrap();
    let mapped = mapping.map(&batch).unwrap();
    assert_eq!(mapped.schema(), schema());
    assert_eq!(
        mapped.column(0).as_primitive::<Int32Type>().values(),
        &[1, 2]
    );
    assert_eq!(mapped.column(1).null_count(), 2);
    assert_eq!(mapped.column(2).as_primitive::<Float32Type>().value(0), 0.5);
}

#[test]
fn mapping_with_a_column_list_is_positional() {
    let out = output(vec![
        Field::new("n", DataType::Int32, false),
        Field::new("text", DataType::Utf8, true),
    ]);
    let columns = vec!["id".to_string(), "msg".to_string()];
    let mapping = InsertMapping::new("d", &schema(), Some(&columns), &out).unwrap();
    let batch = arrow::record_batch::RecordBatch::try_new(
        out,
        vec![
            Arc::new(arrow::array::Int32Array::from(vec![7])),
            Arc::new(arrow::array::StringArray::from(vec!["x"])),
        ],
    )
    .unwrap();
    let mapped = mapping.map(&batch).unwrap();
    assert_eq!(mapped.column(0).as_primitive::<Int32Type>().value(0), 7);
    assert_eq!(mapped.column(1).as_string::<i32>().value(0), "x");
    assert_eq!(mapped.column(2).null_count(), 1);
}

#[test]
fn mapping_rejects_schema_mismatches() {
    let id = || Field::new("id", DataType::Int32, false);
    type Case = (Option<Vec<String>>, Vec<Field>, &'static str);
    let cases: Vec<Case> = vec![
        (
            None,
            vec![id(), Field::new("nope", DataType::Utf8, true)],
            "column nope is not in the input schema of deployment d",
        ),
        (
            None,
            vec![Field::new("id", DataType::Int64, false)],
            "column id of deployment d has type Int32, but the query outputs Int64",
        ),
        (
            None,
            vec![Field::new("msg", DataType::Utf8, true)],
            "column id is not nullable and has no value",
        ),
        (
            Some(vec!["id".into(), "id".into()]),
            vec![id(), Field::new("x", DataType::Int32, false)],
            "column id is listed more than once",
        ),
        (
            Some(vec!["id".into()]),
            vec![id(), Field::new("msg", DataType::Utf8, true)],
            "the query has 2 output column(s), but 1 column(s) are listed",
        ),
    ];
    for (columns, fields, message) in cases {
        let err =
            InsertMapping::new("d", &schema(), columns.as_deref(), &output(fields)).unwrap_err();
        assert_eq!(err.to_string(), message);
    }
}

#[test]
fn mapping_rejects_a_null_in_a_non_nullable_column() {
    let out = output(vec![Field::new("id", DataType::Int32, true)]);
    let mapping = InsertMapping::new("d", &schema(), None, &out).unwrap();
    let batch = arrow::record_batch::RecordBatch::try_new(
        out,
        vec![Arc::new(arrow::array::Int32Array::from(vec![
            Some(1),
            None,
        ]))],
    )
    .unwrap();
    assert!(matches!(mapping.map(&batch), Err(InsertError::Arrow(_))));
}
