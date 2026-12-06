//! Hidden virtual columns of tables (see `docs/ARCHITECTURE.md` §4.3).
//!
//! Every table exposes `__commit_seq` (`UInt64`) and `__commit_ts` (UTC microsecond timestamp).
//! They are not stored in Parquet: [`with_commit_columns`] fills them in from a commit's metadata
//! when its rows are read. Their fields carry the [`HIDDEN_METADATA_KEY`] marker so `select *`
//! can leave them out.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, TimestampMicrosecondArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow::error::ArrowError;
use arrow::record_batch::{RecordBatch, RecordBatchOptions};

use crate::pulse_db::catalog::Commit;

/// The commit's `commit_seq`.
pub const COMMIT_SEQ_COLUMN: &str = "__commit_seq";
/// The commit's `commit_ts`.
pub const COMMIT_TS_COLUMN: &str = "__commit_ts";
/// Field metadata key marking a hidden column (value `"true"`).
pub const HIDDEN_METADATA_KEY: &str = "pulse.hidden";

/// Names of the hidden columns, in the order they are appended to a table's schema.
pub const HIDDEN_COLUMNS: [&str; 2] = [COMMIT_SEQ_COLUMN, COMMIT_TS_COLUMN];

/// Whether `field` is a hidden column (left out of `select *`).
pub fn is_hidden(field: &Field) -> bool {
    field
        .metadata()
        .get(HIDDEN_METADATA_KEY)
        .is_some_and(|v| v == "true")
}

/// Whether `name` is the name of a hidden column; such names cannot be used by table columns.
pub fn is_hidden_name(name: &str) -> bool {
    HIDDEN_COLUMNS.iter().any(|h| h.eq_ignore_ascii_case(name))
}

fn hidden_field(name: &str, data_type: DataType) -> Field {
    Field::new(name, data_type, false).with_metadata(HashMap::from([(
        HIDDEN_METADATA_KEY.to_string(),
        "true".to_string(),
    )]))
}

/// The `__commit_seq` field.
pub fn commit_seq_field() -> Field {
    hidden_field(COMMIT_SEQ_COLUMN, DataType::UInt64)
}

/// The `__commit_ts` field.
pub fn commit_ts_field() -> Field {
    hidden_field(
        COMMIT_TS_COLUMN,
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
    )
}

/// `table_schema` followed by the hidden columns.
pub fn with_hidden_fields(table_schema: &SchemaRef) -> SchemaRef {
    let mut fields: Vec<Field> = table_schema
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    fields.push(commit_seq_field());
    fields.push(commit_ts_field());
    Arc::new(Schema::new_with_metadata(
        fields,
        table_schema.metadata().clone(),
    ))
}

/// Appends the hidden columns of `commit` to `batch` (a batch of that commit's rows), giving a
/// batch of `schema` (from [`with_hidden_fields`]).
pub fn with_commit_columns(
    batch: &RecordBatch,
    schema: &SchemaRef,
    commit: &Commit,
) -> Result<RecordBatch, ArrowError> {
    let rows = batch.num_rows();
    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
    columns.push(Arc::new(UInt64Array::from_value(commit.commit_seq, rows)));
    columns.push(Arc::new(
        TimestampMicrosecondArray::from_value(commit.commit_ts, rows).with_timezone("UTC"),
    ));
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(schema.clone(), columns, &options)
}
