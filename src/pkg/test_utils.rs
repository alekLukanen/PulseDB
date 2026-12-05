use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, StringArray, TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow::record_batch::RecordBatch;

/// Test context owning a unique temp directory that is removed on drop.
pub struct TestContext {
    dir: PathBuf,
}

impl TestContext {
    pub fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("pulse-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir)
            .unwrap_or_else(|e| panic!("failed to create test dir {}: {e}", dir.display()));
        Self { dir }
    }

    pub fn temp_dir(&self) -> &Path {
        &self.dir
    }
}

impl Default for TestContext {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for TestContext {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Schema with five nullable columns of different types.
pub fn test_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("value", DataType::Float64, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("flag", DataType::Boolean, true),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
    ]))
}

/// Small batch matching `test_schema()` where every column contains a null.
pub fn test_batch() -> RecordBatch {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(4)])),
        Arc::new(Float64Array::from(vec![
            Some(1.5),
            Some(2.5),
            None,
            Some(4.5),
        ])),
        Arc::new(StringArray::from(vec![
            Some("a"),
            Some("b"),
            Some("c"),
            None,
        ])),
        Arc::new(BooleanArray::from(vec![
            None,
            Some(true),
            Some(false),
            Some(true),
        ])),
        Arc::new(
            TimestampMicrosecondArray::from(vec![Some(1_000), None, Some(3_000), Some(4_000)])
                .with_timezone("UTC"),
        ),
    ];
    RecordBatch::try_new(test_schema(), columns).expect("valid test batch")
}

/// Single non-null Int64 column batch.
pub fn int64_batch(name: &str, values: &[i64]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new(name, DataType::Int64, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values.to_vec()))])
        .expect("valid int64 batch")
}

/// Find a currently free local TCP port.
pub fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind free port");
    listener.local_addr().expect("local addr").port()
}
