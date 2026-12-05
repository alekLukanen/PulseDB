use std::net::TcpListener;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, TimeUnit};

use super::arrow_ipc::*;
use super::test_utils::*;

#[test]
fn batch_round_trip() {
    let bytes = encode_batch(&test_batch()).unwrap();
    let decoded = decode_batch(&bytes).unwrap();
    assert_eq!(decoded, test_batch());
    assert_eq!(decoded.schema(), test_schema());
    for col in decoded.columns() {
        assert!(col.null_count() > 0);
    }
}

#[test]
fn schema_round_trip() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Utf8, true),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
    ]));
    let decoded = decode_schema(&encode_schema(&schema).unwrap()).unwrap();
    assert_eq!(decoded, schema);
    for (a, b) in decoded.fields().iter().zip(schema.fields().iter()) {
        assert_eq!(a.name(), b.name());
        assert_eq!(a.data_type(), b.data_type());
        assert_eq!(a.is_nullable(), b.is_nullable());
    }
}

#[test]
fn decode_batch_rejects_truncated_bytes() {
    let bytes = encode_batch(&test_batch()).unwrap();
    for n in 0..bytes.len() {
        assert!(decode_batch(&bytes[..n]).is_err(), "prefix {n} decoded");
    }
}

#[test]
fn decode_schema_rejects_truncated_bytes() {
    let bytes = encode_schema(&test_schema()).unwrap();
    for n in 0..bytes.len() {
        assert!(decode_schema(&bytes[..n]).is_err(), "prefix {n} decoded");
    }
}

#[test]
fn decode_rejects_corrupt_bytes() {
    let garbage: [&[u8]; 3] = [b"definitely not arrow ipc", &[0xFF; 64], &[0u8; 16]];
    for g in garbage {
        assert!(decode_batch(g).is_err());
        assert!(decode_schema(g).is_err());
    }
    assert!(decode_batch(&[]).is_err());
    let mut bytes = encode_batch(&test_batch()).unwrap();
    for b in &mut bytes[8..40] {
        *b ^= 0x5A;
    }
    assert!(decode_batch(&bytes).is_err());
}

#[test]
fn decode_rejects_wrong_kind_and_trailing_data() {
    let schema_bytes = encode_schema(&test_schema()).unwrap();
    assert!(matches!(
        decode_batch(&schema_bytes),
        Err(ArrowIpcError::MissingBatch)
    ));
    let mut batch_bytes = encode_batch(&test_batch()).unwrap();
    assert!(decode_schema(&batch_bytes).is_err());
    batch_bytes.extend_from_slice(&[1, 2, 3]);
    assert!(decode_batch(&batch_bytes).is_err());
}

#[test]
fn test_context_temp_dir_removed_on_drop() {
    let ctx = TestContext::new();
    let dir = ctx.temp_dir().to_path_buf();
    assert!(dir.is_dir());
    std::fs::write(dir.join("f.txt"), b"x").unwrap();
    drop(ctx);
    assert!(!dir.exists());
}

#[test]
fn free_port_returns_bindable_port() {
    let port = free_port();
    assert_ne!(port, 0);
    assert!(TcpListener::bind(("127.0.0.1", port)).is_ok());
}
