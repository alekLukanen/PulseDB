use std::io::Cursor;

use arrow::datatypes::SchemaRef;
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::StreamWriter;
use arrow::record_batch::RecordBatch;

/// End-of-stream marker written at the end of an Arrow IPC stream.
const EOS: [u8; 8] = [0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0];

#[derive(Debug, thiserror::Error)]
pub enum ArrowIpcError {
    #[error("arrow error: {0}")]
    Arrow(#[from] arrow::error::ArrowError),
    #[error("ipc stream contains no record batch")]
    MissingBatch,
    #[error("ipc stream is truncated or has unexpected trailing data")]
    InvalidStreamEnd,
}

/// Encode a record batch as Arrow IPC stream bytes.
pub fn encode_batch(batch: &RecordBatch) -> Result<Vec<u8>, ArrowIpcError> {
    let mut writer = StreamWriter::try_new(Vec::new(), &batch.schema())?;
    writer.write(batch)?;
    Ok(writer.into_inner()?)
}

/// Decode Arrow IPC stream bytes holding exactly one record batch.
pub fn decode_batch(bytes: &[u8]) -> Result<RecordBatch, ArrowIpcError> {
    let mut reader = StreamReader::try_new(Cursor::new(bytes), None)?;
    let batch = match reader.next() {
        None => return Err(ArrowIpcError::MissingBatch),
        Some(res) => res?,
    };
    check_eos(bytes, reader.get_ref().position())?;
    Ok(batch)
}

/// Encode a schema as Arrow IPC stream bytes (a stream with no batches).
pub fn encode_schema(schema: &SchemaRef) -> Result<Vec<u8>, ArrowIpcError> {
    let mut writer = StreamWriter::try_new(Vec::new(), schema)?;
    writer.finish()?;
    Ok(writer.into_inner()?)
}

/// Decode Arrow IPC stream bytes holding only a schema.
pub fn decode_schema(bytes: &[u8]) -> Result<SchemaRef, ArrowIpcError> {
    let reader = StreamReader::try_new(Cursor::new(bytes), None)?;
    check_eos(bytes, reader.get_ref().position())?;
    Ok(reader.schema())
}

/// Require that exactly the end-of-stream marker follows the consumed bytes.
fn check_eos(bytes: &[u8], pos: u64) -> Result<(), ArrowIpcError> {
    let rest = usize::try_from(pos)
        .ok()
        .and_then(|p| bytes.get(p..))
        .ok_or(ArrowIpcError::InvalidStreamEnd)?;
    if rest == EOS {
        Ok(())
    } else {
        Err(ArrowIpcError::InvalidStreamEnd)
    }
}
