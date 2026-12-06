//! The `read_files('<path or glob>')` table function (see `docs/ARCHITECTURE.md` §10.2).
//!
//! [`ReadFiles`] resolves [`SourceRef::TableFunction`] named `read_files`. Its one argument is a
//! string literal: a file path or a glob pattern, resolved against the process's working
//! directory when relative. The format of each matched file is chosen by its extension:
//!
//! - `.parquet`: Parquet; the schema is the file's Arrow schema.
//! - `.json`: a JSON array of objects; the schema is inferred from the objects.
//! - `.jsonl` / `.ndjson`: one JSON object per line; the schema is inferred from the lines.
//!
//! The files of one call are merged into one schema (fields in order of first appearance; JSON
//! inference lists each object's keys by name). A field missing from some files is nullable and
//! null there; a field whose type is `null` in some files takes its type from the others, and
//! `int64` widens to `float64`. Any other type difference is a
//! [`ReadFilesError::IncompatibleSchemas`]. A pattern that matches no files is a
//! [`ReadFilesError::NoFiles`].
//!
//! Matched files are listed and their schemas inferred when the query starts; each file is then
//! read in full, one file at a time, when its batches are needed.

use std::collections::VecDeque;
use std::fs::File;
use std::io::{BufRead, BufReader, Cursor};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::{new_null_array, ArrayRef, RecordBatch};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::error::ArrowError;
use arrow::json::reader::{infer_json_schema, ReaderBuilder};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::errors::ParquetError;
use sqlparser::ast::{Expr, Value};
use thiserror::Error;
use tokio::task::JoinHandle;

use super::planner::{BatchSource, BoxFuture, PlanError, SourceRef, SourceResolver};

/// The table function's name.
pub const READ_FILES: &str = "read_files";

/// Rows per batch read from JSON files.
const JSON_BATCH_ROWS: usize = 1024;

#[derive(Debug, Error)]
pub enum ReadFilesError {
    #[error("read_files expects one string literal argument (a path or glob), got {0}")]
    InvalidArgs(String),
    #[error("read_files: invalid glob pattern '{pattern}': {source}")]
    Pattern {
        pattern: String,
        source: glob::PatternError,
    },
    #[error("read_files: no files match '{0}'")]
    NoFiles(String),
    #[error("read_files: unsupported file extension for {0} (expected .parquet, .json, .jsonl or .ndjson)")]
    UnsupportedFormat(PathBuf),
    #[error("read_files: {path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("read_files: {path}: {source}")]
    Json {
        path: PathBuf,
        source: serde_json::Error,
    },
    #[error("read_files: {0}: expected a JSON array of objects")]
    NotJsonArray(PathBuf),
    #[error("read_files: {path}: {source}")]
    Arrow { path: PathBuf, source: ArrowError },
    #[error("read_files: {path}: {source}")]
    Parquet { path: PathBuf, source: ParquetError },
    #[error("read_files: incompatible schemas: column {column} is {first} in {first_path} but {second} in {second_path}")]
    IncompatibleSchemas {
        column: String,
        first: DataType,
        first_path: PathBuf,
        second: DataType,
        second_path: PathBuf,
    },
    #[error("read_files: reading files failed: {0}")]
    Join(String),
}

impl From<ReadFilesError> for PlanError {
    fn from(err: ReadFilesError) -> Self {
        PlanError::Source(Box::new(err))
    }
}

/// How a file is read, chosen by its extension.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileFormat {
    Parquet,
    /// A JSON array of objects.
    JsonArray,
    /// One JSON object per line.
    JsonLines,
}

impl FileFormat {
    /// The format for `path`'s extension (case-insensitive), if it is one `read_files` reads.
    pub fn for_path(path: &Path) -> Option<Self> {
        let ext = path.extension()?.to_str()?.to_ascii_lowercase();
        match ext.as_str() {
            "parquet" => Some(Self::Parquet),
            "json" => Some(Self::JsonArray),
            "jsonl" | "ndjson" => Some(Self::JsonLines),
            _ => None,
        }
    }
}

/// Opens `read_files(...)` sources. Relative paths resolve against the base directory: the
/// process's working directory unless set with [`ReadFiles::with_base_dir`].
#[derive(Debug, Clone, Default)]
pub struct ReadFiles {
    base_dir: Option<PathBuf>,
}

impl ReadFiles {
    pub fn new() -> Self {
        Self::default()
    }

    /// Resolves relative paths against `dir` instead of the working directory.
    pub fn with_base_dir(dir: impl Into<PathBuf>) -> Self {
        Self {
            base_dir: Some(dir.into()),
        }
    }

    /// Lists the files matching `pattern` and infers their merged schema. Blocking.
    pub fn open(&self, pattern: &str) -> Result<FilesSource, ReadFilesError> {
        let files = self.list_files(pattern)?;
        let mut schemas = Vec::with_capacity(files.len());
        for file in &files {
            schemas.push((file.path.clone(), file_schema(file)?));
        }
        let schema = Arc::new(merge_schemas(&schemas)?);
        Ok(FilesSource {
            schema,
            files: files.into(),
            pending: VecDeque::new(),
            in_flight: None,
        })
    }

    /// The files matching `pattern`, sorted by path. Directories are skipped.
    fn list_files(&self, pattern: &str) -> Result<Vec<SourceFile>, ReadFilesError> {
        let full = if Path::new(pattern).is_absolute() {
            pattern.to_string()
        } else {
            let base = match &self.base_dir {
                Some(dir) => dir.clone(),
                None => std::env::current_dir().map_err(|source| ReadFilesError::Io {
                    path: PathBuf::from("."),
                    source,
                })?,
            };
            let base = glob::Pattern::escape(&base.to_string_lossy());
            format!("{}/{pattern}", base.trim_end_matches('/'))
        };
        let paths = glob::glob(&full).map_err(|source| ReadFilesError::Pattern {
            pattern: pattern.to_string(),
            source,
        })?;
        let mut files = Vec::new();
        for entry in paths {
            let path = entry.map_err(|e| ReadFilesError::Io {
                path: e.path().to_path_buf(),
                source: e.into(),
            })?;
            if !path.is_file() {
                continue;
            }
            let format = FileFormat::for_path(&path)
                .ok_or(ReadFilesError::UnsupportedFormat(path.clone()))?;
            files.push(SourceFile { path, format });
        }
        if files.is_empty() {
            return Err(ReadFilesError::NoFiles(pattern.to_string()));
        }
        files.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(files)
    }
}

impl SourceResolver for ReadFiles {
    fn resolve<'a>(
        &'a self,
        source: &'a SourceRef,
    ) -> BoxFuture<'a, Result<Box<dyn BatchSource>, PlanError>> {
        Box::pin(async move {
            let pattern = match source {
                SourceRef::TableFunction { name, args } if name == READ_FILES => pattern_arg(args)?,
                other => return Err(PlanError::UnknownSource(other.to_string())),
            };
            let this = self.clone();
            let source = tokio::task::spawn_blocking(move || this.open(&pattern))
                .await
                .map_err(|e| ReadFilesError::Join(e.to_string()))??;
            Ok(Box::new(source) as Box<dyn BatchSource>)
        })
    }
}

/// The path or glob given to `read_files`: exactly one string literal.
fn pattern_arg(args: &[Expr]) -> Result<String, ReadFilesError> {
    if let [Expr::Value(value)] = args {
        if let Value::SingleQuotedString(s) = &value.value {
            return Ok(s.clone());
        }
    }
    let args = args
        .iter()
        .map(|a| a.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    Err(ReadFilesError::InvalidArgs(format!("({args})")))
}

#[derive(Debug, Clone)]
struct SourceFile {
    path: PathBuf,
    format: FileFormat,
}

fn open_file(path: &Path) -> Result<File, ReadFilesError> {
    File::open(path).map_err(|source| ReadFilesError::Io {
        path: path.to_path_buf(),
        source,
    })
}

fn arrow_err(path: &Path) -> impl FnOnce(ArrowError) -> ReadFilesError + '_ {
    move |source| ReadFilesError::Arrow {
        path: path.to_path_buf(),
        source,
    }
}

fn parquet_err(path: &Path) -> impl FnOnce(ParquetError) -> ReadFilesError + '_ {
    move |source| ReadFilesError::Parquet {
        path: path.to_path_buf(),
        source,
    }
}

/// The objects of a `.json` file, which must hold an array of objects, as newline-delimited
/// JSON (one compact object per line).
fn json_array_lines(path: &Path) -> Result<Vec<u8>, ReadFilesError> {
    let reader = BufReader::new(open_file(path)?);
    let value: serde_json::Value =
        serde_json::from_reader(reader).map_err(|source| ReadFilesError::Json {
            path: path.to_path_buf(),
            source,
        })?;
    let serde_json::Value::Array(rows) = value else {
        return Err(ReadFilesError::NotJsonArray(path.to_path_buf()));
    };
    let mut lines = Vec::new();
    for row in &rows {
        if !row.is_object() {
            return Err(ReadFilesError::NotJsonArray(path.to_path_buf()));
        }
        serde_json::to_writer(&mut lines, row).map_err(|source| ReadFilesError::Json {
            path: path.to_path_buf(),
            source,
        })?;
        lines.push(b'\n');
    }
    Ok(lines)
}

/// Opens the newline-delimited JSON of `file` (a `.json` array is converted first).
fn json_lines(file: &SourceFile) -> Result<Box<dyn BufRead + Send>, ReadFilesError> {
    Ok(match file.format {
        FileFormat::JsonArray => Box::new(Cursor::new(json_array_lines(&file.path)?)),
        _ => Box::new(BufReader::new(open_file(&file.path)?)),
    })
}

/// The schema of one file (inferred for JSON).
fn file_schema(file: &SourceFile) -> Result<Schema, ReadFilesError> {
    let path = file.path.as_path();
    match file.format {
        FileFormat::Parquet => {
            let builder = ParquetRecordBatchReaderBuilder::try_new(open_file(path)?)
                .map_err(parquet_err(path))?;
            Ok(builder.schema().as_ref().clone())
        }
        FileFormat::JsonArray | FileFormat::JsonLines => {
            let (schema, _) =
                infer_json_schema(json_lines(file)?, None).map_err(arrow_err(path))?;
            Ok(schema)
        }
    }
}

/// The type a column has when one file says `a` and another `b`, if they are compatible.
fn merge_types(a: &DataType, b: &DataType) -> Option<DataType> {
    match (a, b) {
        _ if a == b => Some(a.clone()),
        (DataType::Null, other) | (other, DataType::Null) => Some(other.clone()),
        (DataType::Int64, DataType::Float64) | (DataType::Float64, DataType::Int64) => {
            Some(DataType::Float64)
        }
        _ => None,
    }
}

/// Merges the schemas of the files of one call (see the module docs).
fn merge_schemas(schemas: &[(PathBuf, Schema)]) -> Result<Schema, ReadFilesError> {
    // (name, type, nullable, the file the type came from, number of files with the column)
    let mut merged: Vec<(String, DataType, bool, PathBuf, usize)> = Vec::new();
    for (path, schema) in schemas {
        for field in schema.fields() {
            match merged.iter_mut().find(|m| m.0 == *field.name()) {
                Some(m) => {
                    let data_type = merge_types(&m.1, field.data_type()).ok_or_else(|| {
                        ReadFilesError::IncompatibleSchemas {
                            column: field.name().clone(),
                            first: m.1.clone(),
                            first_path: m.3.clone(),
                            second: field.data_type().clone(),
                            second_path: path.clone(),
                        }
                    })?;
                    if data_type != m.1 {
                        m.3 = path.clone();
                    }
                    m.1 = data_type;
                    m.2 |= field.is_nullable();
                    m.4 += 1;
                }
                None => merged.push((
                    field.name().clone(),
                    field.data_type().clone(),
                    field.is_nullable(),
                    path.clone(),
                    1,
                )),
            }
        }
    }
    let fields: Vec<Field> = merged
        .into_iter()
        .map(|(name, data_type, nullable, _, count)| {
            let nullable = nullable || count < schemas.len() || data_type == DataType::Null;
            Field::new(name, data_type, nullable)
        })
        .collect();
    Ok(Schema::new(fields))
}

/// Reads all batches of `file` with the merged `schema`. Blocking.
fn read_file(file: &SourceFile, schema: &SchemaRef) -> Result<Vec<RecordBatch>, ReadFilesError> {
    let path = file.path.as_path();
    match file.format {
        FileFormat::Parquet => {
            let reader = ParquetRecordBatchReaderBuilder::try_new(open_file(path)?)
                .map_err(parquet_err(path))?
                .build()
                .map_err(parquet_err(path))?;
            let mut batches = Vec::new();
            for batch in reader {
                let batch = batch.map_err(arrow_err(path))?;
                batches.push(align(&batch, schema).map_err(arrow_err(path))?);
            }
            Ok(batches)
        }
        FileFormat::JsonArray | FileFormat::JsonLines => {
            let reader = ReaderBuilder::new(schema.clone())
                .with_batch_size(JSON_BATCH_ROWS)
                .build(json_lines(file)?)
                .map_err(arrow_err(path))?;
            reader
                .collect::<Result<Vec<_>, _>>()
                .map_err(arrow_err(path))
        }
    }
}

/// `batch` with the columns of `schema`, by name: cast where the merged type differs, null
/// where the file lacks the column.
fn align(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch, ArrowError> {
    let columns = schema
        .fields()
        .iter()
        .map(|field| match batch.column_by_name(field.name()) {
            Some(column) if column.data_type() == field.data_type() => Ok(column.clone()),
            Some(column) => cast(column, field.data_type()),
            None => Ok(new_null_array(field.data_type(), batch.num_rows())),
        })
        .collect::<Result<Vec<ArrayRef>, _>>()?;
    RecordBatch::try_new(schema.clone(), columns)
}

type FileRead = JoinHandle<Result<Vec<RecordBatch>, ReadFilesError>>;

/// The files matched by one `read_files(...)` call, read one file at a time.
pub struct FilesSource {
    schema: SchemaRef,
    /// Files not read yet, in path order.
    files: VecDeque<SourceFile>,
    /// Batches of the last file read, not yet returned.
    pending: VecDeque<RecordBatch>,
    /// The file being read; kept across a cancelled [`BatchSource::next_batch`] so no batch is
    /// lost.
    in_flight: Option<FileRead>,
}

impl FilesSource {
    /// The paths of the files not read yet.
    pub fn remaining_files(&self) -> Vec<PathBuf> {
        self.files.iter().map(|f| f.path.clone()).collect()
    }
}

impl BatchSource for FilesSource {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn next_batch(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>, PlanError>> {
        Box::pin(async move {
            loop {
                if let Some(batch) = self.pending.pop_front() {
                    return Ok(Some(batch));
                }
                if self.in_flight.is_none() {
                    let Some(file) = self.files.pop_front() else {
                        return Ok(None);
                    };
                    let schema = self.schema.clone();
                    self.in_flight = Some(tokio::task::spawn_blocking(move || {
                        read_file(&file, &schema)
                    }));
                }
                let handle = self.in_flight.as_mut().expect("a file read is in flight");
                let result = handle.await;
                self.in_flight = None;
                let batches = result.map_err(|e| ReadFilesError::Join(e.to_string()))??;
                self.pending.extend(batches);
            }
        })
    }
}
