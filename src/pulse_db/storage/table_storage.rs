use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use arrow::datatypes::SchemaRef;
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use opendal::services::Fs;
use opendal::Operator;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::errors::ParquetError;
use parquet::file::properties::WriterProperties;
use thiserror::Error;
use tokio::sync::watch;

use super::hidden;
use crate::pulse_db::catalog::{Catalog, CatalogError, Commit, Table};

/// Directory under `data_dir` holding one sub-directory per table.
pub const TABLES_DIR: &str = "tables";

/// Directory of a table relative to `data_dir`, with a trailing `/` (opendal's dir form).
pub fn table_dir(table: &str) -> String {
    format!("{TABLES_DIR}/{table}/")
}

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("catalog error: {0}")]
    Catalog(#[from] CatalogError),
    #[error("storage I/O error: {0}")]
    Io(#[from] opendal::Error),
    #[error("parquet error: {0}")]
    Parquet(#[from] ParquetError),
    #[error("arrow error: {0}")]
    Arrow(#[from] ArrowError),
    #[error("invalid table name '{0}'")]
    InvalidTableName(String),
    #[error("column name '{0}' is reserved for a hidden column")]
    ReservedColumnName(String),
    #[error("table '{0}' not found")]
    TableNotFound(String),
    #[error("batch schema does not match the schema of table '{0}'")]
    SchemaMismatch(String),
    #[error("could not resolve data_dir: {0}")]
    DataDir(#[from] std::io::Error),
    #[error("storage lock poisoned")]
    LockPoisoned,
}

/// Parquet table storage on opendal's `fs` service rooted at the catalog's `data_dir`.
///
/// A commit writes one Parquet file (`tables/<table>/<uuid>.parquet`) and then records it in the
/// catalog, which assigns `commit_seq` and `commit_ts`. Only commits recorded in the catalog are
/// ever read, so a file written without its catalog entry stays invisible. After a commit is
/// recorded, subscribers of the table are notified.
pub struct TableStorage {
    catalog: Arc<Catalog>,
    op: Operator,
    /// Per-table watch channels holding the last committed `commit_seq` (0 = no commits).
    notifiers: Mutex<HashMap<String, watch::Sender<u64>>>,
}

impl std::fmt::Debug for TableStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableStorage")
            .field("data_dir", &self.catalog.data_dir())
            .finish_non_exhaustive()
    }
}

impl TableStorage {
    /// Storage rooted at `catalog.data_dir()`.
    pub fn new(catalog: Arc<Catalog>) -> Result<Self, StorageError> {
        let root = std::path::absolute(catalog.data_dir())?;
        let op = Operator::new(Fs::default().root(&root.to_string_lossy()))?;
        Ok(Self {
            catalog,
            op,
            notifiers: Mutex::new(HashMap::new()),
        })
    }

    pub fn catalog(&self) -> &Arc<Catalog> {
        &self.catalog
    }

    /// Create an empty table in the catalog.
    pub fn create_table(
        &self,
        name: &str,
        schema: SchemaRef,
        streaming: bool,
    ) -> Result<Table, StorageError> {
        validate_table_name(name)?;
        if let Some(field) = schema
            .fields()
            .iter()
            .find(|f| hidden::is_hidden_name(f.name()))
        {
            return Err(StorageError::ReservedColumnName(field.name().clone()));
        }
        let table = Table::new(name, schema, streaming);
        self.catalog.create_table(table.clone())?;
        Ok(table)
    }

    /// Commit `batches` to `table` as one new Parquet file, then record the commit in the
    /// catalog and notify subscribers. Every batch must have the table's schema. If recording
    /// the commit fails, the file is deleted (best effort) and is never visible to readers.
    pub async fn commit(
        &self,
        table: &str,
        batches: &[RecordBatch],
    ) -> Result<Commit, StorageError> {
        let (path, row_count) = self.write_file(table, batches).await?;
        let commit = match self
            .catalog
            .append_commit(table, vec![path.clone()], row_count)
        {
            Ok(commit) => commit,
            Err(e) => {
                if let Err(del) = self.op.delete(&path).await {
                    tracing::warn!(path, error = %del, "failed to delete uncommitted file");
                }
                return Err(e.into());
            }
        };
        self.notify(table, commit.commit_seq)?;
        Ok(commit)
    }

    /// Write `batches` as a new Parquet file under the table's directory without recording a
    /// commit. Returns the file path (relative to `data_dir`) and its row count.
    pub(crate) async fn write_file(
        &self,
        table: &str,
        batches: &[RecordBatch],
    ) -> Result<(String, u64), StorageError> {
        let schema = self
            .catalog
            .table(table)?
            .ok_or_else(|| StorageError::TableNotFound(table.to_string()))?
            .schema;
        if batches
            .iter()
            .any(|b| b.schema_ref().fields() != schema.fields())
        {
            return Err(StorageError::SchemaMismatch(table.to_string()));
        }

        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, Some(props))?;
        let mut row_count = 0u64;
        for batch in batches {
            writer.write(batch)?;
            row_count += batch.num_rows() as u64;
        }
        let bytes = writer.into_inner()?;

        let path = format!("{}{}.parquet", table_dir(table), uuid::Uuid::new_v4());
        self.op.write(&path, bytes).await?;
        Ok((path, row_count))
    }

    /// Read the batches of `commits` in `commit_seq` order (whatever order they are given in).
    /// Batches are returned with `schema`, the table's schema.
    pub async fn read_commits(
        &self,
        schema: &SchemaRef,
        commits: &[Commit],
    ) -> Result<Vec<RecordBatch>, StorageError> {
        let mut ordered: Vec<&Commit> = commits.iter().collect();
        ordered.sort_by_key(|c| c.commit_seq);

        let mut out = Vec::new();
        for commit in ordered {
            for file in &commit.files {
                let bytes = self.op.read(file).await?.to_bytes();
                let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?.build()?;
                for batch in reader {
                    out.push(batch?.with_schema(schema.clone())?);
                }
            }
        }
        Ok(out)
    }

    /// Like [`read_commits`](Self::read_commits), but each batch also has the hidden columns
    /// (`__commit_seq`, `__commit_ts`) filled in from its commit. Batches are returned with
    /// [`hidden::with_hidden_fields`] of `schema`.
    pub async fn read_commits_with_hidden(
        &self,
        schema: &SchemaRef,
        commits: &[Commit],
    ) -> Result<Vec<RecordBatch>, StorageError> {
        let out_schema = hidden::with_hidden_fields(schema);
        let mut ordered: Vec<&Commit> = commits.iter().collect();
        ordered.sort_by_key(|c| c.commit_seq);

        let mut out = Vec::new();
        for commit in ordered {
            for batch in self
                .read_commits(schema, std::slice::from_ref(commit))
                .await?
            {
                out.push(hidden::with_commit_columns(&batch, &out_schema, commit)?);
            }
        }
        Ok(out)
    }

    /// Snapshot read: the batches of every commit the table has now.
    pub async fn read_table(&self, table: &str) -> Result<Vec<RecordBatch>, StorageError> {
        let table = self
            .catalog
            .table(table)?
            .ok_or_else(|| StorageError::TableNotFound(table.to_string()))?;
        self.read_commits(&table.schema, &table.commits).await
    }

    /// Remove the table from the catalog, then delete its files. Subscribers' channels close.
    pub async fn drop_table(&self, table: &str) -> Result<Table, StorageError> {
        let dropped = self.catalog.drop_table(table)?;
        self.lock_notifiers()?.remove(table);
        self.delete_table_files(table).await?;
        Ok(dropped)
    }

    /// Delete every file under the table's directory.
    pub async fn delete_table_files(&self, table: &str) -> Result<(), StorageError> {
        validate_table_name(table)?;
        self.op
            .delete_with(&table_dir(table))
            .recursive(true)
            .await?;
        Ok(())
    }

    /// Subscribe to new commits on `table`. The receiver holds the last committed `commit_seq`
    /// (0 when the table has no commits) and changes after each commit; it closes when the
    /// table is dropped.
    pub fn subscribe(&self, table: &str) -> Result<watch::Receiver<u64>, StorageError> {
        let mut notifiers = self.lock_notifiers()?;
        if let Some(sender) = notifiers.get(table) {
            return Ok(sender.subscribe());
        }
        let last_seq = self
            .catalog
            .table(table)?
            .ok_or_else(|| StorageError::TableNotFound(table.to_string()))?
            .last_commit()
            .map_or(0, |c| c.commit_seq);
        let (sender, receiver) = watch::channel(last_seq);
        notifiers.insert(table.to_string(), sender);
        Ok(receiver)
    }

    fn notify(&self, table: &str, commit_seq: u64) -> Result<(), StorageError> {
        // With no sender nobody has subscribed yet; a later `subscribe` reads the catalog.
        if let Some(sender) = self.lock_notifiers()?.get(table) {
            sender.send_if_modified(|seq| {
                if commit_seq > *seq {
                    *seq = commit_seq;
                    true
                } else {
                    false
                }
            });
        }
        Ok(())
    }

    fn lock_notifiers(
        &self,
    ) -> Result<MutexGuard<'_, HashMap<String, watch::Sender<u64>>>, StorageError> {
        self.notifiers
            .lock()
            .map_err(|_| StorageError::LockPoisoned)
    }
}

/// Table names become directory names, so they must be a single safe path segment.
fn validate_table_name(name: &str) -> Result<(), StorageError> {
    let valid = !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
    if valid {
        Ok(())
    } else {
        Err(StorageError::InvalidTableName(name.to_string()))
    }
}
