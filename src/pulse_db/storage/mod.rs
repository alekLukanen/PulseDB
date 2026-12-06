pub mod hidden;
mod table_storage;

pub use table_storage::{table_dir, StorageError, TableStorage, TABLES_DIR};

#[cfg(test)]
mod test_table_storage;
