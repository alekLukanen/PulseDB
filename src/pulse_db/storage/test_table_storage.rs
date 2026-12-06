use std::sync::Arc;
use std::time::Duration;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;

use super::*;
use crate::pkg::test_utils::*;
use crate::pulse_db::catalog::Catalog;

fn new_storage(ctx: &TestContext) -> TableStorage {
    let catalog = Arc::new(Catalog::load(ctx.temp_dir()).expect("load catalog"));
    TableStorage::new(catalog).expect("create storage")
}

fn int_schema() -> SchemaRef {
    int64_batch("v", &[]).schema()
}

fn int_values(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("int64 column")
                .values()
                .to_vec()
        })
        .collect()
}

fn files_under(ctx: &TestContext, table: &str) -> Vec<std::path::PathBuf> {
    match std::fs::read_dir(ctx.temp_dir().join(TABLES_DIR).join(table)) {
        Ok(entries) => entries.map(|e| e.expect("dir entry").path()).collect(),
        Err(_) => Vec::new(),
    }
}

#[tokio::test]
async fn committed_batches_read_back_identically() {
    let ctx = TestContext::new();
    let storage = new_storage(&ctx);
    storage
        .create_table("t", test_schema(), true)
        .expect("create table");

    let batches = vec![test_batch(), test_batch()];
    let commit = storage.commit("t", &batches).await.expect("commit");
    assert_eq!(commit.commit_seq, 1);
    assert_eq!(commit.row_count, 8);
    assert_eq!(commit.files.len(), 1);
    assert!(commit.files[0].starts_with("tables/t/"));
    assert!(commit.files[0].ends_with(".parquet"));
    assert!(ctx.temp_dir().join(&commit.files[0]).is_file());

    let read = storage.read_table("t").await.expect("read");
    let expected = arrow::compute::concat_batches(&test_schema(), &batches).expect("concat");
    let actual = arrow::compute::concat_batches(&test_schema(), &read).expect("concat");
    assert_eq!(actual, expected);
    assert_eq!(read[0].schema(), test_schema());

    let table = storage
        .catalog()
        .table("t")
        .expect("table")
        .expect("exists");
    assert_eq!(table.commits, vec![commit]);
}

#[tokio::test]
async fn file_without_catalog_commit_is_never_read() {
    let ctx = TestContext::new();
    let storage = new_storage(&ctx);
    storage
        .create_table("t", int_schema(), true)
        .expect("create table");

    storage
        .commit("t", &[int64_batch("v", &[1, 2])])
        .await
        .expect("commit");
    // Simulate a crash between writing the file and recording the commit.
    let (orphan, rows) = storage
        .write_file("t", &[int64_batch("v", &[99])])
        .await
        .expect("write file");
    assert_eq!(rows, 1);
    assert!(ctx.temp_dir().join(&orphan).is_file());

    let read = storage.read_table("t").await.expect("read");
    assert_eq!(int_values(&read), vec![1, 2]);

    // Survives a reload of the catalog, too.
    let reloaded = new_storage(&ctx);
    let read = reloaded.read_table("t").await.expect("read");
    assert_eq!(int_values(&read), vec![1, 2]);
}

#[tokio::test]
async fn commit_to_missing_table_leaves_no_file() {
    let ctx = TestContext::new();
    let storage = new_storage(&ctx);
    let err = storage
        .commit("missing", &[int64_batch("v", &[1])])
        .await
        .expect_err("missing table");
    assert!(matches!(err, StorageError::TableNotFound(_)), "{err:?}");
    assert!(files_under(&ctx, "missing").is_empty());
}

#[tokio::test]
async fn schema_mismatch_is_rejected() {
    let ctx = TestContext::new();
    let storage = new_storage(&ctx);
    storage
        .create_table("t", int_schema(), true)
        .expect("create table");
    let err = storage
        .commit("t", &[int64_batch("other", &[1])])
        .await
        .expect_err("mismatch");
    assert!(matches!(err, StorageError::SchemaMismatch(_)), "{err:?}");
    assert!(files_under(&ctx, "t").is_empty());
}

#[tokio::test]
async fn invalid_table_names_are_rejected() {
    let ctx = TestContext::new();
    let storage = new_storage(&ctx);
    for name in ["", "../x", "a/b", ".", "a b"] {
        let err = storage
            .create_table(name, int_schema(), true)
            .expect_err("invalid name");
        assert!(matches!(err, StorageError::InvalidTableName(_)), "{err:?}");
    }
}

#[tokio::test]
async fn multiple_commits_read_in_commit_seq_order() {
    let ctx = TestContext::new();
    let storage = new_storage(&ctx);
    storage
        .create_table("t", int_schema(), true)
        .expect("create table");

    let mut commits = Vec::new();
    for i in 0..5i64 {
        let commit = storage
            .commit("t", &[int64_batch("v", &[i * 10, i * 10 + 1])])
            .await
            .expect("commit");
        assert_eq!(commit.commit_seq, i as u64 + 1);
        commits.push(commit);
    }
    for pair in commits.windows(2) {
        assert!(pair[1].commit_ts >= pair[0].commit_ts);
    }

    let read = storage.read_table("t").await.expect("read");
    assert_eq!(
        int_values(&read),
        vec![0, 1, 10, 11, 20, 21, 30, 31, 40, 41]
    );

    // A subset given out of order is still read in commit_seq order.
    let subset = vec![commits[3].clone(), commits[0].clone(), commits[2].clone()];
    let read = storage
        .read_commits(&int_schema(), &subset)
        .await
        .expect("read commits");
    assert_eq!(int_values(&read), vec![0, 1, 20, 21, 30, 31]);
}

#[tokio::test]
async fn commit_notifications_fire() {
    let ctx = TestContext::new();
    let storage = new_storage(&ctx);
    storage
        .create_table("t", int_schema(), true)
        .expect("create table");
    storage
        .commit("t", &[int64_batch("v", &[1])])
        .await
        .expect("commit");

    let mut rx = storage.subscribe("t").expect("subscribe");
    assert_eq!(*rx.borrow_and_update(), 1);

    let storage = Arc::new(storage);
    let writer = storage.clone();
    let handle = tokio::spawn(async move {
        writer
            .commit("t", &[int64_batch("v", &[2])])
            .await
            .expect("commit")
    });
    tokio::time::timeout(Duration::from_secs(5), rx.changed())
        .await
        .expect("notified in time")
        .expect("channel open");
    assert_eq!(*rx.borrow_and_update(), 2);
    handle.await.expect("join");

    // A second subscriber shares the same channel state.
    let rx2 = storage.subscribe("t").expect("subscribe");
    assert_eq!(*rx2.borrow(), 2);

    // Dropping the table closes subscribers' channels.
    storage.drop_table("t").await.expect("drop");
    assert!(rx.changed().await.is_err());

    assert!(matches!(
        storage.subscribe("t"),
        Err(StorageError::TableNotFound(_))
    ));
}

#[tokio::test]
async fn subscribe_to_empty_table_starts_at_zero() {
    let ctx = TestContext::new();
    let storage = new_storage(&ctx);
    storage
        .create_table("t", int_schema(), true)
        .expect("create table");
    let mut rx = storage.subscribe("t").expect("subscribe");
    assert_eq!(*rx.borrow_and_update(), 0);
    storage
        .commit("t", &[int64_batch("v", &[1])])
        .await
        .expect("commit");
    assert!(rx.has_changed().expect("open"));
    assert_eq!(*rx.borrow_and_update(), 1);
}

#[tokio::test]
async fn dropping_a_table_removes_its_files() {
    let ctx = TestContext::new();
    let storage = new_storage(&ctx);
    storage
        .create_table("t", int_schema(), true)
        .expect("create table");
    storage
        .create_table("keep", int_schema(), true)
        .expect("create table");
    for i in 0..3 {
        storage
            .commit("t", &[int64_batch("v", &[i])])
            .await
            .expect("commit");
    }
    storage
        .commit("keep", &[int64_batch("v", &[7])])
        .await
        .expect("commit");
    assert_eq!(files_under(&ctx, "t").len(), 3);

    let dropped = storage.drop_table("t").await.expect("drop");
    assert_eq!(dropped.commits.len(), 3);
    assert!(!ctx.temp_dir().join(TABLES_DIR).join("t").exists());
    assert!(storage.catalog().table("t").expect("lookup").is_none());

    // Other tables are untouched.
    assert_eq!(files_under(&ctx, "keep").len(), 1);
    let read = storage.read_table("keep").await.expect("read");
    assert_eq!(int_values(&read), vec![7]);

    // Deleting files of a table with no directory is fine.
    storage
        .delete_table_files("never_existed")
        .await
        .expect("delete missing dir");
}
