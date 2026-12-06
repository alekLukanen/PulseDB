use std::sync::Arc;

use arrow::array::{AsArray, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::executor::{SqlEngine, SqlError, SqlOutput};
use super::planner::{BatchSource, PlanError, SourceRef, SourceResolver};
use super::table_source::*;
use crate::pkg::test_utils::TestContext;
use crate::pulse_db::catalog::Catalog;
use crate::pulse_db::exchange::{ExchangeRegistry, DEFAULT_SUBSCRIBER_BUFFER_BATCHES};
use crate::pulse_db::scheduler::registry::WorkerRegistry;
use crate::pulse_db::scheduler::task_scheduler::{SchedulerConfig, TaskScheduler};
use crate::pulse_db::storage::TableStorage;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]))
}

/// A batch of `schema()` with `name` = `n<id>`.
fn batch(ids: &[i64]) -> RecordBatch {
    let names: Vec<String> = ids.iter().map(|i| format!("n{i}")).collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(names)),
        ],
    )
    .unwrap()
}

struct Fixture {
    _ctx: TestContext,
    storage: Arc<TableStorage>,
    engine: SqlEngine,
}

impl Fixture {
    fn new() -> Self {
        let ctx = TestContext::new();
        let catalog = Arc::new(Catalog::load(ctx.temp_dir()).unwrap());
        let registry = WorkerRegistry::with_catalog(catalog.clone());
        let scheduler = TaskScheduler::new(
            registry,
            catalog.clone(),
            Arc::new(ExchangeRegistry::new(DEFAULT_SUBSCRIBER_BUFFER_BATCHES)),
            SchedulerConfig::default(),
        );
        let storage = Arc::new(TableStorage::new(catalog).unwrap());
        let engine = SqlEngine::new(scheduler, storage.clone());
        Self {
            _ctx: ctx,
            storage,
            engine,
        }
    }

    /// Creates table `name` and commits each of `commits` as one commit.
    async fn table(&self, name: &str, streaming: bool, commits: &[&[i64]]) {
        self.storage
            .create_table(name, schema(), streaming)
            .unwrap();
        for ids in commits {
            self.storage.commit(name, &[batch(ids)]).await.unwrap();
        }
    }

    async fn run(&self, sql: &str) -> (Vec<SqlOutput>, Result<(), SqlError>) {
        let (tx, mut rx) = mpsc::channel(64);
        let res = self
            .engine
            .execute(sql, &tx, &CancellationToken::new())
            .await;
        drop(tx);
        let mut out = Vec::new();
        while let Some(o) = rx.recv().await {
            out.push(o);
        }
        (out, res)
    }
}

/// The schema and the concatenated batches of one `select`'s output.
fn result(out: &[SqlOutput]) -> (SchemaRef, Vec<RecordBatch>) {
    let SqlOutput::Schema(schema) = &out[0] else {
        panic!("expected a schema first, got {out:?}");
    };
    let batches = out[1..]
        .iter()
        .map(|o| match o {
            SqlOutput::Batch(b) => b.clone(),
            other => panic!("expected a batch, got {other:?}"),
        })
        .collect();
    (schema.clone(), batches)
}

fn ids(batches: &[RecordBatch], column: usize) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|b| {
            b.column(column)
                .as_primitive::<Int64Type>()
                .values()
                .to_vec()
        })
        .collect()
}

fn names(batches: &[RecordBatch], column: usize) -> Vec<String> {
    batches
        .iter()
        .flat_map(|b| {
            b.column(column)
                .as_string::<i32>()
                .iter()
                .map(|s| s.unwrap().to_string())
                .collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test]
async fn select_star_returns_every_committed_row_in_commit_order() {
    let fx = Fixture::new();
    fx.table("t", false, &[&[1, 2], &[3], &[4, 5, 6]]).await;

    let (out, res) = fx.run("select * from t;").await;
    res.unwrap();
    let (schema, batches) = result(&out);
    assert_eq!(schema, schema_ref_of(&["id", "name"]));
    assert_eq!(ids(&batches, 0), vec![1, 2, 3, 4, 5, 6]);
    assert_eq!(names(&batches, 1), vec!["n1", "n2", "n3", "n4", "n5", "n6"]);
}

fn schema_ref_of(columns: &[&str]) -> SchemaRef {
    let fields = schema()
        .fields()
        .iter()
        .filter(|f| columns.contains(&f.name().as_str()))
        .cloned()
        .collect::<Vec<_>>();
    Arc::new(Schema::new(fields))
}

#[tokio::test]
async fn select_applies_where_projection_and_limit() {
    let fx = Fixture::new();
    fx.table("t", false, &[&[1, 2, 3], &[4, 5], &[6, 7, 8]])
        .await;

    let (out, res) = fx
        .run("select name, id * 10 as x from t where id > 2 and id <> 5 limit 4;")
        .await;
    res.unwrap();
    let (schema, batches) = result(&out);
    let columns: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(columns, vec!["name", "x"]);
    assert_eq!(names(&batches, 0), vec!["n3", "n4", "n6", "n7"]);
    assert_eq!(ids(&batches, 1), vec![30, 40, 60, 70]);

    let (out, res) = fx.run("select id from t where id > 100;").await;
    res.unwrap();
    let (_, batches) = result(&out);
    assert!(batches.is_empty());
}

#[tokio::test]
async fn select_from_an_empty_table_returns_only_the_schema() {
    let fx = Fixture::new();
    fx.table("t", false, &[]).await;

    let (out, res) = fx.run("select * from t;").await;
    res.unwrap();
    assert_eq!(out, vec![SqlOutput::Schema(schema())]);
}

#[tokio::test]
async fn select_from_an_unknown_table_errors() {
    let fx = Fixture::new();
    fx.table("t", false, &[&[1]]).await;

    let (out, res) = fx.run("select * from nope;").await;
    match res {
        Err(SqlError::Plan(PlanError::UnknownSource(name))) => assert_eq!(name, "nope"),
        other => panic!("expected an unknown source error, got {other:?}"),
    }
    assert!(out.is_empty());

    // A dropped table is unknown too.
    fx.storage.drop_table("t").await.unwrap();
    let (_, res) = fx.run("select * from t;").await;
    assert!(matches!(
        res,
        Err(SqlError::Plan(PlanError::UnknownSource(_)))
    ));
}

#[tokio::test]
async fn commits_after_the_query_started_are_not_returned() {
    let fx = Fixture::new();
    // A streaming table is still read as a snapshot.
    fx.table("t", true, &[&[1, 2], &[3]]).await;

    // Capacity 1: the engine has planned the query (taken the snapshot) once the schema
    // arrives, and then blocks sending the first batch until it is read.
    let (tx, mut rx) = mpsc::channel(1);
    let engine = fx.engine.clone();
    let handle = tokio::spawn(async move {
        engine
            .execute("select id from t;", &tx, &CancellationToken::new())
            .await
    });
    let first = rx.recv().await.unwrap();
    assert!(matches!(first, SqlOutput::Schema(_)));

    fx.storage.commit("t", &[batch(&[4, 5])]).await.unwrap();

    let mut out = vec![first];
    while let Some(o) = rx.recv().await {
        out.push(o);
    }
    handle.await.unwrap().unwrap();
    let (_, batches) = result(&out);
    assert_eq!(ids(&batches, 0), vec![1, 2, 3]);

    // A new query sees the new commit.
    let (out, res) = fx.run("select id from t;").await;
    res.unwrap();
    assert_eq!(ids(&result(&out).1, 0), vec![1, 2, 3, 4, 5]);
}

#[tokio::test]
async fn table_source_reads_one_commit_at_a_time_from_its_snapshot() {
    let fx = Fixture::new();
    fx.table("t", true, &[&[1], &[2, 3]]).await;
    let sources = TableSources::new(fx.storage.clone());

    let mut source = sources.open("t").unwrap();
    assert_eq!(source.schema(), schema());
    assert_eq!(source.remaining_commits(), vec![1, 2]);
    fx.storage.commit("t", &[batch(&[4])]).await.unwrap();

    let b = source.next_batch().await.unwrap().unwrap();
    assert_eq!(ids(&[b], 0), vec![1]);
    // The second commit is not read until its batches are needed.
    assert_eq!(source.remaining_commits(), vec![2]);
    let b = source.next_batch().await.unwrap().unwrap();
    assert_eq!(ids(&[b], 0), vec![2, 3]);
    assert!(source.next_batch().await.unwrap().is_none());
    assert!(source.next_batch().await.unwrap().is_none());
}

#[tokio::test]
async fn table_sources_only_resolve_tables() {
    let fx = Fixture::new();
    fx.table("t", false, &[]).await;
    let sources = TableSources::new(fx.storage.clone());

    let ok = sources
        .resolve(&SourceRef::Table { name: "t".into() })
        .await;
    assert!(ok.is_ok());
    let err = sources
        .resolve(&SourceRef::Deployment { name: "t".into() })
        .await;
    assert!(matches!(err, Err(PlanError::UnknownSource(_))));
}
