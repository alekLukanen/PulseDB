use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use arrow::array::{AsArray, Int64Array, StringArray};
use arrow::datatypes::{
    DataType, Field, Int64Type, Schema, SchemaRef, TimestampMicrosecondType, UInt64Type,
};
use arrow::record_batch::RecordBatch;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::executor::{SqlEngine, SqlError, SqlOutput};
use super::planner::{BatchSource, PlanError, SourceRef, SourceResolver};
use super::table_source::*;
use crate::pkg::test_utils::TestContext;
use crate::pulse_db::catalog::{Catalog, Clock};
use crate::pulse_db::exchange::{ExchangeRegistry, DEFAULT_SUBSCRIBER_BUFFER_BATCHES};
use crate::pulse_db::scheduler::registry::WorkerRegistry;
use crate::pulse_db::scheduler::task_scheduler::{SchedulerConfig, TaskScheduler};
use crate::pulse_db::storage::{hidden, StorageError, TableStorage};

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

/// Returns 1s, 2s, 3s, ... (in microseconds) on successive calls, so commit `n` of a fresh
/// catalog gets `commit_ts` = `n` seconds.
#[derive(Default)]
struct SecondsClock(AtomicI64);

impl Clock for SecondsClock {
    fn now_micros(&self) -> i64 {
        (self.0.fetch_add(1, Ordering::SeqCst) + 1) * SECOND
    }
}

const SECOND: i64 = 1_000_000;

impl Fixture {
    fn new() -> Self {
        let ctx = TestContext::new();
        let catalog = Arc::new(Catalog::load(ctx.temp_dir()).unwrap());
        Self::with_catalog(ctx, catalog)
    }

    /// A fixture whose commits get `commit_ts` 1s, 2s, 3s, ...
    fn with_seconds_clock() -> Self {
        let ctx = TestContext::new();
        let catalog = Arc::new(
            Catalog::load_with_clock(ctx.temp_dir(), Arc::new(SecondsClock::default())).unwrap(),
        );
        Self::with_catalog(ctx, catalog)
    }

    fn with_catalog(ctx: TestContext, catalog: Arc<Catalog>) -> Self {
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
    assert_eq!(source.schema(), hidden::with_hidden_fields(&schema()));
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

fn u64s(batches: &[RecordBatch], column: usize) -> Vec<u64> {
    batches
        .iter()
        .flat_map(|b| {
            b.column(column)
                .as_primitive::<UInt64Type>()
                .values()
                .to_vec()
        })
        .collect()
}

fn timestamps(batches: &[RecordBatch], column: usize) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|b| {
            b.column(column)
                .as_primitive::<TimestampMicrosecondType>()
                .values()
                .to_vec()
        })
        .collect()
}

/// Deletes the files of commit `seq` of `table`, so reading that commit fails.
async fn delete_commit_files(fx: &Fixture, table: &str, seq: u64) {
    let commit = fx
        .storage
        .catalog()
        .table(table)
        .unwrap()
        .unwrap()
        .commits
        .into_iter()
        .find(|c| c.commit_seq == seq)
        .unwrap();
    for file in commit.files {
        std::fs::remove_file(fx._ctx.temp_dir().join(file)).unwrap();
    }
}

#[tokio::test]
async fn select_star_omits_hidden_columns_which_can_be_selected_by_name() {
    let fx = Fixture::with_seconds_clock();
    fx.table("t", true, &[&[1, 2], &[3], &[4, 5]]).await;

    let (out, res) = fx.run("select * from t;").await;
    res.unwrap();
    let (out_schema, batches) = result(&out);
    assert_eq!(out_schema, schema());
    assert!(batches.iter().all(|b| b.schema() == schema()));

    let (out, res) = fx
        .run("select id, __commit_seq, t.__COMMIT_TS as ts from t;")
        .await;
    res.unwrap();
    let (out_schema, batches) = result(&out);
    let columns: Vec<&str> = out_schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    assert_eq!(columns, vec!["id", "__commit_seq", "ts"]);
    // In the output they are ordinary columns.
    assert!(out_schema.fields().iter().all(|f| !hidden::is_hidden(f)));
    assert_eq!(out_schema.field(1).data_type(), &DataType::UInt64);
    assert_eq!(ids(&batches, 0), vec![1, 2, 3, 4, 5]);
    assert_eq!(u64s(&batches, 1), vec![1, 1, 2, 3, 3]);
    let commit_ts: Vec<i64> = fx
        .storage
        .catalog()
        .table("t")
        .unwrap()
        .unwrap()
        .commits
        .iter()
        .map(|c| c.commit_ts)
        .collect();
    assert_eq!(commit_ts, vec![SECOND, 2 * SECOND, 3 * SECOND]);
    assert_eq!(
        timestamps(&batches, 2),
        vec![SECOND, SECOND, 2 * SECOND, 3 * SECOND, 3 * SECOND]
    );

    // `t.*` leaves them out too.
    let (out, res) = fx.run("select t.*, __commit_seq from t limit 1;").await;
    res.unwrap();
    let (out_schema, _) = result(&out);
    let columns: Vec<&str> = out_schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    assert_eq!(columns, vec!["id", "name", "__commit_seq"]);
}

#[tokio::test]
async fn pruning_predicates_skip_the_excluded_commits() {
    let fx = Fixture::with_seconds_clock();
    fx.table("t", true, &[&[1], &[2, 3], &[4], &[5]]).await;
    let sources = TableSources::new(fx.storage.clone());
    let ctx = super::expr::EvalContext::new(10 * SECOND).with_query_start(3 * SECOND);
    let remaining = |sql: &str| {
        let filter = super::test_expr::parse(sql);
        sources
            .open_pruned("t", Some(&filter), &ctx)
            .unwrap()
            .remaining_commits()
    };

    assert_eq!(remaining("__commit_seq > 2"), vec![3, 4]);
    assert_eq!(remaining("2 >= __commit_seq"), vec![1, 2]);
    assert_eq!(remaining("t.__commit_seq = 3"), vec![3]);
    assert_eq!(remaining("__commit_seq <> 3"), vec![1, 2, 4]);
    assert_eq!(
        remaining("__commit_seq >= 2 and (id > 0 and __commit_seq < 4)"),
        vec![2, 3]
    );
    assert_eq!(remaining("__commit_ts > query_start_ts()"), vec![4]);
    assert_eq!(
        remaining("__commit_ts >= '1970-01-01T00:00:02Z'"),
        vec![2, 3, 4]
    );
    assert_eq!(
        remaining("__commit_ts > now() - interval '9 seconds'"),
        vec![2, 3, 4]
    );
    assert_eq!(remaining("__commit_ts <= now()"), vec![1, 2, 3, 4]);
    assert_eq!(remaining("__commit_seq > 10"), Vec::<u64>::new());
    assert_eq!(remaining("__commit_seq = null"), Vec::<u64>::new());
    // Predicates that are not prunable keep every commit.
    assert_eq!(remaining("id > 3"), vec![1, 2, 3, 4]);
    assert_eq!(remaining("__commit_seq = 1 or id = 4"), vec![1, 2, 3, 4]);
    assert_eq!(remaining("__commit_seq + 0 > 2"), vec![1, 2, 3, 4]);
    assert_eq!(remaining("not __commit_seq > 2"), vec![1, 2, 3, 4]);
    // Without a filter nothing is pruned.
    assert_eq!(
        sources
            .open_pruned("t", None, &ctx)
            .unwrap()
            .remaining_commits(),
        vec![1, 2, 3, 4]
    );

    // A pruned commit's files are never read: with commit 1's files gone, a query that
    // prunes it still succeeds, while one that does not fails.
    delete_commit_files(&fx, "t", 1).await;
    let (out, res) = fx
        .run("select id, __commit_seq from t where __commit_seq > 1 and id <> 3;")
        .await;
    res.unwrap();
    let (_, batches) = result(&out);
    assert_eq!(ids(&batches, 0), vec![2, 4, 5]);
    assert_eq!(u64s(&batches, 1), vec![2, 3, 4]);

    let (_, res) = fx
        .run("select id from t where __commit_ts >= '1970-01-01T00:00:02Z';")
        .await;
    res.unwrap();

    let (_, res) = fx.run("select id from t where id > 1;").await;
    assert!(
        matches!(res, Err(SqlError::Plan(PlanError::Source(_)))),
        "{res:?}"
    );
}

#[tokio::test]
async fn non_prunable_predicates_on_hidden_columns_filter_rows() {
    let fx = Fixture::with_seconds_clock();
    fx.table("t", true, &[&[1, 2], &[3], &[4, 5]]).await;

    for (sql, expected) in [
        (
            "select id from t where __commit_seq = 1 or id = 4;",
            vec![1, 2, 4],
        ),
        ("select id from t where __commit_seq + 1 = 3;", vec![3]),
        ("select id from t where not __commit_seq > 1;", vec![1, 2]),
        (
            "select id from t where __commit_ts = '1970-01-01T00:00:03Z' and id > 4;",
            vec![5],
        ),
        (
            "select id from t where __commit_seq >= 2 and __commit_seq * 2 < 6;",
            vec![3],
        ),
    ] {
        let (out, res) = fx.run(sql).await;
        res.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(ids(&result(&out).1, 0), expected, "{sql}");
    }
}

#[tokio::test]
async fn query_start_ts_filters_out_commits_from_before_the_query() {
    let fx = Fixture::new();
    fx.table("t", true, &[&[1], &[2]]).await;

    // Every commit was made before the query started.
    let (out, res) = fx
        .run("select id from t where __commit_ts > query_start_ts();")
        .await;
    res.unwrap();
    assert!(result(&out).1.is_empty());
    let (out, res) = fx
        .run("select id from t where __commit_ts <= query_start_ts();")
        .await;
    res.unwrap();
    assert_eq!(ids(&result(&out).1, 0), vec![1, 2]);
}

#[tokio::test]
async fn tables_cannot_use_hidden_column_names() {
    let fx = Fixture::new();
    for name in ["__commit_seq", "__COMMIT_TS"] {
        let schema = Arc::new(Schema::new(vec![Field::new(name, DataType::Int64, false)]));
        let err = fx.storage.create_table("t", schema, true).unwrap_err();
        assert!(
            matches!(err, StorageError::ReservedColumnName(_)),
            "{err:?}"
        );
    }
}
