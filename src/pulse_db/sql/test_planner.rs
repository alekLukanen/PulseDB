use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{AsArray, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use sqlparser::ast::{Query, Statement};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

use super::expr::{EvalContext, ExprError};
use super::planner::*;
use crate::pkg::test_utils::{test_batch, test_schema};

fn query(sql: &str) -> Query {
    let mut statements = Parser::parse_sql(&GenericDialect {}, sql).unwrap();
    match statements.remove(0) {
        Statement::Query(query) => *query,
        other => panic!("not a query: {other}"),
    }
}

/// An in-memory source that counts how often it is polled.
struct MemSource {
    schema: SchemaRef,
    batches: VecDeque<RecordBatch>,
    polls: Arc<AtomicUsize>,
}

impl BatchSource for MemSource {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn next_batch(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>, PlanError>> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        let batch = self.batches.pop_front();
        Box::pin(async move { Ok(batch) })
    }
}

/// A provider that serves one in-memory source and records what it was asked for.
struct MemProvider {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    polls: Arc<AtomicUsize>,
    requested: Mutex<Vec<SourceRef>>,
}

impl MemProvider {
    fn new(schema: SchemaRef, batches: Vec<RecordBatch>) -> Arc<Self> {
        Arc::new(Self {
            schema,
            batches,
            polls: Arc::new(AtomicUsize::new(0)),
            requested: Mutex::new(Vec::new()),
        })
    }

    fn polls(&self) -> usize {
        self.polls.load(Ordering::SeqCst)
    }
}

impl SourceResolver for MemProvider {
    fn resolve<'a>(
        &'a self,
        source: &'a SourceRef,
    ) -> BoxFuture<'a, Result<Box<dyn BatchSource>, PlanError>> {
        self.requested.lock().unwrap().push(source.clone());
        let source: Box<dyn BatchSource> = Box::new(MemSource {
            schema: self.schema.clone(),
            batches: self.batches.clone().into(),
            polls: self.polls.clone(),
        });
        Box::pin(async move { Ok(source) })
    }
}

fn ids_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn ids(values: impl IntoIterator<Item = i64>) -> RecordBatch {
    let values: Vec<i64> = values.into_iter().collect();
    RecordBatch::try_new(ids_schema(), vec![Arc::new(Int64Array::from(values))]).unwrap()
}

fn ctx() -> EvalContext {
    EvalContext::new(1_000_000)
}

async fn plan(sql: &str, provider: &Arc<MemProvider>) -> Result<SelectPipeline, PlanError> {
    let registry = SourceRegistry::new()
        .with_tables(provider.clone())
        .with_deployments(provider.clone())
        .with_table_function("batch", provider.clone());
    plan_select(&query(sql), &registry, ctx()).await
}

async fn collect(pipeline: &mut SelectPipeline) -> Vec<RecordBatch> {
    let mut out = Vec::new();
    while let Some(batch) = pipeline.next_batch().await.unwrap() {
        assert_eq!(batch.schema(), *pipeline.schema());
        out.push(batch);
    }
    out
}

fn int_column(batches: &[RecordBatch], index: usize) -> Vec<Option<i64>> {
    batches
        .iter()
        .flat_map(|b| {
            b.column(index)
                .as_primitive::<Int64Type>()
                .iter()
                .collect::<Vec<_>>()
        })
        .collect()
}

fn names(schema: &SchemaRef) -> Vec<String> {
    schema.fields().iter().map(|f| f.name().clone()).collect()
}

#[tokio::test]
async fn wildcard_returns_every_column() {
    let provider = MemProvider::new(test_schema(), vec![test_batch()]);
    let mut pipeline = plan("select * from t", &provider).await.unwrap();
    assert_eq!(
        names(pipeline.schema()),
        ["id", "value", "name", "flag", "ts"]
    );
    let out = collect(&mut pipeline).await;
    assert_eq!(out, vec![test_batch()]);
    assert_eq!(
        *provider.requested.lock().unwrap(),
        vec![SourceRef::Table { name: "t".into() }]
    );
}

#[tokio::test]
async fn projection_with_aliases_and_expressions() {
    let provider = MemProvider::new(test_schema(), vec![test_batch()]);
    let mut pipeline = plan(
        "select id as ident, id * 2, upper(name) as up, t.name from t",
        &provider,
    )
    .await
    .unwrap();
    assert_eq!(names(pipeline.schema()), ["ident", "id * 2", "up", "name"]);
    let out = collect(&mut pipeline).await;
    assert_eq!(int_column(&out, 0), [Some(1), None, Some(3), Some(4)]);
    assert_eq!(int_column(&out, 1), [Some(2), None, Some(6), Some(8)]);
    let up = out[0].column(2).as_string::<i32>();
    assert_eq!(
        up,
        &StringArray::from(vec![Some("A"), Some("B"), Some("C"), None])
    );
}

#[tokio::test]
async fn filter_drops_rows_and_skips_empty_batches() {
    let provider = MemProvider::new(ids_schema(), vec![ids(0..5), ids(5..10), ids(10..15)]);
    let mut pipeline = plan("select id from t where id >= 7 and id < 9", &provider)
        .await
        .unwrap();
    let out = collect(&mut pipeline).await;
    // The first batch filters to nothing and is not returned.
    assert_eq!(out.len(), 1);
    assert_eq!(int_column(&out, 0), [Some(7), Some(8)]);
}

#[tokio::test]
async fn filter_with_alias_qualifier() {
    let provider = MemProvider::new(ids_schema(), vec![ids(0..5)]);
    let mut pipeline = plan("select s.id from deploy.x as s where s.id > 2", &provider)
        .await
        .unwrap();
    assert_eq!(
        int_column(&collect(&mut pipeline).await, 0),
        [Some(3), Some(4)]
    );
    assert_eq!(
        *provider.requested.lock().unwrap(),
        vec![SourceRef::Deployment { name: "x".into() }]
    );
}

#[tokio::test]
async fn limit_across_batch_boundaries() {
    let provider = MemProvider::new(
        ids_schema(),
        vec![ids(0..3), ids(3..6), ids(6..9), ids(9..12)],
    );
    let mut pipeline = plan("select id from t limit 5", &provider).await.unwrap();
    let out = collect(&mut pipeline).await;
    assert_eq!(out.iter().map(|b| b.num_rows()).collect::<Vec<_>>(), [3, 2]);
    assert_eq!(int_column(&out, 0), (0..5).map(Some).collect::<Vec<_>>());
    // Two polls produced the 5 rows; the source is not polled again, even when asked.
    assert_eq!(provider.polls(), 2);
    assert!(pipeline.next_batch().await.unwrap().is_none());
    assert_eq!(provider.polls(), 2);
}

#[tokio::test]
async fn limit_exactly_at_a_boundary_stops_polling() {
    let provider = MemProvider::new(ids_schema(), vec![ids(0..3), ids(3..6)]);
    let mut pipeline = plan("select id from t where id >= 0 limit 3", &provider)
        .await
        .unwrap();
    let out = collect(&mut pipeline).await;
    assert_eq!(int_column(&out, 0), [Some(0), Some(1), Some(2)]);
    assert_eq!(provider.polls(), 1);
}

#[tokio::test]
async fn limit_zero_never_polls() {
    let provider = MemProvider::new(ids_schema(), vec![ids(0..3)]);
    let mut pipeline = plan("select * from t limit 0", &provider).await.unwrap();
    assert!(collect(&mut pipeline).await.is_empty());
    assert_eq!(provider.polls(), 0);
}

#[tokio::test]
async fn limit_counts_filtered_rows() {
    let provider = MemProvider::new(ids_schema(), vec![ids(0..10), ids(10..20)]);
    let mut pipeline = plan("select id from t where id > 7 limit 3", &provider)
        .await
        .unwrap();
    let out = collect(&mut pipeline).await;
    assert_eq!(int_column(&out, 0), [Some(8), Some(9), Some(10)]);
    assert_eq!(provider.polls(), 2);
}

#[tokio::test]
async fn context_fn_is_called_per_batch() {
    let provider = MemProvider::new(ids_schema(), vec![ids(0..2), ids(2..4)]);
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let mut pipeline = plan("select now() as n from t", &provider)
        .await
        .unwrap()
        .with_context_fn(Box::new(move || {
            EvalContext::new(counter.fetch_add(1, Ordering::SeqCst) as i64 + 1)
        }));
    let out = collect(&mut pipeline).await;
    let values: Vec<i64> = out
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_primitive::<arrow::datatypes::TimestampMicrosecondType>()
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(values, [1, 1, 2, 2]);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn table_function_source() {
    let provider = MemProvider::new(ids_schema(), vec![ids(0..2)]);
    let mut pipeline = plan("select * from BATCH(deploy.x, 10, '1s') as b", &provider)
        .await
        .unwrap();
    assert_eq!(collect(&mut pipeline).await.len(), 1);
    let requested = provider.requested.lock().unwrap();
    let SourceRef::TableFunction { name, args } = &requested[0] else {
        panic!("not a table function: {:?}", requested[0]);
    };
    assert_eq!(name, "batch");
    assert_eq!(args.len(), 3);
}

#[tokio::test]
async fn unknown_sources_are_errors() {
    let empty = SourceRegistry::new();
    for (sql, expected) in [
        ("select * from t", "unknown source: t"),
        ("select * from deploy.x", "unknown source: deploy.x"),
        (
            "select * from read_files('a.parquet')",
            "unknown source: table function read_files",
        ),
        ("select * from a.b", "unknown source: a.b"),
        ("select * from a.b.c", "unknown source: a.b.c"),
    ] {
        let err = plan_select(&query(sql), &empty, ctx()).await.unwrap_err();
        assert!(matches!(err, PlanError::UnknownSource(_)), "{sql}: {err}");
        assert_eq!(err.to_string(), expected, "{sql}");
    }
}

#[tokio::test]
async fn unsupported_constructs_are_errors() {
    for (sql, expected) in [
        ("select * from t join u on t.id = u.id", "joins"),
        ("select * from t, u", "multiple sources"),
        ("select id from t group by id", "group by"),
        ("select id from t order by id", "order by"),
        ("select count(*) from t", "aggregates"),
        ("select sum(id) from t", "aggregates"),
        ("select id from t where id > max(id)", "aggregates"),
        ("select * from (select * from t)", "subqueries"),
        ("select (select 1) from t", "subqueries"),
        (
            "select id from t where id in (select id from u)",
            "subqueries",
        ),
        ("select id from t where exists (select 1)", "subqueries"),
        ("select 1", "select without a from clause"),
        ("select distinct id from t", "distinct"),
        ("select id from t limit 1 offset 2", "offset"),
        ("with q as (select 1) select * from q", "with"),
        ("select id from t union select id from u", "UNION"),
        ("select id from t having id > 1", "having"),
    ] {
        let provider = MemProvider::new(ids_schema(), vec![ids(0..2)]);
        let err = plan(sql, &provider).await.unwrap_err();
        assert!(
            matches!(&err, PlanError::Unsupported(m) if m.contains(expected)),
            "{sql}: {err}"
        );
        // Nothing was opened.
        assert!(provider.requested.lock().unwrap().is_empty(), "{sql}");
    }
}

#[tokio::test]
async fn invalid_limits_and_bad_expressions_are_errors() {
    let provider = MemProvider::new(ids_schema(), vec![ids(0..2)]);
    for sql in [
        "select * from t limit -1",
        "select * from t limit 'a'",
        "select * from t limit id",
    ] {
        let err = plan(sql, &provider).await.unwrap_err();
        assert!(matches!(err, PlanError::InvalidLimit(_)), "{sql}: {err}");
    }

    let err = plan("select * from t where id + 1", &provider)
        .await
        .unwrap_err();
    assert!(matches!(err, PlanError::Expr(ExprError::Type(_))), "{err}");

    let err = plan("select nope from t", &provider).await.unwrap_err();
    assert!(
        matches!(err, PlanError::Expr(ExprError::UnknownColumn(_))),
        "{err}"
    );

    for sql in [
        "select u.id from t",
        "select u.* from t",
        "select t.id from t as s",
    ] {
        let err = plan(sql, &provider).await.unwrap_err();
        assert!(
            matches!(err, PlanError::Expr(ExprError::UnknownColumn(_))),
            "{sql}: {err}"
        );
    }
}

#[test]
fn select_source_reports_the_source() {
    assert_eq!(
        select_source(&query("select * from deploy.Events where x > 1")).unwrap(),
        SourceRef::Deployment {
            name: "events".into()
        }
    );
    assert_eq!(
        select_source(&query("select * from \"T\"")).unwrap(),
        SourceRef::Table { name: "T".into() }
    );
}
