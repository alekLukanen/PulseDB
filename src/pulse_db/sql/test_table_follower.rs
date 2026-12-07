use std::sync::Arc;
use std::time::Duration;

use arrow::array::{AsArray, Int64Array};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef, UInt64Type};
use arrow::record_batch::RecordBatch;
use sqlparser::ast::{Expr, SetExpr};

use super::batch::{WindowSource, Windower};
use super::expr::EvalContext;
use super::parser::parse_sql;
use super::planner::{BatchSource, PlanError};
use super::table_follower::*;
use crate::pkg::test_utils::TestContext;
use crate::pulse_db::catalog::Catalog;
use crate::pulse_db::storage::{hidden, TableStorage};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn batch(ids: &[i64]) -> RecordBatch {
    RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(ids.to_vec()))]).unwrap()
}

struct Fixture {
    _ctx: TestContext,
    storage: Arc<TableStorage>,
    followers: TableFollowers,
}

impl Fixture {
    fn new() -> Self {
        let ctx = TestContext::new();
        let catalog = Arc::new(Catalog::load(ctx.temp_dir()).unwrap());
        let storage = Arc::new(TableStorage::new(catalog).unwrap());
        storage.create_table("t", schema(), true).unwrap();
        let followers = TableFollowers::new(storage.clone());
        Self {
            _ctx: ctx,
            storage,
            followers,
        }
    }

    async fn commit(&self, ids: &[i64]) {
        self.storage.commit("t", &[batch(ids)]).await.unwrap();
    }
}

/// The `where` predicate of `select * from t where <predicate>`.
fn predicate(predicate: &str) -> Expr {
    let statements = parse_sql(&format!("select * from t where {predicate}")).unwrap();
    let sqlparser::ast::Statement::Query(query) = &statements[0] else {
        panic!("not a query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("not a select");
    };
    select.selection.clone().unwrap()
}

fn ids(batch: &RecordBatch) -> Vec<i64> {
    batch
        .column_by_name("id")
        .unwrap()
        .as_primitive::<Int64Type>()
        .values()
        .to_vec()
}

fn seqs(batch: &RecordBatch) -> Vec<u64> {
    batch
        .column_by_name(hidden::COMMIT_SEQ_COLUMN)
        .unwrap()
        .as_primitive::<UInt64Type>()
        .values()
        .to_vec()
}

async fn next(source: &mut impl BatchSource) -> RecordBatch {
    tokio::time::timeout(Duration::from_secs(5), source.next_batch())
        .await
        .expect("timed out waiting for a batch")
        .unwrap()
        .expect("source ended")
}

/// Asserts the source has nothing to yield right now.
async fn assert_idle(source: &mut impl BatchSource) {
    let res = tokio::time::timeout(Duration::from_millis(50), source.next_batch()).await;
    assert!(res.is_err(), "expected no batch, got {res:?}");
}

#[tokio::test]
async fn backfills_existing_commits_then_follows_new_ones() {
    let fx = Fixture::new();
    fx.commit(&[1, 2]).await;
    fx.commit(&[3]).await;

    let mut follower = fx.followers.open("t", None, EvalContext::new(0)).unwrap();
    assert_eq!(follower.table(), "t");
    assert_eq!(
        follower.schema(),
        hidden::with_hidden_fields(&schema()),
        "rows carry the hidden columns"
    );
    assert_eq!(follower.delivered_through(), Some(0));

    let first = next(&mut follower).await;
    assert_eq!((ids(&first), seqs(&first)), (vec![1, 2], vec![1, 1]));
    assert_eq!(follower.delivered_through(), Some(1));
    let second = next(&mut follower).await;
    assert_eq!((ids(&second), seqs(&second)), (vec![3], vec![2]));
    assert_eq!(follower.delivered_through(), Some(2));

    // No writer: it idles, then picks up the next commit.
    assert_idle(&mut follower).await;
    fx.commit(&[4, 5]).await;
    let third = next(&mut follower).await;
    assert_eq!((ids(&third), seqs(&third)), (vec![4, 5], vec![3, 3]));
    assert_eq!(follower.delivered_through(), Some(3));
}

#[tokio::test]
async fn a_pending_read_wakes_up_on_a_new_commit() {
    let fx = Fixture::new();
    let mut follower = fx.followers.open("t", None, EvalContext::new(0)).unwrap();
    let storage = fx.storage.clone();
    let writer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        storage.commit("t", &[batch(&[7])]).await.unwrap();
    });
    assert_eq!(ids(&next(&mut follower).await), vec![7]);
    writer.await.unwrap();
}

#[tokio::test]
async fn hidden_column_predicates_prune_commits() {
    let fx = Fixture::new();
    fx.commit(&[1]).await;
    fx.commit(&[2]).await;
    fx.commit(&[3]).await;

    let filter = predicate("t.__commit_seq > 1 and __commit_seq <> 3");
    let mut follower = fx
        .followers
        .open("t", Some(&filter), EvalContext::new(0))
        .unwrap();
    assert_eq!(ids(&next(&mut follower).await), vec![2]);
    // Commit 3 is pruned, so everything listed so far counts as delivered.
    assert_eq!(follower.delivered_through(), Some(3));
    assert_idle(&mut follower).await;

    fx.commit(&[4]).await;
    assert_eq!(ids(&next(&mut follower).await), vec![4]);
    assert_eq!(follower.delivered_through(), Some(4));
}

#[tokio::test]
async fn query_start_ts_filter_skips_the_backfill() {
    let fx = Fixture::new();
    fx.commit(&[1]).await;
    let start = fx.storage.catalog().table("t").unwrap().unwrap().commits[0].commit_ts;

    let filter = predicate("t.__commit_ts > query_start_ts()");
    let mut follower = fx
        .followers
        .open("t", Some(&filter), EvalContext::new(start))
        .unwrap();
    assert_idle(&mut follower).await;
    assert_eq!(follower.delivered_through(), Some(1));

    // Commit timestamps never decrease; wait until the clock has moved past `start`.
    tokio::time::sleep(Duration::from_millis(2)).await;
    fx.commit(&[2]).await;
    assert_eq!(ids(&next(&mut follower).await), vec![2]);
}

#[tokio::test]
async fn resumes_after_a_cursor() {
    let fx = Fixture::new();
    fx.commit(&[1]).await;
    fx.commit(&[2]).await;
    let mut follower = fx
        .followers
        .open_after("t", 1, None, EvalContext::new(0))
        .unwrap();
    assert_eq!(follower.delivered_through(), Some(1));
    assert_eq!(ids(&next(&mut follower).await), vec![2]);
    assert_eq!(follower.delivered_through(), Some(2));
}

#[tokio::test]
async fn ends_when_the_table_is_dropped() {
    let fx = Fixture::new();
    fx.commit(&[1]).await;
    let mut follower = fx.followers.open("t", None, EvalContext::new(0)).unwrap();
    assert_eq!(ids(&next(&mut follower).await), vec![1]);

    let pending = tokio::spawn(async move { follower.next_batch().await.map(|b| b.is_none()) });
    tokio::time::sleep(Duration::from_millis(20)).await;
    fx.storage.drop_table("t").await.unwrap();
    let ended = tokio::time::timeout(Duration::from_secs(5), pending)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(ended);
}

#[tokio::test]
async fn unknown_and_non_streaming_tables_are_errors() {
    let fx = Fixture::new();
    let err = fx
        .followers
        .open("nope", None, EvalContext::new(0))
        .err()
        .unwrap();
    assert!(matches!(err, PlanError::UnknownSource(_)), "{err}");

    fx.storage.create_table("plain", schema(), false).unwrap();
    let err = fx
        .followers
        .open("plain", None, EvalContext::new(0))
        .err()
        .unwrap();
    assert!(err.to_string().contains("not a streaming table"), "{err}");
}

#[tokio::test]
async fn windows_report_only_commits_whose_rows_were_all_yielded() {
    let fx = Fixture::new();
    fx.commit(&[1, 2]).await;
    fx.commit(&[3, 4, 5]).await;

    let follower = fx.followers.open("t", None, EvalContext::new(0)).unwrap();
    let mut windows = WindowSource::new(Windower::new(follower, 3, Duration::from_secs(60)));
    assert_eq!(windows.delivered_through(), None);

    // Rows 1, 2 (commit 1) and 3 (commit 2): rows 4 and 5 of commit 2 are still pending.
    assert_eq!(ids(&next(&mut windows).await), vec![1, 2, 3]);
    assert_eq!(windows.delivered_through(), Some(1));

    // The rest of commit 2 waits for more rows or the interval.
    fx.commit(&[6]).await;
    assert_eq!(ids(&next(&mut windows).await), vec![4, 5, 6]);
    assert_eq!(windows.delivered_through(), Some(3));
}

#[tokio::test]
async fn resolved_followers_resume_after_their_saved_cursors() {
    use super::planner::{SourceRef, SourceResolver};
    let fx = Fixture::new();
    fx.commit(&[1]).await;
    fx.commit(&[2]).await;
    let followers = fx
        .followers
        .clone()
        .with_cursors([("t".to_string(), 1)].into_iter().collect());
    let mut follower = followers
        .resolve(&SourceRef::Table {
            name: "t".to_string(),
        })
        .await
        .unwrap();
    assert_eq!(follower.delivered_through(), Some(1));
    let batch = follower.next_batch().await.unwrap().unwrap();
    assert_eq!(ids(&batch), vec![2]);
}
