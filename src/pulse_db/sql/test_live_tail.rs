use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arrow::array::AsArray;
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef, TimestampMicrosecondType};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::executor::*;
use crate::pkg::test_utils::{int64_batch, TestContext};
use crate::pulse_db::catalog::{Catalog, Clock};
use crate::pulse_db::exchange::{Exchange, ExchangeRegistry};
use crate::pulse_db::scheduler::registry::WorkerRegistry;
use crate::pulse_db::scheduler::task_scheduler::{SchedulerConfig, TaskScheduler};
use crate::pulse_db::storage::TableStorage;
use crate::pulse_worker::function::FunctionSignature;

const TIMEOUT: Duration = Duration::from_secs(5);

/// Returns 1, 2, 3, ... on successive calls.
#[derive(Default)]
struct TickingClock(AtomicI64);

impl Clock for TickingClock {
    fn now_micros(&self) -> i64 {
        self.0.fetch_add(1, Ordering::SeqCst) + 1
    }
}

fn output_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]))
}

struct Fixture {
    _ctx: TestContext,
    scheduler: TaskScheduler,
    engine: SqlEngine,
}

impl Fixture {
    /// Exchanges get per-subscriber queues of `buffer_batches`. Deployment `c` runs `counter`
    /// (output schema [`output_schema`]) and `i` runs `idle` (no output schema); their tasks
    /// are not placed (the scheduler loop is not running), so the tests publish directly.
    fn new(buffer_batches: usize) -> Self {
        let ctx = TestContext::new();
        let catalog = Arc::new(Catalog::load(ctx.temp_dir()).unwrap());
        let registry = WorkerRegistry::with_catalog(catalog.clone());
        let scheduler = TaskScheduler::new(
            registry.clone(),
            catalog.clone(),
            Arc::new(ExchangeRegistry::new(buffer_batches)),
            SchedulerConfig::default(),
        );
        let (tx, _rx) = mpsc::unbounded_channel();
        registry
            .register(
                "w".into(),
                4,
                vec![
                    FunctionSignature {
                        name: "counter".into(),
                        arg_types: vec![],
                        output_schema: Some(output_schema()),
                        input_schema: None,
                    },
                    FunctionSignature {
                        name: "idle".into(),
                        arg_types: vec![],
                        output_schema: None,
                        input_schema: None,
                    },
                ],
                tx,
                CancellationToken::new(),
            )
            .unwrap();
        scheduler
            .create_deployment("c", "counter", vec![vec![]])
            .unwrap();
        scheduler
            .create_deployment("i", "idle", vec![vec![]])
            .unwrap();
        let engine = SqlEngine::new(
            scheduler.clone(),
            Arc::new(TableStorage::new(catalog).unwrap()),
        )
        .with_clock(Arc::new(TickingClock::default()));
        Self {
            _ctx: ctx,
            scheduler,
            engine,
        }
    }

    fn exchange(&self) -> Arc<dyn Exchange> {
        self.scheduler.exchanges().get("c").unwrap()
    }

    /// Starts `sql` in the background with an output channel of `capacity`.
    fn spawn(
        &self,
        sql: &str,
        capacity: usize,
        ct: CancellationToken,
    ) -> (mpsc::Receiver<SqlOutput>, JoinHandle<Result<(), SqlError>>) {
        let (tx, rx) = mpsc::channel(capacity);
        let engine = self.engine.clone();
        let sql = sql.to_string();
        let handle = tokio::spawn(async move { engine.execute(&sql, &tx, &ct).await });
        (rx, handle)
    }

    async fn wait_for_subscribers(&self, n: usize) {
        let exchange = self.exchange();
        tokio::time::timeout(TIMEOUT, async {
            while exchange.subscriber_count() != n {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("subscriber count");
    }

    async fn publish(&self, values: &[i64]) {
        self.exchange()
            .publish(int64_batch("n", values))
            .await
            .unwrap();
    }
}

async fn recv(rx: &mut mpsc::Receiver<SqlOutput>) -> Option<SqlOutput> {
    tokio::time::timeout(TIMEOUT, rx.recv())
        .await
        .expect("output within timeout")
}

async fn finish(handle: JoinHandle<Result<(), SqlError>>) -> Result<(), SqlError> {
    tokio::time::timeout(TIMEOUT, handle)
        .await
        .expect("statement finished")
        .unwrap()
}

#[tokio::test]
async fn tail_applies_where_projection_and_limit_with_now_per_batch() {
    let fx = Fixture::new(16);
    let (mut rx, handle) = fx.spawn(
        "select n, now() as t, query_start_ts() as s from deploy.C where n <> 2 limit 3",
        64,
        CancellationToken::new(),
    );
    assert!(matches!(recv(&mut rx).await, Some(SqlOutput::Schema(_))));
    fx.wait_for_subscribers(1).await;
    fx.publish(&[0, 1]).await;
    fx.publish(&[2]).await;
    fx.publish(&[3, 4, 5]).await;
    finish(handle).await.unwrap();
    assert_eq!(fx.exchange().subscriber_count(), 0);

    let mut outputs = Vec::new();
    while let Some(o) = rx.recv().await {
        outputs.push(o);
    }
    let batches: Vec<_> = outputs
        .iter()
        .filter_map(|o| match o {
            SqlOutput::Batch(b) => Some(b.clone()),
            SqlOutput::Schema(_) => None,
            other => panic!("unexpected output {other:?}"),
        })
        .collect();
    let mut rows = Vec::new();
    let mut nows = Vec::new();
    let mut starts = Vec::new();
    for b in &batches {
        assert_eq!(b.schema().field(0).name(), "n");
        assert_eq!(b.schema().field(1).name(), "t");
        let n = b.column(0).as_primitive::<Int64Type>();
        let t = b.column(1).as_primitive::<TimestampMicrosecondType>();
        let s = b.column(2).as_primitive::<TimestampMicrosecondType>();
        for i in 0..b.num_rows() {
            rows.push(n.value(i));
            nows.push(t.value(i));
            starts.push(s.value(i));
        }
        // One `now()` per incoming batch.
        assert!((0..t.len()).all(|i| t.value(i) == t.value(0)));
    }
    assert_eq!(rows, vec![0, 1, 3]);
    assert_eq!(batches.len(), 2);
    assert!(nows[0] < nows[2], "now() must advance per batch: {nows:?}");
    // `query_start_ts()` is fixed when the query starts, before any batch.
    assert!(starts.iter().all(|s| *s == starts[0]), "{starts:?}");
    assert!(starts[0] < nows[0], "{starts:?} {nows:?}");
}

#[tokio::test]
async fn tail_without_limit_ends_when_the_deployment_is_dropped() {
    let fx = Fixture::new(16);
    let (mut rx, handle) = fx.spawn("select * from deploy.c", 64, CancellationToken::new());
    assert!(matches!(recv(&mut rx).await, Some(SqlOutput::Schema(_))));
    fx.wait_for_subscribers(1).await;
    fx.publish(&[7]).await;
    let Some(SqlOutput::Batch(b)) = recv(&mut rx).await else {
        panic!("expected a batch");
    };
    assert_eq!(b.column(0).as_primitive::<Int64Type>().value(0), 7);

    fx.scheduler.drop_deployment("c").unwrap();
    finish(handle).await.unwrap();
    assert!(recv(&mut rx).await.is_none());
}

#[tokio::test]
async fn cancelling_the_tail_unsubscribes() {
    let fx = Fixture::new(16);
    let ct = CancellationToken::new();
    let (mut rx, handle) = fx.spawn("select * from deploy.c", 64, ct.clone());
    assert!(matches!(recv(&mut rx).await, Some(SqlOutput::Schema(_))));
    fx.wait_for_subscribers(1).await;
    ct.cancel();
    assert!(matches!(finish(handle).await, Err(SqlError::Cancelled)));
    assert_eq!(fx.exchange().subscriber_count(), 0);
}

#[tokio::test]
async fn slow_consumer_drops_batches_without_blocking_and_reports_the_count() {
    let fx = Fixture::new(2);
    // The consumer does not read: the output channel and the subscriber queue fill up.
    let (mut rx, handle) = fx.spawn("select * from deploy.c", 1, CancellationToken::new());
    fx.wait_for_subscribers(1).await;
    for v in 0..20 {
        tokio::time::timeout(Duration::from_secs(1), fx.publish(&[v]))
            .await
            .expect("publish blocked on a lossy tail");
    }
    fx.scheduler.drop_deployment("c").unwrap();

    let mut outputs = Vec::new();
    while let Some(o) = recv(&mut rx).await {
        outputs.push(o);
    }
    finish(handle).await.unwrap();
    let Some(SqlOutput::Status(status)) = outputs.last() else {
        panic!("expected a trailing status, got {outputs:?}");
    };
    let rows: usize = outputs
        .iter()
        .map(|o| match o {
            SqlOutput::Batch(b) => b.num_rows(),
            _ => 0,
        })
        .sum();
    let dropped = 20 - rows;
    assert!(dropped > 0);
    assert_eq!(
        status,
        &format!("{dropped} batch(es) dropped because the client was slow")
    );
}

#[tokio::test]
async fn unknown_deployment_and_missing_output_schema_are_errors() {
    let fx = Fixture::new(16);
    let (mut rx, handle) = fx.spawn("select * from deploy.nope", 4, CancellationToken::new());
    let err = finish(handle).await.unwrap_err();
    assert_eq!(err.to_string(), "unknown source: deploy.nope");
    assert!(recv(&mut rx).await.is_none());

    let (_, handle) = fx.spawn("select * from deploy.i", 4, CancellationToken::new());
    let err = finish(handle).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        "source error: deployment i cannot be queried: function idle has no output schema"
    );
    assert_eq!(
        fx.scheduler
            .exchanges()
            .get("i")
            .unwrap()
            .subscriber_count(),
        0
    );
}
