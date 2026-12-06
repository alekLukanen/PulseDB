use std::time::Duration;

use arrow::array::AsArray;
use arrow::datatypes::Int64Type;
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use sqlparser::ast::{FunctionArg, SetExpr, Statement, TableFactor};
use tokio::sync::mpsc;
use tokio::time::Instant;

use super::batch::*;
use super::parser::parse_sql;
use super::planner::{BatchSource, BoxFuture, PlanError};
use crate::pkg::test_utils::int64_batch;
use crate::pulse_db::exchange::{Exchange, InMemoryExchange, SubscriberMode};

const SECOND: Duration = Duration::from_secs(1);

/// The args of the `batch(...)` in `select * from <from>`.
fn batch_args(from: &str) -> Vec<FunctionArg> {
    let statements = parse_sql(&format!("select * from {from}")).unwrap();
    let Statement::Query(query) = &statements[0] else {
        panic!("not a query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("not a select");
    };
    let TableFactor::Table {
        args: Some(args), ..
    } = &select.from[0].relation
    else {
        panic!("not a table function: {from}");
    };
    args.args.clone()
}

fn parse_args(from: &str) -> Result<BatchArgs, BatchArgError> {
    BatchArgs::from_args(&batch_args(from))
}

fn batch(values: std::ops::Range<i64>) -> RecordBatch {
    int64_batch("id", &values.collect::<Vec<_>>())
}

fn ids(window: &Window) -> Vec<i64> {
    let batch = window.concat().unwrap();
    batch
        .column(0)
        .as_primitive::<Int64Type>()
        .values()
        .to_vec()
}

fn windower(
    rows: usize,
    interval: Duration,
) -> (mpsc::Sender<RecordBatch>, Windower<ChannelSource>) {
    let (tx, rx) = mpsc::channel(16);
    let source = ChannelSource::new(batch(0..0).schema(), rx);
    (tx, Windower::new(source, rows, interval))
}

#[test]
fn parses_args_with_underscores_and_intervals() {
    assert_eq!(
        parse_args("batch(deploy.Special_API_Stream, 10_000, '5 seconds')").unwrap(),
        BatchArgs {
            source: "deploy.special_api_stream".to_string(),
            rows: 10_000,
            interval: Duration::from_secs(5),
        }
    );
    assert_eq!(
        parse_args("batch(t, 1_000_000, interval '1 minute')").unwrap(),
        BatchArgs {
            source: "t".to_string(),
            rows: 1_000_000,
            interval: Duration::from_secs(60),
        }
    );
    let args = parse_args("batch(t, 5, '1 day 250 milliseconds')").unwrap();
    assert_eq!(args.interval, Duration::from_millis(86_400_250));
    let args = parse_args("batch(t, 5, interval '2' second)").unwrap();
    assert_eq!(args.interval, Duration::from_secs(2));
}

#[test]
fn invalid_args_are_rejected() {
    assert_eq!(
        parse_args("batch(deploy.x, 10)").unwrap_err(),
        BatchArgError::ArgCount(2)
    );
    assert_eq!(
        parse_args("batch(deploy.x, 10, '1 second', 4)").unwrap_err(),
        BatchArgError::ArgCount(4)
    );
    assert!(matches!(
        parse_args("batch('deploy.x', 10, '1 second')").unwrap_err(),
        BatchArgError::Source(_)
    ));
    assert!(matches!(
        parse_args("batch(deploy.__x, 10, '1 second')").unwrap_err(),
        BatchArgError::Source(_)
    ));
    for n in [
        "0",
        "0_000",
        "-5",
        "1.5",
        "'10'",
        "x",
        "99999999999999999999999",
    ] {
        assert_eq!(
            parse_args(&format!("batch(deploy.x, {n}, '1 second')")).unwrap_err(),
            BatchArgError::Rows(n.to_string()),
            "n = {n}"
        );
    }
    for interval in [
        "'soon'",
        "'0 seconds'",
        "'-1 second'",
        "'1 month'",
        "'1 year'",
        "5",
        "interval '1 month'",
    ] {
        assert!(
            matches!(
                parse_args(&format!("batch(deploy.x, 10, {interval})")).unwrap_err(),
                BatchArgError::Interval { .. }
            ),
            "interval = {interval}"
        );
    }
    assert!(parse_sql("select * from batch(deploy.x, 10__000, '1 second')").is_err());
    assert!(parse_sql("select * from batch(deploy.x, 10_, '1 second')").is_err());
}

#[test]
fn error_messages_name_the_bad_value() {
    assert_eq!(
        parse_args("batch(deploy.x, 0, '1 second')")
            .unwrap_err()
            .to_string(),
        "batch() n must be an integer greater than 0, got 0"
    );
    assert!(parse_args("batch(deploy.x, 1, '1 month')")
        .unwrap_err()
        .to_string()
        .starts_with(
            "batch() interval must be an interval string such as '5 seconds', got '1 month'"
        ));
}

#[tokio::test(start_paused = true)]
async fn flushes_by_row_count() {
    let (tx, mut windower) = windower(4, 60 * SECOND);
    let start = Instant::now();
    tx.send(batch(0..2)).await.unwrap();
    tx.send(batch(2..4)).await.unwrap();
    tx.send(batch(4..5)).await.unwrap();
    let window = windower.next_window().await.unwrap().unwrap();
    assert_eq!(ids(&window), vec![0, 1, 2, 3]);
    assert_eq!(window.num_rows(), 4);
    assert_eq!(window.batches().len(), 2);
    // Flushed on the row count, without waiting for the interval.
    assert_eq!(Instant::now(), start);
}

#[tokio::test(start_paused = true)]
async fn flushes_by_interval_since_the_window_opened() {
    let (tx, mut windower) = windower(100, 5 * SECOND);
    let start = Instant::now();
    let producer = tokio::spawn(async move {
        // The window opens with the first row, 2s in, so it flushes at 7s.
        tokio::time::sleep(2 * SECOND).await;
        tx.send(batch(0..3)).await.unwrap();
        tokio::time::sleep(3 * SECOND).await;
        tx.send(batch(3..5)).await.unwrap();
        tokio::time::sleep(4 * SECOND).await;
        tx.send(batch(5..6)).await.unwrap();
        tx
    });
    let window = windower.next_window().await.unwrap().unwrap();
    assert_eq!(ids(&window), vec![0, 1, 2, 3, 4]);
    assert_eq!(Instant::now() - start, 7 * SECOND);
    // The next window opens at 9s with its first row and flushes 5s later.
    let window = windower.next_window().await.unwrap().unwrap();
    assert_eq!(ids(&window), vec![5]);
    assert_eq!(Instant::now() - start, 14 * SECOND);
    drop(producer.await.unwrap());
    assert!(windower.next_window().await.unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn splits_oversized_batches() {
    let (tx, mut windower) = windower(4, 60 * SECOND);
    let start = Instant::now();
    tx.send(batch(0..3)).await.unwrap();
    tx.send(batch(3..13)).await.unwrap();
    drop(tx);
    let mut windows = Vec::new();
    while let Some(window) = windower.next_window().await.unwrap() {
        assert!(window.num_rows() <= 4);
        windows.push(ids(&window));
    }
    assert_eq!(
        windows,
        vec![
            vec![0, 1, 2, 3],
            vec![4, 5, 6, 7],
            vec![8, 9, 10, 11],
            vec![12]
        ]
    );
    assert_eq!(Instant::now(), start);
}

#[tokio::test(start_paused = true)]
async fn never_yields_empty_windows() {
    let (tx, mut windower) = windower(4, SECOND);
    let start = Instant::now();
    let producer = tokio::spawn(async move {
        // Nothing for a long time, then empty batches, then one row.
        tokio::time::sleep(10 * SECOND).await;
        tx.send(batch(0..0)).await.unwrap();
        tokio::time::sleep(10 * SECOND).await;
        tx.send(batch(0..0)).await.unwrap();
        tx.send(batch(0..1)).await.unwrap();
        tokio::time::sleep(10 * SECOND).await;
        tx.send(batch(0..0)).await.unwrap();
    });
    let window = windower.next_window().await.unwrap().unwrap();
    assert_eq!(ids(&window), vec![0]);
    assert_eq!(window.batches().len(), 1);
    assert_eq!(Instant::now() - start, 21 * SECOND);
    // Only empty batches follow, then the source ends: no more windows.
    assert!(windower.next_window().await.unwrap().is_none());
    assert_eq!(Instant::now() - start, 30 * SECOND);
    producer.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn flushes_the_remainder_when_the_source_ends() {
    let (tx, mut windower) = windower(100, 60 * SECOND);
    let start = Instant::now();
    tx.send(batch(0..3)).await.unwrap();
    tx.send(batch(3..5)).await.unwrap();
    drop(tx);
    let window = windower.next_window().await.unwrap().unwrap();
    assert_eq!(ids(&window), vec![0, 1, 2, 3, 4]);
    assert_eq!(Instant::now(), start);
    assert!(windower.next_window().await.unwrap().is_none());
    assert!(windower.next_window().await.unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn cancelling_next_window_loses_no_rows() {
    let (tx, mut windower) = windower(100, 5 * SECOND);
    tx.send(batch(0..2)).await.unwrap();
    assert!(tokio::time::timeout(SECOND, windower.next_window())
        .await
        .is_err());
    tx.send(batch(2..3)).await.unwrap();
    drop(tx);
    let window = windower.next_window().await.unwrap().unwrap();
    assert_eq!(ids(&window), vec![0, 1, 2]);
}

#[tokio::test(start_paused = true)]
async fn reads_an_exchange_subscriber() {
    let exchange = InMemoryExchange::new(16);
    let subscriber = exchange.subscribe(SubscriberMode::Blocking).unwrap();
    let args = parse_args("batch(deploy.x, 3, '1 second')").unwrap();
    let source = SubscriberSource::new(batch(0..0).schema(), subscriber);
    let mut windower = Windower::from_args(source, &args);
    assert_eq!(windower.schema(), batch(0..0).schema());
    exchange.publish(batch(0..2)).await.unwrap();
    exchange.publish(batch(2..5)).await.unwrap();
    exchange.close();
    let first = windower.next_window().await.unwrap().unwrap();
    assert_eq!(ids(&first), vec![0, 1, 2]);
    let second = windower.next_window().await.unwrap().unwrap();
    assert_eq!(ids(&second), vec![3, 4]);
    assert!(windower.next_window().await.unwrap().is_none());
}

/// A source that yields its batches, then fails once, then ends.
struct FailingSource {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    failed: bool,
}

impl BatchSource for FailingSource {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn next_batch(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>, PlanError>> {
        let next = if !self.batches.is_empty() {
            Ok(Some(self.batches.remove(0)))
        } else if !self.failed {
            self.failed = true;
            Err(PlanError::Source("boom".into()))
        } else {
            Ok(None)
        };
        Box::pin(async move { next })
    }
}

#[tokio::test(start_paused = true)]
async fn source_errors_are_returned_and_keep_the_open_window() {
    let source: Box<dyn BatchSource> = Box::new(FailingSource {
        schema: batch(0..0).schema(),
        batches: vec![batch(0..2)],
        failed: false,
    });
    let mut windower = Windower::new(source, 10, 5 * SECOND);
    let err = windower.next_window().await.unwrap_err();
    assert_eq!(err.to_string(), "source error: boom");
    let window = windower.next_window().await.unwrap().unwrap();
    assert_eq!(ids(&window), vec![0, 1]);
    assert!(windower.next_window().await.unwrap().is_none());
}

/// A source that reports a fixed number of dropped batches.
struct LossySource {
    schema: SchemaRef,
}

impl BatchSource for LossySource {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn next_batch(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>, PlanError>> {
        Box::pin(async { Ok(None) })
    }

    fn dropped_batches(&self) -> u64 {
        3
    }
}

#[test]
fn dropped_batches_are_reported_through_a_boxed_source() {
    let source: Box<dyn BatchSource> = Box::new(LossySource {
        schema: batch(0..0).schema(),
    });
    assert_eq!(source.dropped_batches(), 3);
    let windower = Windower::new(source, 10, 5 * SECOND);
    assert_eq!(windower.dropped_batches(), 3);
}
