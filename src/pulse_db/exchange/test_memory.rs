use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, Int64Array};
use arrow::record_batch::RecordBatch;

use super::*;
use crate::pkg::test_utils::int64_batch;

fn batch(v: i64) -> RecordBatch {
    int64_batch("v", &[v])
}

fn value(batch: &RecordBatch) -> i64 {
    let col = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(col.len(), 1);
    col.value(0)
}

async fn next_value(sub: &mut Box<dyn Subscriber>) -> Option<i64> {
    tokio::time::timeout(Duration::from_secs(5), sub.next())
        .await
        .expect("next timed out")
        .map(|b| value(&b))
}

const WAIT: Duration = Duration::from_millis(100);

#[tokio::test]
async fn every_subscriber_receives_every_batch_in_order() {
    let exchange = InMemoryExchange::new(16);
    let mut subs = [
        exchange.subscribe(SubscriberMode::Blocking).unwrap(),
        exchange.subscribe(SubscriberMode::Lossy).unwrap(),
        exchange.subscribe(SubscriberMode::Blocking).unwrap(),
    ];
    for v in 0..10 {
        exchange.publish(batch(v)).await.unwrap();
    }
    for sub in subs.iter_mut() {
        for v in 0..10 {
            assert_eq!(next_value(sub).await, Some(v));
        }
        assert_eq!(sub.dropped_batches(), 0);
    }
}

#[tokio::test]
async fn late_subscriber_sees_only_later_batches() {
    let exchange = InMemoryExchange::new(16);
    let mut early = exchange.subscribe(SubscriberMode::Blocking).unwrap();
    exchange.publish(batch(1)).await.unwrap();
    exchange.publish(batch(2)).await.unwrap();

    let mut late = exchange.subscribe(SubscriberMode::Blocking).unwrap();
    exchange.publish(batch(3)).await.unwrap();
    exchange.close();

    assert_eq!(next_value(&mut early).await, Some(1));
    assert_eq!(next_value(&mut early).await, Some(2));
    assert_eq!(next_value(&mut early).await, Some(3));
    assert_eq!(next_value(&mut early).await, None);
    assert_eq!(next_value(&mut late).await, Some(3));
    assert_eq!(next_value(&mut late).await, None);
}

#[tokio::test]
async fn publish_blocks_on_full_blocking_subscriber_until_it_drains() {
    let exchange = Arc::new(InMemoryExchange::new(2));
    let mut sub = exchange.subscribe(SubscriberMode::Blocking).unwrap();
    exchange.publish(batch(0)).await.unwrap();
    exchange.publish(batch(1)).await.unwrap();

    let publisher = {
        let exchange = exchange.clone();
        tokio::spawn(async move { exchange.publish(batch(2)).await })
    };
    tokio::time::sleep(WAIT).await;
    assert!(!publisher.is_finished(), "publish should wait for room");

    assert_eq!(next_value(&mut sub).await, Some(0));
    tokio::time::timeout(Duration::from_secs(5), publisher)
        .await
        .expect("publish did not resume")
        .unwrap()
        .unwrap();
    assert_eq!(next_value(&mut sub).await, Some(1));
    assert_eq!(next_value(&mut sub).await, Some(2));
    assert_eq!(sub.dropped_batches(), 0);
}

#[tokio::test]
async fn full_lossy_subscriber_drops_and_counts_without_blocking() {
    let exchange = InMemoryExchange::new(2);
    let mut lossy = exchange.subscribe(SubscriberMode::Lossy).unwrap();
    let mut blocking = exchange.subscribe(SubscriberMode::Blocking).unwrap();

    exchange.publish(batch(0)).await.unwrap();
    exchange.publish(batch(1)).await.unwrap();
    // Drain the blocking subscriber so only the lossy one is full.
    assert_eq!(next_value(&mut blocking).await, Some(0));
    assert_eq!(next_value(&mut blocking).await, Some(1));

    for v in 2..5 {
        tokio::time::timeout(WAIT, exchange.publish(batch(v)))
            .await
            .expect("publish blocked on a lossy subscriber")
            .unwrap();
        assert_eq!(next_value(&mut blocking).await, Some(v));
    }
    assert_eq!(lossy.dropped_batches(), 3);
    assert_eq!(lossy.mode(), SubscriberMode::Lossy);

    // The queued batches survive; new batches are accepted once there is room.
    assert_eq!(next_value(&mut lossy).await, Some(0));
    assert_eq!(next_value(&mut lossy).await, Some(1));
    exchange.publish(batch(5)).await.unwrap();
    assert_eq!(next_value(&mut lossy).await, Some(5));
    assert_eq!(lossy.dropped_batches(), 3);
    assert_eq!(blocking.dropped_batches(), 0);
}

#[tokio::test]
async fn publish_without_subscribers_returns_immediately() {
    let exchange = InMemoryExchange::new(1);
    for v in 0..100 {
        tokio::time::timeout(WAIT, exchange.publish(batch(v)))
            .await
            .expect("publish blocked without subscribers")
            .unwrap();
    }
    // Dropped batches are not delivered to a later subscriber.
    let mut sub = exchange.subscribe(SubscriberMode::Blocking).unwrap();
    exchange.publish(batch(100)).await.unwrap();
    assert_eq!(next_value(&mut sub).await, Some(100));
}

#[tokio::test]
async fn dropping_a_slow_subscriber_unblocks_publishers() {
    let exchange = Arc::new(InMemoryExchange::new(1));
    let slow = exchange.subscribe(SubscriberMode::Blocking).unwrap();
    let mut fast = exchange.subscribe(SubscriberMode::Blocking).unwrap();
    exchange.publish(batch(0)).await.unwrap();
    assert_eq!(next_value(&mut fast).await, Some(0));

    let publisher = {
        let exchange = exchange.clone();
        tokio::spawn(async move { exchange.publish(batch(1)).await })
    };
    tokio::time::sleep(WAIT).await;
    assert!(
        !publisher.is_finished(),
        "publish should wait for the slow subscriber"
    );

    drop(slow);
    tokio::time::timeout(Duration::from_secs(5), publisher)
        .await
        .expect("publish still blocked after the slow subscriber was dropped")
        .unwrap()
        .unwrap();
    assert_eq!(exchange.subscriber_count(), 1);
    assert_eq!(next_value(&mut fast).await, Some(1));

    // Later publishes are not held back by the dropped subscriber either.
    tokio::time::timeout(WAIT, exchange.publish(batch(2)))
        .await
        .expect("publish blocked")
        .unwrap();
}

#[tokio::test]
async fn close_ends_all_subscriber_streams() {
    let exchange = Arc::new(InMemoryExchange::new(1));
    let mut blocking = exchange.subscribe(SubscriberMode::Blocking).unwrap();
    let mut lossy = exchange.subscribe(SubscriberMode::Lossy).unwrap();
    exchange.publish(batch(0)).await.unwrap();

    // A publisher blocked on the full blocking subscriber is woken by close.
    let publisher = {
        let exchange = exchange.clone();
        tokio::spawn(async move { exchange.publish(batch(1)).await })
    };
    tokio::time::sleep(WAIT).await;
    assert!(!publisher.is_finished());

    // A subscriber waiting in `next` is woken by close.
    let mut idle = exchange.subscribe(SubscriberMode::Lossy).unwrap();
    let waiter = tokio::spawn(async move { idle.next().await });
    tokio::time::sleep(WAIT).await;

    exchange.close();
    assert!(exchange.is_closed());
    let res = tokio::time::timeout(Duration::from_secs(5), publisher)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(res, Err(ExchangeError::Closed));
    let res = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .unwrap()
        .unwrap();
    assert!(res.is_none());

    // Queued batches drain, then the streams end.
    assert_eq!(next_value(&mut blocking).await, Some(0));
    assert_eq!(next_value(&mut blocking).await, None);
    assert_eq!(next_value(&mut lossy).await, Some(0));
    assert_eq!(next_value(&mut lossy).await, None);

    assert_eq!(exchange.publish(batch(2)).await, Err(ExchangeError::Closed));
    assert!(matches!(
        exchange.subscribe(SubscriberMode::Lossy),
        Err(ExchangeError::Closed)
    ));
    exchange.close();
}
