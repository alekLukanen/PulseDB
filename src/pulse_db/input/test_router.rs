use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use uuid::Uuid;

use super::router::*;
use crate::pkg::test_utils::int64_batch;

const TIMEOUT: Duration = Duration::from_secs(5);

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("msg", DataType::Utf8, true),
    ]))
}

fn batch(id: i64) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(vec![id])),
            Arc::new(StringArray::from(vec![format!("m{id}")])),
        ],
    )
    .unwrap()
}

fn id_of(batch: &RecordBatch) -> i64 {
    batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

fn router(capacity: usize) -> InputRouter {
    InputRouter::new("d", Some(schema()), capacity)
}

#[tokio::test]
async fn batches_reach_the_task_queue() {
    let r = router(4);
    let task = Uuid::new_v4();
    r.add_task(task);
    let mut rx = r.take_receiver(task).unwrap();
    r.send(batch(1)).await.unwrap();
    r.send(batch(2)).await.unwrap();
    assert_eq!(id_of(&rx.recv().await.unwrap()), 1);
    assert_eq!(id_of(&rx.recv().await.unwrap()), 2);
}

#[tokio::test]
async fn batches_alternate_between_two_tasks() {
    let r = router(8);
    let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
    r.add_task(a);
    r.add_task(b);
    let mut rx_a = r.take_receiver(a).unwrap();
    let mut rx_b = r.take_receiver(b).unwrap();
    for id in 0..6 {
        r.send(batch(id)).await.unwrap();
    }
    let mut got_a = vec![];
    while let Ok(b) = rx_a.try_recv() {
        got_a.push(id_of(&b));
    }
    let mut got_b = vec![];
    while let Ok(b) = rx_b.try_recv() {
        got_b.push(id_of(&b));
    }
    assert_eq!(got_a, vec![0, 2, 4]);
    assert_eq!(got_b, vec![1, 3, 5]);
}

#[tokio::test]
async fn full_queue_makes_send_wait_until_the_task_reads() {
    let r = Arc::new(router(1));
    let task = Uuid::new_v4();
    r.add_task(task);
    let mut rx = r.take_receiver(task).unwrap();
    r.send(batch(1)).await.unwrap();

    let sender = r.clone();
    let mut pending = tokio::spawn(async move { sender.send(batch(2)).await });
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut pending)
            .await
            .is_err(),
        "send must wait while the queue is full"
    );

    assert_eq!(id_of(&rx.recv().await.unwrap()), 1);
    tokio::time::timeout(TIMEOUT, pending)
        .await
        .expect("send completes once the task reads")
        .unwrap()
        .unwrap();
    assert_eq!(id_of(&rx.recv().await.unwrap()), 2);
}

#[tokio::test]
async fn send_without_running_tasks_reports_it() {
    let r = router(4);
    assert!(matches!(
        r.send(batch(1)).await,
        Err(InputError::NoRunningTasks(d)) if d == "d"
    ));

    let task = Uuid::new_v4();
    r.add_task(task);
    r.remove_task(task);
    assert!(matches!(
        r.send(batch(1)).await,
        Err(InputError::NoRunningTasks(_))
    ));
}

#[tokio::test]
async fn wrong_schema_is_rejected() {
    let r = router(4);
    let task = Uuid::new_v4();
    r.add_task(task);
    let mut rx = r.take_receiver(task).unwrap();
    assert!(matches!(
        r.send(int64_batch("other", &[1])).await,
        Err(InputError::SchemaMismatch { .. })
    ));
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn no_input_schema_rejects_sends_and_creates_no_queues() {
    let r = InputRouter::new("d", None, 4);
    let task = Uuid::new_v4();
    r.add_task(task);
    assert_eq!(r.running_tasks(), 0);
    assert!(matches!(
        r.send(batch(1)).await,
        Err(InputError::NoInputSchema(_))
    ));
}

#[tokio::test]
async fn receiver_is_taken_once_per_run() {
    let r = router(4);
    let task = Uuid::new_v4();
    assert!(matches!(r.take_receiver(task), Err(InputError::NoQueue(_))));
    r.add_task(task);
    let _rx = r.take_receiver(task).unwrap();
    assert!(matches!(
        r.take_receiver(task),
        Err(InputError::AlreadySubscribed(_))
    ));
    // A restart creates a fresh queue.
    r.add_task(task);
    assert!(r.take_receiver(task).is_ok());
}

#[tokio::test]
async fn waiting_send_moves_on_when_its_task_stops() {
    let r = Arc::new(router(1));
    let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
    r.add_task(a);
    r.add_task(b);
    let rx_a = r.take_receiver(a).unwrap();
    let mut rx_b = r.take_receiver(b).unwrap();
    r.send(batch(0)).await.unwrap(); // a
    r.send(batch(1)).await.unwrap(); // b
    assert_eq!(id_of(&rx_b.recv().await.unwrap()), 1);

    // Next goes to a, whose queue is full.
    let sender = r.clone();
    let mut pending = tokio::spawn(async move { sender.send(batch(2)).await });
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut pending)
            .await
            .is_err()
    );

    // Task a stops: its subscription ends and its queue is removed.
    r.remove_task(a);
    drop(rx_a);
    tokio::time::timeout(TIMEOUT, pending)
        .await
        .expect("send moves on to b")
        .unwrap()
        .unwrap();
    assert_eq!(id_of(&rx_b.recv().await.unwrap()), 2);
    assert_eq!(r.task_ids(), vec![b]);
}

#[tokio::test]
async fn closed_router_rejects_sends() {
    let r = router(4);
    r.add_task(Uuid::new_v4());
    r.close();
    assert!(r.is_closed());
    assert_eq!(r.running_tasks(), 0);
    assert!(matches!(r.send(batch(1)).await, Err(InputError::Closed(_))));
    r.add_task(Uuid::new_v4());
    assert_eq!(r.running_tasks(), 0);
}

#[tokio::test]
async fn removing_a_queue_keeps_the_round_robin_position() {
    let r = router(4);
    let ids: Vec<Uuid> = (0..3).map(|_| Uuid::new_v4()).collect();
    for id in &ids {
        r.add_task(*id);
    }
    let mut rxs: Vec<_> = ids.iter().map(|id| r.take_receiver(*id).unwrap()).collect();
    r.send(batch(0)).await.unwrap(); // task 0; next is task 1
    r.remove_task(ids[0]);
    assert_eq!(r.task_ids(), vec![ids[1], ids[2]]);
    r.send(batch(1)).await.unwrap();
    r.send(batch(2)).await.unwrap();
    assert_eq!(id_of(&rxs[1].try_recv().unwrap()), 1);
    assert_eq!(id_of(&rxs[2].try_recv().unwrap()), 2);
}

#[tokio::test]
async fn wait_for_tasks_returns_once_a_task_runs() {
    let router = Arc::new(router(1));
    let task = Uuid::new_v4();
    router.add_task(task);
    // Returns right away while a task runs.
    tokio::time::timeout(TIMEOUT, router.wait_for_tasks())
        .await
        .unwrap()
        .unwrap();

    router.remove_task(task);
    let waiter = tokio::spawn({
        let router = router.clone();
        async move { router.wait_for_tasks().await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiter.is_finished(), "waits while no task runs");
    router.add_task(Uuid::new_v4());
    tokio::time::timeout(TIMEOUT, waiter)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn wait_for_tasks_errors_when_the_router_is_closed() {
    let router = Arc::new(router(1));
    let waiter = tokio::spawn({
        let router = router.clone();
        async move { router.wait_for_tasks().await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    router.close();
    let result = tokio::time::timeout(TIMEOUT, waiter)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(InputError::Closed(_))), "{result:?}");
    assert!(matches!(
        router.wait_for_tasks().await,
        Err(InputError::Closed(_))
    ));
}
