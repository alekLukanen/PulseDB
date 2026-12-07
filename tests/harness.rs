//! Smoke tests for the shared end-to-end harness in `tests/common/`.

mod common;

use arrow::array::AsArray;
use arrow::datatypes::Int64Type;

use common::functions::{self, COUNTER_COLUMN};
use common::*;
use pulse::pulse_client::SqlResult;
use pulse::pulse_db::catalog::TaskState;
use pulse::pulse_db::exchange::SubscriberMode;
use pulse::pulse_worker::function::ScalarValue;

#[tokio::test]
async fn harness_starts_and_runs_show_tasks() {
    let harness = Harness::start(2).await;
    let data_dir = harness.db.data_dir();
    assert!(data_dir.is_dir());

    // Every worker is connected with the standard functions.
    let workers = harness.db.registry.workers();
    assert_eq!(workers.len(), 2);
    for worker in &workers {
        let names: Vec<&str> = worker.functions.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(
            names,
            ["counter", "echo", "fail", "idle", "never_reads", "tagged"]
        );
    }

    let results = harness.sql("show tasks;").await;
    assert_eq!(results.len(), 1, "a fresh node has no tasks: {results:?}");
    let SqlResult::Schema(schema) = &results[0] else {
        panic!("expected a schema, got {:?}", results[0]);
    };
    let columns: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(
        columns,
        ["deployment", "task_id", "state", "worker", "restarts"]
    );

    harness.shutdown().await;
    assert!(!data_dir.exists(), "data dir {data_dir:?} left behind");
}

#[tokio::test]
async fn standard_functions_run_on_harness_workers() {
    let harness = Harness::start_with(HarnessConfig {
        restart_backoff_base_ms: 10,
        restart_backoff_max_ms: 50,
        ..HarnessConfig::default()
    })
    .await;
    let scheduler = &harness.db.scheduler;
    scheduler
        .create_deployment("counter", "counter", vec![vec![ScalarValue::Int64(200)]])
        .unwrap();
    scheduler
        .create_deployment("echo", "echo", vec![vec![]])
        .unwrap();
    scheduler
        .create_deployment("never_reads", "never_reads", vec![vec![]])
        .unwrap();
    scheduler
        .create_deployment("fail", "fail", vec![vec![]])
        .unwrap();

    wait_until(
        || {
            ["counter", "echo", "never_reads"].iter().all(|name| {
                scheduler
                    .deployment(name)
                    .is_some_and(|d| d.tasks.iter().all(|t| t.state == TaskState::Running))
            })
        },
        TIMEOUT,
    )
    .await;
    // `fail` keeps failing and being restarted.
    wait_until(
        || {
            scheduler
                .deployment("fail")
                .is_some_and(|d| d.tasks[0].restarts >= 2)
        },
        TIMEOUT,
    )
    .await;

    // `counter` emits increasing values.
    let mut sub = scheduler
        .exchanges()
        .get("counter")
        .expect("counter exchange")
        .subscribe(SubscriberMode::Blocking)
        .expect("subscribe");
    let mut last = None;
    for _ in 0..3 {
        let batch = tokio::time::timeout(TIMEOUT, sub.next())
            .await
            .expect("counter batch within timeout")
            .expect("counter exchange open");
        assert_eq!(batch.schema(), functions::counter_schema());
        let column = batch
            .column_by_name(COUNTER_COLUMN)
            .unwrap()
            .as_primitive::<Int64Type>();
        assert_eq!(column.len(), 1);
        let n = column.value(0);
        if let Some(last) = last {
            assert!(n > last, "{n} after {last}");
        }
        last = Some(n);
    }

    let results = harness.sql("show tasks;").await;
    let batch = results
        .iter()
        .find_map(|r| match r {
            SqlResult::Batch(b) => Some(b),
            _ => None,
        })
        .expect("a tasks batch");
    assert_eq!(batch.num_rows(), 4);

    harness.shutdown().await;
}
