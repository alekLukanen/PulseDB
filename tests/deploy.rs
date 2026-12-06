//! `deploy f(args) as name` and `drop deploy name` end-to-end, through `pulse_client`.

mod common;

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::IntervalMonthDayNano;

use common::*;
use pulse::pulse_client::{ClientError, SqlResult};
use pulse::pulse_db::catalog::TaskState;
use pulse::pulse_worker::function::ScalarValue;

/// The rows of a `show ...` result (empty when it has no batch).
fn rows(results: &[SqlResult]) -> Option<RecordBatch> {
    match results {
        [SqlResult::Schema(_)] => None,
        [SqlResult::Schema(_), SqlResult::Batch(batch)] => Some(batch.clone()),
        other => panic!("expected a show result, got {other:?}"),
    }
}

/// `(deployment, state)` of every task in `show tasks`.
async fn task_states(harness: &Harness) -> Vec<(String, String)> {
    let Some(batch) = rows(&harness.sql("show tasks").await) else {
        return Vec::new();
    };
    (0..batch.num_rows())
        .map(|i| {
            (
                batch.column(0).as_string::<i32>().value(i).to_string(),
                batch.column(2).as_string::<i32>().value(i).to_string(),
            )
        })
        .collect()
}

async fn sql_error(harness: &Harness, sql: &str) -> String {
    match harness.try_sql(sql).await {
        Err(ClientError::Sql(message)) => message,
        other => panic!("{sql}: expected an sql error, got {other:?}"),
    }
}

#[tokio::test]
async fn deploy_runs_a_task_and_drop_deploy_stops_it() {
    let harness = Harness::start(1).await;

    let results = harness.sql("DEPLOY counter(100) AS Numbers;").await;
    assert_eq!(
        results,
        vec![SqlResult::Status("deployed counter as numbers".into())]
    );
    let info = harness.db.scheduler.deployment("numbers").unwrap();
    assert_eq!(info.tasks.len(), 1);
    assert_eq!(info.tasks[0].args, vec![ScalarValue::Int64(100)]);

    wait_until_async(
        || async { task_states(&harness).await == [("numbers".into(), "running".into())] },
        TIMEOUT,
    )
    .await;
    let deployments = rows(&harness.sql("show deployments").await).unwrap();
    assert_eq!(deployments.num_rows(), 1);
    assert_eq!(deployments.column(1).as_string::<i32>().value(0), "counter");
    let worker = harness.worker_ids[0];
    assert_eq!(harness.db.registry.get(worker).unwrap().running_tasks, 1);

    let results = harness.sql("drop deploy numbers;").await;
    assert_eq!(
        results,
        vec![SqlResult::Status("dropped deployment numbers".into())]
    );
    // `show deployments` and `show tasks` are empty, the exchange and the catalog entry are
    // gone, and the worker stopped the task.
    assert!(rows(&harness.sql("show deployments").await).is_none());
    assert!(task_states(&harness).await.is_empty());
    assert!(harness.db.scheduler.exchanges().get("numbers").is_none());
    assert!(harness.db.catalog.deployment("numbers").unwrap().is_none());
    wait_until(
        || harness.db.registry.get(worker).unwrap().running_tasks == 0,
        TIMEOUT,
    )
    .await;

    // The name can be reused.
    harness.sql("deploy counter(100) as numbers").await;
    assert!(harness.db.scheduler.deployment("numbers").is_some());

    harness.shutdown().await;
}

#[tokio::test]
async fn deploy_errors_are_clear() {
    let harness = Harness::start(1).await;
    harness.sql("deploy counter(10) as taken").await;

    for (sql, message) in [
        (
            "deploy counter() as d",
            "function counter expects 1 argument(s), got 0",
        ),
        (
            "deploy counter(1, 2) as d",
            "function counter expects 1 argument(s), got 2",
        ),
        (
            "deploy counter('fast') as d",
            "argument 1 of counter must be an integer, got string 'fast'",
        ),
        (
            "deploy counter(1.5) as d",
            "argument 1 of counter must be an integer, got float 1.5",
        ),
        (
            "deploy counter(1 + 1) as d",
            "argument 1 of counter must be a literal, got 1 + 1",
        ),
        (
            "deploy idle(5) as d",
            "argument 1 of idle must be an interval, got integer 5",
        ),
        (
            "deploy nope(1) as d",
            "no connected worker has registered function nope",
        ),
        (
            "deploy counter(1) as taken",
            "deployment taken already exists",
        ),
        ("drop deploy missing", "deployment missing not found"),
    ] {
        assert_eq!(sql_error(&harness, sql).await, message, "{sql}");
    }
    let message = sql_error(&harness, "deploy idle('soon') as d").await;
    assert!(
        message.starts_with("argument 1 of idle must be an interval, got invalid value 'soon': "),
        "{message}"
    );
    let message = sql_error(&harness, "deploy counter(1) d").await;
    assert!(message.starts_with("syntax error: "), "{message}");

    // Only `taken` exists.
    let deployments: Vec<String> = harness
        .db
        .scheduler
        .deployments()
        .into_iter()
        .map(|d| d.name)
        .collect();
    assert_eq!(deployments, ["taken"]);

    harness.shutdown().await;
}

#[tokio::test]
async fn interval_string_is_accepted_for_an_interval_arg() {
    let harness = Harness::start(1).await;

    harness
        .sql("deploy idle('1 minute') as a; deploy idle(interval '30 seconds') as b;")
        .await;
    let arg = |name: &str| {
        harness.db.scheduler.deployment(name).unwrap().tasks[0]
            .args
            .clone()
    };
    assert_eq!(
        arg("a"),
        vec![ScalarValue::Interval(IntervalMonthDayNano::new(
            0,
            0,
            60_000_000_000
        ))]
    );
    assert_eq!(
        arg("b"),
        vec![ScalarValue::Interval(IntervalMonthDayNano::new(
            0,
            0,
            30_000_000_000
        ))]
    );
    wait_until(
        || {
            harness
                .db
                .scheduler
                .deployments()
                .iter()
                .all(|d| d.tasks.iter().all(|t| t.state == TaskState::Running))
        },
        TIMEOUT,
    )
    .await;
    assert_eq!(
        task_states(&harness).await,
        [
            ("a".to_string(), "running".to_string()),
            ("b".to_string(), "running".to_string())
        ]
    );

    harness.sql("drop deploy a; drop deploy b;").await;
    assert!(rows(&harness.sql("show deployments").await).is_none());

    harness.shutdown().await;
}
