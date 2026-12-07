//! `select deploy(f(exprs), 'name') from <source> [where] [limit n]` end-to-end, through
//! `pulse_client`: one deployment with one task per selected row.

mod common;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::{IntervalMonthDayNano, UInt64Type};

use common::*;
use pulse::pulse_client::{ClientError, ResultStream, SqlResult};
use pulse::pulse_db::catalog::TaskState;
use pulse::pulse_worker::function::ScalarValue;

/// Three enabled rows and one disabled row.
const API_DEPLOYMENTS: &str = r#"[
  {"url": "http://a.example", "rate": 50, "period": "5 minutes", "enabled": true},
  {"url": "http://b.example", "rate": 50, "period": "1 minute", "enabled": true},
  {"url": "http://c.example", "rate": 50, "period": "30 seconds", "enabled": true},
  {"url": "http://d.example", "rate": 50, "period": "1 hour", "enabled": false}
]"#;

/// Writes the fixture into the node's data dir and returns its path.
fn write_fixture(harness: &Harness, file: &str, contents: &str) -> PathBuf {
    let path = harness.db.data_dir().join(file);
    std::fs::write(&path, contents).expect("write fixture");
    path
}

fn deploy_sql(path: &Path, name: &str, tail: &str) -> String {
    format!(
        "select deploy(tagged(config.url, config.rate, config.period), '{name}') \
         from read_files('{}') as config where config.enabled = true{tail}",
        path.display()
    )
}

/// The `(name, task_count)` row a `select deploy(...)` returns.
fn deploy_result(results: &[SqlResult]) -> (String, u64) {
    let batch: &RecordBatch = match results {
        [SqlResult::Schema(_), SqlResult::Batch(batch)] => batch,
        other => panic!("expected one result batch, got {other:?}"),
    };
    assert_eq!(batch.num_rows(), 1);
    (
        batch.column(0).as_string::<i32>().value(0).to_string(),
        batch.column(1).as_primitive::<UInt64Type>().value(0),
    )
}

fn task_tags(harness: &Harness, name: &str) -> BTreeSet<String> {
    harness
        .db
        .scheduler
        .deployment(name)
        .expect("deployment")
        .tasks
        .iter()
        .map(|t| match t.args.first() {
            Some(ScalarValue::Utf8(tag)) => tag.clone(),
            other => panic!("unexpected first arg {other:?}"),
        })
        .collect()
}

async fn wait_all_running(harness: &Harness, name: &str) {
    wait_until(
        || {
            harness
                .db
                .scheduler
                .deployment(name)
                .is_some_and(|d| d.tasks.iter().all(|t| t.state == TaskState::Running))
        },
        TIMEOUT,
    )
    .await;
}

async fn next(stream: &mut ResultStream) -> Option<SqlResult> {
    tokio::time::timeout(TIMEOUT, stream.message())
        .await
        .expect("result within timeout")
        .expect("result")
}

async fn sql_error(harness: &Harness, sql: &str) -> String {
    match harness.try_sql(sql).await {
        Err(ClientError::Sql(message)) => message,
        other => panic!("{sql}: expected an sql error, got {other:?}"),
    }
}

#[tokio::test]
async fn creates_one_task_per_row_and_drop_deploy_stops_them_all() {
    let harness = Harness::start(2).await;
    let path = write_fixture(&harness, "api_deployments.json", API_DEPLOYMENTS);

    let results = harness.sql(&deploy_sql(&path, "apis", " limit 100;")).await;
    assert_eq!(deploy_result(&results), ("apis".to_string(), 3));

    let info = harness.db.scheduler.deployment("apis").unwrap();
    assert_eq!(info.function, "tagged");
    assert_eq!(info.tasks.len(), 3);
    let mut args: Vec<_> = info.tasks.iter().map(|t| t.args.clone()).collect();
    args.sort_by_key(|a| format!("{a:?}"));
    let minutes =
        |m: i64| ScalarValue::Interval(IntervalMonthDayNano::new(0, 0, m * 60_000_000_000));
    assert_eq!(
        args,
        vec![
            vec![
                ScalarValue::Utf8("http://a.example".into()),
                ScalarValue::Int64(50),
                minutes(5),
            ],
            vec![
                ScalarValue::Utf8("http://b.example".into()),
                ScalarValue::Int64(50),
                minutes(1),
            ],
            vec![
                ScalarValue::Utf8("http://c.example".into()),
                ScalarValue::Int64(50),
                ScalarValue::Interval(IntervalMonthDayNano::new(0, 0, 30_000_000_000)),
            ],
        ]
    );
    wait_all_running(&harness, "apis").await;

    // A live tail of the deployment receives data from every task.
    let mut stream = harness
        .client
        .execute("select tag from deploy.apis")
        .await
        .expect("execute");
    match next(&mut stream).await {
        Some(SqlResult::Schema(_)) => {}
        other => panic!("expected a schema, got {other:?}"),
    }
    let mut seen = BTreeSet::new();
    while seen.len() < 3 {
        match next(&mut stream).await {
            Some(SqlResult::Batch(batch)) => {
                let tags = batch.column(0).as_string::<i32>();
                seen.extend(tags.iter().flatten().map(str::to_string));
            }
            other => panic!("expected a batch, got {other:?}"),
        }
    }
    assert_eq!(seen, task_tags(&harness, "apis"));
    drop(stream);

    // `drop deploy` stops every task.
    harness.sql("drop deploy apis").await;
    assert!(harness.db.scheduler.deployment("apis").is_none());
    wait_until(
        || {
            harness
                .worker_ids
                .iter()
                .all(|w| harness.db.registry.get(*w).unwrap().running_tasks == 0)
        },
        TIMEOUT,
    )
    .await;

    harness.shutdown().await;
}

#[tokio::test]
async fn limit_caps_the_number_of_tasks() {
    let harness = Harness::start(1).await;
    let path = write_fixture(&harness, "api_deployments.json", API_DEPLOYMENTS);

    let results = harness.sql(&deploy_sql(&path, "two", " limit 2")).await;
    assert_eq!(deploy_result(&results), ("two".to_string(), 2));
    assert_eq!(
        harness.db.scheduler.deployment("two").unwrap().tasks.len(),
        2
    );
    wait_all_running(&harness, "two").await;

    harness.shutdown().await;
}

#[tokio::test]
async fn a_bad_row_fails_the_whole_statement() {
    let harness = Harness::start(1).await;
    let bad_period = write_fixture(
        &harness,
        "bad_period.json",
        r#"[
          {"url": "http://a.example", "rate": 50, "period": "5 minutes", "enabled": true},
          {"url": "http://b.example", "rate": 50, "period": "soon", "enabled": true}
        ]"#,
    );
    let null_rate = write_fixture(
        &harness,
        "null_rate.json",
        r#"[
          {"url": "http://a.example", "rate": 50, "period": "5 minutes", "enabled": true},
          {"url": "http://b.example", "period": "5 minutes", "enabled": true}
        ]"#,
    );
    let all = write_fixture(&harness, "api_deployments.json", API_DEPLOYMENTS);

    let message = sql_error(&harness, &deploy_sql(&bad_period, "bad", "")).await;
    assert!(
        message.starts_with(
            "row 2: argument 3 of tagged must be an interval, got invalid value soon: "
        ),
        "{message}"
    );
    let message = sql_error(&harness, &deploy_sql(&null_rate, "bad", "")).await;
    assert_eq!(
        message,
        "row 2: argument 2 of tagged must be an integer, got null"
    );
    // Zero rows.
    let message = sql_error(
        &harness,
        &format!(
            "select deploy(tagged(c.url, c.rate, c.period), 'bad') from read_files('{}') as c \
             where c.rate > 1000",
            all.display()
        ),
    )
    .await;
    assert_eq!(
        message,
        "select deploy(...) for bad selected no rows, so no deployment was created"
    );
    // A column of the wrong type.
    let message = sql_error(
        &harness,
        &format!(
            "select deploy(tagged(c.url, c.url, c.period), 'bad') from read_files('{}') as c",
            all.display()
        ),
    )
    .await;
    assert_eq!(
        message,
        "row 1: argument 2 of tagged must be an integer, got Utf8 http://a.example"
    );
    // Wrong arg count and unknown functions.
    let message = sql_error(
        &harness,
        &format!(
            "select deploy(tagged(c.url, c.rate), 'bad') from read_files('{}') as c",
            all.display()
        ),
    )
    .await;
    assert_eq!(message, "function tagged expects 3 argument(s), got 2");
    let message = sql_error(
        &harness,
        &format!(
            "select deploy(nope(c.url), 'bad') from read_files('{}') as c",
            all.display()
        ),
    )
    .await;
    assert_eq!(message, "no connected worker has registered function nope");
    assert!(harness.db.scheduler.deployments().is_empty());
    assert!(harness.db.catalog.deployment("bad").unwrap().is_none());

    // The name must not exist yet.
    harness.sql("deploy counter(10) as taken").await;
    let message = sql_error(&harness, &deploy_sql(&all, "taken", "")).await;
    assert_eq!(message, "deployment taken already exists");
    assert_eq!(
        harness
            .db
            .scheduler
            .deployment("taken")
            .unwrap()
            .tasks
            .len(),
        1
    );

    harness.shutdown().await;
}
