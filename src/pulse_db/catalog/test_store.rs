use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use uuid::Uuid;

use super::*;
use crate::pkg::test_utils::*;

/// Clock whose time is set by the test.
struct ManualClock(AtomicI64);

impl ManualClock {
    fn new(now: i64) -> Arc<Self> {
        Arc::new(Self(AtomicI64::new(now)))
    }

    fn set(&self, now: i64) {
        self.0.store(now, Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now_micros(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

fn function(name: &str) -> Function {
    Function {
        name: name.to_string(),
        arg_types: vec![ArgType::Int64, ArgType::Utf8],
        input_schema: Some(test_schema()),
        output_schema: Some(test_schema()),
    }
}

fn deployment(name: &str) -> Deployment {
    Deployment {
        name: name.to_string(),
        function: "gen".to_string(),
        tasks: vec![
            Task {
                task_id: Uuid::new_v4(),
                args: vec![ScalarValue::Int64(1), ScalarValue::Utf8("a".to_string())],
                state: TaskState::Running,
                worker: Some("worker-1".to_string()),
            },
            Task {
                task_id: Uuid::new_v4(),
                args: vec![ScalarValue::Int64(2), ScalarValue::Utf8("b".to_string())],
                state: TaskState::Pending,
                worker: None,
            },
        ],
    }
}

fn query(id: &str) -> StreamingQuery {
    StreamingQuery {
        id: id.to_string(),
        sql: "insert into deploy.d select * from t".to_string(),
        kind: QueryKind::StreamingInsert,
        query_start_ts: 1_700_000_000_000_000,
        sources: vec![QueryEndpoint::Table("t".to_string())],
        target: QueryEndpoint::Deployment("d".to_string()),
        cursors: BTreeMap::new(),
    }
}

#[test]
fn load_without_manifest_is_empty() {
    let ctx = TestContext::new();
    let dir = ctx.temp_dir().join("data");
    let catalog = Catalog::load(&dir).unwrap();
    assert_eq!(catalog.snapshot().unwrap(), CatalogState::default());
    assert!(dir.is_dir());
    assert!(!catalog.manifest_path().exists());
}

#[test]
fn leftover_tmp_file_is_ignored() {
    let ctx = TestContext::new();
    let dir = ctx.temp_dir();
    std::fs::write(dir.join(MANIFEST_TMP_FILE), b"{ not json").unwrap();
    let catalog = Catalog::load(dir).unwrap();
    assert_eq!(catalog.snapshot().unwrap(), CatalogState::default());

    // A stray temp file next to a valid manifest is also ignored.
    catalog.create_deployment(deployment("d")).unwrap();
    std::fs::write(dir.join(MANIFEST_TMP_FILE), b"{ not json").unwrap();
    let reloaded = Catalog::load(dir).unwrap();
    assert_eq!(reloaded.snapshot().unwrap(), catalog.snapshot().unwrap());
}

#[test]
fn every_mutation_is_persisted_without_tmp_file() {
    let ctx = TestContext::new();
    let dir = ctx.temp_dir();
    let catalog = Catalog::load(dir).unwrap();
    catalog
        .create_table(Table::new("t", test_schema(), true))
        .unwrap();
    assert!(dir.join(MANIFEST_FILE).exists());
    assert!(!dir.join(MANIFEST_TMP_FILE).exists());
    let on_disk: CatalogState =
        serde_json::from_slice(&std::fs::read(dir.join(MANIFEST_FILE)).unwrap()).unwrap();
    assert_eq!(on_disk, catalog.snapshot().unwrap());
}

#[test]
fn save_then_load_round_trips_every_entity() {
    let ctx = TestContext::new();
    let dir = ctx.temp_dir();
    let catalog = Catalog::load_with_clock(dir, ManualClock::new(100)).unwrap();

    assert!(catalog.register_function(function("gen")).unwrap());
    let mut no_schemas = function("sink");
    no_schemas.input_schema = None;
    no_schemas.output_schema = None;
    assert!(catalog.register_function(no_schemas).unwrap());
    catalog.create_deployment(deployment("d")).unwrap();
    catalog
        .create_table(Table::new("t", test_schema(), true))
        .unwrap();
    catalog
        .append_commit("t", vec!["tables/t/a.parquet".to_string()], 10)
        .unwrap();
    catalog
        .append_commit(
            "t",
            vec![
                "tables/t/b.parquet".to_string(),
                "tables/t/c.parquet".to_string(),
            ],
            20,
        )
        .unwrap();
    catalog.create_query(query("q1")).unwrap();
    catalog.set_query_cursor("q1", "t", 2).unwrap();

    let before = catalog.snapshot().unwrap();
    assert_eq!(before.functions.len(), 2);
    assert_eq!(before.deployments.len(), 1);
    assert_eq!(before.tables["t"].commits.len(), 2);
    assert_eq!(before.queries["q1"].cursors["t"], 2);

    drop(catalog);
    let reloaded = Catalog::load(dir).unwrap();
    assert_eq!(reloaded.snapshot().unwrap(), before);
    assert_eq!(reloaded.table("t").unwrap().unwrap().schema, test_schema());
}

#[test]
fn drops_are_persisted() {
    let ctx = TestContext::new();
    let dir = ctx.temp_dir();
    let catalog = Catalog::load(dir).unwrap();
    catalog.register_function(function("gen")).unwrap();
    catalog.create_deployment(deployment("d")).unwrap();
    catalog
        .create_table(Table::new("t", test_schema(), true))
        .unwrap();
    catalog.create_query(query("q1")).unwrap();

    catalog.drop_query("q1").unwrap();
    catalog.drop_table("t").unwrap();
    catalog.drop_deployment("d").unwrap();
    catalog.drop_function("gen").unwrap();

    let reloaded = Catalog::load(dir).unwrap();
    assert_eq!(reloaded.snapshot().unwrap(), CatalogState::default());

    assert!(matches!(
        catalog.drop_query("q1"),
        Err(CatalogError::QueryNotFound(_))
    ));
    assert!(matches!(
        catalog.drop_table("t"),
        Err(CatalogError::TableNotFound(_))
    ));
    assert!(matches!(
        catalog.drop_deployment("d"),
        Err(CatalogError::DeploymentNotFound(_))
    ));
    assert!(matches!(
        catalog.drop_function("gen"),
        Err(CatalogError::FunctionNotFound(_))
    ));
}

#[test]
fn commit_seq_increments_per_table() {
    let ctx = TestContext::new();
    let catalog = Catalog::load_with_clock(ctx.temp_dir(), ManualClock::new(10)).unwrap();
    catalog
        .create_table(Table::new("a", test_schema(), true))
        .unwrap();
    catalog
        .create_table(Table::new("b", test_schema(), true))
        .unwrap();

    let seqs: Vec<u64> = ["a", "a", "b", "a", "b"]
        .iter()
        .map(|t| catalog.append_commit(t, vec![], 1).unwrap().commit_seq)
        .collect();
    assert_eq!(seqs, vec![1, 2, 1, 3, 2]);

    assert!(matches!(
        catalog.append_commit("missing", vec![], 1),
        Err(CatalogError::TableNotFound(_))
    ));
}

#[test]
fn commit_ts_never_decreases_when_clock_goes_backwards() {
    let ctx = TestContext::new();
    let clock = ManualClock::new(1_000);
    let catalog = Catalog::load_with_clock(ctx.temp_dir(), clock.clone()).unwrap();
    catalog
        .create_table(Table::new("t", test_schema(), true))
        .unwrap();

    let c1 = catalog.append_commit("t", vec![], 1).unwrap();
    assert_eq!(c1.commit_ts, 1_000);

    clock.set(500);
    let c2 = catalog.append_commit("t", vec![], 1).unwrap();
    assert_eq!(c2.commit_ts, 1_000);

    clock.set(2_000);
    let c3 = catalog.append_commit("t", vec![], 1).unwrap();
    assert_eq!(c3.commit_ts, 2_000);

    clock.set(1_500);
    let c4 = catalog.append_commit("t", vec![], 1).unwrap();
    assert_eq!(c4.commit_ts, 2_000);

    // The guarantee also holds across a reload.
    let reloaded = Catalog::load_with_clock(ctx.temp_dir(), ManualClock::new(0)).unwrap();
    let c5 = reloaded.append_commit("t", vec![], 1).unwrap();
    assert_eq!((c5.commit_seq, c5.commit_ts), (5, 2_000));
}

#[test]
fn duplicates_are_rejected() {
    let ctx = TestContext::new();
    let catalog = Catalog::load(ctx.temp_dir()).unwrap();

    catalog.create_deployment(deployment("d")).unwrap();
    assert!(matches!(
        catalog.create_deployment(deployment("d")),
        Err(CatalogError::DeploymentExists(_))
    ));

    catalog
        .create_table(Table::new("t", test_schema(), true))
        .unwrap();
    let other = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    assert!(matches!(
        catalog.create_table(Table::new("t", other, true)),
        Err(CatalogError::TableExists(_))
    ));

    catalog.create_query(query("q1")).unwrap();
    assert!(matches!(
        catalog.create_query(query("q1")),
        Err(CatalogError::QueryExists(_))
    ));

    // The rejected mutations left the original entities in place.
    let state = catalog.snapshot().unwrap();
    assert_eq!(state.tables["t"].schema, test_schema());
    assert_eq!(state.deployments.len(), 1);
    assert_eq!(state.queries.len(), 1);
}

#[test]
fn function_registration_checks_signature() {
    let ctx = TestContext::new();
    let catalog = Catalog::load(ctx.temp_dir()).unwrap();
    assert!(catalog.register_function(function("gen")).unwrap());
    // Identical signature: accepted, nothing changes.
    assert!(!catalog.register_function(function("gen")).unwrap());

    let mut different = function("gen");
    different.arg_types = vec![ArgType::Bool];
    assert!(matches!(
        catalog.register_function(different),
        Err(CatalogError::FunctionSignatureConflict(_))
    ));
    assert_eq!(catalog.function("gen").unwrap().unwrap(), function("gen"));
}

#[test]
fn failed_save_leaves_state_unchanged() {
    let ctx = TestContext::new();
    let dir = ctx.temp_dir();
    let catalog = Catalog::load(dir).unwrap();
    catalog
        .create_table(Table::new("t", test_schema(), true))
        .unwrap();

    // A directory in place of the temp file makes the write fail.
    std::fs::create_dir(dir.join(MANIFEST_TMP_FILE)).unwrap();
    assert!(matches!(
        catalog.create_table(Table::new("u", test_schema(), true)),
        Err(CatalogError::Io(_))
    ));
    assert!(catalog.table("u").unwrap().is_none());
    std::fs::remove_dir(dir.join(MANIFEST_TMP_FILE)).unwrap();

    let reloaded = Catalog::load(dir).unwrap();
    assert_eq!(reloaded.snapshot().unwrap(), catalog.snapshot().unwrap());
}

#[test]
fn drop_function_if_unused_keeps_functions_in_use() {
    let ctx = TestContext::new();
    let catalog = Catalog::load(ctx.temp_dir()).unwrap();
    catalog.register_function(function("gen")).unwrap();
    catalog.create_deployment(deployment("d")).unwrap();
    assert!(!catalog.drop_function_if_unused("gen").unwrap());
    assert!(catalog.function("gen").unwrap().is_some());

    catalog.drop_deployment("d").unwrap();
    assert!(catalog.drop_function_if_unused("gen").unwrap());
    assert!(catalog.function("gen").unwrap().is_none());
    assert!(!catalog.drop_function_if_unused("gen").unwrap());
    let reloaded = Catalog::load(ctx.temp_dir()).unwrap();
    assert!(reloaded.function("gen").unwrap().is_none());
}

#[test]
fn create_deployment_with_function_records_both() {
    let ctx = TestContext::new();
    let catalog = Catalog::load(ctx.temp_dir()).unwrap();
    catalog
        .create_deployment_with_function(function("gen"), deployment("d"))
        .unwrap();
    assert_eq!(catalog.function("gen").unwrap().unwrap(), function("gen"));
    assert!(catalog.deployment("d").unwrap().is_some());

    // Same signature again is fine; a different one is rejected and changes nothing.
    catalog
        .create_deployment_with_function(function("gen"), deployment("e"))
        .unwrap();
    let mut different = function("gen");
    different.arg_types = vec![ArgType::Bool];
    assert!(matches!(
        catalog.create_deployment_with_function(different, deployment("f")),
        Err(CatalogError::FunctionSignatureConflict(_))
    ));
    assert!(matches!(
        catalog.create_deployment_with_function(function("gen"), deployment("d")),
        Err(CatalogError::DeploymentExists(_))
    ));
    assert_eq!(catalog.snapshot().unwrap().deployments.len(), 2);
}

#[test]
fn update_tasks_sets_state_and_worker() {
    let ctx = TestContext::new();
    let catalog = Catalog::load(ctx.temp_dir()).unwrap();
    let d = deployment("d");
    let pending = d.tasks[1].task_id;
    catalog.create_deployment(d).unwrap();
    catalog
        .update_tasks(&[
            TaskUpdate {
                deployment: "d".to_string(),
                task_id: pending,
                state: TaskState::Running,
                worker: Some("w".to_string()),
            },
            // Unknown deployment and task are ignored.
            TaskUpdate {
                deployment: "missing".to_string(),
                task_id: pending,
                state: TaskState::Failed,
                worker: None,
            },
            TaskUpdate {
                deployment: "d".to_string(),
                task_id: Uuid::new_v4(),
                state: TaskState::Failed,
                worker: None,
            },
        ])
        .unwrap();
    let reloaded = Catalog::load(ctx.temp_dir()).unwrap();
    let task = reloaded.deployment("d").unwrap().unwrap().tasks[1].clone();
    assert_eq!(task.state, TaskState::Running);
    assert_eq!(task.worker.as_deref(), Some("w"));
}

#[test]
fn create_query_rejects_loops() {
    let ctx = TestContext::new();
    let catalog = Catalog::load(ctx.temp_dir()).unwrap();
    // q1 is t -> deploy.d; deploy.d -> t closes a loop through the table.
    catalog.create_query(query("q1")).unwrap();
    let mut closing = query("q2");
    closing.sources = vec![QueryEndpoint::Deployment("d".to_string())];
    closing.target = QueryEndpoint::Table("t".to_string());
    let err = catalog.create_query(closing).unwrap_err();
    assert!(matches!(err, CatalogError::QueryLoop(_)));
    assert_eq!(
        err.to_string(),
        "streaming query would create a loop: deploy.d -> t -> deploy.d"
    );
    assert_eq!(catalog.snapshot().unwrap().queries.len(), 1);
    // Reloading keeps only the accepted query.
    drop(catalog);
    let reloaded = Catalog::load(ctx.temp_dir()).unwrap();
    assert!(reloaded.query("q2").unwrap().is_none());
}
