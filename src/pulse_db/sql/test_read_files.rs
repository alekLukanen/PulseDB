use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::{Array, AsArray, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Float64Type, Int64Type, Schema, SchemaRef};
use parquet::arrow::ArrowWriter;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::executor::{SqlEngine, SqlError, SqlOutput};
use super::planner::{BatchSource, PlanError, SourceRef, SourceResolver};
use super::read_files::*;
use crate::pkg::test_utils::TestContext;
use crate::pulse_db::catalog::Catalog;
use crate::pulse_db::exchange::{ExchangeRegistry, DEFAULT_SUBSCRIBER_BUFFER_BATCHES};
use crate::pulse_db::scheduler::registry::WorkerRegistry;
use crate::pulse_db::scheduler::task_scheduler::{SchedulerConfig, TaskScheduler};
use crate::pulse_db::storage::TableStorage;

struct Fixture {
    ctx: TestContext,
    engine: SqlEngine,
}

impl Fixture {
    /// An engine whose relative `read_files` paths resolve against `files()`.
    fn new() -> Self {
        let ctx = TestContext::new();
        let data = ctx.temp_dir().join("data");
        std::fs::create_dir_all(&data).unwrap();
        std::fs::create_dir_all(ctx.temp_dir().join("files")).unwrap();
        let catalog = Arc::new(Catalog::load(&data).unwrap());
        let registry = WorkerRegistry::with_catalog(catalog.clone());
        let scheduler = TaskScheduler::new(
            registry,
            catalog.clone(),
            Arc::new(ExchangeRegistry::new(DEFAULT_SUBSCRIBER_BUFFER_BATCHES)),
            SchedulerConfig::default(),
        );
        let storage = Arc::new(TableStorage::new(catalog).unwrap());
        let engine = SqlEngine::new(scheduler, storage)
            .with_read_files_base_dir(ctx.temp_dir().join("files"));
        Self { ctx, engine }
    }

    fn files(&self) -> PathBuf {
        self.ctx.temp_dir().join("files")
    }

    /// Writes `contents` to `files()/<name>`, creating parent directories.
    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.files().join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, contents).unwrap();
        path
    }

    /// Writes `batch` as a Parquet file at `files()/<name>`.
    fn write_parquet(&self, name: &str, batch: &RecordBatch) -> PathBuf {
        let path = self.files().join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let file = std::fs::File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
        path
    }

    async fn run(&self, sql: &str) -> (Vec<SqlOutput>, Result<(), SqlError>) {
        let (tx, mut rx) = mpsc::channel(64);
        let res = self
            .engine
            .execute(sql, &tx, &CancellationToken::new())
            .await;
        drop(tx);
        let mut out = Vec::new();
        while let Some(o) = rx.recv().await {
            out.push(o);
        }
        (out, res)
    }

    /// Runs a `select` that must succeed; returns its schema and batches.
    async fn select(&self, sql: &str) -> (SchemaRef, Vec<RecordBatch>) {
        let (out, res) = self.run(sql).await;
        res.unwrap_or_else(|e| panic!("{sql}: {e}"));
        result(&out)
    }

    /// Runs a statement that must fail; returns the error message.
    async fn error(&self, sql: &str) -> String {
        let (_, res) = self.run(sql).await;
        match res {
            Ok(()) => panic!("{sql}: expected an error"),
            Err(e) => e.to_string(),
        }
    }
}

fn result(out: &[SqlOutput]) -> (SchemaRef, Vec<RecordBatch>) {
    let SqlOutput::Schema(schema) = &out[0] else {
        panic!("expected a schema first, got {out:?}");
    };
    let batches = out[1..]
        .iter()
        .map(|o| match o {
            SqlOutput::Batch(b) => b.clone(),
            other => panic!("expected a batch, got {other:?}"),
        })
        .collect();
    (schema.clone(), batches)
}

fn ints(batches: &[RecordBatch], column: &str) -> Vec<Option<i64>> {
    batches
        .iter()
        .flat_map(|b| {
            b.column_by_name(column)
                .unwrap()
                .as_primitive::<Int64Type>()
                .iter()
                .collect::<Vec<_>>()
        })
        .collect()
}

fn strings(batches: &[RecordBatch], column: &str) -> Vec<Option<String>> {
    batches
        .iter()
        .flat_map(|b| {
            b.column_by_name(column)
                .unwrap()
                .as_string::<i32>()
                .iter()
                .map(|s| s.map(str::to_string))
                .collect::<Vec<_>>()
        })
        .collect()
}

fn names(schema: &Schema) -> Vec<&str> {
    schema.fields().iter().map(|f| f.name().as_str()).collect()
}

fn some(values: &[i64]) -> Vec<Option<i64>> {
    values.iter().copied().map(Some).collect()
}

fn ids_batch(ids: &[i64], names: &[&str]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(names.to_vec())),
        ],
    )
    .unwrap()
}

#[tokio::test]
async fn reads_a_json_array() {
    let f = Fixture::new();
    f.write(
        "config/api_deployments.json",
        r#"[
            {"name": "a", "url": "http://a", "replicas": 1},
            {"name": "b", "url": "http://b", "replicas": 2, "extra": true},
            {
                "name": "c",
                "url": null,
                "replicas": 3
            }
        ]"#,
    );

    let (schema, batches) = f
        .select("select * from read_files('config/api_deployments.json')")
        .await;
    // JSON inference orders an object's keys by name; later keys are appended.
    assert_eq!(names(&schema), ["name", "replicas", "url", "extra"]);
    assert_eq!(schema.field(0).data_type(), &DataType::Utf8);
    assert_eq!(schema.field(1).data_type(), &DataType::Int64);
    assert_eq!(schema.field(3).data_type(), &DataType::Boolean);
    assert_eq!(
        strings(&batches, "url"),
        [Some("http://a".into()), Some("http://b".into()), None]
    );
    assert_eq!(ints(&batches, "replicas"), some(&[1, 2, 3]));
    let extra: Vec<Option<bool>> = batches
        .iter()
        .flat_map(|b| b.column(3).as_boolean().iter().collect::<Vec<_>>())
        .collect();
    assert_eq!(extra, [None, Some(true), None]);
}

#[tokio::test]
async fn reads_ndjson_and_jsonl() {
    let f = Fixture::new();
    f.write(
        "events.ndjson",
        "{\"id\": 1, \"v\": 1.5}\n\n{\"id\": 2, \"v\": 2}\n{\"id\": 3}\n",
    );
    f.write("more.JSONL", "{\"id\": 10, \"v\": 0.5}\n");

    let (schema, batches) = f
        .select("select id, v from read_files('events.ndjson')")
        .await;
    assert_eq!(schema.field(1).data_type(), &DataType::Float64);
    assert_eq!(ints(&batches, "id"), some(&[1, 2, 3]));
    let v: Vec<Option<f64>> = batches
        .iter()
        .flat_map(|b| {
            b.column(1)
                .as_primitive::<Float64Type>()
                .iter()
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(v, [Some(1.5), Some(2.0), None]);

    let (_, batches) = f.select("select id from read_files('more.JSONL')").await;
    assert_eq!(ints(&batches, "id"), some(&[10]));
}

#[tokio::test]
async fn reads_a_parquet_file() {
    let f = Fixture::new();
    let path = f.write_parquet("t.parquet", &ids_batch(&[1, 2, 3], &["a", "b", "c"]));

    // Absolute paths are used as given.
    let sql = format!("select name, id from read_files('{}')", path.display());
    let (schema, batches) = f.select(&sql).await;
    assert_eq!(names(&schema), ["name", "id"]);
    assert!(!schema.field(1).is_nullable());
    assert_eq!(ints(&batches, "id"), some(&[1, 2, 3]));
    assert_eq!(
        strings(&batches, "name"),
        [Some("a".into()), Some("b".into()), Some("c".into())]
    );
}

#[tokio::test]
async fn a_glob_reads_every_matching_file_in_path_order() {
    let f = Fixture::new();
    f.write("logs/b.json", r#"[{"id": 3}, {"id": 4}]"#);
    f.write("logs/a.json", r#"[{"id": 1}, {"id": 2}]"#);
    f.write("logs/c.ndjson", "{\"id\": 5}\n");
    f.write_parquet("logs/d.parquet", &ids_batch(&[6], &["six"]));
    f.write("logs/ignored.txt", "not matched");
    std::fs::create_dir_all(f.files().join("logs/sub.json")).unwrap();

    let (schema, batches) = f.select("select * from read_files('logs/*.json')").await;
    assert_eq!(names(&schema), ["id"]);
    assert_eq!(ints(&batches, "id"), some(&[1, 2, 3, 4]));

    // Mixed formats merge: `name` is only in the Parquet file, so it is nullable.
    let (schema, batches) = f.select("select * from read_files('logs/[a-d].*')").await;
    assert_eq!(names(&schema), ["id", "name"]);
    assert!(schema.field(0).is_nullable());
    assert!(schema.field(1).is_nullable());
    assert_eq!(ints(&batches, "id"), some(&[1, 2, 3, 4, 5, 6]));
    assert_eq!(
        strings(&batches, "name"),
        [None, None, None, None, None, Some("six".into())]
    );

    // `**` matches nested directories.
    f.write("logs/nested/e.json", r#"[{"id": 7}]"#);
    let (_, batches) = f
        .select("select id from read_files('logs/**/e.json')")
        .await;
    assert_eq!(ints(&batches, "id"), some(&[7]));
}

#[tokio::test]
async fn where_limit_and_alias_work() {
    let f = Fixture::new();
    f.write(
        "config/api.json",
        r#"[
            {"url": "http://a", "port": 1},
            {"url": "http://b", "port": 2},
            {"url": "http://c", "port": 3},
            {"url": "http://d", "port": 4}
        ]"#,
    );

    let (schema, batches) = f
        .select(
            "select config.url as u from read_files('config/api.json') as config \
             where config.port > 1 limit 2",
        )
        .await;
    assert_eq!(names(&schema), ["u"]);
    assert_eq!(
        strings(&batches, "u"),
        [Some("http://b".into()), Some("http://c".into())]
    );

    let err = f
        .error("select other.url from read_files('config/api.json') as config")
        .await;
    assert!(err.contains("unknown qualifier other"), "{err}");
}

#[tokio::test]
async fn compatible_schemas_merge() {
    let f = Fixture::new();
    f.write("m/a.json", r#"[{"x": 1, "y": null}]"#);
    f.write("m/b.json", r#"[{"x": 2.5, "y": "s", "z": 1}]"#);

    let (schema, batches) = f.select("select * from read_files('m/*')").await;
    assert_eq!(names(&schema), ["x", "y", "z"]);
    assert_eq!(schema.field(0).data_type(), &DataType::Float64);
    assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
    let x: Vec<Option<f64>> = batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_primitive::<Float64Type>()
                .iter()
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(x, [Some(1.0), Some(2.5)]);
    assert_eq!(strings(&batches, "y"), [None, Some("s".into())]);
    assert_eq!(ints(&batches, "z"), [None, Some(1)]);

    // A Parquet int64 column widens to float64 when a JSON file has floats.
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![7]))],
    )
    .unwrap();
    f.write_parquet("w/a.parquet", &batch);
    f.write("w/b.json", r#"[{"x": 0.5}]"#);
    let (schema, batches) = f.select("select x from read_files('w/*')").await;
    assert_eq!(schema.field(0).data_type(), &DataType::Float64);
    let x = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap()
        .value(0);
    assert_eq!(x, 7.0);
}

#[tokio::test]
async fn incompatible_schemas_are_an_error() {
    let f = Fixture::new();
    f.write("bad/a.json", r#"[{"id": 1}]"#);
    f.write("bad/b.ndjson", "{\"id\": \"one\"}\n");

    let err = f.error("select * from read_files('bad/*')").await;
    assert!(err.contains("incompatible schemas"), "{err}");
    assert!(err.contains("column id is Int64"), "{err}");
    assert!(err.contains("a.json"), "{err}");
    assert!(err.contains("b.ndjson"), "{err}");

    f.write_parquet("bad2/a.parquet", &ids_batch(&[1], &["a"]));
    f.write("bad2/b.json", r#"[{"name": true}]"#);
    let err = f.error("select * from read_files('bad2/*')").await;
    assert!(err.contains("incompatible schemas: column name"), "{err}");
}

#[tokio::test]
async fn missing_paths_and_bad_files_are_errors() {
    let f = Fixture::new();
    let err = f.error("select * from read_files('nope.json')").await;
    assert_eq!(err, "source error: read_files: no files match 'nope.json'");
    let err = f.error("select * from read_files('nope/*.parquet')").await;
    assert!(err.contains("no files match 'nope/*.parquet'"), "{err}");

    f.write("data.csv", "a,b\n1,2\n");
    let err = f.error("select * from read_files('data.csv')").await;
    assert!(err.contains("unsupported file extension"), "{err}");

    f.write("object.json", r#"{"id": 1}"#);
    let err = f.error("select * from read_files('object.json')").await;
    assert!(err.contains("expected a JSON array of objects"), "{err}");

    f.write("scalars.json", "[1, 2]");
    let err = f.error("select * from read_files('scalars.json')").await;
    assert!(err.contains("expected a JSON array of objects"), "{err}");

    f.write("broken.json", "[{");
    let err = f.error("select * from read_files('broken.json')").await;
    assert!(err.contains("broken.json"), "{err}");

    f.write("broken.parquet", "not parquet");
    let err = f.error("select * from read_files('broken.parquet')").await;
    assert!(err.contains("broken.parquet"), "{err}");

    let err = f.error("select * from read_files('[')").await;
    assert!(err.contains("invalid glob pattern"), "{err}");

    for sql in [
        "select * from read_files()",
        "select * from read_files(1)",
        "select * from read_files('a.json', 'b.json')",
    ] {
        let err = f.error(sql).await;
        assert!(err.contains("one string literal argument"), "{sql}: {err}");
    }
}

#[tokio::test]
async fn files_are_read_one_at_a_time() {
    let ctx = TestContext::new();
    let dir: &Path = ctx.temp_dir();
    std::fs::write(dir.join("a.json"), r#"[{"id": 1}]"#).unwrap();
    std::fs::write(dir.join("b.json"), r#"[{"id": 2}]"#).unwrap();

    let resolver = ReadFiles::with_base_dir(dir);
    let source = SourceRef::TableFunction {
        name: READ_FILES.into(),
        args: vec![sqlparser::ast::Expr::value(
            sqlparser::ast::Value::SingleQuotedString("*.json".into()),
        )],
    };
    let mut source = resolver.resolve(&source).await.unwrap();
    let batch = source.next_batch().await.unwrap().unwrap();
    assert_eq!(batch.num_rows(), 1);
    // The second file is read only when its batches are needed, so removing it now errors.
    std::fs::remove_file(dir.join("b.json")).unwrap();
    let err = source.next_batch().await.unwrap_err();
    assert!(matches!(err, PlanError::Source(_)), "{err}");

    let other = SourceRef::Table { name: "t".into() };
    let err = resolver.resolve(&other).await.err().unwrap();
    assert!(matches!(err, PlanError::UnknownSource(_)), "{err}");
}

#[test]
fn formats_are_chosen_by_extension() {
    for (path, format) in [
        ("a.parquet", Some(FileFormat::Parquet)),
        ("a.PARQUET", Some(FileFormat::Parquet)),
        ("a.json", Some(FileFormat::JsonArray)),
        ("a.jsonl", Some(FileFormat::JsonLines)),
        ("a.ndjson", Some(FileFormat::JsonLines)),
        ("a.csv", None),
        ("a", None),
    ] {
        assert_eq!(FileFormat::for_path(Path::new(path)), format, "{path}");
    }
}
