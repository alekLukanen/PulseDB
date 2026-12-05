use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use tokio_util::sync::CancellationToken;

use super::config::{LogLevel, WorkerConfig};
use super::instance::Worker;
use super::registry::*;
use crate::pulse_worker::function::*;

struct Named(&'static str);

#[tonic::async_trait]
impl TaskFunction for Named {
    fn name(&self) -> &str {
        self.0
    }

    fn arg_types(&self) -> Vec<ArgType> {
        vec![]
    }

    fn output_schema(&self) -> Option<SchemaRef> {
        None
    }

    fn input_schema(&self) -> Option<SchemaRef> {
        None
    }

    async fn run(
        &self,
        _ctx: TaskContext,
        _args: Vec<ScalarValue>,
        _ct: CancellationToken,
    ) -> Result<(), TaskError> {
        Ok(())
    }
}

fn config() -> WorkerConfig {
    WorkerConfig {
        log_level: LogLevel::INFO,
        server_address: "http://127.0.0.1:7001".to_string(),
        name: "test".to_string(),
        max_tasks: 8,
        task_stop_grace_ms: 10000,
    }
}

#[test]
fn registry_registers_and_lists_functions() {
    let mut registry = FunctionRegistry::new();
    assert!(registry.is_empty());
    registry.register(Arc::new(Named("b"))).unwrap();
    registry.register(Arc::new(Named("a"))).unwrap();
    assert_eq!(registry.len(), 2);
    assert_eq!(registry.get("a").unwrap().name(), "a");
    assert!(registry.get("c").is_none());
    let names: Vec<_> = registry.signatures().into_iter().map(|s| s.name).collect();
    assert_eq!(names, vec!["a", "b"]);
}

#[test]
fn registry_rejects_duplicate_name() {
    let mut registry = FunctionRegistry::new();
    registry.register(Arc::new(Named("f"))).unwrap();
    let err = registry.register(Arc::new(Named("f"))).unwrap_err();
    assert_eq!(err, RegistryError::DuplicateFunction("f".to_string()));
    assert_eq!(registry.len(), 1);
}

#[test]
fn registry_rejects_empty_name() {
    let mut registry = FunctionRegistry::new();
    let err = registry.register(Arc::new(Named(""))).unwrap_err();
    assert_eq!(err, RegistryError::EmptyName);
}

#[test]
fn worker_register_chains() {
    let worker = Worker::new(config())
        .register(Arc::new(Named("a")))
        .unwrap()
        .register(Arc::new(Named("b")))
        .unwrap();
    assert_eq!(worker.registry().len(), 2);
}

#[test]
fn worker_register_rejects_duplicate_name() {
    let err = Worker::new(config())
        .register(Arc::new(Named("a")))
        .unwrap()
        .register(Arc::new(Named("a")))
        .err()
        .unwrap();
    assert_eq!(err, RegistryError::DuplicateFunction("a".to_string()));
}
