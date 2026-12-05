use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::registry::*;
use crate::pulse_db::rpc::v1::convert::TaskState;
use crate::pulse_db::rpc::v1::proto::pulse::{db_message, DbMessage};
use crate::pulse_worker::function::{ArgType, FunctionSignature, ScalarValue};

fn sig(name: &str, arg_types: Vec<ArgType>) -> FunctionSignature {
    FunctionSignature {
        name: name.to_string(),
        arg_types,
        output_schema: Some(Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]))),
        input_schema: None,
    }
}

type Rx = mpsc::UnboundedReceiver<Result<DbMessage, tonic::Status>>;

fn register(
    registry: &WorkerRegistry,
    functions: Vec<FunctionSignature>,
) -> (Result<uuid::Uuid, RegistryError>, Rx, CancellationToken) {
    let (tx, rx) = mpsc::unbounded_channel();
    let ct = CancellationToken::new();
    let res = registry.register("w".into(), 4, functions, tx, ct.clone());
    (res, rx, ct)
}

#[test]
fn register_lists_worker_and_functions() {
    let registry = WorkerRegistry::new();
    let mut events = registry.subscribe();
    let (id, _rx, _ct) = register(&registry, vec![sig("b", vec![]), sig("a", vec![])]);
    let id = id.unwrap();
    let workers = registry.workers();
    assert_eq!(workers.len(), 1);
    assert_eq!(workers[0].id, id);
    assert_eq!(workers[0].max_tasks, 4);
    let names: Vec<_> = workers[0]
        .functions
        .iter()
        .map(|f| f.name.as_str())
        .collect();
    assert_eq!(names, vec!["a", "b"]);
    assert_eq!(
        events.try_recv().unwrap(),
        RegistryEvent::WorkerRegistered { worker_id: id }
    );
}

#[test]
fn register_rejects_conflicting_signature() {
    let registry = WorkerRegistry::new();
    let (first, _rx1, _ct1) = register(&registry, vec![sig("f", vec![ArgType::Int64])]);
    first.unwrap();
    let (same, _rx2, _ct2) = register(&registry, vec![sig("f", vec![ArgType::Int64])]);
    same.unwrap();
    let (conflict, _rx3, _ct3) = register(&registry, vec![sig("f", vec![ArgType::Utf8])]);
    assert_eq!(
        conflict.unwrap_err(),
        RegistryError::SignatureConflict {
            function: "f".into()
        }
    );
    let mut other_schema = sig("f", vec![ArgType::Int64]);
    other_schema.output_schema = None;
    let (conflict, _rx4, _ct4) = register(&registry, vec![other_schema]);
    assert!(conflict.is_err());
    assert_eq!(registry.workers().len(), 2);
}

#[test]
fn register_rejects_duplicate_and_empty_names() {
    let registry = WorkerRegistry::new();
    let (dup, _rx, _ct) = register(&registry, vec![sig("f", vec![]), sig("f", vec![])]);
    assert_eq!(
        dup.unwrap_err(),
        RegistryError::DuplicateFunction("f".into())
    );
    let (empty, _rx, _ct) = register(&registry, vec![sig("", vec![])]);
    assert_eq!(empty.unwrap_err(), RegistryError::EmptyFunctionName);
    assert!(registry.workers().is_empty());
}

#[test]
fn remove_cancels_session_and_frees_signatures() {
    let registry = WorkerRegistry::new();
    let mut events = registry.subscribe();
    let (id, _rx, ct) = register(&registry, vec![sig("f", vec![ArgType::Int64])]);
    let id = id.unwrap();
    assert!(registry.remove(id));
    assert!(ct.is_cancelled());
    assert!(!registry.remove(id));
    assert!(registry.get(id).is_none());
    events.try_recv().unwrap();
    assert_eq!(
        events.try_recv().unwrap(),
        RegistryEvent::WorkerLost { worker_id: id }
    );
    // No connected worker advertises `f` any more, so a new signature is accepted.
    let (other, _rx, _ct) = register(&registry, vec![sig("f", vec![ArgType::Utf8])]);
    other.unwrap();
}

#[test]
fn start_and_stop_task_send_commands_and_track_status() {
    let registry = WorkerRegistry::new();
    let (id, mut rx, _ct) = register(&registry, vec![sig("f", vec![ArgType::Int64])]);
    let id = id.unwrap();
    let task = uuid::Uuid::new_v4();

    registry
        .start_task(id, task, "dep", "f", &[ScalarValue::Int64(3)])
        .unwrap();
    match rx.try_recv().unwrap().unwrap().msg {
        Some(db_message::Msg::StartTask(s)) => {
            assert_eq!(s.task_id, task.to_string());
            assert_eq!(s.deployment, "dep");
            assert_eq!(s.function, "f");
            assert_eq!(s.args.len(), 1);
        }
        other => panic!("unexpected {other:?}"),
    }
    assert_eq!(registry.get(id).unwrap().running_tasks, 1);

    registry.stop_task(id, task).unwrap();
    match rx.try_recv().unwrap().unwrap().msg {
        Some(db_message::Msg::StopTask(s)) => assert_eq!(s.task_id, task.to_string()),
        other => panic!("unexpected {other:?}"),
    }

    let mut events = registry.subscribe();
    registry.report_task_status(id, task, TaskState::Finished, None);
    assert_eq!(registry.get(id).unwrap().running_tasks, 0);
    assert_eq!(
        events.try_recv().unwrap(),
        RegistryEvent::TaskStatus {
            worker_id: id,
            task_id: task,
            state: TaskState::Finished,
            error: None
        }
    );
}

#[test]
fn start_task_validates_worker_function_and_args() {
    let registry = WorkerRegistry::new();
    let (id, _rx, _ct) = register(&registry, vec![sig("f", vec![ArgType::Int64])]);
    let id = id.unwrap();
    let task = uuid::Uuid::new_v4();
    let unknown = uuid::Uuid::new_v4();
    assert_eq!(
        registry.start_task(unknown, task, "d", "f", &[ScalarValue::Int64(1)]),
        Err(RegistryError::UnknownWorker(unknown))
    );
    assert!(matches!(
        registry.start_task(id, task, "d", "g", &[]),
        Err(RegistryError::UnknownFunction { .. })
    ));
    assert!(matches!(
        registry.start_task(id, task, "d", "f", &[ScalarValue::Bool(true)]),
        Err(RegistryError::ArgTypeMismatch { .. })
    ));
    assert_eq!(
        registry.stop_task(unknown, task),
        Err(RegistryError::UnknownWorker(unknown))
    );
}
