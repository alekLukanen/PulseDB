//! Registry of the workers connected over `WorkerSession`.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};

use thiserror::Error;
use tokio::sync::{broadcast, mpsc};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::pulse_db::catalog::Catalog;
use crate::pulse_db::rpc::v1::convert::{scalar_to_proto, TaskState};
use crate::pulse_db::rpc::v1::proto::pulse as proto;
use crate::pulse_db::scheduler::convert::{signature_from_catalog, signature_to_catalog};
use crate::pulse_worker::function::{FunctionSignature, ScalarValue};

/// Capacity of the registry event channel. Slow subscribers miss events (see
/// [`broadcast::Receiver`]).
const EVENT_CAPACITY: usize = 1024;

/// Sends control messages to a worker's session.
pub type SessionSender = mpsc::UnboundedSender<Result<proto::DbMessage, tonic::Status>>;

#[derive(Debug, Error, PartialEq)]
pub enum RegistryError {
    #[error("function name must be non-empty")]
    EmptyFunctionName,
    #[error("function {0} is registered more than once")]
    DuplicateFunction(String),
    #[error("function {function} is already registered with a different signature")]
    SignatureConflict { function: String },
    #[error("worker {0} is not connected")]
    UnknownWorker(uuid::Uuid),
    #[error("worker {worker_id} did not register function {function}")]
    UnknownFunction {
        worker_id: uuid::Uuid,
        function: String,
    },
    #[error("function {function} expects args {expected:?}, got {actual:?}")]
    ArgTypeMismatch {
        function: String,
        expected: Vec<crate::pulse_worker::function::ArgType>,
        actual: Vec<crate::pulse_worker::function::ArgType>,
    },
    #[error("catalog error: {0}")]
    Catalog(String),
}

/// Something that happened in the registry.
#[derive(Debug, Clone, PartialEq)]
pub enum RegistryEvent {
    WorkerRegistered {
        worker_id: uuid::Uuid,
    },
    /// The worker's session ended (stream closed, heartbeat timeout or disconnect).
    WorkerLost {
        worker_id: uuid::Uuid,
    },
    TaskStatus {
        worker_id: uuid::Uuid,
        task_id: uuid::Uuid,
        state: TaskState,
        error: Option<String>,
    },
}

/// Snapshot of a connected worker.
#[derive(Debug, Clone)]
pub struct WorkerInfo {
    pub id: uuid::Uuid,
    pub name: String,
    pub max_tasks: u32,
    /// Registered functions, sorted by name.
    pub functions: Vec<FunctionSignature>,
    /// Tasks started on the worker that have not reported `Finished` or `Failed`.
    pub running_tasks: usize,
}

struct WorkerEntry {
    name: String,
    max_tasks: u32,
    functions: HashMap<String, FunctionSignature>,
    tasks: HashSet<uuid::Uuid>,
    tx: SessionSender,
    session_ct: CancellationToken,
}

/// Connected workers, their functions and running tasks. Cheap to clone.
///
/// With a catalog, registered function signatures are persisted in it, registrations are also
/// checked against the persisted signatures, and a signature is forgotten once no deployment
/// uses it and no connected worker advertises it.
#[derive(Clone)]
pub struct WorkerRegistry {
    workers: Arc<Mutex<HashMap<uuid::Uuid, WorkerEntry>>>,
    events: broadcast::Sender<RegistryEvent>,
    catalog: Option<Arc<Catalog>>,
}

impl Default for WorkerRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// True if both signatures have the same arg types and schema fields.
pub fn same_signature(a: &FunctionSignature, b: &FunctionSignature) -> bool {
    let same_schema = |x: &Option<arrow::datatypes::SchemaRef>,
                       y: &Option<arrow::datatypes::SchemaRef>| match (x, y) {
        (None, None) => true,
        (Some(x), Some(y)) => x.fields() == y.fields(),
        _ => false,
    };
    a.name == b.name
        && a.arg_types == b.arg_types
        && same_schema(&a.input_schema, &b.input_schema)
        && same_schema(&a.output_schema, &b.output_schema)
}

impl WorkerRegistry {
    pub fn new() -> Self {
        let (events, _) = broadcast::channel(EVENT_CAPACITY);
        Self {
            workers: Arc::new(Mutex::new(HashMap::new())),
            events,
            catalog: None,
        }
    }

    /// A registry that persists and checks function signatures in `catalog`.
    pub fn with_catalog(catalog: Arc<Catalog>) -> Self {
        Self {
            catalog: Some(catalog),
            ..Self::new()
        }
    }

    pub fn catalog(&self) -> Option<&Arc<Catalog>> {
        self.catalog.as_ref()
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<uuid::Uuid, WorkerEntry>> {
        self.workers.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn emit(&self, event: RegistryEvent) {
        // An error only means there are no subscribers.
        let _ = self.events.send(event);
    }

    /// Receives every event emitted after this call.
    pub fn subscribe(&self) -> broadcast::Receiver<RegistryEvent> {
        self.events.subscribe()
    }

    /// Adds a worker and returns its new id. Rejects the registration if a function name is
    /// empty or repeated, or a connected worker or the catalog has the same name with a
    /// different signature. New signatures are persisted in the catalog. `session_ct` is
    /// cancelled when the worker is removed or disconnected.
    pub fn register(
        &self,
        name: String,
        max_tasks: u32,
        functions: Vec<FunctionSignature>,
        tx: SessionSender,
        session_ct: CancellationToken,
    ) -> Result<uuid::Uuid, RegistryError> {
        let mut by_name = HashMap::with_capacity(functions.len());
        for f in functions {
            if f.name.is_empty() {
                return Err(RegistryError::EmptyFunctionName);
            }
            if by_name.contains_key(&f.name) {
                return Err(RegistryError::DuplicateFunction(f.name));
            }
            by_name.insert(f.name.clone(), f);
        }

        let id = uuid::Uuid::new_v4();
        {
            let mut workers = self.lock();
            for worker in workers.values() {
                for (fname, sig) in &by_name {
                    if let Some(existing) = worker.functions.get(fname) {
                        if !same_signature(existing, sig) {
                            return Err(RegistryError::SignatureConflict {
                                function: fname.clone(),
                            });
                        }
                    }
                }
            }
            if let Some(catalog) = &self.catalog {
                persist_signatures(catalog, &by_name)?;
            }
            workers.insert(
                id,
                WorkerEntry {
                    name: name.clone(),
                    max_tasks,
                    functions: by_name,
                    tasks: HashSet::new(),
                    tx,
                    session_ct,
                },
            );
        }
        info!("worker {} registered as {}", name, id);
        self.emit(RegistryEvent::WorkerRegistered { worker_id: id });
        Ok(id)
    }

    /// Removes a worker and cancels its session. Returns false if it was not connected.
    pub fn remove(&self, worker_id: uuid::Uuid) -> bool {
        let entry = self.lock().remove(&worker_id);
        match entry {
            Some(entry) => {
                entry.session_ct.cancel();
                info!("worker {} ({}) lost", entry.name, worker_id);
                self.emit(RegistryEvent::WorkerLost { worker_id });
                self.forget_unused_signatures();
                true
            }
            None => false,
        }
    }

    /// Drops every catalog signature that no deployment uses and no connected worker
    /// advertises. Does nothing without a catalog.
    pub fn forget_unused_signatures(&self) {
        let Some(catalog) = &self.catalog else {
            return;
        };
        // Holding the registry lock keeps registrations out while signatures are dropped.
        let workers = self.lock();
        let names: Vec<String> = match catalog.snapshot() {
            Ok(state) => state.functions.into_keys().collect(),
            Err(err) => {
                warn!("cannot read catalog functions: {}", err);
                return;
            }
        };
        for name in names {
            if workers.values().any(|w| w.functions.contains_key(&name)) {
                continue;
            }
            match catalog.drop_function_if_unused(&name) {
                Ok(true) => info!("forgot the signature of function {}", name),
                Ok(false) => {}
                Err(err) => warn!("cannot forget function {}: {}", name, err),
            }
        }
    }

    pub fn get(&self, worker_id: uuid::Uuid) -> Option<WorkerInfo> {
        self.lock().get(&worker_id).map(|w| info_of(worker_id, w))
    }

    /// All connected workers, sorted by id.
    pub fn workers(&self) -> Vec<WorkerInfo> {
        let mut out: Vec<_> = self.lock().iter().map(|(id, w)| info_of(*id, w)).collect();
        out.sort_by_key(|w| w.id);
        out
    }

    /// Sends `StartTask` to a worker. Fails if the worker is not connected, did not register
    /// the function, or the args do not match the function's arg types.
    pub fn start_task(
        &self,
        worker_id: uuid::Uuid,
        task_id: uuid::Uuid,
        deployment: &str,
        function: &str,
        args: &[ScalarValue],
    ) -> Result<(), RegistryError> {
        let mut workers = self.lock();
        let worker = workers
            .get_mut(&worker_id)
            .ok_or(RegistryError::UnknownWorker(worker_id))?;
        let sig = worker
            .functions
            .get(function)
            .ok_or_else(|| RegistryError::UnknownFunction {
                worker_id,
                function: function.to_string(),
            })?;
        let actual: Vec<_> = args.iter().map(|a| a.arg_type()).collect();
        if actual != sig.arg_types {
            return Err(RegistryError::ArgTypeMismatch {
                function: function.to_string(),
                expected: sig.arg_types.clone(),
                actual,
            });
        }
        let msg = proto::db_message::Msg::StartTask(proto::StartTask {
            task_id: task_id.to_string(),
            deployment: deployment.to_string(),
            function: function.to_string(),
            args: args.iter().map(scalar_to_proto).collect(),
        });
        worker
            .tx
            .send(Ok(proto::DbMessage { msg: Some(msg) }))
            .map_err(|_| RegistryError::UnknownWorker(worker_id))?;
        worker.tasks.insert(task_id);
        Ok(())
    }

    /// Sends `StopTask` to a worker.
    pub fn stop_task(
        &self,
        worker_id: uuid::Uuid,
        task_id: uuid::Uuid,
    ) -> Result<(), RegistryError> {
        let workers = self.lock();
        let worker = workers
            .get(&worker_id)
            .ok_or(RegistryError::UnknownWorker(worker_id))?;
        let msg = proto::db_message::Msg::StopTask(proto::StopTask {
            task_id: task_id.to_string(),
        });
        worker
            .tx
            .send(Ok(proto::DbMessage { msg: Some(msg) }))
            .map_err(|_| RegistryError::UnknownWorker(worker_id))
    }

    /// Records a task status reported by a worker and publishes it as an event.
    pub fn report_task_status(
        &self,
        worker_id: uuid::Uuid,
        task_id: uuid::Uuid,
        state: TaskState,
        error: Option<String>,
    ) {
        if let Some(worker) = self.lock().get_mut(&worker_id) {
            match state {
                TaskState::Running => {
                    worker.tasks.insert(task_id);
                }
                TaskState::Finished | TaskState::Failed => {
                    worker.tasks.remove(&task_id);
                }
            }
        }
        self.emit(RegistryEvent::TaskStatus {
            worker_id,
            task_id,
            state,
            error,
        });
    }
}

/// Rejects signatures that conflict with the catalog, then records the new ones.
fn persist_signatures(
    catalog: &Catalog,
    functions: &HashMap<String, FunctionSignature>,
) -> Result<(), RegistryError> {
    let mut new = Vec::new();
    for (name, sig) in functions {
        match catalog
            .function(name)
            .map_err(|e| RegistryError::Catalog(e.to_string()))?
        {
            Some(existing) if !same_signature(&signature_from_catalog(&existing), sig) => {
                return Err(RegistryError::SignatureConflict {
                    function: name.clone(),
                });
            }
            Some(_) => {}
            None => new.push(sig),
        }
    }
    for sig in new {
        catalog
            .register_function(signature_to_catalog(sig))
            .map_err(|e| RegistryError::Catalog(e.to_string()))?;
    }
    Ok(())
}

fn info_of(id: uuid::Uuid, w: &WorkerEntry) -> WorkerInfo {
    let mut functions: Vec<_> = w.functions.values().cloned().collect();
    functions.sort_by(|a, b| a.name.cmp(&b.name));
    WorkerInfo {
        id,
        name: w.name.clone(),
        max_tasks: w.max_tasks,
        functions,
        running_tasks: w.tasks.len(),
    }
}
