use std::sync::{Mutex, MutexGuard};

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use thiserror::Error;
use tokio::sync::{mpsc, Notify};
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum InputError {
    #[error("deployment {0} does not accept input: its function has no input schema")]
    NoInputSchema(String),
    #[error("batch schema {actual:?} does not match the input schema {expected:?} of deployment {deployment}")]
    SchemaMismatch {
        deployment: String,
        expected: SchemaRef,
        actual: SchemaRef,
    },
    #[error("deployment {0} has no running tasks")]
    NoRunningTasks(String),
    #[error("deployment {0} was dropped")]
    Closed(String),
    #[error("task {0} has no input queue")]
    NoQueue(Uuid),
    #[error("the input of task {0} is already subscribed")]
    AlreadySubscribed(Uuid),
}

/// One running task's bounded input queue.
struct TaskQueue {
    task_id: Uuid,
    tx: mpsc::Sender<RecordBatch>,
    /// Held here until the task's `SubscribeInput` call takes it.
    rx: Option<mpsc::Receiver<RecordBatch>>,
}

#[derive(Default)]
struct State {
    /// Queues of the running tasks, in the order they started.
    queues: Vec<TaskQueue>,
    /// Index into `queues` of the next task to send to.
    next: usize,
    closed: bool,
}

/// Routes batches inserted into one deployment to its running tasks' input queues,
/// round-robin. Queues exist only while their task runs, and only if the deployment's function
/// has an input schema.
pub struct InputRouter {
    deployment: String,
    input_schema: Option<SchemaRef>,
    /// Queue size of each task, in batches (at least 1).
    capacity: usize,
    state: Mutex<State>,
    /// Woken when a task's queue is added or the router is closed.
    changed: Notify,
}

impl InputRouter {
    pub fn new(
        deployment: impl Into<String>,
        input_schema: Option<SchemaRef>,
        capacity: usize,
    ) -> Self {
        Self {
            deployment: deployment.into(),
            input_schema,
            capacity: capacity.max(1),
            state: Mutex::new(State::default()),
            changed: Notify::new(),
        }
    }

    pub fn deployment(&self) -> &str {
        &self.deployment
    }

    /// The function's input schema; `None` means the deployment accepts no input.
    pub fn input_schema(&self) -> Option<&SchemaRef> {
        self.input_schema.as_ref()
    }

    /// Creates the input queue of a task that started running, replacing any earlier queue of
    /// the same task. Does nothing if there is no input schema or the router is closed.
    pub fn add_task(&self, task_id: Uuid) {
        if self.input_schema.is_none() {
            return;
        }
        let mut state = self.lock();
        if state.closed {
            return;
        }
        remove_queue(&mut state, task_id);
        let (tx, rx) = mpsc::channel(self.capacity);
        state.queues.push(TaskQueue {
            task_id,
            tx,
            rx: Some(rx),
        });
        drop(state);
        self.changed.notify_waiters();
    }

    /// Removes the input queue of a task that stopped running. Batches still queued are
    /// dropped.
    pub fn remove_task(&self, task_id: Uuid) {
        remove_queue(&mut self.lock(), task_id);
    }

    /// Takes the receiving end of a task's queue, for its `SubscribeInput` call. It can be
    /// taken once per task run.
    pub fn take_receiver(&self, task_id: Uuid) -> Result<mpsc::Receiver<RecordBatch>, InputError> {
        let mut state = self.lock();
        let queue = state
            .queues
            .iter_mut()
            .find(|q| q.task_id == task_id)
            .ok_or(InputError::NoQueue(task_id))?;
        queue
            .rx
            .take()
            .ok_or(InputError::AlreadySubscribed(task_id))
    }

    /// Number of running tasks with an input queue.
    pub fn running_tasks(&self) -> usize {
        self.lock().queues.len()
    }

    /// Ids of the running tasks with an input queue, in round-robin order.
    pub fn task_ids(&self) -> Vec<Uuid> {
        self.lock().queues.iter().map(|q| q.task_id).collect()
    }

    /// Checks that `batch` has the input schema's fields.
    pub fn validate(&self, batch: &RecordBatch) -> Result<(), InputError> {
        let expected = self
            .input_schema
            .as_ref()
            .ok_or_else(|| InputError::NoInputSchema(self.deployment.clone()))?;
        let actual = batch.schema();
        if actual.fields() != expected.fields() {
            return Err(InputError::SchemaMismatch {
                deployment: self.deployment.clone(),
                expected: expected.clone(),
                actual,
            });
        }
        Ok(())
    }

    /// Validates `batch` and queues it for the next running task, round-robin, waiting while
    /// that task's queue is full. If the task stops while the batch waits, the batch goes to
    /// the next task. Returns once the batch is queued, not processed. Errors right away when
    /// no task is running.
    pub async fn send(&self, batch: RecordBatch) -> Result<(), InputError> {
        self.validate(&batch)?;
        let mut batch = batch;
        loop {
            let (task_id, tx) = {
                let mut state = self.lock();
                if state.closed {
                    return Err(InputError::Closed(self.deployment.clone()));
                }
                if state.queues.is_empty() {
                    return Err(InputError::NoRunningTasks(self.deployment.clone()));
                }
                let index = state.next % state.queues.len();
                state.next = (index + 1) % state.queues.len();
                let queue = &state.queues[index];
                (queue.task_id, queue.tx.clone())
            };
            match tx.send(batch).await {
                Ok(()) => return Ok(()),
                Err(mpsc::error::SendError(returned)) => {
                    // The task's queue was closed: it stopped running. Drop the queue if it is
                    // still the same one and try the next task.
                    batch = returned;
                    let mut state = self.lock();
                    if let Some(i) = state
                        .queues
                        .iter()
                        .position(|q| q.task_id == task_id && q.tx.same_channel(&tx))
                    {
                        remove_at(&mut state, i);
                    }
                }
            }
        }
    }

    /// Waits until at least one task is running (returns right away if one is). Errors with
    /// [`InputError::Closed`] once the router is closed. Used by streaming inserts, which pause
    /// while the deployment has no running task instead of failing.
    pub async fn wait_for_tasks(&self) -> Result<(), InputError> {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            // Registered before checking, so a task added in between is not missed.
            changed.as_mut().enable();
            {
                let state = self.lock();
                if state.closed {
                    return Err(InputError::Closed(self.deployment.clone()));
                }
                if !state.queues.is_empty() {
                    return Ok(());
                }
            }
            changed.await;
        }
    }

    /// Removes every queue and rejects later sends. Called when the deployment is dropped.
    pub fn close(&self) {
        let mut state = self.lock();
        state.closed = true;
        state.queues.clear();
        state.next = 0;
        drop(state);
        self.changed.notify_waiters();
    }

    pub fn is_closed(&self) -> bool {
        self.lock().closed
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

fn remove_queue(state: &mut State, task_id: Uuid) {
    if let Some(i) = state.queues.iter().position(|q| q.task_id == task_id) {
        remove_at(state, i);
    }
}

/// Removes the queue at `i`, keeping `next` pointing at the same following task.
fn remove_at(state: &mut State, i: usize) {
    state.queues.remove(i);
    if i < state.next {
        state.next -= 1;
    }
    if state.next >= state.queues.len() {
        state.next = 0;
    }
}
