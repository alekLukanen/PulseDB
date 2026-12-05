use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use tokio::sync::mpsc;

use super::types::TaskError;

/// Default bound of the output and input channels.
pub const DEFAULT_CHANNEL_CAPACITY: usize = 16;

/// Handle a running task uses to emit batches and receive inserted records.
pub struct TaskContext {
    task_id: uuid::Uuid,
    deployment_name: String,
    output_schema: Option<SchemaRef>,
    output_tx: mpsc::Sender<RecordBatch>,
    input_rx: Option<mpsc::Receiver<RecordBatch>>,
}

/// The other ends of a [`TaskContext`]'s channels, held by the worker runtime.
pub struct TaskChannels {
    /// Batches emitted by the task.
    pub output_rx: mpsc::Receiver<RecordBatch>,
    /// Sends inserted records to the task. `None` when the function has no input schema.
    pub input_tx: Option<mpsc::Sender<RecordBatch>>,
}

impl TaskContext {
    /// Creates a context backed by bounded channels of `capacity` (at least 1).
    pub fn new(
        task_id: uuid::Uuid,
        deployment_name: impl Into<String>,
        output_schema: Option<SchemaRef>,
        input_schema: Option<SchemaRef>,
        capacity: usize,
    ) -> (Self, TaskChannels) {
        let capacity = capacity.max(1);
        let (output_tx, output_rx) = mpsc::channel(capacity);
        let (input_tx, input_rx) = match input_schema {
            Some(_) => {
                let (tx, rx) = mpsc::channel(capacity);
                (Some(tx), Some(rx))
            }
            None => (None, None),
        };

        let ctx = Self {
            task_id,
            deployment_name: deployment_name.into(),
            output_schema,
            output_tx,
            input_rx,
        };
        (
            ctx,
            TaskChannels {
                output_rx,
                input_tx,
            },
        )
    }

    pub fn task_id(&self) -> uuid::Uuid {
        self.task_id
    }

    pub fn deployment_name(&self) -> &str {
        &self.deployment_name
    }

    /// Emits a batch, waiting while the output channel is full. Fails if the function has no
    /// output schema or the batch's fields differ from it.
    pub async fn emit(&self, batch: RecordBatch) -> Result<(), TaskError> {
        let expected = self
            .output_schema
            .as_ref()
            .ok_or(TaskError::NoOutputSchema)?;
        let actual = batch.schema();
        if actual.fields() != expected.fields() {
            return Err(TaskError::SchemaMismatch {
                expected: expected.clone(),
                actual,
            });
        }
        self.output_tx
            .send(batch)
            .await
            .map_err(|_| TaskError::OutputClosed)
    }

    /// Receives the next inserted batch. Returns `None` once the input side is closed, or
    /// immediately when the function has no input schema.
    pub async fn recv_input(&mut self) -> Option<RecordBatch> {
        self.input_rx.as_mut()?.recv().await
    }
}
