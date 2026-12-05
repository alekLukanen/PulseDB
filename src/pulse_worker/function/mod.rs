//! The user-facing function API: implement [`TaskFunction`] and register it on a
//! [`Worker`](crate::pulse_worker::worker::instance::Worker).

pub mod context;
pub mod types;

pub use context::{TaskChannels, TaskContext, DEFAULT_CHANNEL_CAPACITY};
pub use types::{ArgType, FunctionSignature, ScalarValue, TaskError};

use arrow::datatypes::SchemaRef;
use tokio_util::sync::CancellationToken;

/// A function that the PulseDB node can start as a task on a worker.
#[tonic::async_trait]
pub trait TaskFunction: Send + Sync {
    /// Unique name the function is registered and deployed under.
    fn name(&self) -> &str;
    /// Types of the literal arguments passed to `run`.
    fn arg_types(&self) -> Vec<ArgType>;
    /// Schema of emitted batches. `None` means the function emits nothing.
    fn output_schema(&self) -> Option<SchemaRef>;
    /// Schema of inserted records. `None` means `INSERT` into the deployment is rejected.
    fn input_schema(&self) -> Option<SchemaRef>;
    /// Runs one task. Should return promptly once `ct` is cancelled.
    async fn run(
        &self,
        ctx: TaskContext,
        args: Vec<ScalarValue>,
        ct: CancellationToken,
    ) -> Result<(), TaskError>;

    /// The function's signature, as advertised to the node.
    fn signature(&self) -> FunctionSignature {
        FunctionSignature {
            name: self.name().to_string(),
            arg_types: self.arg_types(),
            output_schema: self.output_schema(),
            input_schema: self.input_schema(),
        }
    }
}

#[cfg(test)]
mod test_context;
