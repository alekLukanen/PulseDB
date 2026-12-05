//! Boots a `pulse_worker` Worker that connects to a running PulseDB worker.
//!
//! Start the database worker first, then run this example:
//!
//! ```sh
//! cargo run --bin main -- --config-file examples/config/db_worker_config.json
//! cargo run --example pulse_worker -- --config-file examples/config/pulse_worker_config.json
//! ```
//!
//! The config's `server_address` is the PulseDB worker's rpc address.
//! The worker registers an example `counter` generator function, opens a `WorkerSession`
//! control stream, registers with the node and sends heartbeats. It runs a task whenever the
//! node sends `StartTask`, and reconnects with backoff if the session drops.
//! Press ctrl-c to shut the worker down.

use std::error::Error;
use std::sync::Arc;

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use clap::Parser;
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

use pulse::pulse_worker::function::{ArgType, ScalarValue, TaskContext, TaskError, TaskFunction};
use pulse::pulse_worker::worker::config::{WorkerArgs, WorkerConfig};
use pulse::pulse_worker::worker::instance::Worker;

/// Example generator: `counter(n)` emits the values `0..n`, one row per batch.
struct Counter;

#[tonic::async_trait]
impl TaskFunction for Counter {
    fn name(&self) -> &str {
        "counter"
    }

    fn arg_types(&self) -> Vec<ArgType> {
        vec![ArgType::Int64]
    }

    fn output_schema(&self) -> Option<SchemaRef> {
        Some(Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )])))
    }

    fn input_schema(&self) -> Option<SchemaRef> {
        None
    }

    async fn run(
        &self,
        ctx: TaskContext,
        args: Vec<ScalarValue>,
        ct: CancellationToken,
    ) -> Result<(), TaskError> {
        let count = match args.as_slice() {
            [ScalarValue::Int64(n)] => *n,
            _ => {
                return Err(TaskError::InvalidArgs(format!(
                    "expected (Int64), got {args:?}"
                )))
            }
        };
        let schema = self.output_schema().expect("counter has an output schema");
        for i in 0..count {
            if ct.is_cancelled() {
                break;
            }
            let batch =
                RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![i]))])
                    .map_err(|e| TaskError::Failed(e.to_string()))?;
            ctx.emit(batch).await?;
        }
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    // load the configuration from the .json file given by --config-file
    let args = WorkerArgs::parse();
    args.validate()?;

    let config = WorkerConfig::from_file(args.config_file)?;

    tracing_subscriber::fmt()
        .with_line_number(true)
        .with_max_level(config.log_level())
        .init();

    info!("--- Starting pulse worker ---");

    // The worker runs until this token is cancelled. `Worker::run` already
    // cancels it on ctrl-c; call `ct.cancel()` to stop it from your own code.
    let ct = CancellationToken::new();

    let worker = Worker::new(config).register(Arc::new(Counter))?;
    if let Err(err) = worker.run(ct.child_token()).await {
        error!("{:?}", err);
    }

    info!("--- Closing pulse worker ---");

    Ok(())
}
