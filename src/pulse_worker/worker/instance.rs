use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::pkg::tokio_helpers;
use crate::pulse_db::rpc::v1::convert::ConvertError;
use crate::pulse_worker::function::TaskFunction;
use crate::pulse_worker::worker::config::WorkerConfig;
use crate::pulse_worker::worker::registry::{FunctionRegistry, RegistryError};
use crate::pulse_worker::worker::session::{run_session, SessionEnd};

/// First reconnect delay after a session drops.
pub const RECONNECT_BACKOFF_BASE: Duration = Duration::from_secs(1);
/// Cap of the doubling reconnect delay.
pub const RECONNECT_BACKOFF_MAX: Duration = Duration::from_secs(30);

#[derive(Debug, thiserror::Error)]
pub enum WorkerError {
    #[error("tonic transport error: {0}")]
    TransportError(#[from] tonic::transport::Error),
    #[error("rpc request failed: {0}")]
    StatusError(#[from] tonic::Status),
    #[error("conversion error: {0}")]
    Convert(#[from] ConvertError),
    #[error("registration rejected by the node: {0}")]
    RegistrationRejected(String),
    #[error("protocol error: {0}")]
    Protocol(String),
}

pub struct Worker {
    config: WorkerConfig,

    registry: FunctionRegistry,
}

impl Worker {
    pub fn new(config: WorkerConfig) -> Self {
        Self {
            config,
            registry: FunctionRegistry::new(),
        }
    }

    /// Registers a function this worker can run. Fails if a function with the same name is
    /// already registered.
    pub fn register(mut self, function: Arc<dyn TaskFunction>) -> Result<Self, RegistryError> {
        self.registry.register(function)?;
        Ok(self)
    }

    pub fn registry(&self) -> &FunctionRegistry {
        &self.registry
    }

    /// Runs the worker until `ct` is cancelled (or ctrl-c). Opens a `WorkerSession` with the
    /// node, registers, and runs the tasks the node starts. When the session drops, all tasks
    /// are stopped and the worker reconnects with exponential backoff, registering as a new
    /// worker. Returns an error if the node rejects the registration.
    pub async fn run(&self, ct: CancellationToken) -> Result<(), WorkerError> {
        tokio_helpers::cancel_on_ctrl_c(ct.clone());

        let mut backoff = RECONNECT_BACKOFF_BASE;
        loop {
            match run_session(&self.config, &self.registry, &ct).await {
                Ok(SessionEnd::Shutdown) => return Ok(()),
                Ok(SessionEnd::Dropped { registered }) => {
                    if registered {
                        backoff = RECONNECT_BACKOFF_BASE;
                    }
                }
                Err(err @ WorkerError::RegistrationRejected(_)) => return Err(err),
                Err(err) => warn!("session error: {}", err),
            }

            if ct.is_cancelled() {
                return Ok(());
            }
            info!("reconnecting in {} ms", backoff.as_millis());
            tokio::select! {
                _ = ct.cancelled() => return Ok(()),
                _ = tokio::time::sleep(backoff) => {}
            }
            backoff = (backoff * 2).min(RECONNECT_BACKOFF_MAX);
        }
    }
}
