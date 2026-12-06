//! `deploy.<name>` sources for live tails (see `docs/ARCHITECTURE.md` §10.3).
//!
//! [`DeploymentSources`] resolves [`SourceRef::Deployment`] by subscribing to the deployment's
//! exchange, by default as a **lossy** subscriber, so a slow tail never holds back the
//! deployment's tasks: batches are dropped for it while its queue is full, and counted.
//! Persisted streaming queries subscribe as **blocking** subscribers instead. The exchange is
//! live-only, so a tail only sees batches published after it subscribed. Dropping the source
//! unsubscribes.

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use thiserror::Error;

use super::planner::{BatchSource, BoxFuture, PlanError, SourceRef, SourceResolver};
use crate::pulse_db::exchange::{Subscriber, SubscriberMode};
use crate::pulse_db::scheduler::task_scheduler::{SchedulerError, TaskScheduler};

#[derive(Debug, Error)]
pub enum LiveTailError {
    #[error("deployment {deployment} cannot be queried: function {function} has no output schema")]
    NoOutputSchema {
        deployment: String,
        function: String,
    },
}

/// Opens `deploy.<name>` sources over the scheduler's deployment exchanges.
#[derive(Clone)]
pub struct DeploymentSources {
    scheduler: TaskScheduler,
    mode: SubscriberMode,
}

impl DeploymentSources {
    /// Lossy subscriptions, for live tails.
    pub fn new(scheduler: TaskScheduler) -> Self {
        Self::with_mode(scheduler, SubscriberMode::Lossy)
    }

    /// Subscriptions in `mode`: blocking for persisted streaming queries, which backpressure
    /// the deployment's tasks.
    pub fn with_mode(scheduler: TaskScheduler, mode: SubscriberMode) -> Self {
        Self { scheduler, mode }
    }

    fn open(&self, name: &str) -> Result<DeploymentSource, PlanError> {
        let unknown = || PlanError::UnknownSource(format!("deploy.{name}"));
        let output = match self.scheduler.deployment_output(name) {
            Ok(output) => output,
            Err(SchedulerError::NoOutputSchema(function)) => {
                return Err(PlanError::Source(Box::new(LiveTailError::NoOutputSchema {
                    deployment: name.to_string(),
                    function,
                })))
            }
            Err(SchedulerError::DeploymentNotFound(_) | SchedulerError::NoExchange(_)) => {
                return Err(unknown())
            }
            Err(err) => return Err(PlanError::Source(Box::new(err))),
        };
        // A closed exchange means the deployment was dropped in the meantime.
        let subscriber = output
            .exchange
            .subscribe(self.mode)
            .map_err(|_| unknown())?;
        Ok(DeploymentSource {
            schema: output.output_schema,
            subscriber,
        })
    }
}

impl SourceResolver for DeploymentSources {
    fn resolve<'a>(
        &'a self,
        source: &'a SourceRef,
    ) -> BoxFuture<'a, Result<Box<dyn BatchSource>, PlanError>> {
        let res = match source {
            SourceRef::Deployment { name } => {
                self.open(name).map(|s| Box::new(s) as Box<dyn BatchSource>)
            }
            other => Err(PlanError::UnknownSource(other.to_string())),
        };
        Box::pin(async move { res })
    }
}

/// A subscription to a deployment's exchange (lossy unless opened for a streaming query). It
/// ends when the exchange is closed (the deployment was dropped) and unsubscribes when dropped.
pub struct DeploymentSource {
    schema: SchemaRef,
    subscriber: Box<dyn Subscriber>,
}

impl BatchSource for DeploymentSource {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn next_batch(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>, PlanError>> {
        Box::pin(async move { Ok(self.subscriber.next().await) })
    }

    fn dropped_batches(&self) -> u64 {
        self.subscriber.dropped_batches()
    }
}
