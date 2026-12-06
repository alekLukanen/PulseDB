use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use arrow::record_batch::RecordBatch;
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_stream::Stream;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::pkg::arrow_ipc::{decode_batch, encode_batch};
use crate::pulse_db::input::InputError;
use crate::pulse_db::rpc::v1::convert::{parse_uuid, signature_from_proto, task_state_from_proto};
use crate::pulse_db::rpc::v1::proto::pulse::{
    self as proto, db_message, pulse_worker_server, worker_message,
};
use crate::pulse_db::scheduler::registry::{SessionSender, WorkerRegistry};
use crate::pulse_db::scheduler::task_scheduler::{SchedulerError, TaskOutput, TaskScheduler};

/// Serves `PulseWorker`: one `WorkerSession` control stream per connected worker, and one
/// `PublishBatches` and one `SubscribeInput` stream per running task.
pub struct PulseWorkerService {
    registry: WorkerRegistry,
    scheduler: TaskScheduler,
    heartbeat_interval: Duration,
    heartbeat_missed_limit: u32,
    shutdown: CancellationToken,
}

impl PulseWorkerService {
    /// Sessions, publish and input streams end when `shutdown` is cancelled.
    pub fn new(
        registry: WorkerRegistry,
        scheduler: TaskScheduler,
        heartbeat_interval: Duration,
        heartbeat_missed_limit: u32,
        shutdown: CancellationToken,
    ) -> Self {
        Self {
            registry,
            scheduler,
            heartbeat_interval,
            heartbeat_missed_limit,
            shutdown,
        }
    }

    pub fn into_server(self) -> pulse_worker_server::PulseWorkerServer<Self> {
        pulse_worker_server::PulseWorkerServer::new(self)
    }

    /// How long a session may go without a heartbeat before the worker is lost.
    fn heartbeat_timeout(&self) -> Duration {
        self.heartbeat_interval * self.heartbeat_missed_limit
    }
}

type SessionStream = UnboundedReceiverStream<Result<proto::DbMessage, tonic::Status>>;

#[tonic::async_trait]
impl pulse_worker_server::PulseWorker for PulseWorkerService {
    type WorkerSessionStream = SessionStream;
    type SubscribeInputStream = InputStream;

    async fn worker_session(
        &self,
        request: tonic::Request<tonic::Streaming<proto::WorkerMessage>>,
    ) -> Result<tonic::Response<Self::WorkerSessionStream>, tonic::Status> {
        let inbound = request.into_inner();
        let (tx, rx) = mpsc::unbounded_channel();
        let session = Session {
            registry: self.registry.clone(),
            heartbeat_interval: self.heartbeat_interval,
            heartbeat_timeout: self.heartbeat_timeout(),
            session_ct: self.shutdown.child_token(),
        };
        tokio::spawn(session.run(inbound, tx));
        Ok(tonic::Response::new(UnboundedReceiverStream::new(rx)))
    }

    async fn publish_batches(
        &self,
        request: tonic::Request<tonic::Streaming<proto::PublishBatchesRequest>>,
    ) -> Result<tonic::Response<proto::PublishBatchesResponse>, tonic::Status> {
        let mut inbound = request.into_inner();
        let first = tokio::select! {
            _ = self.shutdown.cancelled() => return Err(shutting_down()),
            msg = inbound.message() => msg?,
        };
        let Some(first) = first else {
            return Ok(tonic::Response::new(proto::PublishBatchesResponse {}));
        };
        let invalid = |err: crate::pulse_db::rpc::v1::convert::ConvertError| {
            tonic::Status::invalid_argument(err.to_string())
        };
        let task_id = parse_uuid(&first.task_id).map_err(invalid)?;
        let worker_id = parse_uuid(&first.worker_id).map_err(invalid)?;
        let output = self
            .scheduler
            .task_output(worker_id, task_id)
            .map_err(|err| match err {
                SchedulerError::NoOutputSchema(_) => {
                    tonic::Status::invalid_argument(err.to_string())
                }
                _ => tonic::Status::failed_precondition(err.to_string()),
            })?;
        debug!(
            "task {} on worker {} publishes into {}",
            task_id, worker_id, output.deployment
        );

        let mut next = Some(first);
        loop {
            let msg = match next.take() {
                Some(msg) => msg,
                None => tokio::select! {
                    _ = self.shutdown.cancelled() => return Err(shutting_down()),
                    _ = output.stopped.cancelled() => return Err(task_stopped(task_id)),
                    msg = inbound.message() => match msg? {
                        Some(msg) => msg,
                        None => break,
                    },
                },
            };
            if msg.batch.is_empty() {
                continue;
            }
            // Awaiting the publish before reading the next message lets gRPC flow control
            // slow the task down while the exchange is full.
            tokio::select! {
                _ = self.shutdown.cancelled() => return Err(shutting_down()),
                _ = output.stopped.cancelled() => return Err(task_stopped(task_id)),
                published = publish(&output, &msg.batch) => published?,
            }
        }
        Ok(tonic::Response::new(proto::PublishBatchesResponse {}))
    }

    async fn subscribe_input(
        &self,
        request: tonic::Request<proto::SubscribeInputRequest>,
    ) -> Result<tonic::Response<Self::SubscribeInputStream>, tonic::Status> {
        let request = request.into_inner();
        let invalid = |err: crate::pulse_db::rpc::v1::convert::ConvertError| {
            tonic::Status::invalid_argument(err.to_string())
        };
        let task_id = parse_uuid(&request.task_id).map_err(invalid)?;
        let worker_id = parse_uuid(&request.worker_id).map_err(invalid)?;
        let input = self
            .scheduler
            .task_input(worker_id, task_id)
            .map_err(|err| match err {
                SchedulerError::NoInputSchema(_) => {
                    tonic::Status::invalid_argument(err.to_string())
                }
                SchedulerError::Input(InputError::AlreadySubscribed(_)) => {
                    tonic::Status::already_exists(err.to_string())
                }
                _ => tonic::Status::failed_precondition(err.to_string()),
            })?;
        debug!(
            "task {} on worker {} subscribed to the input of {}",
            task_id, worker_id, input.deployment
        );
        let stopped = input.stopped;
        let shutdown = self.shutdown.clone();
        let stop = Box::pin(async move {
            tokio::select! {
                _ = stopped.cancelled() => {}
                _ = shutdown.cancelled() => {}
            }
        });
        Ok(tonic::Response::new(InputStream {
            receiver: Some(input.receiver),
            stop,
        }))
    }
}

/// A task's `SubscribeInput` response stream. It takes the next batch from the task's input
/// queue only when polled, so a task that stops reading fills its queue (backpressure). It
/// ends, dropping the queue's receiver, once the task stops, its queue is removed or the node
/// shuts down.
pub struct InputStream {
    /// `None` once the stream ended.
    receiver: Option<mpsc::Receiver<RecordBatch>>,
    stop: Pin<Box<dyn Future<Output = ()> + Send>>,
}

impl Stream for InputStream {
    type Item = Result<proto::InputBatch, tonic::Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.receiver.is_none() {
            return Poll::Ready(None);
        }
        if self.stop.as_mut().poll(cx).is_ready() {
            self.receiver = None;
            return Poll::Ready(None);
        }
        let Some(receiver) = self.receiver.as_mut() else {
            return Poll::Ready(None);
        };
        match receiver.poll_recv(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => {
                self.receiver = None;
                Poll::Ready(None)
            }
            Poll::Ready(Some(batch)) => Poll::Ready(Some(
                encode_batch(&batch)
                    .map(|batch| proto::InputBatch { batch })
                    .map_err(|err| tonic::Status::internal(format!("cannot encode batch: {err}"))),
            )),
        }
    }
}

fn shutting_down() -> tonic::Status {
    tonic::Status::unavailable("node is shutting down")
}

fn task_stopped(task_id: uuid::Uuid) -> tonic::Status {
    tonic::Status::aborted(format!("task {task_id} is no longer running"))
}

/// Decodes one batch, checks it against the output schema and publishes it.
async fn publish(output: &TaskOutput, bytes: &[u8]) -> Result<(), tonic::Status> {
    let batch = decode_batch(bytes)
        .map_err(|err| tonic::Status::invalid_argument(format!("invalid batch: {err}")))?;
    if batch.schema().fields() != output.output_schema.fields() {
        return Err(tonic::Status::invalid_argument(format!(
            "batch schema {:?} does not match the output schema {:?} of deployment {}",
            batch.schema(),
            output.output_schema,
            output.deployment
        )));
    }
    output
        .exchange
        .publish(batch)
        .await
        .map_err(|err| tonic::Status::aborted(format!("deployment {}: {}", output.deployment, err)))
}

struct Session {
    registry: WorkerRegistry,
    heartbeat_interval: Duration,
    heartbeat_timeout: Duration,
    session_ct: CancellationToken,
}

fn send(tx: &SessionSender, msg: db_message::Msg) {
    // An error means the response stream is gone; the inbound side will notice.
    let _ = tx.send(Ok(proto::DbMessage { msg: Some(msg) }));
}

impl Session {
    async fn run(self, mut inbound: tonic::Streaming<proto::WorkerMessage>, tx: SessionSender) {
        let Some(worker_id) = self.register(&mut inbound, &tx).await else {
            return;
        };

        let mut deadline = tokio::time::Instant::now() + self.heartbeat_timeout;
        loop {
            tokio::select! {
                _ = self.session_ct.cancelled() => break,
                _ = tokio::time::sleep_until(deadline) => {
                    warn!("worker {} missed its heartbeats", worker_id);
                    break;
                }
                msg = inbound.message() => match msg {
                    Ok(Some(msg)) => match msg.msg {
                        Some(worker_message::Msg::Heartbeat(_)) => {
                            deadline = tokio::time::Instant::now() + self.heartbeat_timeout;
                        }
                        Some(worker_message::Msg::TaskStatus(status)) => {
                            self.task_status(worker_id, status);
                        }
                        Some(worker_message::Msg::Register(_)) => {
                            warn!("worker {} sent a second Register; ignored", worker_id);
                        }
                        None => debug!("worker {} sent an empty message", worker_id),
                    },
                    Ok(None) => {
                        info!("worker {} closed its session", worker_id);
                        break;
                    }
                    Err(status) => {
                        info!("worker {} session failed: {}", worker_id, status);
                        break;
                    }
                },
            }
        }

        // Removing the worker drops the registry's sender; dropping `tx` here then ends the
        // response stream.
        self.registry.remove(worker_id);
    }

    /// Reads the first message, which must be `Register`, and registers the worker. Replies
    /// with `Registered` or `RegisterRejected`; returns `None` if the session should end.
    async fn register(
        &self,
        inbound: &mut tonic::Streaming<proto::WorkerMessage>,
        tx: &SessionSender,
    ) -> Option<uuid::Uuid> {
        let first = tokio::select! {
            _ = self.session_ct.cancelled() => return None,
            _ = tokio::time::sleep(self.heartbeat_timeout) => {
                warn!("worker session sent no Register in time");
                return None;
            }
            msg = inbound.message() => msg,
        };
        let register = match first {
            Ok(Some(proto::WorkerMessage {
                msg: Some(worker_message::Msg::Register(register)),
            })) => register,
            Ok(Some(_)) => {
                let _ = tx.send(Err(tonic::Status::invalid_argument(
                    "the first session message must be Register",
                )));
                return None;
            }
            Ok(None) | Err(_) => return None,
        };

        let reject = |reason: String| {
            info!("rejected worker {}: {}", register.name, reason);
            send(
                tx,
                db_message::Msg::RegisterRejected(proto::RegisterRejected { reason }),
            );
        };

        let functions = match register
            .functions
            .iter()
            .map(signature_from_proto)
            .collect::<Result<Vec<_>, _>>()
        {
            Ok(functions) => functions,
            Err(err) => {
                reject(err.to_string());
                return None;
            }
        };

        match self.registry.register(
            register.name.clone(),
            register.max_tasks,
            functions,
            tx.clone(),
            self.session_ct.clone(),
        ) {
            Ok(worker_id) => {
                send(
                    tx,
                    db_message::Msg::Registered(proto::Registered {
                        worker_id: worker_id.to_string(),
                        heartbeat_interval_ms: self.heartbeat_interval.as_millis() as u64,
                    }),
                );
                Some(worker_id)
            }
            Err(err) => {
                reject(err.to_string());
                None
            }
        }
    }

    fn task_status(&self, worker_id: uuid::Uuid, status: proto::TaskStatus) {
        let task_id = match parse_uuid(&status.task_id) {
            Ok(id) => id,
            Err(err) => {
                warn!("worker {} sent a bad task status: {}", worker_id, err);
                return;
            }
        };
        let state = match task_state_from_proto(status.state) {
            Ok(state) => state,
            Err(err) => {
                warn!("worker {} sent a bad task status: {}", worker_id, err);
                return;
            }
        };
        debug!(
            "worker {} task {} is {:?} ({:?})",
            worker_id, task_id, state, status.error
        );
        self.registry
            .report_task_status(worker_id, task_id, state, status.error);
    }
}
