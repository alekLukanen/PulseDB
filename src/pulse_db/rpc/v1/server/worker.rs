use std::time::Duration;

use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::pulse_db::rpc::v1::convert::{parse_uuid, signature_from_proto, task_state_from_proto};
use crate::pulse_db::rpc::v1::proto::pulse::{
    self as proto, db_message, pulse_worker_server, worker_message,
};
use crate::pulse_db::scheduler::registry::{SessionSender, WorkerRegistry};

/// Serves `PulseWorker`: one `WorkerSession` control stream per connected worker.
pub struct PulseWorkerService {
    registry: WorkerRegistry,
    heartbeat_interval: Duration,
    heartbeat_missed_limit: u32,
    shutdown: CancellationToken,
}

impl PulseWorkerService {
    /// Sessions end when `shutdown` is cancelled.
    pub fn new(
        registry: WorkerRegistry,
        heartbeat_interval: Duration,
        heartbeat_missed_limit: u32,
        shutdown: CancellationToken,
    ) -> Self {
        Self {
            registry,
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
