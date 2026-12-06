//! One `WorkerSession` control stream: registration, heartbeats and running tasks.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::pulse_db::rpc::v1::convert::{
    scalars_from_proto, signature_to_proto, task_state_to_proto, TaskState,
};
use crate::pulse_db::rpc::v1::proto::pulse::{
    self as proto, db_message, pulse_worker_client::PulseWorkerClient, worker_message,
};
use crate::pulse_worker::function::{
    ScalarValue, TaskChannels, TaskContext, TaskFunction, DEFAULT_CHANNEL_CAPACITY,
};
use crate::pulse_worker::worker::config::WorkerConfig;
use crate::pulse_worker::worker::instance::WorkerError;
use crate::pulse_worker::worker::registry::FunctionRegistry;

/// Max gRPC message size, matching the node.
const MAX_MESSAGE_SIZE: usize = 5 * 1024 * 1024;

type OutboundSender = mpsc::UnboundedSender<proto::WorkerMessage>;

/// Why a session ended without an error.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SessionEnd {
    /// The worker's cancellation token was cancelled.
    Shutdown,
    /// The node closed the stream. `registered` is true if the node had accepted the worker.
    Dropped { registered: bool },
}

struct RunningTask {
    ct: CancellationToken,
    handle: JoinHandle<()>,
}

fn send(out: &OutboundSender, msg: worker_message::Msg) {
    // An error means the session is gone; the inbound side notices that.
    let _ = out.send(proto::WorkerMessage { msg: Some(msg) });
}

fn send_status(out: &OutboundSender, task_id: &str, state: TaskState, error: Option<String>) {
    send(
        out,
        worker_message::Msg::TaskStatus(proto::TaskStatus {
            task_id: task_id.to_string(),
            state: task_state_to_proto(state) as i32,
            error,
        }),
    );
}

/// Connects, registers and serves one session until it drops or `ct` is cancelled. All tasks
/// started in the session are stopped before this returns.
pub(crate) async fn run_session(
    config: &WorkerConfig,
    registry: &FunctionRegistry,
    ct: &CancellationToken,
) -> Result<SessionEnd, WorkerError> {
    info!("attempting to connect to {}", config.server_address);

    // server_address must include the scheme, e.g. "http://127.0.0.1:7001"
    let mut client = tokio::select! {
        _ = ct.cancelled() => return Ok(SessionEnd::Shutdown),
        client = PulseWorkerClient::connect(config.server_address.clone()) => client?,
    }
    .max_decoding_message_size(MAX_MESSAGE_SIZE)
    .max_encoding_message_size(MAX_MESSAGE_SIZE);

    let functions = registry
        .signatures()
        .iter()
        .map(signature_to_proto)
        .collect::<Result<Vec<_>, _>>()?;

    let (out_tx, out_rx) = mpsc::unbounded_channel();
    send(
        &out_tx,
        worker_message::Msg::Register(proto::Register {
            name: config.name.clone(),
            max_tasks: config.max_tasks,
            functions,
        }),
    );

    let mut inbound = tokio::select! {
        _ = ct.cancelled() => return Ok(SessionEnd::Shutdown),
        resp = client.worker_session(UnboundedReceiverStream::new(out_rx)) => resp?.into_inner(),
    };

    let first = tokio::select! {
        _ = ct.cancelled() => return Ok(SessionEnd::Shutdown),
        msg = inbound.message() => msg?,
    };
    let registered = match first.and_then(|m| m.msg) {
        Some(db_message::Msg::Registered(r)) => r,
        Some(db_message::Msg::RegisterRejected(r)) => {
            return Err(WorkerError::RegistrationRejected(r.reason))
        }
        Some(_) => {
            return Err(WorkerError::Protocol(
                "expected Registered or RegisterRejected as the first message".to_string(),
            ))
        }
        None => return Ok(SessionEnd::Dropped { registered: false }),
    };
    info!(
        "connected to {} with pulse worker id: {}",
        config.server_address, registered.worker_id
    );

    let session = Session {
        config,
        registry,
        session_ct: ct.child_token(),
        out_tx,
        tasks: HashMap::new(),
    };
    let heartbeat_interval = Duration::from_millis(registered.heartbeat_interval_ms.max(1));
    Ok(session.serve(inbound, heartbeat_interval, ct).await)
}

struct Session<'a> {
    config: &'a WorkerConfig,
    registry: &'a FunctionRegistry,
    /// Cancelled when the session ends; the heartbeat loop and every task token are children.
    session_ct: CancellationToken,
    out_tx: OutboundSender,
    tasks: HashMap<String, RunningTask>,
}

impl Session<'_> {
    async fn serve(
        mut self,
        mut inbound: tonic::Streaming<proto::DbMessage>,
        heartbeat_interval: Duration,
        ct: &CancellationToken,
    ) -> SessionEnd {
        let heartbeat = tokio::spawn(heartbeat_loop(
            self.out_tx.clone(),
            heartbeat_interval,
            self.session_ct.clone(),
        ));
        let (done_tx, mut done_rx) = mpsc::unbounded_channel::<String>();

        let end = loop {
            tokio::select! {
                _ = ct.cancelled() => break SessionEnd::Shutdown,
                Some(task_id) = done_rx.recv() => {
                    self.tasks.remove(&task_id);
                }
                msg = inbound.message() => match msg {
                    Ok(Some(msg)) => self.handle(msg, &done_tx),
                    Ok(None) => {
                        warn!("node closed the session");
                        break SessionEnd::Dropped { registered: true };
                    }
                    Err(status) => {
                        warn!("session failed: {}", status);
                        break SessionEnd::Dropped { registered: true };
                    }
                },
            }
        };

        // The node is the source of truth: stop every task, then end the session.
        self.session_ct.cancel();
        let _ = heartbeat.await;
        if !self.tasks.is_empty() {
            info!("stopping {} running task(s)", self.tasks.len());
        }
        for (_, task) in self.tasks.drain() {
            let _ = task.handle.await;
        }
        end
    }

    fn handle(&mut self, msg: proto::DbMessage, done_tx: &mpsc::UnboundedSender<String>) {
        match msg.msg {
            Some(db_message::Msg::StartTask(start)) => self.start_task(start, done_tx),
            Some(db_message::Msg::StopTask(stop)) => match self.tasks.get(&stop.task_id) {
                Some(task) => {
                    info!("stopping task {}", stop.task_id);
                    task.ct.cancel();
                }
                None => debug!("StopTask for unknown task {}", stop.task_id),
            },
            Some(other) => warn!("unexpected message from node: {:?}", other),
            None => debug!("node sent an empty message"),
        }
    }

    fn start_task(&mut self, start: proto::StartTask, done_tx: &mpsc::UnboundedSender<String>) {
        let task_id = start.task_id.clone();
        if self.tasks.contains_key(&task_id) {
            warn!("task {} is already running; StartTask ignored", task_id);
            return;
        }
        let fail = |error: String| {
            warn!("task {} failed to start: {}", task_id, error);
            send_status(&self.out_tx, &task_id, TaskState::Failed, Some(error));
        };
        if self.tasks.len() >= self.config.max_tasks as usize {
            return fail(format!(
                "worker is already running max_tasks ({}) tasks",
                self.config.max_tasks
            ));
        }
        let uuid = match uuid::Uuid::parse_str(&task_id) {
            Ok(id) => id,
            Err(err) => return fail(format!("invalid task id: {err}")),
        };
        let Some(function) = self.registry.get(&start.function) else {
            return fail(format!("unknown function {}", start.function));
        };
        let args = match scalars_from_proto(&start.args) {
            Ok(args) => args,
            Err(err) => return fail(format!("invalid args: {err}")),
        };
        let arg_types: Vec<_> = args.iter().map(|a| a.arg_type()).collect();
        if arg_types != function.arg_types() {
            return fail(format!(
                "invalid args: {} expects {:?}, got {:?}",
                start.function,
                function.arg_types(),
                arg_types
            ));
        }

        let (ctx, channels) = TaskContext::new(
            uuid,
            start.deployment,
            function.output_schema(),
            function.input_schema(),
            DEFAULT_CHANNEL_CAPACITY,
        );
        let task_ct = self.session_ct.child_token();

        info!("starting task {} ({})", task_id, start.function);
        send_status(&self.out_tx, &task_id, TaskState::Running, None);

        let handle = tokio::spawn(supervise(
            task_id.clone(),
            function,
            ctx,
            channels,
            args,
            task_ct.clone(),
            self.session_ct.clone(),
            self.config.task_stop_grace(),
            self.out_tx.clone(),
            done_tx.clone(),
        ));
        self.tasks.insert(
            task_id,
            RunningTask {
                ct: task_ct,
                handle,
            },
        );
    }
}

async fn heartbeat_loop(out_tx: OutboundSender, interval: Duration, ct: CancellationToken) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = ct.cancelled() => return,
            _ = ticker.tick() => {
                if out_tx
                    .send(proto::WorkerMessage {
                        msg: Some(worker_message::Msg::Heartbeat(proto::Heartbeat {})),
                    })
                    .is_err()
                {
                    return;
                }
            }
        }
    }
}

/// Runs one task in its own tokio task and reports how it ended. Once `ct` is cancelled the
/// task has `grace` to return before it is aborted. A task stopped because its session ended
/// reports nothing: the node treats the session end as the worker being lost and reschedules
/// the task.
#[allow(clippy::too_many_arguments)]
async fn supervise(
    task_id: String,
    function: Arc<dyn TaskFunction>,
    ctx: TaskContext,
    channels: TaskChannels,
    args: Vec<ScalarValue>,
    ct: CancellationToken,
    session_ct: CancellationToken,
    grace: Duration,
    out_tx: OutboundSender,
    done_tx: mpsc::UnboundedSender<String>,
) {
    let TaskChannels {
        mut output_rx,
        mut input_tx,
    } = channels;

    let run_ct = ct.clone();
    let mut handle = tokio::spawn(async move { function.run(ctx, args, run_ct).await });

    // Task data streams are not wired up yet: discard output so `emit` does not block. This
    // ends once the task's context is dropped.
    tokio::spawn(async move { while output_rx.recv().await.is_some() {} });

    let result = tokio::select! {
        result = &mut handle => Some(result),
        _ = ct.cancelled() => {
            // Closing the input makes `recv_input` return `None`.
            input_tx.take();
            match tokio::time::timeout(grace, &mut handle).await {
                Ok(result) => Some(result),
                Err(_) => {
                    handle.abort();
                    None
                }
            }
        }
    };
    drop(input_tx);

    let (state, error) = match result {
        Some(Ok(Ok(()))) => (TaskState::Finished, None),
        Some(Ok(Err(err))) => (TaskState::Failed, Some(err.to_string())),
        Some(Err(err)) if err.is_panic() => (
            TaskState::Failed,
            Some(format!(
                "task panicked: {}",
                panic_message(err.into_panic())
            )),
        ),
        Some(Err(err)) => (TaskState::Failed, Some(format!("task was aborted: {err}"))),
        None => (
            TaskState::Failed,
            Some(format!(
                "task did not stop within {} ms of cancellation and was aborted",
                grace.as_millis()
            )),
        ),
    };
    if session_ct.is_cancelled() {
        info!("task {} stopped with its session", task_id);
    } else {
        match &error {
            Some(error) => warn!("task {} failed: {}", task_id, error),
            None => info!("task {} finished", task_id),
        }
        send_status(&out_tx, &task_id, state, error);
    }
    let _ = done_tx.send(task_id);
}

fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        s.to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic payload".to_string()
    }
}
