//! One `WorkerSession` control stream: registration, heartbeats and running tasks.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use arrow::record_batch::RecordBatch;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::{ReceiverStream, UnboundedReceiverStream};
use tokio_util::sync::CancellationToken;
use tonic::transport::Channel;
use tracing::{debug, info, warn};

use crate::pkg::arrow_ipc::{decode_batch, encode_batch};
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
        client,
        worker_id: registered.worker_id,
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
    /// Opens the tasks' `PublishBatches` and `SubscribeInput` streams.
    client: PulseWorkerClient<Channel>,
    /// Id the node assigned in `Registered`.
    worker_id: String,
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

        let publisher = Publisher {
            client: self.client.clone(),
            worker_id: self.worker_id.clone(),
            task_id: task_id.clone(),
        };
        let input = InputReceiver {
            client: self.client.clone(),
            worker_id: self.worker_id.clone(),
            task_id: task_id.clone(),
        };
        let handle = tokio::spawn(supervise(
            task_id.clone(),
            publisher,
            input,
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

/// Sends a task's emitted batches to the node over one `PublishBatches` stream.
struct Publisher {
    client: PulseWorkerClient<Channel>,
    worker_id: String,
    task_id: String,
}

impl Publisher {
    /// Opens the stream on the first emitted batch and forwards batches until the task's
    /// context is dropped, then waits for the node to accept the rest. Returns early, closing
    /// `output_rx` so later `emit` calls fail, if the node ends the stream. Each batch is
    /// handed to the stream only once the previous one was taken, so the node's backpressure
    /// reaches `emit`.
    async fn run(self, mut output_rx: mpsc::Receiver<RecordBatch>) {
        let Publisher {
            mut client,
            worker_id,
            task_id,
        } = self;
        let Some(first) = output_rx.recv().await else {
            return;
        };
        let (tx, rx) = mpsc::channel(1);
        let call = client.publish_batches(ReceiverStream::new(rx));
        tokio::pin!(call);

        let mut header = Some((task_id.clone(), worker_id));
        let mut next = Some(first);
        loop {
            let batch = match next.take() {
                Some(batch) => batch,
                None => tokio::select! {
                    batch = output_rx.recv() => match batch {
                        Some(batch) => batch,
                        None => break,
                    },
                    result = &mut call => return publish_ended(&task_id, result),
                },
            };
            let bytes = match encode_batch(&batch) {
                Ok(bytes) => bytes,
                Err(err) => {
                    warn!(
                        "task {} emitted a batch that cannot be encoded: {}",
                        task_id, err
                    );
                    return;
                }
            };
            let (first_task_id, worker_id) = header.take().unwrap_or_default();
            let request = proto::PublishBatchesRequest {
                task_id: first_task_id,
                worker_id,
                batch: bytes,
            };
            tokio::select! {
                sent = tx.send(request) => {
                    if sent.is_err() {
                        // The request stream is gone; the call's result says why.
                        break;
                    }
                }
                result = &mut call => return publish_ended(&task_id, result),
            }
        }
        drop(tx);
        drop(output_rx);
        publish_ended(&task_id, call.await);
    }
}

fn publish_ended(
    task_id: &str,
    result: Result<tonic::Response<proto::PublishBatchesResponse>, tonic::Status>,
) {
    match result {
        Ok(_) => debug!("task {} output stream closed", task_id),
        Err(status) => warn!(
            "task {} output stream ended by the node: {}",
            task_id, status
        ),
    }
}

/// Feeds a task's `recv_input` from its `SubscribeInput` stream.
struct InputReceiver {
    client: PulseWorkerClient<Channel>,
    worker_id: String,
    task_id: String,
}

impl InputReceiver {
    /// Subscribes to the task's input and forwards each batch to `input_tx`, waiting while the
    /// task's input channel is full so the node's queue fills up behind it. Returns, dropping
    /// `input_tx` so `recv_input` returns `None`, when `ct` is cancelled, the node ends the
    /// stream or the task's context is dropped.
    async fn run(self, input_tx: mpsc::Sender<RecordBatch>, ct: CancellationToken) {
        let InputReceiver {
            mut client,
            worker_id,
            task_id,
        } = self;
        let request = proto::SubscribeInputRequest {
            task_id: task_id.clone(),
            worker_id,
        };
        let mut stream = tokio::select! {
            _ = ct.cancelled() => return,
            response = client.subscribe_input(request) => match response {
                Ok(response) => response.into_inner(),
                Err(status) => {
                    warn!("task {} cannot subscribe to its input: {}", task_id, status);
                    return;
                }
            },
        };
        loop {
            let msg = tokio::select! {
                _ = ct.cancelled() => return,
                msg = stream.message() => msg,
            };
            let msg = match msg {
                Ok(Some(msg)) => msg,
                Ok(None) => {
                    debug!("task {} input stream closed", task_id);
                    return;
                }
                Err(status) => {
                    warn!(
                        "task {} input stream ended by the node: {}",
                        task_id, status
                    );
                    return;
                }
            };
            if msg.batch.is_empty() {
                continue;
            }
            let batch = match decode_batch(&msg.batch) {
                Ok(batch) => batch,
                Err(err) => {
                    warn!("task {} received an invalid input batch: {}", task_id, err);
                    continue;
                }
            };
            tokio::select! {
                _ = ct.cancelled() => return,
                sent = input_tx.send(batch) => {
                    if sent.is_err() {
                        return;
                    }
                }
            }
        }
    }
}

/// Runs one task in its own tokio task and reports how it ended. Once `ct` is cancelled the
/// task has `grace` to return before it is aborted. A task that returns on its own reports its
/// end only after its emitted batches reached the node. A task stopped because its session
/// ended reports nothing: the node treats the session end as the worker being lost and
/// reschedules the task.
#[allow(clippy::too_many_arguments)]
async fn supervise(
    task_id: String,
    publisher: Publisher,
    input: InputReceiver,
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
        output_rx,
        input_tx,
    } = channels;

    let run_ct = ct.clone();
    let mut handle = tokio::spawn(async move { function.run(ctx, args, run_ct).await });

    let mut publishing = tokio::spawn(publisher.run(output_rx));
    // Only functions with an input schema subscribe to their input. The receiver returns once
    // `ct` is cancelled, which closes the input so `recv_input` returns `None`.
    let receiving = input_tx.map(|tx| tokio::spawn(input.run(tx, ct.clone())));

    let result = tokio::select! {
        result = &mut handle => Some(result),
        _ = ct.cancelled() => {
            match tokio::time::timeout(grace, &mut handle).await {
                Ok(result) => Some(result),
                Err(_) => {
                    handle.abort();
                    None
                }
            }
        }
    };
    if let Some(receiving) = receiving {
        receiving.abort();
    }

    // Batches emitted before the task returned on its own still go to the node; a stopped
    // task's are dropped.
    if ct.is_cancelled() {
        publishing.abort();
    } else {
        tokio::select! {
            _ = &mut publishing => {}
            _ = ct.cancelled() => publishing.abort(),
        }
    }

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
