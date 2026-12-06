use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tracing::debug;

use crate::pkg::arrow_ipc::{encode_batch, encode_schema, ArrowIpcError};
use crate::pulse_db::rpc::v1::proto::pulse::{
    execute_sql_response::{self, Msg},
    pulse_client_server, ExecuteSqlRequest, ExecuteSqlResponse,
};
use crate::pulse_db::sql::{SqlEngine, SqlError, SqlOutput};

/// Responses buffered per call before the statement waits for the client.
const RESPONSE_BUFFER: usize = 16;

/// Serves `PulseClient`: runs the SQL of each `ExecuteSql` call and streams the results.
pub struct PulseClientService {
    engine: SqlEngine,
    shutdown: CancellationToken,
}

impl PulseClientService {
    /// Running statements are cancelled when `shutdown` is cancelled.
    pub fn new(engine: SqlEngine, shutdown: CancellationToken) -> Self {
        Self { engine, shutdown }
    }

    pub fn into_server(self) -> pulse_client_server::PulseClientServer<Self> {
        pulse_client_server::PulseClientServer::new(self)
    }
}

type ResponseSender = mpsc::Sender<Result<ExecuteSqlResponse, tonic::Status>>;

#[tonic::async_trait]
impl pulse_client_server::PulseClient for PulseClientService {
    type ExecuteSqlStream = ReceiverStream<Result<ExecuteSqlResponse, tonic::Status>>;

    async fn execute_sql(
        &self,
        request: tonic::Request<ExecuteSqlRequest>,
    ) -> Result<tonic::Response<Self::ExecuteSqlStream>, tonic::Status> {
        let sql = request.into_inner().sql;
        let (tx, rx) = mpsc::channel(RESPONSE_BUFFER);
        tokio::spawn(run_sql(
            self.engine.clone(),
            sql,
            tx,
            self.shutdown.child_token(),
        ));
        Ok(tonic::Response::new(ReceiverStream::new(rx)))
    }
}

/// Runs `sql` and forwards its results to `tx`. When the client goes away (the call is
/// cancelled) the running statement is cancelled.
async fn run_sql(engine: SqlEngine, sql: String, tx: ResponseSender, ct: CancellationToken) {
    let (out_tx, mut out_rx) = mpsc::channel::<SqlOutput>(RESPONSE_BUFFER);

    let exec = async {
        let res = engine.execute(&sql, &out_tx, &ct).await;
        drop(out_tx);
        res
    };
    let forward = async {
        loop {
            let output = tokio::select! {
                _ = tx.closed() => {
                    debug!("ExecuteSql call cancelled by the client");
                    ct.cancel();
                    return;
                }
                output = out_rx.recv() => output,
            };
            let Some(output) = output else {
                return;
            };
            let msg = match to_proto(output) {
                Ok(msg) => msg,
                Err(err) => {
                    ct.cancel();
                    send_error(&tx, format!("cannot encode result: {err}")).await;
                    return;
                }
            };
            if tx
                .send(Ok(ExecuteSqlResponse { msg: Some(msg) }))
                .await
                .is_err()
            {
                ct.cancel();
                return;
            }
        }
    };

    let (res, ()) = tokio::join!(exec, forward);
    match res {
        // The client is gone, the node is shutting down or an error was already sent.
        Ok(()) | Err(SqlError::Cancelled | SqlError::OutputClosed) => {}
        Err(err) => send_error(&tx, err.to_string()).await,
    }
}

async fn send_error(tx: &ResponseSender, message: String) {
    let msg = Msg::Error(execute_sql_response::Error { message });
    let _ = tx.send(Ok(ExecuteSqlResponse { msg: Some(msg) })).await;
}

fn to_proto(output: SqlOutput) -> Result<Msg, ArrowIpcError> {
    Ok(match output {
        SqlOutput::Schema(schema) => Msg::Schema(execute_sql_response::Schema {
            ipc: encode_schema(&schema)?,
        }),
        SqlOutput::Batch(batch) => Msg::Batch(execute_sql_response::Batch {
            ipc: encode_batch(&batch)?,
        }),
        SqlOutput::Status(message) => Msg::Status(execute_sql_response::Status { message }),
    })
}
