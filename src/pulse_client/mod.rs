//! Async client for the PulseDB `PulseClient` gRPC service.
//!
//! ```no_run
//! # async fn demo() -> Result<(), pulse::pulse_client::ClientError> {
//! use pulse::pulse_client::{connect, SqlResult};
//!
//! let client = connect("http://127.0.0.1:7001").await?;
//! let mut results = client.execute("show deployments;").await?;
//! while let Some(result) = results.message().await? {
//!     match result {
//!         SqlResult::Schema(schema) => println!("{schema:?}"),
//!         SqlResult::Batch(batch) => println!("{} rows", batch.num_rows()),
//!         SqlResult::Status(message) => println!("{message}"),
//!     }
//! }
//! # Ok(())
//! # }
//! ```

use std::pin::Pin;
use std::task::{Context, Poll};

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use thiserror::Error;
use tokio_stream::Stream;
use tonic::transport::Channel;

use crate::pkg::arrow_ipc::{decode_batch, decode_schema, ArrowIpcError};
use crate::pulse_db::rpc::v1::proto::pulse::{
    execute_sql_response::Msg, pulse_client_client::PulseClientClient, ExecuteSqlRequest,
    ExecuteSqlResponse,
};

/// Largest message the client sends or accepts.
const MAX_MESSAGE_SIZE: usize = 5 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum ClientError {
    #[error("transport error: {0}")]
    Transport(#[from] tonic::transport::Error),
    #[error("rpc error: {0}")]
    Rpc(#[from] tonic::Status),
    #[error("{0}")]
    Sql(String),
    #[error("cannot decode result: {0}")]
    Ipc(#[from] ArrowIpcError),
    #[error("the node sent an empty response")]
    EmptyResponse,
}

/// One item of a statement's result.
#[derive(Debug, Clone, PartialEq)]
pub enum SqlResult {
    /// Sent once before a result's batches.
    Schema(SchemaRef),
    Batch(RecordBatch),
    Status(String),
}

/// Connects to the node at `addr`, e.g. `http://127.0.0.1:7001` (`http://` is added when no
/// scheme is given).
pub async fn connect(addr: impl Into<String>) -> Result<PulseClient, ClientError> {
    PulseClient::connect(addr).await
}

/// A connection to a node. Cheap to clone.
#[derive(Clone)]
pub struct PulseClient {
    inner: PulseClientClient<Channel>,
}

impl PulseClient {
    /// See [`connect`].
    pub async fn connect(addr: impl Into<String>) -> Result<Self, ClientError> {
        let mut addr = addr.into();
        if !addr.contains("://") {
            addr = format!("http://{addr}");
        }
        let inner = PulseClientClient::connect(addr)
            .await?
            .max_decoding_message_size(MAX_MESSAGE_SIZE)
            .max_encoding_message_size(MAX_MESSAGE_SIZE);
        Ok(Self { inner })
    }

    /// Runs the `;`-separated statements of `sql` and returns their results. A statement that
    /// fails ends the stream with [`ClientError::Sql`]; later statements are not run. Dropping
    /// the stream cancels the running statement.
    pub async fn execute(&self, sql: impl Into<String>) -> Result<ResultStream, ClientError> {
        let response = self
            .inner
            .clone()
            .execute_sql(ExecuteSqlRequest { sql: sql.into() })
            .await?;
        Ok(ResultStream {
            inner: response.into_inner(),
            done: false,
        })
    }
}

/// The results of one [`PulseClient::execute`] call.
pub struct ResultStream {
    inner: tonic::Streaming<ExecuteSqlResponse>,
    done: bool,
}

impl ResultStream {
    /// The next result, or `None` once every statement has run.
    pub async fn message(&mut self) -> Result<Option<SqlResult>, ClientError> {
        if self.done {
            return Ok(None);
        }
        let next = self.inner.message().await;
        self.convert(next)
    }

    /// Reads every remaining result.
    pub async fn collect_all(mut self) -> Result<Vec<SqlResult>, ClientError> {
        let mut out = Vec::new();
        while let Some(result) = self.message().await? {
            out.push(result);
        }
        Ok(out)
    }

    fn convert(
        &mut self,
        next: Result<Option<ExecuteSqlResponse>, tonic::Status>,
    ) -> Result<Option<SqlResult>, ClientError> {
        let response = match next {
            Ok(Some(response)) => response,
            Ok(None) => {
                self.done = true;
                return Ok(None);
            }
            Err(status) => {
                self.done = true;
                return Err(status.into());
            }
        };
        let result = match response.msg {
            Some(Msg::Schema(s)) => SqlResult::Schema(decode_schema(&s.ipc)?),
            Some(Msg::Batch(b)) => SqlResult::Batch(decode_batch(&b.ipc)?),
            Some(Msg::Status(s)) => SqlResult::Status(s.message),
            Some(Msg::Error(e)) => {
                self.done = true;
                return Err(ClientError::Sql(e.message));
            }
            None => return Err(ClientError::EmptyResponse),
        };
        Ok(Some(result))
    }
}

impl Stream for ResultStream {
    type Item = Result<SqlResult, ClientError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.done {
            return Poll::Ready(None);
        }
        let next = match Pin::new(&mut self.inner).poll_next(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(next) => next.transpose(),
        };
        Poll::Ready(self.convert(next).transpose())
    }
}
