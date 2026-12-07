use std::net::SocketAddr;
use std::sync::Arc;

use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tonic::transport::{server::TcpIncoming, Server};
use tracing::{error, info};

use crate::{
    pkg::tokio_helpers,
    pulse_db::{
        catalog::{Catalog, CatalogError},
        db::worker::config::WorkerConfig,
        exchange::ExchangeRegistry,
        rpc::v1::{
            proto::pulse::{
                pulse_client_server::PulseClientServer, pulse_worker_server::PulseWorkerServer,
            },
            server::{client::PulseClientService, worker::PulseWorkerService},
        },
        scheduler::{
            registry::WorkerRegistry,
            task_scheduler::{SchedulerConfig, SchedulerError, TaskScheduler},
        },
        sql::SqlEngine,
        storage::{StorageError, TableStorage},
    },
};

#[derive(Debug, thiserror::Error)]
pub enum WorkerError {
    #[error("SocketAddr failed parsing socket address: {0}")]
    SocketAddrError(#[from] std::net::AddrParseError),
    #[error("tonic transport error: {0}")]
    TransportError(#[from] tonic::transport::Error),
    #[error("catalog error: {0}")]
    CatalogError(#[from] CatalogError),
    #[error("storage error: {0}")]
    StorageError(#[from] StorageError),
    #[error("scheduler error: {0}")]
    SchedulerError(#[from] SchedulerError),
    #[error("failed to bind {addr}: {source}")]
    BindError {
        addr: SocketAddr,
        source: std::io::Error,
    },
}

pub struct Worker {
    config: WorkerConfig,
    catalog: Arc<Catalog>,
    storage: Arc<TableStorage>,
    registry: WorkerRegistry,
    scheduler: TaskScheduler,
}

impl Worker {
    /// Loads the catalog from `config.data_dir` and restores the deployments it records (their
    /// tasks are `Pending` until workers that register the function connect). Streaming
    /// queries are restored when the node starts serving.
    pub fn new(config: WorkerConfig) -> Result<Self, WorkerError> {
        let catalog = Arc::new(Catalog::load(&config.data_dir)?);
        let storage = Arc::new(TableStorage::new(catalog.clone())?);
        let registry = WorkerRegistry::with_catalog(catalog.clone());
        let exchanges = Arc::new(ExchangeRegistry::new(
            config.exchange_subscriber_buffer_batches,
        ));
        let scheduler = TaskScheduler::new(
            registry.clone(),
            catalog.clone(),
            exchanges,
            SchedulerConfig {
                restart_backoff_base: config.restart_backoff_base(),
                restart_backoff_max: config.restart_backoff_max(),
                task_input_buffer_batches: config.task_input_buffer_batches,
            },
        );
        let restored = scheduler.restore()?;
        if !restored.is_empty() {
            info!("restored {} deployment(s)", restored.len());
        }
        Ok(Self {
            config,
            catalog,
            storage,
            registry,
            scheduler,
        })
    }

    pub fn catalog(&self) -> &Arc<Catalog> {
        &self.catalog
    }

    /// Parquet table storage rooted at `config.data_dir`.
    pub fn storage(&self) -> &Arc<TableStorage> {
        &self.storage
    }

    /// Deployments and their tasks; placement runs while [`Worker::run`] runs.
    pub fn scheduler(&self) -> &TaskScheduler {
        &self.scheduler
    }

    /// Registry of the workers connected to this node.
    pub fn registry(&self) -> &WorkerRegistry {
        &self.registry
    }

    /// Binds `config.server_address` and serves until `ct` is cancelled (or Ctrl-C).
    pub async fn run(&self, ct: CancellationToken) -> Result<(), WorkerError> {
        tokio_helpers::cancel_on_ctrl_c(ct.clone());

        let addr: SocketAddr = self.config.server_address.parse()?;
        let listener = TcpListener::bind(addr)
            .await
            .map_err(|source| WorkerError::BindError { addr, source })?;
        self.serve(listener, ct).await
    }

    /// Serves on an already bound `listener` until `ct` is cancelled, ignoring
    /// `config.server_address`. Lets tests bind port 0 and keep the port without a race.
    pub async fn run_with_listener(
        &self,
        listener: TcpListener,
        ct: CancellationToken,
    ) -> Result<(), WorkerError> {
        self.serve(listener, ct).await
    }

    async fn serve(&self, listener: TcpListener, ct: CancellationToken) -> Result<(), WorkerError> {
        let addr = listener.local_addr().ok();

        let pulse_worker = PulseWorkerServer::new(PulseWorkerService::new(
            self.registry.clone(),
            self.scheduler.clone(),
            self.config.heartbeat_interval(),
            self.config.heartbeat_missed_limit,
            ct.clone(),
        ))
        .max_decoding_message_size(5 * 1024 * 1024)
        .max_encoding_message_size(5 * 1024 * 1024);

        let engine = SqlEngine::new(self.scheduler.clone(), self.storage.clone())
            .with_insert_timeout(self.config.insert_timeout())
            .with_shutdown(ct.child_token());
        // Restart the catalog's streaming queries before serving; their deployments were
        // restored in `new`.
        match engine.restore_queries().await {
            Ok(ids) if !ids.is_empty() => info!("restored {} streaming query(ies)", ids.len()),
            Ok(_) => {}
            Err(err) => error!("cannot restore streaming queries: {}", err),
        }
        let queries = engine.streaming_queries().clone();
        let pulse_client = PulseClientServer::new(PulseClientService::new(engine, ct.clone()))
            .max_decoding_message_size(5 * 1024 * 1024)
            .max_encoding_message_size(5 * 1024 * 1024);

        let scheduler = self.scheduler.clone();
        let scheduler_ct = ct.child_token();
        let run_ct = scheduler_ct.clone();
        let scheduler_handle = tokio::spawn(async move { scheduler.run(run_ct).await });

        match addr {
            Some(addr) => info!("rpc server listening on {}", addr),
            None => info!("rpc server listening"),
        }

        let served = Server::builder()
            .add_service(pulse_worker)
            .add_service(pulse_client)
            .serve_with_incoming_shutdown(TcpIncoming::from(listener), ct.cancelled())
            .await;

        // Graceful shutdown: let running queries finish their commit or cursor save, then
        // stop the tasks and record them as pending, so the catalog is consistent for the
        // next start.
        queries.shutdown().await;
        scheduler_ct.cancel();
        let _ = scheduler_handle.await;
        served?;
        info!("rpc server stopped");

        Ok(())
    }
}
