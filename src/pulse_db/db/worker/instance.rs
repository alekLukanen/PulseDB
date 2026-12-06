use std::net::SocketAddr;
use std::sync::Arc;

use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tracing::info;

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
            task_scheduler::{SchedulerConfig, TaskScheduler},
        },
        sql::SqlEngine,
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
}

pub struct Worker {
    config: WorkerConfig,
    catalog: Arc<Catalog>,
    registry: WorkerRegistry,
    scheduler: TaskScheduler,
}

impl Worker {
    /// Loads the catalog from `config.data_dir`.
    pub fn new(config: WorkerConfig) -> Result<Self, WorkerError> {
        let catalog = Arc::new(Catalog::load(&config.data_dir)?);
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
            },
        );
        Ok(Self {
            config,
            catalog,
            registry,
            scheduler,
        })
    }

    pub fn catalog(&self) -> &Arc<Catalog> {
        &self.catalog
    }

    /// Deployments and their tasks; placement runs while [`Worker::run`] runs.
    pub fn scheduler(&self) -> &TaskScheduler {
        &self.scheduler
    }

    /// Registry of the workers connected to this node.
    pub fn registry(&self) -> &WorkerRegistry {
        &self.registry
    }

    pub async fn run(&self, ct: CancellationToken) -> Result<(), WorkerError> {
        tokio_helpers::cancel_on_ctrl_c(ct.clone());

        let addr: SocketAddr = self.config.server_address.parse()?;

        let pulse_worker = PulseWorkerServer::new(PulseWorkerService::new(
            self.registry.clone(),
            self.scheduler.clone(),
            self.config.heartbeat_interval(),
            self.config.heartbeat_missed_limit,
            ct.clone(),
        ))
        .max_decoding_message_size(5 * 1024 * 1024)
        .max_encoding_message_size(5 * 1024 * 1024);

        let pulse_client = PulseClientServer::new(PulseClientService::new(
            SqlEngine::new(self.scheduler.clone(), self.catalog.clone()),
            ct.clone(),
        ))
        .max_decoding_message_size(5 * 1024 * 1024)
        .max_encoding_message_size(5 * 1024 * 1024);

        let scheduler = self.scheduler.clone();
        let scheduler_ct = ct.child_token();
        let run_ct = scheduler_ct.clone();
        let scheduler_handle = tokio::spawn(async move { scheduler.run(run_ct).await });

        info!("rpc server listening on {}", addr);

        let served = Server::builder()
            .add_service(pulse_worker)
            .add_service(pulse_client)
            .serve_with_shutdown(addr, ct.cancelled())
            .await;

        scheduler_ct.cancel();
        let _ = scheduler_handle.await;
        served?;
        info!("rpc server stopped");

        Ok(())
    }
}
