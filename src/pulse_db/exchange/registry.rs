//! Exchanges keyed by deployment name.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use thiserror::Error;

use super::{Exchange, InMemoryExchange};

#[derive(Debug, Error, PartialEq)]
pub enum ExchangeRegistryError {
    #[error("deployment {0} already has an exchange")]
    AlreadyExists(String),
}

/// One exchange per deployment.
pub struct ExchangeRegistry {
    buffer_batches: usize,
    exchanges: Mutex<HashMap<String, Arc<dyn Exchange>>>,
}

impl ExchangeRegistry {
    /// New exchanges get per-subscriber queues of `buffer_batches`.
    pub fn new(buffer_batches: usize) -> Self {
        Self {
            buffer_batches,
            exchanges: Mutex::new(HashMap::new()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, Arc<dyn Exchange>>> {
        self.exchanges.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Creates the exchange for `deployment`.
    pub fn create(&self, deployment: &str) -> Result<Arc<dyn Exchange>, ExchangeRegistryError> {
        let mut exchanges = self.lock();
        if exchanges.contains_key(deployment) {
            return Err(ExchangeRegistryError::AlreadyExists(deployment.to_string()));
        }
        let exchange: Arc<dyn Exchange> = Arc::new(InMemoryExchange::new(self.buffer_batches));
        exchanges.insert(deployment.to_string(), exchange.clone());
        Ok(exchange)
    }

    pub fn get(&self, deployment: &str) -> Option<Arc<dyn Exchange>> {
        self.lock().get(deployment).cloned()
    }

    /// Removes and closes the exchange for `deployment` (used when a deployment is dropped).
    pub fn remove(&self, deployment: &str) -> Option<Arc<dyn Exchange>> {
        let exchange = self.lock().remove(deployment)?;
        exchange.close();
        Some(exchange)
    }

    /// Deployment names with an exchange, sorted.
    pub fn deployments(&self) -> Vec<String> {
        let mut names: Vec<String> = self.lock().keys().cloned().collect();
        names.sort();
        names
    }
}
