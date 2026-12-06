//! Per-deployment exchange: tasks publish their output batches into it and consumers
//! (live tails, streaming queries) subscribe to it. See `docs/ARCHITECTURE.md` §8.

pub mod memory;
pub mod registry;

pub use memory::InMemoryExchange;
pub use registry::{ExchangeRegistry, ExchangeRegistryError};

use arrow::record_batch::RecordBatch;
use thiserror::Error;

/// Default per-subscriber queue size, in batches.
pub const DEFAULT_SUBSCRIBER_BUFFER_BATCHES: usize = 16;

#[derive(Debug, Error, PartialEq)]
pub enum ExchangeError {
    #[error("exchange is closed")]
    Closed,
}

/// What a subscriber does when its queue is full.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubscriberMode {
    /// `publish` waits until the subscriber has room (persisted streaming queries).
    Blocking,
    /// New batches are dropped for this subscriber only and counted (ad-hoc live tails).
    Lossy,
}

/// A deployment's exchange. Subscribers only see batches published after they subscribed.
#[tonic::async_trait]
pub trait Exchange: Send + Sync {
    /// Delivers `batch` to every current subscriber. Waits while any blocking subscriber's
    /// queue is full. With no subscribers the batch is dropped. Errors once the exchange is
    /// closed.
    async fn publish(&self, batch: RecordBatch) -> Result<(), ExchangeError>;

    /// Adds a subscriber. Dropping the returned subscriber unsubscribes it. Errors once the
    /// exchange is closed.
    fn subscribe(&self, mode: SubscriberMode) -> Result<Box<dyn Subscriber>, ExchangeError>;

    /// Ends every subscriber stream (after it drains its queue), wakes waiting publishers and
    /// rejects later `publish`/`subscribe` calls. Idempotent.
    fn close(&self);

    fn is_closed(&self) -> bool;

    /// Number of current subscribers.
    fn subscriber_count(&self) -> usize;
}

/// One subscription to an [`Exchange`].
#[tonic::async_trait]
pub trait Subscriber: Send {
    /// The next batch, or `None` once the exchange is closed and the queue is drained.
    async fn next(&mut self) -> Option<RecordBatch>;

    /// Batches dropped for this subscriber because its queue was full (always 0 for blocking
    /// subscribers).
    fn dropped_batches(&self) -> u64;

    fn mode(&self) -> SubscriberMode;
}

#[cfg(test)]
mod test_memory;
#[cfg(test)]
mod test_registry;
