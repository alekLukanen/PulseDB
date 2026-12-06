//! In-memory, live-only, at-most-once [`Exchange`].

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use arrow::record_batch::RecordBatch;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::{Exchange, ExchangeError, Subscriber, SubscriberMode};

struct SubscriberEntry {
    tx: mpsc::Sender<RecordBatch>,
    mode: SubscriberMode,
    dropped: Arc<AtomicU64>,
}

#[derive(Default)]
struct State {
    next_id: u64,
    subscribers: HashMap<u64, SubscriberEntry>,
}

struct Inner {
    state: Mutex<State>,
    closed: CancellationToken,
}

impl Inner {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// [`Exchange`] that fans batches out to bounded per-subscriber queues.
pub struct InMemoryExchange {
    inner: Arc<Inner>,
    buffer_batches: usize,
}

impl InMemoryExchange {
    /// `buffer_batches` is each subscriber's queue size (values below 1 are treated as 1).
    pub fn new(buffer_batches: usize) -> Self {
        Self {
            inner: Arc::new(Inner {
                state: Mutex::new(State::default()),
                closed: CancellationToken::new(),
            }),
            buffer_batches: buffer_batches.max(1),
        }
    }

    pub fn buffer_batches(&self) -> usize {
        self.buffer_batches
    }

    /// Number of current subscribers.
    pub fn subscriber_count(&self) -> usize {
        self.inner.lock().subscribers.len()
    }
}

#[tonic::async_trait]
impl Exchange for InMemoryExchange {
    async fn publish(&self, batch: RecordBatch) -> Result<(), ExchangeError> {
        let blocking: Vec<mpsc::Sender<RecordBatch>> = {
            let state = self.inner.lock();
            if self.inner.closed.is_cancelled() {
                return Err(ExchangeError::Closed);
            }
            let mut blocking = Vec::new();
            for entry in state.subscribers.values() {
                match entry.mode {
                    SubscriberMode::Lossy => {
                        if let Err(mpsc::error::TrySendError::Full(_)) =
                            entry.tx.try_send(batch.clone())
                        {
                            entry.dropped.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    SubscriberMode::Blocking => blocking.push(entry.tx.clone()),
                }
            }
            blocking
        };

        for tx in blocking {
            tokio::select! {
                // A dropped subscriber closes its channel, so `send` returns an error instead of
                // holding back the publisher.
                _ = tx.send(batch.clone()) => {}
                _ = self.inner.closed.cancelled() => return Err(ExchangeError::Closed),
            }
        }
        Ok(())
    }

    fn subscribe(&self, mode: SubscriberMode) -> Result<Box<dyn Subscriber>, ExchangeError> {
        let mut state = self.inner.lock();
        if self.inner.closed.is_cancelled() {
            return Err(ExchangeError::Closed);
        }
        let (tx, rx) = mpsc::channel(self.buffer_batches);
        let dropped = Arc::new(AtomicU64::new(0));
        let id = state.next_id;
        state.next_id += 1;
        state.subscribers.insert(
            id,
            SubscriberEntry {
                tx,
                mode,
                dropped: dropped.clone(),
            },
        );
        Ok(Box::new(InMemorySubscriber {
            id,
            mode,
            rx,
            dropped,
            exchange: Arc::downgrade(&self.inner),
        }))
    }

    fn close(&self) {
        let mut state = self.inner.lock();
        self.inner.closed.cancel();
        // Dropping the senders ends each subscriber stream once its queue is drained. Publishers
        // waiting on a blocking subscriber drop their sender clones when they see `closed`.
        state.subscribers.clear();
    }

    fn is_closed(&self) -> bool {
        self.inner.closed.is_cancelled()
    }
}

/// Subscriber of an [`InMemoryExchange`]; unsubscribes on drop.
pub struct InMemorySubscriber {
    id: u64,
    mode: SubscriberMode,
    rx: mpsc::Receiver<RecordBatch>,
    dropped: Arc<AtomicU64>,
    exchange: Weak<Inner>,
}

#[tonic::async_trait]
impl Subscriber for InMemorySubscriber {
    async fn next(&mut self) -> Option<RecordBatch> {
        self.rx.recv().await
    }

    fn dropped_batches(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    fn mode(&self) -> SubscriberMode {
        self.mode
    }
}

impl Drop for InMemorySubscriber {
    fn drop(&mut self) {
        // Closing the receiver (dropped with `self`) wakes publishers blocked on it; removing the
        // entry stops later publishes from sending to it.
        if let Some(inner) = self.exchange.upgrade() {
            inner.lock().subscribers.remove(&self.id);
        }
    }
}
