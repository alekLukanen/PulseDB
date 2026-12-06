//! Delivery of inserted batches to a deployment's running tasks (see `docs/ARCHITECTURE.md`
//! §10.6). Each running task has a bounded input queue; an [`InputRouter`] per deployment splits
//! batches across them round-robin. The tasks read their queues over `SubscribeInput`.

pub mod router;

pub use router::{InputError, InputRouter};

/// Default per-task input queue size, in batches.
pub const DEFAULT_TASK_INPUT_BUFFER_BATCHES: usize = 16;

#[cfg(test)]
mod test_router;
