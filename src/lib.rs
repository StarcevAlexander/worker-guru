#![deny(missing_docs)]

//! Go worker-guru-style worker pool: bounded concurrent execution,
//! ordered result collection and graceful close.

/// A fixed-size pool of worker threads with a job queue.
pub mod pool;

pub use pool::{OrderedResults, PoolClosed, WorkerPool, map_ordered};
