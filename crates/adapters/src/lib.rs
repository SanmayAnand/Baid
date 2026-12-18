//! Backend adapters and the registry that maps each tenant to its backend.
//!
//! - [`BoltBackend`]: Neo4j (or any Bolt server).
//! - [`MemoryBackend`]: in-process, non-durable (re-exported from `baid-core`).
//! - [`S3Backend`]: S3 and S3-compatible object stores.
//! - [`Resilient`]: retries and a circuit breaker; the registry wraps every backend in it.
//!
//! Zep and Mem0 come after launch.

mod bolt;
#[cfg(feature = "harness")]
mod purge;
mod registry;
mod resilient;
mod s3;

pub use baid_core::MemoryBackend;
pub use bolt::{lucene_query, BoltBackend, BoltConfig};
#[cfg(feature = "harness")]
pub use purge::{
    is_dataset_tenant, is_trace_prefix, PurgeError, PurgeGuard, PurgeReport, StoredCounts,
};
pub use registry::{BreakerProbe, BuildError, Credentials, Registry, S3_SCAN_LIMIT};
pub use resilient::{speculative_read, BreakerPolicy, BreakerState, Resilient, RetryPolicy};
pub use s3::{S3Backend, S3Config};

use std::sync::atomic::{AtomicU64, Ordering};

static BOLT_BATCHES: AtomicU64 = AtomicU64::new(0);

static S3_GETS_SAVED: AtomicU64 = AtomicU64::new(0);
static S3_LISTS_SAVED: AtomicU64 = AtomicU64::new(0);

/// Aggregate batch work across all adapter instances in this process.
pub fn batch_prometheus_text() -> String {
    format!(
        "# HELP baid_bolt_read_batches_total Multi-query Bolt read statements completed.\n\
         # TYPE baid_bolt_read_batches_total counter\n\
         baid_bolt_read_batches_total {}\n\
         # HELP baid_s3_gets_saved_total Item GETs reused within a batch.\n\
         # TYPE baid_s3_gets_saved_total counter\n\
         baid_s3_gets_saved_total {}\n\
         # HELP baid_s3_lists_saved_total Prefix listings reused within a batch.\n\
         # TYPE baid_s3_lists_saved_total counter\n\
         baid_s3_lists_saved_total {}\n",
        BOLT_BATCHES.load(Ordering::Relaxed),
        S3_GETS_SAVED.load(Ordering::Relaxed),
        S3_LISTS_SAVED.load(Ordering::Relaxed)
    )
}
