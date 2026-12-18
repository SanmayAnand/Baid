//! Loading a dataset into a backend (G26).
//!
//! Facts go through the adapters crate, wrapped in `Resilient` by
//! the caller, so the stored shape is exactly what BAiD reads and `Resilient` is the only
//! retry layer. Each fact carries the idempotency key `load:<dataset>:<n>`: a re-run, or a
//! run resumed after a failure, stores nothing twice.
//!
//! Rows are written in file order (oldest first within each tenant), a bounded number at a
//! time, so backends that order by insertion time (S3 ids, Neo4j `created_at`) roughly agree
//! with `as_of`.
//!
//! **Loading bypasses BAiD.** BAiD's write log never sees these writes, so a running BAiD
//! could keep serving cached results from before the load. Load with BAiD stopped (or flush
//! its caches for the dataset's tenants afterwards); `memharness load` checks the local
//! ports first (see [`crate::probe`]).

use std::time::{Duration, Instant};

use adapters::{BoltBackend, Resilient};
use baid_core::{Backend, BackendError, WriteAck};
use futures::{stream, StreamExt};

use crate::dataset::{Dataset, DatasetError};

/// How to load.
#[derive(Clone, Debug)]
pub struct LoadOptions {
    /// Writes in flight at once.
    pub concurrency: usize,
    /// How often to print a progress line (to stderr); `None` prints nothing.
    pub progress_every: Option<Duration>,
}

impl Default for LoadOptions {
    fn default() -> Self {
        LoadOptions {
            concurrency: 16,
            progress_every: Some(Duration::from_secs(5)),
        }
    }
}

/// What a load did.
#[derive(Clone, Debug)]
pub struct LoadReport {
    /// Rows written (acknowledged, including idempotent repeats).
    pub written: u64,
    /// Logical write batches acknowledged, including single-row calls.
    pub batches: u64,
    /// Wall time.
    pub elapsed: Duration,
    /// An order-independent digest of every `(row, node id)` acknowledgement. Two loads of
    /// the same dataset into the same backend give the same digest only if every row was
    /// acknowledged with the same node, i.e. nothing was stored twice.
    pub acks: [u8; 32],
}

impl LoadReport {
    /// Rows per second.
    pub fn rate(&self) -> f64 {
        self.written as f64 / self.elapsed.as_secs_f64().max(1e-9)
    }
}

/// Why a load stopped.
#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    /// The dataset could not be read.
    #[error(transparent)]
    Dataset(#[from] DatasetError),
    /// A row is not a valid fact.
    #[error("row {n} is not a valid fact: {reason}")]
    BadFact {
        /// The row.
        n: u64,
        /// Why.
        reason: String,
    },
    /// The batch is identified by its first row. A retry keeps every row's key.
    #[error("Bolt batch starting at row {n} failed after {written} acknowledged rows: {error}. Re-run to resume.")]
    Batch {
        n: u64,
        written: u64,
        error: BackendError,
    },
    /// A write failed after `Resilient`'s retries.
    #[error(
        "writing row {n} failed after {written} rows were written: {error}. Re-run to \
         resume: writes are idempotent"
    )]
    Write {
        /// The row.
        n: u64,
        /// Rows acknowledged before the failure.
        written: u64,
        /// The backend error.
        error: BackendError,
    },
}

/// Loads every row of `ds` into `backend`.
pub async fn load<B: Backend + ?Sized>(
    backend: &B,
    ds: &Dataset,
    opts: &LoadOptions,
    label: &str,
) -> Result<LoadReport, LoadError> {
    let name = ds.name().to_owned();
    let mut progress = Progress::new();

    let rows = ds.rows()?;
    let mut writes =
        stream::iter(rows)
            .map(|row| {
                let name = &name;
                async move {
                    let row = row?;
                    let fact = row.fact(name);
                    fact.validate().map_err(|e| LoadError::BadFact {
                        n: row.n,
                        reason: e.to_string(),
                    })?;
                    let ack = backend.write(&row.tenant, &fact).await.map_err(|error| {
                        LoadError::Write {
                            n: row.n,
                            written: 0,
                            error,
                        }
                    })?;
                    Ok::<(u64, WriteAck), LoadError>((row.n, ack))
                }
            })
            .buffer_unordered(opts.concurrency.max(1));

    while let Some(done) = writes.next().await {
        let (n, ack) = done.map_err(|e| match e {
            LoadError::Write { n, error, .. } => LoadError::Write {
                n,
                written: progress.written,
                error,
            },
            other => other,
        })?;
        progress.batches += 1;
        progress.record(n, ack);
        progress.print(ds, opts, label);
    }
    Ok(progress.finish())
}

/// Load in file order with one bounded transaction in flight. Serializing the
/// batches avoids competing for the same hub locks. A size of one selects the
/// original concurrent single-write path for comparisons.
pub async fn load_bolt(
    backend: &Resilient<BoltBackend>,
    ds: &Dataset,
    opts: &LoadOptions,
    size: u16,
) -> Result<LoadReport, LoadError> {
    if size == 1 {
        return load(backend, ds, opts, "bolt").await;
    }
    if !(2..=256).contains(&size) {
        return Err(LoadError::Batch {
            n: 0,
            written: 0,
            error: BackendError::Rejected("batch size must be 1 to 256".into()),
        });
    }
    let mut progress = Progress::new();
    let mut rows = ds.rows()?;
    loop {
        let chunk = rows
            .by_ref()
            .take(usize::from(size))
            .collect::<Result<Vec<_>, _>>()?;
        if chunk.is_empty() {
            break;
        }
        for group in chunk.chunk_by(|a, b| a.tenant == b.tenant) {
            let facts = group
                .iter()
                .map(|row| {
                    let fact = row.fact(ds.name());
                    fact.validate().map_err(|e| LoadError::BadFact {
                        n: row.n,
                        reason: e.to_string(),
                    })?;
                    Ok::<_, LoadError>(fact)
                })
                .collect::<Result<Vec<_>, _>>()?;
            let acks = backend
                .load_batch(&group[0].tenant, &facts)
                .await
                .map_err(|error| LoadError::Batch {
                    n: group[0].n,
                    written: progress.written,
                    error,
                })?;
            progress.batches += 1;
            for (row, ack) in group.iter().zip(acks) {
                progress.record(row.n, ack);
            }
            progress.print(ds, opts, "bolt");
        }
    }
    Ok(progress.finish())
}

struct Progress {
    start: Instant,
    last_print: Instant,
    written: u64,
    batches: u64,
    acks: [u8; 32],
}

impl Progress {
    fn new() -> Self {
        let start = Instant::now();
        Self {
            start,
            last_print: start,
            written: 0,
            batches: 0,
            acks: [0; 32],
        }
    }

    fn record(&mut self, n: u64, ack: WriteAck) {
        self.written += 1;
        let mut h = blake3::Hasher::new();
        h.update(&n.to_le_bytes());
        h.update(ack.node.as_str().as_bytes());
        for (a, b) in self.acks.iter_mut().zip(h.finalize().as_bytes()) {
            *a ^= b;
        }
    }

    fn print(&mut self, ds: &Dataset, opts: &LoadOptions, label: &str) {
        if opts
            .progress_every
            .is_some_and(|every| self.last_print.elapsed() >= every)
        {
            self.last_print = Instant::now();
            let secs = self.start.elapsed().as_secs_f64().max(1e-9);
            eprintln!(
                "{label}: {}/{} rows, {:.0} rows/s",
                self.written,
                ds.manifest().memories,
                self.written as f64 / secs
            );
        }
    }

    fn finish(self) -> LoadReport {
        LoadReport {
            written: self.written,
            batches: self.batches,
            elapsed: self.start.elapsed(),
            acks: self.acks,
        }
    }
}
