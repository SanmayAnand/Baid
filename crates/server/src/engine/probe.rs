//! Freshness probe (T34): finds writes made to the store outside BAiD.
//!
//! BAiD keeps its cache correct for writes it sees (ADR-011). A write that reaches the
//! store some other way stays hidden until the entry's TTL runs out. With
//! `freshness_sample` above 0, that share of a tenant's cache hits is re-read from the store
//! in the background, after the answer has gone, and compared with what was served:
//!
//! - **Stale** when a served item's text changed, or (only if no write went through BAiD
//!   since the entry was loaded) an item appeared or disappeared. Item order and scores
//!   are ignored. The entry is evicted, `baid_stale_detected_total` counts it, and the log
//!   suggests a shorter TTL for the tenant.
//! - **Discarded** when a write through BAiD could explain a difference: the tenant took a
//!   write number between the hit and the re-read, or the entry no longer passes the write
//!   log. So BAiD's own writes never count as outside writes.
//! - **Failed** when the re-read fails; **skipped** when [`MAX_IN_FLIGHT`] probes run.
//!
//! A probe gets one adapter attempt, never delays an answer, and is never a reason to
//! cache anything.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::future::Future;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use baid_core::{CacheEntry, MemoryItem, NodeId, TenantId, WriteSeq};
use dashmap::DashMap;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::warn;

use super::{Component, Load};

/// Most probes running at once, across tenants. More are skipped, not queued.
pub const MAX_IN_FLIGHT: usize = 4;

/// How a probe ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProbeOutcome {
    /// The store gave the same answer.
    Fresh,
    /// The store changed outside BAiD; the entry was evicted.
    Stale,
    /// A write through BAiD could explain a difference; nothing concluded.
    Discarded,
    /// The re-read failed.
    Failed,
    /// Too many probes were running.
    Skipped,
}

const OUTCOMES: [(ProbeOutcome, &str); 5] = [
    (ProbeOutcome::Fresh, "fresh"),
    (ProbeOutcome::Stale, "stale"),
    (ProbeOutcome::Discarded, "discarded"),
    (ProbeOutcome::Failed, "failed"),
    (ProbeOutcome::Skipped, "skipped"),
];

/// Sampling, the in-flight cap and the counts.
#[derive(Debug, Default)]
pub struct Probes {
    hits: DashMap<TenantId, Arc<AtomicU64>>,
    in_flight: Arc<AtomicUsize>,
    counts: Arc<[AtomicU64; OUTCOMES.len()]>,
    stop: CancellationToken,
    tasks: TaskTracker,
}

impl Probes {
    /// True for the hits that keep the tenant's probes at `share` of its hits: the n-th
    /// hit is probed when `floor(n * share)` moves on, so 0.25 probes every fourth.
    pub(crate) fn sampled(&self, tenant: &TenantId, share: f64) -> bool {
        if share <= 0.0 {
            return false;
        }
        let counter = match self.hits.get(tenant) {
            Some(c) => Arc::clone(c.value()),
            None => Arc::clone(self.hits.entry(tenant.clone()).or_default().value()),
        };
        // Lossy above 2^53 hits; the share then drifts, which is harmless.
        #[allow(clippy::cast_precision_loss)]
        let n = counter.fetch_add(1, Ordering::Relaxed) as f64;
        ((n + 1.0) * share).floor() > (n * share).floor()
    }

    /// Runs `probe` in the background unless [`MAX_IN_FLIGHT`] already run.
    pub(crate) fn submit(&self, probe: impl Future<Output = ProbeOutcome> + Send + 'static) {
        if self.stop.is_cancelled() {
            self.count(ProbeOutcome::Skipped);
            return;
        }
        if self.in_flight.fetch_add(1, Ordering::AcqRel) >= MAX_IN_FLIGHT {
            self.in_flight.fetch_sub(1, Ordering::AcqRel);
            self.count(ProbeOutcome::Skipped);
            return;
        }
        let (stop, in_flight, counts) = (
            self.stop.clone(),
            Arc::clone(&self.in_flight),
            Arc::clone(&self.counts),
        );
        self.tasks.spawn(async move {
            let outcome = tokio::select! {
                () = stop.cancelled() => None,
                o = probe => Some(o),
            };
            if let Some(o) = outcome {
                counts[index(o)].fetch_add(1, Ordering::Relaxed);
            }
            in_flight.fetch_sub(1, Ordering::AcqRel);
        });
    }

    fn count(&self, o: ProbeOutcome) {
        self.counts[index(o)].fetch_add(1, Ordering::Relaxed);
    }

    /// Probes that ended this way.
    pub fn outcomes(&self, o: ProbeOutcome) -> u64 {
        self.counts[index(o)].load(Ordering::Relaxed)
    }

    /// Waits for every running probe to finish.
    pub async fn idle(&self) {
        while self.in_flight.load(Ordering::Acquire) > 0 {
            tokio::task::yield_now().await;
        }
    }

    /// Cancels running probes and waits for them to stop. Later hits are not probed.
    pub async fn shutdown(&self) {
        self.stop.cancel();
        self.tasks.close();
        self.tasks.wait().await;
    }

    /// `baid_freshness_probes_total` by outcome and `baid_stale_detected_total`.
    pub fn prometheus_text(&self) -> String {
        let mut out = String::from(
            "# HELP baid_freshness_probes_total Sampled cache hits re-read from the store, by outcome.\n\
             # TYPE baid_freshness_probes_total counter\n",
        );
        for (o, name) in OUTCOMES {
            let _ = writeln!(
                out,
                "baid_freshness_probes_total{{outcome=\"{name}\"}} {}",
                self.outcomes(o)
            );
        }
        let _ = write!(
            out,
            "# HELP baid_stale_detected_total Cached results the store contradicted: written outside BAiD.\n\
             # TYPE baid_stale_detected_total counter\n\
             baid_stale_detected_total {}\n",
            self.outcomes(ProbeOutcome::Stale)
        );
        out
    }
}

impl Drop for Probes {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

fn index(o: ProbeOutcome) -> usize {
    OUTCOMES.iter().position(|(x, _)| *x == o).unwrap_or(0)
}

/// Does `fresh` contradict `served`? A changed text always does: BAiD never rewrites an
/// item in place. Added or missing items only count when `strict` (no write went through
/// BAiD since the entry was loaded), since such a write can add a result that matches the
/// query, and push another out of a limited one, without naming the entry's entities.
fn contradicts(served: &[MemoryItem], fresh: &[MemoryItem], strict: bool) -> bool {
    let now: HashMap<&NodeId, &str> = fresh.iter().map(|i| (&i.id, &*i.text)).collect();
    let mut missing = false;
    for i in served {
        match now.get(&i.id) {
            Some(text) if *text != &*i.text => return true,
            Some(_) => {}
            None => missing = true,
        }
    }
    strict && (missing || now.len() != served.len())
}

impl Load {
    /// Re-reads the query and compares it with `served`, the entry a hit answered from
    /// while the tenant's write number was `at_hit`.
    pub(super) async fn probe(self, served: Arc<CacheEntry>, at_hit: WriteSeq) -> ProbeOutcome {
        let Ok(items) = adapters::speculative_read(self.fetch()).await else {
            return ProbeOutcome::Failed;
        };
        let seq = self
            .fo
            .run(Component::Cache, || self.cache.write_seq(&self.tenant));
        if seq != Some(at_hit) {
            return ProbeOutcome::Discarded;
        }
        let current = self
            .fo
            .run_async(Component::Cache, self.cache.get(&self.key))
            .await
            .flatten();
        if !current.is_some_and(|c| Arc::ptr_eq(&c, &served)) {
            return ProbeOutcome::Discarded;
        }
        if !contradicts(&served.items, &items, served.loaded_at == at_hit) {
            return ProbeOutcome::Fresh;
        }
        self.fo
            .run(Component::Cache, || self.cache.remove(&self.key));
        warn!(
            tenant = %self.tenant,
            ttl_s = self.ttl.as_secs(),
            "a cached result differed from the store: something writes to it outside BAiD, \
             and such changes stay hidden for up to the tenant's ttl; consider a shorter ttl"
        );
        ProbeOutcome::Stale
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use baid_core::AdapterId;

    fn item(id: &str, text: &str) -> MemoryItem {
        MemoryItem {
            id: NodeId::new(id).unwrap(),
            text: text.into(),
            score: 1.0,
            tokens: 1,
            entities: Default::default(),
            as_of: None,
            source: AdapterId::new("memory").unwrap(),
        }
    }

    #[test]
    fn what_counts_as_a_contradiction() {
        let served = [item("1", "a"), item("2", "b")];
        let reordered = [item("2", "b"), item("1", "a")];
        let edited = [item("1", "a"), item("2", "B")];
        let added = [item("1", "a"), item("2", "b"), item("3", "c")];
        let gone = [item("1", "a")];
        for strict in [false, true] {
            assert!(!contradicts(&served, &reordered, strict));
            assert!(
                contradicts(&served, &edited, strict),
                "an edit always counts"
            );
            assert_eq!(contradicts(&served, &added, strict), strict);
            assert_eq!(contradicts(&served, &gone, strict), strict);
        }
    }

    #[tokio::test]
    async fn probes_beyond_the_cap_are_skipped_and_shutdown_stops_the_rest() {
        let p = Probes::default();
        for _ in 0..MAX_IN_FLIGHT + 2 {
            p.submit(std::future::pending());
        }
        assert_eq!(p.outcomes(ProbeOutcome::Skipped), 2);
        p.shutdown().await;
        assert_eq!(p.in_flight.load(Ordering::Acquire), 0);
        p.submit(async { ProbeOutcome::Fresh });
        assert_eq!(
            p.outcomes(ProbeOutcome::Skipped),
            3,
            "nothing starts after shutdown"
        );
    }

    #[test]
    fn sampling_keeps_the_share() {
        let p = Probes::default();
        let t = TenantId::new("a").unwrap();
        let picked: Vec<bool> = (0..8).map(|_| p.sampled(&t, 0.25)).collect();
        assert_eq!(picked.iter().filter(|x| **x).count(), 2);
        assert!((0..10).all(|_| p.sampled(&t, 1.0)));
        assert!((0..10).all(|_| !p.sampled(&t, 0.0)));
    }
}
