//! One tenant's RAM tier: a foyer LRU cache plus counters.
//!
//! foyer's LRU has two priority lists. Entries inserted with `Hint::Low` go to a list that
//! is always evicted first; `Hint::Normal` entries live in a protected pool (by default up
//! to 90% of capacity). We map [`Priority::Speculative`] to `Low`, and both `Normal` and
//! `Hub` to `Normal`. A third level for hubs would need a separate pool; it is not worth
//! adding until something detects hubs (see ADR-005).

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use crate::disk::{Disk, Spill};
use baid_core::{CacheEntry, Key, Priority};
use foyer::{Cache, CacheBuilder, CacheProperties, Event, EventListener, Hint, LruConfig};

/// Size and shape of one tenant's RAM tier.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TierConfig {
    /// Total weight (approximate bytes) the tier may hold.
    pub capacity_bytes: usize,
    /// foyer shards; capacity is split evenly between them. More shards, less contention.
    pub shards: usize,
    /// Share of capacity the normal-priority pool may use before it spills into the
    /// speculative list (foyer's `high_priority_pool_ratio`).
    pub normal_pool_ratio: f64,
}

impl TierConfig {
    /// A tier of `capacity_bytes` with 8 shards and a 90% normal pool.
    pub fn with_capacity(capacity_bytes: usize) -> Self {
        TierConfig {
            capacity_bytes,
            shards: 8,
            normal_pool_ratio: 0.9,
        }
    }

    /// Largest single entry accepted: a quarter of one shard. foyer would otherwise admit
    /// an entry bigger than the whole cache and evict everything else for it.
    pub fn max_entry_bytes(&self) -> usize {
        self.capacity_bytes / self.shards.max(1) / 4
    }
}

/// Cumulative speculative RAM outcomes for one store, across tenant reloads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PrefetchStats {
    /// Speculative puts that passed both write checks.
    pub filled: u64,
    /// Fills promoted by a demand read.
    pub used: u64,
    /// Fills that left the cache before promotion.
    pub wasted: u64,
}

impl PrefetchStats {
    /// Still awaiting a first hit or removal, including stale-if-error candidates.
    pub fn pending(&self) -> u64 {
        self.filled - self.used - self.wasted
    }
}

/// Counters for one tier, read by telemetry.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TierStats {
    /// Entries currently held.
    pub entries: u64,
    /// Weight currently held.
    pub usage_bytes: usize,
    /// Configured capacity.
    pub capacity_bytes: usize,
    /// Entries evicted to make room.
    pub evicted: u64,
    /// Speculative entries that left (including replacement) without promotion:
    /// the numerator of the prefetch waste ratio.
    pub speculative_wasted: u64,
}

#[derive(Debug, Default)]
struct Counters {
    entries: AtomicI64,
    evicted: AtomicU64,
    speculative_wasted: AtomicU64,
    totals: Arc<Mutex<PrefetchStats>>,
}

impl Counters {
    fn outcomes(&self) -> std::sync::MutexGuard<'_, PrefetchStats> {
        self.totals.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Keeps the counters in step with foyer's evictions, removals and clears.
struct Listener(Arc<Counters>, Option<Arc<Spill>>);

impl EventListener for Listener {
    type Key = Key;
    type Value = Resident;

    fn on_leave(&self, reason: Event, key: &Key, value: &Resident) {
        self.0.entries.fetch_sub(1, Ordering::Relaxed);
        if matches!(reason, Event::Evict) {
            self.0.evicted.fetch_add(1, Ordering::Relaxed);
            if let Some(spill) = &self.1 {
                spill.evict(key, &value.entry);
            }
        }
    }
}

/// A foyer handle pins this record through the second write check. Even if a
/// concurrent put removes it earlier, Drop settles only accepted fills. A demand
/// reader holds just the payload Arc, so it cannot delay accounting after removal.
#[derive(Debug)]
pub(crate) struct Resident {
    pub(crate) entry: Arc<CacheEntry>,
    counters: Arc<Counters>,
    pending: AtomicBool,
}

impl Resident {
    pub(crate) fn admit(&self) {
        if self.entry.speculative {
            self.counters.outcomes().filled += 1;
            self.pending.store(true, Ordering::Relaxed);
        }
    }

    pub(crate) fn promote(&self) {
        if self.pending.swap(false, Ordering::Relaxed) {
            self.counters.outcomes().used += 1;
        }
    }
}

impl Drop for Resident {
    fn drop(&mut self) {
        if *self.pending.get_mut() {
            self.counters
                .speculative_wasted
                .fetch_add(1, Ordering::Relaxed);
            self.counters.outcomes().wasted += 1;
        }
    }
}

/// Approximate weight of the payload, key and resident metadata.
fn weigh(key: &Key, value: &Resident) -> usize {
    const OVERHEAD: usize = std::mem::size_of::<Key>() + 16 + std::mem::size_of::<Resident>()
        - std::mem::size_of::<Arc<CacheEntry>>();
    value.entry.approx_bytes as usize + key.tenant().as_str().len() + OVERHEAD
}

pub(crate) struct Tier {
    pub(crate) cache: Cache<Key, Resident>,
    pub(crate) config: TierConfig,
    pub(crate) spill: Option<Arc<Spill>>,
    // Promotion and disk-backed inserts take this exclusively, ordering slot
    // changes with eviction callbacks. Ordinary RAM-only mutations share it.
    pub(crate) mutations: RwLock<()>,
    counters: Arc<Counters>,
}

impl Tier {
    pub(crate) fn new(
        config: TierConfig,
        totals: Arc<Mutex<PrefetchStats>>,
        disk: Option<Arc<Disk>>,
    ) -> Self {
        let spill = disk.map(|d| Arc::new(Spill::new(d, config.capacity_bytes)));
        let counters = Arc::new(Counters {
            totals,
            ..Counters::default()
        });
        let cache = CacheBuilder::new(config.capacity_bytes)
            .with_shards(config.shards.max(1))
            .with_weighter(weigh)
            .with_eviction_config(LruConfig {
                high_priority_pool_ratio: config.normal_pool_ratio,
            })
            .with_event_listener(Arc::new(Listener(counters.clone(), spill.clone())))
            .build();
        Tier {
            cache,
            config,
            spill,
            mutations: RwLock::new(()),
            counters,
        }
    }

    pub(crate) fn insert(
        &self,
        key: Key,
        entry: Arc<CacheEntry>,
    ) -> foyer::CacheEntry<Key, Resident> {
        let hint = match entry.priority {
            Priority::Speculative => Hint::Low,
            Priority::Normal | Priority::Hub => Hint::Normal,
        };
        let value = Resident {
            entry,
            counters: self.counters.clone(),
            pending: AtomicBool::new(false),
        };
        let handle = self.cache.insert_with_properties(
            key,
            value,
            CacheProperties::default().with_hint(hint),
        );
        // foyer can evict the old value for this very key to make room.
        // Retire its slot after the synchronous eviction callbacks have run.
        if let Some(spill) = &self.spill {
            spill.slots.remove(handle.key().hash());
        }
        self.counters.entries.fetch_add(1, Ordering::Relaxed);
        handle
    }

    pub(crate) fn stats(&self) -> TierStats {
        TierStats {
            entries: u64::try_from(self.counters.entries.load(Ordering::Relaxed)).unwrap_or(0),
            usage_bytes: self.cache.usage(),
            capacity_bytes: self.cache.capacity(),
            evicted: self.counters.evicted.load(Ordering::Relaxed),
            speculative_wasted: self.counters.speculative_wasted.load(Ordering::Relaxed),
        }
    }
}
