//! [`RamStore`]: per-tenant RAM with optional NVMe spill behind [`CacheStore`].
//!
//! # Staying correct under concurrent writes
//!
//! A writer does: backend ack → `mark_written` (stamps entities with a new write sequence
//! number) → optionally evicts dependent keys.
//! A loader does: read `write_seq` → backend call → `put` with `loaded_at` set to that
//! number.
//!
//! An entry is valid only while none of its entities (query-named or result-mentioned)
//! carries a stamp newer than `loaded_at` (see [`WriteLog`]). Two checks enforce it:
//!
//! - **On put**: check, insert, then check again and remove the entry if a stamp moved in
//!   between. Without the second check, `check → write stamps → insert` would store stale
//!   data.
//! - **On get**: every hit re-checks. So even an entry that slipped in, or one the
//!   invalidator never heard about, is never served after a write that touched it.
//!
//! Removing in the put's second check may also drop a fresher entry that another loader
//! put for the same key in between. That costs a miss, never a wrong answer.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use baid_core::{
    CacheEntry, CacheStore, Config, EntityId, FlushScope, Key, PutOutcome, TenantId, WriteSeq,
};
use dashmap::DashMap;

use crate::clock::{Clock, SystemClock};
use crate::disk::Disk;
use crate::tier::{PrefetchStats, Tier, TierConfig, TierStats};
use crate::versions::WriteLog;

/// Test hook before RAM insertion or between a disk read and its recheck.
#[cfg(test)]
type Hook = Arc<dyn Fn(&RamStore) + Send + Sync>;

/// Per-tenant RAM tiers, optional shared NVMe storage and the write log.
pub struct RamStore {
    tiers: DashMap<TenantId, Arc<Tier>>,
    disk: Option<Arc<Disk>>,
    writes: WriteLog,
    totals: Arc<Mutex<PrefetchStats>>,
    clock: Arc<dyn Clock>,
    #[cfg(test)]
    before_insert: std::sync::Mutex<Option<Hook>>,
}

impl RamStore {
    /// An empty store with no tenants.
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        RamStore {
            tiers: DashMap::new(),
            disk: None,
            writes: WriteLog::new(),
            totals: Arc::default(),
            clock,
            #[cfg(test)]
            before_insert: std::sync::Mutex::new(None),
        }
    }

    /// Opens the configured RAM tiers and optional, process-local NVMe cache.
    pub async fn open(config: &Config) -> std::io::Result<Self> {
        let mut store = Self::new(Arc::new(SystemClock));
        if let Some(path) = &config.cache.nvme_dir {
            store.disk = Some(Arc::new(
                Disk::open(path, config.cache.nvme_bytes.bytes(), store.clock.now()).await?,
            ));
        }
        store.configure(config);
        Ok(store)
    }

    /// RAM-only constructor for callers without an async runtime.
    pub fn from_config(config: &Config) -> Self {
        let store = Self::new(Arc::new(SystemClock));
        store.configure(config);
        store
    }

    fn configure(&self, config: &Config) {
        for t in &config.tenants {
            let bytes = usize::try_from(t.ram_bytes.bytes()).unwrap_or(usize::MAX);
            self.add_tenant(t.id.clone(), TierConfig::with_capacity(bytes));
        }
    }

    /// Disk-tier hits, including loads served from the pending write buffer.
    pub fn nvme_hits(&self) -> u64 {
        self.disk
            .as_ref()
            .map_or(0, |d| d.hits.load(std::sync::atomic::Ordering::Relaxed))
    }

    /// Creates (or replaces, dropping its entries) the tier for `tenant`.
    pub fn add_tenant(&self, tenant: TenantId, config: TierConfig) {
        self.tiers.insert(
            tenant,
            Arc::new(Tier::new(config, self.totals.clone(), self.disk.clone())),
        );
    }

    /// Drops a tenant's tier and all its entries. Returns true if it existed.
    pub fn remove_tenant(&self, tenant: &TenantId) -> bool {
        self.tiers.remove(tenant).is_some()
    }

    /// Counters for one tenant's tier.
    pub fn stats(&self, tenant: &TenantId) -> Option<TierStats> {
        self.tier(tenant).map(|t| t.stats())
    }

    /// A consistent snapshot across active and retired tiers.
    pub fn prefetch_stats(&self) -> PrefetchStats {
        *self.totals.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The write log.
    pub fn writes(&self) -> &WriteLog {
        &self.writes
    }

    /// Clones the tier's `Arc` out, so no DashMap shard lock is held while it is used.
    fn tier(&self, tenant: &TenantId) -> Option<Arc<Tier>> {
        self.tiers.get(tenant).map(|t| Arc::clone(t.value()))
    }

    /// The entry under `key` if no write invalidated it and it expired less than `grace`
    /// ago. The write-log check is the same for `get` and `get_stale`: only the TTL bound
    /// differs.
    async fn current(&self, key: &Key, grace: Duration) -> Option<Arc<CacheEntry>> {
        let tier = self.tier(key.tenant())?;
        let Some(resident) = tier.cache.get(key) else {
            let spill = tier.spill.as_ref()?;
            let id = spill.slot(key)?;
            let loaded = spill.load(id).await;
            #[cfg(test)]
            self.run_hook();
            // Do not hold a lock over I/O. Only the same live tenant and slot
            // may promote the result. A replacement or flush wins the race.
            let _guard = tier
                .mutations
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            if !Arc::ptr_eq(&tier, &self.tier(key.tenant())?) || spill.slot(key) != Some(id) {
                return None;
            }
            let Some(entry) = loaded.filter(|e| self.is_current(key.tenant(), e)) else {
                spill.slots.remove(key.hash());
                return None;
            };
            if self.clock.now()
                >= entry
                    .expires_at
                    .checked_add(grace)
                    .unwrap_or(entry.expires_at)
            {
                return None;
            }
            let entry = Arc::new(entry);
            tier.insert(key.clone(), entry.clone());
            if !self.is_current(key.tenant(), &entry) {
                tier.cache.remove(key);
                return None;
            }
            spill
                .disk
                .hits
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Some(entry);
        };
        let entry = Arc::clone(&resident.value().entry);
        drop(resident);
        if !self.is_current(key.tenant(), &entry) {
            // Written since it was loaded: never serve it, and free the space.
            let _shared = tier
                .mutations
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            tier.cache.remove(key);
            return None;
        }
        let until = entry
            .expires_at
            .checked_add(grace)
            .unwrap_or(entry.expires_at);
        (self.clock.now() < until).then_some(entry)
    }

    fn is_current(&self, tenant: &TenantId, entry: &CacheEntry) -> bool {
        self.writes
            .is_current(tenant, entry.entities(), entry.loaded_at)
    }

    /// The single insert path, used by `put` and `promote`. See the module docs.
    fn guarded_insert(
        &self,
        key: Key,
        entry: Arc<CacheEntry>,
        served: Option<&Arc<CacheEntry>>,
    ) -> PutOutcome {
        let tenant = key.tenant().clone();
        let Some(tier) = self.tier(&tenant) else {
            return PutOutcome::UnknownTenant;
        };
        if entry.approx_bytes as usize > tier.config.max_entry_bytes() {
            return PutOutcome::TooLarge;
        }
        if !self.is_current(&tenant, &entry) {
            return PutOutcome::StaleVersion;
        }
        #[cfg(test)]
        self.run_hook();

        let (_exclusive, _shared);
        let previous = if let Some(expected) = served {
            _exclusive = tier
                .mutations
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            let Some(current) = tier.cache.get(&key) else {
                return PutOutcome::StaleVersion;
            };
            if !Arc::ptr_eq(&current.value().entry, expected) {
                return PutOutcome::StaleVersion;
            }
            Some(current)
        } else if entry.speculative && key.kind() == baid_core::KeyKind::Query {
            // A foreground search may have filled this exact key while the
            // background read was in flight. Never downgrade its answer.
            _exclusive = tier
                .mutations
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            if tier.cache.contains(&key)
                || tier.spill.as_ref().is_some_and(|s| s.slot(&key).is_some())
            {
                return PutOutcome::StaleVersion;
            }
            None
        } else if tier.spill.is_some() {
            // Order capacity-eviction callbacks with every directory mutation.
            _exclusive = tier
                .mutations
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            None
        } else {
            _shared = tier
                .mutations
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            None
        };
        let inserted = tier.insert(key.clone(), Arc::clone(&entry));

        if !self.is_current(&tenant, &entry) {
            tier.cache.remove(&key);
            return PutOutcome::StaleVersion;
        }
        inserted.value().admit();
        if let Some(old) = previous {
            old.value().promote();
        }
        PutOutcome::Stored
    }

    #[cfg(test)]
    fn run_hook(&self) {
        let hook = self
            .before_insert
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(h) = hook {
            h(self);
        }
    }

    #[cfg(test)]
    fn set_hook(&self, hook: Option<Hook>) {
        *self
            .before_insert
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = hook;
    }
}

#[async_trait]
impl CacheStore for RamStore {
    async fn get(&self, key: &Key) -> Option<Arc<CacheEntry>> {
        // Expired entries stay in place (LRU evicts them) so stale-if-error can still
        // reach them; they are just never returned here.
        self.current(key, Duration::ZERO).await
    }

    async fn get_stale(&self, key: &Key, grace: Duration) -> Option<Arc<CacheEntry>> {
        self.current(key, grace).await
    }

    fn contains(&self, key: &Key) -> bool {
        // foyer's `contains` does not touch LRU order, so checking before a prefetch does
        // not keep entries artificially hot.
        self.tier(key.tenant()).is_some_and(|t| {
            t.cache.contains(key)
                || t.spill
                    .as_ref()
                    .is_some_and(|s| s.slots.contains(key.hash()))
        })
    }

    async fn put(&self, key: Key, entry: CacheEntry) -> PutOutcome {
        self.guarded_insert(key, Arc::new(entry), None)
    }

    fn promote(&self, key: &Key, served: &Arc<CacheEntry>) -> bool {
        served.speculative
            && self.guarded_insert(key.clone(), Arc::new(served.promoted()), Some(served))
                == PutOutcome::Stored
    }

    fn remove(&self, key: &Key) -> bool {
        self.tier(key.tenant()).is_some_and(|tier| {
            let _shared = tier
                .mutations
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            let spilled = tier
                .spill
                .as_ref()
                .is_some_and(|s| s.slots.remove(key.hash()).is_some());
            tier.cache.remove(key).is_some() || spilled
        })
    }

    async fn flush(&self, scope: FlushScope) -> usize {
        let clear = |tier: &Tier| {
            let _exclusive = tier
                .mutations
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            let n = tier.stats().entries;
            tier.cache.clear();
            let disk = tier.spill.as_ref().map_or(0, |s| {
                let count = s.slots.usage();
                s.slots.clear();
                count
            });
            usize::try_from(n)
                .unwrap_or(usize::MAX)
                .saturating_add(disk)
        };
        match scope {
            FlushScope::All => {
                let tiers: Vec<Arc<Tier>> =
                    self.tiers.iter().map(|t| Arc::clone(t.value())).collect();
                tiers.iter().map(|t| clear(t)).sum()
            }
            FlushScope::Tenant(t) => self.tier(&t).map_or(0, |t| clear(&t)),
            FlushScope::Key(k) => usize::from(self.remove(&k)),
        }
    }

    fn write_seq(&self, tenant: &TenantId) -> WriteSeq {
        self.writes.seq(tenant)
    }

    fn mark_written(&self, tenant: &TenantId, entities: &[EntityId]) -> WriteSeq {
        self.writes.mark(tenant, entities)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use baid_core::{AdapterId, BackendQuery, LoadInfo, MemoryItem, NodeId, Priority};
    use futures::executor::block_on;

    use super::*;
    use crate::clock::ManualClock;

    fn t(s: &str) -> TenantId {
        TenantId::new(s).unwrap()
    }
    fn e(s: &str) -> EntityId {
        EntityId::new(s).unwrap()
    }
    fn adapter() -> AdapterId {
        AdapterId::new("mock").unwrap()
    }
    fn key(tenant: &str, entity: &str) -> Key {
        Key::derive(
            &t(tenant),
            &adapter(),
            &BackendQuery::Entity { id: e(entity) },
        )
    }
    fn item(text: &str, entities: &[&str]) -> MemoryItem {
        MemoryItem {
            id: NodeId::new(format!("n-{text}")).unwrap(),
            text: Arc::from(text),
            score: 1.0,
            tokens: 0,
            entities: entities.iter().map(|x| e(x)).collect(),
            as_of: None,
            source: adapter(),
        }
    }

    struct Fixture {
        store: Arc<RamStore>,
        clock: Arc<ManualClock>,
    }

    fn fixture(tenants: &[&str], capacity: usize) -> Fixture {
        let clock = Arc::new(ManualClock::new());
        let store = Arc::new(RamStore::new(clock.clone()));
        for tn in tenants {
            store.add_tenant(
                t(tn),
                TierConfig {
                    capacity_bytes: capacity,
                    shards: 1,
                    normal_pool_ratio: 0.9,
                },
            );
        }
        Fixture { store, clock }
    }

    impl Fixture {
        /// An entry built from a load that starts now: query names `query_entities`, the
        /// single result item mentions `item_entities`.
        fn load(
            &self,
            tenant: &str,
            query_entities: &[&str],
            item_entities: &[&str],
            text: &str,
            speculative: bool,
        ) -> CacheEntry {
            let q: Vec<EntityId> = query_entities.iter().map(|x| e(x)).collect();
            CacheEntry::new(
                vec![item(text, item_entities)],
                LoadInfo {
                    query_entities: &q,
                    loaded_at: self.store.write_seq(&t(tenant)),
                    source: adapter(),
                    ttl: Duration::from_secs(60),
                    speculative,
                },
                self.clock.now(),
            )
        }
        fn entry(&self, tenant: &str, entity: &str, text: &str, speculative: bool) -> CacheEntry {
            self.load(tenant, &[entity], &[entity], text, speculative)
        }
        fn text(&self, k: &Key) -> Option<String> {
            block_on(self.store.get(k)).map(|e| e.items[0].text.to_string())
        }
    }

    #[tokio::test]
    async fn nvme_replacing_lru_does_not_leave_a_second_copy() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.cache.nvme_dir = Some(dir.path().into());
        config.cache.nvme_bytes = baid_core::ByteSize::mib(64);
        let store = RamStore::open(&config).await.unwrap();
        let f = fixture(&["a"], 16384);
        store.add_tenant(t("a"), f.store.tier(&t("a")).unwrap().config);
        let k = key("a", "0");
        // The fifth insert evicts the first (same key) to make room.
        for i in [0, 1, 2, 3, 0] {
            let mut value = f.entry("a", "q", "value", false);
            value.approx_bytes = 3800;
            assert_eq!(
                store.put(key("a", &i.to_string()), value).await,
                PutOutcome::Stored
            );
        }
        assert!(store.contains(&k));
        assert_eq!(store.stats(&t("a")).unwrap().evicted, 1);
        assert_eq!(store.flush(FlushScope::All).await, 4);
        store.disk.as_ref().unwrap().cache.close().await.unwrap();
    }

    #[tokio::test]
    async fn nvme_trace() {
        let dir = tempfile::tempdir().unwrap();
        let clock = Arc::new(ManualClock::new());
        let mut store = RamStore::new(clock.clone());
        let disk = Arc::new(Disk::open(dir.path(), 64 << 20, clock.now()).await.unwrap());
        assert!(Disk::open(dir.path(), 64 << 20, clock.now()).await.is_err());
        store.disk = Some(disk.clone());
        let config = TierConfig {
            capacity_bytes: 16384,
            shards: 1,
            normal_pool_ratio: 0.9,
        };
        let f = Fixture {
            store: Arc::new(store),
            clock,
        };
        let s = &f.store;
        let k = key("a", "q");
        println!();
        for op in 0..12 {
            for age in [59, 60, 64, 65] {
                s.add_tenant(t("a"), config);
                let mut original = f.load("a", &["q"], &["result"], "original", false);
                // A real backend can return dated memories.
                original.items[0].as_of = Some(time::OffsetDateTime::UNIX_EPOCH);
                assert_eq!(s.put(k.clone(), original.clone()).await, PutOutcome::Stored);
                let tier = s.tier(&t("a")).unwrap();
                for n in 0..8 {
                    let mut filler = f.entry("a", "other", "filler", false);
                    filler.approx_bytes = 4000;
                    assert_eq!(
                        s.put(key("a", &n.to_string()), filler).await,
                        PutOutcome::Stored
                    );
                }
                assert!(!tier.cache.contains(&k));
                let id = tier.spill.as_ref().unwrap().slot(&k).unwrap();
                disk.cache.storage().wait().await;
                assert!(matches!(
                    disk.cache.storage().load(&id).await.unwrap(),
                    foyer::Load::Entry { .. }
                ));
                f.clock.advance(Duration::from_secs(age));
                match op {
                    1 => {
                        s.mark_written(&t("a"), &[e("q")]);
                    }
                    2 => {
                        s.mark_written(&t("a"), &[e("result")]);
                    }
                    3 => {
                        s.mark_written(&t("b"), &[e("result")]);
                    }
                    4 => assert_eq!(s.flush(FlushScope::Key(k.clone())).await, 1),
                    5 => assert_eq!(s.flush(FlushScope::Tenant(t("a"))).await, 9),
                    6 => assert_eq!(s.flush(FlushScope::All).await, 9),
                    7 => s.add_tenant(t("a"), config),
                    8 => {
                        s.mark_written(&t("a"), &[e("unrelated")]);
                    }
                    9 => {
                        s.put(k.clone(), f.entry("a", "q", "replacement", false))
                            .await;
                    }
                    // Force a removal or a tier swap while a read is outstanding.
                    10 => s.set_hook(Some(Arc::new(|s| {
                        assert!(s.remove(&key("a", "q")));
                    }))),
                    11 => s.set_hook(Some(Arc::new(move |s| s.add_tenant(t("a"), config)))),
                    _ => {}
                }
                let before = s.nvme_hits();
                let fresh = s.get(&k).await;
                s.set_hook(None);
                let grace = s.get_stale(&k, Duration::from_secs(5)).await;
                let text = |v: &Option<Arc<CacheEntry>>| {
                    v.as_ref().map_or("miss", |e| {
                        if e.items[0].text.as_ref() == "replacement" {
                            "new"
                        } else {
                            assert_eq!(e.as_ref(), &original);
                            "old"
                        }
                    })
                };
                let hits = s.nvme_hits() - before;
                println!("NVME {op} {age} {} {} {hits}", text(&fresh), text(&grace));
                assert_eq!(hits, u64::from(matches!(op, 0 | 3 | 8) && age < 65));
                if hits == 1 {
                    assert!(tier.cache.contains(&k));
                }
            }
        }
        disk.cache.close().await.unwrap();
        drop(f);
        drop(disk);
        let reopened = Disk::open(dir.path(), 64 << 20, std::time::Instant::now())
            .await
            .unwrap();
        assert!(!reopened.cache.contains(&0), "a restart must start cold");
        reopened.cache.close().await.unwrap();
    }

    #[test]
    fn put_then_get() {
        let f = fixture(&["acme"], 1 << 20);
        let k = key("acme", "x");
        let out = block_on(f.store.put(k.clone(), f.entry("acme", "x", "hello", false)));
        assert_eq!(out, PutOutcome::Stored);
        assert_eq!(f.text(&k).as_deref(), Some("hello"));
        assert!(f.store.contains(&k));
        assert_eq!(f.store.stats(&t("acme")).unwrap().entries, 1);
    }

    #[test]
    fn unknown_tenant_is_refused() {
        let f = fixture(&["acme"], 1 << 20);
        let k = key("ghost", "x");
        let out = block_on(f.store.put(k.clone(), f.entry("ghost", "x", "boo", false)));
        assert_eq!(out, PutOutcome::UnknownTenant);
        assert_eq!(f.text(&k), None);
    }

    #[test]
    fn tenants_with_same_entity_do_not_share() {
        let f = fixture(&["a", "b"], 1 << 20);
        block_on(
            f.store
                .put(key("a", "x"), f.entry("a", "x", "a's data", false)),
        );
        assert_eq!(f.text(&key("b", "x")), None);
    }

    #[test]
    fn expired_entries_are_not_returned() {
        let f = fixture(&["acme"], 1 << 20);
        let k = key("acme", "x");
        block_on(f.store.put(k.clone(), f.entry("acme", "x", "hello", false)));
        f.clock.advance(Duration::from_secs(59));
        assert!(f.text(&k).is_some());
        f.clock.advance(Duration::from_secs(1));
        assert_eq!(f.text(&k), None);
    }

    #[test]
    fn get_stale_serves_expired_entries_within_the_grace_only() {
        let f = fixture(&["acme"], 1 << 20);
        let k = key("acme", "x");
        let stale = |k: &Key, grace: u64| {
            block_on(f.store.get_stale(k, Duration::from_secs(grace)))
                .map(|e| e.items[0].text.to_string())
        };
        block_on(f.store.put(k.clone(), f.entry("acme", "x", "hello", true)));
        assert_eq!(stale(&k, 0).as_deref(), Some("hello"), "fresh is fine");
        f.clock.advance(Duration::from_secs(60)); // ttl reached
        assert_eq!(f.text(&k), None, "get refuses it");
        assert_eq!(stale(&k, 0), None, "no grace, no answer");
        assert_eq!(stale(&k, 30).as_deref(), Some("hello"), "inside the window");
        f.clock.advance(Duration::from_secs(30));
        assert_eq!(stale(&k, 30), None, "the window is exclusive at its end");
        assert!(f.store.contains(&k), "expired entries are left for LRU");
        assert_eq!(f.store.prefetch_stats().pending(), 1);
    }

    /// Stale-if-error relaxes only the TTL: an entry a write invalidated is never served,
    /// however wide the window.
    #[test]
    fn get_stale_never_serves_invalidated_entries() {
        let f = fixture(&["acme"], 1 << 20);
        let k = key("acme", "q");
        let e1 = f.load("acme", &[], &["acme"], "acme renews in March", false);
        block_on(f.store.put(k.clone(), e1));
        f.clock.advance(Duration::from_secs(61));
        f.store.mark_written(&t("acme"), &[e("acme")]);
        assert!(block_on(f.store.get_stale(&k, Duration::from_secs(3_600))).is_none());
        assert!(!f.store.contains(&k), "and the space is freed");
    }

    #[test]
    fn put_after_a_write_is_rejected() {
        let f = fixture(&["acme"], 1 << 20);
        let k = key("acme", "x");
        let stale = f.entry("acme", "x", "old", false); // load started before the write
        f.store.mark_written(&t("acme"), &[e("x")]);
        assert_eq!(
            block_on(f.store.put(k.clone(), stale)),
            PutOutcome::StaleVersion
        );
        assert_eq!(f.text(&k), None);
    }

    /// The hole in the original design: the write touched an entity the query never named,
    /// which only showed up in the results.
    #[test]
    fn write_to_an_entity_seen_only_in_results_is_caught() {
        let f = fixture(&["acme"], 1 << 20);
        let k = key("acme", "q");
        let stale = f.load("acme", &[], &["acme"], "acme renews in March", false);
        f.store.mark_written(&t("acme"), &[e("acme")]);
        assert_eq!(
            block_on(f.store.put(k.clone(), stale)),
            PutOutcome::StaleVersion
        );
    }

    /// Even with no invalidator evicting anything, a hit is never served after a write
    /// to one of its entities.
    #[test]
    fn get_refuses_entries_written_since_load() {
        let f = fixture(&["acme"], 1 << 20);
        let k = key("acme", "q");
        let fresh = f.load("acme", &[], &["acme", "globex"], "both", false);
        assert_eq!(block_on(f.store.put(k.clone(), fresh)), PutOutcome::Stored);
        f.store.mark_written(&t("acme"), &[e("other")]);
        assert!(f.text(&k).is_some(), "unrelated write keeps it");
        f.store.mark_written(&t("acme"), &[e("globex")]);
        assert_eq!(f.text(&k), None, "write to a mentioned entity drops it");
        assert!(!f.store.contains(&k), "and frees the space");
    }

    /// The G1 race, forced deterministically: the write lands between the put's first
    /// check and its insert.
    #[test]
    fn write_between_check_and_insert_is_caught() {
        let f = fixture(&["acme"], 1 << 20);
        let k = key("acme", "x");
        let k2 = k.clone();
        f.store.set_hook(Some(Arc::new(move |s: &RamStore| {
            s.mark_written(&t("acme"), &[e("x")]);
            s.remove(&k2); // key not inserted yet: the writer's evict finds nothing
        })));
        let out = block_on(f.store.put(k.clone(), f.entry("acme", "x", "old", true)));
        f.store.set_hook(None);
        assert_eq!(f.store.prefetch_stats(), PrefetchStats::default());
        assert_eq!(out, PutOutcome::StaleVersion);
        assert!(!f.store.contains(&k), "pre-write data must not survive");
    }

    #[test]
    fn delayed_search_prefetch_keeps_the_demand_winner() {
        let f = fixture(&["acme"], 1 << 20);
        let query = BackendQuery::Search {
            text: "x".into(),
            filters: Default::default(),
            limit: 20,
        };
        let k = Key::derive(&t("acme"), &adapter(), &query);
        let slow = f.entry("acme", "x", "guess", true);
        let demand = f.entry("acme", "x", "direct", false);
        assert_eq!(block_on(f.store.put(k.clone(), demand)), PutOutcome::Stored);
        assert_eq!(
            block_on(f.store.put(k.clone(), slow)),
            PutOutcome::StaleVersion
        );
        assert_eq!(f.text(&k).as_deref(), Some("direct"));
        assert_eq!(f.store.prefetch_stats(), PrefetchStats::default());
    }

    #[test]
    fn promote_marks_speculative_entries_used() {
        let f = fixture(&["acme"], 1 << 20);
        let k = key("acme", "x");
        block_on(f.store.put(k.clone(), f.entry("acme", "x", "guess", true)));
        let served = block_on(f.store.get(&k)).unwrap();
        assert!(served.speculative);
        assert!(f.store.promote(&k, &served));
        let got = block_on(f.store.get(&k)).unwrap();
        assert!(!got.speculative);
        assert_eq!(got.priority, Priority::Normal);
        assert!(!f.store.promote(&k, &served), "already promoted");
        let s = f.store.stats(&t("acme")).unwrap();
        assert_eq!((s.speculative_wasted, s.entries), (0, 1));
    }

    #[test]
    fn promote_cannot_resurrect_invalidated_data() {
        let f = fixture(&["acme"], 1 << 20);
        let k = key("acme", "x");
        block_on(f.store.put(k.clone(), f.entry("acme", "x", "guess", true)));
        let served = block_on(f.store.get(&k)).unwrap();
        f.store.mark_written(&t("acme"), &[e("x")]);
        assert!(!f.store.promote(&k, &served));
    }

    #[test]
    fn delayed_hit_cannot_promote_a_same_version_replacement() {
        let f = fixture(&["acme"], 1 << 20);
        let k = key("acme", "x");
        let fill = || block_on(f.store.put(k.clone(), f.entry("acme", "x", "guess", true)));
        assert_eq!(fill(), PutOutcome::Stored);
        let old = block_on(f.store.get(&k)).unwrap();
        assert_eq!(fill(), PutOutcome::Stored);
        let replacement = block_on(f.store.get(&k)).unwrap();
        assert!(!f.store.promote(&k, &old));
        assert!(Arc::ptr_eq(
            &block_on(f.store.get(&k)).unwrap(),
            &replacement
        ));
        assert!(f.store.promote(&k, &replacement));
    }

    #[test]
    fn racing_hits_have_one_promotion_winner() {
        let f = fixture(&["acme"], 1 << 20);
        let k = key("acme", "x");
        block_on(f.store.put(k.clone(), f.entry("acme", "x", "guess", true)));
        let served = block_on(f.store.get(&k)).unwrap();
        let start = std::sync::Barrier::new(8);
        let winners = std::thread::scope(|scope| {
            let hits: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        f.store.promote(&k, &served)
                    })
                })
                .collect();
            hits.into_iter()
                .filter_map(|hit| hit.join().unwrap().then_some(()))
                .count()
        });
        assert_eq!(winners, 1);
        assert_eq!(
            f.store.prefetch_stats(),
            PrefetchStats {
                filled: 1,
                used: 1,
                wasted: 0
            }
        );
    }

    /// Enumerate every four-step history of a single key. Lean computes its own
    /// expected counters from the base-five history index.
    #[test]
    fn prefetch_lifecycle_trace() {
        println!();
        for trace in 0..625 {
            let f = fixture(&["acme"], 1 << 20);
            let k = key("acme", "x");
            let mut ops = trace;
            for step in 0..4 {
                match ops % 5 {
                    op @ (0 | 1) => {
                        let entry = f.entry("acme", "x", "value", op == 0);
                        assert_eq!(block_on(f.store.put(k.clone(), entry)), PutOutcome::Stored);
                    }
                    2 => {
                        if let Some(hit) = block_on(f.store.get(&k)) {
                            f.store.promote(&k, &hit);
                        }
                    }
                    3 => {
                        f.store.remove(&k);
                    }
                    _ => {
                        block_on(f.store.flush(FlushScope::All));
                    }
                }
                ops /= 5;
                let s = f.store.prefetch_stats();
                assert_eq!(
                    s.wasted,
                    f.store.stats(&t("acme")).unwrap().speculative_wasted
                );
                println!(
                    "FILL {trace} {step} {} {} {} {}",
                    s.filled,
                    s.used,
                    s.wasted,
                    s.pending()
                );
            }
        }
    }

    #[test]
    fn retiring_a_tier_accounts_for_outstanding_fills_once() {
        let f = fixture(&["acme", "beta"], 1 << 20);
        let put = |tenant: &str| {
            let entry = f.entry(tenant, "x", "guess", true);
            assert_eq!(
                block_on(f.store.put(key(tenant, "x"), entry)),
                PutOutcome::Stored
            );
        };
        put("acme");
        put("beta");
        let old = block_on(f.store.get(&key("acme", "x"))).unwrap();
        f.store
            .add_tenant(t("acme"), TierConfig::with_capacity(2 << 20));
        assert_eq!(f.store.prefetch_stats().wasted, 1);
        put("acme");
        assert!(!f.store.promote(&key("acme", "x"), &old));
        assert!(f.store.remove_tenant(&t("beta")));
        assert_eq!(
            f.store.prefetch_stats(),
            PrefetchStats {
                filled: 3,
                used: 0,
                wasted: 2
            }
        );
        block_on(f.store.flush(FlushScope::All));
        assert_eq!(f.store.prefetch_stats().wasted, 3);
    }

    #[test]
    fn speculative_entries_are_evicted_first() {
        let probe = fixture(&["acme"], 1 << 20);
        let weight = probe.entry("acme", "e0", "payload", false).approx_bytes as usize + 200;
        // Room for about 6 entries; the per-entry limit is a quarter of the capacity.
        let f = fixture(&["acme"], weight * 6);
        let spec: Vec<Key> = (0..3).map(|i| key("acme", &format!("s{i}"))).collect();
        let norm: Vec<Key> = (0..5).map(|i| key("acme", &format!("n{i}"))).collect();
        for (i, k) in spec.iter().enumerate() {
            let entry = f.entry("acme", &format!("s{i}"), "payload", true);
            assert_eq!(block_on(f.store.put(k.clone(), entry)), PutOutcome::Stored);
        }
        for (i, k) in norm.iter().enumerate() {
            block_on(f.store.put(
                k.clone(),
                f.entry("acme", &format!("n{i}"), "payload", false),
            ));
        }
        assert!(
            norm.iter().all(|k| f.store.contains(k)),
            "normal entries kept"
        );
        let spec_left = spec.iter().filter(|k| f.store.contains(k)).count();
        assert!(spec_left < 3, "a speculative entry made room");
        let s = f.store.stats(&t("acme")).unwrap();
        assert_eq!(s.speculative_wasted, (3 - spec_left) as u64);
        assert_eq!(f.store.prefetch_stats().wasted, s.speculative_wasted);
        assert!(s.usage_bytes <= s.capacity_bytes);
    }

    #[test]
    fn oversized_entries_are_refused() {
        let f = fixture(&["acme"], 4_000);
        let mut big = f.entry("acme", "x", "x", false);
        big.approx_bytes = 2_000; // limit is 4_000 / 1 shard / 4 = 1_000
        assert_eq!(
            block_on(f.store.put(key("acme", "x"), big)),
            PutOutcome::TooLarge
        );
    }

    #[test]
    fn flush_scopes() {
        let f = fixture(&["a", "b"], 1 << 20);
        for (tn, ent) in [("a", "x"), ("a", "y"), ("b", "x")] {
            block_on(f.store.put(key(tn, ent), f.entry(tn, ent, "v", false)));
        }
        assert_eq!(block_on(f.store.flush(FlushScope::Key(key("a", "y")))), 1);
        assert_eq!(block_on(f.store.flush(FlushScope::Tenant(t("a")))), 1);
        assert_eq!(f.text(&key("a", "x")), None);
        assert!(f.text(&key("b", "x")).is_some(), "other tenant untouched");
        assert_eq!(block_on(f.store.flush(FlushScope::All)), 1);
        assert_eq!(f.store.stats(&t("b")).unwrap().entries, 0);
    }

    /// Real threads racing a loader against a writer, many times over. Afterwards nothing
    /// cached may predate the write. Checked on the raw tier, bypassing `get`'s own
    /// re-check, so this exercises the put path alone.
    #[test]
    fn concurrent_put_and_write_never_store_stale_data() {
        let f = fixture(&["acme"], 1 << 22);
        let k = key("acme", "x");
        for round in 0..2_000 {
            let entry = f.entry("acme", "x", &format!("r{round}"), false);
            let (s1, s2, k1, k2) = (f.store.clone(), f.store.clone(), k.clone(), k.clone());
            let loader = std::thread::spawn(move || block_on(s1.put(k1, entry)));
            let writer = std::thread::spawn(move || {
                s2.mark_written(&t("acme"), &[e("x")]);
                s2.remove(&k2);
            });
            loader.join().unwrap();
            writer.join().unwrap();
            let tier = f.store.tier(&t("acme")).unwrap();
            if let Some(raw) = tier.cache.get(&k) {
                assert!(
                    f.store.is_current(&t("acme"), &raw.value().entry),
                    "round {round}: stale entry survived a write"
                );
            }
        }
    }
}
