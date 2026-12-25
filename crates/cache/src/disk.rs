//! A shared foyer device, with a private, bounded directory per tenant.
//! Only the directory can name a spill. Slots are never reused, so delayed
//! writes cannot undo removal, replacement, flush or tenant retirement.

use std::fs::File;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

use baid_core::{AdapterId, CacheEntry, EntityId, Key, LoadInfo, MemoryItem, NodeId, Priority};
use foyer::{
    BlockEngineConfig, Cache, CacheBuilder, DeviceBuilder, FsDeviceBuilder, HybridCache,
    HybridCacheBuilder, HybridCachePolicy, Load, PsyncIoEngineConfig, RecoverMode,
};

const FORMAT: u8 = 1;
const BLOCK: usize = 4 << 20;

pub(crate) struct Disk {
    pub(crate) cache: HybridCache<u64, Vec<u8>>,
    epoch: Instant,
    next: AtomicU64,
    pub(crate) hits: AtomicU64,
    _lock: File,
}

impl Disk {
    pub(crate) async fn open(dir: &Path, bytes: u64, epoch: Instant) -> io::Result<Self> {
        let dir = dir.join("baid-nvme");
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder.recursive(true).create(&dir)?;
        let lock = File::create(dir.join("LOCK"))?;
        lock.try_lock().map_err(io::Error::from)?;
        let capacity = usize::try_from(bytes).map_err(io::Error::other)?;
        if capacity < 64 << 20 {
            return Err(io::Error::other("NVMe cache needs at least 64 MiB"));
        }
        // One file descriptor per block. Bound the count for large devices.
        let block_size = BLOCK.max(capacity.div_ceil(128));
        let device = FsDeviceBuilder::new(dir)
            .with_capacity(capacity)
            .build()
            .map_err(io::Error::other)?;
        // Keep the existing tenant LRUs as the only RAM tier. Never recover
        // records across restarts: the write log and monotonic clock are local.
        let cache = HybridCacheBuilder::new()
            .with_policy(HybridCachePolicy::WriteOnInsertion)
            .memory(1)
            .with_shards(1)
            .storage()
            .with_recover_mode(RecoverMode::None)
            .with_io_engine_config(PsyncIoEngineConfig::new())
            .with_engine_config(BlockEngineConfig::new(device).with_block_size(block_size))
            .build()
            .await
            .map_err(io::Error::other)?;
        Ok(Self {
            cache,
            epoch,
            next: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            _lock: lock,
        })
    }
}

// MemoryItem's HTTP timestamp uses RFC 3339 and deserialize_any, which
// postcard cannot decode. Use time's native binary representation here.
type Item = (
    NodeId,
    Arc<str>,
    f32,
    u32,
    Vec<EntityId>,
    Option<time::OffsetDateTime>,
    AdapterId,
);

// Format byte, creation offset, original TTL, write stamp, priority, source,
// dependencies (including query-only entities), and items in backend order.
type Record = (
    u8,
    Duration,
    Duration,
    u64,
    Priority,
    AdapterId,
    Vec<EntityId>,
    Vec<Item>,
);

fn encode(e: &CacheEntry, epoch: Instant) -> Option<Vec<u8>> {
    let offset = e.created_at.checked_duration_since(epoch)?;
    let ttl = e.expires_at.checked_duration_since(e.created_at)?;
    let items: Vec<_> = e
        .items
        .iter()
        .map(|m| {
            (
                &m.id,
                &m.text,
                m.score,
                m.tokens,
                m.entities.as_slice(),
                m.as_of,
                &m.source,
            )
        })
        .collect();
    postcard::to_allocvec(&(
        FORMAT,
        offset,
        ttl,
        e.loaded_at,
        e.priority,
        &e.source,
        e.entities(),
        items,
    ))
    .ok()
}

fn decode(bytes: &[u8], epoch: Instant) -> Option<CacheEntry> {
    if bytes.first() != Some(&FORMAT) {
        return None;
    }
    let ((_, offset, ttl, loaded_at, priority, source, entities, items), []) =
        postcard::take_from_bytes::<Record>(bytes).ok()?
    else {
        return None;
    };
    let items = items
        .into_iter()
        .map(
            |(id, text, score, tokens, entities, as_of, source)| MemoryItem {
                id,
                text,
                score,
                tokens,
                entities: entities.into(),
                as_of,
                source,
            },
        )
        .collect();
    let mut e = CacheEntry::new(
        items,
        LoadInfo {
            query_entities: &entities,
            loaded_at,
            source,
            ttl,
            speculative: false,
        },
        epoch.checked_add(offset)?,
    );
    e.priority = priority;
    Some(e)
}

pub(crate) struct Spill {
    pub(crate) disk: Arc<Disk>,
    pub(crate) slots: Cache<[u8; 32], u64>,
}

impl Spill {
    pub(crate) fn new(disk: Arc<Disk>, ram: usize) -> Self {
        // One directory entry per KiB of tenant RAM, independent of key lengths.
        Self {
            disk,
            slots: CacheBuilder::new((ram / 1024).max(1))
                .with_shards(1)
                .build(),
        }
    }

    // Only called on capacity eviction, under the tenant's mutation lock.
    pub(crate) fn evict(&self, key: &Key, entry: &CacheEntry) {
        if entry.speculative || entry.approx_bytes as usize >= BLOCK {
            return;
        }
        let Some(bytes) = encode(entry, self.disk.epoch) else {
            return;
        };
        if bytes.len() >= BLOCK - 8192 {
            return;
        }
        let id = self.disk.next.fetch_add(1, Relaxed);
        if self.disk.cache.storage_writer(id).insert(bytes).is_some() {
            self.slots.insert(*key.hash(), id);
        }
    }

    pub(crate) fn slot(&self, key: &Key) -> Option<u64> {
        Some(*self.slots.get(key.hash())?.value())
    }

    pub(crate) async fn load(&self, id: u64) -> Option<CacheEntry> {
        match self.disk.cache.storage().load(&id).await.ok()? {
            Load::Entry { value, .. } => decode(&value, self.disk.epoch),
            Load::Piece { piece, .. } => decode(piece.value(), self.disk.epoch),
            Load::Miss | Load::Throttled => None,
        }
    }
}

#[test]
fn nvme_rejects_unknown_truncated_and_extended_records() {
    let now = Instant::now();
    let e = CacheEntry::new(
        Vec::new(),
        LoadInfo {
            query_entities: &[],
            loaded_at: 9,
            source: AdapterId::new("test").unwrap(),
            ttl: Duration::from_secs(30),
            speculative: false,
        },
        now,
    );
    let mut bytes = encode(&e, now).unwrap();
    assert_eq!(decode(&bytes, now), Some(e));
    assert!(decode(&bytes[..bytes.len() - 1], now).is_none());
    bytes[0] = FORMAT + 1;
    assert!(decode(&bytes, now).is_none());
    bytes[0] = FORMAT;
    bytes.push(0);
    assert!(decode(&bytes, now).is_none());
}
