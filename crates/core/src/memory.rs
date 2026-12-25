//! [`MemoryBackend`]: a non-durable, in-process memory backend.
//!
//! It backs the `memory` adapter kind (development, demos, a sidecar smoke test) and is the
//! reference backend for property tests. Data lives only as long as the process.
//!
//! Search is naive word overlap: an item matches if its normalised text contains any word
//! of the normalised query, scored by the fraction of query words it contains.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;

use crate::backend::{BackendResult, Capabilities, Fact, Health, WriteAck};
use crate::error::BackendError;
use crate::item::MemoryItem;
use crate::key::normalise;
use crate::traits::Backend;
use crate::types::{AdapterId, BackendQuery, EntityId, NodeId, TenantId};

/// A stored memory: the item plus what search filters on but items do not carry.
#[derive(Clone)]
struct Entry {
    item: MemoryItem,
    labels: Vec<String>,
}

/// An in-process backend. Every tenant's items are kept apart.
pub struct MemoryBackend {
    id: AdapterId,
    items: Mutex<HashMap<TenantId, Vec<Entry>>>,
    idempotency: Mutex<HashMap<(TenantId, String), WriteAck>>,
    next_node: AtomicU64,
}

impl Default for MemoryBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryBackend {
    /// An empty backend with adapter id `memory`.
    pub fn new() -> Self {
        Self::with_id("memory")
    }

    /// An empty backend with the given adapter id (must be a valid [`AdapterId`]).
    pub fn with_id(id: &str) -> Self {
        MemoryBackend {
            id: AdapterId::new(id).unwrap_or_else(|_| unreachable!("caller passes a valid id")),
            items: Mutex::new(HashMap::new()),
            idempotency: Mutex::new(HashMap::new()),
            next_node: AtomicU64::new(1),
        }
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<TenantId, Vec<Entry>>> {
        self.items.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn new_node_id(&self) -> NodeId {
        let n = self.next_node.fetch_add(1, Ordering::SeqCst);
        NodeId::new(format!("m{n}")).unwrap_or_else(|_| unreachable!("valid id"))
    }

    /// Stores an item directly. Returns its node id.
    pub fn seed(&self, tenant: &TenantId, text: &str, entities: &[&str]) -> NodeId {
        let id = self.new_node_id();
        let item = MemoryItem {
            id: id.clone(),
            text: Arc::from(text),
            score: 0.0,
            tokens: 0,
            entities: entities
                .iter()
                .filter_map(|e| EntityId::new(e).ok())
                .collect(),
            as_of: None,
            source: self.id.clone(),
        };
        self.lock().entry(tenant.clone()).or_default().push(Entry {
            item,
            labels: Vec::new(),
        });
        id
    }

    /// The item stored as `node`, if any.
    pub fn item_now(&self, tenant: &TenantId, node: &NodeId) -> Option<MemoryItem> {
        let all = self.lock();
        let items = all.get(tenant)?;
        items
            .iter()
            .find(|e| &e.item.id == node)
            .map(|e| e.item.clone())
    }

    /// Deletes the item stored as `node` and returns it, if it was there.
    pub fn retract_now(&self, tenant: &TenantId, node: &NodeId) -> Option<MemoryItem> {
        let mut all = self.lock();
        let items = all.get_mut(tenant)?;
        let i = items.iter().position(|e| &e.item.id == node)?;
        Some(items.remove(i).item)
    }

    /// Runs queries synchronously.
    pub fn query_now(&self, tenant: &TenantId, queries: &[BackendQuery]) -> Vec<BackendResult> {
        let all = self.lock();
        let items = all.get(tenant).map_or(&[][..], Vec::as_slice);
        queries.iter().map(|q| run(items, q)).collect()
    }

    /// Stores a fact synchronously. A repeated idempotency key returns the first write's
    /// acknowledgement without storing again.
    pub fn write_now(&self, tenant: &TenantId, fact: &Fact) -> WriteAck {
        let key = fact
            .idempotency_key
            .as_ref()
            .map(|k| (tenant.clone(), k.clone()));
        let mut seen = self
            .idempotency
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(ack) = key.as_ref().and_then(|k| seen.get(k)) {
            return ack.clone();
        }
        let node = self.new_node_id();
        let item = MemoryItem {
            id: node.clone(),
            text: Arc::from(fact.text.as_str()),
            score: 0.0,
            tokens: 0,
            entities: fact.entities.iter().cloned().collect(),
            as_of: fact.as_of,
            source: self.id.clone(),
        };
        self.lock().entry(tenant.clone()).or_default().push(Entry {
            item,
            labels: fact.labels.clone(),
        });
        let ack = WriteAck {
            node,
            entities: fact.entities.clone(),
            version: Some(1),
        };
        if let Some(k) = key {
            seen.insert(k, ack.clone());
        }
        ack
    }
}

/// Word-overlap relevance used by the in-process and object-store backends, which have no
/// search engine: the fraction of the query's normalised words that occur in the normalised
/// text. `None` when no word matches.
pub fn text_score(query: &str, text: &str) -> Option<f32> {
    let query = normalise(query);
    let words: Vec<&str> = query.split(' ').filter(|w| !w.is_empty()).collect();
    if words.is_empty() {
        return None;
    }
    let text = normalise(text);
    let hits = words.iter().filter(|w| text.contains(**w)).count();
    (hits > 0).then_some(hits as f32 / words.len() as f32)
}

/// Memories mentioning `entity` (score 1.0), plus at `hops >= 2` memories mentioning an
/// entity co-mentioned with it (score 0.5). Newest first within a score.
fn neighbourhood(entries: &[Entry], entity: &EntityId, hops: u8, limit: usize) -> Vec<MemoryItem> {
    let scored = |i: &MemoryItem, score: f32| {
        let mut i = i.clone();
        i.score = score;
        i
    };
    let mut out: Vec<MemoryItem> = entries
        .iter()
        .rev()
        .map(|e| &e.item)
        .filter(|i| mentions(i, entity))
        .map(|i| scored(i, 1.0))
        .collect();
    if hops >= 2 {
        let next: Vec<EntityId> = out
            .iter()
            .flat_map(|i| i.entities.iter().cloned())
            .filter(|e| e != entity)
            .collect();
        let second: Vec<MemoryItem> = entries
            .iter()
            .rev()
            .map(|e| &e.item)
            .filter(|i| !mentions(i, entity) && next.iter().any(|e| mentions(i, e)))
            .map(|i| scored(i, 0.5))
            .collect();
        out.extend(second);
    }
    out.truncate(limit);
    out
}

fn mentions(i: &MemoryItem, e: &EntityId) -> bool {
    i.entities.iter().any(|x| x == e)
}

fn run(entries: &[Entry], q: &BackendQuery) -> BackendResult {
    let mut hits: Vec<MemoryItem> = match q {
        BackendQuery::Search {
            text,
            filters,
            limit,
        } => {
            let mut scored: Vec<MemoryItem> = entries
                .iter()
                .filter(|e| {
                    filters.labels.is_empty() || e.labels.iter().any(|l| filters.labels.contains(l))
                })
                .map(|e| &e.item)
                .filter(|i| {
                    filters.entity_ids.is_empty()
                        || filters.entity_ids.iter().any(|e| mentions(i, e))
                })
                .filter(|i| match (filters.since, i.as_of) {
                    (Some(since), Some(at)) => at >= since,
                    (Some(_), None) => false,
                    (None, _) => true,
                })
                .filter_map(|i| {
                    text_score(text, &i.text).map(|score| {
                        let mut i = i.clone();
                        i.score = score;
                        i
                    })
                })
                .collect();
            scored.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id)));
            scored.truncate(usize::from(*limit));
            scored
        }
        BackendQuery::Neighbourhood {
            entity,
            hops,
            limit,
        } => neighbourhood(entries, entity, *hops, usize::from(*limit)),
        BackendQuery::Entity { id } => neighbourhood(entries, id, 1, 1),
    };
    for i in &mut hits {
        if i.score == 0.0 {
            i.score = 1.0;
        }
    }
    BackendResult { items: hits }
}

// The in-memory one-hop scan is exhaustive below its limit. Search those
// facts locally and query only the remaining entities. Both halves use run()
// so scoring and the time filter stay identical to an ordinary search.
fn from_neighbours(
    backend: &MemoryBackend,
    tenant: &TenantId,
    query: &BackendQuery,
    cached: &[crate::Neighbourhood<'_>],
) -> Option<BackendResult> {
    let BackendQuery::Search {
        text,
        filters,
        limit,
    } = query
    else {
        return None;
    };
    if !filters.labels.is_empty()
        || cached.is_empty()
        || cached
            .iter()
            .any(|c| !c.under_limit || !filters.entity_ids.contains(c.entity))
    {
        return None;
    }
    let mut unique = std::collections::HashSet::new();
    let local: Vec<_> = cached
        .iter()
        .flat_map(|c| c.items)
        .filter(|item| unique.insert(&item.id))
        .map(|item| Entry {
            item: item.clone(),
            labels: Vec::new(),
        })
        .collect();
    let mut result = run(&local, query);
    let mut rest = filters.clone();
    rest.entity_ids
        .retain(|id| !cached.iter().any(|c| c.entity == id));
    if !rest.entity_ids.is_empty() {
        let missing = BackendQuery::Search {
            text: text.clone(),
            filters: rest,
            limit: *limit,
        };
        let remote = backend.query_now(tenant, &[missing]).pop()?;
        result.items.extend(remote.items);
        result
            .items
            .sort_by(|a, b| b.score.total_cmp(&a.score).then(a.id.cmp(&b.id)));
        result.items.dedup_by(|a, b| a.id == b.id);
        result.items.truncate(usize::from(*limit));
    }
    Some(result)
}

#[async_trait]
impl Backend for MemoryBackend {
    fn id(&self) -> AdapterId {
        self.id.clone()
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            native_batch: true,
            max_batch: 64,
            neighbourhood: true,
            change_feed: false,
            versions: true,
            retract: true,
        }
    }

    async fn query_batch(
        &self,
        tenant: &TenantId,
        queries: &[BackendQuery],
    ) -> Result<Vec<BackendResult>, BackendError> {
        Ok(self.query_now(tenant, queries))
    }

    async fn search_cached(
        &self,
        tenant: &TenantId,
        query: &BackendQuery,
        cached: &[crate::Neighbourhood<'_>],
    ) -> Result<Option<BackendResult>, BackendError> {
        Ok(from_neighbours(self, tenant, query, cached))
    }

    async fn write(&self, tenant: &TenantId, fact: &Fact) -> Result<WriteAck, BackendError> {
        Ok(self.write_now(tenant, fact))
    }

    async fn health(&self) -> Health {
        Health::Up
    }

    async fn item(
        &self,
        tenant: &TenantId,
        node: &NodeId,
    ) -> Result<Option<MemoryItem>, BackendError> {
        Ok(self.item_now(tenant, node))
    }

    async fn retract(
        &self,
        tenant: &TenantId,
        node: &NodeId,
    ) -> Result<Option<MemoryItem>, BackendError> {
        Ok(self.retract_now(tenant, node))
    }
}

#[cfg(test)]
mod reuse {
    use super::*;
    use crate::{Filters, Neighbourhood};

    #[test]
    fn merge_is_the_original_top_k_even_with_shared_facts() {
        let b = MemoryBackend::new();
        let t = TenantId::new("t").unwrap();
        let a = EntityId::new("a").unwrap();
        let z = EntityId::new("z").unwrap();
        b.seed(&t, "red", &["a"]);
        b.seed(&t, "red blue", &["a", "z"]);
        b.seed(&t, "blue", &["z"]);
        let items = b.query_now(
            &t,
            &[BackendQuery::Neighbourhood {
                entity: a.clone(),
                hops: 1,
                limit: 40,
            }],
        );
        let n = Neighbourhood {
            entity: &a,
            items: &items[0].items,
            under_limit: true,
        };
        for limit in 1..=4 {
            let mut q = BackendQuery::Search {
                text: "red blue".into(),
                filters: Filters {
                    entity_ids: vec![a.clone(), z.clone()],
                    ..Default::default()
                },
                limit,
            };
            let direct = b.query_now(&t, std::slice::from_ref(&q));
            assert_eq!(from_neighbours(&b, &t, &q, &[n]), Some(direct[0].clone()));
            assert!(from_neighbours(
                &b,
                &t,
                &q,
                &[Neighbourhood {
                    under_limit: false,
                    ..n
                }]
            )
            .is_none());
            if let BackendQuery::Search { filters, .. } = &mut q {
                filters.labels.push("private".into());
            }
            assert!(from_neighbours(&b, &t, &q, &[n]).is_none());
        }
    }
}
