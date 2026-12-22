//! Exact misses can reuse one-hop facts. Only the flight leader consults
//! them. Followers apply their own freshness checks to the resulting entry.

use super::*;
use baid_core::{Neighbourhood, TokenBudget};

pub(super) struct Source {
    key: Key,
    entity: EntityId,
    pub(super) entry: Arc<CacheEntry>,
}

impl Load {
    pub(super) async fn partial(
        &mut self,
        floor: WriteSeq,
        max_age: Option<Duration>,
        sources: &mut Vec<Source>,
    ) -> Result<Option<Vec<MemoryItem>>, BackendError> {
        let BackendQuery::Search { filters, .. } = &self.query else {
            return Ok(None);
        };
        if filters.entity_ids.is_empty() || self.fo.epochs().get(&self.tenant) != self.epoch {
            return Ok(None);
        }
        let adapter = self.backend.id();
        let limit = TokenBudget::DEFAULT.bucket().item_limit();
        let mut found = Vec::new();
        // Same query shape as the predictor. Only explicit filters are safe
        // to narrow, and an unsupported adapter can decline the hints.
        for candidate in
            predict::Neighbour::candidates(&self.tenant, &adapter, &filters.entity_ids, 8)
        {
            let Some(entry) = self
                .fo
                .run_async(Component::Cache, self.cache.get(&candidate.key))
                .await
                .flatten()
            else {
                continue;
            };
            if entry.loaded_at < floor
                || entry.source != adapter
                || entry.items.is_empty()
                || !entry.is_fresh(self.now, max_age)
            {
                continue;
            }
            if let BackendQuery::Neighbourhood { entity, .. } = candidate.query {
                found.push(Source {
                    key: candidate.key,
                    entity,
                    entry,
                });
            }
        }
        if found.is_empty() {
            return Ok(None);
        }
        let hints: Vec<_> = found
            .iter()
            .map(|s| Neighbourhood {
                entity: &s.entity,
                items: &s.entry.items,
                under_limit: s.entry.items.len() < usize::from(limit),
            })
            .collect();
        let Some(result) = call_backend(
            &self.fo,
            self.deadline,
            self.backend
                .search_cached(&self.tenant, &self.query, &hints),
        )
        .await?
        else {
            return Ok(None);
        };
        // A write, reload or expiry may have overtaken the backend read.
        // Retry without hints if we can no longer vouch for any input.
        for s in &found {
            let current = self
                .fo
                .run_async(Component::Cache, self.cache.get(&s.key))
                .await
                .flatten();
            if !current
                .is_some_and(|e| Arc::ptr_eq(&e, &s.entry) && e.is_fresh(clock_now(), max_age))
            {
                return Ok(None);
            }
        }
        if self.fo.epochs().get(&self.tenant) != self.epoch {
            return Ok(None);
        }
        // A derived query must never outlive or advance the read credit of
        // its oldest input, including entries used to rule out matches.
        let mut expires = self.now.checked_add(self.ttl).unwrap_or(self.now);
        for s in &found {
            self.now = self.now.min(s.entry.created_at);
            expires = expires.min(s.entry.expires_at);
        }
        self.ttl = expires.saturating_duration_since(self.now);
        *sources = found;
        Ok(Some(result.items))
    }
}

/// Preserve the actual view of each entity. One old cached account must
/// not make a fresh result for another account look stale to the guard.
pub(super) fn versions<'a>(
    sources: &'a [Source],
    packed: &'a PackedContext,
) -> std::collections::HashMap<&'a EntityId, WriteSeq> {
    let mut versions = std::collections::HashMap::new();
    for s in sources {
        let shown = packed
            .items
            .iter()
            .filter(|item| s.supplied(item))
            .flat_map(|item| item.entities.iter());
        for id in std::iter::once(&s.entity).chain(shown) {
            let v = versions.entry(id).or_insert(s.entry.loaded_at);
            *v = (*v).min(s.entry.loaded_at);
        }
    }
    versions
}

impl Source {
    fn supplied(&self, item: &MemoryItem) -> bool {
        self.entry
            .items
            .iter()
            .any(|i| i.id == item.id && Arc::ptr_eq(&i.text, &item.text))
    }
}

impl Engine {
    pub(super) fn credit_neighbours(&self, reply: &mut Recall, sources: &[Source]) {
        if sources.is_empty() {
            return;
        }
        let mut credited = std::collections::HashSet::new();
        let now = clock_now();
        for item in &reply.packed.items {
            let Some(s) = sources.iter().find(|s| s.supplied(item)) else {
                continue;
            };
            if !credited.insert(&s.key) {
                continue;
            }
            reply.outcome = CacheOutcome::Partial;
            reply.age = Some(
                reply
                    .age
                    .unwrap_or_default()
                    .max(now.saturating_duration_since(s.entry.created_at)),
            );
            if s.entry.speculative {
                self.fo
                    .run(Component::Cache, || self.cache.promote(&s.key, &s.entry));
            }
        }
    }
}
