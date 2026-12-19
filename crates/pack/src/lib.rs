//! Context packing: fit recalled items into the agent's token budget.

use std::collections::HashSet;

use baid_core::{MemoryItem, PackedContext, Packer, TokenBudget};

/// Shared token count when the item has none. It lives in `baid-core` so the benchmark
/// harness counts exactly as the packer does (G33).
pub use baid_core::estimate_tokens;

/// Prefer higher finite relevance, preserving backend order within a tie.
/// Keep whole facts. Never truncate a qualification or negation to fit.
#[derive(Clone, Copy, Debug, Default)]
pub struct RankedPacker;

/// Original public constructor, retained for existing engine clients.
pub use RankedPacker as TruncatingPacker;

impl Packer for RankedPacker {
    fn pack(&self, items: &[MemoryItem], budget: TokenBudget) -> PackedContext {
        let score = |item: &MemoryItem| {
            if item.score.is_finite() {
                item.score
            } else {
                f32::NEG_INFINITY
            }
        };
        let mut ranked: Vec<_> = items.iter().collect();
        ranked.sort_by(|a, b| {
            score(b)
                .partial_cmp(&score(a))
                .unwrap_or(std::cmp::Ordering::Equal)
        });

        let mut ids = HashSet::new();
        let mut facts = HashSet::new();
        let mut out = PackedContext::default();
        for item in ranked {
            if out.tokens == budget.get() {
                break;
            }
            let id = (&item.source, &item.id);
            if ids.contains(&id) {
                continue;
            }
            // A stored count may come from a different encoding. Recount the
            // actual text and never mutate the shared backend/cache response.
            let tokens = estimate_tokens(&item.text);
            if tokens > budget.get() - out.tokens {
                continue;
            }
            // Collapse whitespace only. Case, numbers, punctuation, attribution,
            // entity set and the time a fact was true can all change its meaning.
            let mut entities: Vec<_> = item.entities.iter().collect();
            entities.sort_unstable();
            entities.dedup();
            let words: Vec<_> = item.text.split_whitespace().collect();
            if words.is_empty() || !facts.insert((&item.source, item.as_of, entities, words)) {
                continue;
            }
            ids.insert(id);
            out.tokens += tokens;
            let mut kept = item.clone();
            kept.tokens = tokens;
            out.items.push(kept);
        }
        out.dropped = u32::try_from(items.len() - out.items.len()).unwrap_or(u32::MAX);
        out
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use baid_core::{AdapterId, NodeId};

    use super::*;

    fn item(id: &str, bytes: usize) -> MemoryItem {
        MemoryItem {
            id: NodeId::new(id).unwrap(),
            text: Arc::from(" cat".repeat(bytes.div_ceil(4))),
            score: 1.0,
            tokens: 0,
            entities: Default::default(),
            as_of: None,
            source: AdapterId::new("memory").unwrap(),
        }
    }

    #[test]
    fn keeps_order_dedupes_and_fits_budget() {
        let items = [
            item("a", 200),
            item("b", 400),
            item("a", 200),
            item("c", 40),
        ];
        let p = TruncatingPacker.pack(&items, TokenBudget::new(64).unwrap());
        let ids: Vec<&str> = p.items.iter().map(|i| i.id.as_str()).collect();
        // a = 50 tokens, b = 100 (does not fit), duplicate a, c = 10.
        assert_eq!(ids, ["a", "c"]);
        assert_eq!(p.tokens, 60);
        assert_eq!(p.dropped, 2);
        assert!(p.items.iter().all(|i| i.tokens > 0));
    }

    #[test]
    fn stable_for_the_same_input() {
        let items: Vec<_> = (0..50).map(|i| item(&format!("n{i}"), 10 * i)).collect();
        let b = TokenBudget::new(2000).unwrap();
        assert_eq!(
            TruncatingPacker.pack(&items, b),
            TruncatingPacker.pack(&items, b)
        );
    }
}
