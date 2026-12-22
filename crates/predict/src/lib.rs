//! Local next-query prediction (ADR-003). No backend calls.

mod learn;
pub use learn::{ensemble, Model};

use std::collections::{BTreeMap, HashSet};

use baid_core::{
    normalise, AdapterId, BackendQuery, Candidate, EntityId, Key, PredictionSource, Predictor,
    QueryClass, RecallRequest, SessionView, TenantId, TenantStats, TokenBudget,
};

/// Hash the normalised question with known entity mentions replaced by their types.
/// Keep neither unmatched free text nor identifiers in the class. Bound alias work to
/// the filter limit, taking explicitly requested entities before those in packed items.
pub fn classify<'a>(text: &str, entities: impl Iterator<Item = &'a EntityId>) -> QueryClass {
    let text = normalise(text);
    let mut matches = BTreeMap::new();
    let mut seen = HashSet::new();
    for entity in entities
        .filter(|id| seen.insert(*id))
        .take(RecallRequest::MAX_FILTER_ENTITIES)
    {
        let id = normalise(entity.as_str());
        let (kind, name) = id.split_once(':').unwrap_or(("entity", &id));
        // The full id, its local name, and the display forms used by the trace generator.
        let display = match kind {
            "person" => name.replace('@', " at "),
            "project" => name.replace('-', " "),
            "team" => format!("the {name} team"),
            _ => String::new(),
        };
        for alias in [id.as_str(), name, &display] {
            if alias.is_empty() {
                continue;
            }
            for (start, _) in text.match_indices(alias) {
                let end = start + alias.len();
                let word = |c: char| c.is_alphanumeric() || c == '_';
                if text[..start].chars().next_back().is_some_and(word)
                    || text[end..].chars().next().is_some_and(word)
                {
                    continue;
                }
                // Leftmost-longest replacement. Resolve ambiguous names independently
                // of filter order, without letting a shorter name split a longer one.
                let entry = matches
                    .entry(start)
                    .or_insert_with(|| (end, kind.to_owned()));
                if end > entry.0 {
                    *entry = (end, kind.to_owned());
                } else if end == entry.0 && entry.1 != kind {
                    entry.1 = "entity".into();
                }
            }
        }
    }
    let mut h = blake3::Hasher::new_derive_key("BAiD query class v1");
    let mut cursor = 0;
    for (start, (end, kind)) in matches {
        if start < cursor {
            continue;
        }
        // 0xff cannot occur in UTF-8, so literal placeholders cannot mimic a type.
        h.update(&text.as_bytes()[cursor..start]).update(&[0xff]);
        h.update(kind.as_bytes()).update(&[0xff]);
        cursor = end;
    }
    h.update(&text.as_bytes()[cursor..]);
    QueryClass::new(h.finalize().to_hex().as_str())
}

/// Propose one-hop neighbourhoods in most-recent-first order. The first four scores
/// (1, 2/3, 1/2, 2/5) clear the default 0.35 threshold. These are ranking weights.
#[derive(Debug, Default)]
pub struct Neighbour;

impl Neighbour {
    /// The engine can pass only the head of the session's MRU list, avoiding a clone
    /// of all 16 records and up to 4,096 entities on every recall.
    pub fn candidates(
        tenant: &TenantId,
        adapter: &AdapterId,
        entities: &[EntityId],
        k: usize,
    ) -> Vec<Candidate> {
        let mut seen = HashSet::new();
        entities
            .iter()
            .filter(|e| seen.insert(*e))
            .take(k)
            .enumerate()
            .map(|(rank, entity)| {
                let query = BackendQuery::Neighbourhood {
                    entity: entity.clone(),
                    hops: 1,
                    limit: TokenBudget::DEFAULT.bucket().item_limit(),
                };
                Candidate::new(
                    Key::derive(tenant, adapter, &query),
                    query,
                    2.0 / (rank as f32 + 2.0),
                    PredictionSource::Neighbour,
                )
            })
            .collect()
    }
}

impl Predictor for Neighbour {
    fn predict(&self, view: &SessionView, _stats: &TenantStats, k: usize) -> Vec<Candidate> {
        Self::candidates(&view.tenant, &view.adapter, &view.entities, k)
    }

    // MRU itself is stateless. The tenant model learns across sessions.
    fn observe(&self, _: &TenantId, _: Option<&QueryClass>, _: &QueryClass) {}
}
