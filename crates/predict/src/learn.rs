//! Each tenant owns a model. The model sees class hashes only. Exact searches
//! are bound separately using the requesting session's own examples.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use baid_core::{
    AdapterId, BackendQuery, Candidate, Key, PredictionSource, QueryClass, ScoredClass, TenantStats,
};

#[derive(Default)]
struct Row {
    period: u64,
    counts: Vec<ScoredClass>,
}

impl Row {
    // Lazy aging bounds the work on a recall to the rows it actually touches.
    fn age(&mut self, period: u64) {
        if self.period != period {
            let shift = (period - self.period).min(16);
            self.counts.retain_mut(|x| {
                x.weight = ((x.weight as u32) >> shift) as f32;
                x.weight > 0.0
            });
            self.period = period;
            self.sort();
        }
    }

    fn add(&mut self, class: &QueryClass, limit: usize) {
        if let Some(x) = self.counts.iter_mut().find(|x| x.class == *class) {
            x.weight += 1.0;
        } else {
            // Admit new classes even when all the old ones have the same count.
            if self.counts.len() == limit {
                self.counts.pop();
            }
            self.counts.push(ScoredClass {
                class: class.clone(),
                weight: 1.0,
            });
        }
        self.sort();
    }

    fn sort(&mut self) {
        self.counts
            .sort_by(|a, b| b.weight.total_cmp(&a.weight).then(a.class.cmp(&b.class)));
    }
}

/// Bounded online counts for one tenant, halved every 64 eligible answers.
#[derive(Default)]
pub struct Model {
    observations: u64,
    popular: Row,
    rows: HashMap<QueryClass, Row>,
    fifo: VecDeque<QueryClass>,
}

impl Model {
    /// Learn one delivered answer, then snapshot only its outgoing row and popularity.
    /// A session's first answer contributes to popularity alone.
    pub fn observe(&mut self, prev: Option<&QueryClass>, next: &QueryClass) -> TenantStats {
        let period = self.observations / 64;
        self.observations += 1;
        self.popular.age(period);
        self.popular.add(next, 64);
        if let Some(from) = prev {
            if !self.rows.contains_key(from) {
                if self.fifo.len() == 256 {
                    if let Some(old) = self.fifo.pop_front() {
                        self.rows.remove(&old);
                    }
                }
                self.fifo.push_back(from.clone());
            }
            let row = self.rows.entry(from.clone()).or_default();
            row.age(period);
            row.add(next, 16);
        }
        let mut stats = TenantStats {
            popular: self.popular.counts.clone(),
            ..Default::default()
        };
        if let Some(row) = self.rows.get_mut(next) {
            row.age(period);
            stats.transitions.insert(next.clone(), row.counts.clone());
        }
        stats
    }
}

/// Resolve each class to its newest session-local example. Keep the strongest
/// evidence per key, preferring transitions on ties, then popularity, then MRU.
/// The scores are relative ranking weights, not calibrated probabilities.
pub fn ensemble(
    current: &Key,
    adapter: &AdapterId,
    class: &QueryClass,
    recent: &[(QueryClass, Arc<BackendQuery>)],
    stats: &TenantStats,
    neighbours: Vec<Candidate>,
    k: usize,
) -> Vec<Candidate> {
    let mut candidates = Vec::new();
    // Keep the 7/10 discount integral until division. Multiplying by 0.7f32
    // first can round a score just below the default 0.35 threshold.
    for (row, source, scale) in [
        (stats.next_after(class), PredictionSource::Transition, 10.0),
        (stats.popular.as_slice(), PredictionSource::Popularity, 7.0),
    ] {
        let Some(top) = row.first() else { continue };
        for scored in row {
            let Some((_, query)) = recent.iter().find(|(c, _)| *c == scored.class) else {
                continue;
            };
            let key = Key::derive(current.tenant(), adapter, query);
            if &key != current {
                candidates.push(Candidate::new(
                    key,
                    (**query).clone(),
                    scale * scored.weight / (10.0 * (top.weight + 1.0)),
                    source,
                ));
            }
        }
    }
    candidates.extend(
        neighbours
            .into_iter()
            .filter(|c| c.key.tenant() == current.tenant()),
    );
    candidates.sort_by(|a, b| b.confidence.total_cmp(&a.confidence));
    let mut seen = HashSet::new();
    candidates.retain(|c| seen.insert(c.key.clone()));
    candidates.truncate(k);
    candidates
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_even_under_unique_sources_and_destinations() {
        let mut model = Model::default();
        let a = QueryClass::new("a");
        for i in 0..1024 {
            let b = QueryClass::new(i.to_string());
            model.observe(Some(&b), &a);
        }
        assert_eq!(model.rows.len(), 256);
        assert_eq!(model.fifo.len(), 256);
        assert!(!model.rows.contains_key(&QueryClass::new("0")));
        for i in 0..80 {
            model.observe(Some(&a), &QueryClass::new(i.to_string()));
            assert!(model.popular.counts.len() <= 64);
            assert!(model.rows[&a].counts.len() <= 16);
        }
        // A row left untouched for several periods must decay on read too.
        for _ in 0..512 {
            model.observe(None, &QueryClass::new("idle"));
        }
        assert!(model.observe(None, &a).next_after(&a).is_empty());
    }
}
