//! Prediction history is separate from the guard. Only delivered answers enter the window.
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use baid_core::{
    AdapterId, CacheOutcome, EntityId, Key, QueryClass, RecallRecord, SessionId, SessionView,
    TenantId, WriteSeq,
};
use tokio_util::sync::CancellationToken;

use super::{Sessions, State, MAX_SEEN_PER_SESSION};

const WINDOW: usize = 16;

#[derive(Debug, Default)]
pub(super) struct Window {
    lifetime: Arc<()>,
    latest: u64,
    ready: bool,
    work: Option<CancellationToken>,
    recent: VecDeque<RecallRecord>,
    entities: Vec<EntityId>,
    think_time: Option<Duration>,
    response: Option<Instant>,
}

impl Drop for Window {
    fn drop(&mut self) {
        if let Some(work) = self.work.take() {
            work.cancel();
        }
    }
}

/// A single request, tied to this incarnation of the session. Safe to drop on failure.
#[derive(Debug)]
pub struct RecallStart {
    id: (TenantId, SessionId),
    lifetime: Arc<()>,
    number: u64,
}

impl Sessions {
    /// Record activity and read the write floor under one lock. Supersede outstanding
    /// predictions even if the next request ultimately fails or tracking is switched off.
    pub fn begin_recall(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        now: Instant,
        enabled: bool,
    ) -> (WriteSeq, Option<RecallStart>) {
        let id = (tenant.clone(), session.clone());
        let mut state = self
            .map
            .entry(id.clone())
            .or_insert_with(|| State::new(now));
        state.last_seen = state.last_seen.max(now);
        let floor = state.last_write;
        if !enabled {
            let old = state.window.take();
            drop(state);
            drop(old);
            return (floor, None);
        }
        let w = state.window.get_or_insert_with(Box::default);
        w.latest = w.latest.wrapping_add(1);
        w.ready = false;
        // The first request after a response consumes its gap. Two overlapping requests
        // must not count it twice, even if the second finishes first.
        if let Some(gap) = w
            .response
            .take()
            .and_then(|at| now.checked_duration_since(at))
        {
            w.think_time = Some(w.think_time.map_or(gap, |old| ewma(old, gap)));
        }
        let start = RecallStart {
            id,
            lifetime: Arc::clone(&w.lifetime),
            number: w.latest,
        };
        let old = w.work.take();
        drop(state);
        if let Some(work) = old {
            work.cancel();
        }
        (floor, Some(start))
    }

    /// Record the entities named or actually shown, in first occurrence order. Never
    /// recreate an ended session or credit a late reply to a new session with the same id.
    pub fn finish_recall<'a>(
        &self,
        start: RecallStart,
        key: Key,
        class: QueryClass,
        outcome: CacheOutcome,
        entities: impl Iterator<Item = &'a EntityId>,
        at: Instant,
    ) {
        if key.tenant() != &start.id.0 {
            return;
        }
        let mut seen = HashSet::new();
        let mut record = RecallRecord {
            key,
            class,
            outcome,
            at,
            entities: Default::default(),
        };
        record.entities.extend(
            entities
                .filter(|e| seen.insert(*e))
                .take(MAX_SEEN_PER_SESSION)
                .cloned(),
        );
        let Some(mut state) = self.map.get_mut(&start.id) else {
            return;
        };
        let Some(w) = state.window.as_mut() else {
            return;
        };
        if !Arc::ptr_eq(&w.lifetime, &start.lifetime) {
            return;
        }
        if let Some(last) = w.recent.back() {
            record.at = record.at.max(last.at);
        }
        if !seen.is_empty() {
            w.entities.retain(|e| !seen.contains(e));
            w.entities
                .truncate(MAX_SEEN_PER_SESSION - record.entities.len());
            w.entities.splice(..0, record.entities.iter().cloned());
        }
        if w.recent.len() == WINDOW {
            w.recent.pop_front();
        }
        w.response = Some(record.at);
        w.recent.push_back(record);
        if start.number == w.latest {
            w.ready = true;
        }
        state.last_seen = state.last_seen.max(at);
    }

    /// Snapshot on demand. A caller can cancel its own child without cancelling siblings.
    /// No new predictions while the latest recall is pending or after it failed.
    pub fn prediction_view(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        adapter: AdapterId,
    ) -> Option<(SessionView, CancellationToken)> {
        let mut state = self.map.get_mut(&(tenant.clone(), session.clone()))?;
        let w = state.window.as_mut().filter(|w| w.ready)?;
        let view = SessionView {
            tenant: tenant.clone(),
            session: session.clone(),
            adapter,
            recent: w.recent.iter().cloned().collect(),
            entities: w.entities.clone(),
            think_time: w.think_time,
        };
        Some((
            view,
            w.work
                .get_or_insert_with(CancellationToken::new)
                .child_token(),
        ))
    }
}

// Weight the latest gap by 1/4, rounding down to nanoseconds without Duration overflow.
fn ewma(old: Duration, gap: Duration) -> Duration {
    let ns = (3 * old.as_nanos() + gap.as_nanos()) / 4;
    Duration::new((ns / 1_000_000_000) as u64, (ns % 1_000_000_000) as u32)
}

#[cfg(test)]
mod tests {
    use super::*;
    use baid_core::{Filters, RecallRequest, TokenBudget};

    #[test]
    fn overlapping_requests_reuse_and_expiry() {
        let sessions = Sessions::new();
        let a = TenantId::new("a").unwrap();
        let b = TenantId::new("b").unwrap();
        let adapter = AdapterId::new("memory").unwrap();
        let req = RecallRequest {
            session: SessionId::new("shared").unwrap(),
            query: "q".into(),
            filters: Filters::default(),
            budget: TokenBudget::default(),
            max_staleness: None,
        };
        let id = &req.session;
        let t = Instant::now();
        let at = |n| t + Duration::from_secs(n);
        let view = |tenant| sessions.prediction_view(tenant, id, adapter.clone());
        let begin = |n| sessions.begin_recall(&a, id, at(n), true).1.unwrap();
        let finish = |ticket, n| {
            let entity = EntityId::new(format!("e{n}")).unwrap();
            sessions.finish_recall(
                ticket,
                Key::derive(&a, &adapter, &req.backend_query()),
                QueryClass::new("q"),
                CacheOutcome::Hit,
                [&entity].into_iter(),
                at(n),
            );
        };
        finish(begin(0), 1);
        let (_, child) = view(&a).unwrap();
        let (_, sibling) = view(&a).unwrap();
        child.cancel();
        assert!(!sibling.is_cancelled());
        let slow = begin(3);
        assert!(sibling.is_cancelled());
        finish(begin(6), 7);
        finish(slow, 8);
        let (v, token) = view(&a).unwrap();
        assert_eq!(v.think_time, Some(Duration::from_secs(2)));
        assert_eq!(
            v.entities.iter().map(EntityId::as_str).collect::<Vec<_>>(),
            ["e8", "e7", "e1"]
        );
        assert!(view(&b).is_none());
        assert!(sessions.end(&a, id));
        assert!(token.is_cancelled());

        let late = begin(10);
        sessions.end(&a, id);
        finish(begin(11), 12);
        finish(late, 13);
        let (v, token) = view(&a).unwrap();
        assert_eq!(v.recent.len(), 1);
        assert_eq!(v.last().unwrap().at, at(12));
        assert!(v.think_time.is_none());
        assert_eq!(sessions.expire_idle(at(15), Duration::from_secs(2)), 1);
        assert!(token.is_cancelled());
        assert!(view(&a).is_none());
    }
}
