//! Prediction history is separate from the guard. Only delivered answers enter the window.
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use baid_core::{
    AdapterId, BackendQuery, CacheOutcome, EntityId, Key, QueryClass, RecallRecord, SessionId,
    SessionView, TenantId, WriteSeq,
};
use tokio_util::sync::CancellationToken;

use super::{Sessions, State, MAX_SEEN_PER_SESSION};

const WINDOW: usize = 16;
type SavedSearch = (u64, Arc<BackendQuery>);
/// Searches to reload, with the think-time window and work token they are bound to.
pub type Refresh = (Vec<Arc<BackendQuery>>, (Duration, CancellationToken));

/// Snapshot produced only for the newest response in this session incarnation.
#[derive(Default)]
pub struct Forecast {
    /// Most recently touched entities, limited by the tenant's k.
    pub entities: Vec<EntityId>,
    /// Eligible preceding searches, newest first. Never shared between sessions.
    pub searches: Vec<(QueryClass, Arc<BackendQuery>)>,
}

#[derive(Default)]
pub(super) struct Window {
    lifetime: Arc<()>,
    latest: u64,
    ready: bool,
    work: Option<CancellationToken>,
    recent: VecDeque<(RecallRecord, Option<SavedSearch>)>,
    entities: Vec<EntityId>,
    think_time: Option<Duration>,
    response: Option<Instant>,
}

// The private replay examples can contain user text.
impl std::fmt::Debug for Window {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Window")
            .field("records", &self.recent.len())
            .finish_non_exhaustive()
    }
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
    candidate_limit: usize,
}

impl Sessions {
    /// Record activity and read the write floor under one lock. Supersede outstanding
    /// predictions even if the request fails. A missing candidate limit disables tracking.
    pub fn begin_recall(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        now: Instant,
        candidate_limit: Option<usize>,
    ) -> (WriteSeq, Option<RecallStart>) {
        let id = (tenant.clone(), session.clone());
        let mut state = self
            .map
            .entry(id.clone())
            .or_insert_with(|| State::new(now));
        state.last_seen = state.last_seen.max(now);
        let floor = state.last_write;
        let Some(candidate_limit) = candidate_limit else {
            let old = state.window.take();
            drop(state);
            drop(old);
            return (floor, None);
        };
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
            candidate_limit,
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
    /// Only the newest request gets a bounded MRU prefix for prediction, from this same lock.
    pub fn finish_recall<'a>(
        &self,
        start: &RecallStart,
        key: Key,
        class: QueryClass,
        outcome: CacheOutcome,
        entities: impl Iterator<Item = &'a EntityId>,
        at: Instant,
    ) -> Vec<EntityId> {
        self.finish_prediction(start, (key, class), outcome, entities, at, None)
            .map_or_else(Vec::new, |f| f.entities)
    }

    /// Finish a recall and atomically bind its forecast to the same window.
    /// A missing search or a different backend epoch breaks the learning chain.
    pub fn finish_prediction<'a>(
        &self,
        start: &RecallStart,
        (key, class): (Key, QueryClass),
        outcome: CacheOutcome,
        entities: impl Iterator<Item = &'a EntityId>,
        at: Instant,
        search: Option<(u64, BackendQuery)>,
    ) -> Option<Forecast> {
        if key.tenant() != &start.id.0 {
            return None;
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
        let mut state = self.map.get_mut(&start.id)?;
        let w = state.window.as_mut()?;
        if !Arc::ptr_eq(&w.lifetime, &start.lifetime) {
            return None;
        }
        if let Some(last) = w.recent.back() {
            record.at = record.at.max(last.0.at);
        }
        if !seen.is_empty() {
            w.entities.retain(|e| !seen.contains(e));
            w.entities
                .truncate(MAX_SEEN_PER_SESSION - record.entities.len());
            w.entities.splice(..0, record.entities.iter().cloned());
        }
        let latest = start.number == w.latest;
        let search = search.filter(|_| latest);
        let forecast = latest.then(|| {
            w.ready = true;
            let searches = w
                .recent
                .iter()
                .rev()
                .map_while(|(r, saved)| {
                    let (epoch, query) = saved.as_ref()?;
                    (*epoch == search.as_ref()?.0).then(|| (r.class.clone(), Arc::clone(query)))
                })
                .collect();
            Forecast {
                entities: w
                    .entities
                    .iter()
                    .take(start.candidate_limit)
                    .cloned()
                    .collect(),
                searches,
            }
        });
        if w.recent.len() == WINDOW {
            w.recent.pop_front();
        }
        w.response = Some(record.at);
        w.recent
            .push_back((record, search.map(|(epoch, q)| (epoch, Arc::new(q)))));
        state.last_seen = state.last_seen.max(at);
        forecast
    }

    /// Bind speculative work to the response that produced the prediction. A newer
    /// request or a reused session ID must never lend its token to an older response.
    pub fn prefetch_window(&self, start: &RecallStart) -> Option<(Duration, CancellationToken)> {
        let mut state = self.map.get_mut(&start.id)?;
        let w = state.window.as_mut()?;
        if !w.ready || start.number != w.latest || !Arc::ptr_eq(&w.lifetime, &start.lifetime) {
            return None;
        }
        Some((
            w.think_time?,
            w.work
                .get_or_insert_with(CancellationToken::new)
                .child_token(),
        ))
    }

    /// After this session's own write: its distinct recent searches saved under `epoch`,
    /// newest first, at most `limit`, bound to the current response's work token and
    /// think time. None while a recall is pending or before a think time is known.
    pub fn refresh_window(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        epoch: u64,
        limit: usize,
    ) -> Option<Refresh> {
        let mut state = self.map.get_mut(&(tenant.clone(), session.clone()))?;
        let w = state.window.as_mut().filter(|w| w.ready)?;
        let think = w.think_time?;
        let mut searches: Vec<Arc<BackendQuery>> = Vec::new();
        for (saved_epoch, query) in w.recent.iter().rev().filter_map(|(_, s)| s.as_ref()) {
            if searches.len() == limit {
                break;
            }
            if *saved_epoch == epoch && !searches.iter().any(|q| q == query) {
                searches.push(Arc::clone(query));
            }
        }
        let token = w
            .work
            .get_or_insert_with(CancellationToken::new)
            .child_token();
        Some((searches, (think, token)))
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
            recent: w.recent.iter().map(|(record, _)| record.clone()).collect(),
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
        let begin = |n| sessions.begin_recall(&a, id, at(n), Some(2)).1.unwrap();
        let finish = |ticket: &RecallStart, n| {
            let entity = EntityId::new(format!("e{n}")).unwrap();
            sessions.finish_recall(
                ticket,
                Key::derive(&a, &adapter, &req.backend_query()),
                QueryClass::new("q"),
                CacheOutcome::Hit,
                [&entity].into_iter(),
                at(n),
            )
        };
        finish(&begin(0), 1);
        let (_, child) = view(&a).unwrap();
        let (_, sibling) = view(&a).unwrap();
        child.cancel();
        assert!(!sibling.is_cancelled());
        let slow = begin(3);
        assert!(sibling.is_cancelled());
        let current = begin(6);
        assert_eq!(finish(&current, 7).len(), 2);
        assert!(sessions.prefetch_window(&slow).is_none());
        assert!(sessions.prefetch_window(&current).is_some());
        assert!(finish(&slow, 8).is_empty());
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
        finish(&begin(11), 12);
        assert!(finish(&late, 13).is_empty());
        let (v, token) = view(&a).unwrap();
        assert_eq!(v.recent.len(), 1);
        assert_eq!(v.last().unwrap().at, at(12));
        assert!(v.think_time.is_none());
        assert_eq!(sessions.expire_idle(at(15), Duration::from_secs(2)), 1);
        assert!(token.is_cancelled());
        assert!(view(&a).is_none());

        // The generation number matches an old response, but its session is gone.
        finish(&begin(16), 17);
        finish(&begin(18), 19);
        let reused = begin(20);
        finish(&reused, 21);
        assert_eq!(reused.number, current.number);
        assert!(sessions.prefetch_window(&reused).is_some());
        assert!(sessions.prefetch_window(&current).is_none());
    }
}
