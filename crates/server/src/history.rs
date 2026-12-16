//! The write history (ADR-020): one record per applied write, in memory per tenant, so
//! "why" can show an entity's chain of writes and undo can tell what was built on a write.
//!
//! - **What a record holds.** The write's number, time, session, path (`remember`, a
//!   wrapper's `report`, an `undo`), the stored item's id for an acknowledged `remember`,
//!   and for each entity the ledger's view just before the write: what the session had seen
//!   and the entity's newest write ([`EntityView`]). Never fact text, labels or queries.
//! - **Bounded.** Each tenant keeps at most its `history_max_records` records; a new record
//!   past the cap evicts the one with the lowest write number. So the history always holds
//!   an unbroken run of the newest writes: if a write is held, every later write is too.
//! - **In memory only.** A restarted BAiD starts empty; [`History::since`] says when the
//!   history began. `[audit] writes` copies records to the audit log for reading, but
//!   nothing reads them back into the history.
//! - **Best effort**, like the ledger: a lost record never fails a write (ADR-009).

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::mem::size_of;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

use baid_core::{EntityId, GuardMode, NodeId, SessionId, TenantId, WriteSeq};
use dashmap::DashMap;
use serde::Serialize;
use serde_json::{json, Value};
use session::EntityView;
use time::OffsetDateTime;

use crate::audit::fmt_at;

/// Where a write came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum HistoryPath {
    /// A `remember` (proxy mode).
    Remember,
    /// A store wrapper's write report (`/v1/ledger/writes`).
    Report,
    /// An undo (admin listener).
    Undo,
}

impl HistoryPath {
    /// The name used in JSON.
    pub fn as_str(self) -> &'static str {
        match self {
            HistoryPath::Remember => "remember",
            HistoryPath::Report => "report",
            HistoryPath::Undo => "undo",
        }
    }
}

/// How an undo ended, the `outcome` label of `baid_undos_total` (ADR-020). Dry runs are
/// not counted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UndoOutcome {
    /// Deleted, nothing in the way.
    Done,
    /// Refused with `undo_conflict`.
    Refused,
    /// Deleted with `force` over a conflict.
    Forced,
}

impl UndoOutcome {
    /// Every outcome, in label order.
    pub const ALL: [UndoOutcome; 3] =
        [UndoOutcome::Done, UndoOutcome::Refused, UndoOutcome::Forced];

    /// The label value.
    pub fn as_str(self) -> &'static str {
        match self {
            UndoOutcome::Done => "done",
            UndoOutcome::Refused => "refused",
            UndoOutcome::Forced => "forced",
        }
    }
}

/// One applied write.
#[derive(Clone, Debug, PartialEq)]
pub struct WriteRecord {
    /// The write number it was recorded with (a `remember`'s final one, ADR-017).
    pub seq: WriteSeq,
    /// Wall-clock UTC time.
    pub at: OffsetDateTime,
    /// The writing session.
    pub session: SessionId,
    /// Where it came from.
    pub path: HistoryPath,
    /// The stored item's id: an acknowledged `remember` only.
    pub node: Option<NodeId>,
    /// The tenant's guard setting.
    pub guard: GuardMode,
    /// The entities written, with the ledger's view before the write.
    pub entities: Vec<EntityView>,
    /// The entities relied on (`based_on`), likewise.
    pub based_on: Vec<EntityView>,
    /// Entities the stale check could not cover (C2).
    pub unchecked: Vec<EntityId>,
    /// For an undo: the undone write's number (if the history held it) and item.
    pub undoes: Option<(Option<WriteSeq>, NodeId)>,
    /// For a forced undo: later writes that had built on the undone one.
    pub forced_over: Vec<WriteSeq>,
    /// The undo that removed this write's item, if any.
    pub undone_by: Option<WriteSeq>,
}

impl WriteRecord {
    /// The record as JSON, as `why`, undo and the audit log show it.
    pub fn json(&self) -> Value {
        let views = |vs: &[EntityView]| -> Vec<Value> {
            vs.iter().map(|v| view_json(v, &self.session)).collect()
        };
        let mut j = json!({
            "seq": self.seq,
            "at": fmt_at(self.at),
            "session": self.session,
            "path": self.path.as_str(),
            "guard": self.guard,
            "entities": views(&self.entities),
            "based_on": views(&self.based_on),
            "unchecked": self.unchecked,
        });
        if let Some(n) = &self.node {
            j["node"] = json!(n);
        }
        if let Some((seq, node)) = &self.undoes {
            j["undoes"] = json!({ "node": node });
            if let Some(seq) = seq {
                j["undoes"]["seq"] = json!(seq);
            }
            j["forced_over"] = json!(self.forced_over);
        }
        if let Some(by) = self.undone_by {
            j["undone_by"] = json!(by);
        }
        j
    }

    /// The view of `entity` in this write, written or relied on.
    pub fn view(&self, entity: &EntityId) -> Option<&EntityView> {
        self.entities
            .iter()
            .chain(&self.based_on)
            .find(|v| &v.entity == entity)
    }

    /// The ledger's view of every entity it names, written or relied on.
    pub fn named_views(&self) -> impl Iterator<Item = &EntityView> {
        self.entities.iter().chain(&self.based_on)
    }

    /// The entities this write named, written or relied on.
    pub fn named(&self) -> impl Iterator<Item = &EntityId> {
        self.entities
            .iter()
            .chain(&self.based_on)
            .map(|v| &v.entity)
    }

    /// Rough bytes this record holds in the history, indexes included. Ids are counted in
    /// full although they are shared with the ledger, so it over-counts them; the constants
    /// are calibrated against the `guard_overhead` benchmark's counting allocator, which
    /// measures records whose ids are all fresh.
    fn bytes(&self) -> usize {
        const MAP_ENTRY: usize = 48;
        /// Allocation headers of the ids and the entity index's deque.
        const ALLOCATIONS: usize = 80;
        let view = |v: &EntityView| {
            size_of::<EntityView>()
                + v.entity.as_str().len()
                + v.prev.as_ref().map_or(0, |(_, s)| s.as_str().len())
                + MAP_ENTRY
        };
        size_of::<WriteRecord>()
            + ALLOCATIONS
            + MAP_ENTRY
            + self.session.as_str().len()
            + self
                .node
                .as_ref()
                .map_or(0, |n| n.as_str().len() * 2 + MAP_ENTRY)
            + self.entities.iter().map(view).sum::<usize>()
            + self.based_on.iter().map(view).sum::<usize>()
            + self
                .unchecked
                .iter()
                .map(|e| size_of::<EntityId>() + e.as_str().len())
                .sum::<usize>()
            + self.forced_over.len() * size_of::<WriteSeq>()
    }
}

fn view_json(v: &EntityView, session: &SessionId) -> Value {
    let mut j = json!({ "id": v.entity, "stale": v.stale(session) });
    if let Some(seen) = v.seen {
        j["seen"] = json!(seen);
    }
    if let Some((prev, by)) = &v.prev {
        j["prev"] = json!(prev);
        j["prev_by"] = json!(by);
    }
    j
}

/// One entity's writes, newest first ([`History::entity`]).
#[derive(Clone, Debug, PartialEq)]
pub struct EntityHistory {
    /// The writes held, newest first, at most the limit asked for.
    pub records: Vec<WriteRecord>,
    /// False when records of this entity were evicted (or may have been, for an entity
    /// with none held), so the chain has a gap the history's start does not explain.
    pub complete: bool,
    /// True when the limit cut the list; not a gap.
    pub more: bool,
}

/// One tenant's records.
#[derive(Debug, Default)]
struct Log {
    /// Sorted by write number. Writes arrive almost in order, so an insert lands at or near
    /// the back, and eviction takes the front.
    by_seq: VecDeque<WriteRecord>,
    /// Each entity's write numbers, sorted, like `by_seq`.
    by_entity: HashMap<EntityId, VecDeque<WriteSeq>>,
    by_node: HashMap<NodeId, WriteSeq>,
    /// Records evicted so far.
    evicted: u64,
    /// The highest write number evicted.
    evicted_through: WriteSeq,
    bytes: usize,
}

/// Inserts `seq` into a sorted deque, once.
fn insert_sorted(q: &mut VecDeque<WriteSeq>, seq: WriteSeq) {
    if q.back().is_none_or(|b| *b < seq) {
        q.push_back(seq);
    } else if let Err(i) = q.binary_search(&seq) {
        q.insert(i, seq);
    }
}

/// Removes `seq` from a sorted deque, if there.
fn remove_sorted(q: &mut VecDeque<WriteSeq>, seq: WriteSeq) {
    if q.front() == Some(&seq) {
        q.pop_front();
    } else if let Ok(i) = q.binary_search(&seq) {
        q.remove(i);
    }
}

impl Log {
    fn find(&self, seq: WriteSeq) -> Result<usize, usize> {
        self.by_seq.binary_search_by_key(&seq, |r| r.seq)
    }

    fn get(&self, seq: WriteSeq) -> Option<&WriteRecord> {
        self.find(seq).ok().and_then(|i| self.by_seq.get(i))
    }

    /// Evicts the record with the lowest write number; false if there is none.
    fn evict_oldest(&mut self) -> bool {
        let Some(r) = self.by_seq.pop_front() else {
            return false;
        };
        let seq = r.seq;
        for e in r.named() {
            if let Some(set) = self.by_entity.get_mut(e) {
                remove_sorted(set, seq);
                if set.is_empty() {
                    self.by_entity.remove(e);
                }
            }
        }
        if let Some(n) = &r.node {
            if self.by_node.get(n) == Some(&seq) {
                self.by_node.remove(n);
            }
        }
        self.evicted += 1;
        self.evicted_through = self.evicted_through.max(seq);
        self.bytes = self.bytes.saturating_sub(r.bytes());
        true
    }
}

/// Every tenant's write history.
#[derive(Debug)]
pub struct History {
    tenants: DashMap<TenantId, Mutex<Log>>,
    since: OffsetDateTime,
    evictions: AtomicU64,
    /// `baid_undos_total`, by [`UndoOutcome`] in [`UndoOutcome::ALL`] order.
    undos: [AtomicU64; 3],
}

impl Default for History {
    fn default() -> Self {
        Self::new()
    }
}

fn lock(m: &Mutex<Log>) -> std::sync::MutexGuard<'_, Log> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl History {
    /// An empty history, starting now.
    pub fn new() -> Self {
        History {
            tenants: DashMap::new(),
            since: OffsetDateTime::now_utc(),
            evictions: AtomicU64::new(0),
            undos: Default::default(),
        }
    }

    /// Counts an undo under `outcome`.
    pub fn count_undo(&self, outcome: UndoOutcome) {
        self.undos[outcome as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// `baid_undos_total{outcome}`.
    pub fn undos(&self, outcome: UndoOutcome) -> u64 {
        self.undos[outcome as usize].load(Ordering::Relaxed)
    }

    /// When this history began (the process start): no write before it is held.
    pub fn since(&self) -> OffsetDateTime {
        self.since
    }

    /// Adds `record` to `tenant`'s history, then evicts the oldest records past `cap`.
    /// A `cap` of 0 keeps nothing. Returns how many records were evicted.
    pub fn insert(&self, tenant: &TenantId, record: WriteRecord, cap: usize) -> usize {
        if cap == 0 {
            return 0;
        }
        let slot = self.tenants.entry(tenant.clone()).or_default();
        let mut log = lock(&slot);
        // Make room first, so the deque never holds more than `cap` and never doubles past
        // it: at the cap it grows to exactly `cap`.
        let mut evicted = 0usize;
        if log.by_seq.len() >= cap && log.by_seq.front().is_some_and(|f| f.seq > record.seq) {
            // Recorded late and older than everything held: it would be the next to go, and
            // keeping it would break "a held write has every later write held".
            log.evicted += 1;
            log.evicted_through = log.evicted_through.max(record.seq);
            drop(log);
            self.evictions.fetch_add(1, Ordering::Relaxed);
            return 1;
        }
        while log.by_seq.len() >= cap && log.evict_oldest() {
            evicted += 1;
        }
        let (len, capacity) = (log.by_seq.len(), log.by_seq.capacity());
        if len == capacity && capacity.saturating_mul(2) > cap {
            log.by_seq.reserve_exact(cap - len);
        }
        let seq = record.seq;
        let added = record.bytes();
        for e in record.named() {
            insert_sorted(log.by_entity.entry(e.clone()).or_default(), seq);
        }
        if let Some(n) = &record.node {
            log.by_node.insert(n.clone(), seq);
        }
        let replaced = match log.find(seq) {
            Ok(i) => Some(std::mem::replace(&mut log.by_seq[i], record).bytes()),
            Err(i) if i == log.by_seq.len() => {
                log.by_seq.push_back(record);
                None
            }
            Err(i) => {
                log.by_seq.insert(i, record);
                None
            }
        };
        log.bytes = log.bytes + added - replaced.unwrap_or(0);
        drop(log);
        self.evictions.fetch_add(
            u64::try_from(evicted).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        evicted
    }

    /// `entity`'s writes, newest first, at most `limit`.
    pub fn entity(&self, tenant: &TenantId, entity: &EntityId, limit: usize) -> EntityHistory {
        let Some(slot) = self.tenants.get(tenant) else {
            return EntityHistory {
                records: Vec::new(),
                complete: true,
                more: false,
            };
        };
        let log = lock(&slot);
        let Some(seqs) = log.by_entity.get(entity) else {
            return EntityHistory {
                records: Vec::new(),
                complete: log.evicted == 0,
                more: false,
            };
        };
        // The oldest record held: if the write before it is gone, it was evicted (writes
        // before the history began are explained by `since`).
        let complete = seqs
            .front()
            .and_then(|s| log.get(*s))
            .and_then(|r| r.view(entity))
            .and_then(|v| v.prev.as_ref())
            .is_none_or(|(prev, _)| log.evicted == 0 || *prev > log.evicted_through);
        let records: Vec<WriteRecord> = seqs
            .iter()
            .rev()
            .take(limit)
            .filter_map(|s| log.get(*s).cloned())
            .collect();
        EntityHistory {
            more: seqs.len() > records.len(),
            records,
            complete,
        }
    }

    /// The write recorded with `seq`, if held.
    pub fn write(&self, tenant: &TenantId, seq: WriteSeq) -> Option<WriteRecord> {
        let slot = self.tenants.get(tenant)?;
        let log = lock(&slot);
        log.get(seq).cloned()
    }

    /// The write that stored item `node`, if held.
    pub fn by_node(&self, tenant: &TenantId, node: &NodeId) -> Option<WriteRecord> {
        let slot = self.tenants.get(tenant)?;
        let log = lock(&slot);
        let seq = log.by_node.get(node)?;
        log.get(*seq).cloned()
    }

    /// The writes after `seq` that name any of `entities`, oldest first.
    pub fn later(
        &self,
        tenant: &TenantId,
        seq: WriteSeq,
        entities: &[EntityId],
    ) -> Vec<WriteRecord> {
        let Some(slot) = self.tenants.get(tenant) else {
            return Vec::new();
        };
        let log = lock(&slot);
        let seqs: BTreeSet<WriteSeq> = entities
            .iter()
            .filter_map(|e| log.by_entity.get(e))
            .flat_map(|s| s.range(s.partition_point(|x| *x <= seq)..).copied())
            .collect();
        seqs.iter().filter_map(|s| log.get(*s).cloned()).collect()
    }

    /// Marks the write `seq` as undone by the undo `by`. False if it is not held.
    pub fn mark_undone(&self, tenant: &TenantId, seq: WriteSeq, by: WriteSeq) -> bool {
        let Some(slot) = self.tenants.get(tenant) else {
            return false;
        };
        let mut log = lock(&slot);
        match log.find(seq).ok().and_then(|i| log.by_seq.get_mut(i)) {
            Some(r) => {
                r.undone_by = Some(by);
                true
            }
            None => false,
        }
    }

    /// Records evicted from `tenant`'s history so far.
    pub fn evicted(&self, tenant: &TenantId) -> u64 {
        self.tenants.get(tenant).map_or(0, |s| lock(&s).evicted)
    }

    /// Records held for `tenant`.
    pub fn len(&self, tenant: &TenantId) -> usize {
        self.tenants
            .get(tenant)
            .map_or(0, |s| lock(&s).by_seq.len())
    }

    /// True if `tenant` holds no records.
    pub fn is_empty(&self, tenant: &TenantId) -> bool {
        self.len(tenant) == 0
    }

    /// `baid_history_records`: records held, all tenants.
    pub fn records(&self) -> u64 {
        self.tenants
            .iter()
            .map(|s| lock(&s).by_seq.len() as u64)
            .sum()
    }

    /// `baid_history_bytes`: rough bytes they hold, indexes included.
    pub fn bytes(&self) -> u64 {
        self.tenants.iter().map(|s| lock(&s).bytes as u64).sum()
    }

    /// `baid_history_evictions_total`: records evicted by the cap, all tenants.
    pub fn evictions(&self) -> u64 {
        self.evictions.load(Ordering::Relaxed)
    }

    /// The history's metrics in the Prometheus text format, for `/metrics`.
    pub fn prometheus_text(&self) -> String {
        let mut out = String::new();
        for (name, kind, help, value) in [
            (
                "baid_history_records",
                "gauge",
                "Write records held in memory for why and undo, all tenants.",
                self.records(),
            ),
            (
                "baid_history_bytes",
                "gauge",
                "Rough bytes the write history holds, indexes included.",
                self.bytes(),
            ),
            (
                "baid_history_evictions_total",
                "counter",
                "Write records evicted by a tenant's history_max_records.",
                self.evictions(),
            ),
        ] {
            out.push_str(&format!(
                "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}\n"
            ));
        }
        out.push_str(
            "# HELP baid_undos_total Undos on the admin listener, by how they ended.\n\
             # TYPE baid_undos_total counter\n",
        );
        for o in UndoOutcome::ALL {
            out.push_str(&format!(
                "baid_undos_total{{outcome=\"{}\"}} {}\n",
                o.as_str(),
                self.undos(o)
            ));
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t() -> TenantId {
        TenantId::new("a").unwrap()
    }
    fn s(x: &str) -> SessionId {
        SessionId::new(x).unwrap()
    }
    fn e(x: &str) -> EntityId {
        EntityId::new(x).unwrap()
    }

    /// A `remember` by `who` of `entity`, having seen `seen`, after the write `prev`.
    fn rec(
        seq: WriteSeq,
        who: &str,
        entity: &str,
        seen: Option<WriteSeq>,
        prev: Option<(WriteSeq, &str)>,
    ) -> WriteRecord {
        WriteRecord {
            seq,
            at: OffsetDateTime::UNIX_EPOCH,
            session: s(who),
            path: HistoryPath::Remember,
            node: Some(NodeId::new(format!("n{seq}")).unwrap()),
            guard: GuardMode::Shadow,
            entities: vec![EntityView {
                entity: e(entity),
                seen,
                prev: prev.map(|(p, by)| (p, s(by))),
            }],
            based_on: Vec::new(),
            unchecked: Vec::new(),
            undoes: None,
            forced_over: Vec::new(),
            undone_by: None,
        }
    }

    #[test]
    fn an_entitys_writes_come_back_newest_first_with_the_evidence() {
        let h = History::new();
        h.insert(&t(), rec(38, "lead", "task", None, None), 10);
        h.insert(
            &t(),
            rec(41, "planner", "task", Some(38), Some((38, "lead"))),
            10,
        );
        h.insert(&t(), rec(42, "planner", "other", None, None), 10);
        h.insert(
            &t(),
            rec(44, "coder", "task", Some(38), Some((41, "planner"))),
            10,
        );
        let got = h.entity(&t(), &e("task"), 20);
        assert!(got.complete && !got.more);
        let seqs: Vec<_> = got.records.iter().map(|r| r.seq).collect();
        assert_eq!(seqs, [44, 41, 38]);
        let j = got.records[0].json();
        assert_eq!(
            j["entities"][0]["stale"], true,
            "coder had not seen #41: {j}"
        );
        assert_eq!(j["entities"][0]["prev_by"], "planner");
        assert_eq!(j["node"], "n44");
        assert_eq!(got.records[1].json()["entities"][0]["stale"], false);
        assert!(got.records[2].json()["entities"][0].get("seen").is_none());

        let cut = h.entity(&t(), &e("task"), 2);
        assert_eq!(cut.records.len(), 2);
        assert!(cut.more && cut.complete, "a limit is not a gap");
        assert_eq!(h.write(&t(), 41).map(|r| r.seq), Some(41));
        assert_eq!(
            h.by_node(&t(), &NodeId::new("n44").unwrap()).map(|r| r.seq),
            Some(44)
        );
        assert_eq!(h.write(&t(), 43), None);
    }

    #[test]
    fn the_cap_evicts_the_oldest_and_marks_the_chain_incomplete() {
        let h = History::new();
        h.insert(&t(), rec(1, "lead", "task", None, None), 3);
        h.insert(&t(), rec(2, "x", "other", None, None), 3);
        h.insert(
            &t(),
            rec(3, "planner", "task", Some(1), Some((1, "lead"))),
            3,
        );
        assert!(h.entity(&t(), &e("task"), 20).complete);
        assert_eq!(h.insert(&t(), rec(4, "x", "fresh", None, None), 3), 1);
        assert_eq!(h.len(&t()), 3);
        assert_eq!(h.evicted(&t()), 1);
        assert_eq!(h.write(&t(), 1), None, "the oldest went first");
        assert_eq!(h.by_node(&t(), &NodeId::new("n1").unwrap()), None);
        let task = h.entity(&t(), &e("task"), 20);
        assert_eq!(task.records.len(), 1);
        assert!(!task.complete, "#3's previous write #1 was evicted");
        assert!(
            h.entity(&t(), &e("fresh"), 20).complete,
            "a chain that starts after the eviction is whole"
        );
        assert!(
            !h.entity(&t(), &e("unknown"), 20).complete,
            "an entity with nothing held may have been evicted"
        );
        assert_eq!(h.records(), 3);
        assert_eq!(h.evictions(), 1);
    }

    #[test]
    fn a_chain_without_evictions_is_complete_even_when_nothing_is_held() {
        let h = History::new();
        assert!(h.entity(&t(), &e("x"), 20).complete);
        h.insert(&t(), rec(1, "a", "y", None, None), 10);
        assert!(h.entity(&t(), &e("x"), 20).complete);
    }

    #[test]
    fn writes_recorded_out_of_order_are_kept_in_order_and_evicted_lowest_first() {
        let h = History::new();
        for seq in [2, 1, 4, 3] {
            h.insert(&t(), rec(seq, "a", "x", None, None), 3);
        }
        let seqs: Vec<_> = h
            .entity(&t(), &e("x"), 20)
            .records
            .iter()
            .map(|r| r.seq)
            .collect();
        assert_eq!(seqs, [4, 3, 2], "#1 was the lowest, so it went");
        assert_eq!(h.write(&t(), 3).map(|r| r.seq), Some(3));
        let later: Vec<_> = h.later(&t(), 2, &[e("x")]).iter().map(|r| r.seq).collect();
        assert_eq!(later, [3, 4]);
        assert_eq!(
            h.insert(&t(), rec(1, "a", "x", None, None), 3),
            1,
            "older than all held at the cap: not kept"
        );
        assert_eq!(h.len(&t()), 3);
        assert_eq!(h.write(&t(), 1), None);
    }

    #[test]
    fn a_cap_of_zero_keeps_nothing() {
        let h = History::new();
        assert_eq!(h.insert(&t(), rec(1, "a", "x", None, None), 0), 0);
        assert!(h.is_empty(&t()));
        assert_eq!(h.records(), 0);
        assert_eq!(h.bytes(), 0);
    }

    #[test]
    fn later_writes_are_found_through_any_named_entity_oldest_first() {
        let h = History::new();
        h.insert(&t(), rec(1, "a", "x", None, None), 10);
        h.insert(&t(), rec(2, "b", "y", None, None), 10);
        let mut r = rec(3, "c", "z", None, None);
        r.based_on.push(EntityView {
            entity: e("x"),
            seen: Some(1),
            prev: Some((1, s("a"))),
        });
        h.insert(&t(), r, 10);
        h.insert(&t(), rec(4, "d", "x", Some(1), Some((1, "a"))), 10);
        let seqs: Vec<_> = h
            .later(&t(), 1, &[e("x"), e("y")])
            .iter()
            .map(|r| r.seq)
            .collect();
        assert_eq!(seqs, [2, 3, 4]);
        assert!(h.later(&t(), 4, &[e("x")]).is_empty());
        assert!(h.mark_undone(&t(), 1, 9));
        assert_eq!(h.write(&t(), 1).unwrap().json()["undone_by"], 9);
        assert!(!h.mark_undone(&t(), 99, 9));
    }

    #[test]
    fn bytes_rise_with_records_and_fall_with_evictions() {
        let h = History::new();
        h.insert(&t(), rec(1, "a", "x", None, None), 2);
        let one = h.bytes();
        assert!(one > 100, "{one}");
        h.insert(&t(), rec(2, "a", "x", None, None), 2);
        h.insert(&t(), rec(3, "a", "x", None, None), 2);
        assert_eq!(h.records(), 2);
        assert!(h.bytes() >= one && h.bytes() < one * 3, "{}", h.bytes());
    }
}
