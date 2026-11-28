//! Stale-write detection in shadow mode (ADR-012).
//!
//! A *stale write* is a `remember` about an entity that another session wrote after this
//! session last saw it. In a team of agents that share memory, that is how one agent
//! silently builds on, or overwrites, a teammate's change it never read.
//!
//! The ledger keeps, per tenant:
//! - for each session, the write number of the newest version of each entity it has seen
//!   (through a recall, or its own write);
//! - for each entity, the write number of its newest write through BAiD and which session
//!   made it.
//!
//! A write is stale for an entity when the entity's newest write is newer than what the
//! writing session had seen, and was made by another session. Shadow mode only reports
//! it; nothing is refused.
//!
//! # What it does not see
//!
//! - Entities the session never read: a write about something it never looked at is not
//!   stale by this definition.
//! - Writes that bypass BAiD (straight to the backend).
//! - Two writes about the same entity whose checks both run before either is recorded:
//!   neither is reported. The check runs before the backend call, so this needs two
//!   sessions to write the same entity within one backend round trip.
//! - Entities beyond [`MAX_SEEN_PER_SESSION`] for one session: the session stops recording
//!   new ones, so later writes about them are not checked.

use std::collections::HashMap;

use baid_core::{EntityId, SessionId, TenantId, WriteSeq};
use dashmap::DashMap;

/// Most entities one session's ledger records. Past this, new entities are not recorded
/// (and so not checked); entities already recorded keep updating.
pub const MAX_SEEN_PER_SESSION: usize = 4096;

/// One entity a write was stale for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StaleWrite {
    /// The entity.
    pub entity: EntityId,
    /// Write number of the newest version the writing session had seen.
    pub seen: WriteSeq,
    /// Write number of the entity's newest write.
    pub latest: WriteSeq,
    /// The session that made that newest write.
    pub by: SessionId,
}

/// What each session has seen, and who wrote each entity last.
#[derive(Debug, Default)]
pub struct Ledger {
    seen: DashMap<(TenantId, SessionId), HashMap<EntityId, WriteSeq>>,
    last: DashMap<(TenantId, EntityId), (WriteSeq, SessionId)>,
}

impl Ledger {
    /// An empty ledger.
    pub fn new() -> Self {
        Self::default()
    }

    /// Records that `session` saw `entities` as of write number `at`: every write to them
    /// numbered `at` or lower is reflected in what it read.
    pub fn note_read<'a>(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        entities: impl IntoIterator<Item = &'a EntityId>,
        at: WriteSeq,
    ) {
        let mut seen = self
            .seen
            .entry((tenant.clone(), session.clone()))
            .or_default();
        for e in entities {
            raise(&mut seen, e, at);
        }
    }

    /// Records a write by `session` that took write number `seq`. The session has seen its
    /// own write, and becomes the entity's newest writer unless a newer write is recorded.
    pub fn note_write(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        entities: &[EntityId],
        seq: WriteSeq,
    ) {
        for e in entities {
            self.last
                .entry((tenant.clone(), e.clone()))
                .and_modify(|(v, by)| {
                    if seq > *v {
                        *v = seq;
                        *by = session.clone();
                    }
                })
                .or_insert_with(|| (seq, session.clone()));
        }
        self.note_read(tenant, session, entities, seq);
    }

    /// The entities a write by `session` about `entities` would be stale for, sorted by
    /// entity. Call before the write is recorded.
    pub fn stale_writes(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        entities: &[EntityId],
    ) -> Vec<StaleWrite> {
        let Some(seen) = self.seen.get(&(tenant.clone(), session.clone())) else {
            return Vec::new();
        };
        let mut distinct: Vec<&EntityId> = entities.iter().collect();
        distinct.sort_unstable();
        distinct.dedup();
        distinct
            .into_iter()
            .filter_map(|e| {
                let seen_at = *seen.get(e)?;
                let last = self.last.get(&(tenant.clone(), e.clone()))?;
                let (latest, by) = last.value();
                (*latest > seen_at && by != session).then(|| StaleWrite {
                    entity: e.clone(),
                    seen: seen_at,
                    latest: *latest,
                    by: by.clone(),
                })
            })
            .collect()
    }

    /// The entities of a write by `session` that the stale check cannot cover, sorted by
    /// entity: another session has written each one through BAiD, but `session` never saw
    /// it (it never read it, or its view is past [`MAX_SEEN_PER_SESSION`]). Such a write may
    /// overwrite a teammate's change without being reported as stale. An entity nobody else
    /// has written is not listed: there is no teammate's change to lose.
    pub fn unchecked(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        entities: &[EntityId],
    ) -> Vec<EntityId> {
        let seen = self.seen.get(&(tenant.clone(), session.clone()));
        let mut distinct: Vec<&EntityId> = entities.iter().collect();
        distinct.sort_unstable();
        distinct.dedup();
        distinct
            .into_iter()
            .filter(|e| seen.as_ref().is_none_or(|s| !s.contains_key(*e)))
            .filter(|e| {
                self.last
                    .get(&(tenant.clone(), (*e).clone()))
                    .is_some_and(|last| &last.value().1 != session)
            })
            .cloned()
            .collect()
    }

    /// Forgets what `session` has seen. Its writes stay recorded as entities' newest.
    pub fn forget(&self, tenant: &TenantId, session: &SessionId) {
        self.seen.remove(&(tenant.clone(), session.clone()));
    }

    /// Number of sessions with a recorded view.
    pub fn sessions(&self) -> usize {
        self.seen.len()
    }
}

fn raise(seen: &mut HashMap<EntityId, WriteSeq>, e: &EntityId, at: WriteSeq) {
    if let Some(v) = seen.get_mut(e) {
        *v = (*v).max(at);
    } else if seen.len() < MAX_SEEN_PER_SESSION {
        seen.insert(e.clone(), at);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(s: &str) -> TenantId {
        TenantId::new(s).unwrap()
    }
    fn s(x: &str) -> SessionId {
        SessionId::new(x).unwrap()
    }
    fn e(x: &str) -> EntityId {
        EntityId::new(x).unwrap()
    }

    #[test]
    fn a_teammates_newer_write_makes_mine_stale() {
        let l = Ledger::new();
        l.note_read(&t("a"), &s("planner"), [&e("ticket")], 0);
        l.note_read(&t("a"), &s("coder"), [&e("ticket")], 0);
        l.note_write(&t("a"), &s("planner"), &[e("ticket")], 1);
        assert_eq!(
            l.stale_writes(&t("a"), &s("coder"), &[e("ticket")]),
            vec![StaleWrite {
                entity: e("ticket"),
                seen: 0,
                latest: 1,
                by: s("planner"),
            }]
        );
        assert!(l
            .stale_writes(&t("a"), &s("planner"), &[e("ticket")])
            .is_empty());
    }

    #[test]
    fn reading_again_clears_it() {
        let l = Ledger::new();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0);
        l.note_write(&t("a"), &s("planner"), &[e("x")], 1);
        l.note_read(&t("a"), &s("coder"), [&e("x")], 1);
        assert!(l.stale_writes(&t("a"), &s("coder"), &[e("x")]).is_empty());
    }

    #[test]
    fn my_own_writes_are_never_stale() {
        let l = Ledger::new();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0);
        l.note_write(&t("a"), &s("coder"), &[e("x")], 1);
        l.note_write(&t("a"), &s("coder"), &[e("x")], 2);
        assert!(l.stale_writes(&t("a"), &s("coder"), &[e("x")]).is_empty());
    }

    #[test]
    fn my_write_after_reading_theirs_is_not_stale() {
        let l = Ledger::new();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0);
        l.note_write(&t("a"), &s("planner"), &[e("x")], 1);
        l.note_write(&t("a"), &s("coder"), &[e("x")], 2);
        // The coder's write is now the newest, and it has seen its own write.
        assert!(l.stale_writes(&t("a"), &s("coder"), &[e("x")]).is_empty());
    }

    #[test]
    fn unread_entities_and_unknown_sessions_are_not_checked() {
        let l = Ledger::new();
        l.note_write(&t("a"), &s("planner"), &[e("x")], 1);
        assert!(l
            .stale_writes(&t("a"), &s("never-read"), &[e("x")])
            .is_empty());
        l.note_read(&t("a"), &s("coder"), [&e("y")], 0);
        assert!(l.stale_writes(&t("a"), &s("coder"), &[e("x")]).is_empty());
    }

    #[test]
    fn tenants_are_independent() {
        let l = Ledger::new();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0);
        l.note_write(&t("b"), &s("planner"), &[e("x")], 1);
        assert!(l.stale_writes(&t("a"), &s("coder"), &[e("x")]).is_empty());
    }

    #[test]
    fn an_older_write_recorded_late_does_not_replace_the_newest() {
        let l = Ledger::new();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0);
        l.note_write(&t("a"), &s("planner"), &[e("x")], 2);
        l.note_write(&t("a"), &s("reviewer"), &[e("x")], 1);
        let stale = l.stale_writes(&t("a"), &s("coder"), &[e("x")]);
        assert_eq!(stale.len(), 1);
        assert_eq!(stale[0].latest, 2);
        assert_eq!(stale[0].by, s("planner"));
    }

    #[test]
    fn duplicates_are_reported_once_and_sorted() {
        let l = Ledger::new();
        l.note_read(&t("a"), &s("coder"), [&e("b"), &e("a")], 0);
        l.note_write(&t("a"), &s("planner"), &[e("a"), e("b")], 1);
        let stale = l.stale_writes(&t("a"), &s("coder"), &[e("b"), e("a"), e("b")]);
        let names: Vec<_> = stale.iter().map(|w| w.entity.clone()).collect();
        assert_eq!(names, vec![e("a"), e("b")]);
    }

    #[test]
    fn forget_drops_the_view_but_keeps_the_writer() {
        let l = Ledger::new();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0);
        l.note_write(&t("a"), &s("planner"), &[e("x")], 1);
        l.forget(&t("a"), &s("coder"));
        assert_eq!(l.sessions(), 1, "only the planner's view remains");
        assert!(l.stale_writes(&t("a"), &s("coder"), &[e("x")]).is_empty());
        l.note_read(&t("a"), &s("reviewer"), [&e("x")], 0);
        assert_eq!(l.stale_writes(&t("a"), &s("reviewer"), &[e("x")]).len(), 1);
    }

    #[test]
    fn the_view_is_bounded() {
        let l = Ledger::new();
        let many: Vec<EntityId> = (0..=MAX_SEEN_PER_SESSION)
            .map(|i| e(&format!("e{i}")))
            .collect();
        l.note_read(&t("a"), &s("coder"), many.iter(), 0);
        let last = many.last().unwrap();
        l.note_write(&t("a"), &s("planner"), std::slice::from_ref(last), 1);
        assert!(
            l.stale_writes(&t("a"), &s("coder"), std::slice::from_ref(last))
                .is_empty(),
            "the entity past the cap was not recorded, so it is not checked"
        );
        l.note_write(&t("a"), &s("planner"), &[many[0].clone()], 2);
        assert_eq!(
            l.stale_writes(&t("a"), &s("coder"), &[many[0].clone()])
                .len(),
            1
        );
    }

    #[test]
    fn a_teammates_entity_this_session_never_read_is_unchecked() {
        let l = Ledger::new();
        l.note_write(&t("a"), &s("planner"), &[e("ticket")], 1);
        l.note_read(&t("a"), &s("coder"), [&e("policy")], 1);
        assert_eq!(
            l.unchecked(&t("a"), &s("coder"), &[e("ticket")]),
            vec![e("ticket")]
        );
        // A session that never recalled anything has no view at all.
        assert_eq!(
            l.unchecked(&t("a"), &s("new"), &[e("ticket")]),
            vec![e("ticket")]
        );
        assert!(l
            .stale_writes(&t("a"), &s("coder"), &[e("ticket")])
            .is_empty());
    }

    #[test]
    fn read_own_and_new_entities_are_checked() {
        let l = Ledger::new();
        l.note_write(&t("a"), &s("planner"), &[e("ticket")], 1);
        l.note_read(&t("a"), &s("coder"), [&e("ticket")], 0);
        // Read (even an old version): the stale check covers it.
        assert!(l.unchecked(&t("a"), &s("coder"), &[e("ticket")]).is_empty());
        // Its own write: seen.
        assert!(l
            .unchecked(&t("a"), &s("planner"), &[e("ticket")])
            .is_empty());
        // Nobody wrote it: nothing to lose.
        assert!(l.unchecked(&t("a"), &s("coder"), &[e("fresh")]).is_empty());
        // Another tenant's write never counts.
        assert!(l.unchecked(&t("b"), &s("coder"), &[e("ticket")]).is_empty());
    }

    #[test]
    fn unchecked_entities_are_listed_once_and_sorted() {
        let l = Ledger::new();
        l.note_write(&t("a"), &s("planner"), &[e("b"), e("a")], 1);
        assert_eq!(
            l.unchecked(&t("a"), &s("coder"), &[e("b"), e("a"), e("b")]),
            vec![e("a"), e("b")]
        );
    }

    #[test]
    fn past_the_view_bound_entities_are_unchecked() {
        let l = Ledger::new();
        let many: Vec<EntityId> = (0..MAX_SEEN_PER_SESSION)
            .map(|i| e(&format!("x{i}")))
            .collect();
        l.note_read(&t("a"), &s("coder"), many.iter(), 0);
        l.note_write(&t("a"), &s("planner"), &[e("late")], 1);
        l.note_read(&t("a"), &s("coder"), [&e("late")], 1);
        assert_eq!(
            l.unchecked(&t("a"), &s("coder"), &[e("late")]),
            vec![e("late")]
        );
    }

    #[test]
    fn past_the_view_bound_own_writes_are_still_not_unchecked() {
        let l = Ledger::new();
        let many: Vec<EntityId> = (0..MAX_SEEN_PER_SESSION)
            .map(|i| e(&format!("x{i}")))
            .collect();
        l.note_read(&t("a"), &s("coder"), many.iter(), 0);
        // The view is full, so this write is not recorded as seen; the coder is still its
        // newest writer, so there is no teammate's change to lose.
        l.note_write(&t("a"), &s("coder"), &[e("mine")], 1);
        assert!(l.unchecked(&t("a"), &s("coder"), &[e("mine")]).is_empty());
    }
}
