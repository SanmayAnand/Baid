//! Undo (ADR-020 part 3): deletes the item a proxy write added, on the admin listener.
//!
//! A `remember` only ever adds, so deleting the stale fact makes the teammate's fact it
//! buried the newest again. Undo refuses (`undo_conflict`) when it cannot show that is
//! safe: later writes were made by sessions that had seen the one being undone
//! (`dependents`), the history holds no record of the item (`history_incomplete`), or
//! another session's write to its entities is in flight (`write_in_flight`). `force` goes
//! ahead anyway and records what it went over. A dry run says what would happen and
//! deletes nothing.
//!
//! The undo is itself a write by session [`ADMIN_SESSION`]: it takes a write number for
//! the item's entities, which invalidates cached recalls naming them and puts every session
//! that had seen them behind, so their next write is refused (or reported) until they
//! recall.

use std::sync::PoisonError;

use baid_core::{BackendError, EntityId, GuardMode, MemoryItem, NodeId, SessionId, WriteSeq};
use serde_json::json;
use session::Source;
use tracing::{info, warn};

use super::{backstop, call_backend, clock_now, Engine};
use crate::auth::Tenant;
use crate::failopen::Component;
use crate::history::{HistoryPath, UndoOutcome, WriteRecord};
use crate::http::error::ApiError;

/// The session an undo writes as.
pub const ADMIN_SESSION: &str = "baid-admin";

/// Why an undo was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConflictReason {
    /// Later writes were made by sessions that had seen the undone one.
    Dependents,
    /// The history holds no record of the item.
    HistoryIncomplete,
    /// Another session's write to its entities is reserved and not yet reported.
    WriteInFlight,
}

impl ConflictReason {
    /// The `reason` in an `undo_conflict` answer.
    pub fn as_str(self) -> &'static str {
        match self {
            ConflictReason::Dependents => "dependents",
            ConflictReason::HistoryIncomplete => "history_incomplete",
            ConflictReason::WriteInFlight => "write_in_flight",
        }
    }
}

/// An undo's conflict: the reason and a sentence for the operator.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Conflict {
    /// Why.
    pub reason: ConflictReason,
    /// What it means.
    pub message: String,
}

/// A write held in the history after the undone one, naming one of its entities.
#[derive(Clone, Debug, PartialEq)]
pub struct Later {
    /// Its record.
    pub record: WriteRecord,
    /// Its session had seen the undone write, so it may rely on the fact being removed.
    pub built_on: bool,
}

/// What an undo did, or would do.
#[derive(Clone, Debug)]
pub enum Undo {
    /// A dry run: nothing was deleted.
    DryRun {
        /// The undone write's record, if the history holds it.
        record: Option<WriteRecord>,
        /// The item as the store has it.
        item: MemoryItem,
        /// Later writes on its entities.
        later: Vec<Later>,
        /// The refusal the undo would get without `force`.
        conflict: Option<Conflict>,
    },
    /// The item was deleted.
    Done {
        /// The undone write's record, if the history held it.
        record: Option<WriteRecord>,
        /// The deleted item: the only copy left.
        item: MemoryItem,
        /// The undo's own write number; `None` if none could be taken.
        seq: Option<WriteSeq>,
        /// It went ahead over a conflict.
        forced: bool,
        /// Later writes it went over that had built on the undone one.
        forced_over: Vec<WriteSeq>,
    },
    /// An earlier undo already deleted it.
    AlreadyUndone {
        /// The undone write's record.
        record: WriteRecord,
        /// That undo's write number.
        by: WriteSeq,
    },
}

/// Why an undo did not happen.
#[derive(Debug)]
pub enum UndoError {
    /// Neither the history nor the store knows the item, or the store no longer has it.
    NotFound(String),
    /// The tenant's backend cannot read or delete single items.
    NotSupported,
    /// Refused; `force` would go ahead.
    Conflict {
        /// Why.
        conflict: Conflict,
        /// Later writes on its entities.
        later: Vec<Later>,
    },
    /// The backend failed, or the tenant has none.
    Api(ApiError),
}

impl From<BackendError> for UndoError {
    fn from(e: BackendError) -> Self {
        UndoError::Api(e.into())
    }
}

fn admin() -> SessionId {
    SessionId::new(ADMIN_SESSION).unwrap_or_else(|_| unreachable!("valid id"))
}

impl Engine {
    /// Undoes the write that stored `node` in tenant `t` (ADR-020): deletes the item and
    /// records the undo as a write. With `dry_run`, only says what would happen. With
    /// `force`, goes ahead over a conflict.
    pub async fn undo(
        &self,
        t: &Tenant,
        node: &NodeId,
        dry_run: bool,
        force: bool,
    ) -> Result<Undo, UndoError> {
        let backend = self.backend(t).map_err(UndoError::Api)?;
        if !backend.capabilities().retract {
            return Err(UndoError::NotSupported);
        }
        let record = self.history.by_node(&t.id, node);
        if let Some(r) = &record {
            if let Some(by) = r.undone_by {
                return Ok(Undo::AlreadyUndone {
                    record: r.clone(),
                    by,
                });
            }
        }
        // Without a record the store decides between "unknown" and "not in the history";
        // a dry run shows the item either way.
        let stored = if dry_run || record.is_none() {
            let item = call_backend(&self.fo, backstop(t), backend.item(&t.id, node)).await?;
            match item {
                Some(i) => Some(i),
                None => return Err(gone(record.is_some())),
            }
        } else {
            None
        };
        let entities = match (&record, &stored) {
            (Some(r), _) => r.entities.iter().map(|v| v.entity.clone()).collect(),
            (None, Some(i)) => i.entities.to_vec(),
            (None, None) => Vec::new(),
        };
        let now = clock_now();
        if dry_run {
            let (later, conflict) = self.undo_plan(t, record.as_ref(), &entities, now);
            return Ok(Undo::DryRun {
                record,
                item: stored.unwrap_or_else(|| unreachable!("read above")),
                later,
                conflict,
            });
        }

        // Rechecked under the ledger lock and reserved, like a `remember` (C8): a check
        // by another session meanwhile finds the undo pending.
        let admin = admin();
        let guarded = t.config.guard != GuardMode::Off;
        let lock = self.guarded_lock(t);
        let (later, conflict, before, reservation) = {
            let _held = lock
                .as_ref()
                .map(|l| l.lock().unwrap_or_else(PoisonError::into_inner));
            let (later, conflict) = self.undo_plan(t, record.as_ref(), &entities, now);
            if let (Some(c), false) = (&conflict, force) {
                self.history.count_undo(UndoOutcome::Refused);
                return Err(UndoError::Conflict {
                    conflict: c.clone(),
                    later,
                });
            }
            let before = self.before(t, &admin, &entities, &[]);
            let ttl = t.config.reservation_ttl.get().max(backstop(t));
            let reservation = (guarded && !entities.is_empty())
                .then(|| self.reserve(t, &admin, &entities, ttl, Source::Proxy, now))
                .flatten()
                .map(|r| r.id);
            (later, conflict, before, reservation)
        };

        let item = match call_backend(&self.fo, backstop(t), backend.retract(&t.id, node)).await {
            Ok(Some(item)) => item,
            Ok(None) => {
                if let Some(id) = &reservation {
                    self.release_reservation(t, &admin, id, Source::Proxy);
                }
                return Err(gone(true));
            }
            Err(e) => {
                // As for a `remember`: a rejection deleted nothing; anything else may have,
                // so the entities are treated as written.
                if matches!(e, BackendError::Rejected(_)) {
                    if let Some(id) = &reservation {
                        self.release_reservation(t, &admin, id, Source::Proxy);
                    }
                } else {
                    self.record_write(t, &admin, &entities, now).await;
                    if let Some(id) = &reservation {
                        self.confirm_reservation(t, &admin, id, Source::Proxy);
                    }
                    warn!(tenant = %t.id, node = %node, error = %e, "undo failed; its entities are treated as written");
                }
                return Err(e.into());
            }
        };

        let mut written = entities.clone();
        written.extend(item.entities.iter().cloned());
        written.sort_unstable();
        written.dedup();
        let seq = self.record_write(t, &admin, &written, now).await;
        if let Some(id) = &reservation {
            self.confirm_reservation(t, &admin, id, Source::Proxy);
        }
        let forced = conflict.is_some();
        let forced_over: Vec<WriteSeq> = if forced {
            later
                .iter()
                .filter(|l| l.built_on)
                .map(|l| l.record.seq)
                .collect()
        } else {
            Vec::new()
        };
        let undone_seq = record.as_ref().map(|r| r.seq);
        if let (Some(undone), Some(seq)) = (undone_seq, seq) {
            self.history.mark_undone(&t.id, undone, seq);
        }
        let at = time::OffsetDateTime::now_utc();
        if let (Some(seq), Some(before)) = (seq, before) {
            self.insert_history(
                t,
                WriteRecord {
                    seq,
                    at,
                    session: admin.clone(),
                    path: HistoryPath::Undo,
                    node: None,
                    guard: t.config.guard,
                    entities: before.entities,
                    based_on: Vec::new(),
                    unchecked: Vec::new(),
                    undoes: Some((undone_seq, node.clone())),
                    forced_over: forced_over.clone(),
                    undone_by: None,
                },
            );
        }
        let mut line = json!({
            "session": admin,
            "node": node,
            "entities": written,
            "forced": forced,
            "forced_over": forced_over,
        });
        if let Some(s) = seq {
            line["seq"] = json!(s);
        }
        if let Some(r) = &record {
            line["undone"] = json!({ "seq": r.seq, "session": r.session });
        }
        if let Some(c) = &conflict {
            line["conflict"] = json!(c.reason.as_str());
        }
        self.audit.record_undo(&t.id, at, line, self.fo.counters());
        self.history.count_undo(if forced {
            UndoOutcome::Forced
        } else {
            UndoOutcome::Done
        });
        info!(tenant = %t.id, node = %node, seq = ?seq, forced, "write undone");
        Ok(Undo::Done {
            record,
            item,
            seq,
            forced,
            forced_over,
        })
    }

    /// The later writes on the undone write's entities and the conflict, if any. `record`
    /// is `None` when the history holds no record of the item.
    fn undo_plan(
        &self,
        t: &Tenant,
        record: Option<&WriteRecord>,
        entities: &[EntityId],
        now: std::time::Instant,
    ) -> (Vec<Later>, Option<Conflict>) {
        let Some(r) = record else {
            return (
                Vec::new(),
                Some(Conflict {
                    reason: ConflictReason::HistoryIncomplete,
                    message: "BAiD's history holds no record of this item: it was evicted by \
                              the history cap, written before BAiD last started, or written \
                              while the history was off. Without it BAiD cannot show that \
                              nothing was built on it."
                        .into(),
                }),
            );
        };
        let named: Vec<EntityId> = r.named().cloned().collect();
        let later: Vec<Later> = self
            .history
            .later(&t.id, r.seq, &named)
            .into_iter()
            .map(|w| {
                let built_on = w.undone_by.is_none()
                    && w.named_views()
                        .any(|v| named.contains(&v.entity) && v.seen.is_some_and(|s| s >= r.seq));
                Later {
                    record: w,
                    built_on,
                }
            })
            .collect();
        let dependents = later.iter().filter(|l| l.built_on).count();
        if dependents > 0 {
            return (
                later,
                Some(Conflict {
                    reason: ConflictReason::Dependents,
                    message: format!(
                        "{dependents} later {} made by sessions that had seen this one, so \
                         {} may rely on it",
                        if dependents == 1 {
                            "write was"
                        } else {
                            "writes were"
                        },
                        if dependents == 1 { "it" } else { "they" },
                    ),
                }),
            );
        }
        let in_flight = self
            .fo
            .run(Component::Sessions, || {
                self.sessions.in_flight(&t.id, &admin(), entities, now)
            })
            .unwrap_or_default();
        if let Some((e, by)) = in_flight.first() {
            return (
                later,
                Some(Conflict {
                    reason: ConflictReason::WriteInFlight,
                    message: format!(
                        "session {by} is writing {e} right now; try again once its write is \
                         reported"
                    ),
                }),
            );
        }
        (later, None)
    }
}

fn gone(in_history: bool) -> UndoError {
    UndoError::NotFound(if in_history {
        "the store no longer has this item".into()
    } else {
        "neither BAiD's history nor the store knows this item".into()
    })
}
