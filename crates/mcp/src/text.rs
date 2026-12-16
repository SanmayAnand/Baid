//! What the model reads: the text of each tool result. Short and plain, since it goes into
//! the agent's context; every note says what to do next.

use std::fmt::Write as _;

use crate::client::{ApiError, CallError, Finding, History, Recalled, Remembered};

/// A recall's items, most relevant first.
pub fn recalled(r: &Recalled) -> String {
    let mut s = String::new();
    if r.items.is_empty() {
        s.push_str("Nothing is stored about this yet.");
    } else {
        let n = r.items.len();
        let _ = write!(
            s,
            "{n} {}, most relevant first:",
            if n == 1 { "memory" } else { "memories" }
        );
        for (i, item) in r.items.iter().enumerate() {
            let _ = write!(s, "\n\n{}. {}", i + 1, item.text.trim());
            let mut meta = Vec::new();
            if !item.entities.is_empty() {
                meta.push(format!("about: {}", item.entities.join(", ")));
            }
            if let Some(t) = &item.as_of {
                meta.push(format!("as of {t}"));
            }
            if !meta.is_empty() {
                let _ = write!(s, "\n   ({})", meta.join("; "));
            }
        }
    }
    if r.dropped > 0 {
        let _ = write!(
            s,
            "\n\n{} more left out as duplicates or to fit the token budget.",
            r.dropped
        );
    }
    if r.cache == "stale" {
        let age = r.age_ms.map(|ms| format!(" ({} s old)", ms / 1000));
        let _ = write!(
            s,
            "\n\nNote: the memory store is failing, so this is an older copy{}; it may miss \
             recent changes.",
            age.unwrap_or_default()
        );
    }
    s
}

/// A stored fact, with a note for each thing BAiD found about it. `named_none`: the call
/// named no entities.
pub fn remembered(r: &Remembered, named_none: bool) -> String {
    let mut s = if r.replayed {
        format!("Already saved (id {}).", r.id)
    } else {
        format!("Saved (id {}).", r.id)
    };
    let writes = split(&r.stale_writes);
    if !writes.changed.is_empty() {
        let _ = write!(
            s,
            "\n\nNote: {} after you last read {}{}. Your fact was saved anyway: recall {} and \
             check it still holds.",
            changed(&writes.changed),
            them(writes.changed.len()),
            by(&r.stale_writes, false),
            list(&writes.changed),
        );
    }
    if !writes.pending.is_empty() {
        let _ = write!(
            s,
            "\n\nNote: another agent is writing {} right now{}. Your fact was saved anyway: \
             recall {} in a moment and check it still holds.",
            list(&writes.pending),
            by(&r.stale_writes, true),
            them(writes.pending.len()),
        );
    }
    let reads = entities(&r.stale_reads);
    if !reads.is_empty() {
        let _ = write!(
            s,
            "\n\nNote: this fact relied on {}, which changed after you last read {}{}. Your \
             fact was saved anyway: recall {} and check it still holds.",
            list(&reads),
            them(reads.len()),
            by(&r.stale_reads, false),
            them(reads.len()),
        );
    }
    if !r.unchecked.is_empty() {
        let _ = write!(
            s,
            "\n\nNote: another agent has written {}, which you have not recalled in this \
             session, so this write could not be checked against their changes. Recall {} \
             and check your fact still holds.",
            list(&r.unchecked),
            them(r.unchecked.len()),
        );
    }
    if named_none {
        s.push_str(
            "\n\nTip: name the entities a fact is about (a customer, ticket, file...) so it \
             can be checked against teammates' changes.",
        );
    }
    s
}

/// A write refused because a teammate changed what it is about (guard = protect).
pub fn refused(e: &ApiError) -> String {
    let writes = split(&e.stale_writes);
    let reads = entities(&e.stale_reads);
    let mut why = Vec::new();
    if !writes.changed.is_empty() {
        why.push(format!(
            "{} after you last read {}{}",
            changed(&writes.changed),
            them(writes.changed.len()),
            by(&e.stale_writes, false)
        ));
    }
    if !writes.pending.is_empty() {
        why.push(format!(
            "another agent is writing {} right now{}",
            list(&writes.pending),
            by(&e.stale_writes, true)
        ));
    }
    if !reads.is_empty() {
        why.push(format!(
            "this fact relied on {}, which changed after you last read {}{}",
            list(&reads),
            them(reads.len()),
            by(&e.stale_reads, false)
        ));
    }
    let all: Vec<String> = {
        let mut v = entities(&e.stale_writes);
        v.extend(
            reads
                .iter()
                .filter(|r| !v.contains(r))
                .cloned()
                .collect::<Vec<_>>(),
        );
        v
    };
    if why.is_empty() {
        // A refusal always names what changed; keep BAiD's own words if it ever does not.
        return format!(
            "Not saved: {}. Recall what the fact is about, rebuild it from what that says now, \
             then call remember again.",
            e.message
        );
    }
    let wait = if writes.pending.is_empty() {
        ""
    } else {
        "Wait a moment, then "
    };
    format!(
        "Not saved: {}. {}{} {}, rebuild the fact from what {} now, then call remember \
         again.",
        why.join("; and "),
        wait,
        if wait.is_empty() { "Recall" } else { "recall" },
        list(&all),
        if all.len() == 1 {
            "it says"
        } else {
            "they say"
        },
    )
}

/// An entity's recent writes, newest first, each with what its writer had seen. `me` is
/// this session, named "you".
pub fn history(h: &History, me: &str) -> String {
    let who = |s: &str| {
        if s == me {
            "you".to_owned()
        } else {
            s.to_owned()
        }
    };
    let e = &h.entity;
    let mut s = if h.writes.is_empty() {
        format!("No writes to {e} are recorded.")
    } else {
        format!("Writes to {e}, newest first:")
    };
    for (i, w) in h.writes.iter().enumerate() {
        let _ = write!(s, "\n\n{}. #{} by {}", i + 1, w.seq, who(&w.session));
        if !w.at.is_empty() {
            let _ = write!(s, " at {}", w.at);
        }
        match w.path.as_str() {
            "report" => s.push_str(" (written to the team's own store)"),
            "undo" => s.push_str(" (an undo by an operator)"),
            _ => {}
        }
        let view = w.entities.iter().find(|v| &v.id == e);
        let relied = w.based_on.iter().find(|v| &v.id == e);
        if view.is_none() && relied.is_some() {
            let _ = write!(s, ", relying on {e}");
        }
        if let Some(v) = view.or(relied).filter(|v| v.stale) {
            let prev = match (v.prev, &v.prev_by) {
                (Some(p), Some(by)) => format!("#{p} by {}", who(by)),
                (Some(p), None) => format!("#{p}"),
                _ => "a newer write".to_owned(),
            };
            let _ = match v.seen {
                Some(seen) => write!(
                    s,
                    "\n   Stale: its writer had last read #{seen} and missed {prev}."
                ),
                None => write!(
                    s,
                    "\n   Stale: its writer had not read {e} and missed {prev}."
                ),
            };
        }
        if let Some(u) = w.undone_by {
            let _ = write!(s, "\n   Removed since by undo #{u}.");
        }
    }
    if h.more {
        s.push_str("\n\nOlder writes left out: ask with a larger limit to see them.");
    }
    if !h.complete {
        s.push_str("\n\nOlder writes were dropped from BAiD's history, so this may not be all.");
    }
    if !h.since.is_empty() {
        let _ = write!(s, "\n\nBAiD's history starts at {}.", h.since);
    }
    s
}

/// Any other failure of a tool's call.
pub fn failed(what: &str, e: &CallError) -> String {
    match e {
        CallError::Api(a) if a.code == "unauthorized" => format!(
            "Could not {what}: BAiD did not accept the API key. Whoever set up this tool must \
             check BAID_API_KEY."
        ),
        CallError::Api(a) if a.retryable => format!(
            "Could not {what}: {} ({}). This may pass: try again in a little while.",
            a.message, a.code
        ),
        CallError::Api(a) => format!("Could not {what}: {} ({}).", a.message, a.code),
        CallError::Unreachable(m) => format!("Could not {what}: {m}."),
    }
}

struct Split {
    changed: Vec<String>,
    pending: Vec<String>,
}

/// Entities whose newest write is done (or assumed done), and those still being written.
fn split(f: &[Finding]) -> Split {
    let mut s = Split {
        changed: Vec::new(),
        pending: Vec::new(),
    };
    for x in f {
        let v = if x.pending {
            &mut s.pending
        } else {
            &mut s.changed
        };
        if !v.contains(&x.entity) {
            v.push(x.entity.clone());
        }
    }
    s
}

fn entities(f: &[Finding]) -> Vec<String> {
    let mut v: Vec<String> = Vec::new();
    for x in f {
        if !v.contains(&x.entity) {
            v.push(x.entity.clone());
        }
    }
    v
}

/// "acme changed" or "acme and globex changed".
fn changed(e: &[String]) -> String {
    format!("{} changed", list(e))
}

/// " (by planner-3f9a)": the sessions behind the findings of one kind.
fn by(f: &[Finding], pending: bool) -> String {
    let mut who: Vec<&str> = Vec::new();
    for x in f.iter().filter(|x| x.pending == pending) {
        if !x.by.is_empty() && !who.contains(&x.by.as_str()) {
            who.push(&x.by);
        }
    }
    if who.is_empty() {
        String::new()
    } else {
        format!(
            " (by {})",
            list(&who.iter().map(|w| w.to_string()).collect::<Vec<_>>())
        )
    }
}

fn them(n: usize) -> &'static str {
    if n == 1 {
        "it"
    } else {
        "them"
    }
}

/// "a", "a and b", "a, b and c".
fn list(v: &[String]) -> String {
    match v {
        [] => String::new(),
        [a] => a.clone(),
        [init @ .., last] => format!("{} and {last}", init.join(", ")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::Item;

    fn f(entity: &str, by: &str, pending: bool) -> Finding {
        Finding {
            entity: entity.into(),
            by: by.into(),
            pending,
        }
    }

    fn ok(id: &str) -> Remembered {
        Remembered {
            id: id.into(),
            entities: vec![],
            replayed: false,
            stale_writes: vec![],
            stale_reads: vec![],
            unchecked: vec![],
        }
    }

    fn api(stale_writes: Vec<Finding>, stale_reads: Vec<Finding>) -> ApiError {
        ApiError {
            code: "stale_write".into(),
            message: "stale".into(),
            retryable: false,
            stale_writes,
            stale_reads,
        }
    }

    #[test]
    fn a_recall_lists_items_with_what_they_are_about() {
        let r = Recalled {
            items: vec![
                Item {
                    text: "Acme renews on 1 March.\n".into(),
                    entities: vec!["acme".into(), "contract-7".into()],
                    as_of: Some("2026-11-17T10:00:00Z".into()),
                },
                Item {
                    text: "Globex is on hold.".into(),
                    entities: vec![],
                    as_of: None,
                },
            ],
            dropped: 2,
            cache: "hit".into(),
            age_ms: Some(10),
        };
        assert_eq!(
            recalled(&r),
            "2 memories, most relevant first:\n\n\
             1. Acme renews on 1 March.\n   (about: acme, contract-7; as of 2026-11-17T10:00:00Z)\n\n\
             2. Globex is on hold.\n\n\
             2 more left out as duplicates or to fit the token budget."
        );
    }

    #[test]
    fn an_empty_or_stale_recall_says_so() {
        let mut r = Recalled {
            items: vec![],
            dropped: 0,
            cache: "miss".into(),
            age_ms: None,
        };
        assert_eq!(recalled(&r), "Nothing is stored about this yet.");
        r.cache = "stale".into();
        r.age_ms = Some(42_000);
        assert!(recalled(&r).ends_with(
            "Note: the memory store is failing, so this is an older copy (42 s old); it may \
             miss recent changes."
        ));
    }

    #[test]
    fn a_clean_write_is_one_line() {
        assert_eq!(remembered(&ok("m-1"), false), "Saved (id m-1).");
        let mut r = ok("m-1");
        r.replayed = true;
        assert_eq!(remembered(&r, false), "Already saved (id m-1).");
    }

    #[test]
    fn a_stale_write_in_shadow_mode_gets_a_note() {
        let mut r = ok("m-2");
        r.stale_writes = vec![f("acme", "planner-1", false), f("globex", "coder-2", false)];
        assert_eq!(
            remembered(&r, false),
            "Saved (id m-2).\n\nNote: acme and globex changed after you last read them (by \
             planner-1 and coder-2). Your fact was saved anyway: recall acme and globex and \
             check it still holds."
        );
    }

    #[test]
    fn pending_stale_reads_unchecked_and_unnamed_each_get_a_note() {
        let mut r = ok("m-3");
        r.stale_writes = vec![f("acme", "planner-1", true)];
        r.stale_reads = vec![f("policy-7", "lead-9", false)];
        r.unchecked = vec!["ticket-4".into()];
        let s = remembered(&r, true);
        assert!(s.contains(
            "Note: another agent is writing acme right now (by planner-1). Your fact was saved \
             anyway: recall it in a moment and check it still holds."
        ));
        assert!(s.contains(
            "Note: this fact relied on policy-7, which changed after you last read it (by \
             lead-9). Your fact was saved anyway: recall it and check it still holds."
        ));
        assert!(s.contains(
            "Note: another agent has written ticket-4, which you have not recalled in this \
             session, so this write could not be checked against their changes. Recall it and \
             check your fact still holds."
        ));
        assert!(s.ends_with("can be checked against teammates' changes."));
    }

    #[test]
    fn a_refusal_says_what_changed_and_what_to_do() {
        assert_eq!(
            refused(&api(vec![f("acme", "planner-1", false)], vec![])),
            "Not saved: acme changed after you last read it (by planner-1). Recall acme, \
             rebuild the fact from what it says now, then call remember again."
        );
        assert_eq!(
            refused(&api(
                vec![f("acme", "planner-1", true)],
                vec![f("policy-7", "lead-9", false)]
            )),
            "Not saved: another agent is writing acme right now (by planner-1); and this fact \
             relied on policy-7, which changed after you last read it (by lead-9). Wait a \
             moment, then recall acme and policy-7, rebuild the fact from what they say now, \
             then call remember again."
        );
        assert_eq!(
            refused(&api(vec![], vec![])),
            "Not saved: stale. Recall what the fact is about, rebuild it from what that says \
             now, then call remember again."
        );
    }

    #[test]
    fn failures_say_whether_to_try_again() {
        let mut a = api(vec![], vec![]);
        a.code = "backend_unavailable".into();
        a.message = "the memory backend is unavailable".into();
        a.retryable = true;
        assert_eq!(
            failed("save this", &CallError::Api(a.clone())),
            "Could not save this: the memory backend is unavailable (backend_unavailable). \
             This may pass: try again in a little while."
        );
        a.code = "unauthorized".into();
        assert!(failed("recall", &CallError::Api(a)).contains("check BAID_API_KEY"));
        assert_eq!(
            failed("recall", &CallError::Unreachable("no answer".into())),
            "Could not recall: no answer."
        );
    }

    #[test]
    fn a_history_names_the_writers_and_the_stale_write() {
        use crate::client::{View, Write};
        let v = |seen, prev: Option<(u64, &str)>, stale| View {
            id: "acme".into(),
            seen,
            prev: prev.map(|p| p.0),
            prev_by: prev.map(|p| p.1.into()),
            stale,
        };
        let w = |seq, session: &str, path: &str, view| Write {
            seq,
            at: format!("T{seq}"),
            session: session.into(),
            path: path.into(),
            entities: vec![view],
            based_on: vec![],
            undone_by: None,
        };
        let mut h = History {
            entity: "acme".into(),
            since: "T0".into(),
            complete: true,
            more: false,
            writes: vec![
                w(
                    9,
                    "me-1",
                    "remember",
                    v(Some(3), Some((7, "coder-2")), true),
                ),
                w(7, "coder-2", "report", v(Some(3), Some((3, "lead")), false)),
                w(3, "lead", "remember", v(None, None, false)),
            ],
        };
        h.writes[1].undone_by = Some(11);
        assert_eq!(
            history(&h, "me-1"),
            "Writes to acme, newest first:\n\n\
             1. #9 by you at T9\n   Stale: its writer had last read #3 and missed #7 by coder-2.\n\n\
             2. #7 by coder-2 at T7 (written to the team's own store)\n   Removed since by undo #11.\n\n\
             3. #3 by lead at T3\n\n\
             BAiD's history starts at T0."
        );
        h.writes.clear();
        h.complete = false;
        assert_eq!(
            history(&h, "me-1"),
            "No writes to acme are recorded.\n\n\
             Older writes were dropped from BAiD's history, so this may not be all.\n\n\
             BAiD's history starts at T0."
        );
    }
}
