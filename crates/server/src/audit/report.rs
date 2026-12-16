//! Reading the audit log back (ADR-016): the report of stale and unchecked writes per day,
//! by entity and by session. Computed by reading the day files each time, with no index:
//! the log holds one line per write with a finding, not one per write.
//!
//! What the report counts:
//! - `stale_writes`: writes with at least one stale write, by what happened to them
//!   (`written`, `reported`, `refused`). A refused write retried and refused again counts
//!   twice: the log counts refusals, not updates.
//! - `stale_reads`: likewise for writes with a stale read (`based_on`, TG4).
//! - `unchecked_writes`: applied writes the check could not fully cover (C2), counted where
//!   BAiD learns the write was applied: a `remember`, or a wrapper's write report. A
//!   wrapper's check also lists them in its answer, but its line is not counted again.
//! - `top_entities`, `top_sessions`: the 20 with the most stale writes and reads over the
//!   whole window, and how many of those writes were refused.

use std::collections::HashMap;
use std::fs::File;
use std::io::{self, BufRead, BufReader};
use std::path::{Path, PathBuf};

use baid_core::TenantId;
use serde::{Deserialize, Serialize};
use time::Date;

use super::{day_file, day_name, parse_day, Outcome, WritePath};

/// Entities and sessions listed in a report's top lists.
pub const TOP: usize = 20;

/// Days a report covers when `from` is not given (ending at `to`).
pub const DEFAULT_DAYS: u32 = 7;

/// Writes with a finding, by what happened to them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ByOutcome {
    /// The write went ahead (`remember`, shadow).
    pub written: u64,
    /// A wrapper was told before writing (check, shadow).
    pub reported: u64,
    /// Protect mode refused it.
    pub refused: u64,
}

impl ByOutcome {
    fn add(&mut self, o: Outcome) {
        match o {
            Outcome::Written => self.written += 1,
            Outcome::Reported => self.reported += 1,
            Outcome::Refused => self.refused += 1,
        }
    }

    fn merge(&mut self, o: &ByOutcome) {
        self.written += o.written;
        self.reported += o.reported;
        self.refused += o.refused;
    }
}

/// The counts of one day, or of the whole window.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Counts {
    /// Lines in the log.
    pub events: u64,
    /// Writes with at least one stale write.
    pub stale_writes: ByOutcome,
    /// Writes with at least one stale read.
    pub stale_reads: ByOutcome,
    /// Applied writes the check could not fully cover.
    pub unchecked_writes: u64,
}

impl Counts {
    fn merge(&mut self, o: &Counts) {
        self.events += o.events;
        self.stale_writes.merge(&o.stale_writes);
        self.stale_reads.merge(&o.stale_reads);
        self.unchecked_writes += o.unchecked_writes;
    }
}

/// One day of the report.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Day {
    /// `YYYY-MM-DD` (UTC).
    pub day: String,
    /// Its counts.
    #[serde(flatten)]
    pub counts: Counts,
}

/// An entity or session in a top list.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Top {
    /// The entity or session id.
    pub id: String,
    /// Writes stale for it (entity) or by it (session).
    pub stale_writes: u64,
    /// Writes with a stale read of it (entity) or by it (session).
    pub stale_reads: u64,
    /// Of those writes, how many were refused.
    pub refused: u64,
}

/// The audit report of one tenant over a window of days.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    /// The tenant.
    pub tenant: String,
    /// First day, inclusive.
    pub from: String,
    /// Last day, inclusive.
    pub to: String,
    /// The whole window.
    pub total: Counts,
    /// Every day of the window, oldest first; days without a file count zero.
    pub days: Vec<Day>,
    /// Entities with the most stale writes and reads.
    pub top_entities: Vec<Top>,
    /// Sessions with the most stale writes and reads.
    pub top_sessions: Vec<Top>,
    /// Lines that could not be read (a line cut short by a crash, or not an event).
    pub unreadable_lines: u64,
    /// Undos made on the admin listener in the window (ADR-020).
    pub undos: u64,
}

/// The fields of a line the report needs. Unknown fields are ignored, so newer lines
/// still read.
#[derive(Deserialize)]
struct Line {
    path: WritePath,
    session: String,
    /// Absent only on `write` lines, which the report skips.
    outcome: Option<Outcome>,
    #[serde(default)]
    stale_writes: Vec<Named>,
    #[serde(default)]
    stale_reads: Vec<Named>,
    #[serde(default)]
    unchecked: Vec<String>,
    #[serde(default)]
    named_none: bool,
}

#[derive(Deserialize)]
struct Named {
    entity: String,
}

#[derive(Default)]
struct Tally {
    stale_writes: u64,
    stale_reads: u64,
    refused: u64,
}

/// The days `from..=to`, checked: `YYYY-MM-DD`, `from` not after `to`, at most `max_days`.
/// `to` defaults to `today`; `from` to [`DEFAULT_DAYS`] days ending at `to`, or fewer if
/// `max_days` is smaller.
pub fn window(
    from: Option<&str>,
    to: Option<&str>,
    max_days: u32,
    today: Date,
) -> Result<(Date, Date), String> {
    let day = |s: &str, name: &str| {
        parse_day(s).ok_or_else(|| format!("{name} must be a day as YYYY-MM-DD, got {s:?}"))
    };
    let to = match to {
        Some(s) => day(s, "to")?,
        None => today,
    };
    let span = |days: u32| time::Duration::days(i64::from(days.max(1)) - 1);
    let from = match from {
        Some(s) => day(s, "from")?,
        None => to
            .checked_sub(span(DEFAULT_DAYS.min(max_days)))
            .unwrap_or(Date::MIN),
    };
    if from > to {
        return Err("from must not be after to".to_owned());
    }
    if (to - from).whole_days() >= i64::from(max_days) {
        return Err(format!("the window is at most {max_days} days"));
    }
    Ok((from, to))
}

/// Every day of `from..=to`.
pub fn days(from: Date, to: Date) -> impl Iterator<Item = Date> {
    std::iter::successors(Some(from), move |d| d.next_day().filter(|n| *n <= to))
        .take_while(move |d| *d <= to)
}

/// The day files of `tenant` in the window that exist, oldest first.
pub fn day_files(dir: &Path, tenant: &TenantId, from: Date, to: Date) -> Vec<PathBuf> {
    days(from, to)
        .map(|d| day_file(dir, tenant, d))
        .filter(|p| p.is_file())
        .collect()
}

/// Reads `tenant`'s day files in `dir` for `from..=to` and builds the report.
pub fn build(dir: &Path, tenant: &TenantId, from: Date, to: Date) -> io::Result<Report> {
    let mut report = Report {
        tenant: tenant.as_str().to_owned(),
        from: day_name(from),
        to: day_name(to),
        total: Counts::default(),
        days: Vec::new(),
        top_entities: Vec::new(),
        top_sessions: Vec::new(),
        unreadable_lines: 0,
        undos: 0,
    };
    let mut entities: HashMap<String, Tally> = HashMap::new();
    let mut sessions: HashMap<String, Tally> = HashMap::new();
    for d in days(from, to) {
        let mut counts = Counts::default();
        let path = day_file(dir, tenant, d);
        let file = match File::open(&path) {
            Ok(f) => Some(f),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        if let Some(f) = file {
            let mut r = BufReader::new(f);
            let mut buf = Vec::new();
            loop {
                buf.clear();
                if r.read_until(b'\n', &mut buf)? == 0 {
                    break;
                }
                let text = buf.trim_ascii();
                if text.is_empty() {
                    continue;
                }
                match serde_json::from_slice::<Line>(text) {
                    // A write's history record (`[audit] writes`): not a finding.
                    Ok(l) if l.path == WritePath::Write => {}
                    // An undo: counted, not a finding.
                    Ok(l) if l.path == WritePath::Undo => report.undos += 1,
                    Ok(l) => match l.outcome {
                        Some(o) => count(&l, o, &mut counts, &mut entities, &mut sessions),
                        None => report.unreadable_lines += 1,
                    },
                    Err(_) => report.unreadable_lines += 1,
                }
            }
        }
        report.total.merge(&counts);
        report.days.push(Day {
            day: day_name(d),
            counts,
        });
    }
    report.top_entities = top(entities);
    report.top_sessions = top(sessions);
    Ok(report)
}

fn count(
    l: &Line,
    outcome: Outcome,
    counts: &mut Counts,
    entities: &mut HashMap<String, Tally>,
    sessions: &mut HashMap<String, Tally>,
) {
    counts.events += 1;
    let refused = u64::from(outcome == Outcome::Refused);
    let has_writes = !l.stale_writes.is_empty();
    let has_reads = !l.stale_reads.is_empty();
    if has_writes {
        counts.stale_writes.add(outcome);
    }
    if has_reads {
        counts.stale_reads.add(outcome);
    }
    if l.path != WritePath::Check && (!l.unchecked.is_empty() || l.named_none) {
        counts.unchecked_writes += 1;
    }
    if has_writes || has_reads {
        let s = sessions.entry(l.session.clone()).or_default();
        s.stale_writes += u64::from(has_writes);
        s.stale_reads += u64::from(has_reads);
        s.refused += refused;
    }
    // Each entity once per write, even if named twice.
    let mut named: Vec<(&str, bool)> = l
        .stale_writes
        .iter()
        .map(|n| (n.entity.as_str(), true))
        .chain(l.stale_reads.iter().map(|n| (n.entity.as_str(), false)))
        .collect();
    named.sort_unstable();
    named.dedup();
    let mut last: Option<&str> = None;
    for (entity, is_write) in named {
        let e = entities.entry(entity.to_owned()).or_default();
        if is_write {
            e.stale_writes += 1;
        } else {
            e.stale_reads += 1;
        }
        if last != Some(entity) {
            e.refused += refused;
        }
        last = Some(entity);
    }
}

fn top(m: HashMap<String, Tally>) -> Vec<Top> {
    let mut v: Vec<Top> = m
        .into_iter()
        .map(|(id, t)| Top {
            id,
            stale_writes: t.stale_writes,
            stale_reads: t.stale_reads,
            refused: t.refused,
        })
        .collect();
    v.sort_by(|a, b| {
        (b.stale_writes + b.stale_reads)
            .cmp(&(a.stale_writes + a.stale_reads))
            .then(b.refused.cmp(&a.refused))
            .then_with(|| a.id.cmp(&b.id))
    });
    v.truncate(TOP);
    v
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(s: &str) -> Date {
        parse_day(s).unwrap()
    }

    #[test]
    fn window_defaults_and_limits() {
        let today = d("2026-12-10");
        assert_eq!(
            window(None, None, 30, today),
            Ok((d("2026-12-04"), today)),
            "the last 7 days"
        );
        assert_eq!(
            window(None, None, 3, today),
            Ok((d("2026-12-08"), today)),
            "shortened to the retention"
        );
        assert_eq!(
            window(Some("2026-11-11"), Some("2026-12-10"), 30, today),
            Ok((d("2026-11-11"), today)),
            "exactly 30 days"
        );
        let e = window(Some("2026-11-10"), Some("2026-12-10"), 30, today).unwrap_err();
        assert!(e.contains("at most 30 days"), "{e}");
        let e = window(Some("2026-12-11"), Some("2026-12-10"), 30, today).unwrap_err();
        assert!(e.contains("after"), "{e}");
        let e = window(Some("12/01/2026"), None, 30, today).unwrap_err();
        assert!(e.contains("YYYY-MM-DD"), "{e}");
    }

    fn report_of(lines: &str) -> Report {
        let dir = std::env::temp_dir().join(format!(
            "baid-audit-report-{}-{}",
            std::process::id(),
            lines.len()
        ));
        let tenant = TenantId::new("acme").unwrap();
        let day = d("2026-12-10");
        let file = day_file(&dir, &tenant, day);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, lines).unwrap();
        let r = build(&dir, &tenant, day, day).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        r
    }

    #[test]
    fn a_check_lists_unchecked_entities_but_only_the_write_report_counts_them() {
        let r = report_of(concat!(
            r#"{"path":"check","session":"w","outcome":"reported","stale_writes":[{"entity":"a"}],"unchecked":["b"]}"#,
            "\n",
            r#"{"path":"report","session":"w","outcome":"written","unchecked":["b"]}"#,
            "\n",
        ));
        assert_eq!(r.total.events, 2);
        assert_eq!(r.total.unchecked_writes, 1);
        assert_eq!(r.total.stale_writes.reported, 1);
    }

    #[test]
    fn write_and_undo_lines_are_not_findings_and_one_without_an_outcome_is_unreadable() {
        let r = report_of(concat!(
            r#"{"path":"write","via":"remember","session":"s","seq":4,"entities":[{"id":"a","stale":true}]}"#,
            "\n",
            r#"{"path":"undo","session":"baid-admin","seq":9,"forced":false}"#,
            "\n",
            r#"{"path":"remember","session":"s","stale_writes":[{"entity":"a"}]}"#,
            "\n",
            r#"{"path":"remember","session":"s","outcome":"written","stale_writes":[{"entity":"a"}]}"#,
            "\n",
        ));
        assert_eq!(r.total.events, 1, "only the finding counts");
        assert_eq!(r.total.stale_writes.written, 1);
        assert_eq!(r.unreadable_lines, 1);
        assert_eq!(r.undos, 1);
    }

    #[test]
    fn an_entity_written_and_relied_on_in_one_refused_write_is_one_refusal() {
        let r = report_of(concat!(
            r#"{"path":"remember","session":"s","outcome":"refused","stale_writes":[{"entity":"a"},{"entity":"a"}],"stale_reads":[{"entity":"a"},{"entity":"b"}],"future_field":1}"#,
            "\n",
            "not json\n\n",
        ));
        assert_eq!(r.unreadable_lines, 1);
        assert_eq!(r.total.stale_writes.refused, 1);
        assert_eq!(r.total.stale_reads.refused, 1);
        let a = &r.top_entities[0];
        assert_eq!(
            (a.id.as_str(), a.stale_writes, a.stale_reads, a.refused),
            ("a", 1, 1, 1)
        );
        let b = &r.top_entities[1];
        assert_eq!((b.id.as_str(), b.stale_reads, b.refused), ("b", 1, 1));
        let s = &r.top_sessions[0];
        assert_eq!((s.stale_writes, s.stale_reads, s.refused), (1, 1, 1));
    }

    #[test]
    fn days_are_inclusive() {
        let v: Vec<String> = days(d("2026-12-30"), d("2027-01-02"))
            .map(day_name)
            .collect();
        assert_eq!(v, ["2026-12-30", "2026-12-31", "2027-01-01", "2027-01-02"]);
        assert_eq!(days(d("2026-12-30"), d("2026-12-30")).count(), 1);
    }
}
