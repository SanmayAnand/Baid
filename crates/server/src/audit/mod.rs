//! The audit log (ADR-016): one JSON line for each write the stale check found something
//! about, appended to `<audit.dir>/<tenant>/<YYYY-MM-DD>.jsonl` (the UTC day of the event).
//!
//! - **Off unless `[audit] dir` is set.** Then [`AuditLog::record`] does nothing.
//! - **Never in the request's way.** A request hands its event to a bounded queue
//!   ([`QUEUE_CAPACITY`]) and returns; one writer task ([`AuditWriter::run`]) appends each
//!   batch to the day's file. A full queue drops the event and a failed append drops the
//!   batch's lines for that file; both are counted (`baid_audit_dropped_total{reason}`) and
//!   logged at most once a minute, and neither fails, delays or changes a request
//!   (ADR-009).
//! - **Durability.** Every batch is written to the file at once (one `write` per file), so
//!   a crash of BAiD loses only what was still queued. Files are synced to disk when the day
//!   changes and at shutdown, not per event: a crash of the host can lose more.
//! - **Retention.** Every minute the writer deletes day files older than
//!   `audit.retention`; a day's file is always deleted whole.
//! - **Never logged:** fact text, labels, recall queries, idempotency keys, API keys. Entity
//!   and session ids are the team's own, so the log is read only on the admin listener
//!   ([`crate::http::audit`]) or from the files ([`report`]).

pub mod report;

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use baid_core::{AuditConfig, EntityId, GuardMode, SessionId, TenantId};
use serde::{Deserialize, Serialize};
use session::{StaleWrite, WriteState};
use time::{Date, OffsetDateTime};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::failopen::Counters;
use crate::history::WriteRecord;

/// Events a process holds in memory waiting for the writer; past this they are dropped.
pub const QUEUE_CAPACITY: usize = 65_536;

/// Most events the writer takes from the queue for one append.
const BATCH: usize = 4_096;

/// How often the writer deletes expired files and logs dropped events.
pub const HOUSEKEEPING_EVERY: Duration = Duration::from_secs(60);

/// Where BAiD saw the write.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WritePath {
    /// A `remember` (proxy mode).
    Remember,
    /// A store wrapper's `/v1/ledger/check`.
    Check,
    /// A store wrapper's `/v1/ledger/writes`: only unchecked entities are known there.
    Report,
    /// A write's history record (ADR-020), only with `[audit] writes`. Not a finding: the
    /// report skips these lines.
    Write,
    /// An undo on the admin listener (ADR-020), always logged. Not a finding: the report
    /// counts these lines as `undos`.
    Undo,
}

/// What happened to the write.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Outcome {
    /// The write went ahead: a `remember` that was not refused, or a reported store write.
    Written,
    /// A wrapper's check that was not refused: the wrapper was told and decides.
    Reported,
    /// Protect mode refused the write; nothing was written.
    Refused,
}

/// The state of the newest write a finding names (ADR-017).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FindingState {
    /// Reported applied, or made through `remember`.
    Confirmed,
    /// A reservation not reported yet.
    Pending,
    /// A reservation that ended without a report.
    Assumed,
}

/// One stale write or stale read, as the API returned it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Finding {
    /// The entity.
    pub entity: EntityId,
    /// Write number of the newest version the writing session had seen.
    pub seen: u64,
    /// Write number of the entity's newest write.
    pub latest: u64,
    /// The session that made that write.
    pub by: SessionId,
    /// Whether that write is confirmed, pending or assumed.
    pub state: FindingState,
}

impl From<&StaleWrite> for Finding {
    fn from(w: &StaleWrite) -> Self {
        Finding {
            entity: w.entity.clone(),
            seen: w.seen,
            latest: w.latest,
            by: w.by.clone(),
            state: match w.state {
                WriteState::Confirmed => FindingState::Confirmed,
                WriteState::Pending { .. } => FindingState::Pending,
                WriteState::Assumed => FindingState::Assumed,
            },
        }
    }
}

/// One line of the audit log.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Event {
    /// Wall-clock UTC time, to the millisecond.
    #[serde(serialize_with = "ser_at")]
    pub at: OffsetDateTime,
    /// Where BAiD saw the write.
    pub path: WritePath,
    /// The writing session.
    pub session: SessionId,
    /// The tenant's guard setting (`shadow` or `protect`).
    pub guard: GuardMode,
    /// What happened to the write.
    pub outcome: Outcome,
    /// Entities of the write another session changed after this session last saw them.
    pub stale_writes: Vec<Finding>,
    /// `based_on` entities likewise.
    pub stale_reads: Vec<Finding>,
    /// Entities the check could not cover (C2).
    pub unchecked: Vec<EntityId>,
    /// The write named no entities, so nothing about it could be checked.
    pub named_none: bool,
}

impl Event {
    /// An event for a write by `session` with these findings, stamped now. `None` when
    /// there is nothing to log: clean writes leave no line.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        path: WritePath,
        session: &SessionId,
        guard: GuardMode,
        outcome: Outcome,
        stale_writes: &[StaleWrite],
        stale_reads: &[StaleWrite],
        unchecked: &[EntityId],
        named_none: bool,
    ) -> Option<Event> {
        if stale_writes.is_empty() && stale_reads.is_empty() && unchecked.is_empty() && !named_none
        {
            return None;
        }
        Some(Event {
            at: OffsetDateTime::now_utc(),
            path,
            session: session.clone(),
            guard,
            outcome,
            stale_writes: stale_writes.iter().map(Finding::from).collect(),
            stale_reads: stale_reads.iter().map(Finding::from).collect(),
            unchecked: unchecked.to_vec(),
            named_none,
        })
    }
}

/// `2026-12-10T14:03:07.412Z`.
fn ser_at<S: serde::Serializer>(at: &OffsetDateTime, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_str(&fmt_at(*at))
}

/// `2026-12-10T14:03:07.412Z`: UTC, to the millisecond.
pub fn fmt_at(at: OffsetDateTime) -> String {
    let at = at.to_offset(time::UtcOffset::UTC);
    format!(
        "{}T{:02}:{:02}:{:02}.{:03}Z",
        day_name(at.date()),
        at.hour(),
        at.minute(),
        at.second(),
        at.millisecond()
    )
}

/// `2026-12-10`: a day file's name without `.jsonl`.
pub fn day_name(d: Date) -> String {
    format!("{:04}-{:02}-{:02}", d.year(), u8::from(d.month()), d.day())
}

/// Parses `YYYY-MM-DD`.
pub fn parse_day(s: &str) -> Option<Date> {
    let mut parts = s.splitn(3, '-');
    let (y, m, d) = (parts.next()?, parts.next()?, parts.next()?);
    if y.len() != 4 || m.len() != 2 || d.len() != 2 {
        return None;
    }
    let month = time::Month::try_from(m.parse::<u8>().ok()?).ok()?;
    Date::from_calendar_date(y.parse().ok()?, month, d.parse().ok()?).ok()
}

/// Today, UTC.
pub fn today() -> Date {
    OffsetDateTime::now_utc().date()
}

/// The file holding `tenant`'s events of `day`.
pub fn day_file(dir: &Path, tenant: &TenantId, day: Date) -> PathBuf {
    dir.join(tenant.as_str())
        .join(format!("{}.jsonl", day_name(day)))
}

/// The day a file name like `2026-12-10.jsonl` stands for.
fn file_day(name: &str) -> Option<Date> {
    parse_day(name.strip_suffix(".jsonl")?)
}

struct Entry {
    tenant: TenantId,
    line: Line,
}

/// What a queued line holds.
enum Line {
    /// A finding (or refusal).
    Event(Event),
    /// A write's history record, already as JSON (`"path":"write"`).
    Write {
        at: OffsetDateTime,
        json: serde_json::Value,
    },
}

impl Line {
    fn at(&self) -> OffsetDateTime {
        match self {
            Line::Event(e) => e.at,
            Line::Write { at, .. } => *at,
        }
    }
}

/// The request side of the audit log: cheap to clone, and a no-op when the log is off.
#[derive(Clone, Default)]
pub struct AuditLog {
    tx: Option<mpsc::Sender<Entry>>,
    /// Also log every write's history record (`[audit] writes`).
    writes: bool,
}

impl std::fmt::Debug for AuditLog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuditLog")
            .field("on", &self.is_on())
            .finish()
    }
}

impl AuditLog {
    /// The audit log from config: off (and no writer) unless `dir` is set. Creates the
    /// directory, so a BAiD that cannot write there fails at startup, not silently later.
    pub fn open(config: &AuditConfig) -> io::Result<(AuditLog, Option<AuditWriter>)> {
        let Some(dir) = &config.dir else {
            return Ok((AuditLog::default(), None));
        };
        fs::create_dir_all(dir)?;
        let (mut log, writer) = Self::channel(dir.clone(), config.retention_days(), QUEUE_CAPACITY);
        log.writes = config.writes;
        Ok((log, Some(writer)))
    }

    /// A log and its writer with a queue of `capacity` events. For [`AuditLog::open`] and
    /// tests.
    pub fn channel(dir: PathBuf, retention_days: u32, capacity: usize) -> (AuditLog, AuditWriter) {
        let (tx, rx) = mpsc::channel(capacity.max(1));
        let writer = AuditWriter {
            inner: Arc::new(WriterInner {
                rx: tokio::sync::Mutex::new(rx),
                files: Mutex::new(Files::default()),
                dir,
                retention_days,
                dropped_logged: AtomicU64::new(0),
            }),
        };
        (
            AuditLog {
                tx: Some(tx),
                writes: false,
            },
            writer,
        )
    }

    /// Whether events are kept.
    pub fn is_on(&self) -> bool {
        self.tx.is_some()
    }

    /// Also logs every write's history record (`[audit] writes`, ADR-020).
    #[must_use]
    pub fn with_writes(mut self, on: bool) -> Self {
        self.writes = on;
        self
    }

    /// Whether every write's history record is logged too.
    pub fn logs_writes(&self) -> bool {
        self.tx.is_some() && self.writes
    }

    /// Queues `event` for `tenant`. Never waits: a full queue drops it and counts it.
    pub fn record(&self, tenant: &TenantId, event: Event, counters: &Counters) {
        self.send(tenant, Line::Event(event), counters);
    }

    /// Queues a write's history record for `tenant` as a `"path":"write"` line, its own
    /// path under `via`, if `[audit] writes` is on. Never waits.
    pub fn record_write(&self, tenant: &TenantId, record: &WriteRecord, counters: &Counters) {
        if !self.logs_writes() {
            return;
        }
        let mut json = record.json();
        json["via"] = json["path"].take();
        json["path"] = serde_json::Value::from("write");
        self.send(
            tenant,
            Line::Write {
                at: record.at,
                json,
            },
            counters,
        );
    }

    /// Queues an undo's line for `tenant` (`"path":"undo"`), whether or not `[audit]
    /// writes` is on: the undone write, the undo's own record if it has one, and whether it
    /// was forced over later writes. Never waits.
    pub fn record_undo(
        &self,
        tenant: &TenantId,
        at: time::OffsetDateTime,
        json: serde_json::Value,
        counters: &Counters,
    ) {
        let mut json = json;
        json["path"] = serde_json::Value::from("undo");
        self.send(tenant, Line::Write { at, json }, counters);
    }

    fn send(&self, tenant: &TenantId, line: Line, counters: &Counters) {
        let Some(tx) = &self.tx else { return };
        let entry = Entry {
            tenant: tenant.clone(),
            line,
        };
        // Closed only once the writer is gone, after the listeners stopped.
        if tx.try_send(entry).is_err() {
            counters.count_audit_dropped(DropReason::QueueFull, 1);
        }
    }
}

/// Why events were dropped, the `reason` label of `baid_audit_dropped_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DropReason {
    /// The queue was full.
    QueueFull,
    /// Appending to the day's file failed.
    WriteError,
}

impl DropReason {
    /// Every reason, in label order.
    pub const ALL: [DropReason; 2] = [DropReason::QueueFull, DropReason::WriteError];

    /// The label value.
    pub fn as_str(self) -> &'static str {
        match self {
            DropReason::QueueFull => "queue_full",
            DropReason::WriteError => "write_error",
        }
    }
}

/// The writer side: drains the queue into the day files and expires old ones. Cloning
/// shares it; only one [`AuditWriter::run`] drains at a time.
#[derive(Clone)]
pub struct AuditWriter {
    inner: Arc<WriterInner>,
}

impl std::fmt::Debug for AuditWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuditWriter")
            .field("dir", &self.inner.dir)
            .field("retention_days", &self.inner.retention_days)
            .finish()
    }
}

struct WriterInner {
    rx: tokio::sync::Mutex<mpsc::Receiver<Entry>>,
    files: Mutex<Files>,
    dir: PathBuf,
    retention_days: u32,
    /// Dropped events already logged about.
    dropped_logged: AtomicU64,
}

/// The day file open for each tenant.
#[derive(Default)]
struct Files {
    open: HashMap<TenantId, (Date, File)>,
}

/// What one append did.
#[derive(Default)]
struct Appended {
    written: usize,
    dropped: usize,
}

impl Files {
    /// Appends `lines` (whole JSON lines) to `tenant`'s file for `day`, in one write.
    fn append(&mut self, dir: &Path, tenant: &TenantId, day: Date, lines: &[u8]) -> io::Result<()> {
        let stale = self.open.get(tenant).is_some_and(|(d, _)| *d != day);
        if stale {
            if let Some((_, f)) = self.open.remove(tenant) {
                // The day is over: make it durable before moving on.
                let _ = f.sync_all();
            }
        }
        let file = match self.open.entry(tenant.clone()) {
            std::collections::hash_map::Entry::Occupied(o) => &mut o.into_mut().1,
            std::collections::hash_map::Entry::Vacant(v) => {
                let f = open_day_file(dir, tenant, day)?;
                &mut v.insert((day, f)).1
            }
        };
        let r = file.write_all(lines);
        if r.is_err() {
            // Reopened next time, which also ends a partly written line.
            self.open.remove(tenant);
        }
        r
    }

    fn sync_all(&mut self) {
        for (_, (_, f)) in self.open.drain() {
            let _ = f.sync_all();
        }
    }
}

/// Opens a day file for appending. If it ends in a partial line (a crash mid-write), ends
/// that line first so the next event starts on its own.
fn open_day_file(dir: &Path, tenant: &TenantId, day: Date) -> io::Result<File> {
    let path = day_file(dir, tenant, day);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut f = OpenOptions::new()
        .create(true)
        .append(true)
        .read(true)
        .open(&path)?;
    let len = f.metadata()?.len();
    if len > 0 {
        let mut last = [0u8; 1];
        f.seek(SeekFrom::Start(len - 1))?;
        f.read_exact(&mut last)?;
        if last[0] != b'\n' {
            f.write_all(b"\n")?;
        }
    }
    Ok(f)
}

impl WriterInner {
    /// Writes a batch: one append per tenant and day. Lines of a failed append are dropped.
    fn write(&self, batch: Vec<Entry>) -> Appended {
        let mut groups: BTreeMap<(TenantId, Date), (Vec<u8>, usize)> = BTreeMap::new();
        let mut done = Appended::default();
        for e in batch {
            let day = e.line.at().to_offset(time::UtcOffset::UTC).date();
            let g = groups.entry((e.tenant, day)).or_default();
            let written = match &e.line {
                Line::Event(ev) => serde_json::to_writer(&mut g.0, ev),
                Line::Write { json, .. } => serde_json::to_writer(&mut g.0, json),
            };
            match written {
                Ok(()) => {
                    g.0.push(b'\n');
                    g.1 += 1;
                }
                // Cannot happen for these types; never leave half a line behind.
                Err(_) => done.dropped += 1,
            }
        }
        let mut files = self.files.lock().unwrap_or_else(PoisonError::into_inner);
        for ((tenant, day), (lines, n)) in groups {
            match files.append(&self.dir, &tenant, day, &lines) {
                Ok(()) => done.written += n,
                Err(e) => {
                    done.dropped += n;
                    debug!(tenant = %tenant, error = %e, "audit append failed");
                }
            }
        }
        done
    }

    /// Deletes day files that fell out of the retention window: kept are the
    /// `retention_days` days up to and including `today`. Returns how many it deleted.
    fn expire(&self, today: Date) -> usize {
        let Some(oldest_kept) = today.checked_sub(time::Duration::days(
            i64::from(self.retention_days.max(1)) - 1,
        )) else {
            return 0;
        };
        let mut deleted = 0;
        let Ok(tenants) = fs::read_dir(&self.dir) else {
            return 0;
        };
        for t in tenants.flatten() {
            let Ok(days) = fs::read_dir(t.path()) else {
                continue;
            };
            for f in days.flatten() {
                let name = f.file_name();
                let Some(day) = name.to_str().and_then(file_day) else {
                    continue;
                };
                if day < oldest_kept && fs::remove_file(f.path()).is_ok() {
                    deleted += 1;
                }
            }
        }
        deleted
    }
}

impl AuditWriter {
    /// The log directory.
    pub fn dir(&self) -> &Path {
        &self.inner.dir
    }

    /// Days of files kept.
    pub fn retention_days(&self) -> u32 {
        self.inner.retention_days
    }

    /// Drains the queue into the day files until `stop` is cancelled, then writes what is
    /// left and syncs every open file. Cancel `stop` only once nothing records any more (the
    /// listeners have stopped), or later events are lost. Every [`HOUSEKEEPING_EVERY`] it
    /// deletes expired files and logs events dropped since the last time.
    pub async fn run(&self, counters: &Counters, stop: CancellationToken) {
        let mut rx = self.inner.rx.lock().await;
        let mut tick = tokio::time::interval(HOUSEKEEPING_EVERY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut buf = Vec::with_capacity(BATCH);
        loop {
            tokio::select! {
                biased;
                () = stop.cancelled() => break,
                _ = tick.tick() => self.housekeeping(counters).await,
                n = rx.recv_many(&mut buf, BATCH) => {
                    if n == 0 {
                        break;
                    }
                    self.write(std::mem::take(&mut buf), counters).await;
                }
            }
        }
        self.drain(&mut rx, buf, counters).await;
    }

    /// Writes `buf` and everything still queued, then syncs and closes every open file.
    async fn drain(
        &self,
        rx: &mut mpsc::Receiver<Entry>,
        mut buf: Vec<Entry>,
        counters: &Counters,
    ) {
        while let Ok(e) = rx.try_recv() {
            buf.push(e);
        }
        if !buf.is_empty() {
            self.write(buf, counters).await;
        }
        let inner = Arc::clone(&self.inner);
        // spawn-ok: blocking file sync, awaited here
        let _ = tokio::task::spawn_blocking(move || {
            inner
                .files
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .sync_all();
        })
        .await;
    }

    async fn write(&self, batch: Vec<Entry>, counters: &Counters) {
        let inner = Arc::clone(&self.inner);
        let n = batch.len();
        // spawn-ok: blocking file append, awaited here
        let done = tokio::task::spawn_blocking(move || inner.write(batch))
            .await
            .unwrap_or(Appended {
                written: 0,
                dropped: n,
            });
        counters.count_audit_events(done.written);
        if done.dropped > 0 {
            counters.count_audit_dropped(DropReason::WriteError, done.dropped);
        }
    }

    async fn housekeeping(&self, counters: &Counters) {
        let inner = Arc::clone(&self.inner);
        // spawn-ok: blocking directory scan, awaited here
        let deleted = tokio::task::spawn_blocking(move || inner.expire(today()))
            .await
            .unwrap_or(0);
        if deleted > 0 {
            debug!(files = deleted, "audit files past retention deleted");
        }
        let dropped: u64 = DropReason::ALL
            .iter()
            .map(|r| counters.audit_dropped(*r))
            .sum();
        let before = self.inner.dropped_logged.swap(dropped, Ordering::Relaxed);
        if dropped > before {
            warn!(
                events = dropped - before,
                queue_full = counters.audit_dropped(DropReason::QueueFull),
                write_error = counters.audit_dropped(DropReason::WriteError),
                "audit events dropped (totals since start in queue_full and write_error)"
            );
        }
    }

    /// Writes everything queued now and syncs the files, as [`AuditWriter::run`] does when
    /// it stops. For tests and tools that run no writer task; waits while one runs.
    pub async fn flush(&self, counters: &Counters) {
        let mut rx = self.inner.rx.lock().await;
        self.drain(&mut rx, Vec::new(), counters).await;
    }

    /// Deletes files past retention as if today were `today`. For tests.
    pub fn expire_as_of(&self, today: Date) -> usize {
        self.inner.expire(today)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn days_round_trip() {
        let d = parse_day("2026-02-03").unwrap();
        assert_eq!(day_name(d), "2026-02-03");
        for bad in [
            "2026-2-03",
            "2026-13-01",
            "2026-02-30",
            "26-02-03",
            "",
            "2026-02-03x",
        ] {
            assert!(parse_day(bad).is_none(), "{bad}");
        }
        assert_eq!(file_day("2026-02-03.jsonl"), Some(d));
        assert_eq!(file_day("2026-02-03.json"), None);
    }

    #[test]
    fn timestamps_have_milliseconds_and_z() {
        let at = OffsetDateTime::from_unix_timestamp_nanos(1_765_375_387_412_345_678).unwrap();
        let e = Event {
            at,
            path: WritePath::Remember,
            session: SessionId::new("s").unwrap(),
            guard: GuardMode::Protect,
            outcome: Outcome::Refused,
            stale_writes: vec![],
            stale_reads: vec![],
            unchecked: vec![],
            named_none: true,
        };
        let j = serde_json::to_value(&e).unwrap();
        assert_eq!(j["at"], "2025-12-10T14:03:07.412Z");
        assert_eq!(j["guard"], "protect");
        assert_eq!(j["outcome"], "refused");
        assert_eq!(j["path"], "remember");
    }

    #[test]
    fn clean_writes_leave_no_event() {
        let s = SessionId::new("s").unwrap();
        let none = Event::new(
            WritePath::Check,
            &s,
            GuardMode::Shadow,
            Outcome::Reported,
            &[],
            &[],
            &[],
            false,
        );
        assert!(none.is_none());
    }
}
