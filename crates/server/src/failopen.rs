//! Fail open (ADR-009): a bug in BAiD's own cache, index, packer or session tracker never
//! fails a request. The request carries on as if BAiD were not there.
//!
//! # How a call is guarded
//!
//! The engine runs each call into one of those components through [`FailOpen`]:
//!
//! - [`FailOpen::run`] / [`FailOpen::run_async`] for *optional* work (a cache read, a put,
//!   indexing, packing). A panic is caught, logged without its payload (it may contain
//!   request data), counted in `baid_internal_errors_total{component}`, and the caller
//!   falls back (a miss, no caching, the fallback packer).
//! - [`FailOpen::always`] / [`FailOpen::always_async`] for work correctness depends on
//!   (`mark_written`, the session's write record, the G24 flush). These run even while the
//!   component is bypassed; the caller reacts to a failure by putting the tenant into cache
//!   bypass.
//!
//! # Component breaker
//!
//! A component that panics [`ComponentPolicy::threshold`] times within
//! [`ComponentPolicy::window`] is bypassed for [`ComponentPolicy::cooldown`], so requests stop
//! paying for the panic. After the cooldown one probe call goes through: success closes the
//! breaker, a panic re-opens it at once. Trips are counted in
//! `baid_component_trips_total{component}`.
//!
//! # Cache bypass for a tenant (G24)
//!
//! [`TenantEpochs`] gives each tenant an epoch: even is normal, odd is in bypass. A failed
//! write record moves the tenant to odd; only a successful flush of its cache moves it to
//! the next even number. Loads remember the epoch they started in and only store a result
//! if the epoch is unchanged both before and after the put, so a load that started before
//! the bypass can never put pre-write data back after it.
//!
//! # State left behind by a panic
//!
//! - **Write log** (`cache::WriteLog`): a panic in `mark_written` may leave the sequence
//!   number bumped with some entities unstamped. That is exactly G24: the tenant goes into
//!   bypass, and the flush removes every entry the missing stamps would have refused.
//! - **Cache entries**: a panic between insert and the put's re-check can leave an entry
//!   behind. Every read re-checks the write log (ADR-011), so it is never served after a
//!   write that touched it; with the tenant in bypass the post-put epoch check removes it.
//! - **Locks**: the cache, index and session tracker use `dashmap` and foyer, whose guards
//!   release on unwind and do not poison; `Resilient`'s and this module's `std` mutexes are
//!   never held across code that can panic, and are opened with poison recovery.
//! - **Index and sessions**: a half-done `register` or `touch` loses memory or an idle time,
//!   never correctness. A failed `note_write` would lose read-your-writes, so it is treated
//!   like a failed `mark_written` (G24).
//! - **Anything else** (a component left inconsistent in a way that keeps panicking) is what
//!   the component breaker is for.

use std::collections::{HashSet, VecDeque};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use baid_core::{CacheOutcome, MemoryItem, PackedContext, PredictionSource, TenantId, TokenBudget};
use dashmap::DashMap;
use futures::FutureExt;
use session::{Ending, Source};
use tracing::{error, warn};

use crate::audit::DropReason;

/// A part of BAiD whose failures are caught and counted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Component {
    /// The cache store: reads, puts, the write log.
    Cache,
    /// The entity → key invalidation index.
    Index,
    /// The packer.
    Packer,
    /// The session tracker.
    Sessions,
    /// A backend adapter (caught here only when it is not wrapped in `Resilient`, which
    /// catches its own).
    Adapter,
    /// A panic no inner guard caught, stopped at the HTTP layer (answered with a 500).
    Request,
}

impl Component {
    /// Every component, in index order.
    pub const ALL: [Component; 6] = [
        Component::Cache,
        Component::Index,
        Component::Packer,
        Component::Sessions,
        Component::Adapter,
        Component::Request,
    ];

    /// Lower-case name, for metric labels and `/readyz`.
    pub fn as_str(self) -> &'static str {
        match self {
            Component::Cache => "cache",
            Component::Index => "index",
            Component::Packer => "packer",
            Component::Sessions => "sessions",
            Component::Adapter => "adapter",
            Component::Request => "request",
        }
    }

    fn idx(self) -> usize {
        self as usize
    }
}

/// When a component is bypassed and for how long.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ComponentPolicy {
    /// Panics within `window` that trip the breaker.
    pub threshold: u32,
    /// The window panics are counted over.
    pub window: Duration,
    /// How long the component is bypassed once tripped.
    pub cooldown: Duration,
}

impl Default for ComponentPolicy {
    /// 5 panics within a minute bypass the component for 30 seconds.
    fn default() -> Self {
        ComponentPolicy {
            threshold: 5,
            window: Duration::from_secs(60),
            cooldown: Duration::from_secs(30),
        }
    }
}

#[derive(Debug, Default)]
struct BreakerInner {
    recent: VecDeque<Instant>,
    open_until: Option<Instant>,
    /// When the current half-open probe was let through, if one is out.
    probe_since: Option<Instant>,
}

/// One component's breaker. The hot path (closed) is a single atomic load.
#[derive(Debug)]
struct ComponentBreaker {
    policy: ComponentPolicy,
    tripped: AtomicBool,
    inner: Mutex<BreakerInner>,
}

impl ComponentBreaker {
    fn new(policy: ComponentPolicy) -> Self {
        ComponentBreaker {
            policy,
            tripped: AtomicBool::new(false),
            inner: Mutex::new(BreakerInner::default()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, BreakerInner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// May a call go through at `now`? Claims the probe slot once the cooldown is over.
    fn allow(&self, now: Instant) -> bool {
        if !self.tripped.load(Ordering::Acquire) {
            return true;
        }
        let mut b = self.lock();
        match b.open_until {
            None => true,
            Some(t) if now < t => false,
            Some(_) => match b.probe_since {
                // A probe is out. If it never reported back (its future was dropped), let
                // another one through after a cooldown rather than stay bypassed for good.
                Some(p) if now.saturating_duration_since(p) < self.policy.cooldown => false,
                _ => {
                    b.probe_since = Some(now);
                    true
                }
            },
        }
    }

    /// A call that was let through returned normally.
    fn on_ok(&self) {
        if !self.tripped.load(Ordering::Acquire) {
            return;
        }
        let mut b = self.lock();
        if b.probe_since.is_some() {
            *b = BreakerInner::default();
            self.tripped.store(false, Ordering::Release);
        }
    }

    /// A call panicked at `now`. Returns true if this tripped the breaker.
    fn on_panic(&self, now: Instant) -> bool {
        let mut b = self.lock();
        if b.probe_since.take().is_some() {
            b.open_until = Some(now + self.policy.cooldown);
            return true;
        }
        if b.open_until.is_some_and(|t| now < t) {
            return false; // already bypassed (a correctness-critical call that runs anyway)
        }
        b.recent.push_back(now);
        while b
            .recent
            .front()
            .is_some_and(|t| now.saturating_duration_since(*t) > self.policy.window)
        {
            b.recent.pop_front();
        }
        if b.recent.len() >= self.policy.threshold.max(1) as usize {
            b.recent.clear();
            b.open_until = Some(now + self.policy.cooldown);
            self.tripped.store(true, Ordering::Release);
            return true;
        }
        false
    }

    fn is_bypassed(&self, now: Instant) -> bool {
        self.tripped.load(Ordering::Acquire) && self.lock().open_until.is_some_and(|t| now < t)
    }
}

/// Counters for fail-open and stale-write events, exported on the admin listener's
/// `/metrics` under the names given on each accessor ([`Counters::prometheus_text`]).
#[derive(Debug, Default)]
pub struct Counters {
    recalls: [AtomicU64; 5],
    internal_errors: [AtomicU64; Component::ALL.len()],
    trips: [AtomicU64; Component::ALL.len()],
    stale_served: AtomicU64,
    bypass_entered: AtomicU64,
    bypass_flush_failures: AtomicU64,
    admin_flushes: AtomicU64,
    flushed_entries: AtomicU64,
    task_restarts: AtomicU64,
    neighbour_candidates: AtomicU64,
    transition_candidates: AtomicU64,
    popularity_candidates: AtomicU64,
    packed_tokens: AtomicU64,
    packed_dropped: AtomicU64,
    stale_writes: AtomicU64,
    stale_refused: AtomicU64,
    stale_reads: AtomicU64,
    unchecked_writes: AtomicU64,
    unchecked_entities: AtomicU64,
    reservations_made: [AtomicU64; 2],
    reservations_skipped: [AtomicU64; 2],
    reservations_ended: [[AtomicU64; 3]; 2],
    late_reports: AtomicU64,
    duplicate_reports: AtomicU64,
    reservation_evictions: AtomicU64,
    remembers_rejected: AtomicU64,
    audit_events: AtomicU64,
    audit_dropped: [AtomicU64; DropReason::ALL.len()],
}

/// The ways a reservation ends, in [`Counters::reservations_ended`]'s label order.
const ENDINGS: [Ending; 3] = [Ending::Confirmed, Ending::Released, Ending::Expired];

/// A counter read by reservation source.
type BySource = fn(&Counters, Source) -> u64;

/// Who makes reservations, in the `source` label's order.
const SOURCES: [Source; 2] = [Source::Wrapper, Source::Proxy];

fn ending_idx(e: Ending) -> usize {
    match e {
        Ending::Confirmed => 0,
        Ending::Released => 1,
        Ending::Expired => 2,
    }
}

fn drop_idx(r: DropReason) -> usize {
    match r {
        DropReason::QueueFull => 0,
        DropReason::WriteError => 1,
    }
}

fn source_idx(s: Source) -> usize {
    match s {
        Source::Wrapper => 0,
        Source::Proxy => 1,
    }
}

/// The `source` label of the reservation counters: `wrapper` for a store wrapper's
/// reserving check, `proxy` for a `remember`'s own reservation (C8).
pub fn source_label(s: Source) -> &'static str {
    match s {
        Source::Wrapper => "wrapper",
        Source::Proxy => "proxy",
    }
}

/// The `ending` label of `baid_reservations_ended_total`.
pub fn ending_label(e: Ending) -> &'static str {
    match e {
        Ending::Confirmed => "confirmed",
        Ending::Released => "released",
        Ending::Expired => "expired",
    }
}

impl Counters {
    fn recall_counter(&self, outcome: Option<CacheOutcome>) -> &AtomicU64 {
        &self.recalls[match outcome {
            Some(CacheOutcome::Hit) => 0,
            Some(CacheOutcome::Miss) => 1,
            Some(CacheOutcome::Stale) => 2,
            Some(CacheOutcome::Partial) => 3,
            None => 4,
        }]
    }

    pub(crate) fn count_recall(&self, outcome: Option<CacheOutcome>) {
        self.recall_counter(outcome).fetch_add(1, Ordering::Relaxed);
    }

    /// `baid_internal_errors_total{component}`: panics caught in `component`.
    pub fn internal_errors(&self, c: Component) -> u64 {
        self.internal_errors[c.idx()].load(Ordering::Relaxed)
    }

    /// `baid_component_trips_total{component}`: times `component` was bypassed.
    pub fn trips(&self, c: Component) -> u64 {
        self.trips[c.idx()].load(Ordering::Relaxed)
    }

    /// `baid_stale_served_total`: recalls answered from an expired entry (G23).
    pub fn stale_served(&self) -> u64 {
        self.stale_served.load(Ordering::Relaxed)
    }

    /// `baid_cache_bypass_entered_total`: times a tenant went into cache bypass (G24).
    pub fn bypass_entered(&self) -> u64 {
        self.bypass_entered.load(Ordering::Relaxed)
    }

    /// `baid_cache_bypass_flush_failures_total`: flushes that failed, keeping a tenant in
    /// bypass (G24).
    pub fn bypass_flush_failures(&self) -> u64 {
        self.bypass_flush_failures.load(Ordering::Relaxed)
    }

    /// `baid_cache_flushes_total`: tenant caches flushed through the admin API.
    pub fn admin_flushes(&self) -> u64 {
        self.admin_flushes.load(Ordering::Relaxed)
    }

    /// `baid_cache_flushed_entries_total`: entries those flushes dropped.
    pub fn flushed_entries(&self) -> u64 {
        self.flushed_entries.load(Ordering::Relaxed)
    }

    pub(crate) fn count_packed(&self, context: &PackedContext) {
        self.packed_tokens
            .fetch_add(context.tokens.into(), Ordering::Relaxed);
        self.packed_dropped
            .fetch_add(context.dropped.into(), Ordering::Relaxed);
    }

    pub(crate) fn count_candidate(&self, source: PredictionSource) {
        match source {
            PredictionSource::Neighbour => &self.neighbour_candidates,
            PredictionSource::Transition => &self.transition_candidates,
            PredictionSource::Popularity => &self.popularity_candidates,
        }
        .fetch_add(1, Ordering::Relaxed);
    }

    /// `baid_task_restarts_total`: background tasks restarted after a panic.
    pub fn task_restarts(&self) -> u64 {
        self.task_restarts.load(Ordering::Relaxed)
    }

    /// `baid_stale_writes_total`: entities a `remember` was stale for (ADR-012).
    pub fn stale_writes(&self) -> u64 {
        self.stale_writes.load(Ordering::Relaxed)
    }

    /// `baid_stale_writes_refused_total`: writes refused in protect mode (ADR-012).
    pub fn stale_refused(&self) -> u64 {
        self.stale_refused.load(Ordering::Relaxed)
    }

    /// `baid_stale_reads_total`: `based_on` entities a `remember` relied on after another
    /// session changed them (TG4).
    pub fn stale_reads(&self) -> u64 {
        self.stale_reads.load(Ordering::Relaxed)
    }

    pub(crate) fn count_stale_reads(&self, entities: usize) {
        let n = u64::try_from(entities).unwrap_or(u64::MAX);
        self.stale_reads.fetch_add(n, Ordering::Relaxed);
    }

    /// `baid_unchecked_writes_total`: `remember` calls the stale check could not fully cover:
    /// they named no entities, or one of their entities was written by another session and
    /// never seen by this one.
    pub fn unchecked_writes(&self) -> u64 {
        self.unchecked_writes.load(Ordering::Relaxed)
    }

    /// `baid_unchecked_entities_total`: entities of such writes that were written by another
    /// session and never seen by the writing one.
    pub fn unchecked_entities(&self) -> u64 {
        self.unchecked_entities.load(Ordering::Relaxed)
    }

    /// `baid_reservations_total{source}`: writes reserved (ADR-017), by a store wrapper's
    /// check asked to reserve (`wrapper`) or by a `remember` for its backend call (`proxy`).
    pub fn reservations_made(&self, s: Source) -> u64 {
        self.reservations_made[source_idx(s)].load(Ordering::Relaxed)
    }

    /// `baid_reservations_skipped_total{source}`: reserving checks and `remember` calls that
    /// let the write through without a reservation (the tenant's pending limit, or a ledger
    /// failure).
    pub fn reservations_skipped(&self, s: Source) -> u64 {
        self.reservations_skipped[source_idx(s)].load(Ordering::Relaxed)
    }

    /// `baid_reservations_ended_total{source,ending}`: reservations that ended, by how: the
    /// write was reported or recorded (`confirmed`), the store or backend write failed
    /// without applying (`released`), or neither before the reservation's time ran out
    /// (`expired`).
    pub fn reservations_ended(&self, s: Source, e: Ending) -> u64 {
        self.reservations_ended[source_idx(s)][ending_idx(e)].load(Ordering::Relaxed)
    }

    /// `baid_remembers_rejected_total`: `remember` calls the backend rejected, so not
    /// applied. With the guard on, a rejected `remember` was reserved and its release leaves
    /// an assumed write (ADR-017): teammates who read its entities before it re-read once.
    pub fn remembers_rejected(&self) -> u64 {
        self.remembers_rejected.load(Ordering::Relaxed)
    }

    pub(crate) fn count_remember_rejected(&self) {
        self.remembers_rejected.fetch_add(1, Ordering::Relaxed);
    }

    /// `baid_late_reports_total`: write reports naming a reservation BAiD no longer held
    /// (it had ended without a report, or was never known, for instance after a restart).
    /// A retry of a report already recorded is a duplicate instead.
    pub fn late_reports(&self) -> u64 {
        self.late_reports.load(Ordering::Relaxed)
    }

    /// `baid_duplicate_reports_total`: write reports naming a reservation this session had
    /// already reported (a retry after a lost answer). Recorded once, not again.
    pub fn duplicate_reports(&self) -> u64 {
        self.duplicate_reports.load(Ordering::Relaxed)
    }

    /// `baid_reservation_evictions_total`: cached recall results evicted because a store
    /// wrapper's reservation took a write number for an entity they depend on. Each is
    /// reloaded from the backend on its next recall. A `remember`'s reservation evicts
    /// nothing itself: its recorded write does, as before C8.
    pub fn reservation_evictions(&self) -> u64 {
        self.reservation_evictions.load(Ordering::Relaxed)
    }

    pub(crate) fn count_duplicate_report(&self) {
        self.duplicate_reports.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn count_reservation_evictions(&self, keys: usize) {
        let n = u64::try_from(keys).unwrap_or(u64::MAX);
        self.reservation_evictions.fetch_add(n, Ordering::Relaxed);
    }

    pub(crate) fn count_reservation(&self, s: Source, made: bool) {
        let c = if made {
            &self.reservations_made
        } else {
            &self.reservations_skipped
        };
        c[source_idx(s)].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn count_reservations_ended(&self, s: Source, e: Ending, n: usize) {
        let n = u64::try_from(n).unwrap_or(u64::MAX);
        self.reservations_ended[source_idx(s)][ending_idx(e)].fetch_add(n, Ordering::Relaxed);
    }

    /// `baid_audit_events_total`: lines written to the audit log (ADR-016).
    pub fn audit_events(&self) -> u64 {
        self.audit_events.load(Ordering::Relaxed)
    }

    /// `baid_audit_dropped_total{reason}`: audit events dropped because the queue was full
    /// (`queue_full`) or the append failed (`write_error`).
    pub fn audit_dropped(&self, r: DropReason) -> u64 {
        self.audit_dropped[drop_idx(r)].load(Ordering::Relaxed)
    }

    pub(crate) fn count_audit_events(&self, n: usize) {
        let n = u64::try_from(n).unwrap_or(u64::MAX);
        self.audit_events.fetch_add(n, Ordering::Relaxed);
    }

    pub(crate) fn count_audit_dropped(&self, r: DropReason, n: usize) {
        let n = u64::try_from(n).unwrap_or(u64::MAX);
        self.audit_dropped[drop_idx(r)].fetch_add(n, Ordering::Relaxed);
    }

    pub(crate) fn count_late_report(&self) {
        self.late_reports.fetch_add(1, Ordering::Relaxed);
    }

    /// Every counter in the Prometheus text exposition format (version 0.0.4), for the
    /// admin listener's `/metrics`. Counters only; names and help text match the accessors.
    pub fn prometheus_text(&self) -> String {
        use std::fmt::Write as _;
        let mut out = String::new();
        header(
            &mut out,
            "baid_recalls_total",
            "Completed engine recalls by cache outcome.",
        );
        for outcome in [
            Some(CacheOutcome::Hit),
            Some(CacheOutcome::Miss),
            Some(CacheOutcome::Stale),
            Some(CacheOutcome::Partial),
            None,
        ] {
            let label = outcome.map_or("error", CacheOutcome::as_str);
            let count = self.recall_counter(outcome).load(Ordering::Relaxed);
            let _ = writeln!(out, "baid_recalls_total{{outcome=\"{label}\"}} {count}");
        }
        header(
            &mut out,
            "baid_internal_errors_total",
            "Panics caught inside BAiD, by component.",
        );
        for c in Component::ALL {
            sample(
                &mut out,
                "baid_internal_errors_total",
                Some(c),
                self.internal_errors(c),
            );
        }
        header(
            &mut out,
            "baid_component_trips_total",
            "Times a component was bypassed after repeated failures.",
        );
        for c in Component::ALL {
            sample(
                &mut out,
                "baid_component_trips_total",
                Some(c),
                self.trips(c),
            );
        }
        {
            use std::fmt::Write as _;
            let by_source: [(&str, &str, BySource); 2] = [
                (
                    "baid_reservations_total",
                    "Writes reserved, by a store wrapper's check (wrapper) or by a remember for its backend call (proxy).",
                    Self::reservations_made,
                ),
                (
                    "baid_reservations_skipped_total",
                    "Reserving checks (wrapper) and remembers (proxy) that let the write through without a reservation.",
                    Self::reservations_skipped,
                ),
            ];
            for (name, help, value) in by_source {
                header(&mut out, name, help);
                for s in SOURCES {
                    let _ = writeln!(
                        out,
                        "{name}{{source=\"{}\"}} {}",
                        source_label(s),
                        value(self, s)
                    );
                }
            }
            header(
                &mut out,
                "baid_audit_dropped_total",
                "Audit events dropped: the queue was full, or appending to the day's file failed.",
            );
            for r in DropReason::ALL {
                let _ = writeln!(
                    out,
                    "baid_audit_dropped_total{{reason=\"{}\"}} {}",
                    r.as_str(),
                    self.audit_dropped(r)
                );
            }
            header(
                &mut out,
                "baid_reservations_ended_total",
                "Reservations that ended, by source and how: reported, released, or expired.",
            );
            for s in SOURCES {
                for e in ENDINGS {
                    let _ = writeln!(
                        out,
                        "baid_reservations_ended_total{{source=\"{}\",ending=\"{}\"}} {}",
                        source_label(s),
                        ending_label(e),
                        self.reservations_ended(s, e)
                    );
                }
            }
        }
        let plain = [
            (
                "baid_packed_tokens_total",
                "Tokens reported in delivered contexts, including fallback budget charges.",
                self.packed_tokens.load(Ordering::Relaxed),
            ),
            (
                "baid_packed_dropped_total",
                "Recalled items omitted from delivered contexts.",
                self.packed_dropped.load(Ordering::Relaxed),
            ),
            (
                "baid_transition_candidates_total",
                "Transition predictions admitted before execution.",
                self.transition_candidates.load(Ordering::Relaxed),
            ),
            (
                "baid_popularity_candidates_total",
                "Popularity predictions admitted before execution.",
                self.popularity_candidates.load(Ordering::Relaxed),
            ),
            (
                "baid_neighbour_candidates_total",
                "One-hop candidates meeting the confidence threshold, before execution.",
                self.neighbour_candidates.load(Ordering::Relaxed),
            ),
            (
                "baid_stale_served_total",
                "Recalls answered from an expired entry while the backend failed.",
                self.stale_served(),
            ),
            (
                "baid_cache_bypass_entered_total",
                "Times a tenant went into cache bypass.",
                self.bypass_entered(),
            ),
            (
                "baid_cache_bypass_flush_failures_total",
                "Cache flushes that failed, keeping a tenant in bypass.",
                self.bypass_flush_failures(),
            ),
            (
                "baid_cache_flushes_total",
                "Tenant caches flushed through the admin API.",
                self.admin_flushes(),
            ),
            (
                "baid_cache_flushed_entries_total",
                "Cache entries dropped by admin flushes.",
                self.flushed_entries(),
            ),
            (
                "baid_task_restarts_total",
                "Background tasks restarted after a panic.",
                self.task_restarts(),
            ),
            (
                "baid_stale_writes_total",
                "Entities a remember was stale for: another session wrote them after this one last saw them.",
                self.stale_writes(),
            ),
            (
                "baid_stale_writes_refused_total",
                "Writes refused in protect mode.",
                self.stale_refused(),
            ),
            (
                "baid_stale_reads_total",
                "based_on entities another session changed after the writing session last saw them.",
                self.stale_reads(),
            ),
            (
                "baid_unchecked_writes_total",
                "Applied writes the stale check could not fully cover.",
                self.unchecked_writes(),
            ),
            (
                "baid_unchecked_entities_total",
                "Entities of such writes, written by another session and never seen by the writer.",
                self.unchecked_entities(),
            ),
            (
                "baid_remembers_rejected_total",
                "Remembers the backend rejected. With the guard on, each leaves an assumed write: teammates who read before it re-read once.",
                self.remembers_rejected(),
            ),
            (
                "baid_late_reports_total",
                "Write reports naming a reservation BAiD no longer held.",
                self.late_reports(),
            ),
            (
                "baid_duplicate_reports_total",
                "Write reports naming a reservation the session had already reported.",
                self.duplicate_reports(),
            ),
            (
                "baid_reservation_evictions_total",
                "Cached recall results evicted by a store wrapper's reservation; each reloads on its next recall.",
                self.reservation_evictions(),
            ),
            (
                "baid_audit_events_total",
                "Lines written to the audit log.",
                self.audit_events(),
            ),
        ];
        for (name, help, value) in plain {
            header(&mut out, name, help);
            sample(&mut out, name, None, value);
        }
        out
    }

    pub(crate) fn count_unchecked(&self, entities: usize) {
        self.unchecked_writes.fetch_add(1, Ordering::Relaxed);
        let n = u64::try_from(entities).unwrap_or(u64::MAX);
        self.unchecked_entities.fetch_add(n, Ordering::Relaxed);
    }

    pub(crate) fn count_stale_refused(&self) {
        self.stale_refused.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn count_stale_writes(&self, entities: usize) {
        let n = u64::try_from(entities).unwrap_or(u64::MAX);
        self.stale_writes.fetch_add(n, Ordering::Relaxed);
    }

    pub(crate) fn count_stale_served(&self) {
        self.stale_served.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn count_bypass_flush_failure(&self) {
        self.bypass_flush_failures.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn count_admin_flush(&self, entries: usize) {
        self.admin_flushes.fetch_add(1, Ordering::Relaxed);
        self.flushed_entries.fetch_add(
            u64::try_from(entries).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    pub(crate) fn count_task_restart(&self) {
        self.task_restarts.fetch_add(1, Ordering::Relaxed);
    }
}

/// Per-tenant cache epochs (G24). Even: the cache is in use. Odd: the tenant is in cache
/// bypass, and nothing reads from or writes to its cache.
#[derive(Debug, Default)]
pub struct TenantEpochs {
    map: DashMap<TenantId, Arc<AtomicU64>>,
}

impl TenantEpochs {
    /// True if `epoch` means "in bypass".
    pub fn is_bypass(epoch: u64) -> bool {
        epoch % 2 == 1
    }

    fn slot(&self, tenant: &TenantId) -> Arc<AtomicU64> {
        if let Some(s) = self.map.get(tenant) {
            return Arc::clone(s.value());
        }
        Arc::clone(self.map.entry(tenant.clone()).or_default().value())
    }

    /// The tenant's current epoch.
    pub fn get(&self, tenant: &TenantId) -> u64 {
        self.map
            .get(tenant)
            .map_or(0, |s| s.value().load(Ordering::SeqCst))
    }

    /// Moves the tenant into bypass. Returns false if it already was.
    fn enter(&self, tenant: &TenantId) -> bool {
        let slot = self.slot(tenant);
        let mut cur = slot.load(Ordering::SeqCst);
        loop {
            if Self::is_bypass(cur) {
                return false;
            }
            match slot.compare_exchange(cur, cur + 1, Ordering::SeqCst, Ordering::SeqCst) {
                Ok(_) => return true,
                Err(now) => cur = now,
            }
        }
    }

    /// Leaves bypass if the epoch is still `from` (the odd value read before the flush).
    fn leave(&self, tenant: &TenantId, from: u64) -> bool {
        Self::is_bypass(from)
            && self
                .slot(tenant)
                .compare_exchange(from, from + 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
    }

    /// Tenants currently in bypass.
    pub fn bypassed(&self) -> Vec<TenantId> {
        let mut v: Vec<TenantId> = self
            .map
            .iter()
            .filter(|e| Self::is_bypass(e.value().load(Ordering::SeqCst)))
            .map(|e| e.key().clone())
            .collect();
        v.sort();
        v
    }
}

/// `# HELP` and `# TYPE` lines of one counter family.
fn header(out: &mut String, name: &str, help: &str) {
    use std::fmt::Write as _;
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} counter");
}

/// One sample line, with a `component` label when given.
fn sample(out: &mut String, name: &str, component: Option<Component>, value: u64) {
    use std::fmt::Write as _;
    let _ = match component {
        Some(c) => writeln!(out, "{name}{{component=\"{}\"}} {value}", c.as_str()),
        None => writeln!(out, "{name} {value}"),
    };
}

/// The fail-open guard: component breakers, counters and tenant epochs.
#[derive(Debug)]
pub struct FailOpen {
    breakers: [ComponentBreaker; Component::ALL.len()],
    counters: Counters,
    epochs: TenantEpochs,
}

impl Default for FailOpen {
    fn default() -> Self {
        Self::new(ComponentPolicy::default())
    }
}

impl FailOpen {
    /// A guard whose component breakers all use `policy`.
    pub fn new(policy: ComponentPolicy) -> Self {
        FailOpen {
            breakers: std::array::from_fn(|_| ComponentBreaker::new(policy)),
            counters: Counters::default(),
            epochs: TenantEpochs::default(),
        }
    }

    /// The counters.
    pub fn counters(&self) -> &Counters {
        &self.counters
    }

    /// The tenant epochs.
    pub fn epochs(&self) -> &TenantEpochs {
        &self.epochs
    }

    /// Components currently bypassed by their breaker.
    pub fn bypassed_components(&self) -> Vec<Component> {
        let now = Instant::now();
        Component::ALL
            .into_iter()
            .filter(|c| self.breakers[c.idx()].is_bypassed(now))
            .collect()
    }

    /// Records a panic caught in `c`: logged (without the payload), counted, and fed to the
    /// component's breaker.
    pub fn panicked(&self, c: Component) {
        self.counters.internal_errors[c.idx()].fetch_add(1, Ordering::Relaxed);
        error!(
            component = c.as_str(),
            "internal error; falling back to the backend (fail open)"
        );
        if self.breakers[c.idx()].on_panic(Instant::now()) {
            self.counters.trips[c.idx()].fetch_add(1, Ordering::Relaxed);
            warn!(
                component = c.as_str(),
                cooldown = ?self.breakers[c.idx()].policy.cooldown,
                "component bypassed after repeated panics"
            );
        }
    }

    /// Runs optional work in `c`. `None` if the component is bypassed or `f` panicked.
    pub fn run<T>(&self, c: Component, f: impl FnOnce() -> T) -> Option<T> {
        if !self.breakers[c.idx()].allow(Instant::now()) {
            return None;
        }
        let out = self.always(c, f);
        if out.is_some() {
            self.breakers[c.idx()].on_ok();
        }
        out
    }

    /// Runs correctness-critical work in `c`, even while the component is bypassed. `None`
    /// if `f` panicked.
    pub fn always<T>(&self, c: Component, f: impl FnOnce() -> T) -> Option<T> {
        match std::panic::catch_unwind(AssertUnwindSafe(f)) {
            Ok(v) => Some(v),
            Err(_payload) => {
                self.panicked(c);
                None
            }
        }
    }

    /// [`run`](Self::run) for a future.
    pub async fn run_async<F: Future>(&self, c: Component, fut: F) -> Option<F::Output> {
        if !self.breakers[c.idx()].allow(Instant::now()) {
            return None;
        }
        let out = self.always_async(c, fut).await;
        if out.is_some() {
            self.breakers[c.idx()].on_ok();
        }
        out
    }

    /// [`always`](Self::always) for a future.
    pub async fn always_async<F: Future>(&self, c: Component, fut: F) -> Option<F::Output> {
        match AssertUnwindSafe(fut).catch_unwind().await {
            Ok(v) => Some(v),
            Err(_payload) => {
                self.panicked(c);
                None
            }
        }
    }

    /// Puts `tenant` into cache bypass (G24). Returns true if it was not already. The engine
    /// does this itself when a write record fails; public for tests and admin tooling.
    pub fn enter_bypass(&self, tenant: &TenantId) -> bool {
        let entered = self.epochs.enter(tenant);
        if entered {
            self.counters.bypass_entered.fetch_add(1, Ordering::Relaxed);
            error!(tenant = %tenant, "write record failed; tenant's cache bypassed until it is flushed");
        }
        entered
    }

    /// Starts an admin flush: the tenant enters cache bypass without counting as a failed
    /// write record, so loads that started before the flush cannot put their results back.
    /// Returns false if it was already in bypass.
    pub(crate) fn begin_flush(&self, tenant: &TenantId) -> bool {
        self.epochs.enter(tenant)
    }

    /// Takes `tenant` out of bypass after a successful flush, if no other failure moved its
    /// epoch since `from` was read. Call it only after the tenant's cache was flushed.
    pub fn leave_bypass(&self, tenant: &TenantId, from: u64) -> bool {
        let left = self.epochs.leave(tenant, from);
        if left {
            warn!(tenant = %tenant, "tenant's cache flushed; bypass over");
        }
        left
    }
}

/// What the engine packs with when the packer itself failed: input order, repeated ids
/// dropped, stopping at the budget. Deliberately minimal so it cannot fail the same way.
pub fn fallback_pack(items: &[MemoryItem], budget: TokenBudget) -> PackedContext {
    let limit = budget.get();
    let mut seen = HashSet::new();
    let mut out = PackedContext::default();
    for item in items {
        // Never call a potentially failing tokenizer here. A byte-level BPE
        // cannot emit more ordinary tokens than there are UTF-8 bytes.
        let tokens = u32::try_from(item.text.len()).unwrap_or(u32::MAX);
        if !seen.insert(&item.id) || out.tokens.saturating_add(tokens) > limit {
            out.dropped = out.dropped.saturating_add(1);
            continue;
        }
        out.tokens += tokens;
        let mut kept = item.clone();
        kept.tokens = tokens;
        out.items.push(kept);
    }
    out
}

/// Logs panics without their message, which may contain request data (a query, a fact),
/// unless `BAID_LOG_PANIC_MESSAGES=1`. The location is always logged. The binary installs
/// this at start-up.
pub fn install_panic_hook() {
    let with_message = std::env::var("BAID_LOG_PANIC_MESSAGES").is_ok_and(|v| v == "1");
    std::panic::set_hook(Box::new(move |info| {
        let at = info
            .location()
            .map(|l| format!("{}:{}:{}", l.file(), l.line(), l.column()))
            .unwrap_or_default();
        let thread = std::thread::current().name().unwrap_or("?").to_owned();
        if with_message {
            let msg = info
                .payload()
                .downcast_ref::<&str>()
                .map(|s| (*s).to_owned())
                .or_else(|| info.payload().downcast_ref::<String>().cloned())
                .unwrap_or_default();
            error!(location = %at, thread, message = %msg, "panic");
        } else {
            error!(location = %at, thread, "panic (message withheld; set BAID_LOG_PANIC_MESSAGES=1 to log it)");
        }
    }));
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use baid_core::{AdapterId, NodeId};

    use super::*;

    fn policy() -> ComponentPolicy {
        ComponentPolicy {
            threshold: 3,
            window: Duration::from_secs(10),
            cooldown: Duration::from_secs(30),
        }
    }

    #[test]
    fn breaker_trips_after_threshold_panics_within_the_window() {
        let b = ComponentBreaker::new(policy());
        let t0 = Instant::now();
        assert!(!b.on_panic(t0));
        assert!(!b.on_panic(t0 + Duration::from_secs(1)));
        assert!(b.allow(t0 + Duration::from_secs(2)), "still closed");
        assert!(b.on_panic(t0 + Duration::from_secs(2)), "third trips");
        assert!(!b.allow(t0 + Duration::from_secs(3)), "bypassed");
        assert!(b.is_bypassed(t0 + Duration::from_secs(3)));
    }

    #[test]
    fn panics_outside_the_window_do_not_add_up() {
        let b = ComponentBreaker::new(policy());
        let t0 = Instant::now();
        for i in 0..10 {
            assert!(!b.on_panic(t0 + Duration::from_secs(i * 6)), "panic {i}");
        }
    }

    #[test]
    fn after_the_cooldown_one_probe_decides() {
        let b = ComponentBreaker::new(policy());
        let t0 = Instant::now();
        for _ in 0..3 {
            b.on_panic(t0);
        }
        let after = t0 + Duration::from_secs(31);
        assert!(b.allow(after), "probe let through");
        assert!(!b.allow(after), "only one probe at a time");
        assert!(b.on_panic(after), "a panicking probe re-trips at once");
        assert!(!b.allow(after + Duration::from_secs(1)));
        let later = after + Duration::from_secs(31);
        assert!(b.allow(later));
        b.on_ok();
        assert!(b.allow(later) && b.allow(later), "closed again");
        assert!(!b.on_panic(later), "and the count starts afresh");
    }

    #[test]
    fn a_probe_that_never_reports_back_does_not_bypass_forever() {
        let b = ComponentBreaker::new(policy());
        let t0 = Instant::now();
        for _ in 0..3 {
            b.on_panic(t0);
        }
        let after = t0 + Duration::from_secs(31);
        assert!(b.allow(after)); // its future is then dropped: no on_ok, no on_panic
        assert!(!b.allow(after + Duration::from_secs(29)));
        assert!(b.allow(after + Duration::from_secs(30)), "another probe");
    }

    #[test]
    fn run_bypasses_a_tripped_component_and_counts() {
        let fo = FailOpen::new(policy());
        let calls = std::sync::atomic::AtomicU32::new(0);
        let boom = || {
            calls.fetch_add(1, Ordering::SeqCst);
            panic!("bug")
        };
        for _ in 0..3 {
            assert_eq!(fo.run(Component::Index, boom), None::<()>);
        }
        assert_eq!(fo.counters().internal_errors(Component::Index), 3);
        assert_eq!(fo.counters().trips(Component::Index), 1);
        assert_eq!(fo.bypassed_components(), [Component::Index]);
        assert_eq!(fo.run(Component::Index, boom), None);
        assert_eq!(calls.load(Ordering::SeqCst), 3, "not called while bypassed");
        assert_eq!(
            fo.run(Component::Packer, || 7),
            Some(7),
            "others unaffected"
        );
        assert_eq!(
            fo.always(Component::Index, || 1),
            Some(1),
            "critical work still runs"
        );
    }

    #[test]
    fn epochs_enter_and_leave_bypass() {
        let fo = FailOpen::default();
        let t = TenantId::new("acme").unwrap();
        assert_eq!(fo.epochs().get(&t), 0);
        assert!(fo.enter_bypass(&t));
        assert!(!fo.enter_bypass(&t), "already in");
        let e = fo.epochs().get(&t);
        assert!(TenantEpochs::is_bypass(e));
        assert_eq!(fo.epochs().bypassed(), std::slice::from_ref(&t));
        assert!(!fo.leave_bypass(&t, e + 2), "stale `from` is refused");
        assert!(fo.leave_bypass(&t, e));
        assert_eq!(
            fo.epochs().get(&t),
            2,
            "a new even epoch, never the old one"
        );
        assert!(!fo.leave_bypass(&t, 2), "even epochs cannot leave");
        assert_eq!(fo.counters().bypass_entered(), 1);
    }

    fn item(id: &str, tokens: u32) -> MemoryItem {
        MemoryItem {
            id: NodeId::new(id).unwrap(),
            text: Arc::from("x".repeat(tokens as usize)),
            score: 1.0,
            tokens: 1, // a backend hint must not defeat the fallback bound
            entities: Default::default(),
            as_of: None,
            source: AdapterId::new("a").unwrap(),
        }
    }

    #[test]
    fn fallback_pack_respects_the_budget_and_drops_repeats() {
        let items = [item("a", 40), item("a", 40), item("b", 30), item("c", 10)];
        let p = fallback_pack(&items, TokenBudget::new(64).unwrap());
        let ids: Vec<&str> = p.items.iter().map(|i| i.id.as_str()).collect();
        assert_eq!(ids, ["a", "c"]);
        assert_eq!((p.tokens, p.dropped), (50, 2));
    }
}
