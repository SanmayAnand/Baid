//! No queue: a late guess has no value, and demand must never wait for a permit.
use std::collections::{HashMap, HashSet};
use std::fmt::Write;
use std::future::{poll_fn, Future};
use std::num::NonZeroUsize;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::Poll;
use std::time::{Duration, Instant};

use baid_core::{Key, PrefetchConfig, TenantId};
use futures::FutureExt;
use tokio_util::{sync::CancellationToken, task::TaskTracker};

/// One terminal outcome per proposal submitted while execution is enabled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskState {
    Stored,
    Skipped,
    Failed,
    Cancelled,
    Deadline,
    NoWindow,
    Duplicate,
    Busy,
    GlobalBusy,
    RateLimited,
    Paused,
}

const STATES: [&str; 11] = [
    "stored",
    "skipped",
    "failed",
    "cancelled",
    "deadline",
    "no_window",
    "duplicate",
    "busy",
    "global_busy",
    "rate_limited",
    "paused",
];

// Per configured tenant, independent of session and key churn. Credit survives idle periods.
struct Bucket {
    credit: f64,
    at: Instant,
    failures: u8,
    paused_until: Option<Instant>,
}

impl Bucket {
    fn take(&mut self, now: Instant, rate: f64, burst: f64) -> Result<(), TaskState> {
        if self.paused_until.is_some_and(|until| now < until) {
            return Err(TaskState::Paused);
        }
        // Scale credit by 1e9 to keep integer-rate boundaries exact. Denials
        // leave the refill origin alone, so repeated polling cannot lose credit.
        let elapsed = now.saturating_duration_since(self.at).as_nanos() as f64;
        let available = rate.mul_add(elapsed, self.credit).min(burst);
        if available < TOKEN {
            return Err(TaskState::RateLimited);
        }
        self.credit = available - TOKEN;
        self.at = now;
        Ok(())
    }

    fn finish(&mut self, started: Instant, state: TaskState) {
        // A late completion from another slot must not undo or extend a pause.
        if self.paused_until.is_some_and(|until| started < until) {
            return;
        }
        match state {
            TaskState::Failed | TaskState::Deadline => {
                self.failures += 1;
                if self.failures == 3 {
                    self.paused_until =
                        Some(tokio::time::Instant::now().into_std() + Duration::from_secs(30));
                    self.failures = 0;
                }
            }
            TaskState::Stored | TaskState::Skipped => self.failures = 0,
            _ => {}
        }
    }
}

const TOKEN: f64 = 1_000_000_000.0;

#[derive(Default)]
struct Book {
    buckets: HashMap<TenantId, Bucket>,
    in_flight: usize,
    starts: u64,
    active: HashMap<TenantId, HashSet<Key>>,
    totals: [u64; STATES.len()],
}

/// Release both the key and the tenant slot even if the runtime drops a task.
struct Permit {
    book: Arc<Mutex<Book>>,
    key: Key,
    state: TaskState,
    started: Option<Instant>,
}

impl Permit {
    fn start(
        &mut self,
        rate: f64,
        burst: f64,
        ready: impl FnOnce() -> Result<(), TaskState>,
    ) -> Result<(), TaskState> {
        let mut b = self.book.lock().unwrap_or_else(PoisonError::into_inner);
        // Preparing a read and waiting for the budget lock both consume the window.
        ready()?;
        let now = tokio::time::Instant::now().into_std();
        let bucket = b
            .buckets
            .entry(self.key.tenant().clone())
            .or_insert(Bucket {
                credit: burst,
                at: now,
                failures: 0,
                paused_until: None,
            });
        bucket.take(now, rate, burst)?;
        self.started = Some(now);
        b.starts += 1;
        Ok(())
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        let mut b = self.book.lock().unwrap_or_else(PoisonError::into_inner);
        b.totals[self.state as usize] += 1;
        b.in_flight -= 1;
        if let Some(started) = self.started {
            if let Some(bucket) = b.buckets.get_mut(self.key.tenant()) {
                bucket.finish(started, self.state);
            }
        }
        if let Some(keys) = b.active.get_mut(self.key.tenant()) {
            keys.remove(&self.key);
            if keys.is_empty() {
                b.active.remove(self.key.tenant());
            }
        }
    }
}

/// Opt-in executor for T23 proposals. Only speculative tasks share these slots.
#[derive(Default)]
pub struct Prefetch {
    limit: AtomicUsize,
    stop: CancellationToken,
    tasks: TaskTracker,
    book: Arc<Mutex<Book>>,
}

impl Prefetch {
    /// Enable background reads. The tenant switch must also be on.
    pub fn enable(&self) {
        self.limit.store(64, Ordering::Relaxed);
    }

    /// Override the server-wide speculative concurrency limit.
    pub fn enable_with_limit(&self, limit: NonZeroUsize) {
        self.limit.store(limit.get(), Ordering::Relaxed);
    }

    pub fn enabled(&self) -> bool {
        self.limit.load(Ordering::Relaxed) > 0 && !self.stop.is_cancelled()
    }

    /// Record admission synchronously. The absolute deadline includes scheduling delay.
    pub fn submit(
        &self,
        key: &Key,
        config: &PrefetchConfig,
        answered: Instant,
        window: Option<&(Duration, CancellationToken)>,
        work: impl Future<Output = TaskState> + Send + 'static,
    ) {
        self.submit_if(key, config, answered, window, || Some(work));
    }

    /// Prepare in the background. A cache skip (None) never spends a backend token.
    pub fn submit_if<F: Future<Output = TaskState> + Send + 'static>(
        &self,
        key: &Key,
        config: &PrefetchConfig,
        answered: Instant,
        window: Option<&(Duration, CancellationToken)>,
        prepare: impl FnOnce() -> Option<F> + Send + 'static,
    ) {
        let tracked = self.tasks.token();
        if !self.enabled() || !config.enabled {
            return;
        }
        let mut b = self.book.lock().unwrap_or_else(PoisonError::into_inner);
        let minimum = config.min_useful_window.get();
        let has_time = move |deadline: Instant| {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now().into_std());
            !left.is_zero() && left >= minimum
        };
        let deadline = window.and_then(|(gap, cancel)| {
            let useful = gap.checked_sub(config.safety_margin.get())?;
            let deadline = answered.checked_add(useful)?;
            has_time(deadline).then(|| (deadline, cancel.clone()))
        });
        let Some((deadline, cancel)) = deadline else {
            b.totals[TaskState::NoWindow as usize] += 1;
            return;
        };
        if b.buckets
            .get(key.tenant())
            .and_then(|b| b.paused_until)
            .is_some_and(|until| tokio::time::Instant::now().into_std() < until)
        {
            b.totals[TaskState::Paused as usize] += 1;
            return;
        }
        if b.in_flight >= self.limit.load(Ordering::Relaxed) {
            b.totals[TaskState::GlobalBusy as usize] += 1;
            return;
        }
        let keys = b.active.entry(key.tenant().clone()).or_default();
        if keys.contains(key) {
            b.totals[TaskState::Duplicate as usize] += 1;
            return;
        }
        if keys.len() >= config.max_concurrent {
            b.totals[TaskState::Busy as usize] += 1;
            return;
        }
        keys.insert(key.clone());
        b.in_flight += 1;
        drop(b);
        let mut permit = Permit {
            book: self.book.clone(),
            key: key.clone(),
            state: TaskState::Cancelled,
            started: None,
        };
        let rate = config.calls_per_second;
        let burst = rate.ceil().min(config.max_concurrent as f64) * TOKEN;
        let stop = self.stop.clone();
        tokio::spawn(async move {
            let _tracked = tracked;
            let outcome = tokio::select! {
                biased;
                _ = stop.cancelled() => TaskState::Cancelled,
                _ = cancel.cancelled() => TaskState::Cancelled,
                _ = tokio::time::sleep_until(deadline.into()) => TaskState::Deadline,
                // The runtime may first poll us much later than admission.
                state = AssertUnwindSafe(async {
                    if !has_time(deadline) {
                        return TaskState::NoWindow;
                    }
                    let Some(work) = prepare() else {
                        return TaskState::Skipped;
                    };
                    let ready = || {
                        if cancel.is_cancelled() || stop.is_cancelled() {
                            Err(TaskState::Cancelled)
                        } else if !has_time(deadline) {
                            Err(TaskState::NoWindow)
                        } else {
                            Ok(())
                        }
                    };
                    // A Tokio timer may round up. Check the absolute cutoff before
                    // every poll, including the one which publishes a backend result.
                    let mut task = std::pin::pin!(work);
                    poll_fn(|cx| {
                        if tokio::time::Instant::now().into_std() >= deadline {
                            return Poll::Ready(TaskState::Deadline);
                        }
                        if permit.started.is_none() {
                            if let Err(state) = permit.start(rate, burst, ready) {
                                return Poll::Ready(state);
                            }
                        }
                        task.as_mut().poll(cx)
                    }).await
                }).catch_unwind() => state.unwrap_or(TaskState::Failed),
            };
            permit.state = outcome;
            drop(permit);
        });
    }

    /// Stop admission, cancel every task and wait for its future and permit to drop.
    pub async fn shutdown(&self) {
        self.stop.cancel();
        self.tasks.close();
        self.tasks.wait().await;
    }

    pub fn count(&self, state: TaskState) -> u64 {
        self.book
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .totals[state as usize]
    }

    /// Aggregate only. Session, tenant and cache keys never become labels.
    pub fn prometheus_text(&self) -> String {
        let b = self.book.lock().unwrap_or_else(PoisonError::into_inner);
        let active = b.in_flight;
        let starts = b.starts;
        let totals = b.totals;
        drop(b);
        let mut text = format!(
            "# HELP baid_prefetch_in_flight Speculative reads currently holding a slot.\n\
             # TYPE baid_prefetch_in_flight gauge\n\
             baid_prefetch_in_flight {active}\n\
             # HELP baid_prefetch_starts_total Speculative backend reads started.\n\
             # TYPE baid_prefetch_starts_total counter\n\
             baid_prefetch_starts_total {starts}\n\
             # HELP baid_prefetch_tasks_total Speculative proposals by terminal outcome.\n\
             # TYPE baid_prefetch_tasks_total counter\n"
        );
        for (state, n) in STATES.iter().zip(totals) {
            let _ = writeln!(text, "baid_prefetch_tasks_total{{state=\"{state}\"}} {n}");
        }
        text
    }
}

impl Drop for Prefetch {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
