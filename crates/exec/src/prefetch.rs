//! No queue: a late guess has no value, and demand must never wait for a permit.
use std::collections::{HashMap, HashSet};
use std::fmt::Write;
use std::future::{poll_fn, Future};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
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
}

const STATES: [&str; 8] = [
    "stored",
    "skipped",
    "failed",
    "cancelled",
    "deadline",
    "no_window",
    "duplicate",
    "busy",
];

#[derive(Default)]
struct Book {
    active: HashMap<TenantId, HashSet<Key>>,
    totals: [u64; STATES.len()],
}

/// Release both the key and the tenant slot even if the runtime drops a task.
struct Permit {
    book: Arc<Mutex<Book>>,
    key: Key,
    state: TaskState,
}

impl Drop for Permit {
    fn drop(&mut self) {
        let mut b = self.book.lock().unwrap_or_else(PoisonError::into_inner);
        b.totals[self.state as usize] += 1;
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
    enabled: AtomicBool,
    stop: CancellationToken,
    tasks: TaskTracker,
    book: Arc<Mutex<Book>>,
}

impl Prefetch {
    /// Enable background reads. The tenant switch must also be on.
    pub fn enable(&self) {
        self.enabled.store(true, Ordering::Relaxed);
    }

    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed) && !self.stop.is_cancelled()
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
        drop(b);
        let mut permit = Permit {
            book: self.book.clone(),
            key: key.clone(),
            state: TaskState::Cancelled,
        };
        let stop = self.stop.clone();
        tokio::spawn(async move {
            let _tracked = tracked;
            permit.state = tokio::select! {
                biased;
                _ = stop.cancelled() => TaskState::Cancelled,
                _ = cancel.cancelled() => TaskState::Cancelled,
                _ = tokio::time::sleep_until(deadline.into()) => TaskState::Deadline,
                // The runtime may first poll us much later than admission.
                state = async {
                    if !has_time(deadline) {
                        return TaskState::NoWindow;
                    }
                    // A Tokio timer may round up. Check the absolute cutoff before
                    // every poll, including the one which publishes a backend result.
                    let mut task = std::pin::pin!(AssertUnwindSafe(work).catch_unwind());
                    poll_fn(|cx| {
                        if tokio::time::Instant::now().into_std() >= deadline {
                            return Poll::Ready(TaskState::Deadline);
                        }
                        task.as_mut().poll(cx).map(|r| r.unwrap_or(TaskState::Failed))
                    }).await
                } => state,
            };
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
        let active: usize = b.active.values().map(HashSet::len).sum();
        let totals = b.totals;
        drop(b);
        let mut text = format!(
            "# HELP baid_prefetch_in_flight Speculative reads currently holding a slot.\n\
             # TYPE baid_prefetch_in_flight gauge\n\
             baid_prefetch_in_flight {active}\n\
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
