//! Exercise the real executor with deterministic Tokio time.
#![allow(clippy::unwrap_used)]

use std::future::pending;
use std::time::Duration;

use baid_core::{AdapterId, BackendQuery, EntityId, Key, PrefetchConfig, TenantId};
use exec::{Prefetch, TaskState::*};
use tokio::time::{advance, Instant};
use tokio_util::sync::CancellationToken;

fn key(tenant: &str, id: &str) -> Key {
    Key::derive(
        &TenantId::new(tenant).unwrap(),
        &AdapterId::new("memory").unwrap(),
        &BackendQuery::Entity {
            id: EntityId::new(id).unwrap(),
        },
    )
}

#[tokio::test(start_paused = true)]
async fn prefetch_schedules() {
    println!();
    let k = key("a", "item");
    for gap in [0, 149, 150, 151, 199, 200, 201, 250, 1000] {
        for lag in [0, 1, 49, 50] {
            for mode in 0..5 {
                let ex = Prefetch::default();
                ex.enable();
                let cancel = CancellationToken::new();
                let window = (Duration::from_millis(gap), cancel.clone());
                let at = Instant::now();
                advance(Duration::from_millis(lag)).await;
                if mode == 2 {
                    cancel.cancel();
                }
                ex.submit(
                    &k,
                    &PrefetchConfig::default(),
                    at.into_std(),
                    Some(&window),
                    async move {
                        match mode {
                            1 => Failed,
                            // At the deadline the timer must beat a simultaneously ready result.
                            3 => {
                                tokio::time::sleep_until(
                                    at + Duration::from_millis(gap.saturating_sub(150)),
                                )
                                .await;
                                Stored
                            }
                            4 => pending().await,
                            _ => Stored,
                        }
                    },
                );
                tokio::task::yield_now().await;
                if mode == 3 {
                    advance(Duration::from_millis(gap + 1)).await;
                    tokio::task::yield_now().await;
                }
                ex.shutdown().await;
                let states = [
                    Stored, Failed, Cancelled, Deadline, NoWindow, Skipped, Busy, Duplicate,
                ];
                assert_eq!(states.iter().map(|s| ex.count(*s)).sum::<u64>(), 1);
                let actual = states.into_iter().find(|s| ex.count(*s) == 1).unwrap();
                println!("TASK {gap} {lag} {mode} {actual:?}");
                assert!(ex.prometheus_text().contains("baid_prefetch_in_flight 0\n"));
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn admission_is_per_tenant_and_never_queues() {
    let ex = Prefetch::default();
    let config = PrefetchConfig {
        max_concurrent: 1,
        ..Default::default()
    };
    let window = (Duration::from_secs(1), CancellationToken::new());
    let submit = |k: &Key| {
        ex.submit(
            k,
            &config,
            Instant::now().into_std(),
            Some(&window),
            pending(),
        )
    };
    let a = key("a", "1");
    let b = key("a", "2");
    submit(&a); // disabled
    ex.enable();
    submit(&a);
    submit(&a);
    submit(&b);
    submit(&key("b", "1"));
    assert_eq!(ex.count(Duplicate), 1);
    assert_eq!(ex.count(Busy), 1);
    assert!(ex.prometheus_text().contains("baid_prefetch_in_flight 2\n"));
    window.1.cancel();
    tokio::task::yield_now().await;
    assert_eq!(ex.count(Cancelled), 2);
    let live = (Duration::from_secs(1), CancellationToken::new());
    ex.submit(&b, &config, Instant::now().into_std(), Some(&live), async {
        Stored
    });
    tokio::task::yield_now().await;
    assert_eq!(ex.count(Stored), 1);
    ex.shutdown().await;
    submit(&a);
    assert!(ex.prometheus_text().contains("baid_prefetch_in_flight 0\n"));
}

#[tokio::test(start_paused = true)]
async fn scheduler_delay_consumes_the_window() {
    let ex = Prefetch::default();
    ex.enable();
    let window = (Duration::from_millis(201), CancellationToken::new());
    ex.submit(
        &key("a", "1"),
        &PrefetchConfig::default(),
        Instant::now().into_std(),
        Some(&window),
        async { panic!("too late to start") },
    );
    advance(Duration::from_millis(2)).await;
    tokio::task::yield_now().await;
    ex.shutdown().await;
    assert_eq!(ex.count(NoWindow), 1);
}

#[tokio::test(start_paused = true)]
async fn budget_trace() {
    println!();
    let k = key("a", "item");
    let window = (Duration::from_secs(1), CancellationToken::new());
    for twice_rate in [1, 2, 3, 4, 5, 7, 8, 20, 40] {
        for cap in [1, 2, 4, 8] {
            let ex = Prefetch::default();
            ex.enable();
            let config = PrefetchConfig {
                calls_per_second: f64::from(twice_rate) / 2.0,
                max_concurrent: cap,
                ..Default::default()
            };
            let gaps = [
                0, 0, 0, 0, 0, 1, 49, 50, 150, 249, 1, 499, 1, 999, 1, 2000, 10_000, 0, 0, 0,
            ];
            for (i, ms) in gaps.into_iter().cycle().take(60).enumerate() {
                advance(Duration::from_millis(ms)).await;
                ex.submit(
                    &k,
                    &config,
                    Instant::now().into_std(),
                    Some(&window),
                    async { Stored },
                );
                tokio::task::yield_now().await;
                let (ok, denied) = (ex.count(Stored), ex.count(RateLimited));
                assert_eq!(ok + denied, i as u64 + 1);
                println!("BUDGET {twice_rate} {cap} {i} {ok} {denied}");
            }
            ex.shutdown().await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn global_capacity_recovers_and_unstarted_work_is_free() {
    let ex = Prefetch::default();
    ex.enable_with_limit(1.try_into().unwrap());
    let config = PrefetchConfig {
        calls_per_second: 0.5,
        ..Default::default()
    };
    let live = (Duration::from_secs(10), CancellationToken::new());
    let a = key("a", "1");
    let b = key("b", "1");
    let at = Instant::now().into_std();
    ex.submit(&a, &config, at, Some(&live), pending());
    ex.submit(&b, &config, at, Some(&live), pending());
    assert_eq!(ex.count(GlobalBusy), 1);
    tokio::task::yield_now().await;
    live.1.cancel();
    tokio::task::yield_now().await;
    let cancelled = (live.0, CancellationToken::new());
    let stop = cancelled.1.clone();
    ex.submit_if(&b, &config, at, Some(&cancelled), move || {
        stop.cancel();
        Some(async { Stored })
    });
    tokio::task::yield_now().await;
    let window = (live.0, CancellationToken::new());
    ex.submit_if(&b, &config, at, Some(&window), || {
        None::<std::future::Pending<_>>
    });
    tokio::task::yield_now().await;
    for k in [&b, &a] {
        ex.submit(k, &config, at, Some(&window), async { Stored });
        tokio::task::yield_now().await;
    }
    ex.shutdown().await;
    assert_eq!(ex.count(Skipped), 1);
    assert_eq!(ex.count(Stored), 1);
    assert_eq!(ex.count(Cancelled), 2);
    assert_eq!(ex.count(RateLimited), 1);
    assert!(ex
        .prometheus_text()
        .contains("baid_prefetch_starts_total 2\n"));
}

#[tokio::test(start_paused = true)]
async fn consecutive_failures_pause_only_the_affected_tenant() {
    let ex = Prefetch::default();
    ex.enable();
    let config = PrefetchConfig::default();
    let window = (Duration::from_secs(1), CancellationToken::new());
    let attempt = |tenant, state| {
        ex.submit(
            &key(tenant, "1"),
            &config,
            Instant::now().into_std(),
            Some(&window),
            async move { state },
        );
        tokio::task::yield_now()
    };
    for outcome in [Failed, Failed, Stored, Failed, Failed] {
        advance(Duration::from_millis(100)).await;
        attempt("a", outcome).await;
    }
    ex.submit(
        &key("a", "1"),
        &config,
        Instant::now().into_std(),
        Some(&window),
        pending(),
    );
    tokio::task::yield_now().await;
    advance(Duration::from_millis(851)).await;
    tokio::task::yield_now().await;
    assert_eq!(ex.count(Deadline), 1);
    attempt("a", Stored).await;
    attempt("b", Stored).await;
    advance(Duration::from_millis(29_999)).await;
    attempt("a", Stored).await;
    assert_eq!(ex.count(Paused), 2);
    assert_eq!(ex.count(Stored), 2);
    advance(Duration::from_millis(1)).await;
    attempt("a", Stored).await;
    assert_eq!(ex.count(Stored), 3);
    ex.shutdown().await;
}
