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
