//! The Lean oracle checks the result mask and work saved over every four-slot batch.
//! A separate integration-test process isolates these process-wide counters.
#![allow(clippy::unwrap_used)]

use adapters::{batch_prometheus_text, S3Backend};
use baid_core::{Backend, BackendQuery, EntityId, Fact, Filters, TenantId};
use std::{sync::Arc, time::Duration};

fn counters() -> (u64, u64) {
    let text = batch_prometheus_text();
    let read = |key: &str| {
        text.lines()
            .find_map(|line| line.strip_prefix(key)?.parse().ok())
            .unwrap()
    };
    (
        read("baid_s3_lists_saved_total "),
        read("baid_s3_gets_saved_total "),
    )
}

#[tokio::test]
async fn batch_trace() {
    let raw = Arc::new(object_store::memory::InMemory::new());
    let b = S3Backend::with_store(raw.clone(), "trace", Duration::from_secs(5), 16);
    let t = TenantId::new("alpha").unwrap();
    let id = |s| EntityId::new(s).unwrap();
    let fact = Fact {
        text: "alpha".into(),
        entities: vec![id("x"), id("y")],
        labels: vec![],
        as_of: None,
        idempotency_key: None,
    };
    let ack = b.write(&t, &fact).await.unwrap();
    let choices = [
        BackendQuery::Entity { id: id("x") },
        BackendQuery::Neighbourhood {
            entity: id("y"),
            hops: 1,
            limit: 1,
        },
        BackendQuery::Search {
            text: "alpha".into(),
            filters: Filters::default(),
            limit: 1,
        },
        BackendQuery::Entity { id: id("missing") },
    ];
    println!();
    for code in 0_usize..256 {
        let qs: Vec<_> = (0..4)
            .map(|i| choices[(code >> (2 * i)) & 3].clone())
            .collect();
        let (l, g) = counters();
        let results = b.query_batch(&t, &qs).await.unwrap();
        assert_eq!(results.len(), 4);
        let mut mask = 0;
        for (i, result) in results.iter().enumerate() {
            if !result.items.is_empty() {
                assert_eq!(result.items.len(), 1);
                assert_eq!(result.items[0].id, ack.node);
                mask |= 1 << i;
            }
        }
        let (lists, gets) = counters();
        println!("BATCH {code} {mask} {} {}", lists - l, gets - g);
    }
    // Neither a later call nor another tenant may reuse a previous listing or GET.
    let other = TenantId::new("beta").unwrap();
    assert!(b
        .query_batch(&other, &choices)
        .await
        .unwrap()
        .iter()
        .all(|r| r.items.is_empty()));
    b.retract(&t, &ack.node).await.unwrap();
    assert!(b
        .query_batch(&t, &choices)
        .await
        .unwrap()
        .iter()
        .all(|r| r.items.is_empty()));

    // A one-row listing is not proof that the prefix has only one object.
    let older = b.write(&t, &fact).await.unwrap();
    let newer = b.write(&t, &fact).await.unwrap();
    let long = BackendQuery::Neighbourhood {
        entity: id("x"),
        hops: 1,
        limit: 4,
    };
    let pair = [choices[0].clone(), long.clone()];
    let r = b.query_batch(&t, &pair).await.unwrap();
    assert_eq!(r[0].items.len(), 1);
    assert_eq!(r[1].items.len(), 2);

    // Simulate a stale marker. A missing GET must not shift the next result.
    use object_store::ObjectStoreExt;
    raw.delete(&object_store::path::Path::from(format!(
        "trace/alpha/items/{}.json",
        newer.node
    )))
    .await
    .unwrap();
    let (lists, gets) = counters();
    let r = b.query_batch(&t, &[long.clone(), long]).await.unwrap();
    assert_eq!(r[0].items.len(), 1);
    assert_eq!(r[0].items[0].id, older.node);
    assert_eq!(r[0], r[1]);
    assert_eq!(counters(), (lists + 1, gets + 2));
}

#[tokio::test]
async fn cached_s3_payload_keeps_the_scan_order_and_label_fallback() {
    let b = S3Backend::with_store(
        Arc::new(object_store::memory::InMemory::new()),
        "reuse",
        Duration::from_secs(5),
        16,
    );
    let t = TenantId::new("t").unwrap();
    let e = EntityId::new("a").unwrap();
    for text in ["alpha", "alpha beta"] {
        b.write(
            &t,
            &Fact {
                text: text.into(),
                entities: vec![e.clone()],
                labels: vec![],
                as_of: None,
                idempotency_key: None,
            },
        )
        .await
        .unwrap();
    }
    let n = b
        .query_batch(
            &t,
            &[BackendQuery::Neighbourhood {
                entity: e.clone(),
                hops: 1,
                limit: 1,
            }],
        )
        .await
        .unwrap();
    let cached = [baid_core::Neighbourhood {
        entity: &e,
        items: &n[0].items,
        under_limit: false,
    }];
    let mut q = BackendQuery::Search {
        text: "alpha beta".into(),
        filters: Filters {
            entity_ids: vec![e.clone()],
            ..Default::default()
        },
        limit: 10,
    };
    let direct = b.query_batch(&t, std::slice::from_ref(&q)).await.unwrap();
    let got = b.search_cached(&t, &q, &cached).await.unwrap().unwrap();
    assert_eq!(got, direct[0]);
    assert_eq!(got.items.len(), 2);
    assert!(got
        .items
        .iter()
        .any(|i| Arc::ptr_eq(&i.text, &n[0].items[0].text)));
    if let BackendQuery::Search { filters, .. } = &mut q {
        filters.labels.push("external".into());
    }
    assert!(b.search_cached(&t, &q, &cached).await.unwrap().is_none());
}
