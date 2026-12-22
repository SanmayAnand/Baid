//! The Bolt adapter against a real Neo4j.
//!
//! Skipped unless `BAID_TEST_NEO4J_URL` is set. With the local stack running (`just up`):
//!
//! ```text
//! just test-live
//! ```
//!
//! Each test uses a fresh tenant and deletes its nodes afterwards.

#![allow(clippy::unwrap_used)] // test file

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use adapters::{BoltBackend, BoltConfig};
use baid_core::{
    Backend, BackendError, BackendQuery, BackendResult, EntityId, Fact, Filters, Health, TenantId,
};
use time::macros::datetime;

struct Live {
    backend: BoltBackend,
    raw: neo4rs::Graph,
    tenant: TenantId,
}

fn env() -> Option<(String, String)> {
    let url = std::env::var("BAID_TEST_NEO4J_URL").ok()?;
    let pw =
        std::env::var("BAID_TEST_NEO4J_PASSWORD").unwrap_or_else(|_| "baid-dev-password".into());
    Some((url, pw))
}

async fn live() -> Option<Live> {
    let Some((url, pw)) = env() else {
        eprintln!("skipped: set BAID_TEST_NEO4J_URL (see `just test-live`)");
        return None;
    };
    static N: AtomicU32 = AtomicU32::new(0);
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let tenant = TenantId::new(format!("t{stamp}-{}", N.fetch_add(1, Ordering::SeqCst))).unwrap();
    let backend = BoltBackend::connect(BoltConfig {
        user: None,
        password: Some(pw.clone()),
        max_connections: 4,
        call_timeout: std::time::Duration::from_secs(5),
        ..BoltConfig::new(url.clone())
    })
    .await
    .unwrap();
    let raw = neo4rs::Graph::new(url, "neo4j", pw).await.unwrap();
    Some(Live {
        backend,
        raw,
        tenant,
    })
}

impl Live {
    async fn cleanup(self) {
        self.raw
            .run(
                neo4rs::query("MATCH (n) WHERE (n:BaidMemory OR n:BaidEntity) AND n.tenant = $t DETACH DELETE n")
                    .param("t", self.tenant.as_str()),
            )
            .await
            .unwrap();
    }

    async fn write(&self, text: &str, entities: &[&str]) -> String {
        self.write_full(text, entities, &[], None, None).await
    }

    async fn write_full(
        &self,
        text: &str,
        entities: &[&str],
        labels: &[&str],
        as_of: Option<time::OffsetDateTime>,
        key: Option<&str>,
    ) -> String {
        let ack = self
            .backend
            .write(
                &self.tenant,
                &Fact {
                    text: text.into(),
                    entities: entities.iter().map(|e| EntityId::new(e).unwrap()).collect(),
                    labels: labels.iter().map(|l| l.to_string()).collect(),
                    as_of,
                    idempotency_key: key.map(String::from),
                },
            )
            .await
            .unwrap();
        ack.node.to_string()
    }

    async fn one(&self, tenant: &TenantId, q: BackendQuery) -> BackendResult {
        let mut r = self.backend.query_batch(tenant, &[q]).await.unwrap();
        assert_eq!(r.len(), 1);
        r.pop().unwrap()
    }
}

fn search(text: &str, filters: Filters) -> BackendQuery {
    BackendQuery::Search {
        text: text.into(),
        filters,
        limit: 20,
    }
}

fn texts(r: &BackendResult) -> Vec<String> {
    r.items.iter().map(|i| i.text.to_string()).collect()
}

fn ent(s: &str) -> EntityId {
    EntityId::new(s).unwrap()
}

#[tokio::test]
async fn write_then_search() {
    let Some(l) = live().await else { return };
    let when = datetime!(2026-11-01 09:30 UTC);
    l.write_full(
        "Acme renews on 1 March",
        &["acme", "contract-7"],
        &["contract"],
        Some(when),
        None,
    )
    .await;
    let r = l
        .one(
            &l.tenant,
            search("When does Acme renew?", Filters::default()),
        )
        .await;
    assert_eq!(texts(&r), ["Acme renews on 1 March"]);
    let item = &r.items[0];
    assert!(item.score > 0.0);
    let mut ents: Vec<&str> = item.entities.iter().map(EntityId::as_str).collect();
    ents.sort();
    assert_eq!(ents, ["acme", "contract-7"]);
    assert_eq!(item.as_of, Some(when));
    assert_eq!(item.source.as_str(), "bolt");
    l.cleanup().await;
}

#[tokio::test]
async fn tenants_never_see_each_other() {
    let Some(a) = live().await else { return };
    let Some(b) = live().await else { return };
    a.write("acme secret pricing", &["acme"]).await;
    let s = b
        .one(&b.tenant, search("acme secret pricing", Filters::default()))
        .await;
    assert!(s.items.is_empty(), "search leaked across tenants");
    let n = b
        .one(
            &b.tenant,
            BackendQuery::Neighbourhood {
                entity: ent("acme"),
                hops: 2,
                limit: 20,
            },
        )
        .await;
    assert!(n.items.is_empty(), "neighbourhood leaked across tenants");
    a.cleanup().await;
    b.cleanup().await;
}

#[tokio::test]
async fn filters_narrow_the_search() {
    let Some(l) = live().await else { return };
    l.write_full(
        "renewal for acme",
        &["acme"],
        &["contract"],
        Some(datetime!(2026-01-01 0:00 UTC)),
        None,
    )
    .await;
    l.write_full(
        "renewal for globex",
        &["globex"],
        &["note"],
        Some(datetime!(2026-10-01 0:00 UTC)),
        None,
    )
    .await;
    let by_entity = Filters {
        entity_ids: vec![ent("globex")],
        ..Filters::default()
    };
    assert_eq!(
        texts(&l.one(&l.tenant, search("renewal", by_entity)).await),
        ["renewal for globex"]
    );
    let by_label = Filters {
        labels: vec!["contract".into()],
        ..Filters::default()
    };
    assert_eq!(
        texts(&l.one(&l.tenant, search("renewal", by_label)).await),
        ["renewal for acme"]
    );
    let by_time = Filters {
        since: Some(datetime!(2026-06-01 0:00 UTC)),
        ..Filters::default()
    };
    assert_eq!(
        texts(&l.one(&l.tenant, search("renewal", by_time)).await),
        ["renewal for globex"]
    );
    l.cleanup().await;
}

#[tokio::test]
async fn neighbourhoods_and_entities() {
    let Some(l) = live().await else { return };
    l.write("acme bought the gold plan", &["acme", "gold-plan"])
        .await;
    l.write("the gold plan includes support", &["gold-plan", "support"])
        .await;
    l.write("unrelated note", &["other"]).await;

    let hop1 = l
        .one(
            &l.tenant,
            BackendQuery::Neighbourhood {
                entity: ent("acme"),
                hops: 1,
                limit: 20,
            },
        )
        .await;
    assert_eq!(texts(&hop1), ["acme bought the gold plan"]);

    let hop2 = l
        .one(
            &l.tenant,
            BackendQuery::Neighbourhood {
                entity: ent("acme"),
                hops: 2,
                limit: 20,
            },
        )
        .await;
    assert_eq!(
        texts(&hop2),
        [
            "acme bought the gold plan",
            "the gold plan includes support"
        ]
    );
    assert!(
        hop2.items[0].score > hop2.items[1].score,
        "direct mentions rank first"
    );

    l.write("acme renewed", &["acme"]).await;
    let e = l
        .one(&l.tenant, BackendQuery::Entity { id: ent("acme") })
        .await;
    assert_eq!(texts(&e), ["acme renewed"], "most recent mention");
    l.cleanup().await;
}

#[tokio::test]
async fn idempotent_writes_store_once() {
    let Some(l) = live().await else { return };
    let a = l
        .write_full("acme signed", &["acme"], &[], None, Some("req-1"))
        .await;
    let b = l
        .write_full("acme signed", &["acme"], &[], None, Some("req-1"))
        .await;
    assert_eq!(a, b);
    let r = l
        .one(&l.tenant, search("acme signed", Filters::default()))
        .await;
    assert_eq!(r.items.len(), 1);
    l.cleanup().await;
}

#[tokio::test]
async fn hostile_query_text_is_just_words() {
    let Some(l) = live().await else { return };
    l.write("plain fact about acme", &["acme"]).await;
    for q in [
        r#"a AND b* name:x "q" (x)~2 \ OR"#,
        "*",
        "?!",
        "acme) OR (*",
        "acme\" OR \"x",
    ] {
        let r = l
            .backend
            .query_batch(&l.tenant, &[search(q, Filters::default())])
            .await;
        assert!(r.is_ok(), "{q:?} -> {r:?}");
    }
    l.cleanup().await;
}

#[tokio::test]
async fn health_and_unreachable_servers() {
    let Some(l) = live().await else { return };
    assert_eq!(l.backend.health().await, Health::Up);
    let dead = BoltBackend::connect(BoltConfig {
        user: None,
        password: Some("x".into()),
        max_connections: 1,
        call_timeout: std::time::Duration::from_secs(5),
        ..BoltConfig::new("bolt://127.0.0.1:1")
    })
    .await
    .unwrap();
    // Each call must fail on its own, well inside the 5 s call timeout: the driver's 60 s
    // retry loop must not be in the way (Resilient does the retrying). A refused localhost
    // connection takes about 2 s on Windows (SYN retries), so the bound is per call.
    let per_call = std::time::Duration::from_secs(3);
    let started = std::time::Instant::now();
    assert!(matches!(dead.health().await, Health::Down { .. }));
    assert!(
        started.elapsed() < per_call,
        "health took {:?}",
        started.elapsed()
    );
    let started = std::time::Instant::now();
    let err = dead
        .query_batch(&l.tenant, &[search("x", Filters::default())])
        .await
        .unwrap_err();
    assert!(err.is_retryable(), "{err:?}");
    assert!(matches!(err, BackendError::Unavailable(_)), "{err:?}");
    assert!(
        started.elapsed() < per_call,
        "query took {:?}",
        started.elapsed()
    );
    l.cleanup().await;
}

#[tokio::test]
async fn wrong_password_is_rejected_not_retried() {
    let Some((url, _)) = env() else { return };
    let b = BoltBackend::connect(BoltConfig {
        user: None,
        password: Some("definitely-wrong".into()),
        max_connections: 1,
        call_timeout: std::time::Duration::from_secs(5),
        ..BoltConfig::new(url)
    })
    .await
    .unwrap();
    let started = std::time::Instant::now();
    let err = b
        .query_batch(
            &TenantId::new("x").unwrap(),
            &[search("x", Filters::default())],
        )
        .await
        .unwrap_err();
    assert!(
        !err.is_retryable(),
        "auth failures must not be retried: {err:?}"
    );
    assert!(err.to_string().contains("authentication"), "{err}");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
}

fn fact(text: &str, entities: &[&str]) -> Fact {
    Fact {
        text: text.into(),
        entities: entities.iter().map(|e| ent(e)).collect(),
        labels: vec![],
        as_of: None,
        idempotency_key: None,
    }
}

/// G29 D: a deadlock reported while rows stream (neo4rs 0.8 wraps it in
/// `UnexpectedMessage`) is retried like any transient error, even for a write without an
/// idempotency key, and the connection it failed on is in step afterwards.
///
/// Each round holds both entities' locks in another transaction, starts two writes that
/// mention them in opposite orders (each blocks on its first entity), then releases them:
/// each write takes its first lock and waits for the other's, and Neo4j aborts one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn midstream_deadlocks_are_retried_and_leave_connections_clean() {
    let Some(l) = live().await else { return };
    let (url, pw) = env().unwrap();
    // Two connections, so the one a deadlock failed on is reused right away.
    let b = std::sync::Arc::new(
        BoltBackend::connect(BoltConfig {
            password: Some(pw),
            max_connections: 2,
            call_timeout: std::time::Duration::from_secs(20),
            ..BoltConfig::new(url)
        })
        .await
        .unwrap(),
    );
    let t = l.tenant.clone();
    b.write(&t, &fact("warm up", &["dl-a", "dl-b"]))
        .await
        .unwrap();

    let mut deadlocked_rounds = 0;
    for round in 0..5 {
        let before = b.stats().transient_retries;
        let mut hold = l.raw.start_txn().await.unwrap();
        hold.run(
            neo4rs::query(
                "MATCH (e:BaidEntity {tenant: $t}) WHERE e.id IN ['dl-a', 'dl-b'] SET e.held = timestamp()",
            )
            .param("t", t.as_str()),
        )
        .await
        .unwrap();
        let spawn_write = |text: String, order: [&'static str; 2]| {
            let (b, t) = (b.clone(), t.clone());
            // spawn-ok: test task, joined below
            tokio::spawn(async move { b.write(&t, &fact(&text, &order)).await })
        };
        let w1 = spawn_write(format!("round {round} ab"), ["dl-a", "dl-b"]);
        let w2 = spawn_write(format!("round {round} ba"), ["dl-b", "dl-a"]);
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        hold.rollback().await.unwrap();
        for w in [w1, w2] {
            let r = w.await.unwrap();
            assert!(r.is_ok(), "round {round}: {r:?}");
        }
        if b.stats().transient_retries > before {
            deadlocked_rounds += 1;
        }
    }
    assert!(
        deadlocked_rounds >= 3,
        "only {deadlocked_rounds} of 5 rounds deadlocked: {:?}",
        b.stats()
    );
    // Every write is there exactly once.
    let r = l
        .backend
        .query_batch(
            &t,
            &[BackendQuery::Neighbourhood {
                entity: ent("dl-a"),
                hops: 1,
                limit: 100,
            }],
        )
        .await
        .unwrap();
    assert_eq!(r[0].items.len(), 11, "{:?}", texts(&r[0]));

    // The connections are in step: every answer belongs to its own request.
    for i in 0..40 {
        let e = format!("check-{i}");
        let ack = b
            .write(&t, &fact(&format!("check {i}"), &[&e]))
            .await
            .unwrap();
        let r = b
            .query_batch(&t, &[BackendQuery::Entity { id: ent(&e) }])
            .await
            .unwrap();
        assert_eq!(r[0].items.len(), 1, "{i}");
        assert_eq!(r[0].items[0].id, ack.node, "{i}");
        assert_eq!(&*r[0].items[0].text, format!("check {i}"));
    }
    let s = b.stats();
    assert_eq!(
        (s.desyncs, s.foreign_rows, s.pool_resets),
        (0, 0, 0),
        "{s:?}"
    );
    eprintln!("deadlocked rounds: {deadlocked_rounds} of 5; {s:?}");
    l.cleanup().await;
}

/// G29: the adapter reads Neo4j's `db.transaction.timeout` on first use. The stack must set
/// it (`deploy/docker-compose.yml`): neo4rs 0.8 cannot bound a transaction itself, and the
/// server's default is unlimited.
#[tokio::test]
async fn the_server_bounds_transactions() {
    let Some(l) = live().await else { return };
    assert_eq!(l.backend.server_tx_timeout(), None, "read on first use");
    l.write("bounded", &["x"]).await;
    let t = l.backend.server_tx_timeout();
    assert!(
        matches!(t, Some(Some(d)) if d > std::time::Duration::ZERO && d <= BoltConfig::new("bolt://x").detached_limit),
        "db.transaction.timeout must be set, at most the adapter's detached_limit: {t:?}"
    );
    l.cleanup().await;
}

#[tokio::test]
async fn cached_payloads_preserve_lucene_selection_and_order() {
    let Some(l) = live().await else { return };
    let a = ent("a");
    let b = ent("b");
    l.write("orchard almond", &["a"]).await;
    l.write("orchard", &["b"]).await;
    l.write("melon", &["a"]).await;
    let n = l
        .one(
            &l.tenant,
            BackendQuery::Neighbourhood {
                entity: a.clone(),
                hops: 1,
                limit: 40,
            },
        )
        .await;
    let hints = [baid_core::Neighbourhood {
        entity: &a,
        items: &n.items,
        under_limit: true,
    }];
    for labels in [vec![], vec!["absent".to_owned()]] {
        let q = search(
            "orchard almond",
            Filters {
                entity_ids: vec![a.clone(), b.clone()],
                labels: labels.clone(),
                ..Default::default()
            },
        );
        let direct = l.one(&l.tenant, q.clone()).await;
        let cached = l
            .backend
            .search_cached(&l.tenant, &q, &hints)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cached, direct);
        let reused = cached
            .items
            .iter()
            .filter(|i| {
                n.items
                    .iter()
                    .any(|j| std::sync::Arc::ptr_eq(&i.text, &j.text))
            })
            .count();
        assert_eq!(reused, usize::from(labels.is_empty()));
        assert_eq!(cached.items.len(), if labels.is_empty() { 2 } else { 0 });
    }
    l.cleanup().await;
}
