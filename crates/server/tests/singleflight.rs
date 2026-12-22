//! Concurrent misses share one backend call, and sharing never weakens the guarantees: a
//! follower that joined a load started before a write still sees that write.

#![allow(clippy::unwrap_used)] // test file

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use adapters::Registry;
use async_trait::async_trait;
use baid_core::{
    AdapterId, Backend, BackendError, BackendQuery, BackendResult, Capabilities, Config, EntityId,
    Fact, Filters, Health, MemoryBackend, RecallRequest, SessionId, TenantId, TokenBudget,
    WriteAck,
};
use cache::{RamStore, SystemClock, TierConfig};
use pack::TruncatingPacker;
use server::auth::Tenant;
use server::engine::Engine;
use session::Sessions;
use tokio::sync::Notify;

/// A memory backend whose queries read their data at once, then wait at a gate (while it is
/// closed) before replying. Writes are not gated.
struct Gated {
    inner: MemoryBackend,
    supports_neighbours: bool,
    fail_neighbours: bool,
    closed: std::sync::atomic::AtomicBool,
    gate: Notify,
    waiting: AtomicUsize,
    query_calls: AtomicUsize,
}

impl Gated {
    fn new() -> Arc<Self> {
        Arc::new(Gated {
            inner: MemoryBackend::new(),
            supports_neighbours: true,
            fail_neighbours: false,
            closed: std::sync::atomic::AtomicBool::new(true),
            gate: Notify::new(),
            waiting: AtomicUsize::new(0),
            query_calls: AtomicUsize::new(0),
        })
    }
    fn open(&self) {
        self.closed.store(false, Ordering::SeqCst);
        self.gate.notify_waiters();
    }
    async fn wait_for_waiters(&self, n: usize) {
        for _ in 0..1_000 {
            if self.waiting.load(Ordering::SeqCst) >= n {
                return;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        panic!("expected {n} queries waiting at the gate");
    }
}

#[async_trait]
impl Backend for Gated {
    fn id(&self) -> AdapterId {
        self.inner.id()
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            neighbourhood: self.supports_neighbours,
            ..self.inner.capabilities()
        }
    }
    async fn query_batch(
        &self,
        t: &TenantId,
        qs: &[BackendQuery],
    ) -> Result<Vec<BackendResult>, BackendError> {
        self.query_calls.fetch_add(1, Ordering::SeqCst);
        // Read now, answer later: like a real slow backend, the data is as of the moment
        // the query ran, not the moment the reply arrives.
        let answer = self.inner.query_batch(t, qs).await;
        if self.closed.load(Ordering::SeqCst) {
            self.waiting.fetch_add(1, Ordering::SeqCst);
            let opened = self.gate.notified();
            if self.closed.load(Ordering::SeqCst) {
                opened.await;
            }
            self.waiting.fetch_sub(1, Ordering::SeqCst);
        }
        if self.fail_neighbours && matches!(qs, [BackendQuery::Neighbourhood { .. }]) {
            return Err(BackendError::Unavailable("neighbourhood down".into()));
        }
        answer
    }
    async fn write(&self, t: &TenantId, f: &Fact) -> Result<WriteAck, BackendError> {
        self.inner.write(t, f).await
    }
    async fn health(&self) -> Health {
        Health::Up
    }
}

fn tenant() -> Tenant {
    let config: Config = toml::from_str(
        "[[tenants]]\nid = \"acme\"\napi_key_env = \"K\"\nadapter = \"memory\"\nadapter_url = \"memory://\"\nbackend_timeout = \"10s\"\n",
    )
    .unwrap();
    Tenant {
        id: config.tenants[0].id.clone(),
        config: Arc::new(config.tenants[0].clone()),
    }
}

fn engine(backend: Arc<Gated>) -> Arc<Engine> {
    engine_and_store(backend).0
}

fn engine_and_store(backend: Arc<dyn Backend>) -> (Arc<Engine>, Arc<RamStore>) {
    let t = TenantId::new("acme").unwrap();
    let store = Arc::new(RamStore::new(Arc::new(SystemClock)));
    store.add_tenant(t.clone(), TierConfig::with_capacity(16 << 20));
    let mut reg = Registry::new();
    reg.insert(t, backend);
    let engine = Arc::new(Engine::new(
        store.clone(),
        reg,
        Arc::new(TruncatingPacker),
        Arc::new(Sessions::new()),
    ));
    (engine, store)
}

fn req(session: &str, query: &str) -> RecallRequest {
    RecallRequest {
        session: SessionId::new(session).unwrap(),
        query: query.into(),
        budget: TokenBudget::default(),
        filters: Filters::default(),
        max_staleness: None,
    }
}

fn fact(text: &str, entity: &str) -> Fact {
    Fact {
        text: text.into(),
        entities: vec![EntityId::new(entity).unwrap()],
        labels: vec![],
        as_of: None,
        idempotency_key: None,
    }
}

async fn texts(e: &Engine, session: &str, query: &str) -> Vec<String> {
    let r = e.recall(&tenant(), req(session, query)).await.unwrap();
    r.packed.items.iter().map(|i| i.text.to_string()).collect()
}

#[tokio::test]
async fn concurrent_misses_share_one_backend_call() {
    let b = Gated::new();
    let acme = TenantId::new("acme").unwrap();
    b.inner.seed(&acme, "acme renews in March", &["acme"]);
    let e = engine(b.clone());

    let recalls: Vec<_> = (0..20)
        .map(|i| {
            let e = e.clone();
            async move { texts(&e, &format!("s{i}"), "acme renewal").await }
        })
        .collect();
    let release = async {
        b.wait_for_waiters(1).await;
        // Let every other recall reach the flight before opening.
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        assert_eq!(e.loads_in_flight(), 1);
        b.open();
    };
    let (results, ()) = tokio::join!(futures::future::join_all(recalls), release);
    for r in results {
        assert_eq!(r, ["acme renews in March"]);
    }
    assert_eq!(
        b.query_calls.load(Ordering::SeqCst),
        1,
        "one backend call for 20 misses"
    );
    assert_eq!(e.loads_in_flight(), 0);
}

/// Session W writes while a load it then joins is in flight. Read-your-writes must hold.
#[tokio::test]
async fn a_follower_still_sees_its_own_write() {
    let b = Gated::new();
    let e = engine(b.clone());
    let t = tenant();
    let w = SessionId::new("writer").unwrap();

    let leader = {
        let e = e.clone();
        async move { texts(&e, "leader", "renewal dates").await }
    };
    let writer = async {
        b.wait_for_waiters(1).await; // the leader's load is in flight, pre-write
        e.remember(&t, &w, fact("renewal dates: acme in May", "acme"))
            .await
            .unwrap();
        let joined = {
            let e = e.clone();
            async move { texts(&e, "writer", "renewal dates").await }
        };
        let open_later = async {
            for _ in 0..50 {
                tokio::task::yield_now().await;
            }
            b.open();
        };
        let (got, ()) = tokio::join!(joined, open_later);
        got
    };
    let (_leader_saw, writer_saw) = tokio::join!(leader, writer);
    assert_eq!(writer_saw, ["renewal dates: acme in May"]);
    assert_eq!(
        b.query_calls.load(Ordering::SeqCst),
        2,
        "the follower had to load again"
    );
}

/// A third session joins a load that started before another session's write to an entity
/// the results mention. It must not be served the changed data.
#[tokio::test]
async fn a_follower_never_gets_data_a_write_changed() {
    let b = Gated::new();
    let acme = TenantId::new("acme").unwrap();
    b.inner.seed(&acme, "acme plan is gold", &["acme"]);
    let e = engine(b.clone());
    let t = tenant();

    let leader = {
        let e = e.clone();
        async move { texts(&e, "leader", "acme plan").await }
    };
    let rest = async {
        b.wait_for_waiters(1).await;
        e.remember(
            &t,
            &SessionId::new("writer").unwrap(),
            fact("acme plan is platinum", "acme"),
        )
        .await
        .unwrap();
        let reader = {
            let e = e.clone();
            async move { texts(&e, "reader", "acme plan").await }
        };
        let open_later = async {
            for _ in 0..50 {
                tokio::task::yield_now().await;
            }
            b.open();
        };
        let (got, ()) = tokio::join!(reader, open_later);
        got
    };
    let (_leader_saw, reader_saw) = tokio::join!(leader, rest);
    assert!(
        reader_saw.contains(&"acme plan is platinum".to_string()),
        "reader joined after the write was acknowledged: {reader_saw:?}"
    );
}

/// Interleave the backend read and its reply with the wrapper's reserve, apply and end.
/// The gate fixes which revision the reader got, independently of the ledger's verdict.
#[tokio::test(start_paused = true)]
async fn reservation_read_schedules() {
    use baid_core::GuardMode::{Protect, Shadow};
    use session::Ending::{Confirmed, Expired, Released};

    // Single-threaded libtest prints its test name without a newline before the first row.
    println!();
    let mut failures = Vec::new();
    for end in [Released, Expired, Confirmed] {
        for mode in [Protect, Shadow] {
            for bypass in [false, true] {
                for asked in [false, true] {
                    for read in 0..=3 {
                        for reply in read..=3 {
                            let (saw_new, verdict) =
                                schedule(read, reply, end, mode, bypass, asked).await;
                            let row = format!(
                                "{read} {reply} {end:?} {mode:?} {bypass} {asked} {saw_new} {verdict}"
                            );
                            println!("VIEW {row}");
                            // Even if the write landed, it was unsafe to assume that until
                            // the reservation ended. A fresh read after the end must pass.
                            let expected = match (read == 3, mode) {
                                (true, _) => "pass",
                                (false, Protect) => "refuse",
                                _ => "warn",
                            };
                            if saw_new != (read >= 2) || verdict != expected {
                                failures.push(row);
                            }
                        }
                    }
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "incorrect read histories: {failures:#?}"
    );
}

async fn schedule(
    read: u8,
    reply: u8,
    end: session::Ending,
    mode: baid_core::GuardMode,
    bypass: bool,
    asked: bool,
) -> (bool, &'static str) {
    use server::http::error::ApiError;
    use session::{Ending, WriteState};

    let mut t = tenant();
    let config = Arc::make_mut(&mut t.config);
    config.guard = mode;
    config.reservation_ttl = baid_core::HumanDuration::secs(1);
    let b = Gated::new();
    let e = engine(b.clone());
    let writer = SessionId::new("writer").unwrap();
    let reader = SessionId::new("reader").unwrap();
    let ticket = EntityId::new("ticket").unwrap();
    let policy = EntityId::new("policy").unwrap();
    if bypass {
        assert!(e.fail_open().enter_bypass(&t.id));
    }
    // A tenant-wide cap would wrongly reject the fully visible policy write.
    e.ledger_check(&t, &writer, &[EntityId::new("other").unwrap()], &[], true)
        .unwrap()
        .reservation
        .unwrap();
    b.inner.seed(&t.id, "plan policy", &["policy"]);
    e.ledger_written(&t, &writer, std::slice::from_ref(&policy), &[], None)
        .await
        .unwrap();
    let mut request = req("reader", "plan");
    if asked {
        // Negative lookup: ticket is in the request but absent from the old result.
        request.filters.entity_ids = vec![ticket.clone(), policy.clone()];
    } else {
        // Only the result tells us that this query depends on ticket.
        b.inner.seed(&t.id, "plan old", &["ticket"]);
    }
    let target = std::slice::from_ref(&ticket);
    let mut recall = std::pin::pin!(e.recall(&t, request));
    let mut reservation = None;
    let mut saw_new = None;
    for step in 0..=3 {
        if step == read {
            tokio::select! {
                result = &mut recall => panic!("reply escaped the gate: {result:?}"),
                () = b.wait_for_waiters(1) => {}
            }
        }
        if step == reply {
            b.open();
            let answer = (&mut recall).await.unwrap();
            saw_new = Some(
                answer
                    .packed
                    .items
                    .iter()
                    .any(|i| i.text.as_ref() == "plan new"),
            );
        }
        match step {
            0 => {
                reservation = e
                    .ledger_check(&t, &writer, target, &[], true)
                    .unwrap()
                    .reservation
            }
            1 => {
                b.inner.seed(&t.id, "plan new", &["ticket"]);
            }
            2 => {
                let id = &reservation.as_ref().unwrap().id;
                match end {
                    Ending::Released => e.ledger_release(&t, &writer, id),
                    Ending::Expired => tokio::time::advance(Duration::from_secs(1)).await,
                    Ending::Confirmed => e
                        .ledger_written(&t, &writer, target, &[], Some(id))
                        .await
                        .unwrap(),
                }
            }
            _ => {}
        }
    }
    let unrelated = e.ledger_check(&t, &reader, &[policy], &[], false).unwrap();
    assert!(unrelated.stale_writes.is_empty() && unrelated.unchecked.is_empty());
    let write = e.remember(&t, &reader, fact("plan edit", "ticket")).await;
    let (verdict, findings) = match write {
        Err(ApiError::StaleWrite { writes, .. }) => ("refuse", writes),
        Ok(r) if r.stale_writes.is_empty() => ("pass", Vec::new()),
        Ok(r) => ("warn", r.stale_writes),
        Err(err) => panic!("unexpected write error: {err:?}"),
    };
    if verdict != "pass" {
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].entity, ticket);
        assert_eq!(findings[0].by, writer);
        assert_eq!(
            findings[0].state,
            if end == Ending::Confirmed {
                WriteState::Confirmed
            } else {
                WriteState::Assumed
            }
        );
    }
    (saw_new.unwrap(), verdict)
}

/// Delay the *second* answer by two seconds. The first think-time sample must exclude
/// that delay, then the cache hits must smooth only the gaps between calls.
#[tokio::test(start_paused = true)]
async fn session_window_trace() {
    use baid_core::{CacheOutcome, Key};
    use tokio::time::advance;

    // Single-threaded libtest prints its test name without a newline before the first row.
    println!();
    let b = Gated::new();
    let e = engine(b.clone());
    let mut t = tenant();
    let mut r = req("reader", "renewal");
    let account = EntityId::new("account").unwrap();
    let mut f = fact("renewal", "invoice");
    f.entities.push(account.clone());
    b.write(&t.id, &f).await.unwrap();
    r.filters.entity_ids = vec![account.clone(), account.clone()];
    let key = Key::derive(&t.id, &b.id(), &r.backend_query());
    b.open();
    let snapshot = || e.sessions().prediction_view(&t.id, &r.session, b.id());
    let mut previous = None;
    for i in 0_u64..24 {
        advance(Duration::from_millis((i * 137) % 901)).await;
        let mut request = r.clone();
        let answer = if i == 1 {
            b.closed.store(true, Ordering::SeqCst);
            request.max_staleness = Some(Duration::ZERO);
            let (result, ()) = tokio::join!(e.recall(&t, request), async {
                b.wait_for_waiters(1).await;
                assert!(snapshot().is_none());
                advance(Duration::from_secs(2)).await;
                b.open();
            });
            result
        } else {
            e.recall(&t, request).await
        }
        .unwrap();
        let (view, token) = snapshot().unwrap();
        if let Some(old) = previous.replace(token) {
            assert!(old.is_cancelled());
        }
        let last = view.last().unwrap();
        assert_eq!(last.key, key);
        assert_eq!(last.outcome, answer.outcome);
        assert_eq!(
            last.outcome,
            if i < 2 {
                CacheOutcome::Miss
            } else {
                CacheOutcome::Hit
            }
        );
        assert_eq!(
            view.entities,
            [account.clone(), EntityId::new("invoice").unwrap()]
        );
        assert_eq!(last.entities.as_slice(), view.entities);
        assert_eq!(view.recent.len(), (i as usize + 1).min(16));
        assert!(view.recent.windows(2).all(|pair| pair[0].at < pair[1].at));
        assert_eq!(
            view.recent[0].outcome,
            if i < 17 {
                CacheOutcome::Miss
            } else {
                CacheOutcome::Hit
            }
        );
        if i == 1 {
            assert_eq!(view.think_time, Some(Duration::from_millis(137)));
        }
        let ns = view
            .think_time
            .map_or_else(|| "-".into(), |d| d.as_nanos().to_string());
        println!("WINDOW {i} {} {ns} {:?}", view.recent.len(), last.outcome);
    }
    Arc::make_mut(&mut t.config).prefetch.enabled = false;
    e.recall(&t, r.clone()).await.unwrap();
    assert!(previous.unwrap().is_cancelled());
    assert!(snapshot().is_none());
}

#[tokio::test]
async fn neighbours_are_proposals_only() {
    for supported in [true, false] {
        let mut b = Gated::new();
        Arc::get_mut(&mut b).unwrap().supports_neighbours = supported;
        b.open();
        let e = engine(b.clone());
        let mut t = tenant();
        b.inner.seed(
            &t.id,
            "Acme renewal",
            &["project:sky", "account:acme", "team:ops"],
        );
        let mut r = req("s", "Acme renewal");
        r.filters
            .entity_ids
            .push(EntityId::new("account:acme").unwrap());
        Arc::make_mut(&mut t.config).prefetch.k = 2;
        let first = e.recall(&t, r.clone()).await.unwrap();
        let (view, _) = e
            .sessions()
            .prediction_view(&t.id, &r.session, b.id())
            .unwrap();
        assert_eq!(
            view.last().unwrap().class,
            predict::classify(
                "Beta renewal",
                [&EntityId::new("account:beta").unwrap()].into_iter()
            )
        );
        assert_eq!(first.predictions.len(), if supported { 2 } else { 0 });
        if supported {
            assert_eq!(first.predictions[0].query.entities(), r.filters.entity_ids);
            assert_eq!(
                first.predictions[1].query.entities()[0].as_str(),
                "project:sky"
            );
        }
        Arc::make_mut(&mut t.config).prefetch.min_confidence = 1.0;
        let hit = e.recall(&t, r.clone()).await.unwrap();
        assert_eq!(hit.predictions.len(), usize::from(supported));
        assert_eq!(hit.packed, first.packed);
        Arc::make_mut(&mut t.config).prefetch.enabled = false;
        assert!(e.recall(&t, r).await.unwrap().predictions.is_empty());
        assert_eq!(b.query_calls.load(Ordering::SeqCst), 1);
    }
}

/// A real neighbourhood load reads both items while demand only sees the first.
#[tokio::test(start_paused = true)]
async fn speculative_reads_are_isolated_from_demand() {
    use baid_core::{CacheOutcome, CacheStore, Priority};
    use exec::TaskState::*;
    use tokio::time::advance;

    for event in [
        "store", "next", "end", "expire", "deadline", "write", "failure", "bypass", "shutdown",
    ] {
        let mut b = Gated::new();
        Arc::get_mut(&mut b).unwrap().fail_neighbours = event == "failure";
        let (e, store) = engine_and_store(b.clone());
        let mut t = tenant();
        Arc::make_mut(&mut t.config).prefetch.k = 1;
        b.inner.seed(&t.id, "renewal", &["account"]);
        b.inner.seed(&t.id, "billing", &["account", "invoice"]);
        b.open();
        e.prefetch().enable();
        let r = req("reader", "renewal");
        let first = e.recall(&t, r.clone()).await.unwrap();
        assert_eq!(first.packed.items.len(), 1);
        assert_eq!(e.prefetch().count(NoWindow), 1);

        advance(Duration::from_millis(500)).await;
        b.closed.store(true, Ordering::SeqCst);
        let hit = e.recall(&t, r.clone()).await.unwrap();
        assert_eq!(hit.outcome, CacheOutcome::Hit);
        assert_eq!(hit.packed, first.packed);
        let key = &hit.predictions[0].key;
        b.wait_for_waiters(1).await;
        assert_eq!(e.loads_in_flight(), 0);
        assert_eq!(b.query_calls.load(Ordering::SeqCst), 2);
        let expected = match event {
            "store" => {
                b.open();
                Stored
            }
            "bypass" => {
                assert!(e.fail_open().enter_bypass(&t.id));
                b.open();
                Skipped
            }
            "failure" => {
                b.open();
                Failed
            }
            "write" => {
                e.remember(
                    &t,
                    &SessionId::new("writer").unwrap(),
                    fact("updated", "invoice"),
                )
                .await
                .unwrap();
                b.open();
                Skipped
            }
            "next" => {
                let next = e.recall(&t, r.clone()).await.unwrap();
                assert_eq!(next.packed, first.packed);
                Cancelled
            }
            "end" => {
                assert!(e.end_session(&t, &r.session));
                Cancelled
            }
            "expire" => {
                assert_eq!(
                    e.sessions()
                        .expire_idle(server::engine::clock_now(), Duration::ZERO),
                    1
                );
                Cancelled
            }
            "deadline" => {
                advance(Duration::from_millis(350)).await;
                Deadline
            }
            "shutdown" => {
                e.prefetch().shutdown().await;
                Cancelled
            }
            _ => unreachable!(),
        };
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert_eq!(e.prefetch().count(expected), 1, "{event}");
        let stats = store.prefetch_stats();
        assert_eq!(stats.filled, u64::from(event == "store"), "{event}");
        assert_eq!(stats.pending(), stats.filled, "{event}");
        b.open();
        if event == "store" {
            let entry = store.get(key).await.unwrap();
            assert!(entry.speculative);
            assert_eq!(entry.priority, Priority::Speculative);
            assert_eq!(entry.items.len(), 2);
            let invoice = EntityId::new("invoice").unwrap();
            assert!(e.sessions().views(&t.id, &r.session, &[invoice])[0]
                .seen
                .is_none());
            e.recall(&t, r.clone()).await.unwrap();
            tokio::task::yield_now().await;
            assert_eq!(e.prefetch().count(Skipped), 1);
            assert!(e
                .prefetch()
                .prometheus_text()
                .contains("baid_prefetch_starts_total 1\n"));
            assert_eq!(b.query_calls.load(Ordering::SeqCst), 2);
        } else {
            e.prefetch().shutdown().await;
            assert!(!store.contains(key), "{event}");
        }
    }
}

async fn warm_account(e: &Engine, t: &Tenant, store: &RamStore) -> Arc<baid_core::CacheEntry> {
    use baid_core::CacheStore;
    e.prefetch().enable();
    let r = req("reader", "renewal");
    e.recall(t, r.clone()).await.unwrap();
    tokio::time::advance(Duration::from_millis(500)).await;
    let warm = e.recall(t, r).await.unwrap();
    let nkey = &warm.predictions[0].key;
    for _ in 0..64 {
        if store.contains(nkey) {
            break;
        }
        tokio::task::yield_now().await;
    }
    e.prefetch().shutdown().await;
    store.get(nkey).await.unwrap()
}

/// One real one-hop fill, followed by a different search. The direct answer
/// is an independent reference for the entire packed reply in every case.
#[tokio::test(start_paused = true)]
async fn partial_trace() {
    use baid_core::{CacheOutcome, CacheStore, Key, Packer};
    use tokio::time::advance;

    println!();
    for i in 0..128 {
        let b = Arc::new(MemoryBackend::new());
        let (e, store) = engine_and_store(b.clone());
        let t = tenant();
        let a = EntityId::new("account").unwrap();
        let long = "billing ".repeat(100);
        b.seed(&t.id, "renewal", &["account"]);
        b.seed(
            &t.id,
            if i & 16 == 0 { "billing one" } else { &long },
            &["account"],
        );
        b.seed(&t.id, "billing two", &["other"]);
        let source = warm_account(&e, &t, &store).await;
        assert!(source.speculative);
        assert_eq!(source.items.len(), 2);
        advance(Duration::from_secs(2)).await;
        let mut q = req("reader", if i & 32 == 0 { "billing" } else { "absent" });
        q.budget = TokenBudget::new(64).unwrap();
        if i & 64 == 0 {
            q.filters.entity_ids.push(a.clone());
            if i & 8 != 0 {
                q.filters.entity_ids.push(EntityId::new("other").unwrap());
            }
        }
        match i % 8 {
            1 => q.max_staleness = Some(Duration::from_secs(2)),
            2 => q.max_staleness = Some(Duration::from_secs(1)),
            3 => q.max_staleness = Some(Duration::ZERO),
            4 => q.filters.labels.push("hidden".into()),
            5 => {
                store.mark_written(&t.id, &[a]);
            }
            6 => {
                e.remember(&t, &q.session, fact("unrelated", "elsewhere"))
                    .await
                    .unwrap();
            }
            7 => q.session = SessionId::new("another").unwrap(),
            _ => {}
        }
        let direct = b.query_now(&t.id, &[q.backend_query()]);
        let reply = e.recall(&t, q.clone()).await.unwrap();
        assert_eq!(
            reply.packed,
            TruncatingPacker.pack(&direct[0].items, q.budget),
            "{i}"
        );
        let used = store.prefetch_stats().used;
        let key = Key::derive(&t.id, &b.id(), &q.backend_query());
        if reply.outcome == CacheOutcome::Partial {
            let derived = store.get(&key).await.unwrap();
            assert_eq!(derived.created_at, source.created_at);
            assert!(derived.expires_at <= source.expires_at);
            assert_eq!(reply.age, Some(Duration::from_secs(2)));
            assert_eq!(
                e.recall(&t, q.clone()).await.unwrap().outcome,
                CacheOutcome::Hit
            );
            q.max_staleness = Some(Duration::from_secs(1));
            assert_eq!(e.recall(&t, q).await.unwrap().outcome, CacheOutcome::Miss);
            assert_eq!(store.prefetch_stats().used, 1);
        }
        println!(
            "PARTIAL {i} {} {} {used}",
            reply.outcome.as_str(),
            reply.packed.items.len()
        );
    }
}

#[tokio::test(start_paused = true)]
async fn mixed_search_keeps_the_fresh_entity_at_its_own_read_version() {
    use baid_core::CacheOutcome;
    let b = Arc::new(MemoryBackend::new());
    let (e, store) = engine_and_store(b.clone());
    let t = tenant();
    b.seed(&t.id, "renewal", &["account"]);
    b.seed(&t.id, "billing account", &["account"]);
    warm_account(&e, &t, &store).await;
    e.remember(
        &t,
        &SessionId::new("writer").unwrap(),
        fact("billing update", "other"),
    )
    .await
    .unwrap();
    let mut q = req("reader", "billing");
    q.filters.entity_ids = ["account", "other"]
        .map(|s| EntityId::new(s).unwrap())
        .into();
    let reply = e.recall(&t, q.clone()).await.unwrap();
    assert_eq!(reply.outcome, CacheOutcome::Partial);
    assert_eq!(reply.packed.items.len(), 2);
    let ack = e
        .remember(&t, &q.session, fact("confirmed", "other"))
        .await
        .unwrap();
    assert!(ack.stale_writes.is_empty(), "{:?}", ack.stale_writes);
}

/// Seed an exact-key prediction so the foreground path can accept or reject it.
#[tokio::test(start_paused = true)]
async fn only_accepted_demand_promotes_a_fill() {
    use baid_core::{CacheEntry, CacheOutcome, CacheStore, Key, LoadInfo, PutOutcome};
    use tokio::time::advance;

    for accept in [true, false] {
        let b = Gated::new();
        b.open();
        let (e, store) = engine_and_store(b.clone());
        let t = tenant();
        let mut r = req("reader", "renewal");
        let key = Key::derive(&t.id, &b.id(), &r.backend_query());
        let entry = CacheEntry::new(
            Vec::new(),
            LoadInfo {
                query_entities: &[],
                loaded_at: store.write_seq(&t.id),
                source: b.id(),
                ttl: Duration::from_secs(60),
                speculative: true,
            },
            server::engine::clock_now(),
        );
        assert_eq!(store.put(key, entry).await, PutOutcome::Stored);
        advance(Duration::from_secs(1)).await;
        if !accept {
            r.max_staleness = Some(Duration::ZERO);
        }
        let answer = e.recall(&t, r.clone()).await.unwrap();
        assert_eq!(
            answer.outcome,
            if accept {
                CacheOutcome::Hit
            } else {
                CacheOutcome::Miss
            }
        );
        r.max_staleness = None;
        e.recall(&t, r).await.unwrap();
        let stats = store.prefetch_stats();
        assert_eq!((stats.filled, stats.pending()), (1, 0));
        assert_eq!(
            (stats.used, stats.wasted),
            (u64::from(accept), u64::from(!accept))
        );
    }
}

#[tokio::test(start_paused = true)]
async fn learned_search_refills_the_exact_key_and_demand_promotes_it() {
    use baid_core::{CacheOutcome, CacheStore, Key, PredictionSource};

    let mut b = Gated::new();
    Arc::get_mut(&mut b).unwrap().supports_neighbours = false;
    let (e, store) = engine_and_store(b.clone());
    let t = tenant();
    b.inner.seed(&t.id, "billing", &["invoice"]);
    b.open();
    let a = req("reader", "renewal");
    let mut next = req("reader", "billing");
    next.filters
        .entity_ids
        .push(EntityId::new("invoice").unwrap());
    next.budget = TokenBudget::new(4096).unwrap();
    let key = Key::derive(&t.id, &b.id(), &next.backend_query());

    e.recall(&t, a.clone()).await.unwrap();
    let original = e.recall(&t, next.clone()).await.unwrap();
    assert_eq!(original.packed.items.len(), 1);
    assert_eq!(original.predictions[0].source, PredictionSource::Popularity);
    assert!(store.remove(&key));
    e.prefetch().enable();
    tokio::time::advance(Duration::from_secs(2)).await;
    let reply = e.recall(&t, a).await.unwrap();
    assert_eq!(reply.predictions.len(), 1);
    let predicted = &reply.predictions[0];
    assert_eq!(predicted.source, PredictionSource::Transition);
    assert_eq!(predicted.query, next.backend_query());
    assert_eq!(predicted.key, key);
    for _ in 0..32 {
        if store.contains(&key) {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(store.prefetch_stats().pending(), 1);
    let hit = e.recall(&t, next).await.unwrap();
    assert_eq!(hit.outcome, CacheOutcome::Hit);
    assert_eq!(hit.packed, original.packed);
    assert_eq!(store.prefetch_stats().used, 1);
    assert_eq!(b.query_calls.load(Ordering::SeqCst), 3);
    e.prefetch().shutdown().await;
}

/// A session's own write makes every search it cached unservable for it. The refresh
/// reloads them after the write, so the next repeat hits, and never with pre-write data.
#[tokio::test(start_paused = true)]
async fn own_write_refreshes_the_sessions_recent_searches() {
    use baid_core::{CacheOutcome, CacheStore, Key};

    for (case, prefetch) in [("untouched", true), ("touched", true), ("off", false)] {
        let mut b = Gated::new();
        Arc::get_mut(&mut b).unwrap().supports_neighbours = false;
        let (e, store) = engine_and_store(b.clone());
        let t = tenant();
        b.inner.seed(&t.id, "renewal", &["account"]);
        b.open();
        if prefetch {
            e.prefetch().enable();
        }
        let r = req("reader", "renewal");
        let key = Key::derive(&t.id, &b.id(), &r.backend_query());
        e.recall(&t, r.clone()).await.unwrap();
        // A second request teaches the session its think time.
        tokio::time::advance(Duration::from_secs(2)).await;
        assert_eq!(
            e.recall(&t, r.clone()).await.unwrap().outcome,
            CacheOutcome::Hit
        );
        let before = store.get(&key).await.unwrap();
        tokio::time::advance(Duration::from_millis(500)).await;
        let (text, entity) = match case {
            "touched" => ("renewal moved to May", "account"),
            _ => ("unrelated note", "invoice"),
        };
        let calls = b.query_calls.load(Ordering::SeqCst);
        e.remember(&t, &r.session, fact(text, entity))
            .await
            .unwrap();
        for _ in 0..32 {
            if store
                .get(&key)
                .await
                .is_some_and(|now| !Arc::ptr_eq(&now, &before))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        let refreshed = u64::from(prefetch);
        assert_eq!(
            b.query_calls.load(Ordering::SeqCst),
            calls + refreshed as usize,
            "{case}"
        );
        assert_eq!(store.prefetch_stats().pending(), refreshed, "{case}");

        let next = e.recall(&t, r.clone()).await.unwrap();
        let expected = if prefetch {
            CacheOutcome::Hit
        } else {
            CacheOutcome::Miss
        };
        assert_eq!(next.outcome, expected, "{case}");
        assert_eq!(store.prefetch_stats().used, refreshed, "{case}");
        let texts: Vec<_> = next.packed.items.iter().map(|i| i.text.as_ref()).collect();
        assert_eq!(texts.contains(&"renewal moved to May"), case == "touched");
        // Another session, with no write of its own, still hits.
        assert_eq!(
            e.recall(&t, req("other", "renewal")).await.unwrap().outcome,
            CacheOutcome::Hit,
            "{case}"
        );
        e.prefetch().shutdown().await;
    }
}

#[tokio::test]
async fn learned_search_never_crosses_a_session_or_backend_boundary() {
    for boundary in [
        "other", "end", "expiry", "reload", "disable", "bypass", "oversize",
    ] {
        let b = Gated::new();
        b.open();
        let e = engine(b.clone());
        let mut t = tenant();
        Arc::make_mut(&mut t.config).prefetch.min_confidence = 0.0;
        let mut a = req("s", "private question");
        if boundary == "bypass" {
            a.max_staleness = Some(Duration::ZERO);
        }
        if boundary == "oversize" {
            a.filters.labels.push("x".repeat(4096));
        }
        e.recall(&t, a.clone()).await.unwrap();
        assert!(!format!("{:?}", e.sessions()).contains("private question"));
        match boundary {
            "end" => assert!(e.end_session(&t, &a.session)),
            "expiry" => {
                e.sessions()
                    .expire_idle(server::engine::clock_now(), Duration::ZERO);
            }
            "reload" => {
                let mut registry = Registry::new();
                registry.insert(t.id.clone(), b.clone());
                assert!(e
                    .swap_backends(registry, std::slice::from_ref(&t.id))
                    .await
                    .is_empty());
            }
            "disable" => {
                Arc::make_mut(&mut t.config).prefetch.enabled = false;
                e.recall(&t, a).await.unwrap();
                Arc::make_mut(&mut t.config).prefetch.enabled = true;
            }
            _ => {}
        }
        let session = if boundary == "other" { "other" } else { "s" };
        let reply = e.recall(&t, req(session, "next")).await.unwrap();
        assert!(reply.predictions.is_empty(), "{boundary}");
    }
}

#[tokio::test]
async fn learned_transitions_are_private_even_with_identical_sessions_and_classes() {
    use baid_core::PredictionSource;
    let b = Gated::new();
    b.open();
    let (e, store) = engine_and_store(b.clone());
    let t = tenant();
    let mut other = tenant();
    other.id = TenantId::new("two").unwrap();
    Arc::make_mut(&mut other.config).id = other.id.clone();
    store.add_tenant(other.id.clone(), TierConfig::with_capacity(16 << 20));
    let mut registry = Registry::new();
    for tenant in [&t, &other] {
        registry.insert(tenant.id.clone(), b.clone());
    }
    e.swap_backends(registry, &[]).await;
    for q in ["renewal", "billing"] {
        e.recall(&t, req("shared", q)).await.unwrap();
    }
    e.recall(&other, req("shared", "billing")).await.unwrap();
    let first = e.recall(&other, req("shared", "renewal")).await.unwrap();
    assert_eq!(first.predictions[0].source, PredictionSource::Popularity);
    let second = e.recall(&t, req("shared", "renewal")).await.unwrap();
    assert_eq!(second.predictions[0].source, PredictionSource::Transition);
}
