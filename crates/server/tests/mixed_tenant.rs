//! Proxy readers in a tenant that store wrappers also write with reservations (ADR-017 "What
//! it doesn't fix", plan C8). A proxy session reads through `/v1/recall`, which records what
//! it saw without the tenant's ledger lock and from BAiD's cache. Each test here reproduces
//! a lost update in that mix and asserts the behaviour C8 must deliver, so each is ignored
//! until C8 fixes it: run them with `cargo test --test mixed_tenant -- --ignored`.

#![allow(clippy::unwrap_used)] // test file

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use adapters::Registry;
use async_trait::async_trait;
use baid_core::mock::MockBackend;
use baid_core::{
    Backend, CacheEntry, CacheStore, Config, EntityId, Fact, Filters, FlushScope, Key, PutOutcome,
    RecallRequest, SessionId, TenantId, TokenBudget, WriteSeq,
};
use cache::{RamStore, SystemClock, TierConfig};
use pack::TruncatingPacker;
use server::auth::Tenant;
use server::engine::Engine;
use server::http::error::ApiError;
use session::Sessions;

const TTL: Duration = Duration::from_secs(30);

fn acme() -> TenantId {
    TenantId::new("acme").unwrap()
}

fn tenant() -> Tenant {
    let config: Config = toml::from_str(
        "[[tenants]]\nid = \"acme\"\napi_key_env = \"K\"\nadapter = \"memory\"\nadapter_url = \"memory://\"\nguard = \"protect\"\n",
    )
    .unwrap();
    Tenant {
        id: config.tenants[0].id.clone(),
        config: Arc::new(config.tenants[0].clone()),
    }
}

fn engine(cache: Arc<dyn CacheStore>, mock: &Arc<MockBackend>) -> Engine {
    let mut reg = Registry::new();
    let backend: Arc<dyn Backend> = Arc::clone(mock) as Arc<dyn Backend>;
    reg.insert(acme(), backend);
    Engine::new(
        cache,
        reg,
        Arc::new(TruncatingPacker),
        Arc::new(Sessions::new()),
    )
}

fn ram() -> RamStore {
    let store = RamStore::new(Arc::new(SystemClock));
    store.add_tenant(acme(), TierConfig::with_capacity(16 << 20));
    store
}

fn sid(s: &str) -> SessionId {
    SessionId::new(s).unwrap()
}

fn ticket() -> Vec<EntityId> {
    vec![EntityId::new("ticket").unwrap()]
}

fn recall_ticket(session: &str) -> RecallRequest {
    RecallRequest {
        session: sid(session),
        query: "ticket".into(),
        budget: TokenBudget::default(),
        filters: Filters {
            entity_ids: ticket(),
            ..Filters::default()
        },
        max_staleness: None,
    }
}

fn fact(text: &str) -> Fact {
    Fact {
        text: text.into(),
        entities: ticket(),
        labels: vec![],
        as_of: None,
        idempotency_key: None,
    }
}

/// The texts a recall returned.
async fn recalled(e: &Engine, t: &Tenant, session: &str) -> Vec<String> {
    let r = e.recall(t, recall_ticket(session)).await.unwrap();
    r.packed.items.iter().map(|i| i.text.to_string()).collect()
}

/// Case 1: the recall's read lands inside a reservation.
///
/// A reserving check takes the entity's write number (stamping it in the cache) and then
/// records the reservation, under the tenant's ledger lock. A read report takes its number
/// under the same lock, so it sees the reservation or gets a number below it. A recall does
/// not take the lock: if it reads the new number and records its read between those two
/// steps, the proxy session is recorded as having seen a write that is not in the store yet,
/// and its next `remember` passes the check. The wrapper's write and the proxy's are then
/// both made on the version they read: whichever lands second overwrites the other.
///
/// The window is the time between the two steps (sub-microsecond, longer if the thread is
/// preempted), so this test opens it with a cache whose `mark_written` pauses.
#[test]
#[ignore = "C8: proxy recall records its read outside the ledger lock (lost update)"]
fn a_recall_inside_a_reservation_does_not_count_as_seeing_it() {
    let mock = MockBackend::new().shared();
    mock.seed(&acme(), "ticket: open", &["ticket"]);
    let cache = Arc::new(Pausing::new(ram()));
    let e = Arc::new(engine(Arc::clone(&cache) as Arc<dyn CacheStore>, &mock));
    let t = Arc::new(tenant());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    // Both have seen the ticket: the proxy through a recall, the wrapper through its store.
    rt.block_on(recalled(&e, &t, "proxy"));
    e.ledger_read(&t, &sid("wrapper"), &ticket()).unwrap();

    // The wrapper's reserving check pauses between taking the number and recording the
    // reservation; the proxy recalls in that gap.
    let paused = cache.pause_next_mark();
    let check = {
        let (e, t) = (Arc::clone(&e), Arc::clone(&t));
        std::thread::spawn(move || e.ledger_check(&t, &sid("wrapper"), &ticket(), &[], true))
    };
    paused.wait();
    let seen = rt.block_on(recalled(&e, &t, "proxy"));
    assert_eq!(seen, ["ticket: open"], "the wrapper has not written yet");
    paused.resume();
    let reservation = check.join().unwrap().unwrap().reservation;
    assert!(reservation.is_some(), "the wrapper's write is reserved");

    // The proxy writes on what it read, while the wrapper's write is still on its way.
    let proxy = rt.block_on(e.remember(&t, &sid("proxy"), fact("ticket: closed by proxy")));
    assert!(
        matches!(proxy, Err(ApiError::StaleWrite { .. })),
        "the proxy read before the wrapper's reserved write and must be refused, got {proxy:?}"
    );
}

/// Case 2: a cached result loaded while a reservation was pending outlives it.
///
/// A load that starts after a reservation is stamped with a write number at or above the
/// reservation's, so the cache treats its result as reflecting the reserved write, though it
/// was read before that write reached the store. While the reservation is pending the read is
/// held below it. If the reservation then ends without a report (released, or expired after
/// the write landed and its report was lost) it becomes an assumed write with no new number:
/// the cached result stays valid, a proxy session is served the pre-write version as a hit,
/// is recorded as having seen the assumed write, and its `remember` overwrites the wrapper's
/// write. Readers through a store wrapper read the store itself and do see that write.
#[tokio::test(start_paused = true)]
#[ignore = "C8: cache keeps a pre-write result past an assumed write (lost update)"]
async fn a_result_cached_during_a_reservation_is_not_served_after_it_is_assumed() {
    let mock = MockBackend::new().shared();
    mock.seed(&acme(), "ticket: open", &["ticket"]);
    let e = engine(Arc::new(ram()), &mock);
    let t = tenant();
    recalled(&e, &t, "proxy").await;
    e.ledger_read(&t, &sid("wrapper"), &ticket()).unwrap();

    // The wrapper reserves; the proxy recalls before the wrapper's store write lands, which
    // caches the old version under a number at or above the reservation's.
    let checked = e
        .ledger_check(&t, &sid("wrapper"), &ticket(), &[], true)
        .unwrap();
    assert!(checked.reservation.is_some());
    recalled(&e, &t, "proxy").await;

    // The wrapper's write lands in the store; its report is lost, and the reservation
    // expires into an assumed write.
    mock.seed(&acme(), "ticket: assigned by wrapper", &["ticket"]);
    tokio::time::advance(TTL).await;
    e.housekeeping(server::engine::clock_now(), Duration::from_secs(3600));

    let seen = recalled(&e, &t, "proxy").await;
    let proxy = e
        .remember(&t, &sid("proxy"), fact("ticket: closed by proxy"))
        .await;
    let saw_the_write = seen.iter().any(|s| s.contains("wrapper"));
    assert!(
        saw_the_write || matches!(proxy, Err(ApiError::StaleWrite { .. })),
        "the proxy was served {seen:?}, from before the wrapper's assumed write, and its \
         write was let through: {proxy:?}"
    );
}

// ---------------------------------------------------------------------------------------
// A cache that can pause inside `mark_written`
// ---------------------------------------------------------------------------------------

/// A `RamStore` whose next `mark_written`, once armed, takes its number and then waits for
/// the test (at most 2 s, so a fix that blocks the recall cannot hang the test).
struct Pausing {
    inner: RamStore,
    armed: AtomicBool,
    hook: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
}

/// The test's side of a pause.
struct Paused {
    reached: mpsc::Receiver<()>,
    resume: mpsc::Sender<()>,
}

impl Paused {
    fn wait(&self) {
        self.reached
            .recv_timeout(Duration::from_secs(5))
            .expect("mark_written was not reached");
    }

    fn resume(&self) {
        let _ = self.resume.send(());
    }
}

impl Pausing {
    fn new(inner: RamStore) -> Self {
        Pausing {
            inner,
            armed: AtomicBool::new(false),
            hook: Mutex::new(None),
        }
    }

    fn pause_next_mark(&self) -> Paused {
        let (reached_tx, reached) = mpsc::channel();
        let (resume, resume_rx) = mpsc::channel();
        *self.hook.lock().unwrap() = Some((reached_tx, resume_rx));
        self.armed.store(true, Ordering::SeqCst);
        Paused { reached, resume }
    }
}

#[async_trait]
impl CacheStore for Pausing {
    async fn get(&self, key: &Key) -> Option<Arc<CacheEntry>> {
        self.inner.get(key).await
    }
    async fn get_stale(&self, key: &Key, grace: Duration) -> Option<Arc<CacheEntry>> {
        self.inner.get_stale(key, grace).await
    }
    fn contains(&self, key: &Key) -> bool {
        self.inner.contains(key)
    }
    async fn put(&self, key: Key, entry: CacheEntry) -> PutOutcome {
        self.inner.put(key, entry).await
    }
    fn promote(&self, key: &Key) -> bool {
        self.inner.promote(key)
    }
    fn remove(&self, key: &Key) -> bool {
        self.inner.remove(key)
    }
    async fn flush(&self, scope: FlushScope) -> usize {
        self.inner.flush(scope).await
    }
    fn write_seq(&self, tenant: &TenantId) -> WriteSeq {
        self.inner.write_seq(tenant)
    }
    fn mark_written(&self, tenant: &TenantId, entities: &[EntityId]) -> WriteSeq {
        let seq = self.inner.mark_written(tenant, entities);
        if self.armed.swap(false, Ordering::SeqCst) {
            if let Some((reached, resume)) = self.hook.lock().unwrap().take() {
                let _ = reached.send(());
                let _ = resume.recv_timeout(Duration::from_secs(2));
            }
        }
        seq
    }
}
