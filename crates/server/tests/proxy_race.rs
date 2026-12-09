//! Proxy mode races (plan C8, ADR-017 "Proxy mode"). A `remember` checks the write, then
//! calls the backend, then records the write. Each test holds a write inside the backend
//! call and has a teammate act in that window: another `remember`, a store wrapper's check,
//! a recall. The write is reserved for the length of the call, so the teammate finds it.

#![allow(clippy::unwrap_used)] // test file

use std::sync::{Arc, Mutex};
use std::time::Duration;

use adapters::Registry;
use async_trait::async_trait;
use baid_core::mock::MockBackend;
use baid_core::{
    Backend, BackendError, BackendQuery, BackendResult, Capabilities, Config, EntityId, Fact,
    Filters, Health, RecallRequest, SessionId, TenantId, TokenBudget, WriteAck,
};
use cache::{RamStore, SystemClock, TierConfig};
use pack::TruncatingPacker;
use server::auth::Tenant;
use server::engine::{Engine, Remembered};
use server::http::error::ApiError;
use session::{Ending, Sessions, Source, StaleWrite, WriteState};
use tokio::sync::oneshot;

fn acme() -> TenantId {
    TenantId::new("acme").unwrap()
}

fn tenant(guard: &str) -> Arc<Tenant> {
    tenant_with(guard, "")
}

fn tenant_with(guard: &str, extra: &str) -> Arc<Tenant> {
    let config: Config = toml::from_str(&format!(
        "[[tenants]]\nid = \"acme\"\napi_key_env = \"K\"\nadapter = \"memory\"\nadapter_url = \"memory://\"\nguard = \"{guard}\"\n{extra}"
    ))
    .unwrap();
    Arc::new(Tenant {
        id: config.tenants[0].id.clone(),
        config: Arc::new(config.tenants[0].clone()),
    })
}

fn engine(backend: &Arc<Gated>) -> Arc<Engine> {
    let store = RamStore::new(Arc::new(SystemClock));
    store.add_tenant(acme(), TierConfig::with_capacity(16 << 20));
    let mut reg = Registry::new();
    let backend: Arc<dyn Backend> = Arc::clone(backend) as Arc<dyn Backend>;
    reg.insert(acme(), backend);
    Arc::new(Engine::new(
        Arc::new(store),
        reg,
        Arc::new(TruncatingPacker),
        Arc::new(Sessions::new()),
    ))
}

fn sid(s: &str) -> SessionId {
    SessionId::new(s).unwrap()
}

fn ticket() -> Vec<EntityId> {
    vec![EntityId::new("ticket").unwrap()]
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

/// The ticket's texts, as `session` recalls them.
async fn recalled(e: &Engine, t: &Tenant, session: &str) -> Vec<String> {
    let req = RecallRequest {
        session: sid(session),
        query: "ticket".into(),
        budget: TokenBudget::default(),
        filters: Filters {
            entity_ids: ticket(),
            ..Filters::default()
        },
        max_staleness: None,
    };
    let r = e.recall(t, req).await.unwrap();
    r.packed.items.iter().map(|i| i.text.to_string()).collect()
}

type Pending = tokio::task::JoinHandle<Result<Remembered, ApiError>>;

/// Starts `session`'s remember of `text` in its own task.
fn remember(e: &Arc<Engine>, t: &Arc<Tenant>, session: &str, text: &str) -> Pending {
    let (e, t, session, text) = (Arc::clone(e), Arc::clone(t), sid(session), text.to_owned());
    // spawn-ok: test task, joined or aborted by each test
    tokio::spawn(async move { e.remember(&t, &session, fact(&text)).await })
}

fn refused(r: Result<Remembered, ApiError>) -> Vec<StaleWrite> {
    match r {
        Err(ApiError::StaleWrite { writes, .. }) => writes,
        other => panic!("expected a stale-write refusal, got {other:?}"),
    }
}

/// A seeded ticket, and two sessions that have both read it.
async fn two_readers(guard: &str) -> (Arc<Gated>, Arc<Engine>, Arc<Tenant>) {
    let backend = Gated::new();
    backend.mock.seed(&acme(), "ticket: open", &["ticket"]);
    let e = engine(&backend);
    let t = tenant(guard);
    for who in ["planner", "coder"] {
        assert_eq!(recalled(&e, &t, who).await, ["ticket: open"]);
    }
    (backend, e, t)
}

/// The race C8 asks about: two `remember` calls on one entity, the second checked while the
/// first is inside its backend call. Without a reservation both checks pass on the same
/// version and the second write silently replaces the first.
#[tokio::test]
async fn a_remember_in_flight_refuses_a_teammates_remember() {
    let (backend, e, t) = two_readers("protect").await;
    let mut held = backend.hold_next_write(false);
    let planner = remember(&e, &t, "planner", "ticket: assigned by planner");
    held.reached().await;

    let coder = e
        .remember(&t, &sid("coder"), fact("ticket: closed by coder"))
        .await;
    let stale = refused(coder);
    assert_eq!(stale.len(), 1);
    assert_eq!(stale[0].by, sid("planner"));
    assert!(
        matches!(stale[0].state, WriteState::Pending { .. }),
        "the planner's write is on its way: {:?}",
        stale[0].state
    );

    held.resume();
    planner.await.unwrap().unwrap();
    assert_eq!(
        backend.mock.write_calls(),
        1,
        "the coder's write never left"
    );
    let counters = e.fail_open().counters();
    assert_eq!(counters.reservations_made(Source::Proxy), 1);
    assert_eq!(
        counters.reservations_ended(Source::Proxy, Ending::Confirmed),
        1
    );
    assert_eq!(counters.reservations_made(Source::Wrapper), 0);
    assert_eq!(
        counters.reservations_ended(Source::Wrapper, Ending::Confirmed),
        0,
        "a remember's reservation is not counted as a wrapper's"
    );
    // Once the coder reads the planner's write, its own goes through.
    assert_eq!(
        recalled(&e, &t, "coder").await,
        ["ticket: open", "ticket: assigned by planner"]
    );
    e.remember(&t, &sid("coder"), fact("ticket: closed by coder"))
        .await
        .unwrap();
}

/// Shadow mode lets the second write through, and reports the first as pending.
#[tokio::test]
async fn in_shadow_mode_the_teammates_remember_reports_the_write_in_flight() {
    let (backend, e, t) = two_readers("shadow").await;
    let mut held = backend.hold_next_write(false);
    let planner = remember(&e, &t, "planner", "ticket: assigned by planner");
    held.reached().await;

    let coder = e
        .remember(&t, &sid("coder"), fact("ticket: closed by coder"))
        .await
        .unwrap();
    assert_eq!(coder.stale_writes.len(), 1);
    assert_eq!(coder.stale_writes[0].by, sid("planner"));
    assert!(matches!(
        coder.stale_writes[0].state,
        WriteState::Pending { .. }
    ));

    held.resume();
    let planner = planner.await.unwrap().unwrap();
    assert!(planner.stale_writes.is_empty());
}

/// A store wrapper's check in the same tenant also finds a `remember` in flight.
#[tokio::test]
async fn a_remember_in_flight_refuses_a_wrappers_check() {
    let (backend, e, t) = two_readers("protect").await;
    e.ledger_read(&t, &sid("wrapper"), &ticket()).unwrap();
    let mut held = backend.hold_next_write(false);
    let planner = remember(&e, &t, "planner", "ticket: assigned by planner");
    held.reached().await;

    for reserve in [false, true] {
        let checked = e.ledger_check(&t, &sid("wrapper"), &ticket(), &[], reserve);
        let Err(ApiError::StaleWrite { writes, .. }) = checked else {
            panic!("expected a refusal, got {checked:?}");
        };
        assert!(matches!(writes[0].state, WriteState::Pending { .. }));
    }
    held.resume();
    planner.await.unwrap().unwrap();
}

/// A wrapper's reservation refuses a proxy's remember (C7 already did; kept here beside the
/// opposite direction).
#[tokio::test]
async fn a_wrappers_reservation_refuses_a_remember() {
    let (backend, e, t) = two_readers("protect").await;
    e.ledger_read(&t, &sid("wrapper"), &ticket()).unwrap();
    let checked = e
        .ledger_check(&t, &sid("wrapper"), &ticket(), &[], true)
        .unwrap();
    assert!(checked.reservation.is_some());
    let r = e
        .remember(&t, &sid("planner"), fact("ticket: assigned by planner"))
        .await;
    assert!(matches!(refused(r)[0].state, WriteState::Pending { .. }));
    assert_eq!(backend.mock.write_calls(), 0);
}

/// A write the backend rejected was not applied, but its reservation ends as released, so
/// it stays an assumed write: a teammate who read before it is refused once, re-reads and
/// goes through. The cost of a rejection is one extra read for teammates, never a lost
/// update.
#[tokio::test]
async fn a_rejected_remember_leaves_an_assumed_write() {
    let (backend, e, t) = two_readers("protect").await;
    backend
        .mock
        .fail_next(BackendError::Rejected("no such ticket".into()));
    let r = e
        .remember(&t, &sid("planner"), fact("ticket: assigned by planner"))
        .await;
    assert!(
        matches!(r, Err(ApiError::Backend(BackendError::Rejected(_)))),
        "{r:?}"
    );
    let counters = e.fail_open().counters();
    assert_eq!(counters.remembers_rejected(), 1);
    assert_eq!(
        counters.reservations_ended(Source::Proxy, Ending::Released),
        1
    );
    assert_eq!(
        counters.reservations_ended(Source::Wrapper, Ending::Released),
        0
    );
    let text = counters.prometheus_text();
    for line in [
        "baid_remembers_rejected_total 1",
        "baid_reservations_ended_total{source=\"proxy\",ending=\"released\"} 1",
        "baid_reservations_ended_total{source=\"wrapper\",ending=\"released\"} 0",
    ] {
        assert!(
            text.lines().any(|l| l == line),
            "missing {line:?} in\n{text}"
        );
    }

    let r = e
        .remember(&t, &sid("coder"), fact("ticket: closed by coder"))
        .await;
    assert_eq!(refused(r)[0].state, WriteState::Assumed);
    assert_eq!(recalled(&e, &t, "coder").await, ["ticket: open"]);
    e.remember(&t, &sid("coder"), fact("ticket: closed by coder"))
        .await
        .unwrap();
    // The planner's own rejected write never makes the planner's next write stale.
    let r = e
        .remember(&t, &sid("planner"), fact("ticket: reopened by planner"))
        .await;
    assert_eq!(refused(r)[0].by, sid("coder"));
}

/// A backend call that failed in a way that may still have applied the write counts as
/// written, as before C8: its reservation ends confirmed.
#[tokio::test]
async fn a_remember_that_may_have_applied_ends_confirmed() {
    let (backend, e, t) = two_readers("protect").await;
    backend
        .mock
        .fail_next(BackendError::Unavailable("connection reset".into()));
    let r = e
        .remember(&t, &sid("planner"), fact("ticket: assigned by planner"))
        .await;
    assert!(r.is_err());
    let counters = e.fail_open().counters();
    assert_eq!(
        counters.reservations_ended(Source::Proxy, Ending::Confirmed),
        1
    );
    assert_eq!(counters.remembers_rejected(), 0, "not a rejection");
    let r = e
        .remember(&t, &sid("coder"), fact("ticket: closed by coder"))
        .await;
    assert_eq!(refused(r)[0].state, WriteState::Confirmed);
}

/// A remember whose request is dropped after the backend applied the write, before BAiD
/// recorded it (a client that hung up). The reservation already invalidated BAiD's cached
/// copy, kept teammates' reads of the entity from counting until it expired, and then left
/// an assumed write: a teammate is shown the write, and one who read before it is refused.
#[tokio::test(start_paused = true)]
async fn a_remember_dropped_mid_write_still_invalidates_and_guards() {
    let (backend, e, t) = two_readers("protect").await;
    let mut held = backend.hold_next_write(true);
    let planner = remember(&e, &t, "planner", "ticket: assigned by planner");
    held.reached().await;
    planner.abort();
    assert!(planner.await.unwrap_err().is_cancelled());

    // Pending: the coder's read may not include the write.
    recalled(&e, &t, "coder").await;
    let r = e
        .remember(&t, &sid("coder"), fact("ticket: closed by coder"))
        .await;
    assert!(matches!(refused(r)[0].state, WriteState::Pending { .. }));

    tokio::time::sleep(t.config.reservation_ttl.get()).await;
    let done = e.housekeeping(server::engine::clock_now(), Duration::from_secs(3600));
    assert_eq!(done.reservations_expired, 1);
    let counters = e.fail_open().counters();
    assert_eq!(
        counters.reservations_ended(Source::Proxy, Ending::Expired),
        1
    );
    assert_eq!(
        counters.reservations_ended(Source::Wrapper, Ending::Expired),
        0
    );
    let r = e
        .remember(&t, &sid("coder"), fact("ticket: closed by coder"))
        .await;
    assert_eq!(refused(r)[0].state, WriteState::Assumed);
    assert_eq!(
        recalled(&e, &t, "coder").await,
        ["ticket: open", "ticket: assigned by planner"],
        "the write that landed is shown, not BAiD's cached copy from before it"
    );
    e.remember(&t, &sid("coder"), fact("ticket: closed by coder"))
        .await
        .unwrap();
}

/// A remember's reservation lasts at least as long as the backend may take, even when the
/// tenant's `reservation_ttl` is shorter.
#[tokio::test(start_paused = true)]
async fn a_slow_write_stays_reserved_past_a_shorter_reservation_ttl() {
    let backend = Gated::new();
    backend.mock.seed(&acme(), "ticket: open", &["ticket"]);
    let e = engine(&backend);
    let t = tenant_with(
        "protect",
        "reservation_ttl = \"1s\"\nbackend_timeout = \"5s\"\n",
    );
    for who in ["planner", "coder"] {
        recalled(&e, &t, who).await;
    }
    let mut held = backend.hold_next_write(false);
    let planner = remember(&e, &t, "planner", "ticket: assigned by planner");
    held.reached().await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let r = e
        .remember(&t, &sid("coder"), fact("ticket: closed by coder"))
        .await;
    assert!(matches!(refused(r)[0].state, WriteState::Pending { .. }));
    held.resume();
    planner.await.unwrap().unwrap();
}

/// With the guard off nothing is reserved, as before.
#[tokio::test]
async fn with_the_guard_off_a_remember_reserves_nothing() {
    let (backend, e, t) = two_readers("off").await;
    let mut held = backend.hold_next_write(false);
    let planner = remember(&e, &t, "planner", "ticket: assigned by planner");
    held.reached().await;
    e.remember(&t, &sid("coder"), fact("ticket: closed by coder"))
        .await
        .unwrap();
    held.resume();
    planner.await.unwrap().unwrap();
    assert_eq!(e.fail_open().counters().reservations_made(Source::Proxy), 0);
    assert_eq!(
        e.fail_open().counters().reservations_skipped(Source::Proxy),
        0
    );
}

/// A rejection is counted with the guard off too: it is about the backend, not the check.
#[tokio::test]
async fn a_rejected_remember_is_counted_with_the_guard_off() {
    let (backend, e, t) = two_readers("off").await;
    backend
        .mock
        .fail_next(BackendError::Rejected("no such ticket".into()));
    let r = e
        .remember(&t, &sid("planner"), fact("ticket: assigned by planner"))
        .await;
    assert!(r.is_err());
    let counters = e.fail_open().counters();
    assert_eq!(counters.remembers_rejected(), 1);
    assert_eq!(
        counters.reservations_ended(Source::Proxy, Ending::Released),
        0,
        "nothing was reserved"
    );
}

// ---------------------------------------------------------------------------------------
// A backend whose next write can be held
// ---------------------------------------------------------------------------------------

/// A [`MockBackend`] whose next `write`, once armed, waits for the test: before applying
/// the write, or after (applied, the acknowledgement not yet sent).
struct Gated {
    mock: MockBackend,
    gate: Mutex<Option<Gate>>,
}

struct Gate {
    apply_first: bool,
    reached: oneshot::Sender<()>,
    resume: oneshot::Receiver<()>,
}

/// The test's side of a held write.
struct Held {
    reached: oneshot::Receiver<()>,
    resume: oneshot::Sender<()>,
}

impl Held {
    async fn reached(&mut self) {
        tokio::time::timeout(Duration::from_secs(5), &mut self.reached)
            .await
            .expect("the write did not reach the backend")
            .unwrap();
    }

    fn resume(self) {
        let _ = self.resume.send(());
    }
}

impl Gated {
    fn new() -> Arc<Self> {
        Arc::new(Gated {
            mock: MockBackend::new(),
            gate: Mutex::new(None),
        })
    }

    fn hold_next_write(&self, apply_first: bool) -> Held {
        let (reached_tx, reached) = oneshot::channel();
        let (resume, resume_rx) = oneshot::channel();
        *self.gate.lock().unwrap() = Some(Gate {
            apply_first,
            reached: reached_tx,
            resume: resume_rx,
        });
        Held { reached, resume }
    }
}

#[async_trait]
impl Backend for Gated {
    fn id(&self) -> baid_core::AdapterId {
        self.mock.id()
    }

    fn capabilities(&self) -> Capabilities {
        self.mock.capabilities()
    }

    async fn query_batch(
        &self,
        tenant: &TenantId,
        queries: &[BackendQuery],
    ) -> Result<Vec<BackendResult>, BackendError> {
        self.mock.query_batch(tenant, queries).await
    }

    async fn write(&self, tenant: &TenantId, fact: &Fact) -> Result<WriteAck, BackendError> {
        let gate = self.gate.lock().unwrap().take();
        let Some(gate) = gate else {
            return self.mock.write(tenant, fact).await;
        };
        let applied = if gate.apply_first {
            Some(self.mock.write(tenant, fact).await)
        } else {
            None
        };
        let _ = gate.reached.send(());
        let _ = gate.resume.await;
        match applied {
            Some(r) => r,
            None => self.mock.write(tenant, fact).await,
        }
    }

    async fn health(&self) -> Health {
        self.mock.health().await
    }
}
