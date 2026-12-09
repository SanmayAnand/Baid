//! Reservations on the ledger check (ADR-017, plan C7): a store wrapper's check can reserve
//! the write it lets through, so other sessions' checks find it before it is reported. Each
//! way a reservation ends (report, release, expiry), late and duplicate reports, assumed
//! writes, held-back reads, cache evictions, and two checks racing.

#![allow(clippy::unwrap_used)] // test file

use std::collections::HashMap;
use std::sync::{Arc, Barrier};
use std::time::Duration;

use adapters::Registry;
use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use axum::Router;
use baid_core::mock::MockBackend;
use baid_core::{
    Backend, CacheOutcome, Config, EntityId, Filters, RecallRequest, SessionId, TenantId,
    TokenBudget,
};
use cache::{RamStore, SystemClock, TierConfig};
use pack::TruncatingPacker;
use serde_json::{json, Value};
use server::auth::Tenant;
use server::config::resolve_secrets;
use server::engine::{Checked, Engine};
use server::http::error::ApiError;
use server::http::public_router;
use server::state::State;
use session::{
    Ending, ReservationId, Sessions, Source, StaleWrite, WriteState, MAX_PENDING_PER_TENANT,
};
use tower::ServiceExt;

const TTL: Duration = Duration::from_secs(30);

fn tenant_with(guard: &str, extra: &str) -> Tenant {
    let config: Config = toml::from_str(&format!(
        "[[tenants]]\nid = \"acme\"\napi_key_env = \"K\"\nadapter = \"memory\"\nadapter_url = \"memory://\"\nguard = \"{guard}\"\n{extra}"
    ))
    .unwrap();
    Tenant {
        id: config.tenants[0].id.clone(),
        config: Arc::new(config.tenants[0].clone()),
    }
}

fn tenant(guard: &str) -> Tenant {
    tenant_with(guard, "")
}

fn engine() -> Engine {
    engine_on(MockBackend::new().shared())
}

fn engine_on(mock: Arc<MockBackend>) -> Engine {
    let t = TenantId::new("acme").unwrap();
    let store = RamStore::new(Arc::new(SystemClock));
    store.add_tenant(t.clone(), TierConfig::with_capacity(16 << 20));
    let mut reg = Registry::new();
    let backend: Arc<dyn Backend> = mock;
    reg.insert(t, backend);
    Engine::new(
        Arc::new(store),
        reg,
        Arc::new(TruncatingPacker),
        Arc::new(Sessions::new()),
    )
}

fn sid(s: &str) -> SessionId {
    SessionId::new(s).unwrap()
}

fn ents(names: &[&str]) -> Vec<EntityId> {
    names.iter().map(|n| EntityId::new(n).unwrap()).collect()
}

/// A store wrapper's session that reserves on check.
struct Wrapper<'a> {
    e: &'a Engine,
    t: &'a Tenant,
    session: SessionId,
}

impl Wrapper<'_> {
    fn read(&self, entities: &[&str]) {
        self.e
            .ledger_read(self.t, &self.session, &ents(entities))
            .unwrap();
    }

    fn check(&self, entities: &[&str]) -> Result<Checked, ApiError> {
        self.e
            .ledger_check(self.t, &self.session, &ents(entities), &[], true)
    }

    /// Checks, expecting the write to be let through and reserved.
    fn reserve(&self, entities: &[&str]) -> ReservationId {
        self.check(entities).unwrap().reservation.unwrap().id
    }

    async fn written(&self, entities: &[&str], reservation: Option<&ReservationId>) {
        self.e
            .ledger_written(self.t, &self.session, &ents(entities), &[], reservation)
            .await
            .unwrap();
    }

    fn release(&self, id: &ReservationId) {
        self.e.ledger_release(self.t, &self.session, id);
    }
}

fn wrapper<'a>(e: &'a Engine, t: &'a Tenant, session: &str) -> Wrapper<'a> {
    Wrapper {
        e,
        t,
        session: sid(session),
    }
}

fn refusal(r: Result<Checked, ApiError>) -> Vec<StaleWrite> {
    match r {
        Err(ApiError::StaleWrite { writes, .. }) => writes,
        other => panic!("expected a stale_write refusal, got {other:?}"),
    }
}

fn ended(e: &Engine, how: Ending) -> u64 {
    e.fail_open()
        .counters()
        .reservations_ended(Source::Wrapper, how)
}

fn late(e: &Engine) -> u64 {
    e.fail_open().counters().late_reports()
}

fn duplicates(e: &Engine) -> u64 {
    e.fail_open().counters().duplicate_reports()
}

#[tokio::test(start_paused = true)]
async fn a_reserved_write_refuses_a_teammates_check_until_it_is_reported_and_read() {
    let (e, t) = (engine(), tenant("protect"));
    let (planner, coder) = (wrapper(&e, &t, "planner"), wrapper(&e, &t, "coder"));
    planner.read(&["ticket"]);
    coder.read(&["ticket"]);

    let id = planner.reserve(&["ticket"]);
    let stale = refusal(coder.check(&["ticket"]));
    assert_eq!(stale.len(), 1);
    assert_eq!(stale[0].by, sid("planner"));
    assert_eq!(stale[0].state, WriteState::Pending { expires_in: TTL });

    // Re-reading before the write is reported does not help: the read may predate it.
    coder.read(&["ticket"]);
    assert!(matches!(
        refusal(coder.check(&["ticket"]))[0].state,
        WriteState::Pending { .. }
    ));

    planner.written(&["ticket"], Some(&id)).await;
    assert_eq!(ended(&e, Ending::Confirmed), 1);
    let stale = refusal(coder.check(&["ticket"]));
    assert_eq!(stale[0].state, WriteState::Confirmed, "the reported write");
    coder.read(&["ticket"]);
    assert!(coder.check(&["ticket"]).is_ok());
    assert_eq!(
        e.fail_open().counters().reservations_made(Source::Wrapper),
        2
    );
    assert_eq!(e.fail_open().counters().late_reports(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_refused_check_reserves_nothing() {
    let (e, t) = (engine(), tenant("protect"));
    let (planner, coder, reviewer) = (
        wrapper(&e, &t, "planner"),
        wrapper(&e, &t, "coder"),
        wrapper(&e, &t, "reviewer"),
    );
    for w in [&planner, &coder, &reviewer] {
        w.read(&["ticket"]);
    }
    planner.reserve(&["ticket"]);
    refusal(coder.check(&["ticket"]));
    let stale = refusal(reviewer.check(&["ticket"]));
    assert_eq!(
        stale[0].by,
        sid("planner"),
        "the refused coder reserved nothing"
    );
    assert_eq!(
        e.fail_open().counters().reservations_made(Source::Wrapper),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn a_released_reservation_is_an_assumed_write() {
    let (e, t) = (engine(), tenant("shadow"));
    let (planner, coder) = (wrapper(&e, &t, "planner"), wrapper(&e, &t, "coder"));
    coder.read(&["ticket"]);
    let id = planner.reserve(&["ticket"]);
    planner.release(&id);
    assert_eq!(ended(&e, Ending::Released), 1);

    // Shadow: the check passes with the finding, which says the write is assumed.
    let c = coder.check(&["ticket"]).unwrap();
    assert_eq!(c.stale_writes[0].state, WriteState::Assumed);
    // Reads are no longer held back, so reading again clears it.
    coder.read(&["ticket"]);
    assert!(coder.check(&["ticket"]).unwrap().stale_writes.is_empty());

    // Releasing again changes nothing and counts nothing.
    planner.release(&id);
    assert_eq!(ended(&e, Ending::Released), 1);
}

#[tokio::test(start_paused = true)]
async fn an_expired_reservation_is_an_assumed_write_and_a_late_report_confirms_it() {
    let (e, t) = (engine(), tenant("protect"));
    let (planner, coder, reviewer) = (
        wrapper(&e, &t, "planner"),
        wrapper(&e, &t, "coder"),
        wrapper(&e, &t, "reviewer"),
    );
    coder.read(&["ticket"]);
    reviewer.read(&["ticket"]);
    let id = planner.reserve(&["ticket"]);

    tokio::time::advance(TTL - Duration::from_millis(1)).await;
    assert!(matches!(
        refusal(coder.check(&["ticket"]))[0].state,
        WriteState::Pending { expires_in } if expires_in == Duration::from_millis(1)
    ));
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(
        refusal(coder.check(&["ticket"]))[0].state,
        WriteState::Assumed,
        "expired before housekeeping ran"
    );
    // Past expiry, a read is no longer held back.
    coder.read(&["ticket"]);
    assert!(coder.check(&["ticket"]).is_ok());

    let done = e.housekeeping(server::engine::clock_now(), Duration::from_secs(3600));
    assert_eq!(done.reservations_expired, 1);
    assert_eq!(ended(&e, Ending::Expired), 1);

    // The write did land; its report arrives late. It is recorded as usual and counted.
    planner.written(&["ticket"], Some(&id)).await;
    assert_eq!(late(&e), 1);
    assert_eq!(
        duplicates(&e),
        0,
        "assumed, never reported: late, not a duplicate"
    );
    assert_eq!(ended(&e, Ending::Confirmed), 0);
    let stale = refusal(reviewer.check(&["ticket"]));
    assert_eq!(stale[0].state, WriteState::Confirmed);

    // That late report retried is a duplicate: not late again, not recorded again.
    reviewer.read(&["ticket"]);
    planner.written(&["ticket"], Some(&id)).await;
    assert_eq!((late(&e), duplicates(&e)), (1, 1));
    assert!(reviewer.check(&["ticket"]).is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_retried_report_is_a_duplicate_not_late_and_not_recorded_again() {
    let (e, t) = (engine(), tenant("protect"));
    let (planner, coder) = (wrapper(&e, &t, "planner"), wrapper(&e, &t, "coder"));
    planner.read(&["ticket"]);
    let id = planner.reserve(&["ticket"]);
    planner.written(&["ticket"], Some(&id)).await;
    // The coder reads the reported write.
    coder.read(&["ticket"]);

    // The 204 was lost; the wrapper sends the same report again.
    tokio::time::advance(Duration::from_secs(1)).await;
    planner.written(&["ticket"], Some(&id)).await;
    assert_eq!(duplicates(&e), 1);
    assert_eq!(late(&e), 0);
    assert_eq!(ended(&e, Ending::Confirmed), 1);
    assert!(
        coder.check(&["ticket"]).is_ok(),
        "the retry did not give the write a newer number"
    );

    // Remembered for twice the reservation's ttl, then a report naming it is late.
    tokio::time::advance(TTL * 2).await;
    planner.written(&["ticket"], Some(&id)).await;
    assert_eq!((duplicates(&e), late(&e)), (1, 1));
}

#[tokio::test(start_paused = true)]
async fn another_sessions_report_naming_a_reported_reservation_is_late() {
    let (e, t) = (engine(), tenant("protect"));
    let (planner, coder) = (wrapper(&e, &t, "planner"), wrapper(&e, &t, "coder"));
    let id = planner.reserve(&["ticket"]);
    planner.written(&["ticket"], Some(&id)).await;
    coder.written(&["ticket"], Some(&id)).await;
    assert_eq!((duplicates(&e), late(&e)), (0, 1));
}

#[tokio::test(start_paused = true)]
async fn a_reservation_evicts_the_cached_results_that_depend_on_it() {
    let mock = MockBackend::new().shared();
    mock.seed(&TenantId::new("acme").unwrap(), "ticket open", &["ticket"]);
    let e = engine_on(Arc::clone(&mock));
    let t = tenant("protect");
    let recall = || RecallRequest {
        session: sid("reader"),
        query: "ticket".into(),
        budget: TokenBudget::default(),
        filters: Filters {
            entity_ids: ents(&["ticket"]),
            ..Filters::default()
        },
        max_staleness: None,
    };
    assert_eq!(
        e.recall(&t, recall()).await.unwrap().outcome,
        CacheOutcome::Miss
    );
    assert_eq!(
        e.recall(&t, recall()).await.unwrap().outcome,
        CacheOutcome::Hit
    );
    let loads = mock.query_calls();

    let id = wrapper(&e, &t, "planner").reserve(&["ticket"]);
    assert_eq!(e.fail_open().counters().reservation_evictions(), 1);
    assert_eq!(
        e.recall(&t, recall()).await.unwrap().outcome,
        CacheOutcome::Miss,
        "reloaded"
    );
    assert_eq!(mock.query_calls(), loads + 1);

    // A result loaded while the reservation is pending is evicted again by the report.
    wrapper(&e, &t, "planner")
        .written(&["ticket"], Some(&id))
        .await;
    assert_eq!(
        e.recall(&t, recall()).await.unwrap().outcome,
        CacheOutcome::Miss
    );
    assert_eq!(mock.query_calls(), loads + 2);
    assert_eq!(
        e.fail_open().counters().reservation_evictions(),
        1,
        "only the reservation's evictions are counted"
    );
}

#[tokio::test(start_paused = true)]
async fn a_report_after_expiry_but_before_housekeeping_counts_as_expired_and_late() {
    let (e, t) = (engine(), tenant("protect"));
    let planner = wrapper(&e, &t, "planner");
    let id = planner.reserve(&["ticket"]);
    tokio::time::advance(TTL).await;
    planner.written(&["ticket"], Some(&id)).await;
    assert_eq!(ended(&e, Ending::Expired), 1);
    assert_eq!(e.fail_open().counters().late_reports(), 1);
    let done = e.housekeeping(server::engine::clock_now(), Duration::from_secs(3600));
    assert_eq!(done.reservations_expired, 0, "already ended");
}

#[tokio::test(start_paused = true)]
async fn a_report_naming_an_unknown_reservation_is_recorded_and_counted_late() {
    let (e, t) = (engine(), tenant("protect"));
    let (planner, coder) = (wrapper(&e, &t, "planner"), wrapper(&e, &t, "coder"));
    coder.read(&["ticket"]);
    let unknown = ReservationId::new("r-from-before-a-restart").unwrap();
    planner.written(&["ticket"], Some(&unknown)).await;
    assert_eq!(e.fail_open().counters().late_reports(), 1);
    assert_eq!(
        refusal(coder.check(&["ticket"]))[0].state,
        WriteState::Confirmed
    );
    // Someone else's reservation is unknown to this session too.
    let id = planner.reserve(&["other"]);
    coder.written(&["other"], Some(&id)).await;
    assert_eq!(e.fail_open().counters().late_reports(), 2);
    coder.release(&id);
    assert_eq!(ended(&e, Ending::Released), 0);
}

#[tokio::test(start_paused = true)]
async fn reserved_entities_left_out_of_the_report_become_assumed() {
    let (e, t) = (engine(), tenant("shadow"));
    let (planner, coder) = (wrapper(&e, &t, "planner"), wrapper(&e, &t, "coder"));
    coder.read(&["a", "b"]);
    let id = planner.reserve(&["a", "b"]);
    planner.written(&["a"], Some(&id)).await;
    let c = coder.check(&["a", "b"]).unwrap();
    let states: Vec<WriteState> = c.stale_writes.iter().map(|w| w.state).collect();
    assert_eq!(states, [WriteState::Confirmed, WriteState::Assumed]);
}

/// A dead session's reservation blocks a teammate for at most `reservation_ttl` after the
/// check, whether the session was ended or dropped as idle.
#[tokio::test(start_paused = true)]
async fn ending_the_session_leaves_its_reservation_to_expire() {
    let (e, t) = (engine(), tenant("protect"));
    let (planner, coder) = (wrapper(&e, &t, "planner"), wrapper(&e, &t, "coder"));
    coder.read(&["ticket"]);
    planner.reserve(&["ticket"]);
    e.end_session(&t, &sid("planner"));
    assert!(matches!(
        refusal(coder.check(&["ticket"]))[0].state,
        WriteState::Pending { .. }
    ));
    // Housekeeping dropping the planner as idle does not end it either.
    tokio::time::advance(TTL - Duration::from_millis(1)).await;
    let done = e.housekeeping(server::engine::clock_now(), Duration::from_millis(1));
    assert_eq!(done.reservations_expired, 0);
    coder.read(&["ticket"]);
    assert!(matches!(
        refusal(coder.check(&["ticket"]))[0].state,
        WriteState::Pending { expires_in } if expires_in == Duration::from_millis(1)
    ));
    tokio::time::advance(Duration::from_millis(1)).await;
    coder.read(&["ticket"]);
    assert!(coder.check(&["ticket"]).is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_reserving_check_still_reports_unchecked_entities() {
    let (e, t) = (engine(), tenant("shadow"));
    wrapper(&e, &t, "planner").written(&["ticket"], None).await;
    // The coder never read the ticket: reserving must not hide that.
    let c = wrapper(&e, &t, "coder").check(&["ticket"]).unwrap();
    assert_eq!(c.unchecked, ents(&["ticket"]));
    assert!(c.reservation.is_some());
}

#[tokio::test(start_paused = true)]
async fn a_session_is_never_stale_against_its_own_reservation() {
    let (e, t) = (engine(), tenant("protect"));
    let planner = wrapper(&e, &t, "planner");
    planner.read(&["ticket"]);
    let first = planner.reserve(&["ticket"]);
    let second = planner.reserve(&["ticket"]);
    assert_ne!(first, second);
    planner.written(&["ticket"], Some(&second)).await;
    planner.written(&["ticket"], Some(&first)).await;
    assert_eq!(ended(&e, Ending::Confirmed), 2);
}

#[tokio::test(start_paused = true)]
async fn the_tenants_reservation_ttl_sets_the_expiry() {
    let e = engine();
    let t = tenant_with("protect", "reservation_ttl = \"5s\"\n");
    let c = wrapper(&e, &t, "planner").check(&["ticket"]).unwrap();
    assert_eq!(c.reservation.unwrap().expires_in, Duration::from_secs(5));
}

#[tokio::test(start_paused = true)]
async fn guard_off_and_unreserved_checks_reserve_nothing() {
    let e = engine();
    let off = tenant("off");
    assert!(wrapper(&e, &off, "planner")
        .check(&["ticket"])
        .unwrap()
        .reservation
        .is_none());
    let t = tenant("protect");
    let coder = wrapper(&e, &t, "coder");
    coder.read(&["ticket"]);
    let plain = e
        .ledger_check(&t, &sid("planner"), &ents(&["ticket"]), &[], false)
        .unwrap();
    assert!(plain.reservation.is_none());
    assert!(coder.check(&["ticket"]).is_ok(), "nothing was recorded");
    assert_eq!(
        e.fail_open().counters().reservations_made(Source::Wrapper),
        1,
        "the coder's"
    );
    assert_eq!(
        e.fail_open()
            .counters()
            .reservations_skipped(Source::Wrapper),
        0
    );
}

#[tokio::test(start_paused = true)]
async fn past_the_pending_limit_the_check_answers_without_reserving() {
    let (e, t) = (engine(), tenant("protect"));
    let planner = wrapper(&e, &t, "planner");
    let names: Vec<String> = (0..MAX_PENDING_PER_TENANT)
        .map(|i| format!("e{i}"))
        .collect();
    let mut ids = Vec::new();
    for chunk in names.chunks(64) {
        let chunk: Vec<&str> = chunk.iter().map(String::as_str).collect();
        ids.push(planner.reserve(&chunk));
    }
    let c = wrapper(&e, &t, "coder").check(&["one-more"]).unwrap();
    assert!(c.reservation.is_none());
    assert_eq!(
        e.fail_open()
            .counters()
            .reservations_skipped(Source::Wrapper),
        1
    );
    planner.release(&ids[0]);
    assert!(wrapper(&e, &t, "coder")
        .check(&["one-more"])
        .unwrap()
        .reservation
        .is_some());
}

#[tokio::test(start_paused = true)]
async fn a_proxy_remember_is_refused_by_a_wrappers_pending_reservation() {
    let (e, t) = (engine(), tenant("protect"));
    let coder = wrapper(&e, &t, "coder");
    coder.read(&["ticket"]);
    wrapper(&e, &t, "planner").reserve(&["ticket"]);
    let fact = baid_core::Fact {
        text: "ticket closed".into(),
        entities: ents(&["ticket"]),
        labels: vec![],
        as_of: None,
        idempotency_key: None,
    };
    match e.remember(&t, &sid("coder"), fact).await {
        Err(ApiError::StaleWrite { writes, .. }) => {
            assert!(matches!(writes[0].state, WriteState::Pending { .. }));
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// The race ADR-017 closes: sessions that read the same version check the same entity at
/// the same moment. Exactly one reserving check passes, every round.
#[test]
fn of_checks_racing_on_one_entity_exactly_one_passes() {
    const AGENTS: usize = 8;
    const ROUNDS: usize = 50;
    let e = Arc::new(engine());
    let t = Arc::new(tenant("protect"));
    for round in 0..ROUNDS {
        let entity = format!("ticket-{round}");
        for a in 0..AGENTS {
            e.ledger_read(&t, &sid(&format!("agent-{a}")), &ents(&[&entity]))
                .unwrap();
        }
        let start = Arc::new(Barrier::new(AGENTS));
        let passed: usize = std::thread::scope(|s| {
            let handles: Vec<_> = (0..AGENTS)
                .map(|a| {
                    let (e, t, start, entity) = (&e, &t, Arc::clone(&start), entity.clone());
                    s.spawn(move || {
                        start.wait();
                        e.ledger_check(t, &sid(&format!("agent-{a}")), &ents(&[&entity]), &[], true)
                            .is_ok()
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|h| usize::from(h.join().unwrap()))
                .sum()
        });
        assert_eq!(passed, 1, "round {round}");
    }
}

/// Without reserving, the same race lets more than one through: what the test above guards.
#[test]
fn without_reserving_racing_checks_can_all_pass() {
    let e = engine();
    let t = tenant("protect");
    for a in 0..3 {
        e.ledger_read(&t, &sid(&format!("agent-{a}")), &ents(&["ticket"]))
            .unwrap();
    }
    for a in 0..3 {
        assert!(e
            .ledger_check(
                &t,
                &sid(&format!("agent-{a}")),
                &ents(&["ticket"]),
                &[],
                false
            )
            .is_ok());
    }
}

#[tokio::test(start_paused = true)]
async fn the_counters_are_on_metrics() {
    let (e, t) = (engine(), tenant("protect"));
    let planner = wrapper(&e, &t, "planner");
    let id = planner.reserve(&["a"]);
    planner.written(&["a"], Some(&id)).await;
    let id = planner.reserve(&["b"]);
    planner.release(&id);
    planner.written(&["c"], Some(&id)).await;
    planner.written(&["c"], Some(&id)).await;
    let text = e.fail_open().counters().prometheus_text();
    for line in [
        "baid_reservations_total{source=\"wrapper\"} 2",
        "baid_reservations_total{source=\"proxy\"} 0",
        "baid_reservations_skipped_total{source=\"wrapper\"} 0",
        "baid_reservations_skipped_total{source=\"proxy\"} 0",
        "baid_reservations_ended_total{source=\"wrapper\",ending=\"confirmed\"} 1",
        "baid_reservations_ended_total{source=\"wrapper\",ending=\"released\"} 1",
        "baid_reservations_ended_total{source=\"wrapper\",ending=\"expired\"} 0",
        "baid_reservations_ended_total{source=\"proxy\",ending=\"confirmed\"} 0",
        "baid_reservations_ended_total{source=\"proxy\",ending=\"released\"} 0",
        "baid_reservations_ended_total{source=\"proxy\",ending=\"expired\"} 0",
        "baid_late_reports_total 1",
        "baid_duplicate_reports_total 1",
        "baid_reservation_evictions_total 0",
    ] {
        assert!(
            text.lines().any(|l| l == line),
            "missing {line:?} in\n{text}"
        );
    }
}

// --- Over HTTP ------------------------------------------------------------------------------------

const KEY: &str = "acme-key-0123456789";

async fn app(guard: &str) -> Router {
    let config: Config = toml::from_str(&format!(
        "[[tenants]]\nid = \"acme\"\napi_key_env = \"K\"\nadapter = \"memory\"\nadapter_url = \"memory://\"\nguard = \"{guard}\"\n"
    ))
    .unwrap();
    let env: HashMap<&str, &str> = [("K", KEY)].into();
    let secrets = resolve_secrets(&config, |k| env.get(k).map(|v| v.to_string())).unwrap();
    public_router(State::build(config, secrets).await.unwrap())
}

async fn post(app: &Router, path: &str, body: Value) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("POST")
        .uri(path)
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {KEY}"))
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 1 << 20).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test(start_paused = true)]
async fn over_http_reserve_report_and_release() {
    let app = app("protect").await;
    for who in ["planner", "coder"] {
        post(
            &app,
            "/v1/ledger/reads",
            json!({ "session_id": who, "entities": ["ticket"] }),
        )
        .await;
    }
    let (status, body) = post(
        &app,
        "/v1/ledger/check",
        json!({ "session_id": "planner", "entities": ["ticket"], "reserve": true }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["reservation"]["expires_in_ms"], 30_000);
    let id = body["reservation"]["id"].as_str().unwrap().to_owned();

    let (status, body) = post(
        &app,
        "/v1/ledger/check",
        json!({ "session_id": "coder", "entities": ["ticket"], "reserve": true }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let finding = &body["error"]["stale_writes"][0];
    assert_eq!(finding["by"], "planner");
    assert_eq!(finding["pending"], true);
    assert_eq!(finding["expires_in_ms"], 30_000);
    assert!(finding.get("assumed").is_none());
    assert!(body.get("reservation").is_none());

    let (status, _) = post(
        &app,
        "/v1/ledger/writes",
        json!({ "session_id": "planner", "entities": ["ticket"], "reservation": id }),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    // The same report retried (its 204 lost) is a duplicate: still a 204.
    let (status, _) = post(
        &app,
        "/v1/ledger/writes",
        json!({ "session_id": "planner", "entities": ["ticket"], "reservation": id }),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (_, body) = post(
        &app,
        "/v1/ledger/check",
        json!({ "session_id": "coder", "entities": ["ticket"] }),
    )
    .await;
    let finding = &body["error"]["stale_writes"][0];
    assert!(finding.get("pending").is_none(), "confirmed: {finding}");
    assert!(finding.get("expires_in_ms").is_none());

    // A release of something already ended, or never known, is still a 204.
    for reservation in [id.as_str(), "r-unknown"] {
        let (status, _) = post(
            &app,
            "/v1/ledger/release",
            json!({ "session_id": "planner", "reservation": reservation }),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
    }
}

#[tokio::test(start_paused = true)]
async fn over_http_an_assumed_write_is_marked() {
    let app = app("shadow").await;
    post(
        &app,
        "/v1/ledger/reads",
        json!({ "session_id": "coder", "entities": ["ticket"] }),
    )
    .await;
    let (_, body) = post(
        &app,
        "/v1/ledger/check",
        json!({ "session_id": "planner", "entities": ["ticket"], "reserve": true }),
    )
    .await;
    let id = body["reservation"]["id"].clone();
    post(
        &app,
        "/v1/ledger/release",
        json!({ "session_id": "planner", "reservation": id }),
    )
    .await;
    let (status, body) = post(
        &app,
        "/v1/ledger/check",
        json!({ "session_id": "coder", "entities": ["ticket"] }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["stale_writes"][0]["assumed"], true);
    assert!(body["stale_writes"][0].get("pending").is_none());
    assert!(body.get("reservation").is_none(), "not asked to reserve");
}

#[tokio::test]
async fn over_http_bad_reservation_fields_are_400s() {
    let app = app("protect").await;
    let too_long = "r".repeat(65);
    let cases = [
        (
            "/v1/ledger/writes",
            json!({ "session_id": "s", "entities": ["x"], "reservation": too_long }),
        ),
        (
            "/v1/ledger/writes",
            json!({ "session_id": "s", "entities": ["x"], "reservation": "" }),
        ),
        (
            "/v1/ledger/writes",
            json!({ "session_id": "s", "entities": ["x"], "reserve": true }),
        ),
        (
            "/v1/ledger/check",
            json!({ "session_id": "s", "entities": ["x"], "reservation": "r-1" }),
        ),
        (
            "/v1/ledger/release",
            json!({ "session_id": "s", "reservation": too_long }),
        ),
        ("/v1/ledger/release", json!({ "session_id": "s" })),
    ];
    for (path, body) in cases {
        let (status, answer) = post(&app, path, body.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path} {body}: {answer}");
        assert_eq!(answer["error"]["code"], "invalid_argument");
    }
}
