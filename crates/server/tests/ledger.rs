//! The ledger API for store wrappers (ADR-014, plan C5): a wrapper reports what a session read,
//! checks a write before making it, and reports the write once applied. The check follows the
//! same rules as `remember` (ADR-012), and the proxy and wrapper paths share one ledger.

#![allow(clippy::unwrap_used)] // test file

use std::collections::HashMap;
use std::sync::Arc;

use adapters::Registry;
use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use axum::Router;
use baid_core::mock::MockBackend;
use baid_core::{
    Backend, CacheOutcome, Config, EntityId, Fact, Filters, RecallRequest, SessionId, TenantId,
    TokenBudget,
};
use cache::{RamStore, SystemClock, TierConfig};
use pack::TruncatingPacker;
use serde_json::{json, Value};
use server::auth::Tenant;
use server::config::resolve_secrets;
use server::engine::{Checked, Engine, MAX_LEDGER_READ_ENTITIES};
use server::http::error::ApiError;
use server::http::public_router;
use server::state::State;
use session::Sessions;
use tower::ServiceExt;

fn tenant(guard: &str) -> Tenant {
    let config: Config = toml::from_str(&format!(
        "[[tenants]]\nid = \"acme\"\napi_key_env = \"K\"\nadapter = \"memory\"\nadapter_url = \"memory://\"\nguard = \"{guard}\"\n"
    ))
    .unwrap();
    Tenant {
        id: config.tenants[0].id.clone(),
        config: Arc::new(config.tenants[0].clone()),
    }
}

fn engine() -> Engine {
    let t = TenantId::new("acme").unwrap();
    let mock = MockBackend::new().shared();
    mock.seed(&t, "ticket 42: login fails on Safari", &["ticket-42"]);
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

fn ent(s: &str) -> EntityId {
    EntityId::new(s).unwrap()
}

fn ents(names: &[&str]) -> Vec<EntityId> {
    names.iter().map(|n| ent(n)).collect()
}

/// A store wrapper's session: reports to the engine as the wrapper would.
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

    fn check(&self, entities: &[&str], based_on: &[&str]) -> Result<Checked, ApiError> {
        self.e.ledger_check(
            self.t,
            &self.session,
            &ents(entities),
            &ents(based_on),
            false,
        )
    }

    async fn written(&self, entities: &[&str], based_on: &[&str]) {
        self.e
            .ledger_written(
                self.t,
                &self.session,
                &ents(entities),
                &ents(based_on),
                None,
            )
            .await
            .unwrap();
    }
}

fn wrapper<'a>(e: &'a Engine, t: &'a Tenant, session: &str) -> Wrapper<'a> {
    Wrapper {
        e,
        t,
        session: sid(session),
    }
}

fn about(session: &str, entity: &str) -> RecallRequest {
    RecallRequest {
        session: sid(session),
        query: "ticket".into(),
        budget: TokenBudget::default(),
        filters: Filters {
            entity_ids: vec![ent(entity)],
            ..Filters::default()
        },
        max_staleness: None,
    }
}

fn note(text: &str, entity: &str) -> Fact {
    Fact {
        text: text.into(),
        entities: vec![ent(entity)],
        labels: vec![],
        as_of: None,
        idempotency_key: None,
    }
}

// --- The check, shadow mode -------------------------------------------------------------------

#[tokio::test]
async fn a_teammates_reported_write_makes_the_check_stale() {
    let (e, t) = (engine(), tenant("shadow"));
    let (planner, coder) = (wrapper(&e, &t, "planner"), wrapper(&e, &t, "coder"));
    planner.read(&["ticket-42"]);
    coder.read(&["ticket-42"]);

    assert_eq!(
        planner.check(&["ticket-42"], &[]).unwrap(),
        Checked::default()
    );
    planner.written(&["ticket-42"], &[]).await;

    let found = coder.check(&["ticket-42"], &[]).unwrap();
    assert_eq!(found.stale_writes.len(), 1);
    let w = &found.stale_writes[0];
    assert_eq!(
        (w.entity.clone(), w.by.clone()),
        (ent("ticket-42"), sid("planner"))
    );
    assert!(w.latest > w.seen);
    assert_eq!(e.fail_open().counters().stale_writes(), 1);
    // Shadow: the wrapper writes anyway and reports it; nothing is refused.
    coder.written(&["ticket-42"], &[]).await;
    assert_eq!(e.fail_open().counters().stale_refused(), 0);
}

#[tokio::test]
async fn reading_again_clears_the_check() {
    let (e, t) = (engine(), tenant("shadow"));
    let (planner, coder) = (wrapper(&e, &t, "planner"), wrapper(&e, &t, "coder"));
    coder.read(&["ticket-42"]);
    planner.written(&["ticket-42"], &[]).await;
    coder.read(&["ticket-42"]);
    assert_eq!(
        coder.check(&["ticket-42"], &[]).unwrap(),
        Checked::default()
    );
}

#[tokio::test]
async fn own_writes_are_never_stale() {
    let (e, t) = (engine(), tenant("shadow"));
    let coder = wrapper(&e, &t, "coder");
    coder.read(&["ticket-42"]);
    coder.written(&["ticket-42"], &[]).await;
    coder.written(&["ticket-42"], &[]).await;
    assert_eq!(
        coder.check(&["ticket-42"], &[]).unwrap(),
        Checked::default()
    );
}

#[tokio::test]
async fn a_changed_based_on_entity_is_a_stale_read_and_one_in_both_lists_a_stale_write() {
    let (e, t) = (engine(), tenant("shadow"));
    let (planner, coder) = (wrapper(&e, &t, "planner"), wrapper(&e, &t, "coder"));
    coder.read(&["policy-7", "ticket-42"]);
    planner.written(&["policy-7", "ticket-42"], &[]).await;

    let found = coder.check(&["fix-1"], &["policy-7"]).unwrap();
    assert!(found.stale_writes.is_empty());
    assert_eq!(found.stale_reads.len(), 1);
    assert_eq!(found.stale_reads[0].entity, ent("policy-7"));
    assert_eq!(e.fail_open().counters().stale_reads(), 1);

    let found = coder.check(&["ticket-42"], &["ticket-42"]).unwrap();
    assert_eq!(found.stale_writes.len(), 1);
    assert!(found.stale_reads.is_empty(), "checked once, as a write");
}

// --- Protect mode -------------------------------------------------------------------------------

#[tokio::test]
async fn protect_mode_refuses_until_the_session_reads_again() {
    let (e, t) = (engine(), tenant("protect"));
    let (planner, coder) = (wrapper(&e, &t, "planner"), wrapper(&e, &t, "coder"));
    coder.read(&["ticket-42", "policy-7"]);
    planner.written(&["ticket-42", "policy-7"], &[]).await;

    match coder.check(&["ticket-42"], &["policy-7"]) {
        Err(ApiError::StaleWrite { writes, reads }) => {
            assert_eq!(writes.len(), 1);
            assert_eq!(writes[0].entity, ent("ticket-42"));
            assert_eq!(reads.len(), 1);
            assert_eq!(reads[0].entity, ent("policy-7"));
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    assert_eq!(e.fail_open().counters().stale_refused(), 1);

    coder.read(&["ticket-42", "policy-7"]);
    assert_eq!(
        coder.check(&["ticket-42"], &["policy-7"]).unwrap(),
        Checked::default()
    );
}

// --- Unchecked entities (C2) --------------------------------------------------------------------

#[tokio::test]
async fn a_teammates_entity_never_read_is_unchecked_and_counted_once_written() {
    let (e, t) = (engine(), tenant("protect"));
    let (planner, coder) = (wrapper(&e, &t, "planner"), wrapper(&e, &t, "coder"));
    planner.written(&["ticket-42"], &[]).await;

    let found = coder.check(&["ticket-42", "fresh"], &[]).unwrap();
    assert_eq!(
        found.unchecked,
        vec![ent("ticket-42")],
        "reported, never refused"
    );
    let c = e.fail_open().counters();
    assert_eq!(
        c.unchecked_writes(),
        0,
        "not counted until the write is applied"
    );

    coder.written(&["ticket-42", "fresh"], &[]).await;
    assert_eq!((c.unchecked_writes(), c.unchecked_entities()), (1, 1));
}

#[tokio::test]
async fn off_mode_checks_and_counts_nothing_but_still_records_writes() {
    let (e, t) = (engine(), tenant("off"));
    let (planner, coder) = (wrapper(&e, &t, "planner"), wrapper(&e, &t, "coder"));
    coder.read(&["ticket-42"]);
    planner.written(&["ticket-42"], &[]).await;
    assert_eq!(
        coder.check(&["ticket-42"], &[]).unwrap(),
        Checked::default()
    );
    coder.written(&["ticket-42"], &[]).await;
    let c = e.fail_open().counters();
    assert_eq!((c.stale_writes(), c.unchecked_writes()), (0, 0));
    assert!(e.sessions().last_write(&t.id, &sid("coder")) > 0);
}

// --- One ledger for both paths, and BAiD's cache --------------------------------------------

#[tokio::test]
async fn a_wrappers_write_is_seen_by_a_proxy_remember_and_the_other_way_round() {
    let (e, t) = (engine(), tenant("shadow"));
    // Proxy reader, wrapper writer.
    e.recall(&t, about("coder", "ticket-42")).await.unwrap();
    wrapper(&e, &t, "planner")
        .written(&["ticket-42"], &[])
        .await;
    let r = e
        .remember(&t, &sid("coder"), note("root cause: CSS", "ticket-42"))
        .await
        .unwrap();
    assert_eq!(r.stale_writes.len(), 1);
    assert_eq!(r.stale_writes[0].by, sid("planner"));

    // Wrapper reader, proxy writer.
    let reviewer = wrapper(&e, &t, "reviewer");
    reviewer.read(&["ticket-42"]);
    e.remember(&t, &sid("planner"), note("needs a repro", "ticket-42"))
        .await
        .unwrap();
    let found = reviewer.check(&["ticket-42"], &[]).unwrap();
    assert_eq!(found.stale_writes.len(), 1);
    assert_eq!(found.stale_writes[0].by, sid("planner"));
}

#[tokio::test]
async fn a_reported_write_invalidates_baids_cached_recalls() {
    let (e, t) = (engine(), tenant("shadow"));
    e.recall(&t, about("coder", "ticket-42")).await.unwrap();
    let again = e.recall(&t, about("coder", "ticket-42")).await.unwrap();
    assert_eq!(again.outcome, CacheOutcome::Hit);

    wrapper(&e, &t, "planner")
        .written(&["ticket-42"], &[])
        .await;
    let after = e.recall(&t, about("coder", "ticket-42")).await.unwrap();
    assert_eq!(
        after.outcome,
        CacheOutcome::Miss,
        "the store changed under the cache"
    );
}

#[tokio::test]
async fn a_reported_write_raises_the_read_your_writes_floor() {
    let (e, t) = (engine(), tenant("shadow"));
    assert_eq!(e.sessions().last_write(&t.id, &sid("planner")), 0);
    wrapper(&e, &t, "planner")
        .written(&["ticket-42"], &[])
        .await;
    assert!(e.sessions().last_write(&t.id, &sid("planner")) > 0);
}

#[tokio::test]
async fn a_read_report_opens_the_session_and_ending_it_forgets_the_view() {
    let (e, t) = (engine(), tenant("shadow"));
    let coder = wrapper(&e, &t, "coder");
    coder.read(&["ticket-42"]);
    assert_eq!(e.sessions().len(), 1);
    wrapper(&e, &t, "planner")
        .written(&["ticket-42"], &[])
        .await;
    assert_eq!(
        coder.check(&["ticket-42"], &[]).unwrap().stale_writes.len(),
        1
    );

    e.end_session(&t, &sid("coder"));
    let found = coder.check(&["ticket-42"], &[]).unwrap();
    assert!(found.stale_writes.is_empty());
    assert_eq!(
        found.unchecked,
        vec![ent("ticket-42")],
        "a new view saw nothing"
    );
}

// --- Limits ---------------------------------------------------------------------------------------

#[tokio::test]
async fn reports_outside_the_limits_are_invalid() {
    let (e, t) = (engine(), tenant("shadow"));
    let s = sid("coder");
    let many = |n: usize| -> Vec<EntityId> { (0..n).map(|i| ent(&format!("e{i}"))).collect() };
    let invalid = |r: Result<(), ApiError>| matches!(r, Err(ApiError::InvalidArgument(_)));

    assert!(invalid(e.ledger_read(&t, &s, &[])));
    assert!(invalid(e.ledger_read(
        &t,
        &s,
        &many(MAX_LEDGER_READ_ENTITIES + 1)
    )));
    e.ledger_read(&t, &s, &many(MAX_LEDGER_READ_ENTITIES))
        .unwrap();

    assert!(invalid(e.ledger_check(&t, &s, &[], &[], false).map(drop)));
    assert!(invalid(
        e.ledger_check(&t, &s, &many(65), &[], true).map(drop)
    ));
    assert!(invalid(
        e.ledger_check(&t, &s, &many(1), &many(65), false).map(drop)
    ));
    assert!(invalid(e.ledger_written(&t, &s, &[], &[], None).await));
    assert!(invalid(
        e.ledger_written(&t, &s, &many(1), &many(65), None).await
    ));
    assert_eq!(
        e.sessions().last_write(&t.id, &s),
        0,
        "nothing was recorded"
    );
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

#[tokio::test]
async fn over_http_a_stale_check_is_a_409_and_nothing_is_recorded() {
    let app = app("protect").await;
    let read = json!({ "session_id": "coder", "entities": ["ticket-42"] });
    assert_eq!(
        post(&app, "/v1/ledger/reads", read.clone()).await.0,
        StatusCode::NO_CONTENT
    );
    let planner = json!({ "session_id": "planner", "entities": ["ticket-42"] });
    assert_eq!(
        post(&app, "/v1/ledger/writes", planner).await.0,
        StatusCode::NO_CONTENT
    );

    let write = json!({ "session_id": "coder", "entities": ["ticket-42"] });
    let (status, body) = post(&app, "/v1/ledger/check", write.clone()).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], "stale_write");
    assert_eq!(body["error"]["retryable"], false);
    assert_eq!(body["error"]["stale_writes"][0]["entity"], "ticket-42");
    assert_eq!(body["error"]["stale_writes"][0]["by"], "planner");

    // Read again, and the same write passes.
    post(&app, "/v1/ledger/reads", read).await;
    let (status, body) = post(&app, "/v1/ledger/check", write).await;
    assert_eq!((status, body), (StatusCode::OK, json!({})));
}

#[tokio::test]
async fn over_http_shadow_findings_come_back_on_the_check() {
    let app = app("shadow").await;
    post(
        &app,
        "/v1/ledger/reads",
        json!({ "session_id": "coder", "entities": ["a"] }),
    )
    .await;
    post(
        &app,
        "/v1/ledger/writes",
        json!({ "session_id": "planner", "entities": ["a", "b"] }),
    )
    .await;
    let (status, body) = post(
        &app,
        "/v1/ledger/check",
        json!({ "session_id": "coder", "entities": ["a", "b"] }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["stale_writes"][0]["entity"], "a");
    assert_eq!(body["unchecked"], json!(["b"]));
    assert!(body.get("stale_reads").is_none(), "empty lists are omitted");

    let (status, body) = post(
        &app,
        "/v1/ledger/check",
        json!({ "session_id": "coder", "entities": ["fix-1"], "based_on": ["a"] }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["stale_reads"][0]["entity"], "a");
    assert_eq!(body["stale_reads"][0]["by"], "planner");
    assert!(body.get("stale_writes").is_none());
}

#[tokio::test]
async fn over_http_an_empty_report_is_a_400() {
    let app = app("shadow").await;
    for path in ["/v1/ledger/reads", "/v1/ledger/check", "/v1/ledger/writes"] {
        let (status, body) = post(&app, path, json!({ "session_id": "s", "entities": [] })).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {body}");
        assert_eq!(body["error"]["code"], "invalid_argument");
    }
}
