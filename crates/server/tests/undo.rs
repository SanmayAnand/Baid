//! Undo (ADR-020, plan P8): deleting a proxy write's item brings back the fact it buried;
//! undo refuses when later writes built on it, when the history no longer holds it, or while
//! another session's write is in flight, and `force` goes ahead and records what it went
//! over.

#![allow(clippy::unwrap_used)] // test file

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use adapters::Registry;
use async_trait::async_trait;
use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use axum::Router;
use baid_core::mock::MockBackend;
use baid_core::{
    AdapterId, Backend, BackendError, BackendQuery, BackendResult, Capabilities, Config, EntityId,
    Fact, Filters, Health, NodeId, RecallRequest, SessionId, TenantId, TokenBudget, WriteAck,
};
use cache::{RamStore, SystemClock, TierConfig};
use pack::TruncatingPacker;
use serde_json::{json, Value};
use server::audit::AuditLog;
use server::auth::Tenant;
use server::config::resolve_secrets;
use server::engine::{ConflictReason, Engine, Undo, UndoError, ADMIN_SESSION};
use server::history::{HistoryPath, UndoOutcome};
use server::http::{admin_router, public_router};
use server::state::State;
use session::Sessions;
use tower::ServiceExt;

fn acme() -> TenantId {
    TenantId::new("acme").unwrap()
}

fn tenant(guard: &str, extra: &str) -> Tenant {
    let config: Config = toml::from_str(&format!(
        "[[tenants]]\nid = \"acme\"\napi_key_env = \"K\"\nadapter = \"memory\"\nadapter_url = \"memory://\"\nguard = \"{guard}\"\n{extra}"
    ))
    .unwrap();
    config.validate().unwrap();
    Tenant {
        id: config.tenants[0].id.clone(),
        config: Arc::new(config.tenants[0].clone()),
    }
}

fn engine_on(backend: Arc<dyn Backend>) -> Engine {
    let store = RamStore::new(Arc::new(SystemClock));
    store.add_tenant(acme(), TierConfig::with_capacity(16 << 20));
    let mut reg = Registry::new();
    reg.insert(acme(), backend);
    Engine::new(
        Arc::new(store),
        reg,
        Arc::new(TruncatingPacker),
        Arc::new(Sessions::new()),
    )
}

fn engine() -> (Engine, Arc<MockBackend>) {
    let mock = MockBackend::new().shared();
    (engine_on(mock.clone()), mock)
}

fn sid(s: &str) -> SessionId {
    SessionId::new(s).unwrap()
}

fn ents(names: &[&str]) -> Vec<EntityId> {
    names.iter().map(|n| EntityId::new(n).unwrap()).collect()
}

fn fact(text: &str, entities: &[&str]) -> Fact {
    Fact {
        text: text.into(),
        entities: ents(entities),
        labels: vec![],
        as_of: None,
        idempotency_key: None,
    }
}

/// The texts `who` recalls about `entity`.
async fn read(e: &Engine, t: &Tenant, who: &str, entity: &str) -> Vec<String> {
    let req = RecallRequest {
        session: sid(who),
        query: entity.into(),
        budget: TokenBudget::default(),
        filters: Filters {
            entity_ids: ents(&[entity]),
            ..Filters::default()
        },
        max_staleness: None,
    };
    let r = e.recall(t, req).await.unwrap();
    r.packed.items.iter().map(|i| i.text.to_string()).collect()
}

async fn remember(e: &Engine, t: &Tenant, who: &str, text: &str, entity: &str) -> NodeId {
    e.remember(t, &sid(who), fact(text, &[entity]))
        .await
        .unwrap()
        .node
}

/// The lost update: planner and coder both read the task; the planner writes, then the
/// coder writes on its old view, burying the planner's fact.
async fn lost_update(e: &Engine, t: &Tenant) -> (NodeId, NodeId) {
    remember(e, t, "lead", "task-3: draft", "task-3").await;
    read(e, t, "planner", "task-3").await;
    read(e, t, "coder", "task-3").await;
    let planner = remember(e, t, "planner", "task-3: plan B", "task-3").await;
    let coder = remember(e, t, "coder", "task-3: code for plan A", "task-3").await;
    (planner, coder)
}

#[tokio::test]
async fn undoing_a_stale_write_brings_back_the_fact_it_buried() {
    let (e, _) = engine();
    let t = tenant("shadow", "");
    let (_, coder) = lost_update(&e, &t).await;
    let before = read(&e, &t, "planner", "task-3").await;
    assert!(before.iter().any(|x| x.contains("plan A")), "{before:?}");

    let Undo::Done {
        record,
        item,
        seq,
        forced,
        forced_over,
    } = e.undo(&t, &coder, false, false).await.unwrap()
    else {
        panic!("not done")
    };
    let undone = record.unwrap();
    assert_eq!(undone.session, sid("coder"));
    assert_eq!(
        &*item.text, "task-3: code for plan A",
        "the only copy, returned"
    );
    assert!(!forced && forced_over.is_empty());
    let seq = seq.unwrap();

    // The planner's fact is the newest again; the cached recall was invalidated.
    let now = read(&e, &t, "planner", "task-3").await;
    assert!(now.iter().any(|x| x.contains("plan B")), "{now:?}");
    assert!(now.iter().all(|x| !x.contains("plan A")), "{now:?}");

    // The history shows the undo, and the undone write points at it.
    let h = e.history().entity(&acme(), &ents(&["task-3"])[0], 20);
    let u = &h.records[0];
    assert_eq!(u.path, HistoryPath::Undo);
    assert_eq!(u.session, sid(ADMIN_SESSION));
    assert_eq!(u.seq, seq);
    assert_eq!(u.undoes, Some((Some(undone.seq), coder.clone())));
    assert_eq!(
        e.history().write(&acme(), undone.seq).unwrap().undone_by,
        Some(seq)
    );

    // The coder is behind now: its next write is reported stale, by the admin's undo.
    let again = e
        .remember(&t, &sid("coder"), fact("task-3: code again", &["task-3"]))
        .await
        .unwrap();
    assert_eq!(again.stale_writes.len(), 1);
    assert_eq!(again.stale_writes[0].by, sid(ADMIN_SESSION));

    // Undoing it again is answered, not repeated.
    let Undo::AlreadyUndone { by, .. } = e.undo(&t, &coder, false, false).await.unwrap() else {
        panic!("not already undone")
    };
    assert_eq!(by, seq);
    assert_eq!(e.history().undos(UndoOutcome::Done), 1);
}

#[tokio::test]
async fn later_writes_built_on_it_refuse_the_undo_until_forced() {
    let (e, mock) = engine();
    let t = tenant("protect", "");
    let lead = remember(&e, &t, "lead", "acme: plan A", "acme").await;
    // The reviewer read the lead's fact and wrote on it: built on it.
    read(&e, &t, "reviewer", "acme").await;
    let reviewer = e
        .remember(
            &t,
            &sid("reviewer"),
            fact("acme: plan A approved", &["acme"]),
        )
        .await
        .unwrap();

    // A dry run shows the conflict and deletes nothing.
    let Undo::DryRun {
        item,
        later,
        conflict,
        ..
    } = e.undo(&t, &lead, true, false).await.unwrap()
    else {
        panic!("not a dry run")
    };
    assert_eq!(&*item.text, "acme: plan A");
    assert_eq!(conflict.unwrap().reason, ConflictReason::Dependents);
    assert_eq!(later.len(), 1);
    assert!(later[0].built_on);
    assert_eq!(later[0].record.node.as_ref(), Some(&reviewer.node));
    assert!(mock.item_now(&acme(), &lead).is_some());

    let Err(UndoError::Conflict { conflict, later }) = e.undo(&t, &lead, false, false).await else {
        panic!("not refused")
    };
    assert_eq!(conflict.reason, ConflictReason::Dependents);
    assert!(
        conflict.message.contains("1 later write was made"),
        "{}",
        conflict.message
    );
    assert_eq!(later.len(), 1);
    assert!(mock.item_now(&acme(), &lead).is_some(), "nothing deleted");

    let Undo::Done {
        forced,
        forced_over,
        seq,
        ..
    } = e.undo(&t, &lead, false, true).await.unwrap()
    else {
        panic!("not done")
    };
    assert!(forced);
    let reviewer_seq = later[0].record.seq;
    assert_eq!(forced_over, [reviewer_seq]);
    let u = e.history().write(&acme(), seq.unwrap()).unwrap();
    assert_eq!(
        u.forced_over,
        [reviewer_seq],
        "recorded in the undo's own record"
    );
    assert!(mock.item_now(&acme(), &lead).is_none());
    assert_eq!(e.history().undos(UndoOutcome::Refused), 1);
    assert_eq!(e.history().undos(UndoOutcome::Forced), 1);
    assert_eq!(e.history().undos(UndoOutcome::Done), 0);
}

#[tokio::test]
async fn a_later_write_that_never_saw_it_is_listed_but_not_in_the_way() {
    let (e, _) = engine();
    let t = tenant("shadow", "");
    let (planner, coder) = lost_update(&e, &t).await;
    // Undo the planner's write: the coder's later write never saw it (it buried it).
    let Undo::DryRun {
        later, conflict, ..
    } = e.undo(&t, &planner, true, false).await.unwrap()
    else {
        panic!("not a dry run")
    };
    assert_eq!(conflict, None);
    assert_eq!(later.len(), 1);
    assert_eq!(later[0].record.node.as_ref(), Some(&coder));
    assert!(!later[0].built_on);
}

#[tokio::test]
async fn an_evicted_record_refuses_the_undo_and_force_still_works() {
    let (e, mock) = engine();
    let t = tenant("shadow", "history_max_records = 1");
    let old = remember(&e, &t, "a", "old fact", "x").await;
    remember(&e, &t, "b", "newer fact", "y").await;
    assert!(e.history().by_node(&acme(), &old).is_none(), "evicted");

    let Err(UndoError::Conflict { conflict, later }) = e.undo(&t, &old, false, false).await else {
        panic!("not refused")
    };
    assert_eq!(conflict.reason, ConflictReason::HistoryIncomplete);
    assert!(later.is_empty());
    let Undo::Done {
        record,
        forced,
        forced_over,
        item,
        ..
    } = e.undo(&t, &old, false, true).await.unwrap()
    else {
        panic!("not done")
    };
    assert!(record.is_none() && forced && forced_over.is_empty());
    assert_eq!(&*item.text, "old fact");
    assert!(mock.item_now(&acme(), &old).is_none());

    // An item neither the history nor the store knows.
    let unknown = NodeId::new("m999").unwrap();
    assert!(matches!(
        e.undo(&t, &unknown, false, true).await,
        Err(UndoError::NotFound(_))
    ));
    // One written outside BAiD (or before it started) is not in the history either.
    let outside = mock.seed(&acme(), "seeded fact", &["z"]);
    let Err(UndoError::Conflict { conflict, .. }) = e.undo(&t, &outside, false, false).await else {
        panic!("not refused")
    };
    assert_eq!(conflict.reason, ConflictReason::HistoryIncomplete);
}

#[tokio::test]
async fn a_write_in_flight_on_its_entities_refuses_the_undo() {
    let (e, _) = engine();
    let t = tenant("shadow", "");
    let node = remember(&e, &t, "lead", "k: v1", "k").await;
    let c = e
        .ledger_check(&t, &sid("wrapper"), &ents(&["k"]), &[], true)
        .unwrap();
    let Err(UndoError::Conflict { conflict, .. }) = e.undo(&t, &node, false, false).await else {
        panic!("not refused")
    };
    assert_eq!(conflict.reason, ConflictReason::WriteInFlight);
    assert!(conflict.message.contains("wrapper"), "{}", conflict.message);
    e.ledger_release(&t, &sid("wrapper"), &c.reservation.unwrap().id);
    assert!(matches!(
        e.undo(&t, &node, false, false).await.unwrap(),
        Undo::Done { .. }
    ));
}

/// The mock, without the `retract` capability.
struct NoRetract(Arc<MockBackend>);

#[async_trait]
impl Backend for NoRetract {
    fn id(&self) -> AdapterId {
        self.0.id()
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }
    async fn query_batch(
        &self,
        t: &TenantId,
        q: &[BackendQuery],
    ) -> Result<Vec<BackendResult>, BackendError> {
        self.0.query_batch(t, q).await
    }
    async fn write(&self, t: &TenantId, f: &Fact) -> Result<WriteAck, BackendError> {
        self.0.write(t, f).await
    }
    async fn health(&self) -> Health {
        Health::Up
    }
}

#[tokio::test]
async fn a_backend_that_cannot_delete_is_not_supported() {
    let e = engine_on(Arc::new(NoRetract(MockBackend::new().shared())));
    let t = tenant("shadow", "");
    let node = remember(&e, &t, "a", "x", "x").await;
    assert!(matches!(
        e.undo(&t, &node, false, true).await,
        Err(UndoError::NotSupported)
    ));
}

#[tokio::test]
async fn a_failed_delete_keeps_the_record_and_is_not_counted() {
    let (e, mock) = engine();
    let t = tenant("shadow", "");
    let node = remember(&e, &t, "a", "x", "x").await;
    mock.fail_next(BackendError::Unavailable("down".into()));
    let Err(UndoError::Api(err)) = e.undo(&t, &node, false, false).await else {
        panic!("not a backend error")
    };
    assert_eq!(err.code(), "backend_unavailable");
    assert!(mock.item_now(&acme(), &node).is_some());
    let r = e.history().by_node(&acme(), &node).unwrap();
    assert_eq!(r.undone_by, None);
    assert_eq!(e.history().undos(UndoOutcome::Done), 0);
}

#[tokio::test]
async fn an_undo_always_leaves_an_audit_line() {
    static N: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "baid-undo-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let (log, writer) = AuditLog::channel(dir.clone(), 30, 64);
    let (e, _) = engine();
    let e = e.with_audit(log); // `[audit] writes` off
    let t = tenant("shadow", "");
    let node = remember(&e, &t, "a", "secret text", "x").await;
    e.undo(&t, &node, false, false).await.unwrap();
    writer.flush(e.fail_open().counters()).await;
    let file = server::audit::day_file(&dir, &acme(), server::audit::today());
    let text = std::fs::read_to_string(&file).unwrap();
    let line: Value = serde_json::from_str(text.trim()).unwrap();
    assert_eq!(line["path"], "undo");
    assert_eq!(line["session"], ADMIN_SESSION);
    assert_eq!(line["node"], node.as_str());
    assert_eq!(line["undone"]["session"], "a");
    assert_eq!(line["forced"], false);
    assert!(!text.contains("secret text"), "never the fact's text");
    let report = server::audit::report::build(
        &dir,
        &acme(),
        server::audit::today(),
        server::audit::today(),
    )
    .unwrap();
    assert_eq!(report.undos, 1);
    assert_eq!(report.total.events, 0);
    assert_eq!(report.unreadable_lines, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

// --- Over HTTP, on the admin listener --------------------------------------------------------

const KEY: &str = "undo-key-0123456789";

async fn apps() -> (Router, Router) {
    let config: Config = toml::from_str(
        "[[tenants]]\nid = \"acme\"\napi_key_env = \"K\"\nadapter = \"memory\"\nadapter_url = \"memory://\"\n",
    )
    .unwrap();
    let env: HashMap<&str, &str> = [("K", KEY)].into();
    let secrets = resolve_secrets(&config, |k| env.get(k).map(|v| v.to_string())).unwrap();
    let state = State::build(config, secrets).await.unwrap();
    (public_router(state.clone()), admin_router(state))
}

async fn call(app: &Router, path: &str, body: Value, auth: bool) -> (StatusCode, Value) {
    let mut req = Request::builder()
        .method("POST")
        .uri(path)
        .header("content-type", "application/json");
    if auth {
        req = req.header("authorization", format!("Bearer {KEY}"));
    }
    let resp = app
        .clone()
        .oneshot(req.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 1 << 20).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn the_admin_listener_answers_undo_and_the_public_api_has_none() {
    let (public, admin) = apps().await;
    let remember =
        |who: &str, text: &str| json!({ "session_id": who, "text": text, "entities": ["task-3"] });
    let (_, lead) = call(&public, "/v1/remember", remember("lead", "plan A"), true).await;
    let (s, _) = call(
        &public,
        "/v1/recall",
        json!({ "session_id": "reviewer", "query": "plan", "entity_ids": ["task-3"] }),
        true,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    let (_, reviewer) = call(
        &public,
        "/v1/remember",
        remember("reviewer", "plan A ok"),
        true,
    )
    .await;
    let node = lead["id"].clone();

    let (s, dry) = call(
        &admin,
        "/undo/acme",
        json!({ "node": node, "dry_run": true }),
        false,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{dry}");
    assert_eq!(dry["dry_run"], true);
    assert_eq!(dry["item"]["text"], "plan A");
    assert_eq!(dry["undone"]["session"], "lead");
    assert_eq!(dry["conflict"]["reason"], "dependents");
    assert_eq!(dry["later"][0]["node"], reviewer["id"]);
    assert_eq!(dry["later"][0]["built_on"], true);
    assert!(dry["since"].is_string());

    let (s, refused) = call(&admin, "/undo/acme", json!({ "node": node }), false).await;
    assert_eq!(s, StatusCode::CONFLICT, "{refused}");
    assert_eq!(refused["error"]["code"], "undo_conflict");
    assert_eq!(refused["error"]["reason"], "dependents");
    assert_eq!(refused["error"]["retryable"], false);
    assert_eq!(refused["error"]["later"][0]["built_on"], true);

    let (s, done) = call(
        &admin,
        "/undo/acme",
        json!({ "node": node, "force": true }),
        false,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{done}");
    assert_eq!(done["item"]["text"], "plan A");
    assert_eq!(done["forced"], true);
    assert_eq!(done["forced_over"].as_array().unwrap().len(), 1);
    assert!(done["seq"].is_u64());

    let (s, again) = call(&admin, "/undo/acme", json!({ "node": node }), false).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(again["already_undone"], true);
    assert_eq!(again["seq"], done["seq"]);
    assert!(again.get("item").is_none(), "the text was returned once");

    // The undo shows in the entity's history on the public API.
    let req = Request::builder()
        .uri("/v1/entities/task-3/history")
        .header("authorization", format!("Bearer {KEY}"))
        .body(Body::empty())
        .unwrap();
    let resp = public.clone().oneshot(req).await.unwrap();
    let h: Value =
        serde_json::from_slice(&to_bytes(resp.into_body(), 1 << 20).await.unwrap()).unwrap();
    assert_eq!(h["writes"][0]["path"], "undo");
    assert_eq!(h["writes"][0]["undoes"]["node"], node);
    assert_eq!(h["writes"][2]["undone_by"], done["seq"]);

    for (path, body, status, code) in [
        ("/undo/nobody", json!({ "node": "m1" }), 404, "not_found"),
        ("/undo/acme", json!({ "node": "m999" }), 404, "not_found"),
        (
            "/undo/acme",
            json!({ "node": "m1", "tenant": "x" }),
            400,
            "invalid_argument",
        ),
        (
            "/undo/acme",
            json!({ "dry_run": true }),
            400,
            "invalid_argument",
        ),
        ("/undo/acme", json!({ "node": "" }), 400, "invalid_argument"),
    ] {
        let (s, e) = call(&admin, path, body.clone(), false).await;
        assert_eq!(s.as_u16(), status, "{path} {body}: {e}");
        assert_eq!(e["error"]["code"], code, "{path} {body}");
    }
    let (s, _) = call(&public, "/undo/acme", json!({ "node": node }), true).await;
    assert_eq!(s, StatusCode::NOT_FOUND, "no undo on the public API");
}
