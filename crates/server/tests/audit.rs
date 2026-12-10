//! The audit log (ADR-016, plan P1): events written through the public API, read back on
//! the admin listener as raw lines and as the report; the queue and write failures that
//! drop events; retention; and the writer task.

#![allow(clippy::unwrap_used)] // test file

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use axum::Router;
use baid_core::{Config, GuardMode, SessionId, TenantId};
use serde_json::{json, Value};
use server::audit::report::Report;
use server::audit::{day_file, parse_day, today, AuditLog, DropReason, Event, Outcome, WritePath};
use server::config::resolve_secrets;
use server::failopen::Counters;
use server::http::{admin_router, public_router};
use server::state::{AppState, State};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const ACME: &str = "acme-key-0123456789";
const GLOBEX: &str = "globex-key-0123456789";

/// A fresh directory under the system temp dir, removed when dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static N: AtomicUsize = AtomicUsize::new(0);
        let p = std::env::temp_dir().join(format!(
            "baid-audit-{name}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&p);
        TempDir(p)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn state(audit_dir: Option<&std::path::Path>) -> AppState {
    let audit = audit_dir
        .map(|d| format!("[audit]\ndir = {:?}\n", d.display().to_string()))
        .unwrap_or_default();
    let config: Config = toml::from_str(&format!(
        r#"
{audit}
[[tenants]]
id = "acme"
api_key_env = "K_ACME"
adapter = "memory"
adapter_url = "memory://"
guard = "shadow"

[[tenants]]
id = "globex"
api_key_env = "K_GLOBEX"
adapter = "memory"
adapter_url = "memory://"
guard = "protect"
"#
    ))
    .unwrap();
    config.validate().unwrap();
    let env: HashMap<&str, &str> = [("K_ACME", ACME), ("K_GLOBEX", GLOBEX)].into();
    let secrets = resolve_secrets(&config, |k| env.get(k).map(|v| v.to_string())).unwrap();
    State::build(config, secrets).await.unwrap()
}

async fn post(app: &Router, key: &str, path: &str, body: Value) -> StatusCode {
    let req = Request::builder()
        .method("POST")
        .uri(path)
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {key}"))
        .body(Body::from(body.to_string()))
        .unwrap();
    app.clone().oneshot(req).await.unwrap().status()
}

async fn get(app: &Router, path: &str) -> (StatusCode, Option<String>, String) {
    let req = Request::builder().uri(path).body(Body::empty()).unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let ctype = resp
        .headers()
        .get("content-type")
        .map(|v| v.to_str().unwrap().to_owned());
    let bytes = to_bytes(resp.into_body(), 1 << 22).await.unwrap();
    (status, ctype, String::from_utf8(bytes.to_vec()).unwrap())
}

fn remember(session: &str, text: &str, entities: &[&str]) -> Value {
    json!({ "session_id": session, "text": text, "entities": entities })
}

fn recall(session: &str, entity: &str) -> Value {
    json!({ "session_id": session, "query": "anything", "entity_ids": [entity] })
}

fn ledger(session: &str, entities: &[&str]) -> Value {
    json!({ "session_id": session, "entities": entities })
}

async fn flush(state: &AppState) {
    state
        .audit_writer()
        .unwrap()
        .flush(state.engine.fail_open().counters())
        .await;
}

/// Shadow tenant `acme`: one write of each kind with a finding, and clean writes between.
async fn acme_writes(public: &Router) {
    let ok = StatusCode::OK;
    let nc = StatusCode::NO_CONTENT;
    // Clean: the first write of ticket-42.
    let r = remember("planner", "SECRET-FACT planner", &["ticket-42"]);
    assert_eq!(post(public, ACME, "/v1/remember", r).await, ok);
    // 1. Unchecked: the coder never read what the planner wrote.
    let r = remember("coder", "SECRET-FACT coder", &["ticket-42"]);
    assert_eq!(post(public, ACME, "/v1/remember", r).await, ok);
    // 2. Stale write, applied (shadow): the reviewer read, then the coder wrote again.
    let r = recall("reviewer", "ticket-42");
    assert_eq!(post(public, ACME, "/v1/recall", r).await, ok);
    let r = remember("coder", "SECRET-FACT coder again", &["ticket-42"]);
    assert_eq!(post(public, ACME, "/v1/remember", r).await, ok);
    let r = remember("reviewer", "SECRET-FACT reviewer", &["ticket-42"]);
    assert_eq!(post(public, ACME, "/v1/remember", r).await, ok);
    // 3. Stale read: r relied on ticket-7, which q changed after r read it.
    let r = remember("q", "SECRET-FACT q", &["ticket-7"]);
    assert_eq!(post(public, ACME, "/v1/remember", r).await, ok);
    let r = recall("r", "ticket-7");
    assert_eq!(post(public, ACME, "/v1/recall", r).await, ok);
    let r = remember("q", "SECRET-FACT q again", &["ticket-7"]);
    assert_eq!(post(public, ACME, "/v1/remember", r).await, ok);
    let r = json!({ "session_id": "r", "text": "SECRET-FACT r", "entities": ["ticket-8"], "based_on": ["ticket-7"] });
    assert_eq!(post(public, ACME, "/v1/remember", r).await, ok);
    // 4. A write naming no entity.
    let r = remember("loner", "SECRET-FACT loner", &[]);
    assert_eq!(post(public, ACME, "/v1/remember", r).await, ok);
    // 5. Wrapper: w1 read doc-1, w2 wrote it, w1's check finds the stale write (reported);
    //    w1's write report is then clean.
    assert_eq!(
        post(public, ACME, "/v1/ledger/reads", ledger("w1", &["doc-1"])).await,
        nc
    );
    assert_eq!(
        post(public, ACME, "/v1/ledger/writes", ledger("w2", &["doc-1"])).await,
        nc
    );
    assert_eq!(
        post(public, ACME, "/v1/ledger/check", ledger("w1", &["doc-1"])).await,
        ok
    );
    assert_eq!(
        post(public, ACME, "/v1/ledger/writes", ledger("w1", &["doc-1"])).await,
        nc
    );
    // 6. Wrapper, unchecked: w3 writes doc-1 without ever reading it.
    assert_eq!(
        post(public, ACME, "/v1/ledger/writes", ledger("w3", &["doc-1"])).await,
        nc
    );
}

/// Protect tenant `globex`: a remember refused twice, a wrapper check refused once.
async fn globex_writes(public: &Router) {
    let ok = StatusCode::OK;
    let r = remember("seed", "SECRET-FACT seed", &["t-1"]);
    assert_eq!(post(public, GLOBEX, "/v1/remember", r).await, ok);
    for s in ["a", "b"] {
        assert_eq!(
            post(public, GLOBEX, "/v1/recall", recall(s, "t-1")).await,
            ok
        );
    }
    let r = remember("b", "SECRET-FACT b", &["t-1"]);
    assert_eq!(post(public, GLOBEX, "/v1/remember", r).await, ok);
    for _ in 0..2 {
        let r = remember("a", "SECRET-FACT a", &["t-1"]);
        assert_eq!(
            post(public, GLOBEX, "/v1/remember", r).await,
            StatusCode::CONFLICT
        );
    }
    let nc = StatusCode::NO_CONTENT;
    assert_eq!(
        post(public, GLOBEX, "/v1/ledger/reads", ledger("c", &["t-2"])).await,
        nc
    );
    assert_eq!(
        post(public, GLOBEX, "/v1/ledger/writes", ledger("d", &["t-2"])).await,
        nc
    );
    assert_eq!(
        post(public, GLOBEX, "/v1/ledger/check", ledger("c", &["t-2"])).await,
        StatusCode::CONFLICT
    );
}

fn report(body: &str) -> Report {
    serde_json::from_str(body).unwrap()
}

#[tokio::test]
async fn events_and_report_match_the_writes_made() {
    let dir = TempDir::new("e2e");
    let state = state(Some(&dir.0)).await;
    let public = public_router(state.clone());
    let admin = admin_router(state.clone());
    acme_writes(&public).await;
    globex_writes(&public).await;
    flush(&state).await;

    // Raw lines: one per write with a finding, no fact text.
    let (s, ctype, body) = get(&admin, "/audit/acme/events").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(ctype.as_deref(), Some("application/x-ndjson"));
    assert!(!body.contains("SECRET-FACT"), "{body}");
    let lines: Vec<Value> = body
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let kinds: Vec<(String, String)> = lines
        .iter()
        .map(|l| {
            (
                l["path"].as_str().unwrap().to_owned(),
                l["outcome"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    let k = |p: &str, o: &str| (p.to_owned(), o.to_owned());
    assert_eq!(
        kinds,
        [
            k("remember", "written"),
            k("remember", "written"),
            k("remember", "written"),
            k("remember", "written"),
            k("check", "reported"),
            k("report", "written"),
        ],
        "{body}"
    );
    assert_eq!(lines[0]["unchecked"], json!(["ticket-42"]));
    assert_eq!(lines[1]["stale_writes"][0]["entity"], "ticket-42");
    assert_eq!(lines[1]["stale_writes"][0]["by"], "coder");
    assert_eq!(lines[1]["stale_writes"][0]["state"], "confirmed");
    assert_eq!(lines[1]["session"], "reviewer");
    assert_eq!(lines[1]["guard"], "shadow");
    assert_eq!(lines[2]["stale_reads"][0]["entity"], "ticket-7");
    assert_eq!(lines[3]["named_none"], true);
    assert_eq!(lines[4]["stale_writes"][0]["by"], "w2");
    assert_eq!(lines[5]["unchecked"], json!(["doc-1"]));
    let at = lines[0]["at"].as_str().unwrap();
    assert!(at.ends_with('Z') && at.len() == 24, "{at}");

    // The report counts them.
    let (s, _, body) = get(&admin, "/audit/acme/report").await;
    assert_eq!(s, StatusCode::OK, "{body}");
    let r = report(&body);
    assert_eq!(r.tenant, "acme");
    assert_eq!(r.days.len(), 7, "a week by default");
    assert_eq!(r.to, server::audit::day_name(today()));
    assert_eq!(r.total.events, 6);
    assert_eq!(
        (
            r.total.stale_writes.written,
            r.total.stale_writes.reported,
            r.total.stale_writes.refused
        ),
        (1, 1, 0)
    );
    assert_eq!(r.total.stale_reads.written, 1);
    assert_eq!(
        r.total.unchecked_writes, 3,
        "remember, write report, no entity"
    );
    assert_eq!(r.days.last().unwrap().counts, r.total, "all today");
    assert_eq!(r.unreadable_lines, 0);
    let ids = |v: &[server::audit::report::Top]| {
        let mut ids: Vec<String> = v.iter().map(|t| t.id.clone()).collect();
        ids.sort();
        ids
    };
    assert_eq!(ids(&r.top_entities), ["doc-1", "ticket-42", "ticket-7"]);
    assert_eq!(ids(&r.top_sessions), ["r", "reviewer", "w1"]);

    // Protect: each refusal is an event, the retry too.
    let (_, _, body) = get(&admin, "/audit/globex/report").await;
    let r = report(&body);
    assert_eq!(r.total.events, 3);
    assert_eq!(r.total.stale_writes.refused, 3);
    assert_eq!(r.total.unchecked_writes, 0);
    assert_eq!(r.top_sessions[0].id, "a");
    assert_eq!(
        (r.top_sessions[0].stale_writes, r.top_sessions[0].refused),
        (2, 2)
    );
    assert_eq!(r.top_entities[0].id, "t-1");
    let (_, _, body) = get(&admin, "/audit/globex/events").await;
    let paths: Vec<Value> = body
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap()["path"].clone())
        .collect();
    assert_eq!(
        paths,
        [json!("remember"), json!("remember"), json!("check")]
    );

    // The counter matches the lines written.
    let c = state.engine.fail_open().counters();
    assert_eq!(c.audit_events(), 9);
    assert_eq!(c.audit_dropped(DropReason::QueueFull), 0);
    let (_, _, metrics) = get(&admin, "/metrics").await;
    assert!(metrics.contains("baid_audit_events_total 9"), "{metrics}");
    assert!(
        metrics.contains("baid_audit_dropped_total{reason=\"queue_full\"} 0"),
        "{metrics}"
    );
}

#[tokio::test]
async fn admin_errors() {
    let off = state(None).await;
    let admin = admin_router(off.clone());
    let (s, _, body) = get(&admin, "/audit/acme/report").await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    assert!(body.contains("the audit log is off"), "{body}");
    let public = public_router(off);
    acme_writes(&public).await; // nothing to write to: no effect on requests

    let dir = TempDir::new("errors");
    let on = state(Some(&dir.0)).await;
    let admin = admin_router(on.clone());
    for (path, status, text) in [
        (
            "/audit/nobody/report",
            StatusCode::NOT_FOUND,
            "no such tenant",
        ),
        (
            "/audit/a%2Fb/events",
            StatusCode::NOT_FOUND,
            "no such tenant",
        ),
        (
            "/audit/acme/report?from=2026-1-01",
            StatusCode::BAD_REQUEST,
            "YYYY-MM-DD",
        ),
        (
            "/audit/acme/report?from=2026-12-02&to=2026-12-01",
            StatusCode::BAD_REQUEST,
            "after",
        ),
        (
            "/audit/acme/events?from=2026-01-01&to=2026-12-01",
            StatusCode::BAD_REQUEST,
            "at most 30 days",
        ),
        (
            "/audit/acme/report?since=x",
            StatusCode::BAD_REQUEST,
            "since",
        ),
    ] {
        let (s, _, body) = get(&admin, path).await;
        assert_eq!(s, status, "{path}: {body}");
        assert!(body.contains(text), "{path}: {body}");
    }
    // No events yet: empty, not an error.
    let (s, _, body) = get(&admin, "/audit/acme/events").await;
    assert_eq!((s, body.as_str()), (StatusCode::OK, ""));
    let (s, _, _) = get(&public_router(on), "/audit/acme/events").await;
    assert_eq!(s, StatusCode::NOT_FOUND, "admin listener only");
}

fn event(session: &str) -> Event {
    Event::new(
        WritePath::Remember,
        &SessionId::new(session).unwrap(),
        GuardMode::Shadow,
        Outcome::Written,
        &[],
        &[],
        &[],
        true,
    )
    .unwrap()
}

fn acme() -> TenantId {
    TenantId::new("acme").unwrap()
}

#[tokio::test]
async fn a_full_queue_drops_and_counts() {
    let dir = TempDir::new("full");
    let counters = Counters::default();
    let (log, writer) = AuditLog::channel(dir.0.clone(), 30, 2);
    for s in ["s1", "s2", "s3", "s4"] {
        log.record(&acme(), event(s), &counters);
    }
    assert_eq!(counters.audit_dropped(DropReason::QueueFull), 2);
    writer.flush(&counters).await;
    assert_eq!(counters.audit_events(), 2);
    let text = std::fs::read_to_string(day_file(&dir.0, &acme(), today())).unwrap();
    assert_eq!(text.lines().count(), 2);
    assert!(text.contains("\"s1\"") && text.contains("\"s2\""), "{text}");
}

#[tokio::test]
async fn a_failed_append_drops_and_counts_then_recovers() {
    let dir = TempDir::new("fail");
    std::fs::create_dir_all(&dir.0).unwrap();
    // A file where the tenant's directory should be: every append fails.
    std::fs::write(dir.0.join("acme"), b"in the way").unwrap();
    let counters = Counters::default();
    let (log, writer) = AuditLog::channel(dir.0.clone(), 30, 16);
    log.record(&acme(), event("s1"), &counters);
    log.record(&acme(), event("s2"), &counters);
    writer.flush(&counters).await;
    assert_eq!(counters.audit_dropped(DropReason::WriteError), 2);
    assert_eq!(counters.audit_events(), 0);

    std::fs::remove_file(dir.0.join("acme")).unwrap();
    log.record(&acme(), event("s3"), &counters);
    writer.flush(&counters).await;
    assert_eq!(counters.audit_events(), 1, "the next batch is written");
}

#[tokio::test]
async fn a_line_cut_short_is_ended_and_skipped() {
    let dir = TempDir::new("cut");
    let file = day_file(&dir.0, &acme(), today());
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, b"{\"path\":\"remember\",\"sess").unwrap();
    let counters = Counters::default();
    let (log, writer) = AuditLog::channel(dir.0.clone(), 30, 16);
    log.record(&acme(), event("s1"), &counters);
    writer.flush(&counters).await;
    let r = server::audit::report::build(&dir.0, &acme(), today(), today()).unwrap();
    assert_eq!(r.unreadable_lines, 1);
    assert_eq!(r.total.events, 1);
    assert_eq!(r.total.unchecked_writes, 1);
}

#[tokio::test]
async fn files_past_retention_are_deleted_whole() {
    let dir = TempDir::new("retention");
    let (_log, writer) = AuditLog::channel(dir.0.clone(), 3, 16);
    let t = acme();
    for day in ["2026-12-07", "2026-12-08", "2026-12-09", "2026-12-10"] {
        let f = day_file(&dir.0, &t, parse_day(day).unwrap());
        std::fs::create_dir_all(f.parent().unwrap()).unwrap();
        std::fs::write(&f, b"{}\n").unwrap();
    }
    std::fs::write(dir.0.join("acme").join("notes.txt"), b"kept").unwrap();
    assert_eq!(writer.expire_as_of(parse_day("2026-12-10").unwrap()), 1);
    let mut left: Vec<String> = std::fs::read_dir(dir.0.join("acme"))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    left.sort();
    assert_eq!(
        left,
        [
            "2026-12-08.jsonl",
            "2026-12-09.jsonl",
            "2026-12-10.jsonl",
            "notes.txt"
        ]
    );
}

#[tokio::test]
async fn the_writer_task_writes_what_is_queued_before_it_stops() {
    let dir = TempDir::new("run");
    let counters = std::sync::Arc::new(Counters::default());
    let (log, writer) = AuditLog::channel(dir.0.clone(), 30, 1024);
    let stop = CancellationToken::new();
    let task = {
        let (writer, counters, stop) = (writer.clone(), counters.clone(), stop.clone());
        // spawn-ok: test task, joined below
        tokio::spawn(async move { writer.run(&counters, stop).await })
    };
    for i in 0..100 {
        log.record(&acme(), event(&format!("s{i}")), &counters);
    }
    stop.cancel();
    task.await.unwrap();
    assert_eq!(counters.audit_events(), 100);
    let text = std::fs::read_to_string(day_file(&dir.0, &acme(), today())).unwrap();
    assert_eq!(text.lines().count(), 100);
}

/// A `remember` whose backend call fails ambiguously is treated as written, so its event
/// says written; one the backend rejected was not written and leaves no event.
#[tokio::test]
async fn a_failed_remember_is_logged_only_if_it_may_have_been_applied() {
    use adapters::Registry;
    use baid_core::mock::MockBackend;
    use baid_core::{BackendError, EntityId, Fact, Filters, RecallRequest, TokenBudget};

    let dir = TempDir::new("failed");
    let config: Config = toml::from_str(
        "[[tenants]]\nid = \"acme\"\napi_key_env = \"K\"\nadapter = \"memory\"\nadapter_url = \"memory://\"\n",
    )
    .unwrap();
    let store = std::sync::Arc::new(cache::RamStore::new(std::sync::Arc::new(
        cache::SystemClock,
    )));
    store.add_tenant(acme(), cache::TierConfig::with_capacity(16 << 20));
    let mock = MockBackend::new().shared();
    let mut reg = Registry::new();
    reg.insert(acme(), mock.clone());
    let (log, writer) = AuditLog::channel(dir.0.clone(), 30, 64);
    let engine = server::engine::Engine::new(
        store,
        reg,
        std::sync::Arc::new(pack::TruncatingPacker),
        std::sync::Arc::new(session::Sessions::new()),
    )
    .with_audit(log);
    let t = server::auth::Tenant {
        id: acme(),
        config: std::sync::Arc::new(config.tenants[0].clone()),
    };
    let fact = |text: &str| Fact {
        text: text.into(),
        entities: vec![EntityId::new("plan").unwrap()],
        labels: vec![],
        as_of: None,
        idempotency_key: None,
    };
    let s = |n: &str| SessionId::new(n).unwrap();
    engine
        .remember(&t, &s("a"), fact("plan is gold"))
        .await
        .unwrap();
    // b and c both read the plan, then a changes it.
    for reader in ["b", "c"] {
        let req = RecallRequest {
            session: s(reader),
            query: "plan".into(),
            budget: TokenBudget::default(),
            filters: Filters {
                entity_ids: vec![EntityId::new("plan").unwrap()],
                ..Filters::default()
            },
            max_staleness: None,
        };
        engine.recall(&t, req).await.unwrap();
    }
    engine
        .remember(&t, &s("a"), fact("plan is platinum"))
        .await
        .unwrap();

    // c's stale write is rejected: not written, so no event. (Its release leaves an
    // assumed write, so b's write below is stale for c's number.)
    mock.fail_next(BackendError::Rejected("schema".into()));
    assert!(engine
        .remember(&t, &s("c"), fact("plan is tin"))
        .await
        .is_err());
    mock.fail_next(BackendError::Unavailable("connection reset".into()));
    assert!(engine
        .remember(&t, &s("b"), fact("plan is bronze"))
        .await
        .is_err());

    let counters = engine.fail_open().counters();
    writer.flush(counters).await;
    let r = server::audit::report::build(&dir.0, &acme(), today(), today()).unwrap();
    assert_eq!(r.total.events, 1, "{r:?}");
    assert_eq!(r.total.stale_writes.written, 1);
    assert_eq!(r.top_sessions[0].id, "b");
}
