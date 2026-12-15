//! The write history (ADR-020, plan P6): one record per applied write with the ledger's
//! view just before it, kept per tenant up to `history_max_records`, oldest evicted first.

#![allow(clippy::unwrap_used)] // test file

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use adapters::Registry;
use baid_core::mock::MockBackend;
use baid_core::{
    Backend, BackendError, Config, EntityId, Fact, Filters, RecallRequest, SessionId, TenantId,
    TokenBudget,
};
use cache::{RamStore, SystemClock, TierConfig};
use pack::TruncatingPacker;
use server::audit::AuditLog;
use server::auth::Tenant;
use server::engine::Engine;
use server::history::{HistoryPath, WriteRecord};
use session::{EntityView, Sessions};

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

fn engine_on(mock: Arc<MockBackend>) -> Engine {
    let store = RamStore::new(Arc::new(SystemClock));
    store.add_tenant(acme(), TierConfig::with_capacity(16 << 20));
    let mut reg = Registry::new();
    let backend: Arc<dyn Backend> = mock;
    reg.insert(acme(), backend);
    Engine::new(
        Arc::new(store),
        reg,
        Arc::new(TruncatingPacker),
        Arc::new(Sessions::new()),
    )
}

fn engine() -> Engine {
    engine_on(MockBackend::new().shared())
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

fn fact(text: &str, entities: &[&str]) -> Fact {
    Fact {
        text: text.into(),
        entities: ents(entities),
        labels: vec![],
        as_of: None,
        idempotency_key: None,
    }
}

async fn read(e: &Engine, t: &Tenant, who: &str, entity: &str) {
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
    e.recall(t, req).await.unwrap();
}

fn view<'a>(r: &'a WriteRecord, entity: &str) -> &'a EntityView {
    r.view(&ent(entity)).unwrap()
}

#[tokio::test]
async fn a_stale_remember_is_recorded_with_what_its_writer_had_seen() {
    let e = engine();
    let t = tenant("shadow", "");
    let lead = e
        .remember(&t, &sid("lead"), fact("task: draft", &["task"]))
        .await
        .unwrap();
    read(&e, &t, "planner", "task").await;
    read(&e, &t, "coder", "task").await;
    let planner = e
        .remember(&t, &sid("planner"), fact("task: plan", &["task"]))
        .await
        .unwrap();
    let coder = e
        .remember(&t, &sid("coder"), fact("task: code", &["task"]))
        .await
        .unwrap();
    assert_eq!(coder.stale_writes.len(), 1, "the setup makes a stale write");

    let h = e.history().entity(&acme(), &ent("task"), 20);
    assert!(h.complete && !h.more);
    let who: Vec<&str> = h.records.iter().map(|r| r.session.as_str()).collect();
    assert_eq!(who, ["coder", "planner", "lead"], "newest first");
    let [c, p, l] = [&h.records[0], &h.records[1], &h.records[2]];
    assert_eq!(c.path, HistoryPath::Remember);
    assert_eq!(c.node.as_ref(), Some(&coder.node));
    assert_eq!(p.node.as_ref(), Some(&planner.node));
    assert_eq!(l.node.as_ref(), Some(&lead.node));

    // The coder had seen the lead's write, and the planner's was newest: stale.
    let v = view(c, "task");
    assert_eq!(v.seen, Some(l.seq));
    assert_eq!(v.prev, Some((p.seq, sid("planner"))));
    assert!(v.stale(&c.session));
    assert_eq!(
        coder.stale_writes[0].latest, p.seq,
        "the finding names the same write"
    );
    // The planner had seen the lead's write, which was newest: not stale.
    assert_eq!(view(p, "task").seen, Some(l.seq));
    assert_eq!(view(p, "task").prev, Some((l.seq, sid("lead"))));
    assert!(!view(p, "task").stale(&p.session));
    // The first write: nothing before it, and the lead had never read the task.
    assert_eq!(view(l, "task").prev, None);
    assert_eq!(view(l, "task").seen, None);

    assert_eq!(
        e.history().by_node(&acme(), &planner.node).map(|r| r.seq),
        Some(p.seq)
    );
    let j = c.json();
    assert_eq!(j["entities"][0]["stale"], true, "{j}");
    assert_eq!(j["path"], "remember");
}

#[tokio::test]
async fn based_on_entities_are_recorded_with_their_own_view() {
    let e = engine();
    let t = tenant("shadow", "");
    e.remember(&t, &sid("lead"), fact("policy v1", &["policy"]))
        .await
        .unwrap();
    read(&e, &t, "coder", "policy").await;
    e.remember(&t, &sid("lead"), fact("policy v2", &["policy"]))
        .await
        .unwrap();
    let r = e
        .remember_based_on(
            &t,
            &sid("coder"),
            fact("fix per policy", &["fix"]),
            &ents(&["policy"]),
        )
        .await
        .unwrap();
    assert_eq!(r.stale_reads.len(), 1);
    let rec = e.history().by_node(&acme(), &r.node).unwrap();
    assert_eq!(rec.entities.len(), 1);
    assert_eq!(rec.based_on.len(), 1);
    assert!(rec.based_on[0].stale(&rec.session), "{:?}", rec.based_on);
    let policy = e.history().entity(&acme(), &ent("policy"), 20);
    assert_eq!(
        policy.records.len(),
        3,
        "relying on an entity puts the write in its chain"
    );
}

#[tokio::test]
async fn a_wrapper_report_keeps_the_view_from_its_reserving_check() {
    let e = engine();
    let t = tenant("shadow", "");
    let (coder, planner) = (sid("coder"), sid("planner"));
    e.ledger_read(&t, &coder, &ents(&["k"])).unwrap();
    let c = e
        .ledger_check(&t, &planner, &ents(&["k"]), &[], true)
        .unwrap();
    e.ledger_written(
        &t,
        &planner,
        &ents(&["k"]),
        &[],
        c.reservation.as_ref().map(|r| &r.id),
    )
    .await
    .unwrap();
    // The coder's check finds the planner's write, reserves anyway (shadow), and reports.
    let c = e
        .ledger_check(&t, &coder, &ents(&["k"]), &[], true)
        .unwrap();
    assert_eq!(c.stale_writes.len(), 1);
    let id = c.reservation.unwrap().id;
    e.ledger_written(&t, &coder, &ents(&["k"]), &[], Some(&id))
        .await
        .unwrap();

    let h = e.history().entity(&acme(), &ent("k"), 20);
    let [mine, theirs] = [&h.records[0], &h.records[1]];
    assert_eq!(mine.session, coder);
    assert_eq!(mine.path, HistoryPath::Report);
    assert_eq!(mine.node, None, "a wrapper write has no item id");
    let v = view(mine, "k");
    assert_eq!(
        v.prev,
        Some((theirs.seq, planner.clone())),
        "the view from the check, not the coder's own reservation"
    );
    assert!(v.stale(&coder));
    assert!(!view(theirs, "k").stale(&planner));
}

#[tokio::test]
async fn an_unreserved_report_takes_the_view_at_the_report() {
    let e = engine();
    let t = tenant("protect", "");
    let s = sid("w");
    e.ledger_read(&t, &s, &ents(&["k"])).unwrap();
    e.ledger_check(&t, &s, &ents(&["k"]), &[], false).unwrap();
    e.ledger_written(&t, &s, &ents(&["k"]), &[], None)
        .await
        .unwrap();
    let h = e.history().entity(&acme(), &ent("k"), 20);
    assert_eq!(h.records.len(), 1);
    assert_eq!(view(&h.records[0], "k").prev, None);
    assert!(view(&h.records[0], "k").seen.is_some());
}

#[tokio::test]
async fn refused_and_rejected_writes_leave_no_record_and_ambiguous_ones_have_no_node() {
    let mock = MockBackend::new().shared();
    let e = engine_on(Arc::clone(&mock));
    let t = tenant("protect", "");
    e.remember(&t, &sid("a"), fact("v1", &["x"])).await.unwrap();
    read(&e, &t, "b", "x").await;
    e.remember(&t, &sid("a"), fact("v2", &["x"])).await.unwrap();
    assert!(
        e.remember(&t, &sid("b"), fact("v3", &["x"])).await.is_err(),
        "refused"
    );
    assert_eq!(e.history().len(&acme()), 2);

    read(&e, &t, "c", "x").await;
    mock.fail_next(BackendError::Rejected("schema".into()));
    assert!(e.remember(&t, &sid("c"), fact("v4", &["x"])).await.is_err());
    assert_eq!(e.history().len(&acme()), 2, "rejected: not written");

    read(&e, &t, "c", "x").await;
    mock.fail_next(BackendError::Unavailable("reset".into()));
    assert!(e.remember(&t, &sid("c"), fact("v5", &["x"])).await.is_err());
    let h = e.history().entity(&acme(), &ent("x"), 20);
    assert_eq!(h.records.len(), 3, "may have been applied: recorded");
    assert_eq!(h.records[0].session, sid("c"));
    assert_eq!(h.records[0].node, None);
}

#[tokio::test]
async fn the_cap_is_per_tenant_and_marks_an_entitys_chain_incomplete() {
    let e = engine();
    let t = tenant("shadow", "history_max_records = 3");
    e.remember(&t, &sid("a"), fact("t1", &["task"]))
        .await
        .unwrap();
    e.remember(&t, &sid("a"), fact("t2", &["task"]))
        .await
        .unwrap();
    e.remember(&t, &sid("b"), fact("o1", &["other"]))
        .await
        .unwrap();
    assert!(e.history().entity(&acme(), &ent("task"), 20).complete);
    e.remember(&t, &sid("b"), fact("o2", &["other"]))
        .await
        .unwrap();
    assert_eq!(e.history().len(&acme()), 3);
    assert_eq!(e.history().evicted(&acme()), 1);
    assert_eq!(e.history().evictions(), 1);
    let task = e.history().entity(&acme(), &ent("task"), 20);
    assert_eq!(task.records.len(), 1);
    assert!(!task.complete, "t1 was evicted: {task:?}");
    assert!(e.history().entity(&acme(), &ent("other"), 20).complete);
    assert!(!e.history().entity(&acme(), &ent("never"), 20).complete);
}

#[tokio::test]
async fn nothing_is_kept_with_the_guard_off_or_a_cap_of_zero() {
    for (guard, extra) in [("off", ""), ("shadow", "history_max_records = 0")] {
        let e = engine();
        let t = tenant(guard, extra);
        e.remember(&t, &sid("a"), fact("x", &["x"])).await.unwrap();
        e.ledger_written(&t, &sid("w"), &ents(&["y"]), &[], None)
            .await
            .unwrap();
        assert!(e.history().is_empty(&acme()), "{guard} {extra}");
        assert_eq!(e.history().records(), 0);
    }
}

#[tokio::test]
async fn an_idempotent_replay_adds_no_record() {
    let e = engine();
    let t = tenant("shadow", "");
    let mut f = fact("x", &["x"]);
    f.idempotency_key = Some("k1".into());
    e.remember(&t, &sid("a"), f.clone()).await.unwrap();
    let again = e.remember(&t, &sid("a"), f).await.unwrap();
    assert!(again.replayed);
    assert_eq!(e.history().len(&acme()), 1);
}

#[tokio::test]
async fn audit_writes_copies_each_record_as_a_write_line() {
    static N: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "baid-history-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    for writes in [false, true] {
        let (log, writer) = AuditLog::channel(dir.clone(), 30, 64);
        let e = engine().with_audit(log.with_writes(writes));
        let t = tenant("shadow", "");
        let r = e.remember(&t, &sid("a"), fact("x", &["x"])).await.unwrap();
        writer.flush(e.fail_open().counters()).await;
        let file = server::audit::day_file(&dir, &acme(), server::audit::today());
        let text = std::fs::read_to_string(&file).unwrap_or_default();
        if !writes {
            assert!(text.is_empty(), "a clean write leaves no line: {text}");
            continue;
        }
        let line: serde_json::Value = serde_json::from_str(text.trim()).unwrap();
        assert_eq!(line["path"], "write");
        assert_eq!(line["via"], "remember");
        assert_eq!(line["node"], r.node.as_str());
        assert_eq!(line["entities"][0]["id"], "x");
        assert!(line.get("text").is_none(), "never the fact's text");
        let report = server::audit::report::build(
            &dir,
            &acme(),
            server::audit::today(),
            server::audit::today(),
        )
        .unwrap();
        assert_eq!(report.total.events, 0, "write lines are not findings");
        assert_eq!(report.unreadable_lines, 0);
    }
    let _ = std::fs::remove_dir_all(&dir);
}
