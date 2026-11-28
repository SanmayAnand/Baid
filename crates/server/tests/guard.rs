//! Stale-write detection, shadow mode (ADR-012): stale writes between sessions are reported on
//! `remember`, counted, and never refused.

#![allow(clippy::unwrap_used)] // test file

use std::sync::Arc;

use adapters::Registry;
use baid_core::mock::MockBackend;
use baid_core::{
    Backend, Config, EntityId, Fact, Filters, RecallRequest, SessionId, TenantId, TokenBudget,
};
use cache::{RamStore, SystemClock, TierConfig};
use pack::TruncatingPacker;
use server::auth::Tenant;
use server::engine::Engine;
use session::Sessions;

fn tenant() -> Tenant {
    let config: Config = toml::from_str(
        "[[tenants]]\nid = \"acme\"\napi_key_env = \"K\"\nadapter = \"memory\"\nadapter_url = \"memory://\"\n",
    )
    .unwrap();
    Tenant {
        id: config.tenants[0].id.clone(),
        config: Arc::new(config.tenants[0].clone()),
    }
}

fn setup() -> (Engine, Tenant) {
    let t = TenantId::new("acme").unwrap();
    let mock = MockBackend::new().shared();
    mock.seed(&t, "ticket 42: login fails on Safari", &["ticket-42"]);
    mock.seed(
        &t,
        "ticket policy: cookies must use SameSite=Lax",
        &["policy-7"],
    );
    let store = RamStore::new(Arc::new(SystemClock));
    store.add_tenant(t.clone(), TierConfig::with_capacity(16 << 20));
    let mut reg = Registry::new();
    let backend: Arc<dyn Backend> = mock;
    reg.insert(t, backend);
    let engine = Engine::new(
        Arc::new(store),
        reg,
        Arc::new(TruncatingPacker),
        Arc::new(Sessions::new()),
    );
    (engine, tenant())
}

fn sid(s: &str) -> SessionId {
    SessionId::new(s).unwrap()
}

fn ent(s: &str) -> EntityId {
    EntityId::new(s).unwrap()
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

#[tokio::test]
async fn a_write_after_a_teammates_unseen_change_is_reported_and_still_applied() {
    let (e, t) = setup();
    e.recall(&t, about("planner", "ticket-42")).await.unwrap();
    e.recall(&t, about("coder", "ticket-42")).await.unwrap();

    let first = e
        .remember(
            &t,
            &sid("planner"),
            note("ticket 42 root cause: cookie flag", "ticket-42"),
        )
        .await
        .unwrap();
    assert!(
        first.stale_writes.is_empty(),
        "the planner saw the latest version"
    );

    let second = e
        .remember(
            &t,
            &sid("coder"),
            note("ticket 42 root cause: CSS bug", "ticket-42"),
        )
        .await
        .unwrap();
    assert_eq!(second.stale_writes.len(), 1);
    let w = &second.stale_writes[0];
    assert_eq!(w.entity, ent("ticket-42"));
    assert_eq!(w.by, sid("planner"));
    assert!(w.latest > w.seen);
    assert_eq!(e.fail_open().counters().stale_writes(), 1);

    // Shadow mode: the coder's write went through.
    let r = e.recall(&t, about("reviewer", "ticket-42")).await.unwrap();
    assert!(r.packed.items.iter().any(|i| i.text.contains("CSS bug")));
}

#[tokio::test]
async fn reading_the_change_first_makes_the_write_clean() {
    let (e, t) = setup();
    e.recall(&t, about("coder", "ticket-42")).await.unwrap();
    e.remember(&t, &sid("planner"), note("needs a repro", "ticket-42"))
        .await
        .unwrap();
    // The planner's write invalidated the cached result, so this is a fresh read.
    e.recall(&t, about("coder", "ticket-42")).await.unwrap();
    let w = e
        .remember(&t, &sid("coder"), note("repro attached", "ticket-42"))
        .await
        .unwrap();
    assert!(w.stale_writes.is_empty());
    assert_eq!(e.fail_open().counters().stale_writes(), 0);
}

#[tokio::test]
async fn a_cache_hit_counts_as_seeing_the_latest_version() {
    let (e, t) = setup();
    e.recall(&t, about("planner", "ticket-42")).await.unwrap();
    // Same query from another session: served from the cache.
    e.recall(&t, about("coder", "ticket-42")).await.unwrap();
    let w = e
        .remember(&t, &sid("coder"), note("assigned to me", "ticket-42"))
        .await
        .unwrap();
    assert!(w.stale_writes.is_empty());
}

#[tokio::test]
async fn own_writes_and_unread_entities_are_not_stale() {
    let (e, t) = setup();
    e.recall(&t, about("coder", "ticket-42")).await.unwrap();
    e.remember(&t, &sid("coder"), note("step 1", "ticket-42"))
        .await
        .unwrap();
    let again = e
        .remember(&t, &sid("coder"), note("step 2", "ticket-42"))
        .await
        .unwrap();
    assert!(again.stale_writes.is_empty(), "its own write");

    e.remember(&t, &sid("planner"), note("new ticket", "ticket-99"))
        .await
        .unwrap();
    let blind = e
        .remember(&t, &sid("coder"), note("also about 99", "ticket-99"))
        .await
        .unwrap();
    assert!(blind.stale_writes.is_empty(), "never read ticket-99");
}

#[tokio::test]
async fn ending_a_session_forgets_its_view() {
    let (e, t) = setup();
    e.recall(&t, about("coder", "ticket-42")).await.unwrap();
    e.remember(&t, &sid("planner"), note("closed", "ticket-42"))
        .await
        .unwrap();
    assert!(e.end_session(&t, &sid("coder")));
    let w = e
        .remember(&t, &sid("coder"), note("reopened", "ticket-42"))
        .await
        .unwrap();
    assert!(w.stale_writes.is_empty());
}

fn protect() -> Tenant {
    let config: Config = toml::from_str(
        "[[tenants]]\nid = \"acme\"\napi_key_env = \"K\"\nadapter = \"memory\"\nadapter_url = \"memory://\"\nguard = \"protect\"\n",
    )
    .unwrap();
    Tenant {
        id: config.tenants[0].id.clone(),
        config: Arc::new(config.tenants[0].clone()),
    }
}

#[tokio::test]
async fn protect_mode_refuses_a_stale_write_until_the_agent_reads_again() {
    let (e, _) = setup();
    let t = protect();
    e.recall(&t, about("planner", "ticket-42")).await.unwrap();
    e.recall(&t, about("coder", "ticket-42")).await.unwrap();
    e.remember(
        &t,
        &sid("planner"),
        note("ticket 42 owner: planner", "ticket-42"),
    )
    .await
    .unwrap();

    let refused = e
        .remember(
            &t,
            &sid("coder"),
            note("ticket 42 owner: coder", "ticket-42"),
        )
        .await
        .unwrap_err();
    match refused {
        server::http::error::ApiError::StaleWrite { writes: stale, .. } => {
            assert_eq!(stale.len(), 1);
            assert_eq!(stale[0].by, sid("planner"));
        }
        other => panic!("expected StaleWrite, got {other:?}"),
    }
    assert_eq!(e.fail_open().counters().stale_refused(), 1);
    let r = e.recall(&t, about("reviewer", "ticket-42")).await.unwrap();
    assert!(
        !r.packed
            .items
            .iter()
            .any(|i| i.text.contains("owner: coder")),
        "the refused write never reached the backend"
    );

    // The coder reads the planner's change, then the same write goes through.
    e.recall(&t, about("coder", "ticket-42")).await.unwrap();
    let ok = e
        .remember(
            &t,
            &sid("coder"),
            note("ticket 42 owner: coder", "ticket-42"),
        )
        .await
        .unwrap();
    assert!(ok.stale_writes.is_empty());
}

#[tokio::test]
async fn off_mode_does_not_check() {
    let (e, _) = setup();
    let config: Config = toml::from_str(
        "[[tenants]]\nid = \"acme\"\napi_key_env = \"K\"\nadapter = \"memory\"\nadapter_url = \"memory://\"\nguard = \"off\"\n",
    )
    .unwrap();
    let t = Tenant {
        id: config.tenants[0].id.clone(),
        config: Arc::new(config.tenants[0].clone()),
    };
    e.recall(&t, about("coder", "ticket-42")).await.unwrap();
    e.remember(&t, &sid("planner"), note("x", "ticket-42"))
        .await
        .unwrap();
    let w = e
        .remember(&t, &sid("coder"), note("y", "ticket-42"))
        .await
        .unwrap();
    assert!(w.stale_writes.is_empty());
    assert_eq!(e.fail_open().counters().stale_writes(), 0);
}

// TG4: stale reads across several entities.

#[tokio::test]
async fn a_write_based_on_a_changed_entity_reports_a_stale_read() {
    let (e, t) = setup();
    e.recall(&t, about("coder", "ticket-42")).await.unwrap();
    e.recall(&t, about("coder", "policy-7")).await.unwrap();
    // A teammate changes the policy the coder is about to rely on.
    e.remember(
        &t,
        &sid("planner"),
        note("ticket policy: cookies must use SameSite=None", "policy-7"),
    )
    .await
    .unwrap();

    let w = e
        .remember_based_on(
            &t,
            &sid("coder"),
            note("ticket 42 fix: set SameSite=Lax", "ticket-42"),
            &[ent("policy-7"), ent("ticket-42")],
        )
        .await
        .unwrap();
    assert!(w.stale_writes.is_empty(), "ticket-42 itself did not change");
    assert_eq!(w.stale_reads.len(), 1, "only policy-7, and only once");
    assert_eq!(w.stale_reads[0].entity, ent("policy-7"));
    assert_eq!(w.stale_reads[0].by, sid("planner"));
    assert_eq!(e.fail_open().counters().stale_reads(), 1);
}

#[tokio::test]
async fn reading_the_basis_again_clears_the_stale_read() {
    let (e, t) = setup();
    e.recall(&t, about("coder", "policy-7")).await.unwrap();
    e.remember(
        &t,
        &sid("planner"),
        note("ticket policy: changed", "policy-7"),
    )
    .await
    .unwrap();
    e.recall(&t, about("coder", "policy-7")).await.unwrap();
    let w = e
        .remember_based_on(
            &t,
            &sid("coder"),
            note("ticket 42 fix", "ticket-42"),
            &[ent("policy-7")],
        )
        .await
        .unwrap();
    assert!(w.stale_reads.is_empty());
}

#[tokio::test]
async fn protect_mode_refuses_a_write_based_on_a_changed_entity() {
    let (e, _) = setup();
    let t = protect();
    e.recall(&t, about("coder", "policy-7")).await.unwrap();
    e.remember(
        &t,
        &sid("planner"),
        note("ticket policy: changed", "policy-7"),
    )
    .await
    .unwrap();
    let err = e
        .remember_based_on(
            &t,
            &sid("coder"),
            note("ticket 42 fix", "ticket-42"),
            &[ent("policy-7")],
        )
        .await
        .unwrap_err();
    match err {
        server::http::error::ApiError::StaleWrite { writes, reads } => {
            assert!(writes.is_empty());
            assert_eq!(reads.len(), 1);
        }
        other => panic!("expected stale_write, got {other:?}"),
    }
}

#[tokio::test]
async fn too_many_based_on_entities_is_invalid() {
    let (e, t) = setup();
    let many: Vec<EntityId> = (0..=Fact::MAX_ENTITIES)
        .map(|i| ent(&format!("e{i}")))
        .collect();
    let err = e
        .remember_based_on(&t, &sid("coder"), note("x", "ticket-42"), &many)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        server::http::error::ApiError::InvalidArgument(_)
    ));
}

// C2: writes the stale check cannot cover.

#[tokio::test]
async fn a_blind_write_over_a_teammates_change_is_reported_as_unchecked() {
    let (e, t) = setup();
    e.remember(
        &t,
        &sid("planner"),
        note("ticket 42: cookie flag", "ticket-42"),
    )
    .await
    .unwrap();
    // The coder never read ticket-42, so its write cannot be checked, only flagged.
    let w = e
        .remember(&t, &sid("coder"), note("ticket 42: CSS bug", "ticket-42"))
        .await
        .unwrap();
    assert!(w.stale_writes.is_empty());
    assert_eq!(w.unchecked, vec![ent("ticket-42")]);
    let c = e.fail_open().counters();
    assert_eq!((c.unchecked_writes(), c.unchecked_entities()), (1, 1));

    // After reading it, the next write is checked.
    e.recall(&t, about("coder", "ticket-42")).await.unwrap();
    let again = e
        .remember(&t, &sid("coder"), note("ticket 42: both", "ticket-42"))
        .await
        .unwrap();
    assert!(again.unchecked.is_empty());
    assert_eq!(c.unchecked_writes(), 1);
}

#[tokio::test]
async fn new_entities_and_own_entities_are_not_unchecked() {
    let (e, t) = setup();
    let first = e
        .remember(&t, &sid("planner"), note("new ticket", "ticket-99"))
        .await
        .unwrap();
    assert!(first.unchecked.is_empty(), "nobody else wrote it");
    let own = e
        .remember(&t, &sid("planner"), note("new ticket, edited", "ticket-99"))
        .await
        .unwrap();
    assert!(own.unchecked.is_empty(), "its own write");
    assert_eq!(e.fail_open().counters().unchecked_writes(), 0);
}

#[tokio::test]
async fn a_write_naming_no_entities_is_counted_as_unchecked() {
    let (e, t) = setup();
    let mut fact = note("a note about nothing in particular", "ticket-42");
    fact.entities.clear();
    let w = e.remember(&t, &sid("planner"), fact).await.unwrap();
    assert!(w.unchecked.is_empty());
    let c = e.fail_open().counters();
    assert_eq!((c.unchecked_writes(), c.unchecked_entities()), (1, 0));
}

#[tokio::test]
async fn an_unread_based_on_entity_is_unchecked() {
    let (e, t) = setup();
    e.remember(&t, &sid("planner"), note("policy: Lax", "policy-7"))
        .await
        .unwrap();
    let w = e
        .remember_based_on(
            &t,
            &sid("coder"),
            note("fix follows the policy", "ticket-42"),
            &[ent("policy-7")],
        )
        .await
        .unwrap();
    assert!(w.stale_reads.is_empty());
    assert_eq!(w.unchecked, vec![ent("policy-7")]);
}

#[tokio::test]
async fn protect_mode_applies_an_unchecked_write_and_counts_no_refused_one() {
    let (e, _) = setup();
    let t = protect();
    e.remember(&t, &sid("planner"), note("x", "ticket-42"))
        .await
        .unwrap();
    // Unchecked is reported, never refused.
    let w = e
        .remember(&t, &sid("coder"), note("y", "ticket-42"))
        .await
        .unwrap();
    assert_eq!(w.unchecked, vec![ent("ticket-42")]);
    assert_eq!(e.fail_open().counters().unchecked_writes(), 1);

    // A refused (stale) write is not counted: it never happened.
    e.recall(&t, about("reviewer", "ticket-42")).await.unwrap();
    e.remember(&t, &sid("coder"), note("z", "ticket-42"))
        .await
        .unwrap();
    assert!(e
        .remember(&t, &sid("reviewer"), note("w", "ticket-42"))
        .await
        .is_err());
    assert_eq!(e.fail_open().counters().unchecked_writes(), 1);
}

#[tokio::test]
async fn off_mode_reports_nothing_unchecked() {
    let (e, _) = setup();
    let config: Config = toml::from_str(
        "[[tenants]]\nid = \"acme\"\napi_key_env = \"K\"\nadapter = \"memory\"\nadapter_url = \"memory://\"\nguard = \"off\"\n",
    )
    .unwrap();
    let t = Tenant {
        id: config.tenants[0].id.clone(),
        config: Arc::new(config.tenants[0].clone()),
    };
    e.remember(&t, &sid("planner"), note("x", "ticket-42"))
        .await
        .unwrap();
    let w = e
        .remember(&t, &sid("coder"), note("y", "ticket-42"))
        .await
        .unwrap();
    assert!(w.unchecked.is_empty());
    assert_eq!(e.fail_open().counters().unchecked_writes(), 0);
}
