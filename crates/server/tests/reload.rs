//! Config reload (T34): tenants added, removed, rebuilt, resized and updated while BAiD
//! serves; refusals change nothing; the admin `POST /reload`.

#![allow(clippy::unwrap_used)] // test file

use std::collections::HashMap;

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use axum::Router;
use baid_core::{Config, TenantId};
use serde_json::{json, Value};
use server::config::{resolve_secrets, Overrides};
use server::http::{admin_router, public_router};
use server::reload::{ReloadError, ReloadReport};
use server::state::{AppState, State};
use tower::ServiceExt;

const KEY_A: &str = "key-a-0123456789";
const KEY_B: &str = "key-b-0123456789";

/// A memory-adapter tenant; `extra` adds lines to its table.
fn tenant(id: &str, extra: &str) -> String {
    format!(
        "[[tenants]]\nid = \"{id}\"\napi_key_env = \"K_{}\"\nadapter = \"memory\"\nadapter_url = \"memory://\"\n{extra}\n",
        id.to_uppercase()
    )
}

fn config(tenants: &[String]) -> Config {
    let c: Config = toml::from_str(&tenants.concat()).unwrap();
    c.validate().unwrap();
    c
}

fn env(k: &str) -> Option<String> {
    let m: HashMap<&str, &str> = [
        ("K_A", KEY_A),
        ("K_B", KEY_B),
        ("K_A2", "key-a2-0123456789"),
    ]
    .into();
    m.get(k).map(|v| (*v).to_owned())
}

async fn start(tenants: &[String]) -> AppState {
    let c = config(tenants);
    let secrets = resolve_secrets(&c, env).unwrap();
    State::build(c, secrets).await.unwrap()
}

async fn apply(st: &AppState, tenants: &[String]) -> Result<ReloadReport, ReloadError> {
    st.apply_config(config(tenants), env).await
}

async fn call(
    app: Router,
    method: &str,
    path: &str,
    key: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut b = Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {key}"));
    let body = match body {
        Some(v) => {
            b = b.header("content-type", "application/json");
            Body::from(v.to_string())
        }
        None => Body::empty(),
    };
    let resp = app.oneshot(b.body(body).unwrap()).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 1 << 20).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn recall(st: &AppState, key: &str, session: &str, query: &str) -> Value {
    let (s, v) = call(
        public_router(st.clone()),
        "POST",
        "/v1/recall",
        key,
        Some(json!({ "session_id": session, "query": query })),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    v
}

async fn remember(st: &AppState, key: &str, session: &str, text: &str) -> (StatusCode, Value) {
    call(
        public_router(st.clone()),
        "POST",
        "/v1/remember",
        key,
        Some(json!({ "session_id": session, "text": text, "entities": ["acme"] })),
    )
    .await
}

async fn whoami(st: &AppState, key: &str) -> StatusCode {
    call(public_router(st.clone()), "GET", "/v1/whoami", key, None)
        .await
        .0
}

fn texts(v: &Value) -> Vec<&str> {
    let mut t: Vec<&str> = v["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["text"].as_str().unwrap())
        .collect();
    t.sort_unstable();
    t
}

fn ids(names: &[&str]) -> Vec<TenantId> {
    names.iter().map(|n| TenantId::new(n).unwrap()).collect()
}

#[tokio::test]
async fn tenants_are_added_and_removed_without_a_restart() {
    let st = start(&[tenant("a", "")]).await;
    assert_eq!(whoami(&st, KEY_B).await, StatusCode::UNAUTHORIZED);

    let r = apply(&st, &[tenant("a", ""), tenant("b", "")])
        .await
        .unwrap();
    assert_eq!(
        r,
        ReloadReport {
            added: ids(&["b"]),
            ..Default::default()
        }
    );
    assert_eq!(whoami(&st, KEY_B).await, StatusCode::OK);
    assert_eq!(remember(&st, KEY_B, "s", "acme b1").await.0, StatusCode::OK);
    assert_eq!(texts(&recall(&st, KEY_B, "s", "acme").await), ["acme b1"]);
    assert_eq!(
        recall(&st, KEY_B, "s", "acme").await["cache"],
        "hit",
        "b has a tier"
    );

    let r = apply(&st, &[tenant("b", "")]).await.unwrap();
    assert_eq!(
        r,
        ReloadReport {
            removed: ids(&["a"]),
            ..Default::default()
        }
    );
    assert_eq!(whoami(&st, KEY_A).await, StatusCode::UNAUTHORIZED);
    assert_eq!(
        recall(&st, KEY_B, "s", "acme").await["cache"],
        "hit",
        "b untouched"
    );
    assert!(st
        .engine
        .backends()
        .get(&TenantId::new("a").unwrap())
        .is_none());
}

/// A setting such as the guard mode applies from the next request; the cache and the
/// stale-write ledger survive the reload.
#[tokio::test]
async fn updated_settings_apply_at_once_and_keep_cache_and_ledger() {
    let st = start(&[tenant("a", "")]).await;
    remember(&st, KEY_A, "w", "acme v1").await;
    recall(&st, KEY_A, "reader", "acme").await; // the reader saw v1
    assert_eq!(recall(&st, KEY_A, "reader", "acme").await["cache"], "hit");

    let r = apply(&st, &[tenant("a", "guard = \"protect\"")])
        .await
        .unwrap();
    assert_eq!(
        r,
        ReloadReport {
            updated: ids(&["a"]),
            ..Default::default()
        }
    );
    assert_eq!(
        recall(&st, KEY_A, "reader", "acme").await["cache"],
        "hit",
        "cache kept"
    );

    assert_eq!(remember(&st, KEY_A, "w", "acme v2").await.0, StatusCode::OK);
    let (s, v) = remember(&st, KEY_A, "reader", "acme v3").await;
    assert_eq!(
        s,
        StatusCode::CONFLICT,
        "protect now, from a read made before the reload: {v}"
    );
    assert_eq!(v["error"]["code"], "stale_write");
}

/// A new backend is a different store: nothing the old one returned may still be served.
/// (Each memory backend is its own store, so the rebuilt one starts empty.)
#[tokio::test]
async fn a_rebuilt_backend_never_serves_what_the_old_store_returned() {
    let st = start(&[tenant("a", "")]).await;
    remember(&st, KEY_A, "s", "acme v1").await;
    recall(&st, KEY_A, "s", "acme").await;
    assert_eq!(recall(&st, KEY_A, "s", "acme").await["cache"], "hit");

    let r = apply(&st, &[tenant("a", "backend_timeout = \"3s\"")])
        .await
        .unwrap();
    assert_eq!(
        r,
        ReloadReport {
            rebuilt: ids(&["a"]),
            ..Default::default()
        }
    );
    let v = recall(&st, KEY_A, "s", "acme").await;
    assert_eq!(v["cache"], "miss");
    assert!(texts(&v).is_empty(), "{v}");
    assert!(st.engine.degraded().is_empty(), "out of bypass again");
}

#[tokio::test]
async fn a_resized_tier_starts_empty() {
    let st = start(&[tenant("a", "")]).await;
    remember(&st, KEY_A, "s", "acme v1").await;
    recall(&st, KEY_A, "s", "acme").await;
    let r = apply(&st, &[tenant("a", "ram_bytes = \"32MiB\"")])
        .await
        .unwrap();
    assert_eq!(
        r,
        ReloadReport {
            resized: ids(&["a"]),
            ..Default::default()
        }
    );
    let v = recall(&st, KEY_A, "s", "acme").await;
    assert_eq!(
        (v["cache"].as_str(), texts(&v)),
        (Some("miss"), vec!["acme v1"])
    );
}

/// All or nothing: one bad tenant keeps every other change out as well.
#[tokio::test]
async fn a_refused_reload_changes_nothing() {
    let st = start(&[tenant("a", "")]).await;
    let missing_key = tenant("b", "").replace("K_B", "K_UNSET");
    let e = apply(&st, &[tenant("a", "guard = \"protect\""), missing_key])
        .await
        .unwrap_err();
    assert!(matches!(e, ReloadError::Secrets(_)), "{e}");

    let unsupported = tenant("b", "").replace("\"memory\"", "\"zep\"");
    let e = apply(&st, &[tenant("a", "guard = \"protect\""), unsupported])
        .await
        .unwrap_err();
    assert!(matches!(e, ReloadError::Backend(_)), "{e}");

    assert_eq!(whoami(&st, KEY_B).await, StatusCode::UNAUTHORIZED);
    let a = st.tenant_config(&TenantId::new("a").unwrap()).unwrap();
    assert_eq!(
        a.guard,
        baid_core::GuardMode::Shadow,
        "a's change was not applied"
    );
}

#[tokio::test]
async fn a_new_key_variable_rotates_the_key_and_other_sections_need_a_restart() {
    let st = start(&[tenant("a", "")]).await;
    let mut c = config(&[tenant("a", "").replace("K_A", "K_A2")]);
    c.server.listen = "127.0.0.1:9999".parse().unwrap();
    let r = st.apply_config(c, env).await.unwrap();
    assert_eq!(
        r,
        ReloadReport {
            updated: ids(&["a"]),
            ignored: vec!["server"],
            ..Default::default()
        }
    );
    assert_eq!(whoami(&st, KEY_A).await, StatusCode::UNAUTHORIZED);
    assert_eq!(whoami(&st, "key-a2-0123456789").await, StatusCode::OK);
    assert_eq!(
        st.live().config.server.listen.port(),
        7070,
        "start-up value kept"
    );
}

#[tokio::test]
async fn reload_over_http_reads_the_file() {
    let dir = std::env::temp_dir().join(format!("baid-reload-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("baid.toml");
    // Unique names: the process environment is shared by the tests in this file.
    std::env::set_var("BAID_RELOAD_TEST_KEY_A", KEY_A);
    std::env::set_var("BAID_RELOAD_TEST_KEY_B", KEY_B);
    let file = |tenants: &[&str]| -> String {
        tenants
            .iter()
            .map(|t| {
                tenant(t, "").replace(
                    &format!("K_{}", t.to_uppercase()),
                    &format!("BAID_RELOAD_TEST_KEY_{}", t.to_uppercase()),
                )
            })
            .collect()
    };
    std::fs::write(&path, file(&["a"])).unwrap();
    let c = server::config::load(&path, &Overrides::default()).unwrap();
    let secrets = resolve_secrets(&c, |k| std::env::var(k).ok()).unwrap();
    let st = State::build(c, secrets).await.unwrap();

    let (s, v) = call(admin_router(st.clone()), "POST", "/reload", "", None).await;
    assert_eq!(
        (s, &v["error"]["code"]),
        (StatusCode::UNPROCESSABLE_ENTITY, &json!("not_supported"))
    );

    st.set_reload_source(path.clone(), Overrides::default());
    std::fs::write(
        &path,
        format!("{}\n[cache]\nram = \"1GiB\"\n", file(&["a", "b"])),
    )
    .unwrap();
    let (s, v) = call(admin_router(st.clone()), "POST", "/reload", "", None).await;
    assert_eq!(
        (s, &v["error"]["code"]),
        (StatusCode::BAD_REQUEST, &json!("invalid_config")),
        "{v}"
    );
    assert_eq!(whoami(&st, KEY_B).await, StatusCode::UNAUTHORIZED);

    std::fs::write(&path, file(&["a", "b"])).unwrap();
    let (s, v) = call(admin_router(st.clone()), "POST", "/reload", "", None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(
        v,
        json!({ "added": ["b"], "removed": [], "rebuilt": [], "resized": [], "updated": [],
                "ignored": [], "flush_failed": [] })
    );
    assert_eq!(whoami(&st, KEY_B).await, StatusCode::OK);
    let _ = std::fs::remove_dir_all(&dir);
}
