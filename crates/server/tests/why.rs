//! "Why" over HTTP (ADR-020, plan P7): `GET /v1/entities/{entity}/history` and
//! `GET /v1/writes/{seq}`.

#![allow(clippy::unwrap_used)] // test file

use std::collections::HashMap;

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use axum::Router;
use baid_core::Config;
use serde_json::{json, Value};
use server::config::resolve_secrets;
use server::http::public_router;
use server::state::State;
use tower::ServiceExt;

const KEY: &str = "why-key-0123456789";

async fn app(extra: &str) -> Router {
    let config: Config = toml::from_str(&format!(
        "[[tenants]]\nid = \"acme\"\napi_key_env = \"K\"\nadapter = \"memory\"\nadapter_url = \"memory://\"\n{extra}"
    ))
    .unwrap();
    config.validate().unwrap();
    let env: HashMap<&str, &str> = [("K", KEY)].into();
    let secrets = resolve_secrets(&config, |k| env.get(k).map(|v| v.to_string())).unwrap();
    public_router(State::build(config, secrets).await.unwrap())
}

async fn call(app: &Router, method: &str, path: &str, body: Option<Value>) -> (StatusCode, Value) {
    let mut req = Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {KEY}"));
    let body = match body {
        Some(b) => {
            req = req.header("content-type", "application/json");
            Body::from(b.to_string())
        }
        None => Body::empty(),
    };
    let resp = app.clone().oneshot(req.body(body).unwrap()).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 1 << 20).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn remember(app: &Router, who: &str, text: &str, entity: &str) -> Value {
    let (s, b) = call(
        app,
        "POST",
        "/v1/remember",
        Some(json!({ "session_id": who, "text": text, "entities": [entity] })),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{b}");
    b
}

async fn recall(app: &Router, who: &str, entity: &str) {
    let (s, b) = call(
        app,
        "POST",
        "/v1/recall",
        Some(json!({ "session_id": who, "query": "x", "entity_ids": [entity] })),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{b}");
}

#[tokio::test]
async fn an_entitys_history_shows_the_chain_and_the_stale_write() {
    let app = app("").await;
    remember(&app, "lead", "task: draft", "task").await;
    recall(&app, "planner", "task").await;
    recall(&app, "coder", "task").await;
    remember(&app, "planner", "task: plan", "task").await;
    let coder = remember(&app, "coder", "task: code", "task").await;
    let latest = coder["stale_writes"][0]["latest"].as_u64().unwrap();

    let (s, h) = call(&app, "GET", "/v1/entities/task/history", None).await;
    assert_eq!(s, StatusCode::OK, "{h}");
    assert_eq!(h["entity"], "task");
    assert_eq!(h["complete"], true);
    assert_eq!(h["more"], false);
    assert!(h["since"].as_str().unwrap().ends_with('Z'));
    let writes = h["writes"].as_array().unwrap();
    let who: Vec<&str> = writes
        .iter()
        .map(|w| w["session"].as_str().unwrap())
        .collect();
    assert_eq!(who, ["coder", "planner", "lead"]);
    let c = &writes[0];
    assert_eq!(c["node"], coder["id"]);
    assert_eq!(c["entities"][0]["stale"], true);
    assert_eq!(c["entities"][0]["prev"], latest);
    assert_eq!(c["entities"][0]["prev_by"], "planner");
    assert!(c.get("text").is_none(), "never the fact's text");

    // Follow the finding's `latest` to the planner's write.
    let (s, w) = call(&app, "GET", &format!("/v1/writes/{latest}"), None).await;
    assert_eq!(s, StatusCode::OK, "{w}");
    assert_eq!(w["write"]["session"], "planner");
    assert_eq!(w["write"]["entities"][0]["stale"], false);
    assert_eq!(w["since"], h["since"]);

    let (_, cut) = call(&app, "GET", "/v1/entities/task/history?limit=1", None).await;
    assert_eq!(cut["writes"].as_array().unwrap().len(), 1);
    assert_eq!(cut["more"], true);
    assert_eq!(cut["complete"], true);
}

#[tokio::test]
async fn entity_ids_are_percent_encoded_in_the_path() {
    let app = app("").await;
    remember(&app, "a", "x", "repo/src main.rs").await;
    let (s, h) = call(
        &app,
        "GET",
        "/v1/entities/repo%2Fsrc%20main.rs/history",
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{h}");
    assert_eq!(h["entity"], "repo/src main.rs");
    assert_eq!(h["writes"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn an_evicted_chain_is_marked_incomplete_and_its_writes_are_gone() {
    let app = app("history_max_records = 2").await;
    remember(&app, "a", "t1", "task").await;
    let (_, h) = call(&app, "GET", "/v1/entities/task/history", None).await;
    let first = h["writes"][0]["seq"].as_u64().unwrap();
    remember(&app, "a", "t2", "task").await;
    remember(&app, "b", "o1", "other").await;

    let (_, h) = call(&app, "GET", "/v1/entities/task/history", None).await;
    assert_eq!(h["writes"].as_array().unwrap().len(), 1);
    assert_eq!(h["complete"], false, "t1 was evicted: {h}");
    let (s, e) = call(&app, "GET", &format!("/v1/writes/{first}"), None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    assert_eq!(e["error"]["code"], "not_found");
    assert!(
        e["error"]["message"].as_str().unwrap().contains("evicted"),
        "{e}"
    );
    let (_, never) = call(&app, "GET", "/v1/entities/never-written/history", None).await;
    assert_eq!(never["writes"], json!([]));
    assert_eq!(
        never["complete"], false,
        "it may have been among the evicted"
    );
}

#[tokio::test]
async fn bad_requests_and_a_tenant_without_history() {
    let on = app("").await;
    for path in [
        "/v1/entities/x/history?limit=0",
        "/v1/entities/x/history?limit=201",
        "/v1/entities/x/history?limit=many",
        "/v1/entities/x/history?other=1",
        "/v1/writes/-1",
        "/v1/writes/abc",
    ] {
        let (s, e) = call(&on, "GET", path, None).await;
        assert_eq!(s, StatusCode::BAD_REQUEST, "{path}: {e}");
        assert_eq!(e["error"]["code"], "invalid_argument", "{path}");
    }
    let (s, _) = call(&on, "GET", "/v1/writes/999", None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);

    for extra in ["guard = \"off\"", "history_max_records = 0"] {
        let off = app(extra).await;
        remember(&off, "a", "x", "x").await;
        for path in ["/v1/entities/x/history", "/v1/writes/1"] {
            let (s, e) = call(&off, "GET", path, None).await;
            assert_eq!(s, StatusCode::NOT_FOUND, "{extra} {path}");
            assert!(
                e["error"]["message"]
                    .as_str()
                    .unwrap()
                    .contains("no write history"),
                "{e}"
            );
        }
    }
}
