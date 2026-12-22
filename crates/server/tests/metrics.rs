//! The admin listener's `/metrics` (plan C3): every counter in Prometheus text format, driven
//! here by stale writes made through the public API.

#![allow(clippy::unwrap_used)] // test file

use std::collections::HashMap;

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use axum::Router;
use baid_core::Config;
use serde_json::json;
use server::config::resolve_secrets;
use server::http::{admin_router, public_router};
use server::state::State;
use tower::ServiceExt;

const KEY: &str = "acme-key-0123456789";

async fn routers() -> (Router, Router) {
    let config: Config = toml::from_str(
        r#"
[[tenants]]
id = "acme"
api_key_env = "K_ACME"
adapter = "memory"
adapter_url = "memory://"
guard = "protect"
"#,
    )
    .unwrap();
    let env: HashMap<&str, &str> = [("K_ACME", KEY)].into();
    let secrets = resolve_secrets(&config, |k| env.get(k).map(|v| v.to_string())).unwrap();
    let state = State::build(config, secrets).await.unwrap();
    (public_router(state.clone()), admin_router(state))
}

async fn post(app: &Router, path: &str, body: serde_json::Value) -> StatusCode {
    let req = Request::builder()
        .method("POST")
        .uri(path)
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {KEY}"))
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
    let bytes = to_bytes(resp.into_body(), 1 << 20).await.unwrap();
    (status, ctype, String::from_utf8(bytes.to_vec()).unwrap())
}

/// The value of the sample line `line` (a metric name, with labels if any).
fn value(text: &str, line: &str) -> u64 {
    text.lines()
        .find_map(|l| l.strip_prefix(line)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or_else(|| panic!("no sample `{line}` in:\n{text}"))
}

fn remember(session: &str, text: &str) -> serde_json::Value {
    json!({ "session_id": session, "text": text, "entities": ["ticket-42"] })
}

#[tokio::test]
async fn metrics_count_stale_writes_made_through_the_api() {
    let (public, admin) = routers().await;

    let (s, ctype, text) = get(&admin, "/metrics").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(
        ctype.as_deref(),
        Some("text/plain; version=0.0.4; charset=utf-8")
    );
    assert_eq!(value(&text, "baid_stale_writes_total"), 0);
    assert!(
        text.contains("# TYPE baid_stale_writes_total counter"),
        "{text}"
    );
    assert_eq!(
        value(&text, "baid_internal_errors_total{component=\"cache\"}"),
        0
    );

    // An unchecked write: the coder never read what the planner wrote.
    assert_eq!(
        post(
            &public,
            "/v1/remember",
            remember("planner", "ticket 42: cookie flag")
        )
        .await,
        StatusCode::OK
    );
    assert_eq!(
        post(
            &public,
            "/v1/remember",
            remember("coder", "ticket 42: CSS bug")
        )
        .await,
        StatusCode::OK
    );
    // A refused stale write: the reviewer read, then the coder wrote again.
    let recall = json!({ "session_id": "reviewer", "query": "ticket" });
    assert_eq!(post(&public, "/v1/recall", recall).await, StatusCode::OK);
    assert_eq!(
        post(
            &public,
            "/v1/remember",
            remember("coder", "ticket 42: both")
        )
        .await,
        StatusCode::OK
    );
    assert_eq!(
        post(
            &public,
            "/v1/remember",
            remember("reviewer", "ticket 42: neither")
        )
        .await,
        StatusCode::CONFLICT
    );

    let (_, _, text) = get(&admin, "/metrics").await;
    assert_eq!(value(&text, "baid_bolt_read_batches_total"), 0);
    assert_eq!(value(&text, "baid_s3_lists_saved_total"), 0);
    assert_eq!(value(&text, "baid_s3_gets_saved_total"), 0);
    assert_eq!(value(&text, "baid_neighbour_candidates_total"), 1);
    for sample in [
        "fills_total",
        "used_total",
        "wasted_total",
        "pending",
        "precision_ratio",
        "waste_ratio",
    ] {
        assert_eq!(value(&text, &format!("baid_prefetch_{sample}")), 0);
    }
    assert_eq!(value(&text, "baid_prefetch_in_flight"), 0);
    assert_eq!(value(&text, "baid_prefetch_starts_total"), 0);
    assert_eq!(
        value(&text, r#"baid_prefetch_tasks_total{state="stored"}"#),
        0
    );
    assert_eq!(value(&text, "baid_stale_writes_total"), 1, "{text}");
    assert_eq!(value(&text, "baid_stale_writes_refused_total"), 1, "{text}");
    assert_eq!(value(&text, "baid_unchecked_writes_total"), 1, "{text}");
    assert_eq!(value(&text, "baid_unchecked_entities_total"), 1, "{text}");
    // Three writes applied; the refused one left no record (ADR-020).
    assert_eq!(value(&text, "baid_history_records"), 3, "{text}");
    assert!(value(&text, "baid_history_bytes") > 0, "{text}");
    assert_eq!(value(&text, "baid_history_evictions_total"), 0, "{text}");
    for outcome in ["done", "refused", "forced"] {
        assert!(
            text.contains(&format!("baid_undos_total{{outcome=\"{outcome}\"}} 0\n")),
            "{text}"
        );
    }
}

#[tokio::test]
async fn metrics_are_on_the_admin_listener_only() {
    let (public, _) = routers().await;
    let (s, _, _) = get(&public, "/metrics").await;
    assert_eq!(s, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn every_sample_has_help_and_type_lines() {
    let (_, admin) = routers().await;
    let (_, _, text) = get(&admin, "/metrics").await;
    for l in text.lines().filter(|l| !l.starts_with('#')) {
        let name = l.split(['{', ' ']).next().unwrap();
        assert!(
            text.contains(&format!("# HELP {name} ")),
            "no HELP for {name}"
        );
        let kind = if name.ends_with("_total") {
            "counter"
        } else {
            "gauge"
        };
        assert!(
            text.contains(&format!("# TYPE {name} {kind}")),
            "no TYPE {kind} for {name}"
        );
    }
}

#[tokio::test]
async fn recall_outcomes_count_each_completed_engine_call() {
    let (public, admin) = routers().await;
    let query = json!({"session_id":"planner","query":"ticket 42"});
    for _ in 0..2 {
        assert_eq!(
            post(&public, "/v1/recall", query.clone()).await,
            StatusCode::OK
        );
    }
    let (_, _, text) = get(&admin, "/metrics").await;
    for (label, count) in [
        ("miss", 1),
        ("hit", 1),
        ("stale", 0),
        ("partial", 0),
        ("error", 0),
    ] {
        assert_eq!(
            value(&text, &format!("baid_recalls_total{{outcome=\"{label}\"}}")),
            count
        );
    }
}

#[tokio::test]
async fn packed_metrics_include_hits_and_count_a_formatting_duplicate_once_per_call() {
    let (public, admin) = routers().await;
    for text in ["ticket due Friday", "ticket  due Friday"] {
        assert_eq!(
            post(&public, "/v1/remember", remember("writer", text)).await,
            StatusCode::OK
        );
    }
    for n in 1..=2 {
        let recall = json!({"session_id":"reader", "query":"ticket"});
        assert_eq!(post(&public, "/v1/recall", recall).await, StatusCode::OK);
        let (_, _, text) = get(&admin, "/metrics").await;
        assert_eq!(value(&text, "baid_packed_dropped_total"), n);
        assert!(value(&text, "baid_packed_tokens_total") >= n);
    }
}

#[tokio::test]
async fn learned_predictions_count_only_the_winning_source() {
    let (public, admin) = routers().await;
    for query in ["renewal", "billing", "renewal"] {
        let body = json!({"session_id":"reader","query":query});
        assert_eq!(post(&public, "/v1/recall", body).await, StatusCode::OK);
    }
    let (_, _, text) = get(&admin, "/metrics").await;
    assert_eq!(value(&text, "baid_transition_candidates_total"), 1);
    assert_eq!(value(&text, "baid_popularity_candidates_total"), 1);
    assert_eq!(value(&text, "baid_neighbour_candidates_total"), 0);
    assert_eq!(value(&text, "baid_prefetch_starts_total"), 0);
}
