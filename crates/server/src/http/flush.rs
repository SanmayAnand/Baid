//! Cache flush on the admin listener: `POST /flush` (every tenant) and
//! `POST /flush/{tenant}`.
//!
//! Drops cached entries only; sessions, the stale-write ledger, the write history and the
//! write log are kept, so stale-write detection is unaffected. Use it after the store was
//! changed outside BAiD. A load that started before the flush cannot put its result back
//! afterwards ([`crate::engine::Engine::flush`]).
//!
//! - 200: `{"tenants": [{"tenant", "entries"}], "entries"}`, entries dropped per tenant
//!   and in total.
//! - 503 `unavailable` (retryable): a tenant's flush failed. That tenant stays in cache
//!   bypass (recalls go to the backend) until housekeeping's retry succeeds; any other
//!   tenants were flushed.
//! - 404 `not_found`: an unknown tenant.
//!
//! Errors use the public API's body (`{"error": {"code", "message", "retryable"}}`).

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use baid_core::TenantId;
use serde_json::{json, Value};

use crate::state::AppState;

fn error(code: &str, message: impl Into<String>, retryable: bool) -> Value {
    json!({ "error": { "code": code, "message": message.into(), "retryable": retryable } })
}

/// `POST /flush`
pub async fn all(State(state): State<AppState>) -> Response {
    let mut tenants = state.tenant_ids();
    tenants.sort();
    flush(&state, tenants).await
}

/// `POST /flush/{tenant}`
pub async fn tenant(State(state): State<AppState>, Path(tenant): Path<String>) -> Response {
    match TenantId::new(&tenant)
        .ok()
        .filter(|t| state.tenant_config(t).is_some())
    {
        Some(t) => flush(&state, vec![t]).await,
        None => (
            StatusCode::NOT_FOUND,
            Json(error("not_found", "no such tenant", false)),
        )
            .into_response(),
    }
}

async fn flush(state: &AppState, tenants: Vec<TenantId>) -> Response {
    let mut done = Vec::with_capacity(tenants.len());
    let mut failed = Vec::new();
    let mut total = 0usize;
    for t in tenants {
        match state.engine.flush(&t).await {
            Some(n) => {
                total = total.saturating_add(n);
                done.push(json!({ "tenant": t.as_str(), "entries": n }));
            }
            None => failed.push(t),
        }
    }
    if failed.is_empty() {
        return Json(json!({ "tenants": done, "entries": total })).into_response();
    }
    let names: Vec<&str> = failed.iter().map(TenantId::as_str).collect();
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(error(
            "unavailable",
            format!(
                "flush failed for {}; recalls bypass the cache until a retry succeeds",
                names.join(", ")
            ),
            true,
        )),
    )
        .into_response()
}
