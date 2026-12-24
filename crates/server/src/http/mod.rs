//! HTTP routers: the public API and the admin API, each on its own listener. The public
//! listener also serves MCP over Streamable HTTP at `/mcp` (ADR-019, T32).

pub mod api;
pub mod audit;
pub mod error;
pub mod flush;
pub mod mcp_http;
pub mod reload;
pub mod undo;
pub mod why;

use std::any::Any;

use axum::body::Body;
use axum::extract::{MatchedPath, State};
use axum::http::{Request, Response, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{any_service, delete, get, post};
use axum::{Json, Router};
use serde_json::{json, Value};
use tower_http::catch_panic::{CatchPanicLayer, ResponseForPanic};
use tower_http::trace::{DefaultOnResponse, OnResponse, TraceLayer};
use tracing::Span;

use crate::auth::Tenant;
use crate::failopen::Component;
use crate::state::AppState;
use error::ApiError;

/// Every `(method, path)` the public router serves, in `api/openapi.yaml` notation. Keep it
/// in step with [`public_router`]. `tests/contract.rs` checks that it equals the spec's
/// routes and that the router answers each one with a documented status.
pub const ROUTES: &[(&str, &str)] = &[
    ("GET", "/healthz"),
    ("GET", "/readyz"),
    ("GET", "/v1/whoami"),
    ("POST", "/v1/recall"),
    ("POST", "/v1/remember"),
    ("DELETE", "/v1/sessions/{session_id}"),
    ("POST", "/v1/ledger/reads"),
    ("POST", "/v1/ledger/check"),
    ("POST", "/v1/ledger/writes"),
    ("POST", "/v1/ledger/release"),
    ("GET", "/v1/entities/{entity}/history"),
    ("GET", "/v1/writes/{seq}"),
];

/// Public API: health probes (no auth), `/v1/*` (API key required), and `/mcp` (API key
/// and a `BAiD-Session` header required), whose tool calls run through the same `/v1/*`
/// routes in process. `/mcp` speaks MCP rather than the REST API, so it is not in
/// [`ROUTES`] or `api/openapi.yaml`.
pub fn public_router(state: AppState) -> Router {
    let inner = finish(api_routes(), state.clone());
    let mcp = any_service(mcp_http::service(inner)).layer(axum::middleware::from_fn_with_state(
        state.clone(),
        mcp_http::caller,
    ));
    finish(api_routes().route("/mcp", mcp), state)
}

/// The routes in [`ROUTES`].
fn api_routes() -> Router<AppState> {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/v1/whoami", get(whoami))
        .route("/v1/recall", post(api::recall))
        .route("/v1/remember", post(api::remember))
        .route("/v1/sessions/{session_id}", delete(api::end_session))
        .route("/v1/ledger/reads", post(api::ledger_reads))
        .route("/v1/ledger/check", post(api::ledger_check))
        .route("/v1/ledger/writes", post(api::ledger_writes))
        .route("/v1/ledger/release", post(api::ledger_release))
        .route("/v1/entities/{entity}/history", get(why::entity_history))
        .route("/v1/writes/{seq}", get(why::write))
}

/// The fallback, panic handling and request spans every public route gets.
fn finish(routes: Router<AppState>, state: AppState) -> Router {
    routes
        .fallback(not_found)
        .layer(CatchPanicLayer::custom(PanicTo500(state.clone())))
        .layer(
            TraceLayer::new_for_http()
                .make_span_with(request_span)
                .on_response(record_response),
        )
        .with_state(state)
}

fn request_span(req: &Request<Body>) -> Span {
    let route = req
        .extensions()
        .get::<MatchedPath>()
        .map_or("unmatched", MatchedPath::as_str);
    let method = match req.method().as_str() {
        m @ ("GET" | "HEAD" | "POST" | "PUT" | "DELETE" | "PATCH" | "OPTIONS" | "CONNECT"
        | "TRACE") => m,
        _ => "_OTHER",
    };
    let span = tracing::info_span!(target: telemetry::TARGET, "http.request", otel.kind = "server",
        http.request.method = method, http.route = route,
        http.response.status_code = tracing::field::Empty, otel.status_code = tracing::field::Empty);
    #[cfg(feature = "otlp")]
    telemetry::continue_trace(&span, req.headers());
    span
}

fn record_response<B>(response: &Response<B>, latency: std::time::Duration, span: &Span) {
    span.record(
        "http.response.status_code",
        i64::from(response.status().as_u16()),
    );
    if response.status().is_server_error() {
        span.record("otel.status_code", "ERROR");
    }
    DefaultOnResponse::new().on_response(response, latency, span);
}

/// Last line of fail open: a panic no inner guard caught answers with the standard
/// `internal` error (500, retryable) instead of dropping the connection, and is counted.
#[derive(Clone)]
struct PanicTo500(AppState);

impl ResponseForPanic for PanicTo500 {
    type ResponseBody = Body;

    fn response_for_panic(&mut self, _payload: Box<dyn Any + Send + 'static>) -> Response<Body> {
        self.0.engine.fail_open().panicked(Component::Request);
        ApiError::Internal.into_response()
    }
}

/// Admin API: health probes, Prometheus metrics, the audit log ([`audit`]), undo
/// ([`undo`]), cache flush ([`flush`]) and config reload ([`reload`]). Unauthenticated:
/// bind it to loopback or a private network.
pub fn admin_router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(admin_readyz))
        .route("/metrics", get(metrics))
        .route("/audit/{tenant}/events", get(audit::events))
        .route("/audit/{tenant}/report", get(audit::report))
        .route("/undo/{tenant}", post(undo::undo))
        .route("/flush", post(flush::all))
        .route("/flush/{tenant}", post(flush::tenant))
        .route("/reload", post(reload::reload))
        .fallback(not_found)
        .layer(CatchPanicLayer::custom(PanicTo500(state.clone())))
        .layer(
            TraceLayer::new_for_http()
                .make_span_with(request_span)
                .on_response(record_response),
        )
        .with_state(state)
}

/// Prometheus scrape endpoint (admin listener only): every counter, and the write history's
/// gauges, in text format 0.0.4.
async fn metrics(State(state): State<AppState>) -> impl IntoResponse {
    (
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        format!(
            "{}{}{}{}{}",
            state
                .tiers
                .as_ref()
                .map(|store| {
                    format!(
                        "{}# HELP baid_nvme_hits_total Valid disk-tier hits including queued spills.\n\
                         # TYPE baid_nvme_hits_total counter\n\
                         baid_nvme_hits_total {}\n",
                        prefetch_outcomes(store.prefetch_stats()),
                        store.nvme_hits()
                    )
                })
                .unwrap_or_default(),
            state.engine.prefetch().prometheus_text(),
            state.engine.probes().prometheus_text(),
            state.engine.fail_open().counters().prometheus_text(),
            state.engine.history().prometheus_text() + &adapters::batch_prometheus_text()
        ),
    )
}

/// Liveness: the process is up and serving HTTP.
async fn healthz() -> impl IntoResponse {
    Json(json!({ "status": "ok" }))
}

/// Readiness: 503 once shutdown has begun, so traffic drains away. While a backend is failing
/// or a tenant's cache is bypassed it stays 200 with `degraded`: this replica still serves
/// (stale answers, or errors no worse than the backend's), and a 503 would pull every replica
/// during a backend outage (G25). Unauthenticated, so it names no tenants or backends.
async fn readyz(State(state): State<AppState>) -> impl IntoResponse {
    if !state.is_ready() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "status": "draining" })),
        );
    }
    let status = if state.engine.degraded().is_empty() {
        "ready"
    } else {
        "degraded"
    };
    (StatusCode::OK, Json(json!({ "status": status })))
}

/// The admin listener's readiness: the same status, plus which tenants are degraded and why,
/// and which internal components are bypassed.
async fn admin_readyz(State(state): State<AppState>) -> impl IntoResponse {
    let d = state.engine.degraded();
    let (code, status) = if !state.is_ready() {
        (StatusCode::SERVICE_UNAVAILABLE, "draining")
    } else if d.is_empty() {
        (StatusCode::OK, "ready")
    } else {
        (StatusCode::OK, "degraded")
    };
    let tenants: Vec<Value> = d
        .tenants
        .iter()
        .map(|(t, why)| {
            json!({
                "tenant": t,
                "reasons": why.iter().map(|r| r.as_str()).collect::<Vec<_>>(),
            })
        })
        .collect();
    let components: Vec<&str> = d.components.iter().map(|c| c.as_str()).collect();
    (
        code,
        Json(json!({ "status": status, "tenants": tenants, "components": components })),
    )
}

/// Which tenant the caller's API key belongs to. Lets clients check a key.
async fn whoami(tenant: Tenant) -> impl IntoResponse {
    Json(json!({ "tenant": tenant.id }))
}

async fn not_found() -> ApiError {
    ApiError::NotFound
}

/// Process totals are unlabeled. Both ratios use all admitted fills, so their
/// sum can be less than one while some fills are still pending.
fn prefetch_outcomes(stats: cache::PrefetchStats) -> String {
    let ratio = |count: u64| count as f64 / stats.filled.max(1) as f64;
    format!(
        "# HELP baid_prefetch_fills_total Speculative entries admitted to RAM.\n\
         # TYPE baid_prefetch_fills_total counter\n\
         baid_prefetch_fills_total {}\n\
         # HELP baid_prefetch_used_total Fills first promoted by demand.\n\
         # TYPE baid_prefetch_used_total counter\n\
         baid_prefetch_used_total {}\n\
         # HELP baid_prefetch_wasted_total Fills removed before promotion.\n\
         # TYPE baid_prefetch_wasted_total counter\n\
         baid_prefetch_wasted_total {}\n\
         # HELP baid_prefetch_pending Fills awaiting demand or removal.\n\
         # TYPE baid_prefetch_pending gauge\n\
         baid_prefetch_pending {}\n\
         # HELP baid_prefetch_precision_ratio Fraction of fills promoted by demand.\n\
         # TYPE baid_prefetch_precision_ratio gauge\n\
         baid_prefetch_precision_ratio {}\n\
         # HELP baid_prefetch_waste_ratio Fraction of fills removed before promotion.\n\
         # TYPE baid_prefetch_waste_ratio gauge\n\
         baid_prefetch_waste_ratio {}\n",
        stats.filled,
        stats.used,
        stats.wasted,
        stats.pending(),
        ratio(stats.used),
        ratio(stats.wasted)
    )
}

#[test]
fn ratios_include_pending_fills_in_the_denominator() {
    let text = prefetch_outcomes(cache::PrefetchStats {
        filled: 4,
        used: 1,
        wasted: 2,
    });
    assert!(text.contains("\nbaid_prefetch_precision_ratio 0.25\n"));
    assert!(text.contains("\nbaid_prefetch_waste_ratio 0.5\n"));
    assert!(text.contains("\nbaid_prefetch_pending 1\n"));
}
