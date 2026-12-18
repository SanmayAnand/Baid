//! `/mcp`: the MCP tools over Streamable HTTP (ADR-019, T32), for MCP clients that connect
//! to a URL instead of launching `baid mcp`.
//!
//! Stateless: each request carries the tenant's API key and names its BAiD session in the
//! `BAiD-Session` header, and its tool call runs through the public `/v1/*` routes in
//! process, so the guard, the audit log and the metrics see it as any other call.

use std::sync::Arc;
use std::time::Duration;

use axum::body::{to_bytes, Body};
use axum::extract::{Request, State};
use axum::http::header::AUTHORIZATION;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Router;
use baid_core::SessionId;
use tower::ServiceExt;

use crate::auth::bearer;
use crate::http::error::ApiError;
use crate::state::AppState;

/// The header that names the caller's BAiD session.
pub const SESSION_HEADER: &str = "baid-session";

/// The largest MCP request body: the JSON extractor's default on the `/v1/*` routes.
const MAX_BODY_BYTES: usize = 2 << 20;

/// The largest `/v1/*` answer a tool call reads back.
const MAX_ANSWER_BYTES: usize = 16 << 20;

/// How long one tool call's request may take, as for the stdio bridge (ADR-015).
const CALL_TIMEOUT: Duration = mcp::client::DEFAULT_TIMEOUT;

/// The Streamable HTTP service, calling `api` (the public routes without `/mcp`) in process.
pub(crate) fn service(api: Router) -> mcp::HttpService {
    let local: mcp::LocalApi = Arc::new(move |req: axum::http::Request<Vec<u8>>| {
        let api = api.clone();
        Box::pin(async move {
            let resp = match api.oneshot(req.map(Body::from)).await {
                Ok(r) => r,
                Err(never) => match never {},
            };
            let (parts, body) = resp.into_parts();
            // An answer too large to read becomes an empty body, which the tool reports.
            let body = to_bytes(body, MAX_ANSWER_BYTES).await.unwrap_or_default();
            axum::http::Response::from_parts(parts, body.to_vec())
        })
    });
    mcp::streamable_http(local, CALL_TIMEOUT, MAX_BODY_BYTES)
}

/// Lets a request through only with a valid API key and a valid session name, and tells
/// the tools who is calling.
pub(crate) async fn caller(
    State(state): State<AppState>,
    mut req: Request,
    next: Next,
) -> Response {
    let Some(authorization) = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .filter(|v| bearer(v).is_some_and(|key| state.authenticate(key).is_some()))
        .map(str::to_owned)
    else {
        return ApiError::Unauthorized.into_response();
    };
    let session = match req.headers().get(SESSION_HEADER).map(|v| v.to_str()) {
        Some(Ok(s)) => match SessionId::new(s) {
            Ok(_) => s.to_owned(),
            Err(e) => {
                return ApiError::InvalidArgument(format!("BAiD-Session: {e}")).into_response()
            }
        },
        _ => {
            return ApiError::InvalidArgument(
                "name this agent's BAiD session in the BAiD-Session header; give each agent \
                 its own"
                    .into(),
            )
            .into_response()
        }
    };
    req.extensions_mut().insert(mcp::Caller {
        authorization,
        session,
    });
    next.run(req).await
}
