//! Config reload on the admin listener: `POST /reload`, the same as SIGHUP
//! ([`crate::reload`]).
//!
//! - 200: what changed: `added`, `removed`, `rebuilt`, `resized`, `updated` (tenant ids),
//!   `ignored` (sections that need a restart) and `flush_failed`.
//! - 400 `invalid_config`: the file, a secret or a backend was refused. Nothing changed.
//! - 422 `not_supported`: the server was not started from a config file.
//!
//! Errors use the public API's body (`{"error": {"code", "message", "retryable"}}`).

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;

use crate::reload::ReloadError;
use crate::state::AppState;

/// `POST /reload`
pub async fn reload(State(state): State<AppState>) -> Response {
    match state.reload().await {
        Ok(report) => Json(report).into_response(),
        Err(e) => {
            let (status, code) = match e {
                ReloadError::NotConfigured => (StatusCode::UNPROCESSABLE_ENTITY, "not_supported"),
                _ => (StatusCode::BAD_REQUEST, "invalid_config"),
            };
            let body = json!({
                "error": { "code": code, "message": e.to_string(), "retryable": false }
            });
            (status, Json(body)).into_response()
        }
    }
}
