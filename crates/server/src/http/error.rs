//! The HTTP error contract (Code architecture section 4.1).
//!
//! Every error response has the same body:
//!
//! ```json
//! {"error": {"code": "backend_unavailable", "message": "...", "retryable": true}}
//! ```
//!
//! Clients retry only when `retryable` is true. Internal errors never reveal their cause.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use baid_core::{BackendError, RequestError, TokenBudgetError};
use serde_json::json;
use session::StaleWrite;

/// An error returned to an API caller.
#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    /// Missing, malformed or unknown API key.
    #[error("unauthorized")]
    Unauthorized,
    /// The request is malformed or breaks a limit.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    /// The token budget is below the minimum.
    #[error("budget too small")]
    BudgetTooSmall,
    /// The backend failed.
    #[error(transparent)]
    Backend(#[from] BackendError),
    /// The tenant is over its request rate.
    #[error("rate limited")]
    RateLimited,
    /// No such route.
    #[error("not found")]
    NotFound,
    /// The route exists but what it names does not: a write the history does not hold, or
    /// the history is off (ADR-020). Same code as [`ApiError::NotFound`], with a reason.
    #[error("{0}")]
    Missing(String),
    /// Something inside BAiD failed. Details go to the log, never to the caller.
    #[error("internal")]
    Internal,
    /// Protect mode refused a write: another session changed these entities after this
    /// session last saw them (ADR-012). `writes`: entities the fact is about; `reads`:
    /// entities it was `based_on` (TG4).
    #[error("stale write: {} entities changed by another session since this session last read them; recall them and retry", .writes.len() + .reads.len())]
    StaleWrite {
        /// Entities the fact is about.
        writes: Vec<StaleWrite>,
        /// Entities the fact relied on.
        reads: Vec<StaleWrite>,
    },
}

impl ApiError {
    /// Every code an error response can carry. `api/openapi.yaml` lists exactly these;
    /// the contract test checks it.
    pub const CODES: &'static [&'static str] = &[
        "unauthorized",
        "invalid_argument",
        "budget_too_small",
        "backend_unavailable",
        "backend_error",
        "rate_limited",
        "not_found",
        "internal",
        "stale_write",
    ];

    /// HTTP status.
    pub fn status(&self) -> StatusCode {
        match self {
            ApiError::Unauthorized => StatusCode::UNAUTHORIZED,
            ApiError::InvalidArgument(_) | ApiError::BudgetTooSmall => StatusCode::BAD_REQUEST,
            ApiError::Backend(BackendError::Rejected(_)) => StatusCode::BAD_GATEWAY,
            ApiError::Backend(_) => StatusCode::SERVICE_UNAVAILABLE,
            ApiError::RateLimited => StatusCode::TOO_MANY_REQUESTS,
            ApiError::NotFound | ApiError::Missing(_) => StatusCode::NOT_FOUND,
            ApiError::Internal => StatusCode::INTERNAL_SERVER_ERROR,
            ApiError::StaleWrite { .. } => StatusCode::CONFLICT,
        }
    }

    /// Stable machine-readable code.
    pub fn code(&self) -> &'static str {
        match self {
            ApiError::Unauthorized => "unauthorized",
            ApiError::InvalidArgument(_) => "invalid_argument",
            ApiError::BudgetTooSmall => "budget_too_small",
            ApiError::Backend(BackendError::Rejected(_)) => "backend_error",
            ApiError::Backend(_) => "backend_unavailable",
            ApiError::RateLimited => "rate_limited",
            ApiError::NotFound | ApiError::Missing(_) => "not_found",
            ApiError::Internal => "internal",
            ApiError::StaleWrite { .. } => "stale_write",
        }
    }

    /// Whether the same request may succeed if retried.
    pub fn retryable(&self) -> bool {
        match self {
            ApiError::Backend(e) => e.is_retryable(),
            ApiError::RateLimited | ApiError::Internal => true,
            // Not `StaleWrite`: the same write fails the same way until the agent recalls the
            // changed entities and rebuilds the fact, so a generic retry would loop.
            _ => false,
        }
    }

    /// The message shown to the caller.
    fn public_message(&self) -> String {
        match self {
            ApiError::Internal => "internal error".to_owned(),
            other => other.to_string(),
        }
    }
}

impl From<RequestError> for ApiError {
    fn from(e: RequestError) -> Self {
        ApiError::InvalidArgument(e.to_string())
    }
}

impl From<TokenBudgetError> for ApiError {
    fn from(e: TokenBudgetError) -> Self {
        match e {
            TokenBudgetError::TooSmall(_) => ApiError::BudgetTooSmall,
            TokenBudgetError::TooLarge(_) => ApiError::InvalidArgument(e.to_string()),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut body = json!({
            "error": {
                "code": self.code(),
                "message": self.public_message(),
                "retryable": self.retryable(),
            }
        });
        if let ApiError::StaleWrite { writes, reads } = &self {
            let list = |ws: &[StaleWrite]| -> serde_json::Value {
                json!(crate::http::api::stale_json(ws))
            };
            body["error"]["stale_writes"] = list(writes);
            if !reads.is_empty() {
                body["error"]["stale_reads"] = list(reads);
            }
        }
        (self.status(), Json(body)).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn mapping_matches_the_spec_table() {
        let cases: Vec<(ApiError, u16, &str, bool)> = vec![
            (ApiError::Unauthorized, 401, "unauthorized", false),
            (
                ApiError::InvalidArgument("x".into()),
                400,
                "invalid_argument",
                false,
            ),
            (ApiError::BudgetTooSmall, 400, "budget_too_small", false),
            (
                BackendError::Timeout(Duration::from_secs(1)).into(),
                503,
                "backend_unavailable",
                true,
            ),
            (
                BackendError::Unavailable("x".into()).into(),
                503,
                "backend_unavailable",
                true,
            ),
            (
                BackendError::CircuitOpen.into(),
                503,
                "backend_unavailable",
                true,
            ),
            (
                BackendError::Rejected("x".into()).into(),
                502,
                "backend_error",
                false,
            ),
            (ApiError::RateLimited, 429, "rate_limited", true),
            (ApiError::Internal, 500, "internal", true),
            (ApiError::NotFound, 404, "not_found", false),
            (ApiError::Missing("x".into()), 404, "not_found", false),
            (
                ApiError::StaleWrite {
                    writes: Vec::new(),
                    reads: Vec::new(),
                },
                409,
                "stale_write",
                false,
            ),
        ];
        let mut seen = std::collections::BTreeSet::new();
        for (err, status, code, retry) in cases {
            assert_eq!(err.status().as_u16(), status, "{err:?}");
            assert_eq!(err.code(), code, "{err:?}");
            assert_eq!(err.retryable(), retry, "{err:?}");
            seen.insert(code);
        }
        let all: std::collections::BTreeSet<_> = ApiError::CODES.iter().copied().collect();
        assert_eq!(
            seen, all,
            "CODES must list exactly the codes the variants produce"
        );
    }

    #[test]
    fn budget_errors_map_to_codes() {
        assert_eq!(
            ApiError::from(TokenBudgetError::TooSmall(10)).code(),
            "budget_too_small"
        );
        assert_eq!(
            ApiError::from(TokenBudgetError::TooLarge(99_999)).code(),
            "invalid_argument"
        );
    }
}
