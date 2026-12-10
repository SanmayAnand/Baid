//! The audit log on the admin listener (ADR-016):
//!
//! - `GET /audit/{tenant}/events?from=YYYY-MM-DD&to=YYYY-MM-DD`: the raw lines of those
//!   UTC days, oldest first, as `application/x-ndjson`, streamed.
//! - `GET /audit/{tenant}/report?from=...&to=...`: the report ([`crate::audit::report`]).
//!
//! Both days are inclusive; `to` defaults to today and `from` to a week ending at `to`. A
//! window is at most `audit.retention` days. Errors use the public API's body
//! (`{"error": {"code", "message", "retryable"}}`): `invalid_argument` (400) for a bad
//! window, `not_found` (404) for an unknown tenant or when the audit log is off.

use std::collections::VecDeque;
use std::path::PathBuf;

use axum::body::{Body, Bytes};
use axum::extract::rejection::QueryRejection;
use axum::extract::{Path, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use baid_core::TenantId;
use serde::Deserialize;
use serde_json::json;
use tokio::io::AsyncReadExt;
use tracing::error;

use crate::audit::report::{self, day_files};
use crate::audit::{today, AuditWriter};
use crate::state::AppState;

/// The `from` and `to` query parameters.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WindowQuery {
    /// First day, `YYYY-MM-DD`, inclusive.
    pub from: Option<String>,
    /// Last day, `YYYY-MM-DD`, inclusive.
    pub to: Option<String>,
}

/// An error answer, in the public API's error body.
pub struct AdminError {
    status: StatusCode,
    code: &'static str,
    message: String,
}

impl IntoResponse for AdminError {
    fn into_response(self) -> Response {
        let body = json!({
            "error": { "code": self.code, "message": self.message, "retryable": false }
        });
        (self.status, Json(body)).into_response()
    }
}

fn error(status: StatusCode, code: &'static str, message: impl Into<String>) -> AdminError {
    AdminError {
        status,
        code,
        message: message.into(),
    }
}

/// The audit writer, the tenant and the window, or the error response.
fn resolve(
    state: &AppState,
    tenant: &str,
    q: Result<Query<WindowQuery>, QueryRejection>,
) -> Result<(AuditWriter, TenantId, time::Date, time::Date), AdminError> {
    let Some(w) = state.audit_writer() else {
        return Err(error(
            StatusCode::NOT_FOUND,
            "not_found",
            "the audit log is off; set [audit] dir to turn it on",
        ));
    };
    let tenant = TenantId::new(tenant)
        .ok()
        .filter(|t| state.tenant_config(t).is_some())
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "not_found", "no such tenant"))?;
    let Query(q) =
        q.map_err(|e| error(StatusCode::BAD_REQUEST, "invalid_argument", e.body_text()))?;
    let (from, to) = report::window(
        q.from.as_deref(),
        q.to.as_deref(),
        w.retention_days(),
        today(),
    )
    .map_err(|e| error(StatusCode::BAD_REQUEST, "invalid_argument", e))?;
    Ok((w.clone(), tenant, from, to))
}

/// `GET /audit/{tenant}/events`
pub async fn events(
    State(state): State<AppState>,
    Path(tenant): Path<String>,
    q: Result<Query<WindowQuery>, QueryRejection>,
) -> Response {
    let (w, tenant, from, to) = match resolve(&state, &tenant, q) {
        Ok(r) => r,
        Err(e) => return e.into_response(),
    };
    let dir = w.dir().to_owned();
    // spawn-ok: blocking directory listing, awaited here
    let files = tokio::task::spawn_blocking(move || day_files(&dir, &tenant, from, to))
        .await
        .unwrap_or_default();
    (
        [(header::CONTENT_TYPE, "application/x-ndjson")],
        Body::from_stream(lines(files)),
    )
        .into_response()
}

/// `GET /audit/{tenant}/report`
pub async fn report(
    State(state): State<AppState>,
    Path(tenant): Path<String>,
    q: Result<Query<WindowQuery>, QueryRejection>,
) -> Response {
    let (w, tenant, from, to) = match resolve(&state, &tenant, q) {
        Ok(r) => r,
        Err(e) => return e.into_response(),
    };
    let dir = w.dir().to_owned();
    // spawn-ok: blocking file reads, awaited here
    let built = tokio::task::spawn_blocking(move || report::build(&dir, &tenant, from, to)).await;
    match built {
        Ok(Ok(r)) => Json(r).into_response(),
        Ok(Err(e)) => {
            error!(error = %e, "audit report failed");
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                "could not read the audit log",
            )
            .into_response()
        }
        Err(_) => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal",
            "internal error",
        )
        .into_response(),
    }
}

/// Read size for streaming a day file.
const CHUNK: usize = 64 * 1024;

struct Streaming {
    files: VecDeque<PathBuf>,
    current: Option<tokio::fs::File>,
    last: u8,
}

/// The files' bytes in order. A file that does not end in a newline (a line cut short by a
/// crash) gets one, so the next file's first line starts on its own.
fn lines(
    files: Vec<PathBuf>,
) -> impl futures::Stream<Item = std::io::Result<Bytes>> + Send + 'static {
    let s = Streaming {
        files: files.into(),
        current: None,
        last: b'\n',
    };
    futures::stream::unfold(s, |mut s| async move {
        loop {
            let Some(f) = s.current.as_mut() else {
                let path = s.files.pop_front()?;
                match tokio::fs::File::open(&path).await {
                    Ok(f) => s.current = Some(f),
                    // Deleted by retention since it was listed.
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Some((Err(e), s)),
                }
                continue;
            };
            let mut buf = vec![0u8; CHUNK];
            match f.read(&mut buf).await {
                Ok(0) => {
                    s.current = None;
                    if s.last != b'\n' {
                        s.last = b'\n';
                        return Some((Ok(Bytes::from_static(b"\n")), s));
                    }
                }
                Ok(n) => {
                    buf.truncate(n);
                    s.last = buf[n - 1];
                    return Some((Ok(Bytes::from(buf)), s));
                }
                Err(e) => {
                    s.current = None;
                    return Some((Err(e), s));
                }
            }
        }
    })
}
