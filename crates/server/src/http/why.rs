//! "Why" (ADR-020): an entity's recent writes and one write, from the write history.
//!
//! - `GET /v1/entities/{entity}/history?limit=20`: the entity's writes held in the history,
//!   newest first, each with what its session had seen and the entity's newest write just
//!   before it, so the chain of writes (and any stale one) can be read top-down. `since` is
//!   when the history began (the process start); `complete` is false when the entity's
//!   records were evicted by the tenant's cap; `more` says `limit` cut the list.
//! - `GET /v1/writes/{seq}`: one write by its number, so a finding's `latest` can be
//!   followed. `not_found` when the history does not hold it (evicted, before a restart,
//!   never used).
//!
//! Both answer `not_found` when the tenant's history is off (`guard = "off"` or
//! `history_max_records = 0`), so an empty answer always means "no writes held".

use axum::extract::rejection::QueryRejection;
use axum::extract::{Path, Query, State};
use axum::Json;
use baid_core::EntityId;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::audit::fmt_at;
use crate::auth::Tenant;
use crate::http::error::ApiError;
use crate::state::AppState;

/// Most writes one history answer lists.
pub const MAX_LIMIT: usize = 200;
/// Writes listed when `limit` is not given.
pub const DEFAULT_LIMIT: usize = 20;

/// The query of `GET /v1/entities/{entity}/history`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryQuery {
    /// Most writes to list, 1 to 200.
    pub limit: Option<usize>,
}

/// `GET /v1/entities/{entity}/history`
pub async fn entity_history(
    State(state): State<AppState>,
    tenant: Tenant,
    Path(entity): Path<String>,
    q: Result<Query<HistoryQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let Query(q) = q.map_err(|e| ApiError::InvalidArgument(e.body_text()))?;
    let limit = q.limit.unwrap_or(DEFAULT_LIMIT);
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Err(ApiError::InvalidArgument(format!(
            "limit must be 1 to {MAX_LIMIT}"
        )));
    }
    let entity = EntityId::new(&entity).map_err(|e| ApiError::InvalidArgument(e.to_string()))?;
    let h = state.engine.entity_history(&tenant, &entity, limit)?;
    Ok(Json(json!({
        "entity": entity,
        "since": fmt_at(state.engine.history().since()),
        "complete": h.complete,
        "more": h.more,
        "writes": h.records.iter().map(|r| r.json()).collect::<Vec<_>>(),
    })))
}

/// `GET /v1/writes/{seq}`
pub async fn write(
    State(state): State<AppState>,
    tenant: Tenant,
    Path(seq): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let seq: u64 = seq
        .parse()
        .map_err(|_| ApiError::InvalidArgument("seq must be a write number".into()))?;
    let r = state.engine.write_record(&tenant, seq)?;
    Ok(Json(json!({
        "since": fmt_at(state.engine.history().since()),
        "write": r.json(),
    })))
}
