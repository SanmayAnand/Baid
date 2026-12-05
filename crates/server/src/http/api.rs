//! `/v1` request and response bodies, and their handlers.

use std::time::Duration;

use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use baid_core::{
    EntityId, Fact, Filters, MemoryItem, NodeId, RecallRequest, SessionId, TokenBudget,
};
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use session::{ReservationId, StaleWrite, WriteState};

use crate::auth::Tenant;
use crate::engine::Reservation;
use crate::http::error::ApiError;
use crate::state::AppState;

/// `POST /v1/recall`
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecallBody {
    /// The agent session.
    pub session_id: SessionId,
    /// The question.
    pub query: String,
    /// Tokens of context wanted (64 to 32000; default 2000).
    #[serde(default)]
    pub token_budget: Option<u32>,
    /// Only items mentioning one of these entities.
    #[serde(default)]
    pub entity_ids: Vec<EntityId>,
    /// Only items with one of these labels.
    #[serde(default)]
    pub labels: Vec<String>,
    /// Only items recorded at or after this time (RFC 3339).
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub since: Option<OffsetDateTime>,
    /// Oldest cached answer accepted, in ms; 0 skips the cache.
    #[serde(default)]
    pub max_staleness_ms: Option<u64>,
}

/// Response to `POST /v1/recall`.
#[derive(Debug, Serialize)]
pub struct RecallResponse {
    /// The packed items, in reading order.
    pub items: Vec<MemoryItem>,
    /// Tokens used by `items`.
    pub tokens: u32,
    /// Items dropped as duplicates or to fit the budget.
    pub dropped: u32,
    /// `hit`, `miss` or `stale` (backend failing, expired entry served; G23).
    pub cache: &'static str,
    /// Age of the cached entry served, in ms: present for `hit` and `stale`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub age_ms: Option<u64>,
}

/// `POST /v1/remember`
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RememberBody {
    /// The agent session.
    pub session_id: SessionId,
    /// The fact.
    pub text: String,
    /// Entities the fact is about.
    #[serde(default)]
    pub entities: Vec<EntityId>,
    /// Free-form labels.
    #[serde(default)]
    pub labels: Vec<String>,
    /// When the fact became true (RFC 3339).
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub as_of: Option<OffsetDateTime>,
    /// Retrying with the same key applies the write once.
    #[serde(default)]
    pub idempotency_key: Option<String>,
    /// Entities the fact relied on without being about them (stale reads, TG4).
    #[serde(default)]
    pub based_on: Vec<EntityId>,
}

/// Response to `POST /v1/remember`.
#[derive(Debug, Serialize)]
pub struct RememberResponse {
    /// The backend's id for the stored fact.
    pub id: NodeId,
    /// Every entity the write touched.
    pub entities: Vec<EntityId>,
    /// The item's version, if the backend tracks them.
    pub version: Option<u64>,
    /// True if this is the stored answer to an earlier request with the same key.
    pub replayed: bool,
    /// Entities another session wrote after this session last saw them. The write was
    /// applied anyway (shadow mode). Omitted when empty.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub stale_writes: Vec<StaleWriteJson>,
    /// `based_on` entities another session changed after this session last saw them.
    /// Omitted when empty.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub stale_reads: Vec<StaleWriteJson>,
    /// Entities of this write the stale check could not cover: another session wrote them
    /// and this session never read them. Reported, never refused. Omitted when empty.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub unchecked: Vec<EntityId>,
}

/// One entity a write was stale for: in a `remember` answer, a check answer, or the body
/// of a `409 stale_write`.
#[derive(Debug, Serialize)]
pub struct StaleWriteJson {
    /// The entity.
    pub entity: EntityId,
    /// Write number of the newest version this session had seen.
    pub seen: u64,
    /// Write number of the entity's newest write.
    pub latest: u64,
    /// The session that made that write.
    pub by: SessionId,
    /// True when that write is a reservation not yet confirmed (ADR-017).
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub pending: bool,
    /// With `pending`, the time left before that reservation expires.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_in_ms: Option<u64>,
    /// True when that write is a reservation that ended without a report.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub assumed: bool,
}

impl From<&StaleWrite> for StaleWriteJson {
    fn from(w: &StaleWrite) -> Self {
        let (pending, expires_in_ms, assumed) = match w.state {
            WriteState::Confirmed => (false, None, false),
            WriteState::Pending { expires_in } => (true, Some(millis(expires_in)), false),
            WriteState::Assumed => (false, None, true),
        };
        StaleWriteJson {
            entity: w.entity.clone(),
            seen: w.seen,
            latest: w.latest,
            by: w.by.clone(),
            pending,
            expires_in_ms,
            assumed,
        }
    }
}

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// `POST /v1/ledger/reads` (ADR-014): what a store wrapper's session read from the store.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LedgerReadBody {
    /// The agent session.
    pub session_id: SessionId,
    /// The entities it read.
    pub entities: Vec<EntityId>,
}

/// `POST /v1/ledger/check` (ADR-014): a write a store wrapper is about to make.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LedgerCheckBody {
    /// The agent session.
    pub session_id: SessionId,
    /// Entities the write is about.
    pub entities: Vec<EntityId>,
    /// Entities the write relied on without being about them.
    #[serde(default)]
    pub based_on: Vec<EntityId>,
    /// Reserve the write if the check lets it through (ADR-017).
    #[serde(default)]
    pub reserve: bool,
}

/// `POST /v1/ledger/writes` (ADR-014): a write a store wrapper has made.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LedgerWriteBody {
    /// The agent session.
    pub session_id: SessionId,
    /// Entities the write is about.
    pub entities: Vec<EntityId>,
    /// Entities the write relied on without being about them.
    #[serde(default)]
    pub based_on: Vec<EntityId>,
    /// The reservation this write confirms (ADR-017).
    #[serde(default)]
    pub reservation: Option<String>,
}

/// `POST /v1/ledger/release` (ADR-017): a reservation whose store write failed.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LedgerReleaseBody {
    /// The agent session.
    pub session_id: SessionId,
    /// The reservation.
    pub reservation: String,
}

/// A reservation in a check's answer.
#[derive(Debug, Serialize)]
pub struct ReservationJson {
    /// Its id.
    pub id: String,
    /// Time left before it expires if the write is neither reported nor released.
    pub expires_in_ms: u64,
}

impl From<Reservation> for ReservationJson {
    fn from(r: Reservation) -> Self {
        ReservationJson {
            id: r.id.to_string(),
            expires_in_ms: millis(r.expires_in),
        }
    }
}

/// Response to `POST /v1/ledger/check`: the same findings a `remember` reports, each
/// omitted when empty, and the reservation if one was made.
#[derive(Debug, Serialize)]
pub struct LedgerCheckResponse {
    /// The write's reservation (ADR-017). Omitted when none was asked for or made.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reservation: Option<ReservationJson>,
    /// Entities another session wrote after this session last saw them (shadow mode).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub stale_writes: Vec<StaleWriteJson>,
    /// `based_on` entities another session wrote after this session last saw them.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub stale_reads: Vec<StaleWriteJson>,
    /// Entities the check could not cover. Reported, never refused.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub unchecked: Vec<EntityId>,
}

/// Findings as they appear in a response body.
pub fn stale_json(ws: &[StaleWrite]) -> Vec<StaleWriteJson> {
    ws.iter().map(StaleWriteJson::from).collect()
}

fn reservation_id(s: String) -> Result<ReservationId, ApiError> {
    ReservationId::new(s).map_err(|e| ApiError::InvalidArgument(e.to_string()))
}

fn body<T>(b: Result<Json<T>, JsonRejection>) -> Result<T, ApiError> {
    b.map(|Json(v)| v)
        .map_err(|e| ApiError::InvalidArgument(e.body_text()))
}

/// `POST /v1/recall`
pub async fn recall(
    State(state): State<AppState>,
    tenant: Tenant,
    b: Result<Json<RecallBody>, JsonRejection>,
) -> Result<Json<RecallResponse>, ApiError> {
    let b = body(b)?;
    let budget = match b.token_budget {
        Some(n) => TokenBudget::new(n)?,
        None => TokenBudget::default(),
    };
    let req = RecallRequest {
        session: b.session_id,
        query: b.query,
        budget,
        filters: Filters {
            entity_ids: b.entity_ids,
            since: b.since,
            labels: b.labels,
        },
        max_staleness: b.max_staleness_ms.map(Duration::from_millis),
    };
    let r = state.engine.recall(&tenant, req).await?;
    Ok(Json(RecallResponse {
        items: r.packed.items,
        tokens: r.packed.tokens,
        dropped: r.packed.dropped,
        cache: r.outcome.as_str(),
        age_ms: r
            .age
            .map(|a| u64::try_from(a.as_millis()).unwrap_or(u64::MAX)),
    }))
}

/// `POST /v1/remember`
pub async fn remember(
    State(state): State<AppState>,
    tenant: Tenant,
    b: Result<Json<RememberBody>, JsonRejection>,
) -> Result<Json<RememberResponse>, ApiError> {
    let b = body(b)?;
    let fact = Fact {
        text: b.text,
        entities: b.entities,
        labels: b.labels,
        as_of: b.as_of,
        idempotency_key: b.idempotency_key,
    };
    let r = state
        .engine
        .remember_based_on(&tenant, &b.session_id, fact, &b.based_on)
        .await?;
    Ok(Json(RememberResponse {
        id: r.node,
        entities: r.entities,
        version: r.version,
        replayed: r.replayed,
        stale_writes: stale_json(&r.stale_writes),
        stale_reads: stale_json(&r.stale_reads),
        unchecked: r.unchecked,
    }))
}

/// `POST /v1/ledger/reads`: record what a store wrapper's session read. Always 204.
pub async fn ledger_reads(
    State(state): State<AppState>,
    tenant: Tenant,
    b: Result<Json<LedgerReadBody>, JsonRejection>,
) -> Result<StatusCode, ApiError> {
    let b = body(b)?;
    state
        .engine
        .ledger_read(&tenant, &b.session_id, &b.entities)?;
    Ok(StatusCode::NO_CONTENT)
}

/// `POST /v1/ledger/check`: the stale check before a store wrapper's write.
pub async fn ledger_check(
    State(state): State<AppState>,
    tenant: Tenant,
    b: Result<Json<LedgerCheckBody>, JsonRejection>,
) -> Result<Json<LedgerCheckResponse>, ApiError> {
    let b = body(b)?;
    let c =
        state
            .engine
            .ledger_check(&tenant, &b.session_id, &b.entities, &b.based_on, b.reserve)?;
    Ok(Json(LedgerCheckResponse {
        reservation: c.reservation.map(ReservationJson::from),
        stale_writes: stale_json(&c.stale_writes),
        stale_reads: stale_json(&c.stale_reads),
        unchecked: c.unchecked,
    }))
}

/// `POST /v1/ledger/writes`: record a write a store wrapper applied. Always 204.
pub async fn ledger_writes(
    State(state): State<AppState>,
    tenant: Tenant,
    b: Result<Json<LedgerWriteBody>, JsonRejection>,
) -> Result<StatusCode, ApiError> {
    let b = body(b)?;
    let reservation = b.reservation.map(reservation_id).transpose()?;
    state
        .engine
        .ledger_written(
            &tenant,
            &b.session_id,
            &b.entities,
            &b.based_on,
            reservation.as_ref(),
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

/// `POST /v1/ledger/release`: end a reservation whose store write failed. Always 204.
pub async fn ledger_release(
    State(state): State<AppState>,
    tenant: Tenant,
    b: Result<Json<LedgerReleaseBody>, JsonRejection>,
) -> Result<StatusCode, ApiError> {
    let b = body(b)?;
    let id = reservation_id(b.reservation)?;
    state.engine.ledger_release(&tenant, &b.session_id, &id);
    Ok(StatusCode::NO_CONTENT)
}

/// `DELETE /v1/sessions/{id}`: forget a session. Idempotent; always 204.
pub async fn end_session(
    State(state): State<AppState>,
    tenant: Tenant,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let session = SessionId::new(&id).map_err(|e| ApiError::InvalidArgument(e.to_string()))?;
    state.engine.end_session(&tenant, &session);
    Ok(StatusCode::NO_CONTENT)
}
