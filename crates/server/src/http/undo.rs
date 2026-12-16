//! Undo on the admin listener (ADR-020): `POST /undo/{tenant}` with
//! `{"node": "...", "dry_run": false, "force": false}`.
//!
//! Deletes the item a proxy write added, so the teammate's fact it buried is the newest
//! again. The answer carries the deleted item's text: BAiD keeps no copy, so it is the only
//! one left, and a delete cannot be reversed (`remember` it again to put it back).
//!
//! - 200: done (`undone`, the undo's `seq`, `item`, `forced`, `forced_over`); a dry run
//!   (`dry_run: true`, the `item`, the `later` writes with `built_on`, and the `conflict`
//!   the undo would get); or `already_undone: true` with the undo's `seq`.
//! - 409 `undo_conflict`, with `reason` (`dependents`, `history_incomplete`,
//!   `write_in_flight`) and the `later` writes; `force: true` goes ahead.
//! - 422 `not_supported`: the tenant's backend cannot delete single items.
//! - 404 `not_found`: an unknown tenant, or an item neither the history nor the store knows.
//! - 400 `invalid_argument`: a bad body.
//!
//! Errors use the public API's body (`{"error": {"code", "message", "retryable"}}`).

use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use baid_core::{MemoryItem, NodeId, TenantId};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::audit::fmt_at;
use crate::auth::Tenant;
use crate::engine::{Conflict, Later, Undo, UndoError};
use crate::history::WriteRecord;
use crate::state::AppState;

/// The body of `POST /undo/{tenant}`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UndoBody {
    /// The item to delete: a `remember`'s `id`, or a history record's `node`.
    pub node: String,
    /// Say what would happen; delete nothing.
    #[serde(default)]
    pub dry_run: bool,
    /// Go ahead over a conflict.
    #[serde(default)]
    pub force: bool,
}

fn error(code: &str, message: impl Into<String>) -> Value {
    json!({ "error": { "code": code, "message": message.into(), "retryable": false } })
}

fn answer(status: StatusCode, code: &str, message: impl Into<String>) -> Response {
    (status, Json(error(code, message))).into_response()
}

/// `POST /undo/{tenant}`
pub async fn undo(
    State(state): State<AppState>,
    Path(tenant): Path<String>,
    b: Result<Json<UndoBody>, JsonRejection>,
) -> Response {
    let Some((id, config)) = TenantId::new(&tenant)
        .ok()
        .and_then(|t| state.tenant_config(&t).map(|c| (t, c)))
    else {
        return answer(StatusCode::NOT_FOUND, "not_found", "no such tenant");
    };
    let b = match b {
        Ok(Json(b)) => b,
        Err(e) => return answer(StatusCode::BAD_REQUEST, "invalid_argument", e.body_text()),
    };
    let node = match NodeId::new(&b.node) {
        Ok(n) => n,
        Err(e) => {
            return answer(
                StatusCode::BAD_REQUEST,
                "invalid_argument",
                format!("node: {e}"),
            )
        }
    };
    let t = Tenant { id, config };
    let since = fmt_at(state.engine.history().since());
    match state.engine.undo(&t, &node, b.dry_run, b.force).await {
        Ok(Undo::Done {
            record,
            item,
            seq,
            forced,
            forced_over,
        }) => Json(json!({
            "undone": undone(record.as_ref(), &node, &item),
            "seq": seq,
            "item": item_json(&item),
            "forced": forced,
            "forced_over": forced_over,
            "since": since,
        }))
        .into_response(),
        Ok(Undo::DryRun {
            record,
            item,
            later,
            conflict,
        }) => Json(json!({
            "dry_run": true,
            "undone": undone(record.as_ref(), &node, &item),
            "item": item_json(&item),
            "later": later_json(&later),
            "conflict": conflict.as_ref().map(conflict_json),
            "since": since,
        }))
        .into_response(),
        Ok(Undo::AlreadyUndone { record, by }) => Json(json!({
            "already_undone": true,
            "undone": { "seq": record.seq, "node": node, "session": record.session },
            "seq": by,
            "since": since,
        }))
        .into_response(),
        Err(UndoError::Conflict { conflict, later }) => {
            let mut body = error("undo_conflict", &conflict.message);
            body["error"]["reason"] = json!(conflict.reason.as_str());
            body["error"]["later"] = json!(later_json(&later));
            (StatusCode::CONFLICT, Json(body)).into_response()
        }
        Err(UndoError::NotSupported) => answer(
            StatusCode::UNPROCESSABLE_ENTITY,
            "not_supported",
            "this tenant's backend cannot delete single items, so its writes cannot be undone",
        ),
        Err(UndoError::NotFound(m)) => answer(StatusCode::NOT_FOUND, "not_found", m),
        Err(UndoError::Api(e)) => e.into_response(),
    }
}

/// The undone write: from its record when the history holds it, else from the item.
fn undone(record: Option<&WriteRecord>, node: &NodeId, item: &MemoryItem) -> Value {
    match record {
        Some(r) => json!({
            "seq": r.seq,
            "node": node,
            "session": r.session,
            "entities": r.entities.iter().map(|v| &v.entity).collect::<Vec<_>>(),
        }),
        None => json!({ "node": node, "entities": item.entities }),
    }
}

fn item_json(i: &MemoryItem) -> Value {
    json!({
        "id": i.id,
        "text": &*i.text,
        "entities": i.entities,
        "as_of": i.as_of.map(fmt_at),
    })
}

fn later_json(later: &[Later]) -> Vec<Value> {
    later
        .iter()
        .map(|l| {
            let mut j = l.record.json();
            j["built_on"] = json!(l.built_on);
            j
        })
        .collect()
}

fn conflict_json(c: &Conflict) -> Value {
    json!({ "reason": c.reason.as_str(), "message": c.message })
}
