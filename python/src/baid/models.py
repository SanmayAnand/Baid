"""Request and response bodies of the BAiD HTTP API, written by hand from `api/openapi.yaml`.

`tests/test_contract.py` checks every model here against the pinned copy of the contract in
`contract/openapi.yaml`: field names, which fields are required, field types, and the known
values of the enumerations. Change both together.

Two rules from the API's versioning section shape these models:

- **Responses are lenient.** Unknown fields are ignored, and fields the API declares as
  enumerations that may grow (`cache`, error `code`, `status`) are plain strings, so a newer
  BAiD never breaks an older SDK. The values this SDK knows are in the `KNOWN_*` sets.
- **Requests are strict.** An unknown field is a programming error, so it raises at once
  rather than being sent. Length and range limits are left to the server, which reports them
  as `invalid_argument`; repeating them here would reject requests a newer BAiD accepts.
"""

from __future__ import annotations

from datetime import datetime

from pydantic import AwareDatetime, BaseModel, ConfigDict

__all__ = [
    "KNOWN_CACHE_VALUES",
    "KNOWN_ERROR_CODES",
    "KNOWN_STATUS_VALUES",
    "ErrorBody",
    "ErrorDetail",
    "LedgerCheckResponse",
    "LedgerReadRequest",
    "LedgerWriteRequest",
    "MemoryItem",
    "RecallRequest",
    "RecallResponse",
    "RememberRequest",
    "RememberResponse",
    "StaleWrite",
    "Status",
    "WhoAmI",
]

KNOWN_ERROR_CODES: frozenset[str] = frozenset(
    {
        "unauthorized",
        "invalid_argument",
        "budget_too_small",
        "backend_unavailable",
        "backend_error",
        "rate_limited",
        "not_found",
        "internal",
        "stale_write",
    }
)
"""Error codes this SDK knows. A code outside this set is still accepted (ADR-015)."""

KNOWN_CACHE_VALUES: frozenset[str] = frozenset({"hit", "partial", "miss", "stale"})
"""Values of `RecallResponse.cache` this SDK knows. Others are accepted as they are."""

KNOWN_STATUS_VALUES: frozenset[str] = frozenset({"ok", "ready", "degraded", "draining"})
"""Values of `Status.status` this SDK knows. Others are accepted as they are."""


class _Request(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class _Response(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)


# --- Requests -----------------------------------------------------------------------------


class RecallRequest(_Request):
    """Body of `POST /v1/recall`. Optional fields left as `None` are not sent."""

    session_id: str
    query: str
    token_budget: int | None = None
    entity_ids: list[str] | None = None
    labels: list[str] | None = None
    since: AwareDatetime | None = None
    max_staleness_ms: int | None = None


class RememberRequest(_Request):
    """Body of `POST /v1/remember`. Optional fields left as `None` are not sent."""

    session_id: str
    text: str
    entities: list[str] | None = None
    labels: list[str] | None = None
    as_of: AwareDatetime | None = None
    idempotency_key: str | None = None
    based_on: list[str] | None = None


class LedgerReadRequest(_Request):
    """Body of `POST /v1/ledger/reads`: entities a store wrapper's session read (ADR-014)."""

    session_id: str
    entities: list[str]


class LedgerCheckRequest(_Request):
    """Body of `POST /v1/ledger/check`: a write a store wrapper is about to make (ADR-014),
    and whether to reserve it if it may go ahead (ADR-017). Fields left as `None` are not
    sent."""

    session_id: str
    entities: list[str]
    based_on: list[str] | None = None
    reserve: bool | None = None


class LedgerWriteRequest(_Request):
    """Body of `POST /v1/ledger/writes`: a write a store wrapper has made (ADR-014), with the
    reservation it confirms, if any (ADR-017). Fields left as `None` are not sent. The SDK
    also sends this shape to `/v1/ledger/check` (a subset of `LedgerCheckRequest`)."""

    session_id: str
    entities: list[str]
    based_on: list[str] | None = None
    reservation: str | None = None


class LedgerReleaseRequest(_Request):
    """Body of `POST /v1/ledger/release`: a reservation whose store write failed (ADR-017)."""

    session_id: str
    reservation: str


# --- Responses ----------------------------------------------------------------------------


class StaleWrite(_Response):
    """An entity another session wrote after this session last saw it."""

    entity: str
    seen: int
    """Write number of the newest version of the entity this session had seen."""
    latest: int
    """Write number of the entity's newest write."""
    by: str
    """The session that made that newest write."""
    pending: bool = False
    """That write is a reservation not yet confirmed: it may not be in the store yet."""
    expires_in_ms: int | None = None
    """With `pending`, the time left before that reservation expires."""
    assumed: bool = False
    """That write is a reservation that ended without a report; BAiD assumes it landed."""


class Reservation(_Response):
    """A write reserved by a ledger check (ADR-017)."""

    id: str
    expires_in_ms: int
    """Time left before it expires if the write is neither reported nor released."""


class MemoryItem(_Response):
    """One item of recalled context."""

    id: str
    text: str
    score: float
    tokens: int
    entities: list[str]
    as_of: datetime | None = None
    source: str


class RecallResponse(_Response):
    """Body of a successful recall."""

    items: list[MemoryItem]
    tokens: int
    dropped: int
    cache: str
    """`hit`, `partial`, `miss` or `stale`; may be a value this SDK does not know."""
    age_ms: int | None = None


class RememberResponse(_Response):
    """Body of a successful remember. The three finding lists are empty when absent."""

    id: str
    entities: list[str]
    version: int | None
    replayed: bool
    stale_writes: list[StaleWrite] = []
    stale_reads: list[StaleWrite] = []
    unchecked: list[str] = []


class LedgerCheckResponse(_Response):
    """Body of a successful ledger check: `remember`'s findings without the write, and the
    reservation if one was asked for and made. The three lists are empty when absent."""

    reservation: Reservation | None = None
    stale_writes: list[StaleWrite] = []
    stale_reads: list[StaleWrite] = []
    unchecked: list[str] = []


class ErrorDetail(_Response):
    """The `error` object of every error response."""

    code: str
    message: str
    retryable: bool
    stale_writes: list[StaleWrite] = []
    stale_reads: list[StaleWrite] = []


class ErrorBody(_Response):
    """Every error response: `{"error": {...}}`."""

    error: ErrorDetail


class WhoAmI(_Response):
    """Body of `GET /v1/whoami`."""

    tenant: str


class Status(_Response):
    """Body of `/healthz` and `/readyz`."""

    status: str
