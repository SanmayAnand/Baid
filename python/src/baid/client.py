"""The async client for BAiD's HTTP API (ADR-015). `baid.sync.Client` is the same, blocking.

```python
async with AsyncClient() as baid:          # BAID_URL and BAID_API_KEY from the environment
    found = await baid.recall("planner-1", "When does Acme renew?", entity_ids=["acme"])
    await baid.remember("planner-1", "Acme renews on 1 March 2027.", entities=["acme"])
```

Retries: only errors whose body says `retryable: true`, and no answer from BAiD
(`BaidUnavailable`), with jittered exponential backoff bounded in attempts and total time.
Every call here is safe to repeat: `remember` always sends an idempotency key. A refused write
(`StaleWriteError`) is never retried, whatever its body says. The one exception is a reserving
`check_write`, which is retried only when BAiD never received it (ADR-017).

The module-level helpers below are shared with `baid.sync`, so both clients build the same
requests, read answers the same way and retry on the same errors.
"""

from __future__ import annotations

import logging
import os
import random
import time
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from types import TracebackType
from typing import Any, TypeVar
from urllib.parse import quote

import anyio
import httpx
from pydantic import BaseModel, ValidationError

from ._version import __version__
from .errors import BaidError, BaidUnavailable, StaleWriteError, error_from_body
from .models import (
    EntityHistory,
    ErrorBody,
    LedgerCheckRequest,
    LedgerCheckResponse,
    LedgerReadRequest,
    LedgerReleaseRequest,
    LedgerWriteRequest,
    RecallRequest,
    RecallResponse,
    RememberRequest,
    RememberResponse,
    StaleWrite,
    WhoAmI,
    WriteRecord,
    WriteResponse,
)
from .session import AsyncSession, new_session_id

__all__ = ["DEFAULT_CONNECT_TIMEOUT", "DEFAULT_TIMEOUT", "AsyncClient", "Retry"]

log = logging.getLogger("baid")

DEFAULT_TIMEOUT = 10.0
"""Seconds for a whole request (ADR-015)."""
DEFAULT_CONNECT_TIMEOUT = 2.0
"""Seconds to connect to BAiD (ADR-015)."""

_Model = TypeVar("_Model", bound=BaseModel)
_T = TypeVar("_T")


@dataclass(frozen=True)
class Retry:
    """How the client retries a call that may succeed if sent again.

    `attempts` counts every try, the first included; `attempts=1` turns retries off. Before
    try `n` (from 1) the client waits a random time between 0 and
    `min(max_delay, base_delay * 2**(n - 1))` ("full jitter"), and gives up rather than wait
    past `total` seconds from the first try.
    """

    attempts: int = 3
    base_delay: float = 0.1
    max_delay: float = 2.0
    total: float = 15.0

    def __post_init__(self) -> None:
        if self.attempts < 1:
            raise ValueError("Retry.attempts must be at least 1")
        if min(self.base_delay, self.max_delay, self.total) < 0:
            raise ValueError("Retry delays must not be negative")

    def delay(self, retry: int) -> float:
        """The wait before retry number `retry` (from 1)."""
        return random.uniform(0, min(self.max_delay, self.base_delay * 2 ** (retry - 1)))


class AsyncClient:
    """An async client for one BAiD tenant (the API key decides which).

    `url` and `api_key` default to the `BAID_URL` and `BAID_API_KEY` environment variables.
    Use it as an async context manager, or call `aclose()` when done. The API key is never
    logged or put in an exception message.
    """

    def __init__(
        self,
        url: str | None = None,
        api_key: str | None = None,
        *,
        timeout: float = DEFAULT_TIMEOUT,
        connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
        retry: Retry | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.url, options = _http_options(url, api_key, timeout, connect_timeout)
        self.retry = retry or Retry()
        self._http = httpx.AsyncClient(**options, transport=transport)

    def __repr__(self) -> str:
        return f"AsyncClient(url={self.url!r})"

    async def __aenter__(self) -> AsyncClient:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        """Close the connections. The client cannot be used afterwards."""
        await self._http.aclose()

    # --- Sessions --------------------------------------------------------------------------

    def session(self, name: str = "session", *, session_id: str | None = None) -> AsyncSession:
        """A session for one agent: `async with client.session("planner") as s: ...`.

        The id is `<name>-<12 hex digits>`, new on every call, unless `session_id` is given.
        Never give two agents running at the same time the same session (ADR-015).
        """
        return AsyncSession(self, session_id if session_id is not None else new_session_id(name))

    # --- Operations ------------------------------------------------------------------------

    async def recall(
        self,
        session_id: str,
        query: str,
        *,
        token_budget: int | None = None,
        entity_ids: Sequence[str] | None = None,
        labels: Sequence[str] | None = None,
        since: datetime | None = None,
        max_staleness_ms: int | None = None,
    ) -> RecallResponse:
        """What is already known about `query`, as session `session_id` sees it."""
        body = _recall_body(
            session_id, query, token_budget, entity_ids, labels, since, max_staleness_ms
        )
        return await self._call("POST", "/v1/recall", body, RecallResponse)

    async def remember(
        self,
        session_id: str,
        text: str,
        *,
        entities: Sequence[str] | None = None,
        labels: Sequence[str] | None = None,
        as_of: datetime | None = None,
        based_on: Sequence[str] | None = None,
        idempotency_key: str | None = None,
    ) -> RememberResponse:
        """Store a durable fact for session `session_id`.

        Sends `idempotency_key`, or a new random one, so a retry cannot store the fact twice.
        Raises `StaleWriteError` if BAiD refuses the write (guard = protect). In shadow mode
        the findings come back on the result (`stale_writes`, `stale_reads`, `unchecked`)
        and are logged as a warning; they are never raised.
        """
        body = _remember_body(session_id, text, entities, labels, as_of, based_on, idempotency_key)
        result = await self._call("POST", "/v1/remember", body, RememberResponse)
        _log_findings(session_id, result, "remember")
        return result

    async def end_session(self, session_id: str) -> None:
        """Forget session `session_id`. Idempotent."""
        path = _session_path(session_id)
        await _with_retries(
            self.retry, f"DELETE {path}", lambda: self._send("DELETE", path, None, None)
        )

    async def whoami(self) -> WhoAmI:
        """Which tenant the API key belongs to."""
        return await self._call("GET", "/v1/whoami", None, WhoAmI)

    # --- Why, from BAiD's write history (ADR-020) -------------------------------------------

    async def why(self, entity: str, *, limit: int = 20) -> EntityHistory:
        """Why `entity` stands as it does: its recent writes, newest first (ADR-020).

        Each write says which session made it, what that session had seen of the entity, and
        the entity's newest write just before it, so a stale write (`stale`) leads to the
        write it ignored. BAiD keeps this history in memory: it covers writes since BAiD last
        started (`since`), and `complete` is False when older writes were dropped by the
        tenant's cap. `limit` is 1 to 200. Raises `NotFound` when the tenant keeps no history
        (guard off or `history_max_records = 0`).
        """
        return await self._call("GET", _history_path(entity, limit), None, EntityHistory)

    async def write(self, seq: int) -> WriteRecord:
        """The write numbered `seq`, such as a stale finding's `latest` (ADR-020).

        Raises `NotFound` when BAiD's history does not hold it: dropped by the tenant's cap,
        made before BAiD last started, or never made.
        """
        return (await self._call("GET", _write_path(seq), None, WriteResponse)).write

    # --- Ledger API, for store wrappers (ADR-014) --------------------------------------------

    async def record_reads(self, session_id: str, entities: Sequence[str]) -> None:
        """Tell BAiD that session `session_id` read `entities` from the team's own store.

        They count as seen at BAiD's current write number, so report a key lookup *before*
        reading the store; results only known afterwards (a search), right after.
        """
        body = _json(LedgerReadRequest(session_id=session_id, entities=_ids(entities)))
        await self._call_empty("POST", "/v1/ledger/reads", body)

    async def check_write(
        self,
        session_id: str,
        entities: Sequence[str],
        *,
        based_on: Sequence[str] | None = None,
        reserve: bool = False,
    ) -> LedgerCheckResponse:
        """The stale check `remember` runs, for a write the caller is about to make itself.

        Raises `StaleWriteError` if BAiD refuses it (guard = protect): do not write then. In
        shadow mode the findings come back on the result and are logged as a warning.

        With `reserve` (ADR-017), a write the check lets through is also reserved, and the
        result's `reservation` says for how long: teammates' checks find it `pending` until
        it ends. End it with `record_write(..., reservation=)` once the write is applied, or
        `release` if the store write failed; otherwise it expires and BAiD assumes the write
        was made. No reservation comes back when the guard is off or BAiD could not make one.
        A reserving check is retried only after errors that show BAiD never acted on it, so
        a lost answer never leaves a second reservation behind.
        """
        body = _check_body(session_id, entities, based_on, reserve)
        result = await self._call(
            "POST", "/v1/ledger/check", body, LedgerCheckResponse, repeatable=not reserve
        )
        _log_findings(session_id, result, "check")
        return result

    async def record_write(
        self,
        session_id: str,
        entities: Sequence[str],
        *,
        based_on: Sequence[str] | None = None,
        reservation: str | None = None,
    ) -> None:
        """Tell BAiD that session `session_id` applied a write about `entities` to the team's
        own store. Send it after every applied write; repeating it is harmless. Name the
        `reservation` its check made, if any: this confirms and ends it."""
        body = _ledger_write_body(session_id, entities, based_on, reservation)
        await self._call_empty("POST", "/v1/ledger/writes", body)

    async def release(self, session_id: str, reservation: str) -> None:
        """End `reservation` because its store write failed and was not applied (ADR-017).
        Its entities become an assumed write, and teammates' reads are no longer held back.
        Releasing a reservation that already ended is not an error."""
        body = _json(LedgerReleaseRequest(session_id=session_id, reservation=reservation))
        await self._call_empty("POST", "/v1/ledger/release", body)

    # --- Transport, errors and retries -----------------------------------------------------

    async def _call(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None,
        model: type[_Model],
        *,
        repeatable: bool = True,
    ) -> _Model:
        result = await _with_retries(
            self.retry,
            f"{method} {path}",
            lambda: self._send(method, path, payload, model),
            repeatable=repeatable,
        )
        assert result is not None  # a model was asked for, so a success parsed into one
        return result

    async def _call_empty(self, method: str, path: str, payload: dict[str, Any]) -> None:
        await _with_retries(
            self.retry, f"{method} {path}", lambda: self._send(method, path, payload, None)
        )

    async def _send(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None,
        model: type[_Model] | None,
    ) -> _Model | None:
        try:
            response = await self._http.request(method, path, json=payload)
        except httpx.TransportError as e:
            raise _unreachable(self.url, e) from e
        return _parse(response, method, path, model)


async def _with_retries(
    policy: Retry, what: str, send: Callable[[], Awaitable[_T]], *, repeatable: bool = True
) -> _T:
    deadline = time.monotonic() + policy.total
    for attempt in range(1, policy.attempts + 1):
        try:
            return await send()
        except BaidError as e:
            wait = _retry_wait(policy, attempt, deadline, what, e, repeatable=repeatable)
            if wait is None:
                raise
            await anyio.sleep(wait)
    raise AssertionError("unreachable")  # pragma: no cover


# --- Shared with baid.sync ---------------------------------------------------------------------


def _http_options(
    url: str | None, api_key: str | None, timeout: float, connect_timeout: float
) -> tuple[str, dict[str, Any]]:
    """The BAiD URL, and the settings for an httpx client that talks to it."""
    url = url or os.environ.get("BAID_URL")
    api_key = api_key or os.environ.get("BAID_API_KEY")
    if not url:
        raise ValueError("BAiD URL not set: pass url= or set BAID_URL")
    if not api_key:
        raise ValueError("BAiD API key not set: pass api_key= or set BAID_API_KEY")
    url = url.rstrip("/")
    return url, {
        "base_url": url,
        "headers": {
            "Authorization": f"Bearer {api_key}",
            "User-Agent": f"baid-python/{__version__}",
            "Accept": "application/json",
        },
        "timeout": httpx.Timeout(timeout, connect=connect_timeout),
    }


def _recall_body(
    session_id: str,
    query: str,
    token_budget: int | None,
    entity_ids: Sequence[str] | None,
    labels: Sequence[str] | None,
    since: datetime | None,
    max_staleness_ms: int | None,
) -> dict[str, Any]:
    return _json(
        RecallRequest(
            session_id=session_id,
            query=query,
            token_budget=token_budget,
            entity_ids=_list(entity_ids),
            labels=_list(labels),
            since=since,
            max_staleness_ms=max_staleness_ms,
        )
    )


def _remember_body(
    session_id: str,
    text: str,
    entities: Sequence[str] | None,
    labels: Sequence[str] | None,
    as_of: datetime | None,
    based_on: Sequence[str] | None,
    idempotency_key: str | None,
) -> dict[str, Any]:
    return _json(
        RememberRequest(
            session_id=session_id,
            text=text,
            entities=_list(entities),
            labels=_list(labels),
            as_of=as_of,
            based_on=_list(based_on),
            idempotency_key=idempotency_key or uuid.uuid4().hex,
        )
    )


def _check_body(
    session_id: str, entities: Sequence[str], based_on: Sequence[str] | None, reserve: bool
) -> dict[str, Any]:
    return _json(
        LedgerCheckRequest(
            session_id=session_id,
            entities=_ids(entities),
            based_on=_list(based_on),
            reserve=reserve or None,
        )
    )


def _ledger_write_body(
    session_id: str,
    entities: Sequence[str],
    based_on: Sequence[str] | None,
    reservation: str | None = None,
) -> dict[str, Any]:
    return _json(
        LedgerWriteRequest(
            session_id=session_id,
            entities=_ids(entities),
            based_on=_list(based_on),
            reservation=reservation,
        )
    )


def _id_segment(value: str) -> str:
    # quote leaves dots unescaped. HTTPX removes whole "." and ".." segments
    # when resolving the URL, even though BAiD accepts them as literal IDs.
    if value in (".", ".."):
        return "%2E" * len(value)
    return quote(value, safe="")


def _session_path(session_id: str) -> str:
    return f"/v1/sessions/{_id_segment(session_id)}"


def _history_path(entity: str, limit: int) -> str:
    return f"/v1/entities/{_id_segment(entity)}/history?limit={int(limit)}"


def _write_path(seq: int) -> str:
    return f"/v1/writes/{int(seq)}"


def _log_findings(
    session_id: str, result: RememberResponse | LedgerCheckResponse, what: str
) -> None:
    """Log shadow-mode findings as a warning: returned to the caller, never raised."""
    if not (result.stale_writes or result.stale_reads or result.unchecked):
        return
    log.warning(
        "BAiD found %d stale write(s), %d stale read(s) and %d unchecked entit%s "
        "on a %s by session %r: %s",
        len(result.stale_writes),
        len(result.stale_reads),
        len(result.unchecked),
        "y" if len(result.unchecked) == 1 else "ies",
        what,
        session_id,
        ", ".join(
            dict.fromkeys(
                [_finding(s) for s in [*result.stale_writes, *result.stale_reads]]
                + result.unchecked
            )
        ),
    )


def _finding(s: StaleWrite) -> str:
    """An entity in a shadow-mode warning, marked when the write it is stale against is a
    teammate's reservation: still `pending`, or `assumed` (it ended without a report)."""
    if s.pending:
        return f"{s.entity} (pending)"
    if s.assumed:
        return f"{s.entity} (assumed)"
    return s.entity


def _unreachable(url: str, e: httpx.TransportError) -> BaidUnavailable:
    if isinstance(e, (httpx.ConnectError, httpx.ConnectTimeout)):
        # Nothing answered at all. On Windows a closed local port times out rather than
        # refusing, so a timeout here says no more than a refusal does.
        why = "timed out" if isinstance(e, httpx.ConnectTimeout) else (str(e) or "refused")
        return BaidUnavailable(
            f"could not connect to BAiD at {url} ({why}): is BAiD running there, and is "
            "BAID_URL (or url=) the right address?"
        )
    if isinstance(e, httpx.TimeoutException):
        return BaidUnavailable(f"timed out waiting for BAiD's answer at {url}")
    return BaidUnavailable(f"could not reach BAiD at {url}: {type(e).__name__}")


def _parse(
    response: httpx.Response, method: str, path: str, model: type[_Model] | None
) -> _Model | None:
    """The answer as `model` (`None` if no model is wanted), or the error it carries."""
    if response.is_success:
        if model is None:
            return None
        try:
            return model.model_validate_json(response.content)
        except ValidationError as e:
            raise BaidUnavailable(
                f"HTTP {response.status_code} answer to {method} {path} is not BAiD's",
                status=response.status_code,
            ) from e
    try:
        error = ErrorBody.model_validate_json(response.content).error
    except ValidationError as e:
        raise BaidUnavailable(
            f"HTTP {response.status_code} answer to {method} {path} is not BAiD's "
            "(a proxy or load balancer in front of BAiD?)",
            status=response.status_code,
        ) from e
    raise error_from_body(response.status_code, error)


def _retry_wait(
    policy: Retry,
    attempt: int,
    deadline: float,
    what: str,
    error: BaidError,
    *,
    repeatable: bool = True,
) -> float | None:
    """Seconds to wait before trying `what` again after try `attempt` failed, or `None` to
    give up and raise `error`. A call that is not `repeatable` is tried again only if BAiD
    certainly did not act on it."""
    if isinstance(error, StaleWriteError) or not error.retryable:
        return None  # ADR-015: a refused write is never retried silently.
    if not repeatable and not _not_received(error):
        return None
    if attempt >= policy.attempts:
        return None
    wait = policy.delay(attempt)
    if time.monotonic() + wait > deadline:
        return None
    log.debug("retrying %s in %.3f s after %r", what, wait, error)
    return wait


def _not_received(error: BaidError) -> bool:
    """True if BAiD certainly did not act on the request that failed with `error`: it could
    not be connected to, or it refused the request for its rate before handling it."""
    if error.code == "rate_limited":
        return True
    return isinstance(error.__cause__, (httpx.ConnectError, httpx.ConnectTimeout))


def _json(body: BaseModel) -> dict[str, Any]:
    return body.model_dump(mode="json", exclude_none=True)


def _ids(values: Sequence[str]) -> list[str]:
    ids = _list(values)
    assert ids is not None
    return ids


def _list(values: Sequence[str] | None) -> list[str] | None:
    if isinstance(values, str):
        # A str is a Sequence[str] too: "acme" would become ["a", "c", "m", "e"].
        raise TypeError(f"expected a list of ids, got the string {values!r}")
    return None if values is None else list(values)
