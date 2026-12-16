"""The blocking client for BAiD's HTTP API: `AsyncClient` and `AsyncSession` without `await`.

```python
from baid import Client, StaleWriteError

with Client() as baid, baid.session("planner") as planner:
    found = planner.recall("When does Acme renew?", entity_ids=["acme"])
    planner.remember("Acme renews on 1 March 2027.", entities=["acme"])
```

Same methods, arguments, results, errors and retries as the async client (ADR-015). It runs
on `httpx.Client` with no event loop, so it works in plain scripts and in code that cannot
be async. The rules for sessions are the same: one per agent, never shared between agents
running at the same time.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Sequence
from datetime import datetime
from types import TracebackType
from typing import Any, TypeVar

import httpx
from pydantic import BaseModel

from .client import (
    DEFAULT_CONNECT_TIMEOUT,
    DEFAULT_TIMEOUT,
    Retry,
    _check_body,
    _history_path,
    _http_options,
    _ids,
    _json,
    _ledger_write_body,
    _log_findings,
    _parse,
    _recall_body,
    _remember_body,
    _retry_wait,
    _session_path,
    _unreachable,
    _write_path,
)
from .errors import BaidError, BaidUnavailable, StaleWriteError
from .guard import DEFAULT_ATTEMPTS, Fact, Rebuild, _check_attempts, _rebuilt
from .models import (
    EntityHistory,
    LedgerCheckResponse,
    LedgerReadRequest,
    LedgerReleaseRequest,
    RecallResponse,
    RememberResponse,
    WhoAmI,
    WriteRecord,
    WriteResponse,
)
from .session import _REBUILDING, END_ON_EXIT_TIMEOUT, _SessionState, new_session_id

__all__ = ["Client", "Session"]

log = logging.getLogger("baid")

_Model = TypeVar("_Model", bound=BaseModel)
_T = TypeVar("_T")


class Client:
    """A blocking client for one BAiD tenant (the API key decides which).

    `url` and `api_key` default to the `BAID_URL` and `BAID_API_KEY` environment variables.
    Use it as a context manager, or call `close()` when done. The API key is never logged or
    put in an exception message.
    """

    def __init__(
        self,
        url: str | None = None,
        api_key: str | None = None,
        *,
        timeout: float = DEFAULT_TIMEOUT,
        connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
        retry: Retry | None = None,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.url, options = _http_options(url, api_key, timeout, connect_timeout)
        self.retry = retry or Retry()
        self._http = httpx.Client(**options, transport=transport)

    def __repr__(self) -> str:
        return f"Client(url={self.url!r})"

    def __enter__(self) -> Client:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        """Close the connections. The client cannot be used afterwards."""
        self._http.close()

    # --- Sessions --------------------------------------------------------------------------

    def session(self, name: str = "session", *, session_id: str | None = None) -> Session:
        """A session for one agent: `with client.session("planner") as s: ...`.

        The id is `<name>-<12 hex digits>`, new on every call, unless `session_id` is given.
        Never give two agents running at the same time the same session (ADR-015).
        """
        return Session(self, session_id if session_id is not None else new_session_id(name))

    # --- Operations ------------------------------------------------------------------------

    def recall(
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
        return self._call("POST", "/v1/recall", body, RecallResponse)

    def remember(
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
        result = self._call("POST", "/v1/remember", body, RememberResponse)
        _log_findings(session_id, result, "remember")
        return result

    def end_session(self, session_id: str) -> None:
        """Forget session `session_id`. Idempotent."""
        self._end_session(session_id, give_up=None)

    def whoami(self) -> WhoAmI:
        """Which tenant the API key belongs to."""
        return self._call("GET", "/v1/whoami", None, WhoAmI)

    # --- Why, from BAiD's write history (ADR-020) -------------------------------------------

    def why(self, entity: str, *, limit: int = 20) -> EntityHistory:
        """Why `entity` stands as it does: its recent writes, newest first (ADR-020).

        Each write says which session made it, what that session had seen of the entity, and
        the entity's newest write just before it, so a stale write (`stale`) leads to the
        write it ignored. BAiD keeps this history in memory: it covers writes since BAiD last
        started (`since`), and `complete` is False when older writes were dropped by the
        tenant's cap. `limit` is 1 to 200. Raises `NotFound` when the tenant keeps no history
        (guard off or `history_max_records = 0`).
        """
        return self._call("GET", _history_path(entity, limit), None, EntityHistory)

    def write(self, seq: int) -> WriteRecord:
        """The write numbered `seq`, such as a stale finding's `latest` (ADR-020).

        Raises `NotFound` when BAiD's history does not hold it: dropped by the tenant's cap,
        made before BAiD last started, or never made.
        """
        return self._call("GET", _write_path(seq), None, WriteResponse).write

    # --- Ledger API, for store wrappers (ADR-014) --------------------------------------------

    def record_reads(self, session_id: str, entities: Sequence[str]) -> None:
        """Tell BAiD that session `session_id` read `entities` from the team's own store.

        They count as seen at BAiD's current write number, so report a key lookup *before*
        reading the store; results only known afterwards (a search), right after.
        """
        body = _json(LedgerReadRequest(session_id=session_id, entities=_ids(entities)))
        self._call_empty("POST", "/v1/ledger/reads", body)

    def check_write(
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
        result = self._call(
            "POST", "/v1/ledger/check", body, LedgerCheckResponse, repeatable=not reserve
        )
        _log_findings(session_id, result, "check")
        return result

    def record_write(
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
        self._call_empty("POST", "/v1/ledger/writes", body)

    def release(self, session_id: str, reservation: str) -> None:
        """End `reservation` because its store write failed and was not applied (ADR-017).
        Its entities become an assumed write, and teammates' reads are no longer held back.
        Releasing a reservation that already ended is not an error."""
        body = _json(LedgerReleaseRequest(session_id=session_id, reservation=reservation))
        self._call_empty("POST", "/v1/ledger/release", body)

    # --- Transport, errors and retries -----------------------------------------------------

    def _end_session(self, session_id: str, *, give_up: float | None) -> None:
        """`end_session`, but with no try or wait running past `give_up` (`time.monotonic`)."""
        path = _session_path(session_id)
        _with_retries(
            self.retry,
            f"DELETE {path}",
            lambda: self._send("DELETE", path, None, None, give_up=give_up),
            give_up=give_up,
        )

    def _call(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None,
        model: type[_Model],
        *,
        repeatable: bool = True,
    ) -> _Model:
        result = _with_retries(
            self.retry,
            f"{method} {path}",
            lambda: self._send(method, path, payload, model),
            repeatable=repeatable,
        )
        assert result is not None  # a model was asked for, so a success parsed into one
        return result

    def _call_empty(self, method: str, path: str, payload: dict[str, Any]) -> None:
        _with_retries(
            self.retry, f"{method} {path}", lambda: self._send(method, path, payload, None)
        )

    def _send(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None,
        model: type[_Model] | None,
        *,
        give_up: float | None = None,
    ) -> _Model | None:
        options: dict[str, Any] = {}
        if give_up is not None:
            left = give_up - time.monotonic()
            if left <= 0:
                raise BaidUnavailable(f"timed out calling BAiD at {self.url}")
            options["timeout"] = _capped(self._http.timeout, left)
        try:
            response = self._http.request(method, path, json=payload, **options)
        except httpx.TransportError as e:
            raise _unreachable(self.url, e) from e
        return _parse(response, method, path, model)


class Session(_SessionState):
    """One agent's session. Get one from `Client.session`.

    As a context manager it ends the session on exit, whether the block succeeded or raised.
    Ending there is best effort and takes at most about `END_ON_EXIT_TIMEOUT` seconds: a
    failure is logged and never replaces the exception that ended the block; BAiD forgets a
    session left idle for 30 minutes anyway. Once ended, the session refuses further calls.
    """

    def __init__(self, client: Client, session_id: str) -> None:
        super().__init__(session_id)
        self._client = client

    def __enter__(self) -> Session:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if self._ended:
            return
        try:
            self._client._end_session(self.id, give_up=time.monotonic() + END_ON_EXIT_TIMEOUT)
            self._ended = True
        except Exception as e:
            log.warning("could not end BAiD session %r: %s", self.id, e)

    def recall(
        self,
        query: str,
        *,
        token_budget: int | None = None,
        entity_ids: Sequence[str] | None = None,
        labels: Sequence[str] | None = None,
        since: datetime | None = None,
        max_staleness_ms: int | None = None,
    ) -> RecallResponse:
        """`Client.recall` as this session."""
        self._check_open()
        return self._client.recall(
            self.id,
            query,
            token_budget=token_budget,
            entity_ids=entity_ids,
            labels=labels,
            since=since,
            max_staleness_ms=max_staleness_ms,
        )

    def remember(
        self,
        text: str,
        *,
        entities: Sequence[str] | None = None,
        labels: Sequence[str] | None = None,
        as_of: datetime | None = None,
        based_on: Sequence[str] | None = None,
        idempotency_key: str | None = None,
    ) -> RememberResponse:
        """`Client.remember` as this session. Raises `StaleWriteError` if refused."""
        self._check_open()
        return self._client.remember(
            self.id,
            text,
            entities=entities,
            labels=labels,
            as_of=as_of,
            based_on=based_on,
            idempotency_key=idempotency_key,
        )

    def remember_or_rebuild(
        self, fact: Fact, rebuild: Rebuild, *, attempts: int = DEFAULT_ATTEMPTS
    ) -> RememberResponse:
        """Write `fact`; after each refusal, write what `rebuild(error)` returns instead.

        Raises the last `StaleWriteError` after `attempts` writes in all, and `ValueError` if
        `rebuild` returns the refused fact unchanged (see `baid.guard`). Other errors, from
        BAiD or from `rebuild`, are raised at once.
        """
        _check_attempts(attempts)
        for attempt in range(1, attempts + 1):
            try:
                return self.remember(
                    fact.text,
                    entities=fact.entities,
                    labels=fact.labels,
                    as_of=fact.as_of,
                    based_on=fact.based_on,
                )
            except StaleWriteError as e:
                if attempt == attempts:
                    raise
                log.info(_REBUILDING, self.id, ", ".join(e.entities), attempt, attempts)
                fact = _rebuilt(fact, rebuild(e), e)
        raise AssertionError("unreachable")  # pragma: no cover

    def end(self) -> None:
        """Tell BAiD to forget this session. Calling it again does nothing.

        Raises a `BaidError` if BAiD could not be told; the session stays open then, so the
        call can be repeated.
        """
        if self._ended:
            return
        self._client.end_session(self.id)
        self._ended = True


def _with_retries(
    policy: Retry,
    what: str,
    send: Callable[[], _T],
    *,
    give_up: float | None = None,
    repeatable: bool = True,
) -> _T:
    deadline = time.monotonic() + policy.total
    if give_up is not None:
        deadline = min(deadline, give_up)
    for attempt in range(1, policy.attempts + 1):
        try:
            return send()
        except BaidError as e:
            wait = _retry_wait(policy, attempt, deadline, what, e, repeatable=repeatable)
            if wait is None:
                raise
            time.sleep(wait)
    raise AssertionError("unreachable")  # pragma: no cover


def _capped(timeout: httpx.Timeout, left: float) -> httpx.Timeout:
    """`timeout` with no part longer than `left` seconds."""

    def cap(seconds: float | None) -> float:
        return left if seconds is None else min(seconds, left)

    return httpx.Timeout(
        connect=cap(timeout.connect),
        read=cap(timeout.read),
        write=cap(timeout.write),
        pool=cap(timeout.pool),
    )
