"""Sessions: one per agent (ADR-015).

BAiD's ledger tracks what each session has read, so stale-write detection is only as good as
the session ids it is given:

- **Never share one session between agents running at the same time.** BAiD would treat
  them as one reader and could not see one of them writing on an outdated view.
- **Keep one session for a recall and the remember that depends on it.** A remember from a
  new session has read nothing, so its entities cannot be checked (`unchecked`).

```python
async with client.session("planner") as planner:
    found = await planner.recall("When does Acme renew?", entity_ids=["acme"])
    await planner.remember("Acme renews on 1 March 2027.", entities=["acme"])
```
"""

from __future__ import annotations

import logging
import secrets
from collections.abc import Sequence
from datetime import datetime
from types import TracebackType
from typing import TYPE_CHECKING

import anyio

from .errors import StaleWriteError
from .guard import DEFAULT_ATTEMPTS, AsyncRebuild, Fact, _check_attempts, _rebuilt
from .models import RecallResponse, RememberResponse

if TYPE_CHECKING:
    from .client import AsyncClient

__all__ = ["END_ON_EXIT_TIMEOUT", "MAX_SESSION_ID", "AsyncSession", "new_session_id"]

log = logging.getLogger("baid")

MAX_SESSION_ID = 128
"""Longest session id the API accepts."""
_SUFFIX_HEX = 12

_REBUILDING = "BAiD refused a write by session %r (changed: %s); rebuilding, attempt %d of %d"

END_ON_EXIT_TIMEOUT = 5.0
"""Most seconds spent ending a session when its `with` or `async with` block is left."""


def new_session_id(name: str) -> str:
    """A fresh session id `<name>-<12 hex digits>`, readable where BAiD reports it."""
    if not name:
        raise ValueError("a session name must not be empty")
    if any(ord(c) < 0x20 or ord(c) == 0x7F for c in name):
        raise ValueError("a session name must not contain control characters")
    longest = MAX_SESSION_ID - _SUFFIX_HEX - 1
    if len(name) > longest:
        raise ValueError(f"a session name must be at most {longest} characters")
    return f"{name}-{secrets.token_hex(_SUFFIX_HEX // 2)}"


class _SessionState:
    """What `AsyncSession` and the sync `Session` share: the id, and whether it has ended."""

    def __init__(self, session_id: str) -> None:
        self.id = session_id
        self._ended = False

    def __repr__(self) -> str:
        state = ", ended" if self._ended else ""
        return f"{type(self).__name__}(id={self.id!r}{state})"

    @property
    def ended(self) -> bool:
        return self._ended

    def _check_open(self) -> None:
        if self._ended:
            # Reusing the id would start a new, empty view in BAiD's ledger without saying so.
            raise RuntimeError(f"BAiD session {self.id!r} has ended; start a new one")


class AsyncSession(_SessionState):
    """One agent's session. Get one from `AsyncClient.session`.

    As an async context manager it ends the session on exit, whether the block succeeded or
    raised. Ending there is best effort: a failure is logged and never replaces the
    exception that ended the block; BAiD forgets a session left idle for 30 minutes anyway.
    Once ended, the session refuses further calls.
    """

    def __init__(self, client: AsyncClient, session_id: str) -> None:
        super().__init__(session_id)
        self._client = client

    async def __aenter__(self) -> AsyncSession:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        # Shielded so a cancelled block still ends its session, but never for long.
        with anyio.move_on_after(END_ON_EXIT_TIMEOUT, shield=True) as scope:
            try:
                await self.end()
            except Exception as e:
                log.warning("could not end BAiD session %r: %s", self.id, e)
        if scope.cancelled_caught:
            log.warning("gave up ending BAiD session %r after %.0f s", self.id, END_ON_EXIT_TIMEOUT)

    async def recall(
        self,
        query: str,
        *,
        token_budget: int | None = None,
        entity_ids: Sequence[str] | None = None,
        labels: Sequence[str] | None = None,
        since: datetime | None = None,
        max_staleness_ms: int | None = None,
    ) -> RecallResponse:
        """`AsyncClient.recall` as this session."""
        self._check_open()
        return await self._client.recall(
            self.id,
            query,
            token_budget=token_budget,
            entity_ids=entity_ids,
            labels=labels,
            since=since,
            max_staleness_ms=max_staleness_ms,
        )

    async def remember(
        self,
        text: str,
        *,
        entities: Sequence[str] | None = None,
        labels: Sequence[str] | None = None,
        as_of: datetime | None = None,
        based_on: Sequence[str] | None = None,
        idempotency_key: str | None = None,
    ) -> RememberResponse:
        """`AsyncClient.remember` as this session. Raises `StaleWriteError` if refused."""
        self._check_open()
        return await self._client.remember(
            self.id,
            text,
            entities=entities,
            labels=labels,
            as_of=as_of,
            based_on=based_on,
            idempotency_key=idempotency_key,
        )

    async def remember_or_rebuild(
        self, fact: Fact, rebuild: AsyncRebuild, *, attempts: int = DEFAULT_ATTEMPTS
    ) -> RememberResponse:
        """Write `fact`; after each refusal, write what `await rebuild(error)` returns instead.

        Raises the last `StaleWriteError` after `attempts` writes in all, and `ValueError` if
        `rebuild` returns the refused fact unchanged (see `baid.guard`). Other errors, from
        BAiD or from `rebuild`, are raised at once.
        """
        _check_attempts(attempts)
        for attempt in range(1, attempts + 1):
            try:
                return await self.remember(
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
                fact = _rebuilt(fact, await rebuild(e), e)
        raise AssertionError("unreachable")  # pragma: no cover

    async def end(self) -> None:
        """Tell BAiD to forget this session. Calling it again does nothing.

        Raises a `BaidError` if BAiD could not be told; the session stays open then, so the
        call can be repeated.
        """
        if self._ended:
            return
        await self._client.end_session(self.id)
        self._ended = True
