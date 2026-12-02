"""A LangGraph store that reports to BAiD: stale-write detection for agents that share a
`BaseStore` (ADR-014, ADR-015). Install with `pip install "baid[langgraph]"`.

```python
from langgraph.store.memory import InMemoryStore  # or the team's Postgres store
from baid.langgraph import BaidStore

store = BaidStore(InMemoryStore(), "planner")     # BAID_URL and BAID_API_KEY from the env
graph = builder.compile(store=store)
```

The team's store keeps every row; no memory content passes through BAiD. The wrapper tells
BAiD's ledger what this agent's session did, through the ledger API:

- **`get`**: the item's entity is reported as read *before* the store is read.
- **`search`**: the entities of the items found are reported as read, right after.
- **`put` and `delete`**: checked first. In protect mode a stale write raises
  `StaleWriteError` and is not written. Otherwise the write is made, then reported.
- `list_namespaces` reads no items and is not reported.

Every other attribute is the wrapped store's (its `setup()`, `index_config` and so on);
calls to those go straight to it, unreported.

Each item's entity id is its namespace and key, each part percent-encoded and joined with
`/` (`entity_id`); pass `entity_id=` to choose another mapping.

**One wrapper per agent.** Each `BaidStore` is one BAiD session (ADR-015): give each agent
its own wrapper around the same store, never one wrapper to agents running at once.

**BAiD unreachable** (ADR-015 section 4). The store is never held up by BAiD: a read whose
report fails still returns what the store returned; a write whose check fails is written
without one; a write applied but not reported stays applied. Any BAiD error other than a
refusal counts as unreachable here. Such writes are counted in `stats.unguarded_writes` and
such reads in `stats.unrecorded_reads`, which is what a team alerts on. The first failure in
a run is logged as a warning on the `baid` logger, then at most one summary a minute until
BAiD answers again.
"""

from __future__ import annotations

import hashlib
import logging
import threading
from collections.abc import Awaitable, Callable, Iterable, Sequence
from dataclasses import dataclass
from time import monotonic
from types import TracebackType
from typing import Any, TypeVar
from urllib.parse import quote

try:
    from langgraph.store.base import BaseStore, GetOp, Op, PutOp, Result, SearchOp
except ImportError as e:  # pragma: no cover - depends on the install
    raise ImportError(
        'baid.langgraph needs LangGraph\'s store: pip install "baid[langgraph]"'
    ) from e

from .client import AsyncClient, Retry
from .errors import BaidError, StaleWriteError
from .models import LedgerCheckResponse
from .session import new_session_id
from .sync import Client

__all__ = [
    "MAX_ENTITY_ID",
    "SUMMARY_EVERY",
    "WRAPPER_RETRY",
    "WRAPPER_TIMEOUT",
    "BaidStore",
    "Stats",
    "entity_id",
]

log = logging.getLogger("baid")

MAX_ENTITY_ID = 512
"""Longest entity id BAiD accepts."""

WRAPPER_TIMEOUT = 2.0
"""Request timeout of the clients a `BaidStore` makes itself: short, since the store's own
operation waits on it."""
WRAPPER_RETRY = Retry(attempts=2, base_delay=0.05, max_delay=0.2, total=0.5)
"""Retry policy of the clients a `BaidStore` makes itself."""

SUMMARY_EVERY = 60.0
"""Seconds between summary lines while BAiD stays unreachable."""

_READS_PER_CALL = 256  # the ledger API's limits
_WRITES_PER_CALL = 64

_T = TypeVar("_T")


def entity_id(namespace: tuple[str, ...], key: str) -> str:
    """The entity id of the item at `namespace` and `key`: the parts percent-encoded and
    joined with `/`, so different items never share an id. An id longer than BAiD accepts
    keeps its start and ends in a hash of the whole."""
    full = "/".join(quote(part, safe="") for part in (*namespace, key))
    if len(full) <= MAX_ENTITY_ID:
        return full
    digest = hashlib.sha256(full.encode()).hexdigest()
    return f"{full[: MAX_ENTITY_ID - len(digest) - 1]}~{digest}"


@dataclass
class Stats:
    """What this wrapper did without BAiD, and what BAiD found. Counts since creation."""

    unguarded_writes: int = 0
    """Writes made without a check, or not reported to BAiD after being made."""
    unrecorded_reads: int = 0
    """Gets and searches whose report to BAiD failed."""
    stale_writes: int = 0
    """Writes BAiD reported as made on an outdated view, and that went ahead (shadow mode)."""


class BaidStore(BaseStore):
    """Wraps `store`, the team's own LangGraph store, and reports to BAiD as one agent's
    session. See the module documentation.

    `client` and `async_client` are used for sync and async store calls. If neither is given,
    both are made from the environment (`BAID_URL`, `BAID_API_KEY`) with a short timeout
    (`WRAPPER_TIMEOUT`, `WRAPPER_RETRY`), and closed by `close()` and `aclose()`. If only one
    is given, the other kind of call raises `RuntimeError`.

    As a context manager (`with` or `async with`), leaving the block ends the BAiD session
    (best effort) and closes the clients this wrapper made.
    """

    def __init__(
        self,
        store: BaseStore,
        name: str = "session",
        *,
        session_id: str | None = None,
        client: Client | None = None,
        async_client: AsyncClient | None = None,
        entity_id: Callable[[tuple[str, ...], str], str] = entity_id,
    ) -> None:
        self.store = store
        self.session_id = session_id if session_id is not None else new_session_id(name)
        self.supports_ttl = store.supports_ttl
        self.ttl_config = store.ttl_config
        self.stats = Stats()
        self._entity = entity_id
        self._owns_clients = client is None and async_client is None
        if self._owns_clients:
            client = Client(timeout=WRAPPER_TIMEOUT, retry=WRAPPER_RETRY)
            async_client = AsyncClient(timeout=WRAPPER_TIMEOUT, retry=WRAPPER_RETRY)
        self._client = client
        self._async_client = async_client
        self._lock = threading.Lock()
        self._outage_since: float | None = None
        self._last_summary = 0.0
        self._since_summary = [0, 0]  # unguarded writes, unrecorded reads

    def __repr__(self) -> str:
        return f"BaidStore({self.store!r}, session_id={self.session_id!r})"

    def __getattr__(self, name: str) -> Any:
        """Anything else is the wrapped store's (`setup()`, `index_config`, TTL sweepers...).
        Only `BaseStore`'s operations are reported to BAiD."""
        if name == "store":  # not set yet: during __init__ or unpickling
            raise AttributeError(name)
        return getattr(self.store, name)

    # --- BaseStore ---------------------------------------------------------------------------

    def batch(self, ops: Iterable[Op]) -> list[Result]:
        ops = list(ops)
        plan = _Plan(ops, self._entity)
        baid = self._sync_client()
        if plan.reads:
            failed = self._send(baid.record_reads, plan.reads, _READS_PER_CALL)
            self._done(failed, reads=plan.read_ops)
        checked = not plan.writes or self._done(self._check(baid, plan))
        results = self.store.batch(ops)
        if found := plan.found(results):
            failed = self._send(baid.record_reads, found, _READS_PER_CALL)
            self._done(failed, reads=plan.search_ops)
        if plan.writes:
            failed = self._send(baid.record_write, plan.writes, _WRITES_PER_CALL)
            if not (self._done(failed) and checked):
                self._count(writes=plan.write_ops)
        return results

    async def abatch(self, ops: Iterable[Op]) -> list[Result]:
        ops = list(ops)
        plan = _Plan(ops, self._entity)
        baid = self._async()
        if plan.reads:
            failed = await self._asend(baid.record_reads, plan.reads, _READS_PER_CALL)
            self._done(failed, reads=plan.read_ops)
        checked = not plan.writes or self._done(await self._acheck(baid, plan))
        results = await self.store.abatch(ops)
        if found := plan.found(results):
            failed = await self._asend(baid.record_reads, found, _READS_PER_CALL)
            self._done(failed, reads=plan.search_ops)
        if plan.writes:
            failed = await self._asend(baid.record_write, plan.writes, _WRITES_PER_CALL)
            if not (self._done(failed) and checked):
                self._count(writes=plan.write_ops)
        return results

    # --- Session and clients -----------------------------------------------------------------

    def end_session(self) -> None:
        """Tell BAiD to forget this wrapper's session. Raises a `BaidError` if it cannot."""
        self._sync_client().end_session(self.session_id)

    async def aend_session(self) -> None:
        """`end_session`, async."""
        await self._async().end_session(self.session_id)

    def close(self) -> None:
        """Close the sync client, if this wrapper made it."""
        if self._owns_clients and self._client is not None:
            self._client.close()

    async def aclose(self) -> None:
        """Close the clients this wrapper made."""
        if self._owns_clients and self._async_client is not None:
            await self._async_client.aclose()
        self.close()

    def __enter__(self) -> BaidStore:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        try:
            self.end_session()
        except BaidError as e:
            log.warning("could not end BAiD session %r: %s", self.session_id, e)
        self.close()

    async def __aenter__(self) -> BaidStore:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        try:
            await self.aend_session()
        except BaidError as e:
            log.warning("could not end BAiD session %r: %s", self.session_id, e)
        await self.aclose()

    def _sync_client(self) -> Client:
        if self._client is None:
            raise RuntimeError(
                "this BaidStore has no sync client: pass client= to use it from sync code"
            )
        return self._client

    def _async(self) -> AsyncClient:
        if self._async_client is None:
            raise RuntimeError(
                "this BaidStore has no async client: pass async_client= to use it from async code"
            )
        return self._async_client

    # --- Reporting, and BAiD unreachable ----------------------------------------------------
    #
    # Each call to BAiD gives back the error that stopped it, or None. A refusal is never
    # given back: it is raised, and the batch is not run.

    def _send(
        self, send: Callable[[str, list[str]], None], ids: list[str], per_call: int
    ) -> BaidError | None:
        try:
            for chunk in _chunks(ids, per_call):
                send(self.session_id, chunk)
        except BaidError as e:
            return e
        return None

    async def _asend(
        self, send: Callable[[str, list[str]], Awaitable[None]], ids: list[str], per_call: int
    ) -> BaidError | None:
        try:
            for chunk in _chunks(ids, per_call):
                await send(self.session_id, chunk)
        except BaidError as e:
            return e
        return None

    def _check(self, baid: Client, plan: _Plan) -> BaidError | None:
        try:
            for chunk in _chunks(plan.writes, _WRITES_PER_CALL):
                self._note_findings(plan, baid.check_write(self.session_id, chunk))
        except StaleWriteError:
            raise
        except BaidError as e:
            return e
        return None

    async def _acheck(self, baid: AsyncClient, plan: _Plan) -> BaidError | None:
        try:
            for chunk in _chunks(plan.writes, _WRITES_PER_CALL):
                self._note_findings(plan, await baid.check_write(self.session_id, chunk))
        except StaleWriteError:
            raise
        except BaidError as e:
            return e
        return None

    def _note_findings(self, plan: _Plan, found: LedgerCheckResponse) -> None:
        stale = {s.entity for s in found.stale_writes}
        if stale:
            with self._lock:
                self.stats.stale_writes += sum(1 for e in plan.write_entities if e in stale)

    def _done(self, failed: BaidError | None, *, reads: int = 0) -> bool:
        """Records how a call to BAiD went; True if it went through. A failure counts `reads`
        read operations as unrecorded."""
        if failed is None:
            self._answered()
            return True
        self._count(reads=reads)
        self._unreachable(failed)
        return False

    def _count(self, *, writes: int = 0, reads: int = 0) -> None:
        with self._lock:
            self.stats.unguarded_writes += writes
            self.stats.unrecorded_reads += reads
            self._since_summary[0] += writes
            self._since_summary[1] += reads

    def _unreachable(self, error: BaidError) -> None:
        now = monotonic()
        with self._lock:
            first = self._outage_since is None
            summary = not first and now - self._last_summary >= SUMMARY_EVERY
            if first:
                self._outage_since = self._last_summary = now
            writes, reads = self._since_summary
            if first or summary:
                self._last_summary = now
                self._since_summary = [0, 0]
        if first:
            log.warning(
                "BAiD unreachable for session %r (%s); the store goes on without it, and "
                "writes are unguarded until BAiD answers",
                self.session_id,
                error,
            )
        elif summary:
            log.warning(
                "BAiD still unreachable for session %r (%s): %d write(s) unguarded and %d "
                "read(s) unrecorded since the last report",
                self.session_id,
                error,
                writes,
                reads,
            )

    def _answered(self) -> None:
        with self._lock:
            since, self._outage_since = self._outage_since, None
        if since is not None:
            log.warning(
                "BAiD answering again for session %r after %.0f s (stats: %s)",
                self.session_id,
                monotonic() - since,
                self.stats,
            )


class _Plan:
    """What a batch reads and writes, as entity ids."""

    def __init__(self, ops: list[Op], entity: Callable[[tuple[str, ...], str], str]) -> None:
        self._entity = entity
        gets = [entity(op.namespace, op.key) for op in ops if isinstance(op, GetOp)]
        self.write_entities = [entity(op.namespace, op.key) for op in ops if isinstance(op, PutOp)]
        self.reads = _unique(gets)
        self.writes = _unique(self.write_entities)
        self.read_ops = len(gets)
        self.write_ops = len(self.write_entities)
        self.search_ops = sum(1 for op in ops if isinstance(op, SearchOp))
        self._searches = [i for i, op in enumerate(ops) if isinstance(op, SearchOp)]

    def found(self, results: list[Result]) -> list[str]:
        """The entities of the items the batch's searches returned."""
        ids: list[str] = []
        for i in self._searches:
            items = results[i]
            if isinstance(items, list):
                ids.extend(self._entity(item.namespace, item.key) for item in items)  # type: ignore[union-attr]
        return _unique(ids)


def _unique(ids: Iterable[str]) -> list[str]:
    return list(dict.fromkeys(ids))


def _chunks(ids: Sequence[_T], size: int) -> Iterable[list[_T]]:
    for start in range(0, len(ids), size):
        yield list(ids[start : start + size])
