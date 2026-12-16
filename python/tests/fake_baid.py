"""A scripted stand-in for BAiD's HTTP API, for tests (no network).

`FakeBaid.client()` hands out the async or the sync client, as the `flavor` fixture
(conftest.py) chooses, so one test body checks both. The sync client is wrapped in
`SyncAsAsync`, which only adds `await`: every call goes straight to the sync client.
"""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable
from types import TracebackType
from typing import Any, ClassVar

import anyio.lowlevel
import httpx
import pytest

from baid import AsyncClient, Client, Fact, Retry, Session, StaleWriteError
from baid.models import (
    EntityHistory,
    LedgerCheckResponse,
    RecallResponse,
    RememberResponse,
    WhoAmI,
    WriteRecord,
)

URL = "http://baid.test"
KEY = "sk-test-secret-key"
NO_WAIT = Retry(attempts=3, base_delay=0)

Answer = httpx.Response | Callable[[httpx.Request], httpx.Response]

only_async = pytest.mark.parametrize("flavor", ["async"], indirect=True)
"""For a test that only means something for the async client (cancellation)."""


class FakeBaid:
    """Answers each request with the next scripted answer and records what was sent."""

    flavor: ClassVar[str] = "async"
    """Which client `client()` hands out; set per test by the `flavor` fixture."""

    def __init__(self, *answers: Answer) -> None:
        self.answers = list(answers)
        self.requests: list[httpx.Request] = []

    def answer(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        assert self.answers, f"unexpected request {request.method} {request.url}"
        answer = self.answers.pop(0)
        if callable(answer):
            return answer(request)
        # A fresh copy: a client binds the response it reads to itself (sync or async), and
        # scripted answers are shared between tests (`ENDED`, parametrize lists).
        return httpx.Response(answer.status_code, headers=answer.headers, content=answer.content)

    async def answer_async(self, request: httpx.Request) -> httpx.Response:
        # Yield like real I/O does, so cancellation can reach a request in flight.
        await anyio.lowlevel.checkpoint()
        return self.answer(request)

    def bodies(self) -> list[dict[str, Any]]:
        """The JSON bodies sent, in order (requests without a body are left out)."""
        return [json.loads(r.content) for r in self.requests if r.content]

    def client(
        self, retry: Retry = NO_WAIT, *, url: str | None = URL, api_key: str | None = KEY
    ) -> AsyncClient | SyncAsAsync:
        """The client for this test's flavor. `None` for `url` or `api_key` reads the
        environment."""
        if self.flavor == "sync":
            return SyncAsAsync(self.sync_client(retry, url=url, api_key=api_key))
        return self.async_client(retry, url=url, api_key=api_key)

    def async_client(
        self, retry: Retry = NO_WAIT, *, url: str | None = URL, api_key: str | None = KEY
    ) -> AsyncClient:
        transport = httpx.MockTransport(self.answer_async)
        return AsyncClient(url, api_key, retry=retry, transport=transport)

    def sync_client(
        self, retry: Retry = NO_WAIT, *, url: str | None = URL, api_key: str | None = KEY
    ) -> Client:
        return Client(url, api_key, retry=retry, transport=httpx.MockTransport(self.answer))


class SyncAsAsync:
    """A sync `Client` behind `AsyncClient`'s interface."""

    def __init__(self, client: Client) -> None:
        self.sync = client
        self._http = client._http

    def __repr__(self) -> str:
        return repr(self.sync)

    async def __aenter__(self) -> SyncAsAsync:
        self.sync.__enter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.sync.__exit__(exc_type, exc, tb)

    def session(self, name: str = "session", *, session_id: str | None = None) -> SessionAsAsync:
        return SessionAsAsync(self.sync.session(name, session_id=session_id))

    async def recall(self, *args: Any, **kwargs: Any) -> RecallResponse:
        return self.sync.recall(*args, **kwargs)

    async def remember(self, *args: Any, **kwargs: Any) -> RememberResponse:
        return self.sync.remember(*args, **kwargs)

    async def end_session(self, session_id: str) -> None:
        self.sync.end_session(session_id)

    async def whoami(self) -> WhoAmI:
        return self.sync.whoami()

    async def why(self, *args: Any, **kwargs: Any) -> EntityHistory:
        return self.sync.why(*args, **kwargs)

    async def write(self, *args: Any, **kwargs: Any) -> WriteRecord:
        return self.sync.write(*args, **kwargs)

    async def record_reads(self, *args: Any, **kwargs: Any) -> None:
        self.sync.record_reads(*args, **kwargs)

    async def check_write(self, *args: Any, **kwargs: Any) -> LedgerCheckResponse:
        return self.sync.check_write(*args, **kwargs)

    async def record_write(self, *args: Any, **kwargs: Any) -> None:
        self.sync.record_write(*args, **kwargs)

    async def release(self, *args: Any, **kwargs: Any) -> None:
        self.sync.release(*args, **kwargs)


class SessionAsAsync:
    """A sync `Session` behind `AsyncSession`'s interface."""

    def __init__(self, session: Session) -> None:
        self.sync = session

    def __repr__(self) -> str:
        return repr(self.sync)

    @property
    def id(self) -> str:
        return self.sync.id

    @property
    def ended(self) -> bool:
        return self.sync.ended

    async def __aenter__(self) -> SessionAsAsync:
        self.sync.__enter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.sync.__exit__(exc_type, exc, tb)

    async def recall(self, *args: Any, **kwargs: Any) -> RecallResponse:
        return self.sync.recall(*args, **kwargs)

    async def remember(self, *args: Any, **kwargs: Any) -> RememberResponse:
        return self.sync.remember(*args, **kwargs)

    async def remember_or_rebuild(
        self,
        fact: Fact,
        rebuild: Callable[[StaleWriteError], Awaitable[Fact]],
        **kwargs: Any,
    ) -> RememberResponse:
        return self.sync.remember_or_rebuild(fact, lambda e: run_now(rebuild(e)), **kwargs)

    async def end(self) -> None:
        self.sync.end()


def run_now(awaitable: Awaitable[Fact]) -> Fact:
    """Run a test's async `rebuild` for the sync session. It only awaits adapter calls, which
    never suspend, so it finishes on its first step."""
    steps = awaitable.__await__()
    try:
        steps.send(None)
    except StopIteration as done:
        result: Fact = done.value
        return result
    raise AssertionError("a rebuild for the sync session must not suspend")


def error(status: int, code: str, retryable: bool, **extra: Any) -> httpx.Response:
    return httpx.Response(
        status,
        json={
            "error": {"code": code, "message": f"{code} happened", "retryable": retryable, **extra}
        },
    )


def recalled() -> httpx.Response:
    return httpx.Response(200, json={"items": [], "tokens": 0, "dropped": 0, "cache": "miss"})


def remembered(**extra: Any) -> httpx.Response:
    return httpx.Response(
        200, json={"id": "f1", "entities": ["acme"], "version": 7, "replayed": False, **extra}
    )


def refuse_to_connect(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("connection refused", request=request)


def time_out(request: httpx.Request) -> httpx.Response:
    raise httpx.ReadTimeout("timed out", request=request)


def time_out_connecting(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectTimeout("timed out", request=request)


def reserved(rid: str = "r-1", expires_in_ms: int = 30_000, **extra: Any) -> httpx.Response:
    """A check's answer that reserved the write (ADR-017)."""
    return httpx.Response(
        200, json={"reservation": {"id": rid, "expires_in_ms": expires_in_ms}, **extra}
    )


def pending(entity: str, expires_in_ms: int = 30_000, by: str = "coder-1") -> dict[str, Any]:
    """A finding against a teammate's write still reserved."""
    return {
        "entity": entity,
        "seen": 1,
        "latest": 2,
        "by": by,
        "pending": True,
        "expires_in_ms": expires_in_ms,
    }
