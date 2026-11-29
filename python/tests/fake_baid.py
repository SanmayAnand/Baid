"""A scripted stand-in for BAiD's HTTP API, for tests (no network)."""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

import anyio.lowlevel
import httpx

from baid import AsyncClient, Retry

KEY = "sk-test-secret-key"
NO_WAIT = Retry(attempts=3, base_delay=0)

Answer = httpx.Response | Callable[[httpx.Request], httpx.Response]


class FakeBaid:
    """Answers each request with the next scripted answer and records what was sent."""

    def __init__(self, *answers: Answer) -> None:
        self.answers = list(answers)
        self.requests: list[httpx.Request] = []

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        # Yield like real I/O does, so cancellation can reach a request in flight.
        await anyio.lowlevel.checkpoint()
        self.requests.append(request)
        assert self.answers, f"unexpected request {request.method} {request.url}"
        answer = self.answers.pop(0)
        return answer(request) if callable(answer) else answer

    def bodies(self) -> list[dict[str, Any]]:
        """The JSON bodies sent, in order (requests without a body are left out)."""
        return [json.loads(r.content) for r in self.requests if r.content]

    def client(self, retry: Retry = NO_WAIT) -> AsyncClient:
        return AsyncClient(
            "http://baid.test", KEY, retry=retry, transport=httpx.MockTransport(self)
        )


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
