"""`AsyncClient` against a scripted transport (no network)."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from datetime import datetime, timezone
from typing import Any

import httpx
import pytest

from baid import (
    AsyncClient,
    BackendError,
    BackendUnavailable,
    BaidError,
    BaidUnavailable,
    InvalidArgument,
    RateLimited,
    Retry,
    StaleWriteError,
    Unauthorized,
)
from baid.client import DEFAULT_CONNECT_TIMEOUT, DEFAULT_TIMEOUT

pytestmark = pytest.mark.anyio

KEY = "sk-test-secret-key"
NO_WAIT = Retry(attempts=3, base_delay=0)

Answer = httpx.Response | Callable[[httpx.Request], httpx.Response]


class FakeBaid:
    """Answers each request with the next scripted answer and records what was sent."""

    def __init__(self, *answers: Answer) -> None:
        self.answers = list(answers)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        assert self.answers, f"unexpected request {request.method} {request.url}"
        answer = self.answers.pop(0)
        return answer(request) if callable(answer) else answer

    def bodies(self) -> list[dict[str, Any]]:
        return [json.loads(r.content) for r in self.requests]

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


# --- Requests ---------------------------------------------------------------------------------


async def test_recall_sends_the_key_and_only_the_fields_given() -> None:
    fake = FakeBaid(recalled())
    async with fake.client() as baid:
        r = await baid.recall("planner-1", "When does Acme renew?", entity_ids=("acme",))
    assert r.cache == "miss"
    (req,) = fake.requests
    assert (req.method, req.url.path) == ("POST", "/v1/recall")
    assert req.headers["authorization"] == f"Bearer {KEY}"
    assert req.headers["user-agent"].startswith("baid-python/")
    assert fake.bodies() == [
        {"session_id": "planner-1", "query": "When does Acme renew?", "entity_ids": ["acme"]}
    ]


async def test_remember_sends_a_generated_idempotency_key() -> None:
    fake = FakeBaid(remembered(), remembered())
    async with fake.client() as baid:
        await baid.remember(
            "planner-1",
            "Acme renews on 1 March 2027.",
            entities=["acme"],
            as_of=datetime(2026, 11, 17, 10, tzinfo=timezone.utc),
        )
        await baid.remember("planner-1", "Second fact.")
    first, second = fake.bodies()
    assert first["as_of"] == "2026-11-17T10:00:00Z"
    assert first["idempotency_key"] and second["idempotency_key"]
    assert first["idempotency_key"] != second["idempotency_key"]


async def test_remember_keeps_the_callers_idempotency_key() -> None:
    fake = FakeBaid(remembered())
    async with fake.client() as baid:
        await baid.remember("s", "t", idempotency_key="run-42/step-7")
    assert fake.bodies()[0]["idempotency_key"] == "run-42/step-7"


async def test_a_single_string_where_a_list_belongs_is_refused() -> None:
    fake = FakeBaid()
    async with fake.client() as baid:
        with pytest.raises(TypeError, match="'acme'"):
            await baid.remember("s", "t", entities="acme")
    assert fake.requests == []


async def test_end_session_escapes_the_session_id_and_accepts_no_content() -> None:
    fake = FakeBaid(httpx.Response(204))
    async with fake.client() as baid:
        await baid.end_session("team/planner 1")
    (req,) = fake.requests
    assert req.method == "DELETE"
    assert req.url.raw_path == b"/v1/sessions/team%2Fplanner%201"


async def test_whoami() -> None:
    fake = FakeBaid(httpx.Response(200, json={"tenant": "acme-corp"}))
    async with fake.client() as baid:
        assert (await baid.whoami()).tenant == "acme-corp"


# --- Shadow-mode findings are returned and logged, never raised ------------------------------


async def test_shadow_findings_come_back_on_the_result_and_are_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    stale = {"entity": "acme", "seen": 3, "latest": 7, "by": "writer-2"}
    fake = FakeBaid(remembered(stale_writes=[stale], unchecked=["globex"]))
    async with fake.client() as baid:
        with caplog.at_level(logging.WARNING, logger="baid"):
            r = await baid.remember("planner-1", "t", entities=["acme", "globex"])
    assert [s.entity for s in r.stale_writes] == ["acme"]
    assert r.unchecked == ["globex"]
    (record,) = caplog.records
    assert "1 stale write(s)" in record.getMessage()
    assert "acme, globex" in record.getMessage()


async def test_a_clean_remember_logs_nothing(caplog: pytest.LogCaptureFixture) -> None:
    fake = FakeBaid(remembered())
    async with fake.client() as baid:
        with caplog.at_level(logging.DEBUG, logger="baid"):
            await baid.remember("planner-1", "t")
    assert caplog.records == []


# --- Errors and retries ------------------------------------------------------------------------


async def test_a_refused_write_is_raised_with_the_changed_entities_and_sent_once() -> None:
    stale = {"entity": "acme", "seen": 3, "latest": 7, "by": "writer-2"}
    fake = FakeBaid(error(409, "stale_write", False, stale_writes=[stale]))
    async with fake.client() as baid:
        with pytest.raises(StaleWriteError) as caught:
            await baid.remember("planner-1", "t", entities=["acme"])
    assert caught.value.entities == ["acme"]
    assert caught.value.status == 409
    assert len(fake.requests) == 1


async def test_a_refused_write_is_never_retried_even_if_marked_retryable() -> None:
    # ADR-015: the SDK never resends a refused write, whatever the body says.
    fake = FakeBaid(error(409, "stale_write", True), remembered())
    async with fake.client() as baid:
        with pytest.raises(StaleWriteError):
            await baid.remember("planner-1", "t")
    assert len(fake.requests) == 1


@pytest.mark.parametrize(
    ("answer", "kind"),
    [
        (error(401, "unauthorized", False), Unauthorized),
        (error(502, "backend_error", False), BackendError),
        (error(400, "invalid_argument", False), InvalidArgument),
    ],
)
async def test_errors_not_marked_retryable_are_raised_on_the_first_answer(
    answer: httpx.Response, kind: type[BaidError]
) -> None:
    fake = FakeBaid(answer, recalled())
    async with fake.client() as baid:
        with pytest.raises(kind):
            await baid.recall("s", "q")
    assert len(fake.requests) == 1


async def test_retryable_errors_are_retried_until_an_answer_succeeds() -> None:
    fake = FakeBaid(
        error(429, "rate_limited", True), error(503, "backend_unavailable", True), remembered()
    )
    async with fake.client() as baid:
        r = await baid.remember("s", "t")
    assert r.id == "f1"
    keys = {body["idempotency_key"] for body in fake.bodies()}
    assert len(keys) == 1, "a retry must resend the same idempotency key"


async def test_retries_stop_after_the_last_attempt_with_the_last_error() -> None:
    fake = FakeBaid(
        error(429, "rate_limited", True),
        error(429, "rate_limited", True),
        error(503, "backend_unavailable", True),
    )
    async with fake.client() as baid:
        with pytest.raises(BackendUnavailable):
            await baid.recall("s", "q")
    assert len(fake.requests) == 3


async def test_an_unknown_retryable_code_is_retried() -> None:
    fake = FakeBaid(error(503, "warming_up", True), recalled())
    async with fake.client() as baid:
        await baid.recall("s", "q")
    assert len(fake.requests) == 2


async def test_attempts_of_one_turns_retries_off() -> None:
    fake = FakeBaid(error(429, "rate_limited", True))
    async with fake.client(Retry(attempts=1)) as baid:
        with pytest.raises(RateLimited):
            await baid.recall("s", "q")
    assert len(fake.requests) == 1


async def test_retries_never_wait_past_the_total_budget() -> None:
    # The first wait could be up to 10 s, past a 10 ms budget, so the client gives up at once.
    fake = FakeBaid(error(429, "rate_limited", True), recalled())
    slow = Retry(attempts=5, base_delay=10, max_delay=10, total=0.01)
    async with fake.client(slow) as baid:
        with pytest.raises(RateLimited):
            await baid.recall("s", "q")
    assert len(fake.requests) == 1


# --- BAiD unreachable ----------------------------------------------------------------------------


@pytest.mark.parametrize("fail", [refuse_to_connect, time_out], ids=["refused", "timeout"])
async def test_no_answer_raises_baid_unavailable_after_retrying(
    fail: Callable[[httpx.Request], httpx.Response],
) -> None:
    fake = FakeBaid(fail, fail, fail)
    async with fake.client() as baid:
        with pytest.raises(BaidUnavailable) as caught:
            await baid.recall("s", "q")
    assert len(fake.requests) == 3
    assert isinstance(caught.value.__cause__, httpx.TransportError)
    assert caught.value.status is None


async def test_no_answer_then_an_answer_succeeds() -> None:
    fake = FakeBaid(refuse_to_connect, remembered())
    async with fake.client() as baid:
        await baid.remember("s", "t")
    first, second = fake.bodies()
    assert first["idempotency_key"] == second["idempotency_key"]


async def test_an_error_page_from_a_proxy_is_baid_unavailable_not_a_backend_error() -> None:
    page = httpx.Response(502, text="<html>Bad Gateway</html>")
    fake = FakeBaid(page, page, page)
    async with fake.client() as baid:
        with pytest.raises(BaidUnavailable) as caught:
            await baid.recall("s", "q")
    assert caught.value.status == 502


async def test_a_success_that_is_not_baids_answer_is_baid_unavailable() -> None:
    page = httpx.Response(200, text="<html>Sign in to the Wi-Fi</html>")
    fake = FakeBaid(page, recalled())
    async with fake.client() as baid:
        await baid.recall("s", "q")
    assert len(fake.requests) == 2


# --- Configuration ---------------------------------------------------------------------------


async def test_url_and_key_come_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BAID_URL", "http://from-env.test/")
    monkeypatch.setenv("BAID_API_KEY", KEY)
    fake = FakeBaid(httpx.Response(200, json={"tenant": "t"}))
    async with AsyncClient(transport=httpx.MockTransport(fake)) as baid:
        await baid.whoami()
    assert str(fake.requests[0].url) == "http://from-env.test/v1/whoami"
    assert fake.requests[0].headers["authorization"] == f"Bearer {KEY}"


@pytest.mark.parametrize("missing", ["BAID_URL", "BAID_API_KEY"])
def test_a_missing_url_or_key_fails_at_construction(
    monkeypatch: pytest.MonkeyPatch, missing: str
) -> None:
    monkeypatch.setenv("BAID_URL", "http://baid.test")
    monkeypatch.setenv("BAID_API_KEY", KEY)
    monkeypatch.delenv(missing)
    with pytest.raises(ValueError, match=missing):
        AsyncClient()


async def test_default_timeouts_are_the_adrs() -> None:
    async with AsyncClient("http://baid.test", KEY) as baid:
        t = baid._http.timeout
    assert (t.read, t.connect) == (DEFAULT_TIMEOUT, DEFAULT_CONNECT_TIMEOUT) == (10.0, 2.0)


async def test_the_key_appears_in_no_repr_or_error_message() -> None:
    fake = FakeBaid(refuse_to_connect, error(401, "unauthorized", False))
    async with fake.client(Retry(attempts=1)) as baid:
        assert KEY not in repr(baid)
        with pytest.raises(BaidUnavailable) as unavailable:
            await baid.recall("s", "q")
        with pytest.raises(Unauthorized) as unauthorized:
            await baid.recall("s", "q")
    for e in (unavailable.value, unauthorized.value):
        assert KEY not in str(e) and KEY not in repr(e)


def test_retry_rejects_nonsense() -> None:
    with pytest.raises(ValueError):
        Retry(attempts=0)
    with pytest.raises(ValueError):
        Retry(base_delay=-1)


def test_retry_waits_grow_but_stay_within_the_cap() -> None:
    policy = Retry(base_delay=0.1, max_delay=0.3)
    for retry, cap in [(1, 0.1), (2, 0.2), (3, 0.3), (10, 0.3)]:
        assert all(0 <= policy.delay(retry) <= cap for _ in range(200))
