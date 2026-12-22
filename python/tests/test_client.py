"""`AsyncClient` and the sync `Client` against a scripted transport (no network).

Every test runs once per client (the `flavor` fixture): both must pass the same suite (S5).
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import datetime, timezone
from urllib.parse import unquote

import httpx
import pytest

from baid import (
    BackendError,
    BackendUnavailable,
    BaidError,
    BaidUnavailable,
    InvalidArgument,
    NotFound,
    RateLimited,
    Retry,
    StaleWriteError,
    Unauthorized,
)
from baid.client import DEFAULT_CONNECT_TIMEOUT, DEFAULT_TIMEOUT
from fake_baid import (
    KEY,
    URL,
    FakeBaid,
    error,
    pending,
    recalled,
    refuse_to_connect,
    remembered,
    reserved,
    time_out,
    time_out_connecting,
)

pytestmark = [pytest.mark.anyio, pytest.mark.usefixtures("flavor")]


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


async def test_sdk_id_paths(flavor: str) -> None:
    """Record the final requests after HTTPX has normalized the URL, for Lean."""
    ids = [chr(i) for i in range(32, 127)] + [
        "..",
        "...",
        "a.b",
        "%2E",
        "%2E%2E",
        "./..",
        "a/b ?#%",
        "café/雪",
        "🦀",
        "a" * 128,
    ]
    fake = FakeBaid()
    print()  # Start on a new line even when pytest prints progress.
    async with fake.client() as baid:
        for index, name in enumerate(ids):
            body = {
                "entity": name,
                "since": "2026-12-16T09:00:00Z",
                "complete": True,
                "more": False,
                "writes": [],
            }
            fake.answers.extend([httpx.Response(200, json=body), httpx.Response(204)])
            await baid.why(name)
            await baid.end_session(name)
            get, delete = fake.requests[-2:]
            assert unquote(get.url.raw_path) == f"/v1/entities/{name}/history?limit=20"
            assert unquote(delete.url.raw_path) == f"/v1/sessions/{name}"
            for request in (get, delete):
                print(
                    f"SDK {flavor} {index} {request.method} {request.url.raw_path.decode('ascii')}"
                )


async def test_whoami() -> None:
    fake = FakeBaid(httpx.Response(200, json={"tenant": "acme-corp"}))
    async with fake.client() as baid:
        assert (await baid.whoami()).tenant == "acme-corp"


WRITE = {
    "seq": 7,
    "at": "2026-12-16T10:00:00Z",
    "session": "coder",
    "path": "remember",
    "node": "n-7",
    "guard": "shadow",
    "entities": [{"id": "task", "seen": 3, "prev": 5, "prev_by": "planner", "stale": True}],
    "based_on": [],
    "unchecked": [],
    "a_field_from_a_newer_baid": 1,
}


async def test_why_lists_an_entitys_writes_and_encodes_the_id() -> None:
    body = {
        "entity": "repo/a b",
        "since": "2026-12-16T09:00:00Z",
        "complete": False,
        "more": True,
        "writes": [WRITE],
    }
    fake = FakeBaid(httpx.Response(200, json=body))
    async with fake.client() as baid:
        h = await baid.why("repo/a b", limit=5)
    (req,) = fake.requests
    assert req.method == "GET"
    assert req.url.raw_path == b"/v1/entities/repo%2Fa%20b/history?limit=5"
    assert (h.complete, h.more) == (False, True)
    (w,) = h.writes
    assert (w.seq, w.session, w.node) == (7, "coder", "n-7")
    (e,) = w.entities
    assert (e.stale, e.seen, e.prev, e.prev_by) == (True, 3, 5, "planner")
    assert w.undoes is None and w.forced_over == [] and w.undone_by is None


async def test_write_follows_a_write_number_and_not_found_raises() -> None:
    fake = FakeBaid(
        httpx.Response(200, json={"since": "2026-12-16T09:00:00Z", "write": WRITE}),
        error(404, "not_found", False),
    )
    async with fake.client() as baid:
        assert (await baid.write(7)).session == "coder"
        with pytest.raises(NotFound):
            await baid.write(1)
    assert [r.url.raw_path for r in fake.requests] == [b"/v1/writes/7", b"/v1/writes/1"]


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
    # Any wait passes a zero budget, so the client gives up at once. (A small nonzero budget
    # would let a retry through whenever the random wait happened to fall under it.)
    fake = FakeBaid(error(429, "rate_limited", True), recalled())
    slow = Retry(attempts=5, base_delay=10, max_delay=10, total=0)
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


@pytest.mark.parametrize(
    ("fail", "why"),
    [(refuse_to_connect, "connection refused"), (time_out_connecting, "timed out")],
    ids=["refused", "connect-timeout"],
)
async def test_nothing_answering_asks_whether_baid_is_running_there(
    fail: Callable[[httpx.Request], httpx.Response], why: str
) -> None:
    fake = FakeBaid(fail, fail, fail)
    async with fake.client() as baid:
        with pytest.raises(BaidUnavailable) as caught:
            await baid.recall("s", "q")
    assert str(caught.value) == (
        f"baid_unavailable (no response): could not connect to BAiD at {URL} ({why}): "
        "is BAiD running there, and is BAID_URL (or url=) the right address?"
    )


async def test_a_slow_answer_is_not_mistaken_for_baid_not_running() -> None:
    fake = FakeBaid(time_out, time_out, time_out)
    async with fake.client() as baid:
        with pytest.raises(BaidUnavailable) as caught:
            await baid.recall("s", "q")
    assert str(caught.value).endswith(f"timed out waiting for BAiD's answer at {URL}")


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


# --- Ledger API (store wrappers) ----------------------------------------------------------------


async def test_ledger_calls_send_what_they_are_given() -> None:
    fake = FakeBaid(httpx.Response(204), httpx.Response(200, json={}), httpx.Response(204))
    async with fake.client() as baid:
        await baid.record_reads("s", ("a", "b"))
        found = await baid.check_write("s", ["a"], based_on=["b"])
        await baid.record_write("s", ["a"])
    assert (found.stale_writes, found.stale_reads, found.unchecked) == ([], [], [])
    assert [r.url.path for r in fake.requests] == [
        "/v1/ledger/reads",
        "/v1/ledger/check",
        "/v1/ledger/writes",
    ]
    assert fake.bodies() == [
        {"session_id": "s", "entities": ["a", "b"]},
        {"session_id": "s", "entities": ["a"], "based_on": ["b"]},
        {"session_id": "s", "entities": ["a"]},
    ]


async def test_a_checks_shadow_findings_come_back_and_are_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    stale = {"entity": "a", "seen": 1, "latest": 2, "by": "writer-2"}
    fake = FakeBaid(httpx.Response(200, json={"stale_writes": [stale], "unchecked": ["b"]}))
    async with fake.client() as baid:
        with caplog.at_level(logging.WARNING, logger="baid"):
            found = await baid.check_write("s", ["a", "b"])
    assert [s.entity for s in found.stale_writes] == ["a"]
    assert found.unchecked == ["b"]
    (record,) = caplog.records
    assert "on a check by session 's'" in record.getMessage()


async def test_a_refused_check_is_raised_and_sent_once() -> None:
    stale = {"entity": "a", "seen": 1, "latest": 2, "by": "writer-2"}
    fake = FakeBaid(error(409, "stale_write", True, stale_writes=[stale]))
    async with fake.client() as baid:
        with pytest.raises(StaleWriteError) as caught:
            await baid.check_write("s", ["a"])
    assert caught.value.entities == ["a"]
    assert len(fake.requests) == 1


async def test_ledger_reports_are_retried_when_baid_does_not_answer() -> None:
    fake = FakeBaid(refuse_to_connect, httpx.Response(204))
    async with fake.client() as baid:
        await baid.record_write("s", ["a"])
    assert len(fake.requests) == 2


async def test_a_reserving_check_returns_the_reservation_and_the_report_names_it() -> None:
    fake = FakeBaid(reserved("r-7", 12_000), httpx.Response(204), httpx.Response(204))
    async with fake.client() as baid:
        found = await baid.check_write("s", ["a"], reserve=True)
        assert found.reservation is not None
        assert (found.reservation.id, found.reservation.expires_in_ms) == ("r-7", 12_000)
        await baid.record_write("s", ["a"], reservation="r-7")
        await baid.release("s", "r-7")
    assert [r.url.path for r in fake.requests] == [
        "/v1/ledger/check",
        "/v1/ledger/writes",
        "/v1/ledger/release",
    ]
    assert fake.bodies() == [
        {"session_id": "s", "entities": ["a"], "reserve": True},
        {"session_id": "s", "entities": ["a"], "reservation": "r-7"},
        {"session_id": "s", "reservation": "r-7"},
    ]


async def test_a_check_without_reserve_sends_no_reserve_field() -> None:
    fake = FakeBaid(httpx.Response(200, json={}))
    async with fake.client() as baid:
        found = await baid.check_write("s", ["a"], reserve=False)
    assert found.reservation is None
    assert fake.bodies() == [{"session_id": "s", "entities": ["a"]}]


@pytest.mark.parametrize(
    "first",
    [time_out, error(500, "internal", True), error(503, "backend_unavailable", True)],
    ids=["no answer", "internal", "backend unavailable"],
)
async def test_a_reserving_check_is_not_retried_when_baid_may_have_reserved(
    first: Callable[[httpx.Request], httpx.Response] | httpx.Response,
) -> None:
    fake = FakeBaid(first, reserved())
    async with fake.client() as baid:
        with pytest.raises(BaidError):
            await baid.check_write("s", ["a"], reserve=True)
    assert len(fake.requests) == 1, "a retry could leave a second reservation behind"


@pytest.mark.parametrize(
    "first",
    [refuse_to_connect, error(429, "rate_limited", True)],
    ids=["refused connection", "rate limited"],
)
async def test_a_reserving_check_is_retried_when_baid_never_acted_on_it(
    first: Callable[[httpx.Request], httpx.Response] | httpx.Response,
) -> None:
    fake = FakeBaid(first, reserved())
    async with fake.client() as baid:
        found = await baid.check_write("s", ["a"], reserve=True)
    assert found.reservation is not None
    assert len(fake.requests) == 2


async def test_a_plain_check_is_still_retried_when_baid_does_not_answer() -> None:
    fake = FakeBaid(time_out, httpx.Response(200, json={}))
    async with fake.client() as baid:
        await baid.check_write("s", ["a"])
    assert len(fake.requests) == 2


async def test_a_release_is_retried_when_baid_does_not_answer() -> None:
    fake = FakeBaid(time_out, httpx.Response(204))
    async with fake.client() as baid:
        await baid.release("s", "r-1")
    assert len(fake.requests) == 2


async def test_the_shadow_warning_marks_pending_and_assumed_writes(
    caplog: pytest.LogCaptureFixture,
) -> None:
    assumed = {"entity": "b", "seen": 1, "latest": 3, "by": "coder-1", "assumed": True}
    plain = {"entity": "c", "seen": 1, "latest": 4, "by": "coder-1"}
    fake = FakeBaid(
        httpx.Response(200, json={"stale_writes": [pending("a"), assumed, plain]}),
    )
    async with fake.client() as baid:
        with caplog.at_level(logging.WARNING, logger="baid"):
            await baid.check_write("s", ["a", "b", "c"])
    (record,) = caplog.records
    assert record.getMessage().endswith(": a (pending), b (assumed), c")


async def test_a_single_string_of_entities_is_refused_for_ledger_calls() -> None:
    fake = FakeBaid()
    async with fake.client() as baid:
        with pytest.raises(TypeError, match="'acme'"):
            await baid.record_reads("s", "acme")
        with pytest.raises(TypeError, match="'acme'"):
            await baid.check_write("s", "acme")
    assert fake.requests == []


# --- Configuration ---------------------------------------------------------------------------


async def test_url_and_key_come_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BAID_URL", "http://from-env.test/")
    monkeypatch.setenv("BAID_API_KEY", KEY)
    fake = FakeBaid(httpx.Response(200, json={"tenant": "t"}))
    async with fake.client(url=None, api_key=None) as baid:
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
        FakeBaid().client(url=None, api_key=None)


async def test_default_timeouts_are_the_adrs() -> None:
    async with FakeBaid().client() as baid:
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
