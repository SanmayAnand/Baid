"""What only the sync client has to show: the same shape as the async one, no event loop, and
an end on exit that cannot hang. Everything else runs against both clients in
`test_client.py` and `test_session.py`."""

from __future__ import annotations

import inspect
import logging
import time

import httpx
import pytest

import baid.sync
from baid import AsyncClient, AsyncSession, Client, Retry, Session
from baid.client import DEFAULT_CONNECT_TIMEOUT, DEFAULT_TIMEOUT
from baid.session import END_ON_EXIT_TIMEOUT
from fake_baid import FakeBaid, error, recalled, refuse_to_connect, remembered

ENDED = httpx.Response(204)


def shape(cls: type) -> dict[str, str]:
    """Each public method's signature, with "Async" and the `a` of `aclose` taken out."""
    methods = {
        "close" if name == "aclose" else name: str(inspect.signature(member)).replace("Async", "")
        for name, member in vars(cls).items()
        if callable(member) and (not name.startswith("_") or name == "__init__")
    }
    properties = {name: "property" for name, m in vars(cls).items() if isinstance(m, property)}
    return {**methods, **properties}


@pytest.mark.parametrize(("sync", "async_"), [(Client, AsyncClient), (Session, AsyncSession)])
def test_the_sync_classes_have_the_async_ones_shape(sync: type, async_: type) -> None:
    assert shape(sync) == shape(async_)


def test_a_session_runs_without_an_event_loop() -> None:
    fake = FakeBaid(recalled(), error(429, "rate_limited", True), remembered(), ENDED)
    with fake.sync_client() as client, client.session("planner") as planner:
        planner.recall("When does Acme renew?", entity_ids=["acme"])
        planner.remember("Acme renews on 1 March 2027.", entities=["acme"])
    assert [r.method for r in fake.requests] == ["POST", "POST", "POST", "DELETE"]
    assert planner.ended


def test_ending_on_exit_gets_a_shorter_timeout_than_an_explicit_end() -> None:
    fake = FakeBaid(ENDED, ENDED)
    with fake.sync_client() as client:
        with client.session("planner"):
            pass
        client.end_session("other")
    on_exit, explicit = (r.extensions["timeout"] for r in fake.requests)
    assert 0 < on_exit["read"] <= END_ON_EXIT_TIMEOUT < DEFAULT_TIMEOUT == explicit["read"]
    assert on_exit["connect"] == explicit["connect"] == DEFAULT_CONNECT_TIMEOUT


def test_ending_on_exit_never_waits_past_its_budget(caplog: pytest.LogCaptureFixture) -> None:
    class SlowRetry(Retry):
        def delay(self, retry: int) -> float:
            return END_ON_EXIT_TIMEOUT + 1

    fake = FakeBaid(refuse_to_connect)
    started = time.monotonic()
    with (
        fake.sync_client(SlowRetry(total=1000)) as client,
        caplog.at_level(logging.WARNING, logger="baid"),
        client.session("planner") as planner,
    ):
        pass
    assert time.monotonic() - started < END_ON_EXIT_TIMEOUT, "waited past the exit budget"
    assert len(fake.requests) == 1
    assert not planner.ended
    assert any("could not end BAiD session" in r.getMessage() for r in caplog.records)


def test_ending_on_exit_sends_nothing_once_its_budget_is_spent(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(baid.sync, "END_ON_EXIT_TIMEOUT", 0)
    fake = FakeBaid()
    with (
        fake.sync_client() as client,
        caplog.at_level(logging.WARNING, logger="baid"),
        client.session("planner") as planner,
    ):
        pass
    assert fake.requests == []
    assert not planner.ended
    assert any("timed out" in r.getMessage() for r in caplog.records)
