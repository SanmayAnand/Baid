"""The LangGraph example (examples/langgraph_team.py) runs, and BAiD's answers reach it.

BAiD is a small in-process ledger behind httpx's MockTransport: the same rule the server
applies (a write is stale when the entity's newest write is newer than what the session last
saw), without the network. Runs only where LangGraph itself is installed (the newest CI job).
"""

from __future__ import annotations

import importlib.util
import json
import re
import sys
from pathlib import Path
from types import ModuleType
from typing import Any

import httpx
import pytest

from baid import AsyncClient
from baid.langgraph import BaidStore

pytest.importorskip("langgraph.graph")

EXAMPLE = Path(__file__).parents[1] / "examples" / "langgraph_team.py"
FAST = {"rounds": 6, "think_ms": 5, "seed": 3}


def load_example() -> ModuleType:
    spec = importlib.util.spec_from_file_location("langgraph_team", EXAMPLE)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # dataclasses look their module up while being made
    spec.loader.exec_module(module)
    return module


class Ledger:
    """BAiD's ledger for one tenant, in shadow or protect mode."""

    def __init__(self, guard: str) -> None:
        self.guard = guard
        self.number = 0
        self.latest: dict[str, tuple[int, str]] = {}  # entity -> (write number, session)
        self.seen: dict[tuple[str, str], int] = {}  # (session, entity) -> write number
        self.findings = 0

    def answer(self, request: httpx.Request) -> httpx.Response:
        body: dict[str, Any] = json.loads(request.content) if request.content else {}
        session, entities = body.get("session_id", ""), body.get("entities", [])
        path = request.url.path
        if path == "/v1/ledger/reads":
            for e in entities:
                self.seen[session, e] = self.number
            return httpx.Response(204)
        if path == "/v1/ledger/check":
            stale = [
                {"entity": e, "seen": self.seen.get((session, e), 0), "latest": n, "by": by}
                for e in entities
                if (n_by := self.latest.get(e))
                and (n := n_by[0]) > self.seen.get((session, e), 0)
                and (by := n_by[1]) != session
            ]
            self.findings += len(stale)
            if stale and self.guard == "protect":
                error = {"code": "stale_write", "message": "stale", "retryable": False}
                return httpx.Response(409, json={"error": {**error, "stale_writes": stale}})
            return httpx.Response(200, json={"stale_writes": stale} if stale else {})
        if path == "/v1/ledger/writes":
            self.number += 1
            for e in entities:
                self.latest[e] = (self.number, session)
                self.seen[session, e] = self.number
            return httpx.Response(204)
        if request.method == "DELETE":  # ending a session
            return httpx.Response(204)
        raise AssertionError(f"unexpected request {request.method} {path}")


def line(label: str, count: int, out: str) -> bool:
    """Whether the example's summary says `count` for `label`."""
    return re.search(rf"^  {label} +{count}\b", out, re.MULTILINE) is not None


@pytest.fixture
def example() -> ModuleType:
    return load_example()


def with_ledger(example: ModuleType, monkeypatch: pytest.MonkeyPatch, ledger: Ledger) -> None:
    """Every `BaidStore` the example makes talks to `ledger`."""

    class LedgerStore(BaidStore):
        def __init__(self, store: Any, name: str) -> None:
            transport = httpx.MockTransport(ledger.answer)
            client = AsyncClient("http://baid.test", "sk-test-secret-key", transport=transport)
            super().__init__(store, name, async_client=client)

    monkeypatch.setattr(example, "BaidStore", LedgerStore)


@pytest.mark.anyio
async def test_without_baid_updates_are_lost(example: ModuleType) -> None:
    settings = example.Settings(baid=False, **FAST)
    lost = await example.run(settings)
    assert 0 < lost < 5 * settings.rounds


@pytest.mark.anyio
async def test_shadow_reports_and_writes_everything(
    example: ModuleType, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    ledger = Ledger("shadow")
    with_ledger(example, monkeypatch, ledger)
    lost = await example.run(example.Settings(**FAST))
    out = capsys.readouterr().out
    assert lost > 0 and ledger.findings > 0
    assert line("writes applied", 30, out)
    assert line("BAiD reported", ledger.findings, out)
    assert line("BAiD refused", 0, out)


@pytest.mark.anyio
async def test_protect_refuses_and_agents_retry(
    example: ModuleType, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    ledger = Ledger("protect")
    with_ledger(example, monkeypatch, ledger)
    # Which agent wins each race on the 3 shared tasks depends on scheduling: locally the
    # worst update needed up to 7 refusals in 300 runs, and a slow CI runner once reached
    # the example's default of 10 (#116). A wide limit keeps "every update made it" exact.
    lost = await example.run(example.Settings(tries=40, **FAST))
    out = capsys.readouterr().out
    assert ledger.findings > 0
    assert line("writes applied", 30, out)  # every update made it in the end
    assert line("BAiD refused", ledger.findings, out)
    assert "changed it after" in out  # the first refusals are shown
    # Without BAiD the same run loses updates; with protect, only those whose checks raced.
    unguarded = await load_example().run(example.Settings(baid=False, **FAST))
    assert lost < unguarded


def test_flags() -> None:
    example = load_example()
    s = example.parse(["--agents", "7", "--think-ms", "10", "--without-baid"])
    assert (s.agents, s.think_ms, s.baid) == (7, 10, False)
