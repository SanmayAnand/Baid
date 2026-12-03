"""BAiD stopped mid-run (plan task I4): the LangGraph wrapper keeps the store working, counts
what went unguarded, and checks again once BAiD is back (ADR-015 section 4).

Each test runs its own `baid`, since it stops it. The wrappers make their own clients from
the environment, with the short timeout and retry budget a team gets by default.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterator
from contextlib import AsyncExitStack
from pathlib import Path

import pytest
from langgraph.store.memory import InMemoryStore

from baid import StaleWriteError
from baid.langgraph import BaidStore, Stats
from real_baid import PROTECT_KEY, SHADOW_KEY, BaidServer, binary

pytestmark = pytest.mark.anyio

AGENTS = 5
UPDATES = 12  # per agent
KEYS = 3


@pytest.fixture
def server(tmp_path: Path) -> Iterator[BaidServer]:
    server = BaidServer(binary(), tmp_path)
    server.start()
    try:
        yield server
    finally:
        server.stop()


def use(server: BaidServer, key: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BAID_URL", server.url)
    monkeypatch.setenv("BAID_API_KEY", key)


def total(stores: list[BaidStore]) -> Stats:
    return Stats(
        unguarded_writes=sum(s.stats.unguarded_writes for s in stores),
        unrecorded_reads=sum(s.stats.unrecorded_reads for s in stores),
        stale_writes=sum(s.stats.stale_writes for s in stores),
    )


def warnings(caplog: pytest.LogCaptureFixture, text: str) -> set[str]:
    """The sessions named in the `baid` warnings that contain `text`."""
    return {
        str(r.args[0])
        for r in caplog.records
        if r.name == "baid"
        and r.levelno == logging.WARNING
        and text in r.getMessage()
        and isinstance(r.args, tuple)
    }


async def test_stopping_baid_mid_run_never_stops_the_agents(
    server: BaidServer, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    use(server, SHADOW_KEY, monkeypatch)
    shared, ns = InMemoryStore(), ("tasks",)
    writes = 0
    before = Stats()
    stores: list[BaidStore] = []
    third = AGENTS * UPDATES // 3

    async def agent(store: BaidStore, i: int) -> None:
        nonlocal writes, before
        for n in range(UPDATES):
            key = f"task-{(i + n) % KEYS}"
            item = await store.aget(ns, key)
            count = item.value["count"] if item else 0
            await asyncio.sleep(0.002)
            await store.aput(ns, key, {"count": count + 1, "by": store.session_id})
            writes += 1
            if writes == third:  # a third of the way in: BAiD goes away
                before = total(stores)
                await asyncio.to_thread(server.stop)
            elif writes == 2 * third:  # two thirds in: it comes back, its ledger empty
                await asyncio.to_thread(server.start)

    with caplog.at_level(logging.WARNING, logger="baid"):
        async with AsyncExitStack() as stack:  # ends the sessions, closes the clients
            for i in range(AGENTS):
                stores.append(await stack.enter_async_context(BaidStore(shared, f"agent{i}")))
            await asyncio.gather(*(agent(s, i) for i, s in enumerate(stores)))
            after_run = total(stores)
            # BAiD is up: one more update each is checked and reported, so no count moves.
            for s in stores:
                await s.aput(ns, "task-0", {"count": 0, "by": s.session_id})
                await s.aget(ns, "task-0")
            settled = total(stores)

    assert writes == AGENTS * UPDATES  # no store call failed because BAiD did
    assert sorted(item.key for item in await shared.asearch(ns)) == ["task-0", "task-1", "task-2"]
    assert before.unguarded_writes == before.unrecorded_reads == 0
    # While it was down, writes went through unchecked and were counted.
    assert 0 < after_run.unguarded_writes < AGENTS * UPDATES
    assert after_run.unrecorded_reads > 0
    assert settled.unguarded_writes == after_run.unguarded_writes
    assert settled.unrecorded_reads == after_run.unrecorded_reads
    # One warning per session when it first failed, one when BAiD answered again.
    names = {s.session_id for s in stores}
    assert warnings(caplog, "BAiD unreachable for session") == names
    assert warnings(caplog, "BAiD answering again for session") == names


async def test_protect_falls_back_while_baid_is_down_and_refuses_again_after(
    server: BaidServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    use(server, PROTECT_KEY, monkeypatch)
    shared, ns, key = InMemoryStore(), ("tasks",), "task-1"
    async with BaidStore(shared, "planner") as planner, BaidStore(shared, "writer") as writer:
        await planner.aget(ns, key)
        await writer.aget(ns, key)
        await planner.aput(ns, key, {"by": "planner"})

        server.stop()
        # Stale, but BAiD cannot say so: the write goes through, counted as unguarded.
        await writer.aput(ns, key, {"by": "writer"})
        assert await writer.aget(ns, key) is not None
        assert (writer.stats.unguarded_writes, writer.stats.unrecorded_reads) == (1, 1)
        item = await shared.aget(ns, key)
        assert item is not None and item.value == {"by": "writer"}

        server.start()  # a new ledger: what each session read before is gone (ADR-012)
        await planner.aget(ns, key)
        await writer.aget(ns, key)
        await planner.aput(ns, key, {"by": "planner, again"})
        with pytest.raises(StaleWriteError):  # checked again
            await writer.aput(ns, key, {"by": "writer, again"})
        item = await shared.aget(ns, key)
        assert item is not None and item.value == {"by": "planner, again"}
        assert (writer.stats.unguarded_writes, writer.stats.unrecorded_reads) == (1, 1)
