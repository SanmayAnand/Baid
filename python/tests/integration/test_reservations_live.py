"""Reservations (ADR-017) through the LangGraph store wrapper and the clients, against a real
BAiD (plan task I5)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterable
from contextlib import asynccontextmanager
from typing import Any

import anyio
import pytest
from langgraph.store.base import Op, PutOp, Result
from langgraph.store.memory import InMemoryStore

from baid import StaleWriteError
from baid.langgraph import BaidStore
from real_baid import SHORT_TTL, Tenant, entity

pytestmark = pytest.mark.anyio


class GatedStore(InMemoryStore):
    """A shared store whose writes wait for `open` once `close()` was called: a wrapper held
    between its check and its store write."""

    def __init__(self) -> None:
        super().__init__()
        self.gate = asyncio.Event()
        self.gate.set()
        self.waiting = asyncio.Event()

    def close(self) -> None:
        self.gate.clear()
        self.waiting.clear()

    async def abatch(self, ops: Iterable[Op]) -> list[Result]:
        ops = list(ops)
        if any(isinstance(op, PutOp) for op in ops) and not self.gate.is_set():
            self.waiting.set()
            await self.gate.wait()
        return await super().abatch(ops)


class FailingWrites(InMemoryStore):
    async def abatch(self, ops: Iterable[Op]) -> list[Result]:
        ops = list(ops)
        if any(isinstance(op, PutOp) for op in ops):
            raise RuntimeError("store down")
        return await super().abatch(ops)


@asynccontextmanager
async def agents(
    tenant: Tenant, shared: InMemoryStore, **planner_options: Any
) -> AsyncIterator[tuple[BaidStore, BaidStore]]:
    async with (
        tenant.async_client() as a,
        tenant.async_client() as b,
        BaidStore(shared, "planner", async_client=a, **planner_options) as planner,
        BaidStore(shared, "writer", async_client=b) as writer,
    ):
        yield planner, writer


async def test_a_teammate_is_refused_pending_while_a_wrapper_is_held(protect: Tenant) -> None:
    shared, ns, key = GatedStore(), ("tasks", entity("team")), "task-1"
    async with agents(protect, shared) as (planner, writer):
        await planner.aget(ns, key)
        await writer.aget(ns, key)
        shared.close()
        held = asyncio.create_task(planner.aput(ns, key, {"notes": ["planner"]}))
        await shared.waiting.wait()

        with pytest.raises(StaleWriteError) as refused:
            await writer.aput(ns, key, {"notes": ["writer"]})
        assert refused.value.pending
        (finding,) = refused.value.stale_writes
        assert finding.by == planner.session_id
        assert finding.expires_in_ms is not None and finding.expires_in_ms > 0
        assert refused.value.backoff(1) > 0

        shared.gate.set()
        await held
        seen = await writer.aget(ns, key)
        assert seen is not None
        await writer.aput(ns, key, {"notes": [*seen.value["notes"], "writer"]})
        item = await shared.aget(ns, key)
        assert item is not None and item.value == {"notes": ["planner", "writer"]}


async def test_an_expired_reservation_is_reported_assumed(short_ttl: Tenant) -> None:
    team = entity("team")
    async with short_ttl.async_client() as planner, short_ttl.async_client() as writer:
        await writer.record_reads("writer", [team])
        checked = await planner.check_write("planner", [team], reserve=True)
        assert checked.reservation is not None
        # The planner dies here: its write is never reported nor released.
        await anyio.sleep(SHORT_TTL + 0.2)
        with pytest.raises(StaleWriteError) as refused:
            await writer.check_write("writer", [team])
    (finding,) = refused.value.stale_writes
    assert (finding.assumed, finding.pending, finding.by) == (True, False, "planner")
    assert not refused.value.pending
    assert refused.value.backoff(1) == 0, "nothing to wait for: read again at once"


async def test_a_timed_out_store_write_keeps_its_reservation(protect: Tenant) -> None:
    shared, ns, key = GatedStore(), ("tasks", entity("team")), "task-1"
    async with agents(protect, shared, store_timeout=0.2) as (planner, writer):
        await planner.aget(ns, key)
        await writer.aget(ns, key)
        shared.close()
        with pytest.raises(TimeoutError):
            await planner.aput(ns, key, {"notes": ["planner"]})
        assert planner.stats.store_timeouts == 1

        with pytest.raises(StaleWriteError) as refused:
            await writer.aput(ns, key, {"notes": ["writer"]})
        assert refused.value.pending, "not released: the write may still land"
        shared.gate.set()


async def test_a_failed_store_write_is_released_and_leaves_an_assumed_write(
    protect: Tenant,
) -> None:
    shared, ns, key = FailingWrites(), ("tasks", entity("team")), "task-1"
    async with agents(protect, shared) as (planner, writer):
        await planner.aget(ns, key)
        await writer.aget(ns, key)
        with pytest.raises(RuntimeError, match="store down"):
            await planner.aput(ns, key, {"notes": ["planner"]})

        with pytest.raises(StaleWriteError) as refused:  # checked before the store is tried
            await writer.aput(ns, key, {"notes": ["writer"]})
    (finding,) = refused.value.stale_writes
    assert (finding.assumed, finding.pending) == (True, False)
