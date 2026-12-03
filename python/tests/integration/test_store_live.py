"""The LangGraph store wrapper against a real BAiD, through the ledger API (ADR-014)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import pytest
from langgraph.store.memory import InMemoryStore

from baid import StaleWriteError
from baid.langgraph import BaidStore
from real_baid import Tenant, entity


@asynccontextmanager
async def stores(
    tenant: Tenant, shared: InMemoryStore
) -> AsyncIterator[tuple[BaidStore, BaidStore]]:
    """Two agents' wrappers around one store, each with its own async client. A wrapper
    given a client leaves closing it to the caller."""
    async with (
        tenant.async_client() as a,
        tenant.async_client() as b,
        BaidStore(shared, "planner", async_client=a) as planner,
        BaidStore(shared, "writer", async_client=b) as writer,
    ):
        yield planner, writer


@pytest.mark.anyio
async def test_protect_refuses_a_stale_put_and_leaves_the_store_alone(protect: Tenant) -> None:
    shared, ns, key = InMemoryStore(), ("tasks", entity("team")), "task-1"
    async with stores(protect, shared) as (planner, writer):
        await planner.aget(ns, key)
        await writer.aget(ns, key)
        await planner.aput(ns, key, {"notes": ["planner"]})

        with pytest.raises(StaleWriteError) as refused:
            await writer.aput(ns, key, {"notes": ["writer"]})
        assert refused.value.stale_writes[0].by == planner.session_id
        item = await shared.aget(ns, key)
        assert item is not None and item.value == {"notes": ["planner"]}

        seen = await writer.aget(ns, key)  # read again: now the write goes through
        assert seen is not None
        await writer.aput(ns, key, {"notes": [*seen.value["notes"], "writer"]})
        item = await shared.aget(ns, key)
        assert item is not None and item.value == {"notes": ["planner", "writer"]}
    assert (writer.stats.stale_writes, writer.stats.unguarded_writes) == (0, 0)


@pytest.mark.anyio
async def test_shadow_counts_a_stale_put_and_makes_it(shadow: Tenant) -> None:
    shared, ns, key = InMemoryStore(), ("tasks", entity("team")), "task-1"
    async with stores(shadow, shared) as (planner, writer):
        await planner.aget(ns, key)
        await writer.aget(ns, key)
        await planner.aput(ns, key, {"notes": ["planner"]})
        await writer.aput(ns, key, {"notes": ["writer"]})  # drops the planner's line
        item = await shared.aget(ns, key)
        assert item is not None and item.value == {"notes": ["writer"]}
    assert writer.stats.stale_writes == 1
    assert planner.stats.stale_writes == 0
    assert writer.stats.unguarded_writes == 0


def test_sync_store_calls_are_checked_too(protect: Tenant) -> None:
    shared, ns, key = InMemoryStore(), ("tasks", entity("team")), "task-1"
    with (
        protect.client() as a,
        protect.client() as b,
        BaidStore(shared, "planner", client=a) as planner,
        BaidStore(shared, "writer", client=b) as writer,
    ):
        planner.get(ns, key)
        writer.get(ns, key)
        planner.put(ns, key, {"by": "planner"})
        with pytest.raises(StaleWriteError):
            writer.put(ns, key, {"by": "writer"})
        with pytest.raises(StaleWriteError):  # a delete is a write
            writer.delete(ns, key)
        item = shared.get(ns, key)
        assert item is not None and item.value == {"by": "planner"}
