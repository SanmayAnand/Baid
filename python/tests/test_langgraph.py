"""`BaidStore`, the LangGraph store wrapper (ADR-014, ADR-015), against a scripted BAiD.

Every test runs once through the store's sync API (`put`, `get`, ...) and once through its
async API (`aput`, `aget`, ...), which go through `batch` and `abatch` respectively.
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
from collections.abc import Iterable
from typing import Any

import httpx
import pytest
from langgraph.store.base import (
    GetOp,
    Item,
    Op,
    PutOp,
    Result,
    SearchItem,
    SearchOp,
    TTLConfig,
)
from langgraph.store.memory import InMemoryStore

import baid.langgraph
from baid import Retry, StaleWriteError
from baid.langgraph import MAX_ENTITY_ID, WRAPPER_TIMEOUT, BaidStore, entity_id
from baid.models import Reservation
from fake_baid import KEY, FakeBaid, error, pending, refuse_to_connect, reserved

pytestmark = pytest.mark.anyio

CHECKED = httpx.Response(200, json={})
NOTED = httpx.Response(204)
ONCE = Retry(attempts=1)
NS = ("memories", "acme")


class SpyStore(InMemoryStore):
    """An in-memory store that counts the batches it runs."""

    def __init__(self) -> None:
        super().__init__()
        self.batches = 0

    def batch(self, ops: Iterable[Op]) -> list[Result]:
        self.batches += 1
        return super().batch(ops)

    async def abatch(self, ops: Iterable[Op]) -> list[Result]:
        self.batches += 1
        return await super().abatch(ops)


class Calls:
    """The store's sync or async API, behind one async interface."""

    def __init__(self, store: BaidStore, flavor: str) -> None:
        self.store = store
        self.sync = flavor == "sync"

    async def put(
        self, key: str, value: dict[str, Any] | None = None, ns: tuple[str, ...] = NS
    ) -> None:
        value = value or {"text": key}
        if self.sync:
            self.store.put(ns, key, value)
        else:
            await self.store.aput(ns, key, value)

    async def get(self, key: str, ns: tuple[str, ...] = NS) -> Item | None:
        return self.store.get(ns, key) if self.sync else await self.store.aget(ns, key)

    async def search(self, prefix: tuple[str, ...] = NS) -> list[SearchItem]:
        return self.store.search(prefix) if self.sync else await self.store.asearch(prefix)

    async def delete(self, key: str) -> None:
        if self.sync:
            self.store.delete(NS, key)
        else:
            await self.store.adelete(NS, key)

    async def list_namespaces(self) -> list[tuple[str, ...]]:
        return self.store.list_namespaces() if self.sync else await self.store.alist_namespaces()

    async def batch(self, ops: list[Op]) -> list[Result]:
        return self.store.batch(ops) if self.sync else await self.store.abatch(ops)


def wrap(
    fake: FakeBaid,
    flavor: str,
    inner: InMemoryStore | None = None,
    retry: Retry = ONCE,
    **options: Any,
) -> tuple[BaidStore, Calls]:
    inner = inner if inner is not None else InMemoryStore()
    if flavor == "sync":
        store = BaidStore(inner, "planner", client=fake.sync_client(retry), **options)
    else:
        store = BaidStore(inner, "planner", async_client=fake.async_client(retry), **options)
    return store, Calls(store, flavor)


def calls(fake: FakeBaid) -> list[tuple[str, list[str]]]:
    """Each ledger call as (endpoint, entities)."""
    return [
        (r.url.path.removeprefix("/v1/ledger/"), json.loads(r.content)["entities"])
        for r in fake.requests
        if r.url.path.startswith("/v1/ledger/")
    ]


E = "memories/acme/"  # entity id prefix of the items in NS


# --- What is reported, and when ------------------------------------------------------------------


async def test_a_put_is_checked_written_then_reported(flavor: str) -> None:
    fake = FakeBaid(CHECKED, NOTED)
    inner = InMemoryStore()
    store, api = wrap(fake, flavor, inner)
    await api.put("renewal", {"text": "Acme renews on 1 March 2027."})
    assert calls(fake) == [("check", [E + "renewal"]), ("writes", [E + "renewal"])]
    assert {b["session_id"] for b in fake.bodies()} == {store.session_id}
    item = inner.get(NS, "renewal")
    assert item is not None and item.value == {"text": "Acme renews on 1 March 2027."}


async def test_a_get_is_reported_before_the_store_is_read(flavor: str) -> None:
    inner = SpyStore()
    inner.put(NS, "renewal", {"text": "1 March"})
    before = inner.batches

    def unread_yet(request: httpx.Request) -> httpx.Response:
        assert inner.batches == before, "the store was read before BAiD was told"
        return httpx.Response(204)

    fake = FakeBaid(unread_yet)
    _, api = wrap(fake, flavor, inner)
    item = await api.get("renewal")
    assert item is not None and item.value == {"text": "1 March"}
    assert calls(fake) == [("reads", [E + "renewal"])]


async def test_a_search_reports_the_items_it_found(flavor: str) -> None:
    inner = InMemoryStore()
    inner.put(NS, "renewal", {"text": "1 March"})
    inner.put(NS, "owner", {"text": "Dana"})
    fake = FakeBaid(NOTED)
    _, api = wrap(fake, flavor, inner)
    found = await api.search()
    assert len(found) == 2
    assert calls(fake) == [("reads", [E + i.key for i in found])]
    assert await api.search(("nothing", "here")) == []
    assert len(fake.requests) == 1, "an empty search reads nothing"


async def test_a_delete_is_a_write(flavor: str) -> None:
    inner = InMemoryStore()
    inner.put(NS, "renewal", {"text": "1 March"})
    fake = FakeBaid(CHECKED, NOTED)
    _, api = wrap(fake, flavor, inner)
    await api.delete("renewal")
    assert calls(fake) == [("check", [E + "renewal"]), ("writes", [E + "renewal"])]
    assert inner.get(NS, "renewal") is None


async def test_listing_namespaces_reads_no_items_and_is_not_reported(flavor: str) -> None:
    inner = InMemoryStore()
    inner.put(NS, "renewal", {"text": "1 March"})
    fake = FakeBaid()
    _, api = wrap(fake, flavor, inner)
    assert await api.list_namespaces() == [NS]
    assert fake.requests == []


async def test_a_batch_makes_one_call_of_each_kind(flavor: str) -> None:
    inner = InMemoryStore()
    inner.put(NS, "a", {"text": "a"})
    fake = FakeBaid(NOTED, CHECKED, NOTED, NOTED)
    _, api = wrap(fake, flavor, inner)
    await api.batch(
        [
            GetOp(NS, "a"),
            GetOp(NS, "b"),
            GetOp(NS, "a"),
            PutOp(NS, "c", {"text": "c"}),
            PutOp(NS, "c", {"text": "c2"}),
            SearchOp(NS),
        ]
    )
    assert calls(fake) == [
        ("reads", [E + "a", E + "b"]),
        ("check", [E + "c"]),
        ("reads", [E + "a"]),  # the search ran in the same batch, before the put applied
        ("writes", [E + "c"]),
    ]


async def test_a_large_batch_is_split_at_the_apis_limits(flavor: str) -> None:
    fake = FakeBaid(CHECKED, CHECKED, NOTED, NOTED)
    _, api = wrap(fake, flavor)
    await api.batch([PutOp(NS, f"k{i}", {"i": i}) for i in range(65)])
    assert [(kind, len(ids)) for kind, ids in calls(fake)] == [
        ("check", 64),
        ("check", 1),
        ("writes", 64),
        ("writes", 1),
    ]


# --- Reservations (ADR-017) ---------------------------------------------------------------------


class FailingStore(InMemoryStore):
    """A store whose writes raise `error` at once."""

    def __init__(self, error: Exception) -> None:
        super().__init__()
        self.error = error

    def batch(self, ops: Iterable[Op]) -> list[Result]:
        raise self.error

    async def abatch(self, ops: Iterable[Op]) -> list[Result]:
        raise self.error


class HangingStore(InMemoryStore):
    """A store whose writes wait until `go` is set, then write."""

    def __init__(self) -> None:
        super().__init__()
        self.go = threading.Event()
        self.started = threading.Event()

    def batch(self, ops: Iterable[Op]) -> list[Result]:
        self.started.set()
        self.go.wait(10)
        return super().batch(ops)

    async def abatch(self, ops: Iterable[Op]) -> list[Result]:
        self.started.set()
        give_up = time.monotonic() + 10
        while not self.go.is_set() and time.monotonic() < give_up:
            await asyncio.sleep(0.005)
        return await super().abatch(ops)


def paths(fake: FakeBaid) -> list[str]:
    return [r.url.path.removeprefix("/v1/ledger/") for r in fake.requests]


async def test_a_put_reserves_and_its_report_confirms_the_reservation(flavor: str) -> None:
    fake = FakeBaid(reserved("r-1"), NOTED)
    inner = InMemoryStore()
    _, api = wrap(fake, flavor, inner)
    await api.put("renewal")
    check, report = fake.bodies()
    assert check["reserve"] is True
    assert report["reservation"] == "r-1"
    assert inner.get(NS, "renewal") is not None


async def test_reserve_false_checks_without_reserving(flavor: str) -> None:
    fake = FakeBaid(CHECKED, NOTED)
    _, api = wrap(fake, flavor, reserve=False)
    await api.put("renewal")
    check, report = fake.bodies()
    assert "reserve" not in check
    assert "reservation" not in report


async def test_each_chunk_reports_its_own_reservation(flavor: str) -> None:
    fake = FakeBaid(reserved("r-1"), reserved("r-2"), NOTED, NOTED)
    _, api = wrap(fake, flavor)
    await api.batch([PutOp(NS, f"k{i}", {"i": i}) for i in range(65)])
    reports = [b.get("reservation") for b in fake.bodies()[2:]]
    assert reports == ["r-1", "r-2"]


async def test_a_store_error_after_a_reservation_releases_it_and_is_raised(flavor: str) -> None:
    fake = FakeBaid(reserved("r-1"), NOTED)
    store, api = wrap(fake, flavor, FailingStore(RuntimeError("disk full")))
    with pytest.raises(RuntimeError, match="disk full"):
        await api.put("renewal")
    assert paths(fake) == ["check", "release"]
    assert fake.bodies()[1] == {"session_id": store.session_id, "reservation": "r-1"}
    assert store.stats.store_timeouts == 0


async def test_a_timeout_error_from_the_store_itself_is_released_like_any_error(
    flavor: str,
) -> None:
    fake = FakeBaid(reserved("r-1"), NOTED)
    store, api = wrap(fake, flavor, FailingStore(TimeoutError("store says so")))
    with pytest.raises(TimeoutError, match="store says so"):
        await api.put("renewal")
    assert paths(fake) == ["check", "release"]
    assert store.stats.store_timeouts == 0


async def test_a_failed_release_still_raises_the_store_error(flavor: str) -> None:
    fake = FakeBaid(reserved("r-1"), refuse_to_connect)
    _, api = wrap(fake, flavor, FailingStore(RuntimeError("disk full")))
    with pytest.raises(RuntimeError, match="disk full"):
        await api.put("renewal")
    assert paths(fake) == ["check", "release"]


async def test_a_store_write_past_its_bound_raises_and_keeps_the_reservation(
    flavor: str, caplog: pytest.LogCaptureFixture
) -> None:
    inner = HangingStore()
    # Half of the reservation's 200 ms is shorter than store_timeout: the bound is 100 ms.
    fake = FakeBaid(reserved("r-1", expires_in_ms=200))
    store, api = wrap(fake, flavor, inner, store_timeout=5.0)
    start = time.monotonic()
    try:
        with (
            caplog.at_level(logging.WARNING, logger="baid"),
            pytest.raises(TimeoutError, match="left to expire"),
        ):
            await api.put("renewal")
        took = time.monotonic() - start
    finally:
        inner.go.set()
    assert 0.09 <= took < 2.0
    assert paths(fake) == ["check"], "neither released nor reported"
    assert store.stats.store_timeouts == 1
    assert store.stats.unguarded_writes == 0
    assert any("left to expire" in r.getMessage() for r in caplog.records)


async def test_the_bound_is_store_timeout_when_that_is_shorter(flavor: str) -> None:
    inner = HangingStore()
    fake = FakeBaid(reserved("r-1", expires_in_ms=600_000))
    store, api = wrap(fake, flavor, inner, store_timeout=0.05)
    start = time.monotonic()
    try:
        with pytest.raises(TimeoutError):
            await api.put("renewal")
        took = time.monotonic() - start
    finally:
        inner.go.set()
    assert took < 2.0
    assert store.stats.store_timeouts == 1


async def test_without_a_reservation_the_store_write_is_not_bounded(flavor: str) -> None:
    inner = HangingStore()
    fake = FakeBaid(CHECKED, NOTED)  # guard = off: no reservation comes back
    store, api = wrap(fake, flavor, inner, store_timeout=0.01)
    threading.Timer(0.1, inner.go.set).start()
    await api.put("renewal")
    assert inner.get(NS, "renewal") is not None
    assert store.stats.store_timeouts == 0


async def test_a_refusal_of_a_later_chunk_releases_the_earlier_reservations(
    flavor: str,
) -> None:
    refused = error(409, "stale_write", False, stale_writes=[pending(E + "k64")])
    fake = FakeBaid(reserved("r-1"), refused, NOTED)
    inner = InMemoryStore()
    store, api = wrap(fake, flavor, inner)
    with pytest.raises(StaleWriteError) as caught:
        await api.batch([PutOp(NS, f"k{i}", {"i": i}) for i in range(65)])
    assert caught.value.pending
    assert paths(fake) == ["check", "check", "release"]
    assert fake.bodies()[2] == {"session_id": store.session_id, "reservation": "r-1"}
    assert inner.search(NS) == [], "nothing written"


@pytest.mark.parametrize("flavor", ["async"], indirect=True)
async def test_a_cancelled_store_write_keeps_its_reservation(flavor: str) -> None:
    inner = HangingStore()
    fake = FakeBaid(reserved("r-1"))
    _, api = wrap(fake, flavor, inner)
    task = asyncio.create_task(api.put("renewal"))
    while not inner.started.is_set():
        await asyncio.sleep(0.005)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    inner.go.set()
    assert paths(fake) == ["check"], "a crash between check and write leaves it to expire"


def test_the_bound_is_half_the_shortest_reservation_or_store_timeout() -> None:
    writes = baid.langgraph._Writes(["a", "b"])
    writes.reserved = [Reservation(id="r-1", expires_in_ms=60_000)]
    assert writes.bound(10.0) == 10.0
    writes.reserved.append(Reservation(id="r-2", expires_in_ms=200))
    assert writes.bound(10.0) == 0.1
    assert writes.bound(0.05) == 0.05


def test_store_timeout_must_be_positive() -> None:
    with pytest.raises(ValueError, match="store_timeout"):
        BaidStore(InMemoryStore(), "planner", client=FakeBaid().sync_client(), store_timeout=0)


# --- What BAiD finds -----------------------------------------------------------------------------


async def test_a_stale_write_in_shadow_mode_is_written_counted_and_logged(
    flavor: str, caplog: pytest.LogCaptureFixture
) -> None:
    stale = {"entity": E + "renewal", "seen": 1, "latest": 2, "by": "coder-1"}
    fake = FakeBaid(httpx.Response(200, json={"stale_writes": [stale]}), NOTED)
    inner = InMemoryStore()
    store, api = wrap(fake, flavor, inner)
    with caplog.at_level(logging.WARNING, logger="baid"):
        await api.put("renewal", {"text": "1 April"})
    assert inner.get(NS, "renewal") is not None
    assert store.stats.stale_writes == 1
    assert any("1 stale write(s)" in r.getMessage() for r in caplog.records)


async def test_a_refused_write_is_raised_and_not_written(flavor: str) -> None:
    stale = {"entity": E + "renewal", "seen": 1, "latest": 2, "by": "coder-1"}
    fake = FakeBaid(error(409, "stale_write", False, stale_writes=[stale]))
    inner = InMemoryStore()
    store, api = wrap(fake, flavor, inner)
    with pytest.raises(StaleWriteError) as caught:
        await api.put("renewal", {"text": "1 April"})
    assert caught.value.entities == [E + "renewal"]
    assert inner.get(NS, "renewal") is None
    assert [kind for kind, _ in calls(fake)] == ["check"]
    assert store.stats.unguarded_writes == 0


# --- BAiD unreachable ----------------------------------------------------------------------------


async def test_a_write_goes_ahead_unguarded_when_the_check_fails(
    flavor: str, caplog: pytest.LogCaptureFixture
) -> None:
    fake = FakeBaid(refuse_to_connect, NOTED)
    inner = InMemoryStore()
    store, api = wrap(fake, flavor, inner)
    with caplog.at_level(logging.WARNING, logger="baid"):
        await api.put("renewal")
    assert inner.get(NS, "renewal") is not None
    assert [kind for kind, _ in calls(fake)] == ["check", "writes"], "still reported"
    assert store.stats.unguarded_writes == 1
    first, back = (r.getMessage() for r in caplog.records)
    assert "BAiD unreachable" in first
    assert "answering again" in back


async def test_an_applied_write_that_cannot_be_reported_stays_and_is_unguarded(
    flavor: str,
) -> None:
    fake = FakeBaid(CHECKED, refuse_to_connect)
    inner = InMemoryStore()
    store, api = wrap(fake, flavor, inner)
    await api.put("renewal")
    assert inner.get(NS, "renewal") is not None
    assert store.stats.unguarded_writes == 1


async def test_a_read_that_cannot_be_reported_still_returns_the_item(flavor: str) -> None:
    inner = InMemoryStore()
    inner.put(NS, "renewal", {"text": "1 March"})
    fake = FakeBaid(refuse_to_connect, refuse_to_connect)
    store, api = wrap(fake, flavor, inner)
    assert await api.get("renewal") is not None
    assert len(await api.search()) == 1
    assert store.stats.unrecorded_reads == 2
    assert store.stats.unguarded_writes == 0


async def test_any_error_but_a_refusal_falls_back(flavor: str) -> None:
    # A wrong key or a BAiD bug must not stop the team's writes either.
    fake = FakeBaid(error(401, "unauthorized", False), error(500, "internal", True))
    inner = InMemoryStore()
    store, api = wrap(fake, flavor, inner)
    await api.put("renewal")
    assert inner.get(NS, "renewal") is not None
    assert store.stats.unguarded_writes == 1


async def test_an_outage_is_logged_once_then_summarised_each_minute(
    flavor: str, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = [1000.0]
    monkeypatch.setattr(baid.langgraph, "monotonic", lambda: clock[0])
    fake = FakeBaid(*[refuse_to_connect] * 6, CHECKED, NOTED)
    store, api = wrap(fake, flavor)
    with caplog.at_level(logging.WARNING, logger="baid"):
        await api.put("a")  # first failure: logged
        clock[0] += 30
        await api.put("b")  # within the minute: quiet
        clock[0] += 31
        await api.put("c")  # a minute since the first line: summary
        await api.put("d")  # BAiD answers again
    messages = [r.getMessage() for r in caplog.records]
    assert len(messages) == 3, messages
    assert "BAiD unreachable" in messages[0]
    assert "still unreachable" in messages[1] and "2 write(s) unguarded" in messages[1]
    assert "answering again" in messages[2]
    assert store.stats.unguarded_writes == 3


# --- Entity ids ----------------------------------------------------------------------------------


def test_entity_ids_are_readable_and_never_shared() -> None:
    assert entity_id(("memories", "acme"), "renewal") == "memories/acme/renewal"
    assert entity_id(("a/b",), "c") != entity_id(("a", "b"), "c")
    assert entity_id(("a",), "b c") == "a/b%20c"


def test_a_long_entity_id_is_cut_to_fit_and_stays_distinct() -> None:
    one, two = entity_id(("n" * 600,), "1"), entity_id(("n" * 600,), "2")
    assert len(one) <= MAX_ENTITY_ID and len(two) <= MAX_ENTITY_ID
    assert one != two
    assert one == entity_id(("n" * 600,), "1")


async def test_a_custom_entity_id_is_used(flavor: str) -> None:
    fake = FakeBaid(CHECKED, NOTED)
    inner = InMemoryStore()
    client = (
        {"client": fake.sync_client(ONCE)}
        if flavor == "sync"
        else {"async_client": fake.async_client(ONCE)}
    )
    store = BaidStore(inner, "planner", entity_id=lambda ns, key: key, **client)
    await Calls(store, flavor).put("renewal")
    assert calls(fake)[0] == ("check", ["renewal"])


# --- The wrapper itself --------------------------------------------------------------------------


def test_ttl_support_is_the_wrapped_stores() -> None:
    class TtlStore(InMemoryStore):
        supports_ttl = True
        ttl_config = TTLConfig(default_ttl=5)

    inner = TtlStore()
    store = BaidStore(inner, client=FakeBaid().sync_client())
    assert (store.supports_ttl, store.ttl_config) == (inner.supports_ttl, inner.ttl_config)
    assert store.supports_ttl


async def test_a_call_without_its_kind_of_client_is_refused(flavor: str) -> None:
    fake = FakeBaid()
    if flavor == "sync":
        store = BaidStore(InMemoryStore(), async_client=fake.async_client())
        with pytest.raises(RuntimeError, match="no sync client"):
            store.get(NS, "k")
    else:
        store = BaidStore(InMemoryStore(), client=fake.sync_client())
        with pytest.raises(RuntimeError, match="no async client"):
            await store.aget(NS, "k")


async def test_leaving_the_block_ends_the_session(flavor: str) -> None:
    fake = FakeBaid(httpx.Response(204))
    if flavor == "sync":
        with BaidStore(InMemoryStore(), "planner", client=fake.sync_client()) as store:
            pass
    else:
        async with BaidStore(InMemoryStore(), "planner", async_client=fake.async_client()) as store:
            pass
    (request,) = fake.requests
    assert (request.method, request.url.path) == ("DELETE", f"/v1/sessions/{store.session_id}")


async def test_a_failure_to_end_is_logged_not_raised(
    flavor: str, caplog: pytest.LogCaptureFixture
) -> None:
    fake = FakeBaid(refuse_to_connect)
    with caplog.at_level(logging.WARNING, logger="baid"):
        if flavor == "sync":
            with BaidStore(InMemoryStore(), client=fake.sync_client(ONCE)):
                pass
        else:
            async with BaidStore(InMemoryStore(), async_client=fake.async_client(ONCE)):
                pass
    assert any("could not end BAiD session" in r.getMessage() for r in caplog.records)


async def test_without_clients_it_makes_both_from_the_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BAID_URL", "http://baid.test")
    monkeypatch.setenv("BAID_API_KEY", KEY)
    store = BaidStore(InMemoryStore(), "planner")
    assert store._client is not None and store._async_client is not None
    assert store._client._http.timeout.read == WRAPPER_TIMEOUT
    assert store._async_client._http.timeout.read == WRAPPER_TIMEOUT
    await store.aclose()
    assert store._client._http.is_closed and store._async_client._http.is_closed
    assert KEY not in repr(store)
