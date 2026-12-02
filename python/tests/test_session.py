"""Sessions (ADR-015): generated ids, and ending on exit, on error and on cancellation.

Every test runs once per client (the `flavor` fixture): both must pass the same suite (S5).
"""

from __future__ import annotations

import logging
import re

import anyio
import httpx
import pytest

from baid import Retry, StaleWriteError, Unauthorized
from baid.session import MAX_SESSION_ID, new_session_id
from fake_baid import FakeBaid, error, only_async, recalled, refuse_to_connect, remembered

pytestmark = [pytest.mark.anyio, pytest.mark.usefixtures("flavor")]

ENDED = httpx.Response(204)


def deletes(fake: FakeBaid) -> list[str]:
    return [r.url.path for r in fake.requests if r.method == "DELETE"]


# --- Ids -----------------------------------------------------------------------------------------


async def test_a_session_gets_a_readable_generated_id() -> None:
    async with FakeBaid().client() as baid:
        s = baid.session("planner")
    assert re.fullmatch(r"planner-[0-9a-f]{12}", s.id)


async def test_every_session_gets_a_new_id() -> None:
    async with FakeBaid().client() as baid:
        ids = {baid.session("planner").id for _ in range(100)}
    assert len(ids) == 100


async def test_a_session_without_a_name_is_still_generated() -> None:
    async with FakeBaid().client() as baid:
        assert re.fullmatch(r"session-[0-9a-f]{12}", baid.session().id)


async def test_an_explicit_session_id_is_used_as_given() -> None:
    async with FakeBaid().client() as baid:
        assert baid.session("ignored", session_id="run-42").id == "run-42"


def test_the_longest_name_still_fits_the_api_limit() -> None:
    longest = "n" * (MAX_SESSION_ID - 13)
    assert len(new_session_id(longest)) == MAX_SESSION_ID
    with pytest.raises(ValueError, match="at most"):
        new_session_id(longest + "n")


@pytest.mark.parametrize("name", ["", "plan\nner", "tab\there"])
def test_names_that_cannot_make_an_id_are_refused(name: str) -> None:
    with pytest.raises(ValueError):
        new_session_id(name)


# --- Calls ---------------------------------------------------------------------------------------


async def test_calls_go_out_as_the_session() -> None:
    fake = FakeBaid(recalled(), remembered(), ENDED)
    async with fake.client() as baid, baid.session("planner") as planner:
        await planner.recall("When does Acme renew?", entity_ids=["acme"])
        await planner.remember("Acme renews on 1 March 2027.", entities=["acme"])
    recall, remember = fake.bodies()[:2]
    assert recall["session_id"] == remember["session_id"] == planner.id
    assert deletes(fake) == [f"/v1/sessions/{planner.id}"]


async def test_a_refused_write_reaches_the_caller() -> None:
    stale = {"entity": "acme", "seen": 1, "latest": 2, "by": "writer-2"}
    fake = FakeBaid(error(409, "stale_write", False, stale_writes=[stale]), ENDED)
    async with fake.client() as baid:
        with pytest.raises(StaleWriteError) as caught:
            async with baid.session("planner") as planner:
                await planner.remember("t", entities=["acme"])
    assert caught.value.entities == ["acme"]
    assert len(deletes(fake)) == 1


# --- Ending --------------------------------------------------------------------------------------


async def test_leaving_the_block_ends_the_session() -> None:
    fake = FakeBaid(ENDED)
    async with fake.client() as baid, baid.session("planner") as planner:
        pass
    assert planner.ended
    assert deletes(fake) == [f"/v1/sessions/{planner.id}"]


async def test_an_error_in_the_block_still_ends_the_session_and_is_raised() -> None:
    fake = FakeBaid(ENDED)
    async with fake.client() as baid:
        with pytest.raises(KeyError, match="from the agent"):
            async with baid.session("planner") as planner:
                raise KeyError("from the agent")
    assert planner.ended
    assert len(deletes(fake)) == 1


async def test_a_failure_to_end_is_logged_not_raised(caplog: pytest.LogCaptureFixture) -> None:
    fake = FakeBaid(error(401, "unauthorized", False))
    async with fake.client() as baid:
        with caplog.at_level(logging.WARNING, logger="baid"):
            async with baid.session("planner") as planner:
                pass
    assert not planner.ended
    assert any("could not end BAiD session" in r.getMessage() for r in caplog.records)


async def test_a_failure_to_end_never_replaces_the_blocks_error() -> None:
    fake = FakeBaid(refuse_to_connect)
    async with fake.client(Retry(attempts=1)) as baid:
        with pytest.raises(KeyError, match="from the agent"):
            async with baid.session("planner"):
                raise KeyError("from the agent")


@only_async  # a sync block cannot be cancelled
async def test_a_cancelled_block_still_ends_the_session() -> None:
    fake = FakeBaid(ENDED)
    async with fake.client() as baid:
        with anyio.CancelScope() as scope:
            async with baid.session("planner") as planner:
                scope.cancel()
                await anyio.sleep(1)  # cancelled here
    assert scope.cancelled_caught
    assert planner.ended
    assert len(deletes(fake)) == 1


async def test_ending_twice_tells_baid_once() -> None:
    fake = FakeBaid(ENDED)
    async with fake.client() as baid:
        planner = baid.session("planner")
        await planner.end()
        await planner.end()
    assert len(deletes(fake)) == 1


async def test_an_explicit_end_raises_and_can_be_repeated() -> None:
    fake = FakeBaid(error(401, "unauthorized", False), ENDED)
    async with fake.client() as baid:
        planner = baid.session("planner")
        with pytest.raises(Unauthorized):
            await planner.end()
        assert not planner.ended
        await planner.end()
    assert planner.ended


async def test_an_ended_session_refuses_further_calls() -> None:
    fake = FakeBaid(ENDED)
    async with fake.client() as baid:
        async with baid.session("planner") as planner:
            pass
        with pytest.raises(RuntimeError, match="has ended"):
            await planner.recall("q")
        with pytest.raises(RuntimeError, match="has ended"):
            await planner.remember("t")
    assert len(fake.requests) == 1


async def test_repr_shows_the_id_and_state(flavor: str) -> None:
    kind = {"async": "AsyncSession", "sync": "Session"}[flavor]
    fake = FakeBaid(ENDED)
    async with fake.client() as baid:
        planner = baid.session("planner", session_id="p-1")
        assert repr(planner) == f"{kind}(id='p-1')"
        await planner.end()
        assert repr(planner) == f"{kind}(id='p-1', ended)"
