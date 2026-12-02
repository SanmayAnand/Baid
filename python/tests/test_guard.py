"""`remember_or_rebuild` (ADR-015): a refused write is rebuilt by the caller, never resent.

Every test runs once per client (the `flavor` fixture), like the client and session suites.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

import httpx
import pytest

from baid import Fact, StaleWriteError, Unauthorized
from fake_baid import FakeBaid, error, recalled, remembered

pytestmark = [pytest.mark.anyio, pytest.mark.usefixtures("flavor")]

ENDED = httpx.Response(204)
FIRST = Fact("Acme renews on 1 March 2027.", entities=["acme"])


def refused(*entities: str) -> httpx.Response:
    stale = [{"entity": e, "seen": 1, "latest": 2, "by": "writer-2"} for e in entities]
    return error(409, "stale_write", False, stale_writes=stale)


def remembers(fake: FakeBaid) -> list[dict[str, Any]]:
    return [r for r in fake.bodies() if "text" in r]


class Rebuilder:
    """A `rebuild` that numbers each new fact, and keeps the refusals it was given."""

    def __init__(self) -> None:
        self.refusals: list[StaleWriteError] = []

    async def __call__(self, refusal: StaleWriteError) -> Fact:
        self.refusals.append(refusal)
        return Fact(f"rebuilt {len(self.refusals)}", entities=["acme"])


# --- Rebuilding ----------------------------------------------------------------------------------


async def test_a_refused_write_is_rebuilt_from_a_recall_and_written() -> None:
    fake = FakeBaid(refused("acme"), recalled(), remembered(), ENDED)
    refusals: list[StaleWriteError] = []
    async with fake.client() as baid, baid.session("planner") as planner:

        async def rebuild(refusal: StaleWriteError) -> Fact:
            refusals.append(refusal)
            await planner.recall("When does Acme renew?", entity_ids=refusal.entities)
            return Fact("Acme renews on 1 April 2027.", entities=["acme"])

        result = await planner.remember_or_rebuild(FIRST, rebuild)
    assert result.id == "f1"
    assert [r.entities for r in refusals] == [["acme"]]
    first, recall, second = fake.bodies()
    assert first["text"] == FIRST.text
    assert recall["entity_ids"] == ["acme"]
    assert second["text"] == "Acme renews on 1 April 2027."
    assert first["session_id"] == recall["session_id"] == second["session_id"] == planner.id
    assert first["idempotency_key"] != second["idempotency_key"]


async def test_it_gives_up_after_the_last_attempt_with_the_last_refusal() -> None:
    fake = FakeBaid(refused("a"), refused("b"), refused("c"), ENDED)
    rebuild = Rebuilder()
    async with fake.client() as baid, baid.session("planner") as planner:
        with pytest.raises(StaleWriteError) as caught:
            await planner.remember_or_rebuild(FIRST, rebuild)
    assert caught.value.entities == ["c"]
    assert [r.entities for r in rebuild.refusals] == [["a"], ["b"]]
    assert [b["text"] for b in remembers(fake)] == [FIRST.text, "rebuilt 1", "rebuilt 2"]


@pytest.mark.parametrize("attempts", [1, 2, 5])
async def test_attempts_counts_every_write(attempts: int) -> None:
    fake = FakeBaid(*[refused("acme") for _ in range(attempts)], ENDED)
    rebuild = Rebuilder()
    async with fake.client() as baid, baid.session("planner") as planner:
        with pytest.raises(StaleWriteError):
            await planner.remember_or_rebuild(FIRST, rebuild, attempts=attempts)
    assert len(remembers(fake)) == attempts
    assert len(rebuild.refusals) == attempts - 1


async def test_a_write_that_is_not_refused_is_written_once() -> None:
    stale = {"entity": "acme", "seen": 1, "latest": 2, "by": "writer-2"}
    fake = FakeBaid(remembered(stale_writes=[stale]), ENDED)  # shadow mode: reported only
    rebuild = Rebuilder()
    async with fake.client() as baid, baid.session("planner") as planner:
        result = await planner.remember_or_rebuild(FIRST, rebuild)
    assert [s.entity for s in result.stale_writes] == ["acme"]
    assert rebuild.refusals == []


async def test_every_part_of_the_fact_is_sent() -> None:
    fact = Fact(
        "Acme renews on 1 March 2027.",
        entities=["acme"],
        labels=["contract"],
        as_of=datetime(2026, 11, 17, 10, tzinfo=timezone.utc),
        based_on=["acme-contract"],
    )
    fake = FakeBaid(remembered(), ENDED)
    async with fake.client() as baid, baid.session("planner") as planner:
        await planner.remember_or_rebuild(fact, Rebuilder())
    (body,) = fake.bodies()
    assert {k: v for k, v in body.items() if k not in ("session_id", "idempotency_key")} == {
        "text": "Acme renews on 1 March 2027.",
        "entities": ["acme"],
        "labels": ["contract"],
        "as_of": "2026-11-17T10:00:00Z",
        "based_on": ["acme-contract"],
    }


async def test_each_rebuild_is_logged(caplog: pytest.LogCaptureFixture) -> None:
    fake = FakeBaid(refused("acme", "globex"), remembered(), ENDED)
    async with fake.client() as baid, baid.session("planner") as planner:
        with caplog.at_level(logging.INFO, logger="baid"):
            await planner.remember_or_rebuild(FIRST, Rebuilder())
    (record,) = caplog.records
    assert "acme, globex" in record.getMessage()
    assert "attempt 1 of 3" in record.getMessage()


# --- Never resent unchanged, and nothing else retried ------------------------------------------


async def test_a_fact_rebuilt_unchanged_is_never_sent() -> None:
    fake = FakeBaid(refused("acme"), ENDED)

    async def same(refusal: StaleWriteError) -> Fact:
        return Fact(FIRST.text, entities=("acme",))  # equal to FIRST, though built from a tuple

    async with fake.client() as baid, baid.session("planner") as planner:
        with pytest.raises(ValueError, match="unchanged") as caught:
            await planner.remember_or_rebuild(FIRST, same)
    assert isinstance(caught.value.__cause__, StaleWriteError)
    assert len(remembers(fake)) == 1


async def test_rebuild_must_return_a_fact() -> None:
    fake = FakeBaid(refused("acme"), ENDED)

    async def text_only(refusal: StaleWriteError) -> Fact:
        return "Acme renews on 1 April 2027."  # type: ignore[return-value]

    async with fake.client() as baid, baid.session("planner") as planner:
        with pytest.raises(TypeError, match="must return a Fact, not str"):
            await planner.remember_or_rebuild(FIRST, text_only)
    assert len(remembers(fake)) == 1


async def test_other_errors_are_raised_without_a_rebuild() -> None:
    fake = FakeBaid(error(401, "unauthorized", False), ENDED)
    rebuild = Rebuilder()
    async with fake.client() as baid, baid.session("planner") as planner:
        with pytest.raises(Unauthorized):
            await planner.remember_or_rebuild(FIRST, rebuild)
    assert rebuild.refusals == []


async def test_an_error_in_rebuild_is_raised() -> None:
    fake = FakeBaid(refused("acme"), ENDED)

    async def broken(refusal: StaleWriteError) -> Fact:
        raise KeyError("from the agent")

    async with fake.client() as baid, baid.session("planner") as planner:
        with pytest.raises(KeyError, match="from the agent"):
            await planner.remember_or_rebuild(FIRST, broken)
    assert len(remembers(fake)) == 1


async def test_attempts_below_one_are_refused_before_writing() -> None:
    fake = FakeBaid(ENDED)
    async with fake.client() as baid, baid.session("planner") as planner:
        with pytest.raises(ValueError, match="at least 1"):
            await planner.remember_or_rebuild(FIRST, Rebuilder(), attempts=0)
    assert remembers(fake) == []


# --- Fact ----------------------------------------------------------------------------------------


def test_facts_with_the_same_contents_are_equal_and_hash_alike() -> None:
    from_lists = Fact("t", entities=["a", "b"], based_on=["c"])
    from_tuples = Fact("t", entities=("a", "b"), based_on=("c",))
    assert from_lists == from_tuples
    assert len({from_lists, from_tuples}) == 1
    assert Fact("t", entities=["a"]) != Fact("t", entities=["b"])


def test_a_fact_refuses_a_string_where_ids_belong() -> None:
    with pytest.raises(TypeError, match="'acme'"):
        Fact("t", entities="acme")
