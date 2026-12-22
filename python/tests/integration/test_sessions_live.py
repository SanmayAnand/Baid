"""Sessions against a real BAiD: a stale write is refused in protect mode (409
`stale_write`) and reported in shadow mode (`stale_writes`), end to end."""

from __future__ import annotations

import pytest

from baid import Fact, StaleWriteError, Unauthorized
from baid.models import RememberResponse
from fake_baid import SyncAsAsync
from real_baid import Tenant, entity

pytestmark = pytest.mark.anyio


async def test_each_key_reaches_its_tenant(shadow: Tenant, protect: Tenant) -> None:
    async with shadow.async_client() as a:
        assert (await a.whoami()).tenant == "shadow"
    with protect.client() as b:
        assert b.whoami().tenant == "protect"


@pytest.mark.parametrize("sync", [False, True], ids=["async", "sync"])
@pytest.mark.parametrize("name", [".", "..", "%2E", "%2E%2E"])
async def test_exact_history_and_session_id(protect: Tenant, sync: bool, name: str) -> None:
    # Use the same literal ID in JSON bodies and in both path-based operations.
    async with SyncAsAsync(protect.client()) if sync else protect.async_client() as client:
        await client.record_reads(name, [name])
        saved = await client.remember("peer", "A revision", entities=[name])
        history = await client.why(name, limit=1)
        assert history.entity == name
        [latest] = history.writes
        assert latest.node == saved.id
        assert (await client.write(latest.seq)) == latest

        # Verify the actual view was cleared, not just a successful DELETE.
        with pytest.raises(StaleWriteError):
            await client.check_write(name, [name])
        await client.end_session(name)
        assert (await client.check_write(name, [name])).unchecked == [name]


async def test_a_wrong_key_is_unauthorized(shadow: Tenant) -> None:
    async with shadow.server.async_client("sk-integration-wrong") as baid:
        with pytest.raises(Unauthorized):
            await baid.whoami()


async def test_protect_refuses_a_stale_write_until_it_is_read_again(protect: Tenant) -> None:
    acme = entity("acme")
    async with (
        protect.async_client() as baid,
        baid.session("planner") as planner,
        baid.session("writer") as writer,
    ):
        await planner.recall("Acme", entity_ids=[acme])
        await writer.recall("Acme", entity_ids=[acme])
        await planner.remember("Acme renews in March.", entities=[acme])

        with pytest.raises(StaleWriteError) as refused:
            await writer.remember("Acme renews in May.", entities=[acme])
        assert refused.value.status == 409
        assert refused.value.code == "stale_write"
        assert not refused.value.retryable
        [stale] = refused.value.stale_writes
        assert (stale.entity, stale.by) == (acme, planner.id)
        assert stale.latest > stale.seen

        # Nothing was written: only the planner's fact is there.
        found = await writer.recall("Acme", entity_ids=[acme])
        assert [i.text for i in found.items] == ["Acme renews in March."]

        # That recall brought the writer up to date, so the write goes through now.
        written = await writer.remember("Acme renews in March, not May.", entities=[acme])
        assert not written.stale_writes


async def test_shadow_reports_a_stale_write_and_makes_it(shadow: Tenant) -> None:
    acme = entity("acme")
    async with (
        shadow.async_client() as baid,
        baid.session("planner") as planner,
        baid.session("writer") as writer,
    ):
        await planner.recall("Acme", entity_ids=[acme])
        await writer.recall("Acme", entity_ids=[acme])
        await planner.remember("Acme renews in March.", entities=[acme])

        written = await writer.remember("Acme renews in May.", entities=[acme])
        [stale] = written.stale_writes
        assert (stale.entity, stale.by) == (acme, planner.id)

        found = await planner.recall("Acme", entity_ids=[acme])
        assert sorted(i.text for i in found.items) == [
            "Acme renews in March.",
            "Acme renews in May.",
        ]


async def test_protect_refuses_a_write_based_on_a_changed_entity(protect: Tenant) -> None:
    contract, renewal = entity("contract"), entity("renewal")
    async with (
        protect.async_client() as baid,
        baid.session("planner") as planner,
        baid.session("writer") as writer,
    ):
        await writer.recall("contract", entity_ids=[contract])
        await planner.recall("contract", entity_ids=[contract])
        await planner.remember("The contract was extended.", entities=[contract])

        with pytest.raises(StaleWriteError) as refused:
            await writer.remember("Renew in May.", entities=[renewal], based_on=[contract])
        assert [s.entity for s in refused.value.stale_reads] == [contract]


async def test_remember_or_rebuild_writes_the_rebuilt_fact(protect: Tenant) -> None:
    acme = entity("acme")
    rebuilt: list[StaleWriteError] = []
    async with (
        protect.async_client() as baid,
        baid.session("planner") as planner,
        baid.session("writer") as writer,
    ):
        await planner.recall("Acme", entity_ids=[acme])
        await writer.recall("Acme", entity_ids=[acme])
        await planner.remember("Acme renews in March.", entities=[acme])

        async def rebuild(error: StaleWriteError) -> Fact:
            rebuilt.append(error)
            found = await writer.recall("Acme", entity_ids=[acme])
            return Fact(f"{found.items[0].text} Confirmed.", entities=[acme])

        written: RememberResponse = await writer.remember_or_rebuild(
            Fact("Acme renews in May.", entities=[acme]), rebuild
        )
    assert len(rebuilt) == 1
    assert written.entities == [acme]


def test_the_sync_client_gets_the_same_refusal(protect: Tenant) -> None:
    acme = entity("acme")
    with (
        protect.client() as baid,
        baid.session("planner") as planner,
        baid.session("writer") as writer,
    ):
        planner.recall("Acme", entity_ids=[acme])
        writer.recall("Acme", entity_ids=[acme])
        planner.remember("Acme renews in March.", entities=[acme])
        with pytest.raises(StaleWriteError) as refused:
            writer.remember("Acme renews in May.", entities=[acme])
        assert refused.value.stale_writes[0].by == planner.id
