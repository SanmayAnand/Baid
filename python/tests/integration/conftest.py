"""Integration tests: the SDK against a real `baid` server (plan task S7).

They run only when `BAID_BIN` names a `baid` binary, and are skipped otherwise:

    cargo build -p server                         # from the repository root
    BAID_BIN=../target/debug/baid pytest tests/integration

Tests share one server (`real_baid.BaidServer`) and keep apart by using their own entity ids
(`real_baid.entity()`), since BAiD's ledger is per tenant.
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from real_baid import PROTECT_KEY, SHADOW_KEY, SHORT_TTL_KEY, BaidServer, Tenant, binary


@pytest.fixture(scope="session")
def baid_server(tmp_path_factory: pytest.TempPathFactory) -> Iterator[BaidServer]:
    server = BaidServer(binary(), tmp_path_factory.mktemp("baid"))
    server.start()
    try:
        yield server
    finally:
        server.stop()


@pytest.fixture
def shadow(baid_server: BaidServer) -> Tenant:
    return Tenant("shadow", SHADOW_KEY, baid_server)


@pytest.fixture
def protect(baid_server: BaidServer) -> Tenant:
    return Tenant("protect", PROTECT_KEY, baid_server)


@pytest.fixture
def short_ttl(baid_server: BaidServer) -> Tenant:
    """Protect mode, with reservations that expire after `real_baid.SHORT_TTL`."""
    return Tenant("protect", SHORT_TTL_KEY, baid_server)
