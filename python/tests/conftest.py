import pytest

from fake_baid import FakeBaid


@pytest.fixture
def anyio_backend() -> str:
    # anyio's pytest plugin (installed with httpx) runs `@pytest.mark.anyio` tests.
    return "asyncio"


@pytest.fixture(params=["async", "sync"])
def flavor(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> str:
    """Run a test once against `AsyncClient` and once against the sync `Client` (S5):
    `FakeBaid.client()` hands out the one for this run."""
    flavor = str(request.param)
    monkeypatch.setattr(FakeBaid, "flavor", flavor)
    return flavor
