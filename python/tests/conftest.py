import pytest


@pytest.fixture
def anyio_backend() -> str:
    # anyio's pytest plugin (installed with httpx) runs `@pytest.mark.anyio` tests.
    return "asyncio"
