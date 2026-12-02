"""LangGraph's own store tests, run against `BaidStore` (plan I1: "LangGraph's store tests
pass on the wrapper"). `test_store.py` and `embed_test_utils.py` are vendored from the
LangGraph release named in their headers, and run only when that release is installed (the
dev group pins it): other releases may test other behaviour. `test_store_reported.py` runs
after them and checks the wrapper really talked to BAiD."""

from __future__ import annotations

import inspect
from importlib.metadata import version
from pathlib import Path

import pytest

VENDORED_FROM = "4.3.2"
"""The langgraph-checkpoint release the vendored tests come from."""

HERE = Path(__file__).parent

collect_ignore = (
    []
    if version("langgraph-checkpoint") == VENDORED_FROM
    else ["test_store.py", "test_store_reported.py"]
)


@pytest.hookimpl(tryfirst=True)
def pytest_pycollect_makeitem(collector: pytest.Collector, name: str, obj: object) -> None:
    # LangGraph runs these with pytest-asyncio's auto mode; this suite uses anyio's plugin.
    # Marked before collection, so parametrized tests get the anyio backend too.
    if Path(collector.path).parent == HERE and inspect.iscoroutinefunction(obj):
        pytest.mark.anyio(obj)
