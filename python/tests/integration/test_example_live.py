"""examples/langgraph_team.py against a real BAiD in protect mode."""

from __future__ import annotations

import re

import pytest

from real_baid import Tenant

pytest.importorskip("langgraph.graph")

from test_examples import FAST, load_example


@pytest.mark.anyio
async def test_the_example_runs_and_protect_refuses(
    protect: Tenant, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("BAID_URL", protect.server.url)
    monkeypatch.setenv("BAID_API_KEY", protect.key)
    example = load_example()
    await example.run(example.Settings(**FAST))
    out = capsys.readouterr().out
    assert re.search(r"^  writes applied +30$", out, re.MULTILINE), out
    refused = re.search(r"^  BAiD refused +(\d+) ", out, re.MULTILINE)
    assert refused and int(refused.group(1)) > 0, out
    assert "unguarded" not in out, out
