"""The README's quick start (examples/quickstart.py) against a real BAiD, run as a user runs
it: a separate Python process configured from the environment."""

from __future__ import annotations

import os
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest

from real_baid import PROTECT_KEY, SHADOW_KEY, BaidServer, binary

QUICKSTART = Path(__file__).parents[2] / "examples" / "quickstart.py"


@pytest.fixture(scope="module")
def fresh_server(tmp_path_factory: pytest.TempPathFactory) -> Iterator[BaidServer]:
    # Its own server: the quick start uses the entity `acme`, and the README shows what it
    # prints on a fresh one.
    server = BaidServer(binary(), tmp_path_factory.mktemp("quickstart"))
    server.start()
    try:
        yield server
    finally:
        server.stop()


def run_quickstart(server: BaidServer, key: str) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, "BAID_URL": server.url, "BAID_API_KEY": key}
    return subprocess.run(
        [sys.executable, str(QUICKSTART)],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


def test_protect_refuses_the_writer_as_the_readme_shows(fresh_server: BaidServer) -> None:
    done = run_quickstart(fresh_server, PROTECT_KEY)
    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == [
        "refused: ['acme'] changed since the writer read them",
        "the writer reads again: ['Acme renews on 1 March.']",
    ], done.stdout + done.stderr


def test_shadow_writes_and_reports(fresh_server: BaidServer) -> None:
    done = run_quickstart(fresh_server, SHADOW_KEY)
    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == ["written, but stale: ['acme']"], done.stdout + done.stderr
