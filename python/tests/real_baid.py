"""A real `baid` server for the integration tests (tests/integration/, plan task S7).

The server runs on the in-process memory backend, on free loopback ports, with three tenants:
one in shadow mode, one in protect mode, and one in protect mode whose reservations expire
after a second (ADR-017).
"""

from __future__ import annotations

import os
import socket
import subprocess
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

import httpx
import pytest

from baid import AsyncClient, Client

SHADOW_KEY = "sk-integration-shadow"
PROTECT_KEY = "sk-integration-protect"
SHORT_TTL_KEY = "sk-integration-short-ttl"
SHORT_TTL = 1.0
"""Seconds: the `reservation_ttl` of the third tenant, for tests that wait for an expiry."""
START_TIMEOUT = 30.0

CONFIG = """\
[server]
listen = "127.0.0.1:{port}"
admin_listen = "127.0.0.1:{admin_port}"

[[tenants]]
id = "shadow"
api_key_env = "BAID_TEST_KEY_SHADOW"
adapter = "memory"
adapter_url = "memory://"
guard = "shadow"

[[tenants]]
id = "protect"
api_key_env = "BAID_TEST_KEY_PROTECT"
adapter = "memory"
adapter_url = "memory://"
guard = "protect"

[[tenants]]
id = "short-ttl"
api_key_env = "BAID_TEST_KEY_SHORT_TTL"
adapter = "memory"
adapter_url = "memory://"
guard = "protect"
reservation_ttl = "1s"
"""


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port: int = s.getsockname()[1]
        return port


class BaidServer:
    """A `baid` process. `stop()` and `start()` again keep the same ports, so clients made
    before a stop reach the restarted server (whose memory backend and ledger start empty)."""

    def __init__(self, binary: Path, workdir: Path) -> None:
        self.binary = binary
        self.port, self.admin_port = free_port(), free_port()
        self.url = f"http://127.0.0.1:{self.port}"
        self.config = workdir / "baid.toml"
        self.config.write_text(CONFIG.format(port=self.port, admin_port=self.admin_port))
        self.log = workdir / "baid.log"
        self._process: subprocess.Popen[bytes] | None = None

    def start(self) -> None:
        assert self._process is None, "already running"
        env = {
            **os.environ,
            "BAID_TEST_KEY_SHADOW": SHADOW_KEY,
            "BAID_TEST_KEY_PROTECT": PROTECT_KEY,
            "BAID_TEST_KEY_SHORT_TTL": SHORT_TTL_KEY,
        }
        with self.log.open("ab") as log:
            self._process = subprocess.Popen(
                [str(self.binary), "--config", str(self.config)],
                stdout=log,
                stderr=subprocess.STDOUT,
                env=env,
            )
        deadline = time.monotonic() + START_TIMEOUT
        while time.monotonic() < deadline:
            if self._process.poll() is not None:
                raise RuntimeError(f"baid exited with {self._process.returncode}:\n{self.tail()}")
            try:
                if httpx.get(f"{self.url}/healthz", timeout=1).status_code == 200:
                    return
            except httpx.TransportError:
                pass
            time.sleep(0.1)
        self.stop()
        raise RuntimeError(f"baid did not answer within {START_TIMEOUT} s:\n{self.tail()}")

    def stop(self) -> None:
        if self._process is None:
            return
        self._process.terminate()
        try:
            self._process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self._process.kill()
            self._process.wait()
        self._process = None

    def tail(self, lines: int = 40) -> str:
        if not self.log.exists():
            return "(no log)"
        return "\n".join(self.log.read_text(errors="replace").splitlines()[-lines:])

    def async_client(self, key: str) -> AsyncClient:
        return AsyncClient(self.url, key)

    def client(self, key: str) -> Client:
        return Client(self.url, key)


@dataclass(frozen=True)
class Tenant:
    """One tenant of the test server: which guard mode it runs, and how to reach it."""

    guard: str
    key: str
    server: BaidServer

    def async_client(self) -> AsyncClient:
        return self.server.async_client(self.key)

    def client(self) -> Client:
        return self.server.client(self.key)


def binary() -> Path:
    value = os.environ.get("BAID_BIN")
    if not value:
        pytest.skip("set BAID_BIN to a baid binary to run the integration tests")
    path = Path(value)
    for candidate in (path, path.with_suffix(".exe")):
        if candidate.is_file():
            return candidate
    # Set but wrong: fail, so a CI job meant to run these never skips them by accident.
    raise FileNotFoundError(f"BAID_BIN={value} is not a file")


def entity(name: str) -> str:
    """An entity id no other test uses."""
    return f"{name}-{uuid.uuid4().hex[:8]}"
