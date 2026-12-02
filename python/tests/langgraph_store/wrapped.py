"""The `InMemoryStore` LangGraph's vendored store tests construct here: LangGraph's own
in-memory store wrapped in `BaidStore`, reporting to a fake BAiD that accepts every ledger
call. So every behaviour those tests check is checked through the wrapper."""

from __future__ import annotations

import json
from collections import Counter
from typing import Any

import httpx
from langgraph.store.memory import InMemoryStore as LangGraphInMemoryStore

from baid import AsyncClient, Client
from baid.langgraph import BaidStore

LEDGER_CALLS: Counter[str] = Counter()
"""Ledger calls the fake BAiD answered, by kind, over the whole run."""


def answer(request: httpx.Request) -> httpx.Response:
    kind = request.url.path.removeprefix("/v1/ledger/")
    assert kind in ("reads", "check", "writes"), f"unexpected call {request.url.path}"
    body = json.loads(request.content)
    assert body["session_id"] and body["entities"], body
    LEDGER_CALLS[kind] += 1
    return httpx.Response(200, json={}) if kind == "check" else httpx.Response(204)


async def answer_async(request: httpx.Request) -> httpx.Response:
    return answer(request)


class InMemoryStore(BaidStore):
    """`langgraph.store.memory.InMemoryStore(**kwargs)`, wrapped."""

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(
            LangGraphInMemoryStore(**kwargs),
            "conformance",
            client=Client("http://baid.test", "key", transport=httpx.MockTransport(answer)),
            async_client=AsyncClient(
                "http://baid.test", "key", transport=httpx.MockTransport(answer_async)
            ),
        )
