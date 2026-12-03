"""Five LangGraph agents share one store and keep updating the same few tasks. BAiD shows
the updates they lose to each other, or stops them.

Each agent is its own compiled graph, read -> think -> write, looping until it has made its
updates. An update appends one line to a task's notes: the agent reads the task, thinks
for a moment, then writes the notes back with its line added. When two agents read the same
version and both write, the second write drops the first agent's line: a lost update.

All agents share one `InMemoryStore`; each wraps it in its own `BaidStore`, which is one
BAiD session. In shadow mode BAiD reports each write made on an outdated view and lets it
through; in protect mode it refuses it and the agent reads the task again and retries.

    python examples/langgraph_team.py                 # BAID_URL and BAID_API_KEY set
    python examples/langgraph_team.py --without-baid  # the same run, nobody watching

See examples/README.md for starting a local BAiD with a shadow and a protect tenant.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import random
import secrets
import sys
import time
from collections.abc import Sequence
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from typing import Any, TypedDict

from langgraph.graph import END, START, StateGraph
from langgraph.store.base import BaseStore
from langgraph.store.memory import InMemoryStore

from baid import StaleWriteError
from baid.langgraph import BaidStore

AGENTS = ("planner", "researcher", "coder", "reviewer", "writer")
SHOWN = 3
"""Stale writes printed as they happen; the rest are only counted."""


@dataclass
class Settings:
    agents: int = 5
    rounds: int = 20
    tasks: int = 3
    think_ms: int = 400
    tries: int = 10
    seed: int = 7
    baid: bool = True


@dataclass
class Tally:
    """What the agents did, counted by the example itself (not by BAiD)."""

    applied: int = 0
    refused: int = 0
    gave_up: int = 0
    shown: list[str] = field(default_factory=list)

    def show(self, line: str) -> None:
        if len(self.shown) < SHOWN:
            print(f"  {line}")
        self.shown.append(line)


class Update(TypedDict):
    round: int  # updates made so far
    task: str  # the task being updated
    notes: list[str]  # its notes, as read
    tries: int  # refused tries of this update


def agent(
    name: str, store: BaseStore, namespace: tuple[str, ...], s: Settings, tally: Tally
) -> Any:
    """One agent's graph, compiled with its own store. LangGraph hands each node that store
    (the `store` parameter), as it would in any graph."""
    rng = random.Random(f"{s.seed}/{name}")
    task_ids = [f"task-{i + 1}" for i in range(s.tasks)]

    async def read(state: Update, *, store: BaseStore) -> dict[str, Any]:
        task = state["task"] if state["tries"] else rng.choice(task_ids)
        item = await store.aget(namespace, task)
        return {"task": task, "notes": item.value["notes"] if item else []}

    async def think(state: Update) -> dict[str, Any]:
        await asyncio.sleep(rng.random() * s.think_ms / 1000)
        return {}

    async def write(state: Update, *, store: BaseStore) -> dict[str, Any]:
        notes = [*state["notes"], f"{name} #{state['round'] + 1}"]
        try:
            await store.aput(namespace, state["task"], {"notes": notes})
        except StaleWriteError as e:
            tally.refused += 1
            for w in e.stale_writes:
                tally.show(
                    f"refused {name}'s write to {state['task']}: {session_name(w.by)} "
                    f"changed it after {name} read it"
                )
            if state["tries"] + 1 < s.tries:
                return {"tries": state["tries"] + 1}
            tally.gave_up += 1
        else:
            tally.applied += 1
        return {"round": state["round"] + 1, "tries": 0}

    def next_step(state: Update) -> str:
        return "read" if state["round"] < s.rounds else END

    graph = StateGraph(Update)
    graph.add_node("read", read)
    graph.add_node("think", think)
    graph.add_node("write", write)
    graph.add_edge(START, "read")
    graph.add_edge("read", "think")
    graph.add_edge("think", "write")
    graph.add_conditional_edges("write", next_step, ["read", END])
    return graph.compile(store=store)


def session_name(session_id: str) -> str:
    """`planner` for `planner-0123456789ab`: the name the session was made with."""
    return session_id.rsplit("-", 1)[0]


class FirstFew(logging.Filter):
    """Lets the SDK's first few shadow-mode warnings through, then counts the rest."""

    def __init__(self) -> None:
        super().__init__()
        self.seen = 0

    def filter(self, record: logging.LogRecord) -> bool:
        self.seen += 1
        return self.seen <= SHOWN


async def run(s: Settings) -> int:
    shared = InMemoryStore()
    namespace = ("example", secrets.token_hex(3), "tasks")
    names = [f"{AGENTS[i % 5]}{i // 5 or ''}" for i in range(s.agents)]
    tally = Tally()
    first_few = FirstFew()
    baid_log = logging.getLogger("baid")

    print(
        f"{s.agents} LangGraph agents, {s.rounds} updates each, on {s.tasks} shared tasks"
        f" ({'each agent its own BaidStore' if s.baid else 'no BAiD'})"
    )
    start = time.perf_counter()
    baid_log.addFilter(first_few)
    # Leaving the stack ends each agent's BAiD session.
    async with AsyncExitStack() as stack:
        stores: list[BaseStore] = [
            await stack.enter_async_context(BaidStore(shared, name)) if s.baid else shared
            for name in names
        ]
        graphs = [agent(n, st, namespace, s, tally) for n, st in zip(names, stores, strict=True)]
        start_state: Update = {"round": 0, "task": "", "notes": [], "tries": 0}
        limit = {"recursion_limit": 3 * s.rounds * s.tries + 10}
        try:
            await asyncio.gather(*(g.ainvoke(start_state, limit) for g in graphs))
        finally:
            baid_log.removeFilter(first_few)
    took = time.perf_counter() - start

    kept = 0
    for item in await shared.asearch(namespace, limit=s.tasks):
        kept += len(item.value["notes"])
    lost = tally.applied - kept
    reported = sum(st.stats.stale_writes for st in stores if isinstance(st, BaidStore))
    unguarded = sum(st.stats.unguarded_writes for st in stores if isinstance(st, BaidStore))

    print()
    print(f"  writes applied     {tally.applied:5}")
    print(f"  updates lost       {lost:5}   overwritten by an agent that had not seen them")
    if not s.baid:
        print("  nobody noticed")
    else:
        print(f"  BAiD reported      {reported:5}   stale writes that went ahead (shadow)")
        print(f"  BAiD refused       {tally.refused:5}   stale writes stopped (protect)")
        if tally.gave_up:
            print(f"  gave up            {tally.gave_up:5}   updates refused {s.tries} times")
        if unguarded:
            print(f"  unguarded          {unguarded:5}   writes made while BAiD was unreachable")
        if first_few.seen > SHOWN:
            print(f"  ({first_few.seen - SHOWN} more BAiD warnings not shown)")
    print(f"  took {took:.1f} s")
    return lost


def parse(argv: Sequence[str] | None = None) -> Settings:
    d = Settings()
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0] if __doc__ else None)
    p.add_argument("--agents", type=int, default=d.agents, help="agents (%(default)s)")
    p.add_argument("--rounds", type=int, default=d.rounds, help="updates per agent")
    p.add_argument("--tasks", type=int, default=d.tasks, help="shared tasks (%(default)s)")
    p.add_argument("--think-ms", type=int, default=d.think_ms, help="longest think (ms)")
    p.add_argument("--tries", type=int, default=d.tries, help="tries per refused update")
    p.add_argument("--seed", type=int, default=d.seed)
    p.add_argument("--without-baid", action="store_true", help="plain store, no BAiD")
    a = p.parse_args(argv)
    return Settings(a.agents, a.rounds, a.tasks, a.think_ms, a.tries, a.seed, not a.without_baid)


def main(argv: Sequence[str] | None = None) -> None:
    logging.basicConfig(format="  %(levelname)s %(name)s: %(message)s", stream=sys.stdout)
    asyncio.run(run(parse(argv)))


if __name__ == "__main__":
    main(sys.argv[1:])
