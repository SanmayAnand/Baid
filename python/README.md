# baid-sdk

The Python SDK for [BAiD](https://github.com/froth-labs/BAiD): fast, safe shared memory for teams of AI
agents. BAiD records what each agent read, and catches the write that would undo a
teammate's: a lost update. In shadow mode it reports the write, in protect mode it refuses it.

- An async client and a sync client with the same methods, results, errors and retries.
- One session per agent, typed errors, and `StaleWriteError` naming the entities that changed.
- A LangGraph store wrapper (`baid[langgraph]`) that keeps the team's own store and checks
  each write with BAiD first.

Status: alpha. The API may change before 1.0; see the
[changelog](https://github.com/froth-labs/BAiD/blob/main/python/CHANGELOG.md).

## Install

```sh
pip install baid-sdk                # Python 3.10 or later
pip install "baid-sdk[langgraph]"   # with the LangGraph store wrapper
```

The package is `baid-sdk` on PyPI; in code it is `import baid`.

## Quick start

You need a BAiD server. Run one locally, from the root folder of a checkout of
[the repository](https://github.com/froth-labs/BAiD) (needs Rust), with two tenants on the
in-process memory backend, one per mode ([`baid.toml`](https://github.com/froth-labs/BAiD/blob/main/python/examples/baid.toml)):

```sh
export BAID_KEY_SHADOW=sk-example-shadow-key BAID_KEY_PROTECT=sk-example-protect-key
cargo run -p server --release -- -c python/examples/baid.toml
```

In another shell, point the SDK at the protect tenant and run the quick start
([`examples/quickstart.py`](https://github.com/froth-labs/BAiD/blob/main/python/examples/quickstart.py)):

```sh
export BAID_URL=http://127.0.0.1:7070 BAID_API_KEY=sk-example-protect-key
python quickstart.py
```

In PowerShell, set the variables with `$env:BAID_URL = "http://127.0.0.1:7070"` and so on.

```python
from baid import Client, StaleWriteError

# BAID_URL and BAID_API_KEY come from the environment.
with Client() as baid, baid.session("planner") as planner, baid.session("writer") as writer:
    # Both agents read what the team knows about Acme.
    planner.recall("Acme", entity_ids=["acme"])
    writer.recall("Acme", entity_ids=["acme"])

    # The planner writes first; the writer then writes from its old read: a lost update.
    planner.remember("Acme renews on 1 March.", entities=["acme"])
    try:
        written = writer.remember("Acme renews on 1 May.", entities=["acme"])
    except StaleWriteError as refused:  # guard = protect: refused, nothing was written
        print("refused:", refused.entities, "changed since the writer read them")
        now = writer.recall("Acme", entity_ids=refused.entities)
        print("the writer reads again:", [item.text for item in now.items])
    else:  # guard = shadow: written, and reported
        print("written, but stale:", [s.entity for s in written.stale_writes])
```

The planner's write goes through. The writer's is refused, since the planner changed `acme`
after the writer read it; the writer reads again and sees the planner's fact. On a fresh
server it prints:

```text
refused: ['acme'] changed since the writer read them
the writer reads again: ['Acme renews on 1 March.']
```

With `sk-example-shadow-key` both writes go through, and the writer's comes back with
`stale_writes`.

## Sessions and errors

The async client is the same, with `await`:

```python
from baid import AsyncClient, StaleWriteError

async with AsyncClient() as baid, baid.session("planner") as planner:
    # BAID_URL and BAID_API_KEY come from the environment; the session id is planner-<hex>.
    found = await planner.recall("When does Acme renew?", entity_ids=["acme"])
    try:
        await planner.remember("Acme renews on 1 March 2027.", entities=["acme"])
    except StaleWriteError as e:  # guard = protect: a teammate changed these first
        ...  # recall e.entities, rebuild the fact, write again (or use remember_or_rebuild)
# Leaving the block ends the session, also on error or cancellation.
```

In protect mode a refused write is never resent by the SDK. `remember_or_rebuild` makes the
retry explicit: after each refusal it calls your `rebuild`, which recalls what changed and
returns the fact to write instead. It gives up after 3 writes (`attempts=`) by raising the
last `StaleWriteError`, and raises `ValueError` if `rebuild` returns the refused fact
unchanged.

```python
from baid import Fact, StaleWriteError


async def rebuild(refused: StaleWriteError) -> Fact:
    now = await planner.recall("When does Acme renew?", entity_ids=refused.entities)
    return Fact(renewal_from(now), entities=["acme"])


await planner.remember_or_rebuild(Fact("Acme renews on 1 March 2027.", entities=["acme"]), rebuild)
```

`Client` needs no event loop. Ending a session on leaving the block takes at most about
5 seconds, in either client. The SDK's behaviour is set in
[ADR-015](https://github.com/froth-labs/BAiD/blob/main/docs/adr/015-sdk-behaviour.md).

- One session per agent: never share a session between agents running at the same time, and
  keep the recall and the remember that depends on it in one session. An ended session
  refuses further calls.
- Every API error code raises its own exception, all subclasses of `BaidError`;
  `BaidUnavailable` means no answer from BAiD.
- Retries: only errors marked `retryable`, and no answer from BAiD, with jittered backoff
  (`Retry(attempts=3, base_delay=0.1, max_delay=2.0, total=15.0)`). A refused write is never
  retried. `remember` always sends an idempotency key, so a retry cannot store a fact twice.
- Shadow-mode findings (`stale_writes`, `stale_reads`, `unchecked`) come back on the result
  and are logged as a warning on the `baid` logger.
- `why(entity, limit=20)` lists an entity's recent writes, newest first: who made each, and
  what they had seen of it, so a stale write leads to the write it missed. `write(seq)`
  follows a finding's `latest` to that write. BAiD keeps this history in memory since it
  last started (`since`); `complete` is False when older writes were dropped.

## LangGraph

`pip install "baid-sdk[langgraph]"`. `BaidStore` wraps the team's own LangGraph store (any
`BaseStore`: in-memory, Postgres, ...). The store keeps every row; BAiD only hears which
items each agent read and wrote, and checks each write first ([ADR-014](https://github.com/froth-labs/BAiD/blob/main/docs/adr/014-ledger-api-for-wrappers.md)).

```python
from langgraph.store.memory import InMemoryStore
from baid.langgraph import BaidStore

shared = InMemoryStore()  # the team's store
planner = BaidStore(shared, "planner")  # one wrapper, so one BAiD session, per agent
coder = BaidStore(shared, "coder")
graph = builder.compile(store=planner)
```

- Item `("memories", "acme")` / `"renewal"` is entity `memories/acme/renewal` in BAiD.
- Shadow mode: stale writes are written, logged and counted (`store.stats.stale_writes`).
  Protect mode: a stale `put` or `delete` raises `StaleWriteError` and is not written.
- Each checked write is reserved until it is reported ([ADR-017](https://github.com/froth-labs/BAiD/blob/main/docs/adr/017-record-the-write-on-check.md)), so a teammate writing the
  same item meanwhile is refused with `pending`, instead of both writes going through. A
  refusal is never retried for you: wait `backoff(attempt, previous)`, read again and retry.
  `reserve=False` turns reserving off. After a reservation the store write is bounded
  (`store_timeout`, 10 s, at most half the reservation's time left): a store error
  releases the reservation; a write past the bound raises `TimeoutError` and is counted in
  `store.stats.store_timeouts`.

```python
previous = None
for attempt in range(1, 11):
    item = await store.aget(ns, key)
    try:
        await store.aput(ns, key, updated(item))
        break
    except StaleWriteError as refused:
        if attempt == 10:
            raise
        # 0 unless a teammate's write is pending; past 1 s, until that write's reservation
        # expires only if the same one blocked the previous attempt too.
        await asyncio.sleep(refused.backoff(attempt, previous))
        previous = refused
```
- If BAiD is unreachable, the store carries on: writes go through unchecked and reads are
  not recorded. They are counted in `store.stats.unguarded_writes` and
  `store.stats.unrecorded_reads`, and logged once per outage with a summary each minute.
- LangGraph's own store tests (vendored in `tests/langgraph_store/`) pass on the wrapper.

## More

- [Five LangGraph agents on one store](https://github.com/froth-labs/BAiD/blob/main/python/examples/README.md), with and without
  BAiD, and what each mode does to their lost updates.
- How BAiD works, and what it does not catch: [the BAiD README](https://github.com/froth-labs/BAiD/blob/main/README.md).
- [Changelog](https://github.com/froth-labs/BAiD/blob/main/python/CHANGELOG.md).

## Development

Needs Python 3.10 or later and pip 25.1 or later (for `--group`). From `python/` in the
repository:

```sh
python -m venv .venv
.venv/bin/python -m pip install --upgrade "pip>=25.1"   # Windows: .venv\Scripts\python
.venv/bin/python -m pip install -e ".[langgraph]" --group dev
. .venv/bin/activate                                    # Windows: .venv\Scripts\Activate.ps1
ruff check . && ruff format --check . && mypy && pytest
```

From the repository root, `just py-check` runs the same four checks. CI runs them in
`.github/workflows/python.yml` on Python 3.10 and the newest release, only when `python/`
changes. The dev tools are pinned in `pyproject.toml` so results do not drift.

The integration tests in `tests/integration/` run the SDK against a real `baid` (memory
backend, a shadow tenant and two protect tenants, one with a one-second `reservation_ttl`,
on free loopback ports). They are skipped unless
`BAID_BIN` names the binary:

```sh
cargo build -p server --bin baid                         # from the repository root
BAID_BIN=../target/debug/baid pytest tests/integration  # from python/
```

CI runs them in `.github/workflows/integration.yml` whenever the SDK, the server or the API
contract changes.

To build the sdist and the wheel into `dist/` and check them as PyPI will:

```sh
pip install --group release
python -m build && twine check --strict dist/*   # or `just py-build` from the root
```

CI builds both on every SDK change, installs the wheel and runs the unit tests from the sdist
against it. Releasing (publishing to PyPI) is the owner's: see
[`RELEASING.md`](https://github.com/froth-labs/BAiD/blob/main/python/RELEASING.md).

## Licence

Apache-2.0: see [`LICENSE`](https://github.com/froth-labs/BAiD/blob/main/python/LICENSE) and
[`NOTICE`](https://github.com/froth-labs/BAiD/blob/main/python/NOTICE).
