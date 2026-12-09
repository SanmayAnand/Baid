# python/

Holds the BAiD Python SDK: the `baid` package (distribution name `baid`, import name
`baid`). It is built as its own package, with its own `pyproject.toml`, CI job and pinned
copy of the API contract, so it can move to its own repository later without changes.

Planned (see the S and I tracks in `docs/guard-build-plan.md`):

- Python 3.10+, built with hatchling; httpx; hand-written pydantic v2 models; ruff and mypy.
- An async client first (`recall`, `remember`, ending a session), with a sync wrapper.
- One session per agent, with typed errors, including `StaleWriteError` with the entities
  that changed. A refused write is never retried silently.
- A LangGraph `BaseStore` wrapper (optional extra) that keeps using the team's own store and
  reports reads and writes to BAiD (ADR-014).
- A contract test against a pinned copy of `api/openapi.yaml`.

So far: the package (S1), the request and response models with their contract test (S2,
see [`contract/`](contract/README.md)), the async client with typed errors (S3), sessions (S4),
the sync client (S5), the protect helper (S6) and the LangGraph store wrapper (I1), with an
example of five LangGraph agents on one store in [`examples/`](examples/README.md) (I3), and
integration tests against a real `baid` (S7), including stopping it mid-run (I4), and the
wrapper reserving its writes (I5, ADR-017). It follows the behaviour set in ADR-015
(`docs/adr/015-sdk-behaviour.md`). Changes are listed in [`CHANGELOG.md`](CHANGELOG.md).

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

Without async, `Client` and `Session` have the same methods, results, errors and retries:

```python
from baid import Client

with Client() as baid, baid.session("planner") as planner:
    found = planner.recall("When does Acme renew?", entity_ids=["acme"])
    planner.remember("Acme renews on 1 March 2027.", entities=["acme"])
```

It needs no event loop. Ending a session on leaving the block takes at most about 5 seconds,
as in the async client.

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

## LangGraph

`pip install "baid[langgraph]"`. `BaidStore` wraps the team's own LangGraph store (any
`BaseStore`: in-memory, Postgres, ...). The store keeps every row; BAiD only hears which
items each agent read and wrote, and checks each write first (ADR-014).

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
- Each checked write is reserved until it is reported (ADR-017), so a teammate writing the
  same item meanwhile is refused with `pending`, instead of both writes going through. A
  refusal is never retried for you: wait `backoff(attempt)`, read again and retry.
  `reserve=False` turns reserving off. After a reservation the store write is bounded
  (`store_timeout`, 10 s, at most half the reservation's time left): a store error
  releases the reservation; a write past the bound raises `TimeoutError` and is counted in
  `store.stats.store_timeouts`.

```python
for attempt in range(1, 11):
    item = await store.aget(ns, key)
    try:
        await store.aput(ns, key, updated(item))
        break
    except StaleWriteError as refused:
        if attempt == 10:
            raise
        await asyncio.sleep(refused.backoff(attempt))  # 0 unless a teammate's write is pending
```
- If BAiD is unreachable, the store carries on: writes go through unchecked and reads are
  not recorded. They are counted in `store.stats.unguarded_writes` and
  `store.stats.unrecorded_reads`, and logged once per outage with a summary each minute.
- LangGraph's own store tests (vendored in `tests/langgraph_store/`) pass on the wrapper.

## Development

Needs Python 3.10 or later and pip 25.1 or later (for `--group`). From this directory:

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
