# Changelog

Notable changes to the `baid` Python SDK. Versions follow [Semantic Versioning](https://semver.org);
before 1.0 a minor version (0.2, 0.3, ...) may change the API, and the changes are listed here.

## 0.1.0 (not released yet)

The first release. Its date goes here when it is published (`RELEASING.md`).

### In this release

- `AsyncClient` and `Client` (sync): `recall`, `remember`, the ledger calls for wrappers
  (`record_reads`, `check_write`, `record_write`, `release`), `whoami` and ending a session,
  configured from `BAID_URL` and `BAID_API_KEY`.
- Sessions, one per agent, ended on leaving their block (also on error or cancellation).
- An exception for each API error code, all `BaidError`; `StaleWriteError` with the entities
  that changed. Retries only of `retryable` errors and of no answer, with jittered backoff;
  a refused write is never retried. `remember` sends an idempotency key.
- `remember_or_rebuild`: an explicit retry of a refused write, from a rebuilt fact.
- Shadow-mode findings on results, and logged as a warning on the `baid` logger.
- `baid.langgraph.BaidStore` (`pip install "baid[langgraph]"`), a LangGraph `BaseStore`
  wrapper that checks each write with BAiD and keeps going, unguarded and counted, while
  BAiD is unreachable.
- Typed (`py.typed`), Python 3.10 or later, written against the pinned
  `contract/openapi.yaml`.

### Changed since the SDK's first builds

For teams that used the SDK from the repository before this release.

- **`BaidStore` reserves its writes by default** (ADR-017). Each write the check lets through
  is reserved in BAiD until the wrapper reports it. A teammate who checks a write to the same
  item meanwhile is refused (protect) or warned (shadow), with the finding marked `pending`,
  where before both writes went through. In the LangGraph example this takes protect mode
  from 2 to 7 lost updates (400 ms think time) and 19 to 32 (40 ms) to none. What changes
  for teams already using it:
  - teammates see `pending` refusals they did not see before, and more refusals in all;
  - an agent that dies between its check and its store write holds writes to that item for
    up to the tenant's `reservation_ttl` (30 s by default);
  - `BaidStore(..., reserve=False)` restores the old behaviour.
- **After a reservation, `BaidStore` bounds its store write**: `store_timeout` (10 s), and
  never more than half the time the reservation has left. A store error within the bound
  releases the reservation and is raised again. Past the bound, `TimeoutError` is raised
  and the reservation is left to expire, since the write may still land
  (`stats.store_timeouts`). A sync store write then runs on a worker thread, so that it can
  be bounded.
- Shadow-mode warnings mark findings against a teammate's reserved write as `(pending)` or
  `(assumed)`.

### Added since the SDK's first builds

- `check_write(..., reserve=True)`, whose result carries the `reservation`;
  `record_write(..., reservation=)`; and `release(session_id, reservation)`, on `AsyncClient`
  and `Client`. A reserving check is retried only when BAiD certainly never received it
  (no connection, or `rate_limited`), so a lost answer never leaves a second reservation.
- `StaleWriteError.pending`: every finding is a teammate's write not yet in the store.
- `StaleWriteError.backoff(attempt)`: how long to wait before reading again and retrying.
  Zero unless `pending`; then 10 ms doubling with jitter, and from 1 s on, until the
  blocking reservation expires.
- `Stats.store_timeouts`.
- The quick start (`examples/quickstart.py`, in the README and run against a real BAiD in CI),
  and `LICENSE` and `NOTICE` in the sdist and wheel.
- The example's `--crash-at N` (an agent dies between its check and its store write) and
  its refusal and waiting figures.
