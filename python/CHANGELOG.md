# Changelog

Notable changes to the `baid` Python SDK. Nothing is released yet; the first release will be
0.1.0, and these notes go into its release notes.

## Unreleased

### Changed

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

### Added

- `check_write(..., reserve=True)`, whose result carries the `reservation`;
  `record_write(..., reservation=)`; and `release(session_id, reservation)`, on `AsyncClient`
  and `Client`. A reserving check is retried only when BAiD certainly never received it
  (no connection, or `rate_limited`), so a lost answer never leaves a second reservation.
- `StaleWriteError.pending`: every finding is a teammate's write not yet in the store.
- `StaleWriteError.backoff(attempt)`: how long to wait before reading again and retrying.
  Zero unless `pending`; then 10 ms doubling with jitter, and from 1 s on, until the
  blocking reservation expires.
- `Stats.store_timeouts`.
- The example's `--crash-at N` (an agent dies between its check and its store write) and
  its refusal and waiting figures.
