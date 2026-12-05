# ADR-017: Record the write on check: a reservation closes the wrapper's check-to-report window

## Context

In wrapper mode (ADR-014) a write takes three steps: the wrapper asks BAiD to check it
(`POST /v1/ledger/check`), writes the team's store, then reports the write
(`POST /v1/ledger/writes`). BAiD learns that the entity changed only at the third step. Two
agents that read the same version and write it at about the same time both pass the check
if both checks run before either report arrives:

```text
A: read v1 ─ check ✓ ─────────── write store ─ report
B: read v1 ───────── check ✓ ─────────────────────────── write store ─ report   (A's line lost)
```

Each check sees no newer write, because none has been reported yet. The window is the
wrapper's store write plus one round trip to BAiD, a few milliseconds, and the faster the
agents, the more falls into it:

- `python/examples/langgraph_team.py` in protect mode (5 agents, 3 tasks, 100 updates,
  2026-12-03): with think times of 0 to 400 ms, 2 to 7 updates are lost; with 0 to 40 ms,
  **19 to 32 are lost** over six runs, against 44 to 47 with no BAiD at all. Protect stops
  about half. Each remaining loss traced in I3 was two checks answered before either
  write was reported.
- Shadow mode misses the same writes. While building the I4 test, five agents in lockstep
  (read, wait 2 ms, write) on three keys got no stale writes reported at all: every check
  ran before any write was reported.

This is the main gap left in protect mode (plan decision 13). Three ways to close it were
considered.

1. **Version tokens checked at report time.** The check returns the version it checked
   against; the report sends it back and BAiD compares. By then the write is in the store:
   BAiD can say a teammate's change was lost but cannot stop it. LangGraph's `BaseStore` has
   no undo, and undoing a write races with the next one. Tokens make shadow more precise but
   leave protect where it is.
2. **Compare-and-set in the store.** The store applies the write only if the row is still at
   the version read. This closes the window completely, including for search results, but
   `BaseStore.put` has no condition, so it is per store, not per framework. For Postgres it
   is the in-transaction check ADR-014 lists as future work (ADR-018, not written).
3. **Record the write when it is checked.** The check that lets a write through also tells
   the ledger the write is coming, so the next check on that entity finds it, before the
   store is written.

## Decision

Option 3. A check can **reserve** the write it lets through. The ledger then treats the
reserved entities as written by that session from the moment of the check, and the
wrapper's report confirms the reservation. This ADR covers wrapper mode only.

### API, opt-in (additive to `api/openapi.yaml`)

- `POST /v1/ledger/check` takes `reserve: true`. If the check lets the write through
  (always in shadow, when nothing is stale in protect) BAiD reserves it and returns
  `reservation`: its `id` and `expires_in_ms`, the time it has left. A refused check
  reserves nothing. Without `reserve`, a check behaves as today and records nothing, so a
  check made only to ask stays harmless.
- `POST /v1/ledger/writes` takes the optional `reservation` (the id). The report is recorded
  exactly as today (a new write number, cache invalidation, read-your-writes floor,
  unchecked entities counted, ADR-012) and confirms the reservation. A report naming a
  reservation that has already ended is recorded the same way and counted as a late report.
- `POST /v1/ledger/release` (`session_id`, `reservation`) → 204: the store write failed. An
  unknown or already ended reservation is not an error, so a release can be retried.
- Findings (`stale_writes`, `stale_reads`, the 409 body) say what kind of write they are
  stale against. Both fields are left out for a confirmed write:
  - `pending: true` with `expires_in_ms`: a reservation not yet confirmed. The teammate's
    write has not reached the store yet. The agent can back off for a bounded time instead
    of re-reading at once, or against a crashed agent's reservation, over and over.
  - `assumed: true`: a reservation that ended without a report (below).

### What a reservation means to the ledger

- **For checks.** Reserving gives the entities a write number from the tenant's sequence
  (ADR-011) with the reserving session as their newest writer, as a reported write would.
  Another session's check then finds them stale (refused in protect, reported in shadow),
  marked `pending`. The check and the reservation are one step: a lock per tenant around
  them, so two checks on one entity cannot both pass. A read report takes its number under
  the same lock, so it never gets a reservation's number without seeing the reservation.
  The same session's later writes are never stale against its own reservation.
- **For reads.** While a reservation is pending, another session's read of its entities is
  recorded as seen only up to just *below* the reservation's number, even if the read
  arrives later. Without this, a teammate refused because of the pending write would read
  the store again before the write lands, get the old value, be recorded as having seen
  the new one, and pass its next check: the same loss, one step later. With it, the
  teammate is refused until a read made after the reservation ended. A read made between
  the store write and its report did see the change and is refused once more anyway, the
  same kind of over-report shadow has today. Reads of entities without a pending
  reservation are recorded as today.
- **How it ends.** A reservation ends in one of three ways:
  - **Report** (the normal case): confirmed, recorded as a write as above.
  - **Release**: the wrapper's store call returned an error.
  - **Expiry**: no report or release within the tenant's `reservation_ttl`.

  Ending a session does not end its reservations: they run to their expiry. A wrapper can end
  its session with a reservation pending only after a store call that timed out (below), and
  that write may still land; a crashed process never ends its session at all.
- **Unreported means assumed.** After a release or an expiry the entities keep the reserved
  number as their newest write, marked **assumed** instead of confirmed, and reads stop
  being held back. BAiD does not restore the previous writer. A store call that raised (a
  timeout after the commit, for example) may still have written. A reservation that
  expires usually means the report was lost after the write. Assuming the write happened
  costs a teammate who read the old version one needless refusal and re-read. Restoring
  the previous writer would reopen the loss whenever the write landed and only its report
  was lost. Assumed writes stay visible:
  - findings against them carry `assumed: true`, so shadow mode reports a stale write
    against an assumed write as such, in the response, the SDK's warning and BAiD's log;
  - `/metrics` counts reservations by how they ended
    (`baid_reservations_ended_total{ending="confirmed|released|expired"}`) and counts late
    reports (`baid_late_reports_total`), along with reservations made
    (`baid_reservations_total`) and checks that could not reserve
    (`baid_reservations_skipped_total`);
  - a late report turns the assumed write into a confirmed one with a new write number.
- **Timeout.** `reservation_ttl` is a per-tenant setting in `baid.toml`, default `30s`,
  bounded to `1s` to `10m` like the other durations there.
- **Bounds.** One record per pending reservation, gone when it ends. At most 4,096 pending
  entities per tenant (like `MAX_SEEN_PER_SESSION`). Past that, the check answers without
  reserving, with no `reservation`, and the write is reported plainly as today.
- **Failure.** Reservations live in the ledger and are best effort like it (ADR-012). If
  reserving fails, the check answers as today with no `reservation`. Never a reason for
  cache bypass.

### SDK

- **The store wrappers reserve by default.** This changes behaviour for anyone using
  `BaidStore` today. Their writes now hold teammates' writes to the same entities until
  reported, and teammates see `pending` refusals they did not see before. The SDK
  changelog (`python/CHANGELOG.md`, started by I5) and the release notes state this. A
  constructor flag (`reserve=False`) restores today's behaviour. The plain clients expose
  `reserve` on `check_write` and add `release`.
- **Store-write timeout.** After a reservation, the wrapper bounds its own store write.
  The bound is its `store_timeout` (default 10 s), and never more than half the
  `expires_in_ms` the check returned. If the store call returns an error in time, the
  wrapper releases and re-raises. If the timeout hits, it raises `TimeoutError` and does
  **not** release. The write may still be in flight, and releasing would stop holding
  teammates' reads while it can still land. The reservation then runs to expiry, so a
  write that lands late is still covered for at least the other half of its life. Such
  timeouts are counted in `stats.store_timeouts`.
- **Backoff on `pending`.** The SDK still never retries a refusal on its own (ADR-015).
  `StaleWriteError` gains `pending` (every finding is pending) and `backoff(attempt)`, the
  wait before the caller re-reads and tries again:
  - Not pending: zero, re-read at once.
  - Pending: a jittered wait starting at 10 ms and doubling each attempt. Once it reaches
    1 s, it waits instead until the longest `expires_in_ms` among the findings has passed.

  A wrapper user's retry loop calls it, and the example does.

### Proxy mode

Out of scope here, pending its own task (C8, after C7). In proxy mode BAiD makes the write
itself (`remember`), so the check and the backend write may already be serialised per
entity on the server. ADR-012 attributes 23 of 484 losses in the Neo4j demo to the same
race within one backend round trip. C8 confirms or rules out the window with a test that
races two `remember` calls on one entity. Only if there is a window does it close it
inside the engine (an internal reservation or a per-entity lock), with no API change.

## Consequences

- **Protect closes the window for key reads.** With an atomic check-and-reserve, of two
  writes on one entity whose sessions saw the same version, the second to check is refused,
  whatever the order of the store writes and reports. A session passes only on a view made
  after the other's write ended. The LangGraph example reads with `get`, which the wrapper
  reports before reading the store (ADR-012), so the target is **no lost updates** at any
  think time.
- **No extra round trip on the happy path.** Check, write, report as today; the id rides on
  the check's answer and on the report. Release costs one call, only when the store write
  fails.
- **Writers of one entity are briefly serialised, with a bound.** A teammate's write is
  refused until the reservation ends. Normally that takes one store write plus one round
  trip. It is never longer than `reservation_ttl` after the check, whether the writer
  crashed, timed out or lost its report. An agent backing off with `backoff()` is
  therefore through at most about `reservation_ttl` plus 1.3 s of backoff after the
  blocking reservation was made. The exception is another session's write getting in
  first, and then each further refusal is a teammate's write landing. The team keeps
  making progress. One agent can still lose repeatedly under heavy contention, which the
  caller's retry limit bounds and the measurement below records. Agents that write the
  same entity many times a second see more refusals than today. That is the trade protect
  makes.
- **A phantom costs a re-read, never a lost update.** A reservation whose write never
  happened makes teammates who read the old version re-read once, and shows up as an
  assumed write. A wrapper that crashes between check and write holds the entity for up to
  `reservation_ttl`. Teammates' writes to it are refused with `pending` until then.
- **Unreported writes become visible.** Today a write applied but never reported (BAiD
  unreachable after the store write) is invisible to the ledger (ADR-014). With a
  reservation it was recorded at the check and becomes an assumed write on expiry. It is
  still counted as unguarded by the SDK (ADR-015), since its report failed.
- **Shadow gets the same precision.** In shadow, the second writer's check finds the first
  writer's reservation and reports the stale write, instead of missing it.
- **Limits that remain:**
  - Search results are reported as read only after the store returns them (ADR-012), so a
    write reported in between still counts as seen. Closing that needs compare-and-set in
    the store (ADR-018).
  - A write that lands after its reservation expired lands on reads no longer held back.
    The wrapper's store-write timeout leaves at least half the reservation's life as
    margin, but a sync store call cannot be cancelled. A call abandoned at its timeout
    that completes even later is not covered. A late report counts it, so it shows on
    `/metrics`.
  - Writes that bypass the wrapper, or are made while BAiD is unreachable, are not reserved.
  - Reservations are in process memory like the rest of the ledger: lost on restart, one
    BAiD per tenant (ADR-012).
- **The API grows by one endpoint, two optional request fields and optional response
  fields** (`reservation` on the check answer; `pending`, `assumed`, `expires_in_ms` on
  findings). Clients that do not send `reserve` see no change except `assumed` on findings
  against other sessions' assumed writes.
- **How it is accepted.** The build (C7 server and contract, I5 SDK) reruns the example
  against a real BAiD with the flags of the 2026-12-03 runs, six protect runs each at
  `--think-ms` 0, 40 and 400. Before:

  | `--think-ms` | Updates lost | Refused | Time |
  | --- | --- | --- | --- |
  | 400 | 2 to 7 | 58 to 76 | 10 to 12 s |
  | 40 | 19 to 32 | 27 to 43 | 4.5 s |

  After: 0 lost in every run. Each run also records:
  - total refusals, and how many were `pending`;
  - the most refusals any single update took, and its longest wait;
  - give-ups (`--tries 10`) and run time.

  So the cost and the worst case are visible, not just totals. One more run kills an agent
  between its check and its store write, leaving its session open as a crashed process
  would, at the default `reservation_ttl`. It records lost updates (target 0), how long
  teammates were blocked on that task (expected just over `reservation_ttl`), their
  refusals meanwhile, and the `expired` counter. The integration suite (S7) gets tests
  that:
  - hold one wrapper between its check and its store write and show the teammate refused
    with `pending`;
  - let a reservation expire and show the write reported as `assumed`;
  - time out a store write and show the reservation kept until expiry.
- ADR-014 is amended, not superseded: the ledger-only API stands, and its "wider window" is
  closed for key reads when the wrapper reserves. ADR-012's limit on two checks before
  either write is recorded applies in wrapper mode only to writes made without a
  reservation.

## Status

Proposed (2026-12-05). Amends ADR-014.
