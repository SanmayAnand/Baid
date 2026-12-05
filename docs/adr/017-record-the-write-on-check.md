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
   is the in-transaction check ADR-014 lists as future work (now ADR-018, not written).
3. **Record the write when it is checked.** The check that lets a write through also tells
   the ledger the write is coming, so the next check on that entity finds it, before the
   store is written.

## Decision

Option 3. A check can **reserve** the write it lets through. The ledger then treats the
reserved entities as written by that session from the moment of the check, and the
wrapper's report confirms the reservation.

**API, opt-in (additive to `api/openapi.yaml`).**

- `POST /v1/ledger/check` takes `reserve: true`. If the check lets the write through
  (always in shadow, when nothing is stale in protect) BAiD reserves it and returns a
  `reservation` id. A refused check reserves nothing. Without `reserve`, a check behaves
  as today and records nothing, so a check made only to ask stays harmless.
- `POST /v1/ledger/writes` takes the optional `reservation`. The report is recorded exactly
  as today (a new write number, cache invalidation, read-your-writes floor, unchecked
  entities counted, ADR-012) and ends the reservation.
- `POST /v1/ledger/release` (`session_id`, `reservation`) → 204: the write was not made.
  An unknown or already ended reservation is not an error, so a release can be retried.
- A finding whose newest write is a pending reservation carries `pending: true` (omitted
  otherwise), in `stale_writes`, `stale_reads` and the 409 body alike. The agent then knows
  the teammate's write has not reached the store yet, and can wait instead of reading again
  at once.

**SDK.** The store wrappers (the LangGraph `BaidStore`) reserve on every check by default:
they always write after a passing check, and release when the store write raises. The plain
clients expose `reserve` on `check_write` and add `release`. Nothing retries a refusal on
its own (ADR-015).

**What a reservation means to the ledger.**

- **For checks.** Reserving gives the entities a write number from the tenant's sequence
  (ADR-011) with the reserving session as their newest writer, as a reported write would.
  Another session's check then finds them stale (refused in protect, reported in shadow),
  marked `pending`. The check and the reservation are one step: a lock per tenant around
  them, so two checks on one entity cannot both pass. A read report takes its number under
  the same lock, so it never gets a reservation's number without seeing the reservation.
  The same session's later writes
  are never stale against its own reservation.
- **For reads.** While a reservation is pending, another session's read of its entities is
  recorded as seen only up to just *below* the reservation's number, even if the read
  arrives later. Without this, a teammate refused because of the pending write would read
  the store again before the write lands, get the old value, be recorded as having seen
  the new one, and pass its next check: the same loss, one step later. With it, the
  teammate is refused until a read made after the reservation ended. A read made between
  the store write and its report did see the change and is refused once more anyway, the
  same kind of over-report shadow has today. Reads of entities without a pending
  reservation are recorded as today.
- **How it ends.** Pending reservations end in one of four ways:
  - **Report** (the normal case): recorded as a write, as above.
  - **Release**: the write was not made.
  - **Expiry**: no report or release within the tenant's `reservation_ttl` (new tenant
    setting, default 30 s).
  - **Session end**: the session ends or expires.

  After a release, an expiry or a session end, the entities keep the reserved number as
  their newest write and reads stop being held back. BAiD does not restore the previous
  writer. Release comes from a store write that raised, and a write that raised (a timeout
  after the commit, for example) may still have been applied. Expiry or a session end
  usually means the report was lost after the write. Assuming the write happened costs a
  teammate who read the old version one needless refusal and re-read. Assuming it did not
  would let a real loss through. Each ending is counted on `/metrics` (`confirmed`,
  `released`, `expired`).
- **Bounds.** One record per pending reservation, gone when it ends. At most 4,096 pending
  entities per tenant (like `MAX_SEEN_PER_SESSION`). Past that, the check answers without
  reserving, with no `reservation` id, and the write is reported plainly as today.
- **Failure.** Reservations live in the ledger and are best effort like it (ADR-012). If
  reserving fails, the check answers as today with no id. Never a reason for cache bypass.

The proxy path (`remember`) is unchanged by this ADR. It has the same race within one backend
round trip (23 of 484 in the Neo4j demo, ADR-012), and the engine could reserve internally
between its check and the backend's acknowledgement, with no API change. That is its own
task.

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
- **Writers of one entity are briefly serialised.** A teammate's write is refused until
  the reservation ends, normally after one store write plus one round trip. With
  `pending`, the agent can wait that long instead of spending a retry. Agents that write
  the same entity many times a second see more refusals than today. That is the trade
  protect makes.
- **A phantom costs a re-read, never a lost update.** A reservation whose write never
  happened makes teammates who read the old version re-read once. A wrapper that crashes
  between check and write holds the entity for up to `reservation_ttl`. Teammates' writes
  to it are refused with `pending` until then.
- **Unreported writes become visible.** Today a write applied but never reported (BAiD
  unreachable after the store write) is invisible to the ledger (ADR-014). With a
  reservation it was recorded at the check and becomes a write on expiry. It is still
  counted as unguarded by the SDK (ADR-015), since its report failed.
- **Shadow gets the same precision.** In shadow, the second writer's check finds the first
  writer's reservation and reports the stale write, instead of missing it.
- **Limits that remain:**
  - Search results are reported as read only after the store returns them (ADR-012), so a
    write reported in between still counts as seen. Closing that needs compare-and-set in
    the store (ADR-018).
  - A store write slower than `reservation_ttl` can land after the reservation expired, on
    reads no longer held back. The TTL must exceed the wrapper's store-write timeout.
  - Writes that bypass the wrapper, or are made while BAiD is unreachable, are not reserved.
  - Reservations are in process memory like the rest of the ledger: lost on restart, one
    BAiD per tenant (ADR-012).
- **The API grows by one endpoint, two optional request fields and two optional response
  fields.** Clients that do not send `reserve` see no change.
- **How it is accepted.** The build (a server and contract task, then an SDK task) reruns
  the example against a real BAiD with the flags of the 2026-12-03 runs, six protect runs
  each at `--think-ms 40` and `--think-ms 0`, and at the default 400. Before:

  | `--think-ms` | Updates lost | Refused | Time |
  | --- | --- | --- | --- |
  | 400 | 2 to 7 | 58 to 76 | 10 to 12 s |
  | 40 | 19 to 32 | 27 to 43 | 4.5 s |

  After: 0 lost in every run. Refusals, give-ups (`--tries 10`), `pending` refusals and
  run time are recorded beside it, so the cost is visible. The integration suite (S7)
  gets a test that holds one wrapper between its check and its store write and shows the
  teammate refused. A second test lets a reservation expire.
- ADR-014 is amended, not superseded: the ledger-only API stands, and its "wider window" is
  closed for key reads when the wrapper reserves. ADR-012's limit on two checks before
  either write is recorded applies in wrapper mode only to writes made without a
  reservation.

## Status

Proposed (2026-12-05). Amends ADR-014.
