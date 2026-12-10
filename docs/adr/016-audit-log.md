# ADR-016: Audit log: an append-only file per tenant and day on the BAiD host, with a report

## Context

BAiD finds stale writes, stale reads and writes its check cannot cover (ADR-012, C2), and
today they leave three traces: the API answer, a log line, and a Prometheus counter. None of
them answers the questions a team asks after the fact: which writes were stale last week,
on which entities, by which agents, and how often protect mode stopped one. The counters
have no entity or session (they would explode in cardinality), log lines are not kept or
queryable, and the answer goes to the agent and is gone. TG6 calls for an audit report:
stale and unchecked writes per day, by entity and by session.

Decided earlier (plan decision 8): the events go in an append-only per-tenant log on the
BAiD host, with an admin export, and are never written into the customer's store. BAiD is a
layer (ADR-001): writing its own records into the team's database would mix them with the
team's data, need write access BAiD otherwise does not use, and fail with the store.

What is left to decide: what an event holds, how it is written without slowing or failing
a request, how long it is kept, and how it is read back.

## Decision

**One event per write BAiD found something about,** written as one JSON line to
`<audit.dir>/<tenant>/<YYYY-MM-DD>.jsonl` (the UTC day the event happened). Files are only
ever appended to; a day's file is deleted whole once it is older than `audit.retention`.

### The event

```json
{"at":"2026-12-10T14:03:07.412Z","path":"remember","session":"coder-1f3a","guard":"protect",
 "outcome":"refused",
 "stale_writes":[{"entity":"task-3","seen":41,"latest":44,"by":"planner-9c2e","state":"pending"}],
 "stale_reads":[],"unchecked":[],"named_none":false}
```

- `at`: wall-clock UTC time, milliseconds.
- `path`: where BAiD saw the write: `remember` (proxy mode), `check` (a wrapper's
  `/v1/ledger/check`) or `report` (a wrapper's `/v1/ledger/writes`; only unchecked entities
  are known there).
- `session`, `guard` (`shadow` or `protect`).
- `outcome`: `written` (proxy, shadow: the write went ahead), `reported` (wrapper check,
  shadow: the wrapper was told and decides), `refused` (protect: nothing was written).
- `stale_writes`, `stale_reads`: the findings exactly as the API returned them (entity,
  seen, latest, by, and the reservation state from ADR-017).
- `unchecked`, `named_none`: the entities the check could not cover, and whether the write
  named none (C2).

An event is written only when one of the three lists is non-empty or `named_none` is true:
clean writes leave no line. A refused write that is retried and refused again is two
events: the log counts refusals, not updates. **Never logged:** fact text, labels, recall
queries, idempotency keys, API keys. Entity and session ids are the team's own, so the log
stays on the BAiD host and is served only on the admin listener.

### Writing it without touching the request

- The request path hands the event to a bounded in-memory queue (65,536 events per
  process) and returns. One writer task drains it, appends each batch to the day's file
  and flushes; it syncs to disk when the day changes and at shutdown, not per event. A
  crash can lose the last batch (at most about a second).
- Fail open (ADR-009): a full queue drops the event, a write error drops the batch; both
  are counted (`baid_audit_dropped_total{reason="queue_full|write_error"}`) and logged once
  a minute. Neither ever fails, delays or changes a request. `baid_audit_events_total`
  counts the lines written.
- Housekeeping (every 60 s) deletes day files older than `audit.retention`.

### Configuration

```toml
[audit]
dir = "/var/lib/baid/audit"   # unset: no audit log (the default)
retention = "30d"             # whole days; 1 day to 400 days
```

The audit log is off unless `dir` is set, so a BAiD started without it writes nothing to
disk. `baid check-config` says whether it is on and where.

### Reading it back

- `GET /audit/{tenant}/events?from=2026-12-01&to=2026-12-10` (admin listener):
  the raw lines of those days, `application/x-ndjson`, streamed. Inclusive UTC days; at
  most `retention` days.
- `GET /audit/{tenant}/report?from=...&to=...` (admin listener): per day, the number of
  stale writes written, reported and refused, stale reads likewise, unchecked writes, and
  the 20 entities and 20 sessions with the most stale writes and refusals, as JSON.
- `baid audit report --tenant <id> --from ... --to ...` (CLI): the same report read
  straight from the files, for when the server is down or the files were copied off the
  host.

## Consequences

- A team can answer "which writes were made on an outdated view, where, by whom" for any
  day in the retention window, without BAiD touching their store.
- The report is computed by reading the day files each time. Fine at the volumes BAiD's
  check produces (one line per write with a finding, not one per write), and it needs no index or database
  of BAiD's own (ADR-001, ADR-013). If reports over long windows become slow, per-day
  summaries can be cached next to the files later.
- Each BAiD process writes its own log. With several replicas, each host holds the events
  of the requests it served; a full picture means exporting from each. A shared sink
  (object storage, a log pipeline) is left for later.
- Disk use grows with findings: at about 300 bytes a line, a million findings is about
  300 MB. `retention` bounds it; the dropped counter shows when the queue cannot keep up.
- Events are best effort, like the ledger itself: dropped events are counted, not retried.
  The report is for seeing patterns, not billing or compliance.

## Status

Proposed (2026-12-10). To be built in P1 after the owner accepts it. Done when a
`guard_demo` run's report matches the demo's own counts of reported and refused writes.
