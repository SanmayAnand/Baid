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
clean writes leave no line. Where each kind of event comes from:

- A `remember` logs its findings once its write is recorded (`written`). A backend call that
  failed ambiguously (a timeout, a dropped connection) is treated as written, so it is
  logged as written too, without unchecked entities (those are counted only for
  acknowledged writes, as `baid_unchecked_writes_total` does). A write the backend rejected
  was not written and leaves no line.
- A wrapper's check logs a line only when it found stale writes or stale reads
  (`reported`). Its `unchecked` list is kept as the API returned it, but unchecked entities
  are counted from the write report (`path: report`), where BAiD learns the write was
  applied; a check with only unchecked entities leaves no line, so they are not logged twice.
- A refusal (protect) logs the findings it was refused for (`refused`), from either path.
  An idempotent replay of a `remember` leaves no line. A refused write that is retried and refused again is two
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
- Housekeeping (every 60 s) deletes day files older than `audit.retention`: kept are the
  `retention` days up to and including today (UTC), so `30d` keeps 30 files per tenant.
- A day file that ends in a partial line (a crash mid-write) gets a newline before the next
  append, and readers count lines they cannot parse (`unreadable_lines`) instead of failing.

### Configuration

```toml
[audit]
dir = "/var/lib/baid/audit"   # unset: no audit log (the default)
retention = "30d"             # whole days; 1 day to 400 days
```

The audit log is off unless `dir` is set, so a BAiD started without it writes nothing to
disk. With `dir` set, BAiD creates the directory at startup and refuses to start if it
cannot. `baid check-config` says whether it is on, where, and for how long files are kept.
Both settings can also come from `BAID_AUDIT__DIR` and `BAID_AUDIT__RETENTION`.

### Reading it back

- `GET /audit/{tenant}/events?from=2026-12-01&to=2026-12-10` (admin listener):
  the raw lines of those days, `application/x-ndjson`, streamed. Inclusive UTC days; at
  most `retention` days. `to` defaults to today, `from` to the 7 days ending at `to`.
- `GET /audit/{tenant}/report?from=...&to=...` (admin listener): per day and in total, the
  number of writes with stale writes by outcome (`written`, `reported`, `refused`), stale
  reads likewise, and unchecked writes; and over the window, the 20 entities and 20
  sessions with the most stale writes and reads, each with how many were refused. JSON.
  Counts are writes (lines), not entities: a write stale for three entities is one.
- Errors use the public API's error body: `invalid_argument` (400) for a bad window,
  `not_found` (404) for an unknown tenant or when the audit log is off.
- `baid audit report --tenant <id> --from ... --to ... [--dir <path>]` (CLI): the same
  report read straight from the files, for when the server is down or the files were copied
  off the host. Without `--dir` it reads `[audit] dir` from the config; with it the config
  is not read and the window may be up to 400 days.

Example report (a protect-mode `guard_demo` run, 8 agents x 20 updates; top lists cut to
one entry each):

```json
{"tenant":"demo","from":"2026-12-10","to":"2026-12-10",
 "total":{"events":198,"stale_writes":{"written":0,"reported":0,"refused":198},
          "stale_reads":{"written":0,"reported":0,"refused":0},"unchecked_writes":0},
 "days":[{"day":"2026-12-10","events":198,"stale_writes":{"written":0,"reported":0,"refused":198},
          "stale_reads":{"written":0,"reported":0,"refused":0},"unchecked_writes":0}],
 "top_entities":[{"id":"r6624cb64347da-task-3","stale_writes":90,"stale_reads":0,"refused":90}],
 "top_sessions":[{"id":"agent-3","stale_writes":33,"stale_reads":0,"refused":33}],
 "unreadable_lines":0}
```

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

Accepted (2026-12-11). Proposed 2026-12-10; the owner accepted the three open points: off
unless `dir` is set, 30 days by default, and the report computed from the files with no
index. Built in P1, which settled where each kind of event comes from, the retention
boundary, the defaults of the window and the report's shape (all above). Done:
`guard_demo --audit-dir` checks the log's report against its own counts; on the memory
backend (8 agents x 20 updates) shadow 125 of 125 applied stale writes and protect 150 of
150 refusals, and on Neo4j (10 x 10) 74 of 74 and 169 of 169.
