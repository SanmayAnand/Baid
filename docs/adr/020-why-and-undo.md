# ADR-020: "Why" and "undo": a bounded write history, explained per entity, and undo for proxy writes

## Context

BAiD tells an agent, at the moment it writes, that the write was made on an outdated view
(ADR-012), and in protect mode refuses it. Two questions come after that and BAiD cannot
answer either today:

- **Why** does this entity look the way it does? Which session changed `task-3` last, what
  had it read before it wrote, and was the teammate's change before it lost? An audit
  finding (ADR-016) names the session that wrote `latest`, but not what that session had
  seen, nor the writes in between. A shadow-mode team reading the audit report sees *that*
  an update was lost, not the chain of writes that lost it.
- **Undo**: put a lost update back. Shadow is the default mode, so most stale writes BAiD
  finds are written anyway. Today the team learns about the loss and has to repair the
  memory by hand.

Neither can be answered from what BAiD keeps:

- The ledger (`crates/session/src/guard.rs`) keeps, per entity, only its **newest** write
  (write number, session, confirmed/reserved/assumed) and, per session, the newest version
  of each entity it has seen. Every older write is overwritten in place.
- The audit log (ADR-016) keeps one line per write *with a finding*, without the stored
  item's id, and clean writes leave no line. It never holds fact text.
- Write numbers live in the BAiD process and start again after a restart (ADR-011,
  ADR-012), so they do not name a write for long.

What the two paths write also differs, and that decides what undo can mean:

- **Proxy mode** (`remember`, HTTP and MCP) only ever adds. Each `remember` creates a new
  item: a `BaidMemory` node on Neo4j (`CREATE`), an `items/{id}.json` object with entity
  markers on S3, a new entry in the in-process store. A stale write does not overwrite the
  teammate's fact; it adds a newer one that ignores it, and an agent reading the entity
  takes the newer fact as its current state. BAiD knows the stored item's id (`WriteAck.node`, returned as `node`).
- **Wrapper mode** (ADR-014) overwrites: LangGraph's `BaseStore.put` replaces the value at
  a namespace and key. BAiD never sees memory content in this mode, and `BaseStore` keeps
  no earlier versions, so the value a stale write replaced is gone from the store and was
  never known to BAiD.

What is left to decide: what BAiD records about each write and for how long, what "why"
returns, what "undo" does on each path, who may undo, and how undo stays safe when other
writes have built on the one being undone (decision 14 in the plan already rules out
rolling back an entity blindly: "a rollback could undo a teammate's write recorded in
between").

## Decision

Three parts: a **write history** that both features read, **why** over it, and **undo** for
proxy writes only. Proposed for the owner; nothing here is built yet. The open points are
listed at the end.

### 1. The write history

One record per applied write, kept in memory per tenant, next to the ledger:

```json
{"seq":44,"at":"2026-12-15T10:02:11.031Z","session":"coder-1f3a","path":"remember",
 "node":"7f9c…","guard":"shadow",
 "entities":[{"id":"task-3","seen":38,"prev":41,"prev_by":"planner-9c2e"}],
 "based_on":[{"id":"policy-7","seen":30,"prev":30,"prev_by":"lead-0b1d"}],
 "stale_writes":["task-3"],"stale_reads":[],"unchecked":[],"undoes":null}
```

- `seq`: the write number the write was recorded with (the confirmed one, ADR-017), `at`
  wall-clock UTC, `session`, `guard`.
- `path`: `remember` (proxy), `report` (a wrapper's `/v1/ledger/writes`) or `undo` (below).
- `node`: the stored item's id, proxy writes only. The stable handle: it outlives a restart.
- `entities`: per entity the write is about, `seen` (the newest version this session had
  seen when it wrote, from the ledger; absent for an unchecked entity) and `prev`/`prev_by`
  (the entity's newest write just before this one). `seen < prev` with `prev_by` another
  session is exactly a stale write: the record keeps the evidence, not only the verdict.
- `based_on`: the same for the entities the write relied on (stale reads, TG4).
- The findings as the API returned them, and `undoes` (the `seq` of the undone write).

What is **never** kept: fact text, labels, idempotency keys, recall queries (as ADR-016).

**Where and for how long.** In memory, per entity a short list of its newest records
(default 32), and per tenant at most `history.max_records` records (default 65,536; the
oldest go first). A record is about 150 bytes plus about 60 per entity, so the default cap
is about 10 to 15 MB per tenant. Like the ledger it is best effort (a failure means "no
record", never a failed write, ADR-009) and starts empty after a restart. It is kept when
the guard is `shadow` or `protect`; with `off` the ledger is not kept, so neither is this.

**On disk.** When the audit log is on (ADR-016), each record is also appended to it as a
`"path":"write"` line, so the day files hold the history for `audit.retention` and the
report can count every write, not only those with findings. This changes ADR-016's "clean
writes leave no line", so it is a setting, `[audit] writes = false` by default, and the
lines written for findings gain the `node` field. At about 300 bytes a line, 100 writes a
second is about 2.6 GB a day: the default stays off.

Cost on the write path: one record built from what the check already computed, and one
insert into a per-tenant map. P4's benchmark (`guard_overhead`) measures it before
it ships; the bar is that `remember` stays within its current 20 to 35 µs in process.

### 2. Why

Read-only, on the public API (tenant from the key, ADR-008), and on the CLI, SDK and MCP:

- `GET /v1/entities/{entity}/history?limit=20`: the entity's newest writes, newest first,
  each record as above. Read top-down it is the chain: `#44 coder (had seen #38, newest
  was #41 by planner: stale)`, `#41 planner (had seen #38)`, `#38 lead`.
- `GET /v1/writes/{seq}`: one record, so a finding's `latest` or a 409's `by` can be
  followed to the write it names and what that write had seen.
- `baid why <entity> [--tenant]` prints the chain as text from a running BAiD; the SDK gets
  `client.why(entity)`; the MCP server gets a read-only `why` tool (ADR-019's style: plain
  text, short, ending with what to do).
- An entity with no record in memory answers an empty list with `"complete": false` when
  records were evicted or the process restarted since, so an empty answer is never read as
  "nobody wrote it".

Wrapper writes appear in the history like proxy writes, without `node`.

### 3. Undo (proxy writes)

In proxy mode undoing a write means removing the item it added. The teammate's fact it
buried was never overwritten, so it is the newest again once the stale one is gone: the
lost update comes back without BAiD ever holding its text.

```text
POST /v1/undo  {"session_id": "...", "node": "7f9c…", "force": false}
200 {"undone": {"seq": 44, "node": "7f9c…", "entities": ["task-3"]},
     "seq": 51, "text": "…the removed fact, returned once…"}
```

1. **Find the write.** By `node`, in the history. A node not in memory (evicted, or before
   a restart) answers `404 not_found`: without its record BAiD cannot tell what was built
   on it, so it does not guess. A node already undone answers as the first undo did.
2. **Check what was built on it.** A *dependent* is a later write to one of the same
   entities whose session had seen this write (`seen >= 44`): it may rely on the fact being
   undone. Undo with dependents is refused with `409 undo_conflict` listing them (seq,
   session, entities), unless `force: true`. Later writes made *without* seeing it (`seen
   < 44`) are not dependents: those are the writes it may itself have buried.
3. **Remove it**, through the adapter: a new optional `Backend::retract(tenant, node)`
   behind a `retract` capability flag (ADR-007), which deletes the item and returns it.
   Neo4j: `MATCH (m:BaidMemory {tenant, id}) … DETACH DELETE m`, returning its fields
   first. S3: entity markers first, then the item (the reverse of a write, so a marker
   never points at a missing item; a crash in between leaves an item reachable only by the
   unfiltered scan, as a half-done write does today). In-process: remove the entry. A
   backend without the flag answers `422 not_supported`.
4. **Record it as a write.** Undo is a change to its entities: it reserves them for the
   backend call as a `remember` does (C8), gets a write number, invalidates cached recalls
   that mention them (ADR-011), and is recorded in the history with `path: "undo"` and
   `undoes: 44`. Sessions that had seen the undone write are now behind and are refused (or
   told) on their next write until they recall: the agent whose stale write was undone
   re-reads, sees the teammate's change, and redoes its own on top of it. Its own fact text
   comes back once in the response, so it can be written again; BAiD keeps no copy.
5. **Audit.** An undo leaves one audit line (`path: "undo"`), whether or not
   `[audit] writes` is on: undos are rare and are exactly what an audit is for.

**Who may undo.** On the public API a session may undo only its own writes (`403
forbidden` otherwise): an agent retracting a fact it got wrong. Any write may be undone on
the admin listener, `POST /undo/{tenant}` (beside `/audit/{tenant}/…`), recorded with the session `admin`: the
operator who read the audit report. The MCP server gets no `undo` tool.

### 4. Wrapper mode

`why` works (the history records wrapper reports). `undo` does not: BAiD cannot restore a
value it never saw, and deleting the key would remove the teammate's change along with the
stale one. `POST /v1/undo` on a wrapper write answers `422 not_supported` with that reason.
A later option, not built here: the SDK's wrapper keeps the value it replaces (one `get`
before each `put`) under a history namespace in the team's own store, opt-in, and undo
writes it back through the wrapper with the same dependent check. That keeps content out
of BAiD (ADR-014) and out of BAiD's own files (ADR-016).

## Consequences

- Shadow mode gets a repair path: the audit report shows a lost update, `baid why`
  shows the chain, and the operator undoes the stale write in one call. The teammate's
  fact is back, and the agent that wrote on the old view is made to re-read before it
  writes again.
- BAiD stays a layer (ADR-001): the history is a bounded cache of facts about writes, not a
  store of memory, and undo removes only an item BAiD itself added through its adapter.
- Undo is honest about what it cannot know: past the in-memory window or across a restart
  it refuses rather than remove a fact others may rely on. `force` is the operator's
  override, and is logged.
- An undo is a new write, so it can itself be stale for someone, cached results are
  invalidated, and a later undo of the undo is just `remember` with the returned text.
- New surface: two read endpoints, one write endpoint, one admin endpoint, a CLI command,
  an SDK method, an MCP tool, a `Backend::retract` method with a capability flag, and three
  error codes (`undo_conflict` 409, `forbidden` 403, `not_supported` 422). All are additive to `api/openapi.yaml`,
  but they change the API contract, so they land only after the owner accepts this ADR.
- Memory: up to `history.max_records` records per tenant, measured in P4's benchmark.
  Disk: none unless `[audit] writes` is on.
- Not covered: writes that bypass BAiD (no record, and undo cannot see them as dependents);
  wrapper undo (above); undo across replicas (each process keeps its own history, as for
  the ledger, ADR-012).

## Open points for the owner

1. **Remove or hide.** Undo deletes the item from the store and returns its text once
   (recommended: no change to any read path). The alternative marks it retracted and every
   adapter's queries filter it out, which keeps the text in the store for a later redo but
   touches every query of every adapter.
2. **Who may undo.** Own writes on the public API, any write on the admin listener
   (recommended), or admin only.
3. **Dependents.** Refuse with `409 undo_conflict` unless `force` (recommended), or always
   undo and only report them.
4. **History on disk.** In memory only, plus `[audit] writes` off by default
   (recommended), or always on with the audit log.
5. **Wrapper undo.** Leave it out now (recommended), or plan the SDK-side history above
   as its own task.
6. **MCP.** A read-only `why` tool and no `undo` tool (recommended).

## Status

Proposed (2026-12-15), design only (plan task P5). Nothing is built until the owner settles
the open points; the build would be split into history (with its P4 measurement), why, and
undo, each its own task.
