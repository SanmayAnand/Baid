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
  takes the newer fact as its current state. BAiD knows the stored item's id
  (`WriteAck.node`, returned as `node`).
- **Wrapper mode** (ADR-014) overwrites: LangGraph's `BaseStore.put` replaces the value at
  a namespace and key. BAiD never sees memory content in this mode, and `BaseStore` keeps
  no earlier versions, so the value a stale write replaced is gone from the store and was
  never known to BAiD.

Plan decision 14 already rules out rolling an entity back blindly: "a rollback could undo a
teammate's write recorded in between". Undo has to know what was built on the write it
removes, and refuse when it cannot know.

## Decision

Three parts, built in this order as three tasks: a **write history** that both features
read, **why** over it, and **undo** for proxy writes only, on the admin listener.

### 1. The write history

One record per applied write (a `remember` the backend acknowledged or may have applied, a
wrapper's write report, an undo), kept in memory per tenant, next to the ledger:

```json
{"seq":44,"at":"2026-12-15T10:02:11.031Z","session":"coder-1f3a","path":"remember",
 "node":"7f9c…","guard":"shadow",
 "entities":[{"id":"task-3","seen":38,"prev":41,"prev_by":"planner-9c2e","stale":true}],
 "based_on":[{"id":"policy-7","seen":30,"prev":30,"prev_by":"lead-0b1d","stale":false}],
 "unchecked":[]}
```

- `seq`: the write number the write was recorded with (ADR-011; a `remember` gets a second,
  final number after its reservation, ADR-017, and this is that one), `at` wall-clock UTC,
  `session`, `guard`.
- `path`: `remember` (proxy), `report` (a wrapper's `/v1/ledger/writes`) or `undo` (below).
- `node`: the stored item's id, for an acknowledged `remember` only. It is the handle undo
  takes, since it outlives a restart. A wrapper write and a `remember` whose backend call
  failed ambiguously (treated as written, ADR-011) have none.
- `entities`: per entity the write is about, as the ledger stood just before the write:
  `seen`, the newest version this session had seen (left out if it had never seen the
  entity), and `prev`/`prev_by`, the entity's newest write and its session (left out if
  BAiD knows of none). `stale` is true when `prev` is newer than `seen` and another session
  made it: the record keeps the evidence, not only the verdict. For a wrapper's reserved
  write (ADR-017) the ledger's view is taken at the check, since the reservation itself
  makes the session the newest writer; the reservation keeps it until the report.
- `based_on`: the same for the entities the write relied on (stale reads, TG4).
- `unchecked`: as the API returned it (C2).
- For an undo: `undoes` (the undone write's `seq` and `node`) and `forced_over` (below). An
  undone write's own record gains `undone_by`.

What is **never** kept: fact text, labels, idempotency keys, recall queries (as ADR-016).

**Size and eviction.** Per tenant at most `history_max_records` records, a per-tenant
setting in `baid.toml` (default 65,536; `0` turns the history off for that tenant; at most
1,000,000). When a new record would pass the cap, the record with the lowest write number
goes. So the history always holds an unbroken run of the newest writes: if a write is still
held, every later write is too. Measured in P6 (`docs/demo-neo4j.md`): at most about 580
bytes per record with one entity and 840 with three, so about 36 MiB per tenant at the
default cap; a tenant that needs less sets a lower cap.

The history is kept when the guard is `shadow` or `protect`; with `off` the ledger is not
kept, so neither is this. It is best effort like the ledger: a failure loses a record,
never fails a write (ADR-009).

**After a restart.** The history is in memory only. A restarted BAiD starts with an empty
one, and why and undo cover only writes made since that restart (the `since` time every
answer carries). An item written before it is unknown to the history: why does not list
it, and undo treats it as it treats an evicted record (below).

**On disk, opt-in.** `[audit] writes = true` (default `false`) also appends every record to
the audit log (ADR-016) as a `"path":"write"` line, so the day files keep the history for
`audit.retention`. This changes ADR-016's "clean writes leave no line" only when turned on.
At about 300 bytes a line, 100 writes a second is about 2.6 GB a day. The lines on disk are
for reading and export; why and undo still read only the history in memory.

**Metrics.** `baid_history_records` and `baid_history_bytes` (gauges, all tenants),
`baid_history_evictions_total`, and `baid_undos_total{outcome="done|refused|forced"}`.

**Cost.** One record built from what the check already found and one insert into the
tenant's history. The P4 benchmark (`guard_overhead`) measures it with the history on and
off: about 10 to 13 µs per `remember` in process (12 to 25 µs over HTTP), 13 to 20 µs per
wrapper write, nothing on `recall` (P6, `docs/demo-neo4j.md`).

### 2. Why

Read-only, on the public API (tenant from the key, ADR-008), the SDK and MCP:

- `GET /v1/entities/{entity}/history?limit=20` (the entity id percent-encoded; `limit` 1 to
  200, default 20): the entity's writes, newest first, as records above, plus `since` (the
  time the history began) and `complete`. Read top-down it is the chain: `#44 coder (had
  seen #38, newest was #41 by planner: stale)`, `#41 planner (had seen #38)`, `#38 lead`.
- `complete` is false when records for this entity were evicted, so the chain has a gap
  that `since` does not explain. An entity with no records answers an empty list, with
  `complete: false` if the tenant's history has evicted anything (BAiD cannot tell whether
  the entity was among them). `more: true` says `limit` cut the list; that is not a gap.
- `GET /v1/writes/{seq}`: one record, so a finding's `latest` (in a result or a 409) can be
  followed to the write it names and what that write had seen. A number the history does
  not hold (evicted, before a restart, never used) answers `404 not_found`.
- A tenant that keeps no history (`guard = "off"` or `history_max_records = 0`) answers
  `404 not_found` on both, with a message saying so, so an empty list always means "no
  writes held".
- The SDK gets `why(entity, limit=20)` and `write(seq)` on both clients. The MCP server
  gets a read-only `why` tool in ADR-019's style: plain text, newest first, each write with
  who, when, what it had seen, and a note when the chain is incomplete.

Wrapper writes appear in the history like proxy writes, without `node`.

### 3. Undo (proxy writes, admin only)

In proxy mode undoing a write means deleting the item it added. The teammate's fact it
buried was never overwritten, so it is the newest again once the stale one is gone: the
lost update comes back without BAiD ever holding its text.

Undo is on the admin listener only, next to the audit log, because it deletes data and the
person who needs it is the operator reading the audit report, not the agent:

```text
POST /undo/{tenant}  {"node": "7f9c…", "dry_run": false, "force": false}
```

1. **Find the write** by `node` in the tenant's history.
2. **Look at what came after.** Every later write held in the history that names one of the
   undone write's entities (in `entities` or `based_on`) is listed with `built_on`: true
   when its session had seen the undone write (`seen` at or above its `seq`), so it may rely
   on the fact being removed; false when it was written without seeing it (often the very
   write it buried, or a teammate's stale write).
3. **Refuse when undo cannot show it is safe**, with `409 undo_conflict` and a `reason`:
   - `dependents`: at least one later write is `built_on` it; they are listed.
   - `history_incomplete`: the history holds no record of this item although the store
     does (evicted by the cap, written before a restart, or written while the history was
     off). Without the record BAiD cannot prove nothing was built on it, so it does not
     assume so.
   - `write_in_flight`: another session holds a pending reservation (ADR-017) on one of its
     entities, so a write that may have seen it is still on its way.

   `force: true` undoes anyway. A forced undo answers with the later writes it went over
   (`forced_over`: those `built_on` it, or none known when the history was incomplete), and
   records them in the undo's own history record.
4. **Dry run.** `dry_run: true` does steps 1 to 3 and the store read, deletes nothing, and
   answers 200 with the item (its text, entities and `as_of`), the later writes with
   `built_on`, and `conflict`: the 409 it would get without `force`, or null.
5. **Delete it** through the adapter: a new optional `Backend::retract(tenant, node)` that
   deletes the item and returns it, and `Backend::item(tenant, node)` that reads it (for the
   dry run), behind a `retract` capability flag (ADR-007). Neo4j: return the node's fields,
   then `DETACH DELETE` it. S3: entity markers first, then the item (the reverse of a
   write, so a marker never points at a missing item; a crash in between leaves an item
   reachable only by the unfiltered scan, as a half-done write does today). In-process:
   remove the entry. A backend without the flag answers `422 not_supported`.
6. **Record it as a write.** Undo is a change to its entities: under the tenant's ledger
   lock it rechecks steps 2 and 3 and reserves them for the backend call as a `remember`
   does (C8), then gets a write number, invalidates cached recalls that mention them
   (ADR-011), and is recorded in the history (`path: "undo"`, session `baid-admin`). Every
   session that had seen the entities is now behind and is refused (or told) on its next
   write until it recalls: the agent whose stale write was undone re-reads, sees the
   teammate's change, and redoes its own on top of it.
7. **Audit.** An undo leaves one audit line (`path: "undo"`, with `forced` and
   `forced_over`), whether or not `[audit] writes` is on.

**A delete cannot be reversed.** BAiD keeps no copy of fact text, so the item returned by
the undo (and by its dry run) is the only copy left. To put it back, `remember` it again.
The answer:

```json
{"undone":{"seq":44,"node":"7f9c…","session":"coder-1f3a","entities":["task-3"]},
 "seq":51,"item":{"text":"…","entities":["task-3"],"as_of":null},
 "forced":false,"forced_over":[],"since":"2026-12-15T09:00:00Z"}
```

**Other answers.** `404 not_found` for an unknown tenant, and for an item id that neither
the history nor the store knows (or that the store no longer has). An item already undone
answers 200 with `already_undone: true` and the undo's `seq`, without the text (it was
returned once). Every undo is counted in `baid_undos_total` as `done`, `refused` or
`forced`. The MCP server and the public API get no undo.

**Future work, not in this design.** A session undoing its own writes over the public API.
It would not help the agent whose fact was buried, and undo deletes data, so v1 keeps it
with the operator.

### 4. Wrapper mode

`why` works (the history records wrapper reports). `undo` does not: BAiD cannot restore a
value it never saw, and deleting the key would remove the teammate's change along with the
stale one. A wrapper write has no `node`, so undo cannot name it. A later option, not built
here: the SDK's wrapper keeps the value it replaces (one `get` before each `put`) under a
history namespace in the team's own store, opt-in, and undo writes it back through the
wrapper with the same checks. That keeps content out of BAiD (ADR-014) and out of BAiD's
own files (ADR-016).

## Consequences

- Shadow mode gets a repair path: the audit report shows a lost update, `why` shows the
  chain, a dry run shows what would be removed, and the operator undoes the stale write.
  The teammate's fact is back, and the agent that wrote on the old view is made to re-read
  before it writes again.
- BAiD stays a layer (ADR-001): the history is a bounded record of facts about writes, not
  a store of memory, and undo deletes only an item BAiD itself added through its adapter.
- Undo is honest about what it cannot know: past the cap or across a restart it refuses
  rather than delete a fact others may rely on. `force` is the operator's override, and it
  is recorded and audited.
- An undo is a new write: it can make teammates' views stale, it invalidates cached results,
  and undoing an undo is `remember` with the returned text.
- New surface: two read endpoints in `api/openapi.yaml` (no new public error codes: unknown
  writes are `not_found`, a bad `limit` is `invalid_argument`); the admin endpoint with two
  admin error codes (`undo_conflict` 409, `not_supported` 422); SDK methods; an MCP tool;
  `Backend::item` and `Backend::retract` with a capability flag; two settings
  (`history_max_records` per tenant, `[audit] writes`); four metrics.
- Memory: up to `history_max_records` records per tenant, about 36 MiB at the default
  cap with one entity per write. Disk: none unless `[audit] writes` is on.
- Not covered: writes that bypass BAiD (no record, and undo cannot see them as dependents);
  a read made while the undone write was in flight, which the ledger counts as not having
  seen it (ADR-017), so a write built on it shows `built_on: false`; wrapper undo (above);
  undo across replicas (each process keeps its own history, as for the ledger, ADR-012).

## Status

Accepted (2026-12-15). Proposed the same day; the owner decided the six open points:

1. **Delete, not hide**, with a dry run that shows the item, its text and the later writes
   without deleting, and the rule that the returned text is the only copy.
2. **Admin only** for v1; a session undoing its own writes is future work.
3. **Refuse with `undo_conflict`** when later writes built on it, unless forced; a forced
   undo returns them and the history records them.
4. **Memory only**, disk opt-in and off by default. After a restart why and undo cover only
   writes since it; an evicted or pre-restart record makes undo refuse
   (`history_incomplete`, `force` still works) and why mark the chain incomplete.
5. **No wrapper undo**; why only.
6. **MCP gets a read-only `why` tool**, no undo tool.

Also decided: the cap is configurable per tenant, the four metrics above, and the history's
cost per write and memory at the default cap are measured in P4's benchmark. Built in three
tasks: history, why, undo.

Built in P6 (#111, #113), P7 (#115) and P8. Details the build settled:

- An undo's own record has no `node`; `undoes` names the item, and its `seq` is omitted when
  the history no longer held the undone write (a forced `history_incomplete` undo).
- A later write that was itself undone is listed but never `built_on`.
- The undo's audit line (`"path":"undo"`) carries the item id, the entities, the undone
  write's `seq` and session when held, `forced`, `forced_over` and the conflict's reason,
  never the text; the audit report counts these lines as `undos`, not findings.
- A failed delete is handled like a failed `remember`: a rejection deletes nothing; a
  timeout or lost connection may have, so its entities are treated as written. Neither marks
  the write undone or counts in `baid_undos_total`.
- `Resilient` retries `item` but never `retract`: a retry after a delete that landed would
  find nothing and lose the only copy of the text.
