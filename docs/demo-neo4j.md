# Demo: BAiD stale-write detection on Neo4j

A team of agents shares one Neo4j-backed memory and keeps updating the same few tasks. Each
agent reads a task, thinks, then writes the next version. When two agents read the same
version and both write, one builds on an outdated view: a lost update. BAiD sees it
(shadow) or stops it (protect), and the run is written back to Neo4j as a graph you can
explore.

## Run it

```bash
# 1. Neo4j 5.26 (Docker Desktop must be running)
docker compose -f deploy/docker-compose.yml up -d neo4j

# 2. Without the guard, then reporting, then refusing
cargo run -p server --example guard_demo -- --backend bolt --mode off
cargo run -p server --example guard_demo -- --backend bolt --mode shadow --audit-to-neo4j
cargo run -p server --example guard_demo -- --backend bolt --mode protect --audit-to-neo4j
```

Password defaults to the local stack's (`baid-dev-password`); set `NEO4J_PASSWORD` or
`--neo4j-password` otherwise. No Neo4j handy? Drop `--backend bolt` to use the in-process
memory backend.

Flags: `--agents` (5), `--rounds` (20 updates each), `--tasks` (3 shared tasks),
`--think-ms` (40, longest think time between read and write), `--seed`,
`--retry-at-once` (below), and `--undo`.

With `--undo` (shadow mode) the demo then undoes one stale write that is still its task's
newest, as an operator would on the admin listener (ADR-020), and recalls the task afresh:
the teammate's fact the stale write buried is back.

```text
  undo ...................... removed "...-task-3 v11 by agent-5" (undo #108), written by agent-5 on #102 after #104 by agent-3
    buried fact, back ....... "...-task-3 v11 by agent-3"
```

In protect mode a refused agent reads again and retries, up to 10 tries per update. When the
refusal is against a teammate's write that is still pending (reserved, not yet in the store,
ADR-017), it first waits as the Python SDK's `StaleWriteError.backoff(attempt, previous)`
says: 10 ms doubling up to 1 s; from then on, until the reservation expires if the same one
refused the previous try too, otherwise 0.5 to 1 s. `--retry-at-once` skips the wait.

## Historical results

These runs used the demo's earlier counter-based estimate of what an agent read. The
revision-based counts below come from the corrected demo.

Live on Neo4j 5.26 (Docker, `deploy/docker-compose.yml`) on a Windows laptop, release build,
2026-12-10: three runs of each mode with the defaults and two with 50 agents, other flags at
their defaults; protect re-run the same day with the SDK 0.1.1 waiting rule. Ranges are
across runs. "Time" is the run's wall time.

**Neo4j, 5 agents × 20 updates on 3 tasks:**

| Mode | Writes applied | Updates lost | BAiD | Time |
| --- | --- | --- | --- | --- |
| off | 100 | 64 to 70 | | 1.7 to 1.8 s |
| shadow | 100 | 65 to 69 | reported 73 to 80 stale writes, all written; all but 0 to 3 of the lost updates among them | 1.4 to 1.7 s |
| protect | 99 to 100 | **0** | refused 89 to 133 (46 to 73 pending); 0 to 1 gave up | 3.3 to 4.8 s |
| protect, `--retry-at-once` | 95 to 96 | **0** | refused 168 to 204; 4 to 5 updates gave up | 2.5 to 3.2 s |

**Neo4j, 50 agents × 10 updates on 5 tasks:**

| Mode | Writes applied | Updates lost | BAiD | Time |
| --- | --- | --- | --- | --- |
| off | 500 | 488 to 490 | | 4.6 to 4.7 s |
| shadow | 500 | 487 to 490 | reported 490 to 493, all written; all but 1 to 2 of the lost updates among them | 4.6 to 5.5 s |
| protect | 431 to 435 | **0** | refused 1,849 to 1,942 (1,118 to 1,190 pending); 65 to 69 updates gave up | 8.0 to 8.9 s |
| protect, `--retry-at-once` | 196 to 228 | **0** | refused 3,577 to 3,824; 272 to 304 updates gave up | 4.6 to 6.2 s |

A `remember` that went through took 27 to 38 ms at the median with 5 agents, 200 to 240 ms
with 50 (p99 up to 0.9 s): that is Neo4j under the load, not BAiD.

**The in-process memory backend**, same runs, for comparison:

| Agents × updates on tasks | Mode | Writes applied | Updates lost | BAiD | Time |
| --- | --- | --- | --- | --- | --- |
| 5 × 20 on 3 | off | 100 | 57 to 63 | | 0.6 to 0.7 s |
| 5 × 20 on 3 | shadow | 100 | 57 to 60 | reported 60; all but 1 to 4 of the lost updates among them | 0.7 s |
| 5 × 20 on 3 | protect | 100 | **0** | refused 72 to 84 (5 to 9 pending); none gave up | 1.5 to 1.6 s |
| 50 × 10 on 5 | off | 500 | 476 to 484 | | 0.4 s |
| 50 × 10 on 5 | shadow | 500 | 482 | reported 484 to 486; all but 1 of the lost updates among them | 0.4 s |
| 50 × 10 on 5 | protect | 443 to 445 | **0** | refused 1,636 to 1,643 (169 to 209 pending); 55 to 57 gave up | 3.0 to 3.2 s |
| 50 × 10 on 5 | protect, `--retry-at-once` | 387 to 389 | **0** | refused 2,323 to 2,379; 111 to 113 gave up | 2.0 s |

How to read them:

- **"Lost"** is counted against the demo's own ground truth: a write applied on a view
  older than a teammate's acknowledged change, in the order the demo saw the
  acknowledgements.
- **Protect loses nothing**, on Neo4j as in memory, at both sizes. Until C8 (2026-12-09) it
  lost 2 of 100 and 23 of 500 in these runs: two writes whose checks fell in the same backend
  round trip both went through. Now a `remember` reserves its write for the backend call
  (ADR-017), so the second is refused.
- **Shadow's few unreported losses** are where two writes were acknowledged to the demo in
  the other order from the one BAiD numbered them in. BAiD reported the second of its pair;
  the demo counts the other one as lost. Every run with such a miss has at least as many
  "reported, not lost" (3 to 11 a run), the other half of each pair. The other reports
  are most likely losses the demo cannot see: its ground truth assumes a read returned
  every write acknowledged before it, but a read that ran alongside a teammate's write may
  have missed it, and BAiD counts that read as the older version.
- **The cost of protect is retries.** Refusing instead of overwriting means agents read
  again and retry; under heavy contention (50 agents on 5 tasks) some give up after 10
  tries. Waiting on pending refusals cuts those give-ups from about 290 to 65 to 69 on
  Neo4j.
- **The waiting rule's long wait** is for an agent that died holding a reservation: once
  the same reservation has refused an update for over a second, the agent waits until it
  expires, up to the tenant's `reservation_ttl` (30 s). The first rule (SDK 0.1.0) waited
  for expiry after about 1.3 s of pending refusals whichever reservation it was. Here every
  holder is alive and each refusal is a different teammate's write, so one unlucky update
  waited the full 30 s: runs took 32 s instead of 3 with 5 agents, 63 to 92 s with 50 (and
  gave up on only 16 to 17 updates, having waited so long). SDK 0.1.1 changed the rule.

## Counting the revisions returned by recall

The demo builds the next display version from the packed recall response. It records each
successful write's backend ID and counts a lost update if the previous acknowledged ID for
that task was absent from the response. The ID matters when two concurrent writers both
produce, for example, `v1`. The count uses the order in which the demo records acknowledgements.

One corrected run per configuration on Apple Silicon macOS with the in-process memory
backend, 2026-12-11. The audit log matched the stale-write and refusal totals in every run.

| Agents × updates on tasks | Mode | Writes applied | Lost updates |
| --- | --- | ---: | ---: |
| 5 × 20 on 3 | off | 100 | 65 |
| 5 × 20 on 3 | shadow | 100 | 64 |
| 5 × 20 on 3 | protect | 100 | 0 |
| 50 × 10 on 5 | off | 500 | 479 |
| 50 × 10 on 5 | shadow | 500 | 482 |
| 50 × 10 on 5 | protect | 449 | 0 |

Corrected protect-mode runs on Neo4j 5.26.0 also counted zero lost updates. The 5-agent
run applied 100 writes; the 50-agent run applied 470 and 30 gave up after retries.

## What the guard costs

`examples/guard_overhead.rs` (plan task P4) measures the time the guard adds to each call
and the memory it keeps per session. Each run starts three BAiDs, with `guard = off`,
`shadow` and `protect`, and three teams replay the same seeded workload against them at the
same time, so whatever else the machine does falls on every mode alike. "Added" is a mode's
percentile minus `off`'s in the same run. It measures two ways: **in process** (the engine
called directly: the work BAiD itself does) and **over HTTP** (a real BAiD on loopback: what
an agent on the same host sees).

```bash
cargo run --release -p server --example guard_overhead                          # 5 agents, memory
cargo run --release -p server --example guard_overhead -- --agents 50 --rounds 40
cargo run --release -p server --example guard_overhead -- --path proxy --via http --backend bolt
```

The workload: each agent picks one of 1,000 entities, reads it, thinks 1 to 10 ms, then
writes it. **Proxy** agents `recall` and `remember` through BAiD. **Wrapper** agents (ADR-014)
keep memory in their own store and call `ledger/reads` before a read, then `ledger/check`
(reserving) and `ledger/writes` around a 2 ms store write; their "write" is the two calls
together. Without the guard a wrapper makes none of these calls, so all their time is added.
Refused writes are retried and left out of the write percentiles.

Measured 2026-12-14 on a Windows 11 laptop (Intel i5-1235U, 12 threads, 16 GB), release
build; agents, BAiDs and Neo4j 5.26 (Docker) on the one machine. Memory backend, five runs
each; ranges are across runs, in µs.

**Proxy path, added per call (p50 / p99):**

| Agents | Call | `off` p50 | In process, shadow | In process, protect | HTTP, shadow | HTTP, protect |
| --- | --- | --- | --- | --- | --- | --- |
| 5 | recall | 87 to 120 (HTTP 810 to 940) | -7 to 0 / -34 to 120 | -1 to 4 / 46 to 700 | -46 to -1 / -150 to 180 | -26 to -12 / -470 to 160 |
| 5 | remember | 47 to 58 (HTTP 1,070 to 1,280) | 20 to 33 / 44 to 3,350 | 25 to 35 / -1 to 2,320 | 25 to 66 / -110 to 120 | 13 to 110 / -81 to 330 |
| 50 | recall | 190 to 210 (HTTP 960 to 1,170) | -10 to -4 / -92 to 130 | -6 to 7 / -7 to 260 | -32 to 16 / ±5,000 | -19 to 39 / ±10,000 |
| 50 | remember | 160 to 180 (HTTP 880 to 1,030) | -52 to -17 / -850 to -370 | -22 to 2 / -490 to 250 | -44 to 6 / -1,270 to 590 | -23 to 68 / -1,740 to 2,670 |

**Wrapper path, per call (p50 / p99).** Every call is added; the "guard" columns are the part
that is the guard's own work (the difference from `off`):

| Agents | Call | `off`, in process | `off`, HTTP | Guard, in process (shadow; protect) | Guard, HTTP (shadow; protect) |
| --- | --- | --- | --- | --- | --- |
| 5 | read | 6 / 24 to 96 | 570 to 620 / 1,420 to 1,560 | 0 / 25 to 120; 0 to 1 / 69 to 110 | -17 to 20; -18 to 2 |
| 5 | write | 19 to 20 / 61 to 89 | 1,930 to 2,230 / 3,640 to 3,860 | 46 to 50 / 170 to 210; 45 to 51 / 160 to 210 | 45 to 160; 51 to 170 |
| 50 | read | 4 to 5 / 64 to 190 | 1,260 to 1,780 / 8,590 to 13,880 | 1 to 2 / 370 to 630; 2 / 370 to 490 | -100 to 26; -81 to 3 |
| 50 | write | 13 to 16 / 54 to 80 | 2,680 to 3,850 / 12,480 to 15,520 | 48 to 93 / 750 to 930; 48 to 72 / 580 to 860 | -14 to 140; -84 to 220 |

**On Neo4j** (proxy over HTTP, 5 agents, five runs): `recall` p50 15.2 to 16.4 ms, the guard
adding -0.25 to 0.09 ms; `remember` p50 62.7 to 80.2 ms, shadow adding 0.0 to 1.3 ms and
protect -0.5 to 1.4 ms; at p99 every mode was within ±15 ms of `off`. With 50 agents, three
teams of 50 saturated Neo4j on the laptop (`remember` p50 0.14 to 0.5 s), and the modes'
differences went both ways by milliseconds. Neo4j's own latency moved more than any of
this: `remember` p50 was 10 to 13 ms in a first session and 63 to 80 ms an hour later, with
71,000 memories stored.

**Memory**, counted by an allocator wrapper (bytes asked of the allocator; its own overhead
comes on top). Ids like `agent-0001` and `customer-000123`:

| What | Bytes |
| --- | --- |
| A session, guard off (session table only) | 127 |
| A session, guard on, having seen 1 / 10 / 100 entities | 412 / 994 / 6,675 |
| A session having seen 1,000 entities | 83,476 |
| A session at the cap of 4,096 entities seen (most it can hold) | 336,157 |
| Each entity written, once per tenant (who wrote it last) | 191 |

How to read them:

- **In the proxy path the guard costs about 20 to 35 µs per `remember`** in process and
  25 to 110 µs at the median over HTTP, and nothing measurable on `recall`. Next to a Neo4j
  write (tens of ms) that is under 1%, below run-to-run noise.
- **With 50 agents, proxy writes were not measurably slower with the guard**: the median
  moved by -52 to 68 µs, and in process the p99 was lower in shadow in every run. Not
  investigated.
- **A wrapper pays for its round trips**: about 0.6 ms per read and 2 ms per write (two
  calls) at the median on this laptop's loopback, more under load. The guard's own work
  inside those is about 50 µs per write. Back to back, without think time, it is 7 to 16 µs
  per check: the rest is the same work running with cold caches after the agent's pause.
- **The in-process tail at 50 agents** (p99 of a wrapper write 0.6 to 0.9 ms over `off`)
  is most likely waiting for the tenant's ledger lock. A read report takes it in every
  mode; with the guard on, reserving checks and write reports take it too, so the three
  queue behind each other. Over HTTP it disappears into loopback's own tail (p99 8 to
  15 ms here).
- **Memory grows with what a session has seen**: about 300 bytes per session plus 65 to 85
  per entity, and at most about 330 KB per session, since a session records at most 4,096
  entities. 50 agents that have each seen 100 entities hold about 330 KB. Ending a session
  frees its share.

### The write history (ADR-020, plan P6)

Since P6 a fourth team runs `shadow` with the history off (`history_max_records = 0`) next
to the other three, so `shadow` minus that team, in the same run, is what the history adds.
Measured 2026-12-16 on the same laptop, 5 agents, memory backend, three runs, in µs:

| Path | Call | History adds, in process (p50 / p99) | History adds, HTTP (p50 / p99) |
| --- | --- | --- | --- |
| Proxy | recall | 0 to 1 / -49 to 80 | -31 to 25 / -150 to -130 |
| Proxy | remember | 10 to 13 / -27 to 120 | 12 to 25 / 29 to 280 |
| Wrapper | read | 0 / 19 to 63 | -23 to 5 / -120 to 620 |
| Wrapper | write (check and report) | 13 to 20 / 64 to 130 | 17 to 63 / 39 to 250 |

Memory at the default cap of 65,536 records per tenant, counted by the same allocator
wrapper, with every id fresh (in BAiD the ids are shared with the ledger, so this is the
most a record costs):

| Record | Bytes per record | At the default cap | `baid_history_bytes` says |
| --- | --- | --- | --- |
| 1 entity per write | 580 | 36.3 MiB | 36.2 MiB |
| 3 entities per write | 837 | 52.3 MiB | 52.3 MiB |

- **The history costs about 10 to 13 µs per `remember`** in process (12 to 25 µs at the
  median over HTTP) and nothing on `recall`; with it, the guard's whole cost per `remember`
  is about 26 to 37 µs in process. A wrapper write pays 13 to 20 µs more, most of it in the
  report, where the record is built.
- **About 36 MiB per tenant at the default cap** with one entity per write, more with more
  entities. A tenant that needs less sets `history_max_records` lower (memory scales with
  it), or `0` to turn the history off. A first version kept records in B-trees and took
  822 bytes per record (51 MiB at the cap); sorted deques cut that to 580.
- `baid_history_bytes` is calibrated against these measurements, so it reads what the
  history holds within a few percent.

## Explore it in Neo4j Browser

Open <http://localhost:7474> (user `neo4j`). The demo prints the run id; replace `RUN`:

```cypher
// Who wrote on an outdated view, on which task, and whose change they had missed
MATCH p=(:BaidAgent)-[s:STALE_WRITE {run:'RUN'}]->(:BaidTask)<-[:CHANGED_FIRST {run:'RUN'}]-(b:BaidAgent)
WHERE b.name = s.by
RETURN p

// The agents that most often worked on stale information
MATCH (a:BaidAgent)-[s:STALE_WRITE {run:'RUN'}]->()
RETURN a.name, count(s) AS stale_writes, sum(CASE WHEN s.refused THEN 1 ELSE 0 END) AS refused
ORDER BY stale_writes DESC

// The task the team fought over most
MATCH ()-[s:STALE_WRITE {run:'RUN'}]->(t:BaidTask)
RETURN t.id, count(s) AS conflicts ORDER BY conflicts DESC LIMIT 1
```

The memory itself lives in the same database under BAiD's own labels (`BaidMemory`,
`BaidEntity`), so the facts the agents wrote sit next to the audit graph.

## How it works

- Every recall records which entities the session saw and as of which write number.
- Every remember is checked: if another session wrote one of its entities after this
  session last saw it, the write is stale.
- `guard = "shadow"` (default) reports it in `stale_writes` and applies the write;
  `guard = "protect"` refuses it with `409 stale_write` and the entities that changed, and
  the agent reads again and retries. If the check fails, the write goes ahead (fail open).
- A write the check lets through is reserved until the backend has it (ADR-017), so a
  teammate's write to the same entity meanwhile is found stale too, marked `pending`.

Details and limits: [ADR-012](adr/012-guard-stale-writes-shadow.md) and
[ADR-017](adr/017-record-the-write-on-check.md).
