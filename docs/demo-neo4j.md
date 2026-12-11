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
`--think-ms` (40, longest think time between read and write), `--seed`, and
`--retry-at-once` (below).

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
