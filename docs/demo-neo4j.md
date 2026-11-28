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
`--think-ms` (40, longest think time between read and write), `--seed`.

## What you see

Results from the in-process backend on a laptop (2026-11-28):

| Agents × updates on tasks | Mode | Writes applied | Updates lost | guard |
|---|---|---|---|---|
| 5 × 20 on 3 | off | 100 | 64 | off |
| 5 × 20 on 3 | shadow | 100 | 62 | reported 62: 61 lost, 1 extra; missed 1 |
| 5 × 20 on 3 | protect | 100 | 2 | refused 95, agents re-read and retried |
| 50 × 10 on 5 | shadow | 500 | 482 | reported 482, all lost; missed 0 |
| 50 × 10 on 5 | protect | 443 | 23 | refused 1,768; 57 updates gave up after 10 tries |

"Lost" is counted against the demo's own ground truth: a write applied on a view older than
a teammate's acknowledged change. Protect mode cannot stop two writes whose checks run in
the same backend round trip (ADR-012), which is where the remaining few come from. Under
heavy contention (50 agents on 5 tasks) some agents give up retrying: that is the cost of
refusing instead of overwriting.

## Explore it in Neo4j Browser

Open <http://localhost:7474> (user `neo4j`). The demo prints the run id; replace `RUN`:

```cypher
// Who wrote on an outdated view, on which task, and whose change they had missed
MATCH p=(:BaidAgent)-[:STALE_WRITE {run:'RUN'}]->(:BaidTask)<-[:CHANGED_FIRST {run:'RUN'}]-(:BaidAgent)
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

Details and limits: [ADR-012](adr/012-guard-stale-writes-shadow.md).
