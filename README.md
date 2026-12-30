# BAiD

**Fast, safe shared memory for teams of AI agents.** BAiD sits between your agents and the
memory store they already use (a Neo4j graph, an S3 bucket, later Postgres and framework
stores) and does two jobs on that path:

- **Memory safety.** When several agents share one memory, one of them can save a change built
  on an old read and silently wipe out a teammate's newer work: a *lost update*. BAiD records
  what each agent read, catches writes made on an outdated view, and can refuse them.
- **Memory acceleration.** Repeated and shared recalls are answered from RAM, results are
  trimmed to the agent's token budget, and an experimental option fetches likely searches
  and neighbourhoods while the model is thinking.

BAiD is a layer, not a database (ADR-001): nothing migrates, and everything it caches can be
dropped and rebuilt from the store. A later stage, BAiD Engine, is a database of our own,
built only once teams pay for BAiD (ADR-013). BAiD is made by Froth Labs.

> **Status: pre-alpha.** `recall` and `remember` work end to end over HTTP against Neo4j (the
> `bolt` adapter), S3 and S3-compatible stores (`s3`), or the in-process `memory` adapter,
> with RAM and optional NVMe caching, API-key auth, retries and a circuit breaker. Stale writes and stale
> reads are reported (shadow mode) or refused (protect mode), and writes the check cannot
> cover are counted. Store wrappers reach BAiD through a ledger API (ADR-014) and
> reserve the write they are about to make (ADR-017); in proxy mode a `remember` reserves
> its own. Every counter is exported in Prometheus format on `/metrics`, and an optional
> audit log keeps each finding on the BAiD host, with a report per day, entity and session
> (ADR-016). The Python SDK
> ([`python/`](python/README.md); `pip install baid-sdk`, first released 2026-12-10) has a
> quick start, async and sync clients, sessions, typed errors, a protect helper and a
> LangGraph store wrapper that reserves its writes: in protect mode, five LangGraph agents
> sharing one store lost no updates at think times from 0 to 400 ms
> ([`python/examples/`](python/examples/README.md)).
>
> MCP clients get the same memory through `baid mcp`, a stdio server with `recall` and
> `remember` tools that tells the model when a write was stale, or by URL at the server's
> `/mcp` (Streamable HTTP) (ADR-019).
>
> What the guard costs: about 20 to 35 µs per `remember` in process, nothing measurable on
> `recall`; a session keeps about 300 bytes plus 65 to 85 per entity it has seen. The write
> history for why and undo (ADR-020) adds about 10 to 13 µs per `remember` and up to about
> 36 MiB per tenant at its default cap
> ([measurements](docs/demo-neo4j.md#what-the-guard-costs)).
>
> See the [build plan](docs/guard-build-plan.md) for acceleration measurements and next steps.

## Quick start: run the server

Two agents sharing one memory, on your machine, in about five minutes. Needs Rust 1.95 or
newer; the `memory` adapter keeps everything in the process, so no store is needed.

```bash
git clone https://github.com/froth-labs/BAiD && cd BAiD
cat > baid.toml <<'TOML'
[[tenants]]
id = "demo"
api_key_env = "BAID_KEY_DEMO"
adapter = "memory"          # in-process and lost on restart: for trying BAiD out
adapter_url = "memory://"
guard = "shadow"            # report stale writes; "protect" refuses them
TOML
export BAID_KEY_DEMO=demo-key-0123456789
BAID_SERVER__LISTEN=127.0.0.1:7070 cargo run --release -p server -- -c baid.toml
```

In a second shell, two sessions read task 42, `planner` changes it, and `writer` saves its
own change on the view it read before:

```bash
api() { curl -s "localhost:7070/v1/$1" -H "Authorization: Bearer demo-key-0123456789" \
  -H "content-type: application/json" -d "$2"; echo; }
api remember '{"session_id":"setup","text":"task 42: write the launch post","entities":["task-42"]}'
api recall   '{"session_id":"planner","query":"task 42"}'      # "cache":"miss"
api recall   '{"session_id":"writer","query":"task 42"}'       # "cache":"hit"
api remember '{"session_id":"planner","text":"task 42: post due Friday","entities":["task-42"]}'
api remember '{"session_id":"writer","text":"task 42: post drafted","entities":["task-42"]}'
# ... "stale_writes":[{"entity":"task-42","seen":2,"latest":4,"by":"planner"}]
```

Shadow mode saves the write and reports it. To refuse instead, set `guard = "protect"` in
`baid.toml` and reload; `planner` has not read task 42 since `writer` changed it:

```bash
curl -s -X POST localhost:7071/reload                          # "updated":["demo"]
api remember '{"session_id":"planner","text":"task 42: post moved to Monday","entities":["task-42"]}'
# {"error":{"code":"stale_write",...,"stale_writes":[{"by":"writer",...}]}}  (HTTP 409)
api recall   '{"session_id":"planner","query":"task 42"}'
api remember '{"session_id":"planner","text":"task 42: post moved to Monday","entities":["task-42"]}'
curl -s localhost:7071/metrics | grep '^baid_stale_writes'     # total 2, refused 1
```

The admin listener (`/metrics`, `/reload`, `/flush`, `/undo`, the audit log) stays on 127.0.0.1:7071.
Next: point a tenant at Neo4j or S3 ([Configuration](#configuration)), use the
[Python SDK](python/README.md) or [`baid mcp`](#from-an-mcp-client), and watch it on the
Grafana dashboards ([deploy/](deploy/README.md#baid-itself)). Release binaries are on the
GitHub releases page once a version is tagged ([RELEASING.md](RELEASING.md)). To run it for
real (systemd, TLS, monitoring, alerts), see [docs/production.md](docs/production.md).

## Memory safety

### The problem

Two agents read task 42 at version 3. Agent A writes version 4. Agent B, still working from
version 3, writes its own version 4 and A's change is gone. Nothing fails, nobody is told, and
the team's memory now says something no agent intended. The more agents share a store, the
more often this happens: in BAiD's own demo on Neo4j, 50 agents making 500 updates to 5
tasks lost 488 to 490 of them; with BAiD in protect mode, none (`docs/demo-neo4j.md`).

### How BAiD catches it

```text
 Agent (session "planner")          BAiD                               Your store
   recall("task 42") ─────────▶  ledger: planner saw task-42 @ #17  ──▶  read
   remember(..., entities=[task-42])
                       ─────────▶  task-42 newest write #19 by "coder"
                                   #19 > #17 and by someone else: STALE
                                   shadow:  apply, return stale_writes ──▶ write
                                   protect: refuse, 409 stale_write
```

- **Two calls.** Agents `recall` (read) and `remember` (write). Each agent run uses its own
  `session_id`. `DELETE /v1/sessions/{id}` ends a session.
- **Write numbers.** BAiD gives every write a number per tenant, in the order writes are
  recorded (ADR-011); a reserved write gets its number when it is reserved (ADR-017).
- **The ledger.** For each session, BAiD keeps the newest write number of each entity it has
  seen, on recall and on its own writes. For each entity, it keeps the newest write and which
  session made it.
- **The check.** On `remember`, each entity in `entities` is checked. If another session wrote
  it after this session last saw it, the write is stale. Entities in `based_on` (what the fact
  relied on without being about it) are checked the same way and reported as `stale_reads`.
- **The `guard` setting**, per tenant:
  - `off`: no check.
  - `shadow` (default): the write goes through. Stale entities come back in `stale_writes` /
    `stale_reads`, are logged, and are counted (`baid_stale_writes_total`,
    `baid_stale_reads_total`).
  - `protect`: the write is refused with HTTP 409 `stale_write`, listing what changed and which
    session changed it. It is not retryable as is: the agent recalls those entities, rebuilds
    the fact, then writes again. Refusals are counted (`baid_stale_writes_refused_total`).

Writes the check cannot cover are reported in `unchecked` and counted
(`baid_unchecked_writes_total`). Every counter is exported in Prometheus format on the admin
listener: `curl http://127.0.0.1:7071/metrics`.

The counters say how many; the audit log (ADR-016) says which writes, on which entities, by
which sessions. With `[audit] dir` set, each write the check found something about is one
JSON line in `<dir>/<tenant>/<YYYY-MM-DD>.jsonl` (no fact text), kept for `retention` days.
Read it on the admin listener or from the files:

```bash
curl "http://127.0.0.1:7071/audit/acme/report?from=2026-12-01&to=2026-12-07"  # per day, top entities and sessions
curl "http://127.0.0.1:7071/audit/acme/events?from=2026-12-07"                # the raw lines (NDJSON)
baid audit report --tenant acme --from 2026-12-01 --dir /var/lib/baid/audit    # server down, or copied files
```

**Why and undo** ([ADR-020](docs/adr/020-why-and-undo.md)). BAiD keeps a bounded history
of recent writes in memory (`history_max_records` per tenant, since BAiD last started):
`GET /v1/entities/{entity}/history` shows who wrote an entity and what each writer had seen,
so a stale write leads to the write it missed (also `why` in the SDK and the MCP bridge).
An operator can then undo a stale `remember` on the admin listener: deleting its item makes
the teammate's fact it buried the newest again. A delete cannot be reversed; the answer
carries the item's text, the only copy left.

```bash
curl -X POST http://127.0.0.1:7071/undo/acme -d '{"node":"7f9c...","dry_run":true}'  # what it would remove, and what came after
curl -X POST http://127.0.0.1:7071/undo/acme -d '{"node":"7f9c..."}'                 # 409 undo_conflict if later writes built on it
```

Undo refuses (`undo_conflict`) when later writes were made by sessions that had seen the
write, when the history no longer holds it, or while a teammate's write to its entities is
in flight; `"force":true` goes ahead and records what it went over. Store-wrapper writes have
no undo.

### What it does not catch

Details in [ADR-012](docs/adr/012-guard-stale-writes-shadow.md):

- entities the session never read through BAiD, and writes that name no entities (these are
  reported in `unchecked` and counted, so you can see how much of your traffic was checked);
- writes that bypass BAiD and go straight to the store;
- in protect mode, two writes whose checks both run within one store round trip, unless
  the first reserved its write (ADR-017): a `remember` does while the guard is on, and
  a store wrapper's check does when it asks to (the SDK's LangGraph wrapper does by
  default);
- dependencies the agent relied on but did not name in `based_on`.

The ledger lives in the BAiD process's memory: it starts empty after a restart, and each
tenant must be served by one BAiD process.

### Two ways to reach your store

- **Proxy.** Agents call BAiD over HTTP or MCP; BAiD reads and writes the
  store through an adapter (Neo4j, S3, in-memory) and checks every write inline.
- **Wrapper (ADR-014).** The SDK wraps the store client your agents already use; today, a
  LangGraph store. The wrapper reads and writes your store itself and tells BAiD what it
  read and what it is about to write. BAiD is never inline on production writes in this mode.

### From an MCP client

`baid mcp` serves two tools, `recall` and `remember`, and a read-only `why` (who wrote an
entity and what they had seen, [ADR-020](docs/adr/020-why-and-undo.md)) to any MCP client
that launches local servers, and forwards each call to a running BAiD as one session
([ADR-019](docs/adr/019-mcp-server.md)). The API key comes from `BAID_API_KEY` only; logs go
to stderr.

```json
{
  "mcpServers": {
    "baid": {
      "command": "baid",
      "args": ["mcp", "--url", "http://localhost:7070", "--session", "planner"],
      "env": { "BAID_API_KEY": "<the tenant's API key>" }
    }
  }
}
```

The model reads plain text. In shadow mode a stale write is saved with a note:

```text
Saved (id 9f2c...).

Note: acme changed after you last read it (by coder-4be1a07c9d2e). Your fact was saved
anyway: recall acme and check it still holds.
```

In protect mode it is refused as a tool error that says what to do instead: `Not saved:
acme changed after you last read it (by coder-4be1a07c9d2e). Recall acme, rebuild the fact
from what it says now, then call remember again.` Give each agent its own `baid mcp`:
agents behind one bridge share one session, and BAiD cannot tell them apart.

Clients that connect to a URL use the same tools at `/mcp` on the public listener
(Streamable HTTP). Each request carries the tenant's API key and names the agent in a
`BAiD-Session` header, which is required and used as given, so give each agent its own
name:

```json
{
  "mcpServers": {
    "baid": {
      "type": "http",
      "url": "http://localhost:7070/mcp",
      "headers": {
        "Authorization": "Bearer <the tenant's API key>",
        "BAiD-Session": "planner"
      }
    }
  }
}
```

The exact keys depend on the client; any client that sends custom headers works. `/mcp` keeps
no MCP session between requests: each tool call runs through the same `/v1` routes in
process, so the guard, audit log and metrics see it like any other call, and a BAiD session
ends when it has been idle for 30 minutes. Requests from web pages (with an `Origin` header)
are refused. The listener speaks plain HTTP: put it behind TLS before agents reach it over a
network.

## Memory acceleration

An agent loop looks like *think → recall → think → recall*. Every recall waits on a store
round trip, often for a question this or another session asked a moment ago, while the store
sits idle during the model's thinking time. BAiD uses that:

- **Cache hits.** BAiD checks tenant RAM first, then the optional NVMe cache. Concurrent
  misses on the same question share one backend call.
- **Packing.** Higher relevance comes first. Ties keep backend order. BAiD drops duplicate
  IDs and whitespace variants with the same source, timestamp and entity set. Oversized
  facts are skipped whole so a shorter one can still fit. Each recall repacks the raw
  result for its own `token_budget`, including on a cache hit. With the T29 shared counter
  (#164), `cl100k_base` counts each item's plain text without chat framing. If packing
  fails, the fallback charges one token per UTF-8 byte as a conservative upper bound.
  The admin scrape includes `baid_packed_tokens_total` and `baid_packed_dropped_total`.
- **Prefetch (experimental).** BAiD ranks likely searches and one-hop neighbourhoods.
  Background execution is opt-in and subject to per-tenant budgets (ADR-003).

### The cache never undoes a write

- After the store acknowledges a write, BAiD stamps the entities it touched with the write
  number. A cached result is refused if any entity it names or returns was stamped after its
  load began, so a slow read that started before a write never serves pre-write data.
- A session always sees its own writes.
- A write can *add* a result to another session's cached search (a new fact that now matches);
  other sessions see such additions within the tenant's TTL, the same bound as writes made
  outside BAiD. After changing the store outside BAiD, drop a tenant's cached results on the
  admin listener: `curl -X POST http://127.0.0.1:7071/flush/acme` (`/flush` for every
  tenant). Sessions and the stale-write ledger are kept, and a read already in flight cannot
  put its old result back.
- To find out whether something writes to the store behind BAiD's back, set a tenant's
  `freshness_sample` (say `0.01`): that share of cache hits is re-read from the store in the
  background and compared. A result the store contradicts is evicted, counted in
  `baid_stale_detected_total`, and logged with a suggestion to shorten the tenant's `ttl`.
  BAiD's own writes are never counted, and the probe makes one read attempt at most four
  at a time. Outcomes are in `baid_freshness_probes_total`.
- While the store times out or its circuit breaker is open, BAiD may answer from an entry that
  expired up to `stale_if_error` ago (default 30 s), marked `"cache": "stale"` with `age_ms`.
  The rules above still hold.

The same write numbers drive both jobs: they keep the cache from serving stale data and tell
BAiD when a write was made on a stale read.

## Fail open, and where it stops

A failure **inside** BAiD does not block your agents (ADR-009, ADR-013):

- a panic in the cache, index, packer or session tracker falls back to the store (a miss, no
  caching, an unpacked result), and a component that keeps failing is bypassed for a cooldown;
- if the stale-write check itself fails, the write goes ahead unchecked;
- if BAiD cannot record a write, that tenant's cache is bypassed until it has been flushed:
  slower, never wrong.

It stops there. A panic no inner guard catches returns HTTP 500. And when the BAiD process
itself is down or unreachable, an agent that calls BAiD over HTTP cannot read or write through
it. The SDK's plain client raises a clear error in that case; the store wrappers fall back to
the wrapped store and count those writes as unguarded (ADR-015).

`/readyz` says `degraded` (still 200) while a store's breaker is open or a tenant's cache is
bypassed; the admin listener's `/readyz` says which tenants and why.

## Repository layout

```text
crates/
  core/         baid-core: ids, cache keys, domain types, the traits, config, errors
  cache/        RAM and optional NVMe tiers, TTL, priorities, write checks
  session/      sessions, read-your-writes floor, the stale-write ledger
  invalidate/   entity → key index; evicts on writes
  adapters/     Bolt (Neo4j), S3, in-memory; retries, timeouts, circuit breaker
  exec/         single-flight loads and cancellable speculative reads
  pack/         rank, deduplicate and fit whole facts to a token budget
  predict/      class transitions, popularity and one-hop neighbourhood proposals
  server/       the `baid` binary: HTTP API, admin API, wiring; examples/guard_demo.rs, guard_overhead.rs
  memharness/   benchmark harness: datagen, loaders, trace replay and reports
  mcp/          MCP server: the recall, remember and why tools, over stdio (`baid mcp`) and at `/mcp`
  telemetry/    structured logging and optional OTLP/gRPC trace export
xtask/          repository checks (crate layering, cancellation of spawned tasks)
api/            OpenAPI contract for the HTTP API (the boundary with the SDK)
python/         Python SDK (`baid-sdk`, `import baid`): clients, sessions, LangGraph store wrapper, examples
deploy/         docker-compose for Neo4j, SeaweedFS (S3), Prometheus, Grafana
bench/          benchmark datasets, traces and published reports
docs/adr/       architecture decision records
docs/           build plans, demo, hand-off notes
```

Crates depend only on lower layers; `cargo xtask layers` enforces this in CI.

## Getting started (contributors)

Requirements: Rust stable 1.95 or newer (picked up from `rust-toolchain.toml`) and
[just](https://github.com/casey/just). Docker and
[cargo-deny](https://github.com/EmbarkStudios/cargo-deny) are needed for the live tests.

```bash
just check        # fmt, clippy -D warnings, layer and spawn rules, all tests
cargo xtask all   # just the repository rules
just deny         # licences, advisories, bans
just up           # local Neo4j, SeaweedFS (S3), Prometheus, Grafana
just test-live    # adapter and loader tests against the local stack
just load         # generate the small benchmark dataset and load it into Neo4j and S3

# the stale-write demo: agents sharing one memory, without the check, reporting, refusing
cargo run -p server --example guard_demo -- --mode off
cargo run -p server --example guard_demo -- --mode shadow
cargo run -p server --example guard_demo -- --mode protect
cargo run -p server --example guard_demo -- --mode protect --audit-dir target/audit  # + audit log check

# what the guard costs: time added per call (in process and over HTTP), memory per session
cargo run --release -p server --example guard_overhead

# run the server against a config (each tenant's API key comes from its api_key_env)
cargo run -p server -- -c baid.toml check-config            # add --connect to reach every store
cargo run -p server -- -c baid.toml

# the MCP server for one agent, against that server
BAID_API_KEY=... cargo run -p server -- mcp --session planner
```

See [deploy/](deploy/README.md) for the local stack, [bench/](bench/README.md) for the
datasets and [docs/demo-neo4j.md](docs/demo-neo4j.md) for the demo on Neo4j.

## Configuration

One TOML file, layered under `BAID_*` environment variables and command-line flags, validated
before the server binds a port. Secrets are never written in the file; `*_env` fields name the
variable that holds them.

```toml
[server]
listen = "0.0.0.0:7070"
admin_listen = "127.0.0.1:7071"

[cache]
ram_bytes = "2GiB"
# nvme_dir = "/var/lib/baid/cache"  # set to enable disk spill
# nvme_bytes = "20GiB"              # shared across tenants, minimum 64 MiB

[audit]                 # optional: the audit log is off unless dir is set
dir = "/var/lib/baid/audit"
retention = "30d"       # whole days, 1d-400d

[[tenants]]
id = "acme"
api_key_env = "BAID_KEY_ACME"
adapter = "bolt"
adapter_url = "bolt://neo4j:7687"
adapter_user_env = "NEO4J_USER"
adapter_password_env = "NEO4J_PASSWORD"
guard = "shadow"        # stale writes: off | shadow | protect
ttl = "5m"              # hard upper bound on cache staleness
stale_if_error = "30s"  # serve expired entries this long while the store fails (max 120s)
reservation_ttl = "30s" # store wrappers: an unreported reserved write expires after this (1s-10m)
freshness_sample = 0    # share of cache hits re-read to find writes made outside BAiD (0-1, 0 = off)

[tenants.prefetch]
enabled = true          # track session gaps and propose searches and neighbourhoods
k = 4                   # candidates per recall
calls_per_second = 20   # refill rate per tenant, fractional rates are allowed
max_concurrent = 4      # speculative reads per tenant
safety_margin = "150ms"
min_useful_window = "50ms"
```

### Optional NVMe cache

Set `cache.nvme_dir` to a private local directory and restart BAiD. Only one process
can open its `baid-nvme` subdirectory at a time. The files contain unencrypted
memory content. Use an encrypted volume where required. Flush discards references
to cached records. Bytes may remain on disk until overwritten.

When RAM fills, BAiD spills evicted demand entries to disk. Unused prefetches and
entries of about 4 MiB or more stay RAM-only. Each tenant can track one spilled key
per KiB of configured tenant RAM. The index and foyer buffers use additional memory.
Disk hits return to RAM with the original expiry and write dependencies. A restart
starts cold because the write log is process-local. Monitor `baid_nvme_hits_total`
on the admin listener. This includes reads served by the pending write buffer.

### Reloading without a restart

Send `SIGHUP`, or `curl -X POST http://127.0.0.1:7071/reload` on the admin listener (the only
way on Windows). BAiD re-reads the file and the environment and applies the `tenants`
section: tenants are added and removed, and changed settings apply from the next request
with the cache kept. A changed adapter, URL, backend timeout or credentials gives the tenant
a new backend and flushes its cache; a changed `ram_bytes` empties its tier. The answer says
which tenants changed how. A reload is all or nothing: if the file, a secret or a backend is
refused, nothing changes. `[server]`, `[cache]`, `[telemetry]` and `[audit]` still need a
restart (the answer lists them under `ignored`). The process environment is fixed at start,
so to rotate an API key point `api_key_env` at another variable that was set when BAiD
started.

### Experimental prefetch

Run `baid serve --execute-prefetch` to let enabled tenants fetch predictions in the
background. By default the server only makes proposals. The first recall has no timing
sample. Later recalls can start a read if the estimated gap leaves at least 50 ms after
the margin with these defaults. A new recall, session end, idle expiry, deadline or
shutdown cancels unfinished work. Background reads never count as an agent seeing a fact.

An enabled tenant learns which query classes follow each other and which are
popular. Counts halve every 64 eligible answers. The model holds hashed classes
only, with up to 256 source classes, 16 successors each and 64 popular classes.
A transition scores `count / (largest count in its row + 1)`. Popularity uses
the same rule with a 0.7 discount. The strongest score per cache key competes
with neighbourhoods under the same confidence threshold and candidate limit.

Even in proposal-only mode, an enabled session keeps up to 16 recent searches in
RAM, including text and filters. Each example is limited to 4 KiB of text and
filter strings and 64 labels. A class can propose only that session's latest
matching example, preserving the exact filters and item limit. A stale response,
cache bypass or oversized example breaks the chain. Session end, idle expiry or
a recall with tenant prefetch disabled drops the window. A new backend epoch
cannot reuse earlier examples.

A session's own `remember` makes every entry cached before it unservable for that
session (read your writes), even entries the write did not touch. With execution on,
an acknowledged write therefore reloads up to `k` of the session's distinct recent
searches in the think time that follows. A reload replaces only an entry loaded
before the write, goes through the same write-log checks as any fill, and counts in
the usual fill, use and waste metrics.

`baid_transition_candidates_total`, `baid_popularity_candidates_total` and
`baid_neighbour_candidates_total` count winning proposals before execution.
An exact search fill can serve a later ordinary recall.

The admin `/metrics` endpoint exposes `baid_prefetch_in_flight` and
`baid_prefetch_tasks_total` by outcome. A stored entry is a low-priority cache fill.
After an exact miss, a search with entity filters can consult up to eight
fresh one-hop entries for the same tenant and adapter. A `partial` reply
contains at least one packed fact from a neighbourhood. Only the entries
that supplied visible facts earn credit. The derived search inherits the
oldest input age and earliest expiry. A zero staleness limit skips reuse.

The memory backend searches complete neighbourhoods locally and looks up
uncovered entities. Bolt keeps Lucene selection and ranking, then skips
payloads and relationship reads for known fact IDs. S3 keeps the listing
and skips matching object reads. Memory and S3 fall back for label filters.
These paths assume immutable fact IDs. Background execution can add traffic,
and a partial hit can still require a backend call.

The admin scrape counts each accepted speculative RAM fill once in
`baid_prefetch_fills_total`. Its first successful promotion by a demand read increments
`baid_prefetch_used_total`. A replacement, eviction, flush or tenant removal before
promotion increments `baid_prefetch_wasted_total`. A delayed hit cannot promote a
replacement. Entries still awaiting either outcome appear in `baid_prefetch_pending`,
including expired entries retained for stale fallback.

`baid_prefetch_precision_ratio` is used divided by fills. `baid_prefetch_waste_ratio`
is wasted divided by fills. Both start at zero and include pending fills in the
denominator. These totals survive tenant reloads and reset on process restart.

Each tenant starts with one second of credit, rounded up to a whole call and capped
at `max_concurrent`. A speculative read spends one token when it starts and gets one
adapter attempt. Cache skips cost nothing. Across tenants, at most 64 speculative tasks
can run at once. Override that limit with `--prefetch-max-in-flight N` alongside
`--execute-prefetch`. Excess work is dropped immediately. Three consecutive failures
or missed deadlines pause that tenant for 30 seconds. Foreground reads keep their
normal retries and never wait for a speculative slot.

Track actual starts in `baid_prefetch_starts_total` and refusals in
`baid_prefetch_tasks_total` with states `rate_limited`, `global_busy` and `paused`.

## Documentation

- [Build plan](docs/guard-build-plan.md): current tracks (memory safety, SDK, acceleration),
  tasks and decisions
- [Earlier build plan](docs/build-plan.md): tasks T01-T18 and the design gaps table
- [Architecture decisions](docs/adr): start with ADR-013 (direction), ADR-012 (stale writes),
  ADR-014 (how BAiD reaches your store) and ADR-003 (prefetch)
- [Contributing](CONTRIBUTING.md): branches, pull requests, code rules
- [Running in production](docs/production.md): config and secrets, systemd, TLS, monitoring and
  alerts, rolling out the guard, day two operations
- [Releasing](RELEASING.md): server binaries from a `vX.Y.Z` tag, and the nightly run
- [Security](SECURITY.md): report issues privately; tenant isolation bugs are security bugs

## Licence

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
