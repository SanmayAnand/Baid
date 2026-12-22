# small-s42-v1.high-s1-v1 — mode `cache-only` on `bolt`

## Setup

| | |
|---|---|
| git | `7979b0b0ec0802fb4195e89d49eeb2f28ea450ce` |
| os | macos aarch64 |
| started | 2026-12-21T13:56:49.571428Z |
| dataset | `small-s42-v1` (blake3 `13b104714478f79e`) |
| trace | `small-s42-v1.high-s1-v1` (blake3 `0348f88747295590`) |
| profile | `high` v1: accounts Popularity, repeat 40, neighbour 50, account 10, anywhere 0 |
| runs | 3 measured, after one discarded warm-up pass |
| time scale | 1.000x |
| sessions at once | 32 |
| backend: version | 5.26.0 |
| backend: db.transaction.timeout | 30s |
| backend: server.memory.pagecache.size | 512m |
| client: transport | loopback HTTP |
| client: BAiD executable blake3 | 018162b6c3390c6d93594bd70eb5f98681e079e6a059bb983d9a7c2933fb29f4 |
| client: RAM / TTL per tenant | 256 MiB / 300 s |
| client: backend timeout | 30 s |

## Cache responses

| measured run | hits | misses |
|---|---|---|
| 1 | 348 | 2188 |
| 2 | 347 | 2189 |
| 3 | 351 | 2185 |

## Realised locality (measured on the trace)

Exact repeats within a session 34.70%, across sessions 0.16%; neighbour moves 65.56%; distinct entities per session 6.59 (p95 10); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 170.5 ms | 166.2 ms – 170.8 ms | 170.5 ms, 166.2 ms, 170.8 ms |
| memory wait per task, p95 | 286.2 ms | 283.9 ms – 309.6 ms | 286.2 ms, 283.9 ms, 309.6 ms |
| memory wait per task, mean | 178.8 ms | 176.2 ms – 184.9 ms | 178.8 ms, 176.2 ms, 184.9 ms |
| recall wait per task, p50 | 144.3 ms | 142.7 ms – 149.7 ms | 142.7 ms, 144.3 ms, 149.7 ms |
| recall wait per task, p95 | 259.4 ms | 259.1 ms – 269.8 ms | 259.1 ms, 259.4 ms, 269.8 ms |
| recall wait per task, mean | 153.6 ms | 152.9 ms – 160.9 ms | 153.6 ms, 152.9 ms, 160.9 ms |
| tokens per task, p50 | 4022 | 4022 – 4022 | 4022, 4022, 4022 |
| tokens per task, p95 | 9639 | 9639 – 9639 | 9639, 9639, 9639 |
| tokens per task, mean | 4496 | 4496 – 4496 | 4496, 4496, 4496 |
| recall latency, p50 | 19.6 ms | 19.5 ms – 20.4 ms | 19.5 ms, 19.6 ms, 20.4 ms |
| recall latency, p95 | 32.1 ms | 32.1 ms – 34.3 ms | 32.1 ms, 32.1 ms, 34.3 ms |
| recall latency, p99 | 36.4 ms | 36.4 ms – 45.2 ms | 36.4 ms, 36.4 ms, 45.2 ms |
| remember latency, p50 | 12.2 ms | 11.8 ms – 12.7 ms | 12.7 ms, 11.8 ms, 12.2 ms |
| remember latency, p95 | 17.4 ms | 16.1 ms – 18.4 ms | 18.4 ms, 16.1 ms, 17.4 ms |
| remember latency, p99 | 22.3 ms | 19.5 ms – 23.8 ms | 22.3 ms, 19.5 ms, 23.8 ms |
| HTTP calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 172.6 ms / 296.1 ms | 20.0 ms / 32.2 ms / 37.8 ms | 4022 | 211260.4 ms | 323 s |
| 1 | 300 | 2536 | 578 | 0 | 170.5 ms / 286.2 ms | 19.5 ms / 32.1 ms / 36.4 ms | 4022 | 211184.9 ms | 323 s |
| 2 | 300 | 2536 | 578 | 0 | 166.2 ms / 283.9 ms | 19.6 ms / 32.1 ms / 36.4 ms | 4022 | 211149.9 ms | 323 s |
| 3 | 300 | 2536 | 578 | 0 | 170.8 ms / 309.6 ms | 20.4 ms / 34.3 ms / 45.2 ms | 4022 | 211254.9 ms | 323 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 12 |
| run 1 | 578 | 578 | 52 |
| run 2 | 578 | 578 | 35 |
| run 3 | 578 | 578 | 32 |
| end | 578 | 578 | 46 |

## Assumptions

- Cache-only requests use the public recall and remember APIs over loopback HTTP. Prefetch, the stale-write guard and stale-if-error are disabled.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- A fresh BAiD process starts each pass with an empty RAM cache and idempotency table.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are the packed token counts returned by BAiD. Calls count HTTP requests issued by the replay client. Concurrent misses can share a backend load.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
