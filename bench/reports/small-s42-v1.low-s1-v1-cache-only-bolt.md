# small-s42-v1.low-s1-v1 — mode `cache-only` on `bolt`

## Setup

| | |
|---|---|
| git | `8259b8fb88fb15e5177111081b4ca3471cb73a65` |
| os | macos aarch64 |
| started | 2026-12-14T04:57:31.321814Z |
| dataset | `small-s42-v1` (blake3 `13b104714478f79e`) |
| trace | `small-s42-v1.low-s1-v1` (blake3 `28997a3092d4d75d`) |
| profile | `low` v1: accounts Popularity, repeat 10, neighbour 20, account 40, anywhere 30 |
| runs | 3 measured, after one discarded warm-up pass |
| time scale | 1.000x |
| sessions at once | 32 |
| backend: version | 5.26.0 |
| backend: db.transaction.timeout | 30s |
| backend: server.memory.pagecache.size | 512m |
| client: transport | loopback HTTP |
| client: BAiD executable blake3 | b953f233ebf1c12d1beb5883d1508dc1f3f5d3b276f2e525cbfc2b84671244c6 |
| client: RAM / TTL per tenant | 256 MiB / 300 s |
| client: backend timeout | 30 s |

## Cache responses

| measured run | hits | misses |
|---|---|---|
| 1 | 75 | 2461 |
| 2 | 74 | 2462 |
| 3 | 74 | 2462 |

## Realised locality (measured on the trace)

Exact repeats within a session 8.48%, across sessions 0.12%; neighbour moves 28.31%; distinct entities per session 8.82 (p95 13); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 162.5 ms | 154.5 ms – 170.9 ms | 162.5 ms, 154.5 ms, 170.9 ms |
| memory wait per task, p95 | 310.1 ms | 262.1 ms – 368.2 ms | 368.2 ms, 262.1 ms, 310.1 ms |
| memory wait per task, mean | 180.0 ms | 158.4 ms – 181.1 ms | 181.1 ms, 158.4 ms, 180.0 ms |
| recall wait per task, p50 | 141.3 ms | 137.3 ms – 150.2 ms | 141.3 ms, 137.3 ms, 150.2 ms |
| recall wait per task, p95 | 283.1 ms | 240.4 ms – 295.1 ms | 295.1 ms, 240.4 ms, 283.1 ms |
| recall wait per task, mean | 153.9 ms | 138.6 ms – 158.4 ms | 153.9 ms, 138.6 ms, 158.4 ms |
| tokens per task, p50 | 2977 | 2977 – 2977 | 2977, 2977, 2977 |
| tokens per task, p95 | 6239 | 6239 – 6244 | 6244, 6239, 6239 |
| tokens per task, mean | 3291 | 3291 – 3291 | 3291, 3291, 3291 |
| recall latency, p50 | 15.9 ms | 15.4 ms – 16.9 ms | 15.4 ms, 15.9 ms, 16.9 ms |
| recall latency, p95 | 44.3 ms | 40.9 ms – 45.8 ms | 45.8 ms, 40.9 ms, 44.3 ms |
| recall latency, p99 | 70.4 ms | 46.7 ms – 91.0 ms | 91.0 ms, 46.7 ms, 70.4 ms |
| remember latency, p50 | 9.1 ms | 8.6 ms – 9.3 ms | 9.3 ms, 8.6 ms, 9.1 ms |
| remember latency, p95 | 17.7 ms | 17.1 ms – 37.2 ms | 37.2 ms, 17.1 ms, 17.7 ms |
| remember latency, p99 | 31.3 ms | 24.6 ms – 85.0 ms | 85.0 ms, 24.6 ms, 31.3 ms |
| HTTP calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 147.0 ms / 316.7 ms | 14.5 ms / 43.8 ms / 67.7 ms | 2977 | 211112.9 ms | 323 s |
| 1 | 300 | 2536 | 578 | 0 | 162.5 ms / 368.2 ms | 15.4 ms / 45.8 ms / 91.0 ms | 2977 | 211130.7 ms | 323 s |
| 2 | 300 | 2536 | 578 | 0 | 154.5 ms / 262.1 ms | 15.9 ms / 40.9 ms / 46.7 ms | 2977 | 210940.9 ms | 323 s |
| 3 | 300 | 2536 | 578 | 0 | 170.9 ms / 310.1 ms | 16.9 ms / 44.3 ms / 70.4 ms | 2977 | 211241.5 ms | 323 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 21 |
| run 1 | 578 | 578 | 80 |
| run 2 | 578 | 578 | 41 |
| run 3 | 578 | 578 | 47 |
| end | 578 | 578 | 36 |

## Assumptions

- Cache-only requests use the public recall and remember APIs over loopback HTTP. Prefetch, the stale-write guard and stale-if-error are disabled.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- A fresh BAiD process starts each pass with an empty RAM cache and idempotency table.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are the packed token counts returned by BAiD. Calls count HTTP requests issued by the replay client. Concurrent misses can share a backend load.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
