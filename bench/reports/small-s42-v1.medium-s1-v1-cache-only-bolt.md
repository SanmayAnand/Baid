# small-s42-v1.medium-s1-v1 — mode `cache-only` on `bolt`

## Setup

| | |
|---|---|
| git | `8259b8fb88fb15e5177111081b4ca3471cb73a65` |
| os | macos aarch64 |
| started | 2026-12-14T06:21:21.397755Z |
| dataset | `small-s42-v1` (blake3 `13b104714478f79e`) |
| trace | `small-s42-v1.medium-s1-v1` (blake3 `1d85c8acdbaf5c92`) |
| profile | `medium` v1: accounts Popularity, repeat 25, neighbour 50, account 25, anywhere 0 |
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
| 1 | 208 | 2328 |
| 2 | 209 | 2327 |
| 3 | 210 | 2326 |

## Realised locality (measured on the trace)

Exact repeats within a session 22.16%, across sessions 0.51%; neighbour moves 64.80%; distinct entities per session 7.25 (p95 11); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 153.4 ms | 142.6 ms – 172.9 ms | 172.9 ms, 142.6 ms, 153.4 ms |
| memory wait per task, p95 | 622.1 ms | 332.8 ms – 635.8 ms | 622.1 ms, 635.8 ms, 332.8 ms |
| memory wait per task, mean | 190.9 ms | 174.1 ms – 230.7 ms | 230.7 ms, 190.9 ms, 174.1 ms |
| recall wait per task, p50 | 121.6 ms | 109.5 ms – 141.0 ms | 141.0 ms, 109.5 ms, 121.6 ms |
| recall wait per task, p95 | 262.7 ms | 234.3 ms – 334.8 ms | 334.8 ms, 234.3 ms, 262.7 ms |
| recall wait per task, mean | 135.4 ms | 120.9 ms – 169.9 ms | 169.9 ms, 120.9 ms, 135.4 ms |
| tokens per task, p50 | 3441 | 3439 – 3441 | 3439, 3441, 3441 |
| tokens per task, p95 | 7788 | 7788 – 7788 | 7788, 7788, 7788 |
| tokens per task, mean | 3762 | 3761 – 3762 | 3762, 3761, 3762 |
| recall latency, p50 | 12.5 ms | 9.9 ms – 13.5 ms | 13.5 ms, 9.9 ms, 12.5 ms |
| recall latency, p95 | 41.7 ms | 31.0 ms – 51.7 ms | 51.7 ms, 31.0 ms, 41.7 ms |
| recall latency, p99 | 76.5 ms | 62.1 ms – 130.8 ms | 130.8 ms, 62.1 ms, 76.5 ms |
| remember latency, p50 | 9.2 ms | 8.8 ms – 9.8 ms | 9.2 ms, 8.8 ms, 9.8 ms |
| remember latency, p95 | 97.5 ms | 38.2 ms – 98.0 ms | 98.0 ms, 97.5 ms, 38.2 ms |
| remember latency, p99 | 674.5 ms | 346.8 ms – 829.7 ms | 674.5 ms, 829.7 ms, 346.8 ms |
| HTTP calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 148.7 ms / 321.0 ms | 12.3 ms / 39.9 ms / 57.7 ms | 3441 | 211294.0 ms | 323 s |
| 1 | 300 | 2536 | 578 | 0 | 172.9 ms / 622.1 ms | 13.5 ms / 51.7 ms / 130.8 ms | 3439 | 215854.2 ms | 328 s |
| 2 | 300 | 2536 | 578 | 0 | 142.6 ms / 635.8 ms | 9.9 ms / 31.0 ms / 62.1 ms | 3441 | 212666.0 ms | 325 s |
| 3 | 300 | 2536 | 578 | 0 | 153.4 ms / 332.8 ms | 12.5 ms / 41.7 ms / 76.5 ms | 3441 | 212296.5 ms | 324 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 22 |
| run 1 | 578 | 578 | 28 |
| run 2 | 578 | 578 | 28 |
| run 3 | 578 | 578 | 32 |
| end | 578 | 578 | 33 |

## Assumptions

- Cache-only requests use the public recall and remember APIs over loopback HTTP. Prefetch, the stale-write guard and stale-if-error are disabled.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- A fresh BAiD process starts each pass with an empty RAM cache and idempotency table.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are the packed token counts returned by BAiD. Calls count HTTP requests issued by the replay client. Concurrent misses can share a backend load.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
