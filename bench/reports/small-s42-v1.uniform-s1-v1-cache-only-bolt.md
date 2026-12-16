# small-s42-v1.uniform-s1-v1 — mode `cache-only` on `bolt`

## Setup

| | |
|---|---|
| git | `8259b8fb88fb15e5177111081b4ca3471cb73a65` |
| os | macos aarch64 |
| started | 2026-12-13T11:12:34.602418Z |
| dataset | `small-s42-v1` (blake3 `13b104714478f79e`) |
| trace | `small-s42-v1.uniform-s1-v1` (blake3 `7be1eb73fea9fda5`) |
| profile | `uniform` v1: accounts Uniform, repeat 0, neighbour 0, account 0, anywhere 100 |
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
| 1 | 2 | 2534 |
| 2 | 2 | 2534 |
| 3 | 2 | 2534 |

## Realised locality (measured on the trace)

Exact repeats within a session 0.00%, across sessions 0.12%; neighbour moves 0.36%; distinct entities per session 10.55 (p95 15); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 292.3 ms | 269.3 ms – 322.2 ms | 292.3 ms, 322.2 ms, 269.3 ms |
| memory wait per task, p95 | 522.1 ms | 472.0 ms – 574.2 ms | 574.2 ms, 522.1 ms, 472.0 ms |
| memory wait per task, mean | 312.8 ms | 278.3 ms – 323.8 ms | 312.8 ms, 323.8 ms, 278.3 ms |
| recall wait per task, p50 | 264.2 ms | 244.0 ms – 292.6 ms | 264.2 ms, 292.6 ms, 244.0 ms |
| recall wait per task, p95 | 503.6 ms | 437.0 ms – 533.3 ms | 533.3 ms, 503.6 ms, 437.0 ms |
| recall wait per task, mean | 283.1 ms | 252.8 ms – 296.3 ms | 283.1 ms, 296.3 ms, 252.8 ms |
| tokens per task, p50 | 2760 | 2760 – 2760 | 2760, 2760, 2760 |
| tokens per task, p95 | 5703 | 5703 – 5703 | 5703, 5703, 5703 |
| tokens per task, mean | 2951 | 2951 – 2951 | 2951, 2951, 2951 |
| recall latency, p50 | 26.6 ms | 24.0 ms – 28.6 ms | 26.6 ms, 28.6 ms, 24.0 ms |
| recall latency, p95 | 78.9 ms | 70.4 ms – 80.3 ms | 78.9 ms, 80.3 ms, 70.4 ms |
| recall latency, p99 | 110.9 ms | 98.9 ms – 121.5 ms | 121.5 ms, 110.9 ms, 98.9 ms |
| remember latency, p50 | 11.7 ms | 11.1 ms – 12.3 ms | 12.3 ms, 11.7 ms, 11.1 ms |
| remember latency, p95 | 30.6 ms | 26.8 ms – 35.4 ms | 35.4 ms, 30.6 ms, 26.8 ms |
| remember latency, p99 | 42.8 ms | 41.1 ms – 57.1 ms | 57.1 ms, 42.8 ms, 41.1 ms |
| HTTP calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 225.5 ms / 430.7 ms | 21.3 ms / 61.3 ms / 85.7 ms | 2760 | 211582.9 ms | 324 s |
| 1 | 300 | 2536 | 578 | 0 | 292.3 ms / 574.2 ms | 26.6 ms / 78.9 ms / 121.5 ms | 2760 | 212188.4 ms | 325 s |
| 2 | 300 | 2536 | 578 | 0 | 322.2 ms / 522.1 ms | 28.6 ms / 80.3 ms / 110.9 ms | 2760 | 212336.8 ms | 325 s |
| 3 | 300 | 2536 | 578 | 0 | 269.3 ms / 472.0 ms | 24.0 ms / 70.4 ms / 98.9 ms | 2760 | 212058.0 ms | 324 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 195 |
| run 1 | 578 | 578 | 72 |
| run 2 | 578 | 578 | 95 |
| run 3 | 578 | 578 | 82 |
| end | 578 | 578 | 51 |

## Assumptions

- Cache-only requests use the public recall and remember APIs over loopback HTTP. Prefetch, the stale-write guard and stale-if-error are disabled.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- A fresh BAiD process starts each pass with an empty RAM cache and idempotency table.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are the packed token counts returned by BAiD. Calls count HTTP requests issued by the replay client. Concurrent misses can share a backend load.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
