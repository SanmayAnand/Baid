# small-s42-v1.uniform-s1-v1 — mode `cache-only` on `bolt`

## Setup

| | |
|---|---|
| git | `7979b0b0ec0802fb4195e89d49eeb2f28ea450ce` |
| os | macos aarch64 |
| started | 2026-12-21T12:03:57.682203Z |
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
| client: BAiD executable blake3 | 018162b6c3390c6d93594bd70eb5f98681e079e6a059bb983d9a7c2933fb29f4 |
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
| memory wait per task, p50 | 201.2 ms | 168.7 ms – 203.3 ms | 168.7 ms, 203.3 ms, 201.2 ms |
| memory wait per task, p95 | 311.8 ms | 284.1 ms – 350.1 ms | 284.1 ms, 350.1 ms, 311.8 ms |
| memory wait per task, mean | 207.0 ms | 177.2 ms – 214.5 ms | 177.2 ms, 214.5 ms, 207.0 ms |
| recall wait per task, p50 | 179.3 ms | 147.3 ms – 179.4 ms | 147.3 ms, 179.4 ms, 179.3 ms |
| recall wait per task, p95 | 288.2 ms | 257.2 ms – 317.0 ms | 257.2 ms, 317.0 ms, 288.2 ms |
| recall wait per task, mean | 182.4 ms | 153.2 ms – 189.0 ms | 153.2 ms, 189.0 ms, 182.4 ms |
| tokens per task, p50 | 3231 | 3231 – 3231 | 3231, 3231, 3231 |
| tokens per task, p95 | 6713 | 6713 – 6713 | 6713, 6713, 6713 |
| tokens per task, mean | 3470 | 3470 – 3470 | 3470, 3470, 3470 |
| recall latency, p50 | 22.0 ms | 16.7 ms – 22.0 ms | 16.7 ms, 22.0 ms, 22.0 ms |
| recall latency, p95 | 33.0 ms | 31.5 ms – 36.0 ms | 31.5 ms, 36.0 ms, 33.0 ms |
| recall latency, p99 | 48.2 ms | 42.9 ms – 65.8 ms | 48.2 ms, 65.8 ms, 42.9 ms |
| remember latency, p50 | 12.2 ms | 11.3 ms – 12.5 ms | 11.3 ms, 12.2 ms, 12.5 ms |
| remember latency, p95 | 19.8 ms | 17.9 ms – 20.4 ms | 20.4 ms, 19.8 ms, 17.9 ms |
| remember latency, p99 | 32.8 ms | 22.5 ms – 36.5 ms | 36.5 ms, 32.8 ms, 22.5 ms |
| HTTP calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 241.1 ms / 946.0 ms | 20.6 ms / 88.9 ms / 362.5 ms | 3231 | 212521.9 ms | 325 s |
| 1 | 300 | 2536 | 578 | 0 | 168.7 ms / 284.1 ms | 16.7 ms / 31.5 ms / 48.2 ms | 3231 | 211133.6 ms | 323 s |
| 2 | 300 | 2536 | 578 | 0 | 203.3 ms / 350.1 ms | 22.0 ms / 36.0 ms / 65.8 ms | 3231 | 211493.0 ms | 324 s |
| 3 | 300 | 2536 | 578 | 0 | 201.2 ms / 311.8 ms | 22.0 ms / 33.0 ms / 42.9 ms | 3231 | 211493.8 ms | 323 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 220 |
| run 1 | 578 | 578 | 73 |
| run 2 | 578 | 578 | 60 |
| run 3 | 578 | 578 | 72 |
| end | 578 | 578 | 55 |

## Assumptions

- Cache-only requests use the public recall and remember APIs over loopback HTTP. Prefetch, the stale-write guard and stale-if-error are disabled.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- A fresh BAiD process starts each pass with an empty RAM cache and idempotency table.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are the packed token counts returned by BAiD. Calls count HTTP requests issued by the replay client. Concurrent misses can share a backend load.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
