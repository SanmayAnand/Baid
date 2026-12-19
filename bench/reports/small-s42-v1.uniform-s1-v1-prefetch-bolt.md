# small-s42-v1.uniform-s1-v1 — mode `prefetch` on `bolt`

## Setup

| | |
|---|---|
| git | `b1cbfcbf30ca1f4f325577a3bcd12f48ced0fd56` |
| os | macos aarch64 |
| started | 2026-12-19T19:07:11.948288Z |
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
| client: BAiD executable blake3 | 97a0d50ea19ef05f3d02813191fcd692dc9adb32fb6d4ad758a9458c431c3f7e |
| client: RAM / TTL per tenant | 256 MiB / 300 s |
| client: backend timeout | 30 s |

## Cache responses

| measured run | hits | misses |
|---|---|---|
| 1 | 2 | 2534 |
| 2 | 2 | 2534 |
| 3 | 2 | 2534 |

## Speculative reads after draining each pass

| measured run | starts | fills | used | wasted | pending |
|---|---|---|---|---|---|
| 1 | 3716 | 3716 | 0 | 1725 | 1991 |
| 2 | 3679 | 3679 | 0 | 1697 | 1982 |
| 3 | 3696 | 3696 | 0 | 1694 | 2002 |

## Realised locality (measured on the trace)

Exact repeats within a session 0.00%, across sessions 0.12%; neighbour moves 0.36%; distinct entities per session 10.55 (p95 15); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 141.1 ms | 135.8 ms – 142.0 ms | 142.0 ms, 135.8 ms, 141.1 ms |
| memory wait per task, p95 | 232.1 ms | 230.8 ms – 651.9 ms | 651.9 ms, 230.8 ms, 232.1 ms |
| memory wait per task, mean | 144.0 ms | 141.7 ms – 286.8 ms | 286.8 ms, 141.7 ms, 144.0 ms |
| recall wait per task, p50 | 118.1 ms | 107.4 ms – 119.8 ms | 118.1 ms, 119.8 ms, 107.4 ms |
| recall wait per task, p95 | 207.5 ms | 188.9 ms – 262.5 ms | 262.5 ms, 207.5 ms, 188.9 ms |
| recall wait per task, mean | 120.7 ms | 112.8 ms – 131.8 ms | 131.8 ms, 120.7 ms, 112.8 ms |
| tokens per task, p50 | 2760 | 2760 – 2760 | 2760, 2760, 2760 |
| tokens per task, p95 | 5703 | 5703 – 5703 | 5703, 5703, 5703 |
| tokens per task, mean | 2951 | 2951 – 2951 | 2951, 2951, 2951 |
| recall latency, p50 | 11.9 ms | 11.4 ms – 12.0 ms | 12.0 ms, 11.9 ms, 11.4 ms |
| recall latency, p95 | 31.6 ms | 30.8 ms – 35.9 ms | 35.9 ms, 31.6 ms, 30.8 ms |
| recall latency, p99 | 44.2 ms | 40.3 ms – 66.0 ms | 66.0 ms, 44.2 ms, 40.3 ms |
| remember latency, p50 | 9.9 ms | 8.8 ms – 12.6 ms | 9.9 ms, 8.8 ms, 12.6 ms |
| remember latency, p95 | 36.5 ms | 20.2 ms – 68.7 ms | 68.7 ms, 20.2 ms, 36.5 ms |
| remember latency, p99 | 72.2 ms | 34.9 ms – 2842.7 ms | 2842.7 ms, 34.9 ms, 72.2 ms |
| HTTP calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 189.0 ms / 495.0 ms | 13.6 ms / 49.2 ms / 98.1 ms | 2760 | 211439.6 ms | 324 s |
| 1 | 300 | 2536 | 578 | 0 | 142.0 ms / 651.9 ms | 12.0 ms / 35.9 ms / 66.0 ms | 2760 | 212173.8 ms | 324 s |
| 2 | 300 | 2536 | 578 | 0 | 135.8 ms / 230.8 ms | 11.9 ms / 31.6 ms / 44.2 ms | 2760 | 210924.4 ms | 323 s |
| 3 | 300 | 2536 | 578 | 0 | 141.1 ms / 232.1 ms | 11.4 ms / 30.8 ms / 40.3 ms | 2760 | 210889.5 ms | 323 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 258 |
| run 1 | 578 | 578 | 275 |
| run 2 | 578 | 578 | 70 |
| run 3 | 578 | 578 | 305 |
| end | 578 | 578 | 107 |

## Assumptions

- Loopback HTTP with tenant prefetch and --execute-prefetch enabled. The stale-write guard and stale-if-error are disabled. Background reads drain after the final request, outside memory wait.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- A fresh BAiD process starts each pass with an empty RAM cache and idempotency table.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are the packed token counts returned by BAiD. Calls count HTTP requests issued by the replay client. Concurrent misses can share a backend load.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
