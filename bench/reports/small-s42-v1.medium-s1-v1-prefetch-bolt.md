# small-s42-v1.medium-s1-v1 — mode `prefetch` on `bolt`

## Setup

| | |
|---|---|
| git | `b1cbfcbf30ca1f4f325577a3bcd12f48ced0fd56` |
| os | macos aarch64 |
| started | 2026-12-19T19:50:25.218634Z |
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
| client: BAiD executable blake3 | 97a0d50ea19ef05f3d02813191fcd692dc9adb32fb6d4ad758a9458c431c3f7e |
| client: RAM / TTL per tenant | 256 MiB / 300 s |
| client: backend timeout | 30 s |

## Cache responses

| measured run | hits | misses |
|---|---|---|
| 1 | 206 | 2330 |
| 2 | 206 | 2330 |
| 3 | 206 | 2330 |

## Speculative reads after draining each pass

| measured run | starts | fills | used | wasted | pending |
|---|---|---|---|---|---|
| 1 | 4197 | 4197 | 0 | 3281 | 916 |
| 2 | 4211 | 4211 | 0 | 3295 | 916 |
| 3 | 4223 | 4222 | 0 | 3302 | 920 |

## Realised locality (measured on the trace)

Exact repeats within a session 22.16%, across sessions 0.51%; neighbour moves 64.80%; distinct entities per session 7.25 (p95 11); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 129.3 ms | 120.8 ms – 132.2 ms | 120.8 ms, 132.2 ms, 129.3 ms |
| memory wait per task, p95 | 235.5 ms | 217.2 ms – 238.2 ms | 217.2 ms, 238.2 ms, 235.5 ms |
| memory wait per task, mean | 136.0 ms | 132.5 ms – 140.7 ms | 132.5 ms, 140.7 ms, 136.0 ms |
| recall wait per task, p50 | 110.2 ms | 100.3 ms – 111.0 ms | 100.3 ms, 111.0 ms, 110.2 ms |
| recall wait per task, p95 | 203.7 ms | 178.2 ms – 208.2 ms | 178.2 ms, 203.7 ms, 208.2 ms |
| recall wait per task, mean | 114.6 ms | 103.5 ms – 117.8 ms | 103.5 ms, 117.8 ms, 114.6 ms |
| tokens per task, p50 | 3441 | 3441 – 3441 | 3441, 3441, 3441 |
| tokens per task, p95 | 7788 | 7788 – 7788 | 7788, 7788, 7788 |
| tokens per task, mean | 3761 | 3761 – 3761 | 3761, 3761, 3761 |
| recall latency, p50 | 11.8 ms | 11.1 ms – 12.2 ms | 11.1 ms, 12.2 ms, 11.8 ms |
| recall latency, p95 | 29.5 ms | 27.7 ms – 30.9 ms | 27.7 ms, 30.9 ms, 29.5 ms |
| recall latency, p99 | 44.1 ms | 39.2 ms – 44.6 ms | 39.2 ms, 44.6 ms, 44.1 ms |
| remember latency, p50 | 9.0 ms | 8.7 ms – 9.1 ms | 8.7 ms, 9.1 ms, 9.0 ms |
| remember latency, p95 | 20.6 ms | 20.4 ms – 23.5 ms | 23.5 ms, 20.6 ms, 20.4 ms |
| remember latency, p99 | 39.2 ms | 37.4 ms – 77.3 ms | 77.3 ms, 37.4 ms, 39.2 ms |
| HTTP calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 136.8 ms / 237.5 ms | 12.0 ms / 31.9 ms / 46.6 ms | 3441 | 210913.4 ms | 323 s |
| 1 | 300 | 2536 | 578 | 0 | 120.8 ms / 217.2 ms | 11.1 ms / 27.7 ms / 39.2 ms | 3441 | 210721.2 ms | 323 s |
| 2 | 300 | 2536 | 578 | 0 | 132.2 ms / 238.2 ms | 12.2 ms / 30.9 ms / 44.6 ms | 3441 | 210887.1 ms | 323 s |
| 3 | 300 | 2536 | 578 | 0 | 129.3 ms / 235.5 ms | 11.8 ms / 29.5 ms / 44.1 ms | 3441 | 210710.4 ms | 323 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 57 |
| run 1 | 578 | 578 | 68 |
| run 2 | 578 | 578 | 57 |
| run 3 | 578 | 578 | 55 |
| end | 578 | 578 | 56 |

## Assumptions

- Loopback HTTP with tenant prefetch and --execute-prefetch enabled. The stale-write guard and stale-if-error are disabled. Background reads drain after the final request, outside memory wait.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- A fresh BAiD process starts each pass with an empty RAM cache and idempotency table.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are the packed token counts returned by BAiD. Calls count HTTP requests issued by the replay client. Concurrent misses can share a backend load.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
