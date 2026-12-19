# small-s42-v1.low-s1-v1 — mode `prefetch` on `bolt`

## Setup

| | |
|---|---|
| git | `b1cbfcbf30ca1f4f325577a3bcd12f48ced0fd56` |
| os | macos aarch64 |
| started | 2026-12-19T19:28:49.748917Z |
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
| client: BAiD executable blake3 | 97a0d50ea19ef05f3d02813191fcd692dc9adb32fb6d4ad758a9458c431c3f7e |
| client: RAM / TTL per tenant | 256 MiB / 300 s |
| client: backend timeout | 30 s |

## Cache responses

| measured run | hits | misses |
|---|---|---|
| 1 | 74 | 2462 |
| 2 | 75 | 2461 |
| 3 | 74 | 2462 |

## Speculative reads after draining each pass

| measured run | starts | fills | used | wasted | pending |
|---|---|---|---|---|---|
| 1 | 4531 | 4530 | 0 | 3201 | 1329 |
| 2 | 4523 | 4522 | 0 | 3205 | 1317 |
| 3 | 4512 | 4511 | 0 | 3204 | 1307 |

## Realised locality (measured on the trace)

Exact repeats within a session 8.48%, across sessions 0.12%; neighbour moves 28.31%; distinct entities per session 8.82 (p95 13); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 143.0 ms | 137.3 ms – 152.1 ms | 137.3 ms, 143.0 ms, 152.1 ms |
| memory wait per task, p95 | 235.2 ms | 230.7 ms – 313.9 ms | 230.7 ms, 235.2 ms, 313.9 ms |
| memory wait per task, mean | 145.9 ms | 142.3 ms – 187.0 ms | 142.3 ms, 145.9 ms, 187.0 ms |
| recall wait per task, p50 | 118.2 ms | 112.9 ms – 123.2 ms | 112.9 ms, 123.2 ms, 118.2 ms |
| recall wait per task, p95 | 210.4 ms | 203.1 ms – 234.1 ms | 203.1 ms, 210.4 ms, 234.1 ms |
| recall wait per task, mean | 125.6 ms | 120.5 ms – 125.7 ms | 120.5 ms, 125.7 ms, 125.6 ms |
| tokens per task, p50 | 2977 | 2977 – 2977 | 2977, 2977, 2977 |
| tokens per task, p95 | 6239 | 6239 – 6244 | 6239, 6239, 6244 |
| tokens per task, mean | 3291 | 3291 – 3291 | 3291, 3291, 3291 |
| recall latency, p50 | 12.5 ms | 11.9 ms – 12.5 ms | 11.9 ms, 12.5 ms, 12.5 ms |
| recall latency, p95 | 32.3 ms | 31.5 ms – 33.3 ms | 32.3 ms, 33.3 ms, 31.5 ms |
| recall latency, p99 | 44.6 ms | 43.4 ms – 45.1 ms | 43.4 ms, 44.6 ms, 45.1 ms |
| remember latency, p50 | 9.2 ms | 8.6 ms – 10.8 ms | 9.2 ms, 8.6 ms, 10.8 ms |
| remember latency, p95 | 21.3 ms | 20.7 ms – 50.1 ms | 21.3 ms, 20.7 ms, 50.1 ms |
| remember latency, p99 | 35.5 ms | 33.9 ms – 569.2 ms | 33.9 ms, 35.5 ms, 569.2 ms |
| HTTP calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 130.3 ms / 223.4 ms | 11.7 ms / 31.7 ms / 38.9 ms | 2977 | 210747.7 ms | 323 s |
| 1 | 300 | 2536 | 578 | 0 | 137.3 ms / 230.7 ms | 11.9 ms / 32.3 ms / 43.4 ms | 2977 | 210841.5 ms | 323 s |
| 2 | 300 | 2536 | 578 | 0 | 143.0 ms / 235.2 ms | 12.5 ms / 33.3 ms / 44.6 ms | 2977 | 210788.1 ms | 323 s |
| 3 | 300 | 2536 | 578 | 0 | 152.1 ms / 313.9 ms | 12.5 ms / 31.5 ms / 45.1 ms | 2977 | 210942.5 ms | 324 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 82 |
| run 1 | 578 | 578 | 69 |
| run 2 | 578 | 578 | 51 |
| run 3 | 578 | 578 | 48 |
| end | 578 | 578 | 157 |

## Assumptions

- Loopback HTTP with tenant prefetch and --execute-prefetch enabled. The stale-write guard and stale-if-error are disabled. Background reads drain after the final request, outside memory wait.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- A fresh BAiD process starts each pass with an empty RAM cache and idempotency table.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are the packed token counts returned by BAiD. Calls count HTTP requests issued by the replay client. Concurrent misses can share a backend load.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
