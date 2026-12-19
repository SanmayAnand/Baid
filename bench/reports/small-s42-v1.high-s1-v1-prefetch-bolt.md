# small-s42-v1.high-s1-v1 — mode `prefetch` on `bolt`

## Setup

| | |
|---|---|
| git | `b1cbfcbf30ca1f4f325577a3bcd12f48ced0fd56` |
| os | macos aarch64 |
| started | 2026-12-19T20:11:58.5603Z |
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
| client: BAiD executable blake3 | 97a0d50ea19ef05f3d02813191fcd692dc9adb32fb6d4ad758a9458c431c3f7e |
| client: RAM / TTL per tenant | 256 MiB / 300 s |
| client: backend timeout | 30 s |

## Cache responses

| measured run | hits | misses |
|---|---|---|
| 1 | 346 | 2190 |
| 2 | 348 | 2188 |
| 3 | 349 | 2187 |

## Speculative reads after draining each pass

| measured run | starts | fills | used | wasted | pending |
|---|---|---|---|---|---|
| 1 | 4058 | 4057 | 0 | 3180 | 877 |
| 2 | 4078 | 4077 | 0 | 3183 | 894 |
| 3 | 4082 | 4082 | 0 | 3181 | 901 |

## Realised locality (measured on the trace)

Exact repeats within a session 34.70%, across sessions 0.16%; neighbour moves 65.56%; distinct entities per session 6.59 (p95 10); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 121.6 ms | 118.8 ms – 123.1 ms | 118.8 ms, 121.6 ms, 123.1 ms |
| memory wait per task, p95 | 218.5 ms | 200.0 ms – 257.9 ms | 200.0 ms, 218.5 ms, 257.9 ms |
| memory wait per task, mean | 129.1 ms | 120.8 ms – 145.3 ms | 120.8 ms, 129.1 ms, 145.3 ms |
| recall wait per task, p50 | 100.8 ms | 92.3 ms – 101.9 ms | 92.3 ms, 100.8 ms, 101.9 ms |
| recall wait per task, p95 | 188.4 ms | 171.4 ms – 197.7 ms | 171.4 ms, 188.4 ms, 197.7 ms |
| recall wait per task, mean | 108.6 ms | 99.8 ms – 115.3 ms | 99.8 ms, 108.6 ms, 115.3 ms |
| tokens per task, p50 | 3445 | 3445 – 3445 | 3445, 3445, 3445 |
| tokens per task, p95 | 8066 | 8066 – 8066 | 8066, 8066, 8066 |
| tokens per task, mean | 3820 | 3820 – 3820 | 3820, 3820, 3820 |
| recall latency, p50 | 11.1 ms | 11.0 ms – 11.5 ms | 11.0 ms, 11.5 ms, 11.1 ms |
| recall latency, p95 | 30.7 ms | 27.6 ms – 30.7 ms | 27.6 ms, 30.7 ms, 30.7 ms |
| recall latency, p99 | 43.1 ms | 37.8 ms – 49.0 ms | 37.8 ms, 43.1 ms, 49.0 ms |
| remember latency, p50 | 8.3 ms | 8.1 ms – 8.5 ms | 8.3 ms, 8.5 ms, 8.1 ms |
| remember latency, p95 | 19.0 ms | 18.8 ms – 19.5 ms | 19.5 ms, 18.8 ms, 19.0 ms |
| remember latency, p99 | 45.6 ms | 36.6 ms – 88.6 ms | 45.6 ms, 36.6 ms, 88.6 ms |
| HTTP calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 120.8 ms / 211.9 ms | 11.5 ms / 30.1 ms / 39.9 ms | 3445 | 210720.4 ms | 323 s |
| 1 | 300 | 2536 | 578 | 0 | 118.8 ms / 200.0 ms | 11.0 ms / 27.6 ms / 37.8 ms | 3445 | 210704.8 ms | 323 s |
| 2 | 300 | 2536 | 578 | 0 | 121.6 ms / 218.5 ms | 11.5 ms / 30.7 ms / 43.1 ms | 3445 | 210699.6 ms | 323 s |
| 3 | 300 | 2536 | 578 | 0 | 123.1 ms / 257.9 ms | 11.1 ms / 30.7 ms / 49.0 ms | 3445 | 210672.3 ms | 323 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 54 |
| run 1 | 578 | 578 | 54 |
| run 2 | 578 | 578 | 64 |
| run 3 | 578 | 578 | 54 |
| end | 578 | 578 | 67 |

## Assumptions

- Loopback HTTP with tenant prefetch and --execute-prefetch enabled. The stale-write guard and stale-if-error are disabled. Background reads drain after the final request, outside memory wait.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- A fresh BAiD process starts each pass with an empty RAM cache and idempotency table.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are the packed token counts returned by BAiD. Calls count HTTP requests issued by the replay client. Concurrent misses can share a backend load.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
