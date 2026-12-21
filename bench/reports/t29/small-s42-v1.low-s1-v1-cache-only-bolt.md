# small-s42-v1.low-s1-v1 — mode `cache-only` on `bolt`

## Setup

| | |
|---|---|
| git | `7979b0b0ec0802fb4195e89d49eeb2f28ea450ce` |
| os | macos aarch64 |
| started | 2026-12-21T13:13:34.8622Z |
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
| client: BAiD executable blake3 | 018162b6c3390c6d93594bd70eb5f98681e079e6a059bb983d9a7c2933fb29f4 |
| client: RAM / TTL per tenant | 256 MiB / 300 s |
| client: backend timeout | 30 s |

## Cache responses

| measured run | hits | misses |
|---|---|---|
| 1 | 77 | 2459 |
| 2 | 75 | 2461 |
| 3 | 77 | 2459 |

## Realised locality (measured on the trace)

Exact repeats within a session 8.48%, across sessions 0.12%; neighbour moves 28.31%; distinct entities per session 8.82 (p95 13); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 188.1 ms | 185.5 ms – 190.8 ms | 188.1 ms, 185.5 ms, 190.8 ms |
| memory wait per task, p95 | 306.1 ms | 301.5 ms – 316.0 ms | 301.5 ms, 306.1 ms, 316.0 ms |
| memory wait per task, mean | 194.1 ms | 193.0 ms – 200.6 ms | 193.0 ms, 194.1 ms, 200.6 ms |
| recall wait per task, p50 | 162.9 ms | 160.9 ms – 168.3 ms | 160.9 ms, 162.9 ms, 168.3 ms |
| recall wait per task, p95 | 278.0 ms | 276.5 ms – 288.4 ms | 278.0 ms, 276.5 ms, 288.4 ms |
| recall wait per task, mean | 169.5 ms | 168.2 ms – 175.8 ms | 168.2 ms, 169.5 ms, 175.8 ms |
| tokens per task, p50 | 3531 | 3531 – 3531 | 3531, 3531, 3531 |
| tokens per task, p95 | 7512 | 7512 – 7512 | 7512, 7512, 7512 |
| tokens per task, mean | 3882 | 3882 – 3882 | 3882, 3882, 3882 |
| recall latency, p50 | 20.8 ms | 20.7 ms – 21.0 ms | 20.7 ms, 20.8 ms, 21.0 ms |
| recall latency, p95 | 31.9 ms | 31.6 ms – 33.3 ms | 31.6 ms, 31.9 ms, 33.3 ms |
| recall latency, p99 | 39.0 ms | 37.1 ms – 48.2 ms | 37.1 ms, 39.0 ms, 48.2 ms |
| remember latency, p50 | 12.8 ms | 12.5 ms – 12.8 ms | 12.8 ms, 12.8 ms, 12.5 ms |
| remember latency, p95 | 17.9 ms | 17.6 ms – 18.3 ms | 17.6 ms, 17.9 ms, 18.3 ms |
| remember latency, p99 | 21.5 ms | 21.2 ms – 28.3 ms | 21.2 ms, 21.5 ms, 28.3 ms |
| HTTP calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 185.3 ms / 314.1 ms | 21.1 ms / 31.8 ms / 37.7 ms | 3531 | 211328.7 ms | 323 s |
| 1 | 300 | 2536 | 578 | 0 | 188.1 ms / 301.5 ms | 20.7 ms / 31.6 ms / 37.1 ms | 3531 | 211319.5 ms | 323 s |
| 2 | 300 | 2536 | 578 | 0 | 185.5 ms / 306.1 ms | 20.8 ms / 31.9 ms / 39.0 ms | 3531 | 211224.3 ms | 323 s |
| 3 | 300 | 2536 | 578 | 0 | 190.8 ms / 316.0 ms | 21.0 ms / 33.3 ms / 48.2 ms | 3531 | 211368.1 ms | 323 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 30 |
| run 1 | 578 | 578 | 67 |
| run 2 | 578 | 578 | 49 |
| run 3 | 578 | 578 | 59 |
| end | 578 | 578 | 35 |

## Assumptions

- Cache-only requests use the public recall and remember APIs over loopback HTTP. Prefetch, the stale-write guard and stale-if-error are disabled.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- A fresh BAiD process starts each pass with an empty RAM cache and idempotency table.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are the packed token counts returned by BAiD. Calls count HTTP requests issued by the replay client. Concurrent misses can share a backend load.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
