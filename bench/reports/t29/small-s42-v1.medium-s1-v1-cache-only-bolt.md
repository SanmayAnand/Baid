# small-s42-v1.medium-s1-v1 — mode `cache-only` on `bolt`

## Setup

| | |
|---|---|
| git | `7979b0b0ec0802fb4195e89d49eeb2f28ea450ce` |
| os | macos aarch64 |
| started | 2026-12-21T13:35:12.461302Z |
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
| client: BAiD executable blake3 | 018162b6c3390c6d93594bd70eb5f98681e079e6a059bb983d9a7c2933fb29f4 |
| client: RAM / TTL per tenant | 256 MiB / 300 s |
| client: backend timeout | 30 s |

## Cache responses

| measured run | hits | misses |
|---|---|---|
| 1 | 206 | 2330 |
| 2 | 206 | 2330 |
| 3 | 205 | 2331 |

## Realised locality (measured on the trace)

Exact repeats within a session 22.16%, across sessions 0.51%; neighbour moves 64.80%; distinct entities per session 7.25 (p95 11); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 180.6 ms | 174.6 ms – 184.8 ms | 184.8 ms, 180.6 ms, 174.6 ms |
| memory wait per task, p95 | 294.0 ms | 286.1 ms – 307.2 ms | 307.2 ms, 294.0 ms, 286.1 ms |
| memory wait per task, mean | 184.9 ms | 182.2 ms – 191.2 ms | 191.2 ms, 184.9 ms, 182.2 ms |
| recall wait per task, p50 | 153.6 ms | 152.2 ms – 156.8 ms | 156.8 ms, 153.6 ms, 152.2 ms |
| recall wait per task, p95 | 270.4 ms | 267.2 ms – 282.2 ms | 282.2 ms, 267.2 ms, 270.4 ms |
| recall wait per task, mean | 160.3 ms | 158.3 ms – 165.2 ms | 165.2 ms, 160.3 ms, 158.3 ms |
| tokens per task, p50 | 4052 | 4052 – 4052 | 4052, 4052, 4052 |
| tokens per task, p95 | 8899 | 8891 – 8899 | 8899, 8891, 8899 |
| tokens per task, mean | 4428 | 4428 – 4428 | 4428, 4428, 4428 |
| recall latency, p50 | 20.5 ms | 20.1 ms – 20.5 ms | 20.5 ms, 20.5 ms, 20.1 ms |
| recall latency, p95 | 31.4 ms | 30.6 ms – 33.1 ms | 33.1 ms, 31.4 ms, 30.6 ms |
| recall latency, p99 | 34.5 ms | 34.3 ms – 46.5 ms | 46.5 ms, 34.3 ms, 34.5 ms |
| remember latency, p50 | 12.8 ms | 12.4 ms – 13.0 ms | 13.0 ms, 12.8 ms, 12.4 ms |
| remember latency, p95 | 17.2 ms | 17.0 ms – 18.1 ms | 18.1 ms, 17.2 ms, 17.0 ms |
| remember latency, p99 | 21.5 ms | 19.7 ms – 33.8 ms | 33.8 ms, 19.7 ms, 21.5 ms |
| HTTP calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 180.2 ms / 291.7 ms | 20.5 ms / 32.1 ms / 35.5 ms | 4052 | 211236.7 ms | 323 s |
| 1 | 300 | 2536 | 578 | 0 | 184.8 ms / 307.2 ms | 20.5 ms / 33.1 ms / 46.5 ms | 4052 | 211307.5 ms | 323 s |
| 2 | 300 | 2536 | 578 | 0 | 180.6 ms / 294.0 ms | 20.5 ms / 31.4 ms / 34.3 ms | 4052 | 211287.5 ms | 323 s |
| 3 | 300 | 2536 | 578 | 0 | 174.6 ms / 286.1 ms | 20.1 ms / 30.6 ms / 34.5 ms | 4052 | 211267.5 ms | 323 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 13 |
| run 1 | 578 | 578 | 50 |
| run 2 | 578 | 578 | 30 |
| run 3 | 578 | 578 | 36 |
| end | 578 | 578 | 42 |

## Assumptions

- Cache-only requests use the public recall and remember APIs over loopback HTTP. Prefetch, the stale-write guard and stale-if-error are disabled.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- A fresh BAiD process starts each pass with an empty RAM cache and idempotency table.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are the packed token counts returned by BAiD. Calls count HTTP requests issued by the replay client. Concurrent misses can share a backend load.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
