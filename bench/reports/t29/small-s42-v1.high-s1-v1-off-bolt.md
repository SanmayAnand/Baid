# small-s42-v1.high-s1-v1 — mode `off` on `bolt`

## Setup

| | |
|---|---|
| git | `6ffcada87bc88ae314228fdcc290d2f1c640c757` |
| os | macos aarch64 |
| started | 2026-12-21T11:39:01.124069Z |
| dataset | `small-s42-v1` (blake3 `13b104714478f79e`) |
| trace | `small-s42-v1.high-s1-v1` (blake3 `0348f88747295590`) |
| profile | `high` v1: accounts Popularity, repeat 40, neighbour 50, account 10, anywhere 0 |
| runs | 3 measured, after one discarded warm-up pass |
| time scale | 1.000x |
| sessions at once | 32 |
| backend: version | 5.26.0 |
| backend: db.transaction.timeout | 30s |
| backend: server.memory.pagecache.size | 512m |
| client: deadline | 30 s |
| client: driver timeout | 10 s |

## Realised locality (measured on the trace)

Exact repeats within a session 34.70%, across sessions 0.16%; neighbour moves 65.56%; distinct entities per session 6.59 (p95 10); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 175.1 ms | 172.0 ms – 176.0 ms | 172.0 ms, 175.1 ms, 176.0 ms |
| memory wait per task, p95 | 301.0 ms | 293.6 ms – 309.1 ms | 301.0 ms, 293.6 ms, 309.1 ms |
| memory wait per task, mean | 182.7 ms | 181.4 ms – 184.9 ms | 181.4 ms, 182.7 ms, 184.9 ms |
| recall wait per task, p50 | 148.7 ms | 147.9 ms – 153.0 ms | 148.7 ms, 153.0 ms, 147.9 ms |
| recall wait per task, p95 | 280.0 ms | 271.5 ms – 282.3 ms | 271.5 ms, 282.3 ms, 280.0 ms |
| recall wait per task, mean | 156.7 ms | 153.5 ms – 157.2 ms | 153.5 ms, 157.2 ms, 156.7 ms |
| tokens per task, p50 | 4022 | 4022 – 4022 | 4022, 4022, 4022 |
| tokens per task, p95 | 9639 | 9639 – 9639 | 9639, 9639, 9639 |
| tokens per task, mean | 4496 | 4496 – 4496 | 4496, 4496, 4496 |
| recall latency, p50 | 16.3 ms | 15.3 ms – 17.4 ms | 16.3 ms, 17.4 ms, 15.3 ms |
| recall latency, p95 | 34.0 ms | 33.1 ms – 35.4 ms | 34.0 ms, 33.1 ms, 35.4 ms |
| recall latency, p99 | 46.8 ms | 42.5 ms – 79.2 ms | 46.8 ms, 42.5 ms, 79.2 ms |
| remember latency, p50 | 12.3 ms | 11.2 ms – 12.6 ms | 12.6 ms, 12.3 ms, 11.2 ms |
| remember latency, p95 | 27.4 ms | 20.8 ms – 27.5 ms | 27.5 ms, 20.8 ms, 27.4 ms |
| remember latency, p99 | 49.3 ms | 43.0 ms – 99.6 ms | 49.3 ms, 43.0 ms, 99.6 ms |
| backend calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 178.5 ms / 288.3 ms | 15.5 ms / 33.3 ms / 47.2 ms | 4022 | 211281.3 ms | 323 s |
| 1 | 300 | 2536 | 578 | 0 | 172.0 ms / 301.0 ms | 16.3 ms / 34.0 ms / 46.8 ms | 4022 | 211158.7 ms | 323 s |
| 2 | 300 | 2536 | 578 | 0 | 175.1 ms / 293.6 ms | 17.4 ms / 33.1 ms / 42.5 ms | 4022 | 211128.2 ms | 323 s |
| 3 | 300 | 2536 | 578 | 0 | 176.0 ms / 309.1 ms | 15.3 ms / 35.4 ms / 79.2 ms | 4022 | 211023.8 ms | 323 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 1087 |
| run 1 | 578 | 578 | 351 |
| run 2 | 578 | 578 | 68 |
| run 3 | 578 | 578 | 95 |
| end | 578 | 578 | 60 |

## Assumptions

- Mode `off`: the agent calls the backend itself, through the adapters and `Resilient` with BAiD's defaults, sending exactly the query BAiD sends on a miss (`RecallRequest::backend_query`). BAiD is not involved.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- BAiD's cache is not involved in mode `off`; in later modes it is cold at the start of every run.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens count ordinary `cl100k_base` tokens separately for every item returned, with no packing or chat framing (G33).
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
