# small-s42-v1.medium-s1-v1 — mode `off` on `bolt`

## Setup

| | |
|---|---|
| git | `6ffcada87bc88ae314228fdcc290d2f1c640c757` |
| os | macos aarch64 |
| started | 2026-12-21T10:51:14.075743Z |
| dataset | `small-s42-v1` (blake3 `13b104714478f79e`) |
| trace | `small-s42-v1.medium-s1-v1` (blake3 `1d85c8acdbaf5c92`) |
| profile | `medium` v1: accounts Popularity, repeat 25, neighbour 50, account 25, anywhere 0 |
| runs | 3 measured, after one discarded warm-up pass |
| time scale | 1.000x |
| sessions at once | 32 |
| backend: version | 5.26.0 |
| backend: db.transaction.timeout | 30s |
| backend: server.memory.pagecache.size | 512m |
| client: deadline | 30 s |
| client: driver timeout | 10 s |

## Realised locality (measured on the trace)

Exact repeats within a session 22.16%, across sessions 0.51%; neighbour moves 64.80%; distinct entities per session 7.25 (p95 11); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 191.4 ms | 161.7 ms – 191.8 ms | 191.8 ms, 191.4 ms, 161.7 ms |
| memory wait per task, p95 | 674.0 ms | 256.6 ms – 1153.5 ms | 1153.5 ms, 674.0 ms, 256.6 ms |
| memory wait per task, mean | 245.4 ms | 162.7 ms – 352.4 ms | 352.4 ms, 245.4 ms, 162.7 ms |
| recall wait per task, p50 | 153.7 ms | 135.8 ms – 155.3 ms | 153.7 ms, 155.3 ms, 135.8 ms |
| recall wait per task, p95 | 535.9 ms | 234.9 ms – 948.4 ms | 948.4 ms, 535.9 ms, 234.9 ms |
| recall wait per task, mean | 203.7 ms | 137.9 ms – 285.2 ms | 285.2 ms, 203.7 ms, 137.9 ms |
| tokens per task, p50 | 4052 | 4052 – 4052 | 4052, 4052, 4052 |
| tokens per task, p95 | 8899 | 8899 – 8899 | 8899, 8899, 8899 |
| tokens per task, mean | 4428 | 4428 – 4428 | 4428, 4428, 4428 |
| recall latency, p50 | 14.9 ms | 14.6 ms – 15.6 ms | 14.6 ms, 15.6 ms, 14.9 ms |
| recall latency, p95 | 69.6 ms | 30.0 ms – 142.7 ms | 142.7 ms, 69.6 ms, 30.0 ms |
| recall latency, p99 | 176.4 ms | 34.6 ms – 275.7 ms | 275.7 ms, 176.4 ms, 34.6 ms |
| remember latency, p50 | 13.1 ms | 11.8 ms – 14.6 ms | 14.6 ms, 13.1 ms, 11.8 ms |
| remember latency, p95 | 56.4 ms | 20.3 ms – 100.1 ms | 100.1 ms, 56.4 ms, 20.3 ms |
| remember latency, p99 | 116.6 ms | 35.5 ms – 275.9 ms | 275.9 ms, 116.6 ms, 35.5 ms |
| backend calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 179.7 ms / 428.7 ms | 16.6 ms / 34.1 ms / 54.7 ms | 4052 | 211459.8 ms | 323 s |
| 1 | 300 | 2536 | 578 | 0 | 191.8 ms / 1153.5 ms | 14.6 ms / 142.7 ms / 275.7 ms | 4052 | 212322.4 ms | 325 s |
| 2 | 300 | 2536 | 578 | 0 | 191.4 ms / 674.0 ms | 15.6 ms / 69.6 ms / 176.4 ms | 4052 | 211909.1 ms | 324 s |
| 3 | 300 | 2536 | 578 | 0 | 161.7 ms / 256.6 ms | 14.9 ms / 30.0 ms / 34.6 ms | 4052 | 210928.5 ms | 323 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 4055 |
| run 1 | 578 | 578 | 84 |
| run 2 | 578 | 578 | 281 |
| run 3 | 578 | 578 | 37 |
| end | 578 | 578 | 36 |

## Assumptions

- Mode `off`: the agent calls the backend itself, through the adapters and `Resilient` with BAiD's defaults, sending exactly the query BAiD sends on a miss (`RecallRequest::backend_query`). BAiD is not involved.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- BAiD's cache is not involved in mode `off`; in later modes it is cold at the start of every run.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens count ordinary `cl100k_base` tokens separately for every item returned, with no packing or chat framing (G33).
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
