# small-s42-v1.uniform-s1-v1 — mode `off` on `bolt`

## Setup

| | |
|---|---|
| git | `6ffcada87bc88ae314228fdcc290d2f1c640c757` |
| os | macos aarch64 |
| started | 2026-12-19T21:17:07.080109Z |
| dataset | `small-s42-v1` (blake3 `13b104714478f79e`) |
| trace | `small-s42-v1.uniform-s1-v1` (blake3 `7be1eb73fea9fda5`) |
| profile | `uniform` v1: accounts Uniform, repeat 0, neighbour 0, account 0, anywhere 100 |
| runs | 3 measured, after one discarded warm-up pass |
| time scale | 1.000x |
| sessions at once | 32 |
| backend: version | 5.26.0 |
| backend: db.transaction.timeout | 30s |
| backend: server.memory.pagecache.size | 512m |
| client: deadline | 30 s |
| client: driver timeout | 10 s |

## Realised locality (measured on the trace)

Exact repeats within a session 0.00%, across sessions 0.12%; neighbour moves 0.36%; distinct entities per session 10.55 (p95 15); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 145.8 ms | 140.7 ms – 154.7 ms | 154.7 ms, 140.7 ms, 145.8 ms |
| memory wait per task, p95 | 255.5 ms | 232.9 ms – 637.8 ms | 637.8 ms, 255.5 ms, 232.9 ms |
| memory wait per task, mean | 147.7 ms | 147.4 ms – 331.3 ms | 331.3 ms, 147.7 ms, 147.4 ms |
| recall wait per task, p50 | 117.6 ms | 107.3 ms – 125.7 ms | 117.6 ms, 107.3 ms, 125.7 ms |
| recall wait per task, p95 | 204.2 ms | 193.6 ms – 359.3 ms | 359.3 ms, 204.2 ms, 193.6 ms |
| recall wait per task, mean | 123.8 ms | 112.8 ms – 151.2 ms | 151.2 ms, 112.8 ms, 123.8 ms |
| tokens per task, p50 | 3231 | 3231 – 3231 | 3231, 3231, 3231 |
| tokens per task, p95 | 6713 | 6713 – 6713 | 6713, 6713, 6713 |
| tokens per task, mean | 3470 | 3470 – 3470 | 3470, 3470, 3470 |
| recall latency, p50 | 11.9 ms | 11.2 ms – 12.2 ms | 12.2 ms, 11.2 ms, 11.9 ms |
| recall latency, p95 | 32.8 ms | 28.8 ms – 46.6 ms | 46.6 ms, 28.8 ms, 32.8 ms |
| recall latency, p99 | 47.3 ms | 46.8 ms – 91.7 ms | 91.7 ms, 47.3 ms, 46.8 ms |
| remember latency, p50 | 10.4 ms | 10.0 ms – 12.3 ms | 12.3 ms, 10.4 ms, 10.0 ms |
| remember latency, p95 | 47.7 ms | 23.7 ms – 91.2 ms | 91.2 ms, 47.7 ms, 23.7 ms |
| remember latency, p99 | 93.9 ms | 39.3 ms – 3886.5 ms | 3886.5 ms, 93.9 ms, 39.3 ms |
| backend calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 151.3 ms / 567.1 ms | 12.2 ms / 46.4 ms / 93.2 ms | 3231 | 211251.0 ms | 326 s |
| 1 | 300 | 2536 | 578 | 0 | 154.7 ms / 637.8 ms | 12.2 ms / 46.6 ms / 91.7 ms | 3231 | 211062.6 ms | 325 s |
| 2 | 300 | 2536 | 578 | 0 | 140.7 ms / 255.5 ms | 11.2 ms / 28.8 ms / 47.3 ms | 3231 | 210721.5 ms | 323 s |
| 3 | 300 | 2536 | 578 | 0 | 145.8 ms / 232.9 ms | 11.9 ms / 32.8 ms / 46.8 ms | 3231 | 210993.0 ms | 323 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 1157 |
| run 1 | 578 | 578 | 195 |
| run 2 | 578 | 578 | 74 |
| run 3 | 578 | 578 | 71 |
| end | 578 | 578 | 71 |

## Assumptions

- Mode `off`: the agent calls the backend itself, through the adapters and `Resilient` with BAiD's defaults, sending exactly the query BAiD sends on a miss (`RecallRequest::backend_query`). BAiD is not involved.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- BAiD's cache is not involved in mode `off`; in later modes it is cold at the start of every run.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens count ordinary `cl100k_base` tokens separately for every item returned, with no packing or chat framing (G33).
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
