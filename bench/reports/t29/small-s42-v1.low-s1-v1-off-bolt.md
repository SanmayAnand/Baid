# small-s42-v1.low-s1-v1 — mode `off` on `bolt`

## Setup

| | |
|---|---|
| git | `6ffcada87bc88ae314228fdcc290d2f1c640c757` |
| os | macos aarch64 |
| started | 2026-12-19T21:38:49.051323Z |
| dataset | `small-s42-v1` (blake3 `13b104714478f79e`) |
| trace | `small-s42-v1.low-s1-v1` (blake3 `28997a3092d4d75d`) |
| profile | `low` v1: accounts Popularity, repeat 10, neighbour 20, account 40, anywhere 30 |
| runs | 3 measured, after one discarded warm-up pass |
| time scale | 1.000x |
| sessions at once | 32 |
| backend: version | 5.26.0 |
| backend: db.transaction.timeout | 30s |
| backend: server.memory.pagecache.size | 512m |
| client: deadline | 30 s |
| client: driver timeout | 10 s |

## Realised locality (measured on the trace)

Exact repeats within a session 8.48%, across sessions 0.12%; neighbour moves 28.31%; distinct entities per session 8.82 (p95 13); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 124.8 ms | 121.9 ms – 208.4 ms | 121.9 ms, 124.8 ms, 208.4 ms |
| memory wait per task, p95 | 302.0 ms | 213.9 ms – 2647.0 ms | 213.9 ms, 302.0 ms, 2647.0 ms |
| memory wait per task, mean | 172.2 ms | 137.5 ms – 649.5 ms | 137.5 ms, 172.2 ms, 649.5 ms |
| recall wait per task, p50 | 101.1 ms | 98.0 ms – 143.1 ms | 98.0 ms, 101.1 ms, 143.1 ms |
| recall wait per task, p95 | 205.4 ms | 174.0 ms – 325.0 ms | 174.0 ms, 205.4 ms, 325.0 ms |
| recall wait per task, mean | 109.7 ms | 102.4 ms – 164.5 ms | 102.4 ms, 109.7 ms, 164.5 ms |
| tokens per task, p50 | 3531 | 3531 – 3531 | 3531, 3531, 3531 |
| tokens per task, p95 | 7512 | 7512 – 7512 | 7512, 7512, 7512 |
| tokens per task, mean | 3882 | 3882 – 3882 | 3882, 3882, 3882 |
| recall latency, p50 | 10.7 ms | 10.4 ms – 16.5 ms | 10.4 ms, 10.7 ms, 16.5 ms |
| recall latency, p95 | 27.2 ms | 26.2 ms – 39.9 ms | 27.2 ms, 26.2 ms, 39.9 ms |
| recall latency, p99 | 45.4 ms | 37.2 ms – 73.9 ms | 37.2 ms, 45.4 ms, 73.9 ms |
| remember latency, p50 | 10.2 ms | 9.5 ms – 22.8 ms | 9.5 ms, 10.2 ms, 22.8 ms |
| remember latency, p95 | 37.5 ms | 24.3 ms – 1708.5 ms | 24.3 ms, 37.5 ms, 1708.5 ms |
| remember latency, p99 | 1051.6 ms | 71.9 ms – 6673.5 ms | 71.9 ms, 1051.6 ms, 6673.5 ms |
| backend calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 134.4 ms / 226.5 ms | 11.5 ms / 32.1 ms / 41.8 ms | 3531 | 210774.0 ms | 323 s |
| 1 | 300 | 2536 | 578 | 0 | 121.9 ms / 213.9 ms | 10.4 ms / 27.2 ms / 37.2 ms | 3531 | 210814.4 ms | 323 s |
| 2 | 300 | 2536 | 578 | 0 | 124.8 ms / 302.0 ms | 10.7 ms / 26.2 ms / 45.4 ms | 3531 | 210766.5 ms | 323 s |
| 3 | 300 | 2536 | 578 | 0 | 208.4 ms / 2647.0 ms | 16.5 ms / 39.9 ms / 73.9 ms | 3531 | 216502.6 ms | 328 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 193 |
| run 1 | 578 | 578 | 84 |
| run 2 | 578 | 578 | 82 |
| run 3 | 578 | 578 | 109 |
| end | 578 | 578 | 197 |

## Assumptions

- Mode `off`: the agent calls the backend itself, through the adapters and `Resilient` with BAiD's defaults, sending exactly the query BAiD sends on a miss (`RecallRequest::backend_query`). BAiD is not involved.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- BAiD's cache is not involved in mode `off`; in later modes it is cold at the start of every run.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens count ordinary `cl100k_base` tokens separately for every item returned, with no packing or chat framing (G33).
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
