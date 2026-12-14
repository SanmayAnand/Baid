# small-s42-v1.uniform-s1-v1 — mode `off` on `bolt`

## Setup

| | |
|---|---|
| git | `ca5cb32950547bc6a2626391cb7dbdb42c719399` |
| os | macos aarch64 |
| started | 2026-12-12T11:12:44.602408Z |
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
| memory wait per task, p50 | 192.8 ms | 164.8 ms – 229.5 ms | 164.8 ms, 192.8 ms, 229.5 ms |
| memory wait per task, p95 | 336.9 ms | 332.1 ms – 529.4 ms | 332.1 ms, 336.9 ms, 529.4 ms |
| memory wait per task, mean | 203.3 ms | 180.3 ms – 253.7 ms | 180.3 ms, 203.3 ms, 253.7 ms |
| recall wait per task, p50 | 176.0 ms | 142.5 ms – 202.1 ms | 142.5 ms, 176.0 ms, 202.1 ms |
| recall wait per task, p95 | 311.8 ms | 278.2 ms – 500.9 ms | 278.2 ms, 311.8 ms, 500.9 ms |
| recall wait per task, mean | 179.8 ms | 153.6 ms – 222.7 ms | 153.6 ms, 179.8 ms, 222.7 ms |
| tokens per task, p50 | 2760 | 2760 – 2760 | 2760, 2760, 2760 |
| tokens per task, p95 | 5703 | 5703 – 5703 | 5703, 5703, 5703 |
| tokens per task, mean | 2951 | 2950 – 2951 | 2950, 2951, 2951 |
| recall latency, p50 | 19.1 ms | 16.9 ms – 20.2 ms | 16.9 ms, 19.1 ms, 20.2 ms |
| recall latency, p95 | 47.5 ms | 43.2 ms – 66.3 ms | 43.2 ms, 47.5 ms, 66.3 ms |
| recall latency, p99 | 68.2 ms | 64.4 ms – 129.2 ms | 64.4 ms, 68.2 ms, 129.2 ms |
| remember latency, p50 | 10.3 ms | 10.2 ms – 10.7 ms | 10.2 ms, 10.3 ms, 10.7 ms |
| remember latency, p95 | 29.0 ms | 24.5 ms – 35.1 ms | 29.0 ms, 24.5 ms, 35.1 ms |
| remember latency, p99 | 114.3 ms | 36.5 ms – 118.3 ms | 118.3 ms, 36.5 ms, 114.3 ms |
| backend calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 163.0 ms / 287.4 ms | 15.1 ms / 39.0 ms / 57.1 ms | 2760 | 211007.8 ms | 323 s |
| 1 | 300 | 2536 | 578 | 0 | 164.8 ms / 332.1 ms | 16.9 ms / 43.2 ms / 64.4 ms | 2760 | 211022.7 ms | 323 s |
| 2 | 300 | 2536 | 578 | 0 | 192.8 ms / 336.9 ms | 19.1 ms / 47.5 ms / 68.2 ms | 2760 | 211271.9 ms | 324 s |
| 3 | 300 | 2536 | 578 | 0 | 229.5 ms / 529.4 ms | 20.2 ms / 66.3 ms / 129.2 ms | 2760 | 211931.3 ms | 324 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 1133 |
| run 1 | 578 | 578 | 151 |
| run 2 | 578 | 578 | 101 |
| run 3 | 578 | 578 | 69 |
| end | 578 | 578 | 174 |

## Assumptions

- Mode `off`: the agent calls the backend itself, through the adapters and `Resilient` with BAiD's defaults, sending exactly the query BAiD sends on a miss (`RecallRequest::backend_query`). BAiD is not involved.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- BAiD's cache is not involved in mode `off`; in later modes it is cold at the start of every run.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are `baid_core::estimate_tokens` (UTF-8 bytes / 4, rounded up) of every item returned, with no packing (G33). T29 moves to exact tiktoken counts.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
