# small-s42-v1.high-s1-v1 — mode `off` on `bolt`

## Setup

| | |
|---|---|
| git | `ca5cb32950547bc6a2626391cb7dbdb42c719399` |
| os | macos aarch64 |
| started | 2026-12-13T10:50:53.76886Z |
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
| memory wait per task, p50 | 237.5 ms | 210.5 ms – 240.9 ms | 210.5 ms, 237.5 ms, 240.9 ms |
| memory wait per task, p95 | 443.2 ms | 397.2 ms – 452.2 ms | 397.2 ms, 452.2 ms, 443.2 ms |
| memory wait per task, mean | 248.5 ms | 216.8 ms – 251.3 ms | 216.8 ms, 248.5 ms, 251.3 ms |
| recall wait per task, p50 | 216.6 ms | 189.9 ms – 220.4 ms | 189.9 ms, 216.6 ms, 220.4 ms |
| recall wait per task, p95 | 412.6 ms | 364.3 ms – 428.4 ms | 364.3 ms, 412.6 ms, 428.4 ms |
| recall wait per task, mean | 224.8 ms | 194.8 ms – 228.0 ms | 194.8 ms, 224.8 ms, 228.0 ms |
| tokens per task, p50 | 3445 | 3445 – 3445 | 3445, 3445, 3445 |
| tokens per task, p95 | 8066 | 8066 – 8066 | 8066, 8066, 8066 |
| tokens per task, mean | 3820 | 3820 – 3820 | 3820, 3820, 3820 |
| recall latency, p50 | 21.0 ms | 19.1 ms – 21.7 ms | 19.1 ms, 21.0 ms, 21.7 ms |
| recall latency, p95 | 61.6 ms | 55.0 ms – 63.8 ms | 55.0 ms, 63.8 ms, 61.6 ms |
| recall latency, p99 | 88.5 ms | 76.3 ms – 91.0 ms | 76.3 ms, 91.0 ms, 88.5 ms |
| remember latency, p50 | 9.6 ms | 9.4 ms – 10.1 ms | 9.4 ms, 9.6 ms, 10.1 ms |
| remember latency, p95 | 24.7 ms | 21.4 ms – 25.2 ms | 21.4 ms, 24.7 ms, 25.2 ms |
| remember latency, p99 | 37.2 ms | 36.9 ms – 47.6 ms | 37.2 ms, 47.6 ms, 36.9 ms |
| backend calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 183.7 ms / 351.8 ms | 17.9 ms / 48.7 ms / 69.1 ms | 3445 | 211280.4 ms | 323 s |
| 1 | 300 | 2536 | 578 | 0 | 210.5 ms / 397.2 ms | 19.1 ms / 55.0 ms / 76.3 ms | 3445 | 211355.1 ms | 324 s |
| 2 | 300 | 2536 | 578 | 0 | 237.5 ms / 452.2 ms | 21.0 ms / 63.8 ms / 91.0 ms | 3445 | 211822.7 ms | 324 s |
| 3 | 300 | 2536 | 578 | 0 | 240.9 ms / 443.2 ms | 21.7 ms / 61.6 ms / 88.5 ms | 3445 | 211744.0 ms | 324 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 39 |
| run 1 | 578 | 578 | 60 |
| run 2 | 578 | 578 | 63 |
| run 3 | 578 | 578 | 83 |
| end | 578 | 578 | 77 |

## Assumptions

- Mode `off`: the agent calls the backend itself, through the adapters and `Resilient` with BAiD's defaults, sending exactly the query BAiD sends on a miss (`RecallRequest::backend_query`). BAiD is not involved.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- BAiD's cache is not involved in mode `off`; in later modes it is cold at the start of every run.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are `baid_core::estimate_tokens` (UTF-8 bytes / 4, rounded up) of every item returned, with no packing (G33). T29 moves to exact tiktoken counts.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
