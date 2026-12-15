# small-s42-v1.medium-s1-v1 — mode `off` on `bolt`

## Setup

| | |
|---|---|
| git | `ca5cb32950547bc6a2626391cb7dbdb42c719399` |
| os | macos aarch64 |
| started | 2026-12-13T10:29:15.881648Z |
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
| memory wait per task, p50 | 185.5 ms | 184.6 ms – 192.8 ms | 192.8 ms, 184.6 ms, 185.5 ms |
| memory wait per task, p95 | 338.0 ms | 310.2 ms – 342.2 ms | 338.0 ms, 310.2 ms, 342.2 ms |
| memory wait per task, mean | 199.8 ms | 191.9 ms – 200.2 ms | 200.2 ms, 191.9 ms, 199.8 ms |
| recall wait per task, p50 | 164.4 ms | 162.7 ms – 171.1 ms | 171.1 ms, 162.7 ms, 164.4 ms |
| recall wait per task, p95 | 318.0 ms | 297.9 ms – 323.9 ms | 318.0 ms, 297.9 ms, 323.9 ms |
| recall wait per task, mean | 177.7 ms | 171.1 ms – 179.7 ms | 179.7 ms, 171.1 ms, 177.7 ms |
| tokens per task, p50 | 3441 | 3441 – 3441 | 3441, 3441, 3441 |
| tokens per task, p95 | 7788 | 7788 – 7788 | 7788, 7788, 7788 |
| tokens per task, mean | 3761 | 3761 – 3761 | 3761, 3761, 3761 |
| recall latency, p50 | 18.4 ms | 17.9 ms – 18.9 ms | 18.9 ms, 17.9 ms, 18.4 ms |
| recall latency, p95 | 48.3 ms | 46.4 ms – 49.4 ms | 48.3 ms, 46.4 ms, 49.4 ms |
| recall latency, p99 | 67.2 ms | 66.9 ms – 72.5 ms | 67.2 ms, 66.9 ms, 72.5 ms |
| remember latency, p50 | 9.0 ms | 9.0 ms – 9.4 ms | 9.0 ms, 9.0 ms, 9.4 ms |
| remember latency, p95 | 20.4 ms | 19.3 ms – 22.2 ms | 20.4 ms, 19.3 ms, 22.2 ms |
| remember latency, p99 | 33.4 ms | 29.8 ms – 36.3 ms | 29.8 ms, 33.4 ms, 36.3 ms |
| backend calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 185.6 ms / 307.8 ms | 18.2 ms / 45.1 ms / 61.1 ms | 3441 | 211172.6 ms | 323 s |
| 1 | 300 | 2536 | 578 | 0 | 192.8 ms / 338.0 ms | 18.9 ms / 48.3 ms / 67.2 ms | 3441 | 211182.1 ms | 324 s |
| 2 | 300 | 2536 | 578 | 0 | 184.6 ms / 310.2 ms | 17.9 ms / 46.4 ms / 66.9 ms | 3441 | 211262.3 ms | 323 s |
| 3 | 300 | 2536 | 578 | 0 | 185.5 ms / 342.2 ms | 18.4 ms / 49.4 ms / 72.5 ms | 3441 | 211440.3 ms | 323 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 58 |
| run 1 | 578 | 578 | 67 |
| run 2 | 578 | 578 | 82 |
| run 3 | 578 | 578 | 39 |
| end | 578 | 578 | 64 |

## Assumptions

- Mode `off`: the agent calls the backend itself, through the adapters and `Resilient` with BAiD's defaults, sending exactly the query BAiD sends on a miss (`RecallRequest::backend_query`). BAiD is not involved.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- BAiD's cache is not involved in mode `off`; in later modes it is cold at the start of every run.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are `baid_core::estimate_tokens` (UTF-8 bytes / 4, rounded up) of every item returned, with no packing (G33). T29 moves to exact tiktoken counts.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
