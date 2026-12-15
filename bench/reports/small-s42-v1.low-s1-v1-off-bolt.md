# small-s42-v1.low-s1-v1 — mode `off` on `bolt`

## Setup

| | |
|---|---|
| git | `ca5cb32950547bc6a2626391cb7dbdb42c719399` |
| os | macos aarch64 |
| started | 2026-12-13T10:07:19.939954Z |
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
| memory wait per task, p50 | 592.8 ms | 220.2 ms – 791.9 ms | 791.9 ms, 592.8 ms, 220.2 ms |
| memory wait per task, p95 | 1587.5 ms | 428.8 ms – 1731.5 ms | 1731.5 ms, 1587.5 ms, 428.8 ms |
| memory wait per task, mean | 704.7 ms | 234.2 ms – 842.7 ms | 842.7 ms, 704.7 ms, 234.2 ms |
| recall wait per task, p50 | 509.1 ms | 186.6 ms – 674.9 ms | 674.9 ms, 509.1 ms, 186.6 ms |
| recall wait per task, p95 | 1342.0 ms | 382.1 ms – 1493.8 ms | 1493.8 ms, 1342.0 ms, 382.1 ms |
| recall wait per task, mean | 612.9 ms | 205.0 ms – 728.3 ms | 728.3 ms, 612.9 ms, 205.0 ms |
| tokens per task, p50 | 2977 | 2977 – 2977 | 2977, 2977, 2977 |
| tokens per task, p95 | 6239 | 6239 – 6239 | 6239, 6239, 6239 |
| tokens per task, mean | 3291 | 3291 – 3291 | 3291, 3291, 3291 |
| recall latency, p50 | 41.4 ms | 20.0 ms – 53.2 ms | 53.2 ms, 41.4 ms, 20.0 ms |
| recall latency, p95 | 231.1 ms | 61.9 ms – 264.1 ms | 264.1 ms, 231.1 ms, 61.9 ms |
| recall latency, p99 | 425.3 ms | 94.6 ms – 428.2 ms | 428.2 ms, 425.3 ms, 94.6 ms |
| remember latency, p50 | 22.5 ms | 10.3 ms – 32.4 ms | 32.4 ms, 22.5 ms, 10.3 ms |
| remember latency, p95 | 128.3 ms | 33.5 ms – 218.4 ms | 218.4 ms, 128.3 ms, 33.5 ms |
| remember latency, p99 | 314.0 ms | 78.3 ms – 654.6 ms | 314.0 ms, 654.6 ms, 78.3 ms |
| backend calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 465.3 ms / 1084.9 ms | 33.5 ms / 155.8 ms / 226.4 ms | 2977 | 214482.8 ms | 327 s |
| 1 | 300 | 2536 | 578 | 0 | 791.9 ms / 1731.5 ms | 53.2 ms / 264.1 ms / 428.2 ms | 2977 | 216650.3 ms | 330 s |
| 2 | 300 | 2536 | 578 | 0 | 592.8 ms / 1587.5 ms | 41.4 ms / 231.1 ms / 425.3 ms | 2977 | 215598.8 ms | 329 s |
| 3 | 300 | 2536 | 578 | 0 | 220.2 ms / 428.8 ms | 20.0 ms / 61.9 ms / 94.6 ms | 2977 | 211636.1 ms | 324 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 423 | 423 | 1771 |
| run 1 | 578 | 578 | 108 |
| run 2 | 578 | 578 | 163 |
| run 3 | 578 | 578 | 81 |
| end | 578 | 578 | 97 |

## Assumptions

- Mode `off`: the agent calls the backend itself, through the adapters and `Resilient` with BAiD's defaults, sending exactly the query BAiD sends on a miss (`RecallRequest::backend_query`). BAiD is not involved.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- BAiD's cache is not involved in mode `off`; in later modes it is cold at the start of every run.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are `baid_core::estimate_tokens` (UTF-8 bytes / 4, rounded up) of every item returned, with no packing (G33). T29 moves to exact tiktoken counts.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
