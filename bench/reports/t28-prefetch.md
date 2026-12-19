# T28 prefetch replay on Neo4j

**Only low locality reached the 50% target against the historical direct baseline.**
Across 30,432 measured recalls, the server started 49,506 speculative reads and
admitted 49,500 fills. **No later request used any of them.** Reuse of prefetched
data cannot explain the timing differences.

## Memory wait per task

Values are milliseconds. Each cell is the median of three per-run percentiles.
Wait includes recalls and remembers. The target compares unrounded p50 with
`off`. The individual reports also show mean wait and run-to-run spread.

| Profile | Direct p50 | Cache only p50 | Prefetch p50 | Reduction vs direct | Halved | Direct p95 | Cache only p95 | Prefetch p95 |
|---|---:|---:|---:|---:|---|---:|---:|---:|
| [uniform](small-s42-v1.uniform-s1-v1-prefetch-bolt.md) | 192.8 | 292.3 | 141.2 | 26.8% | no | 336.9 | 522.1 | 232.1 |
| [low](small-s42-v1.low-s1-v1-prefetch-bolt.md) | 592.8 | 162.6 | 143.0 | 75.9% | yes | 1587.5 | 310.1 | 235.2 |
| [medium](small-s42-v1.medium-s1-v1-prefetch-bolt.md) | 185.6 | 153.4 | 129.4 | 30.3% | no | 338.0 | 622.2 | 235.6 |
| [high](small-s42-v1.high-s1-v1-prefetch-bolt.md) | 237.5 | 142.4 | 121.6 | 48.8% | no | 443.2 | 247.9 | 218.5 |

## Background work and answers

Counts cover three measured passes per profile. The two ID columns give exact
ordered matches with the original direct answers out of 7,608 successful pairs
each. HTTP hits include ordinary cache hits. Only a first demand promotion counts
as a used fill. A pending fill was still resident at the last scrape.

| Paired results | Starts | Fills | Used | Wasted | Pending | HTTP hits | Cache only IDs | Prefetch IDs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| [uniform](small-s42-v1.uniform-s1-v1-prefetch-comparison-bolt.json) | 11091 | 11091 | 0 | 5116 | 5975 | 6 | 5041 | 5025 |
| [low](small-s42-v1.low-s1-v1-prefetch-comparison-bolt.json) | 13566 | 13563 | 0 | 9610 | 3953 | 223 | 4847 | 4848 |
| [medium](small-s42-v1.medium-s1-v1-prefetch-comparison-bolt.json) | 12631 | 12630 | 0 | 9878 | 2752 | 618 | 4765 | 4761 |
| [high](small-s42-v1.high-s1-v1-prefetch-comparison-bolt.json) | 12218 | 12216 | 0 | 9544 | 2672 | 1043 | 4767 | 4770 |

The predictor issues one-hop neighbourhood queries. Ordinary recalls look up
search keys. The engine currently has no path for using a neighbourhood entry
to answer part of that search. T31 covers this gap. Of the 49,500 fills,
34,148 left unused and 15,352 were still pending.

The original direct replay has no text digests. Packing, concurrent writes and
recreated storage IDs can all affect ordered ID agreement. These counts alone
cannot establish answer equivalence or identify stale answers.

## Reproduction and limits

The [benchmark instructions](https://github.com/SoumaCloud/BAiD/blob/5f0217f4573d4cac57eb7e2d8117fa8fe3946509/bench/README.md#t28-prefetch-replay) describe the CLI
and both Lean checks. The release build came from
[the measured revision](https://github.com/SoumaCloud/BAiD/commit/b1cbfcbf30ca1f4f325577a3bcd12f48ced0fd56).
All four fixed `small-s42-v1` traces ran serially on Apple Silicon against
Neo4j 5.26.0, on a copy of the original seeded store. Each profile had one
discarded warm-up and three cold-server passes at real think time, with 300
sessions per pass and a concurrency cap of 32. All 37,368 measured foreground
requests succeeded.

Rust and Lean checked the raw timing, counters and paired answers. The archived
T19 direct and T20 cache-only runs used the same trace hashes, data and settings
on earlier revisions. Local checks overlapped parts of the uniform and low runs. Host load,
backend state and intervening code changes can affect these comparisons.
