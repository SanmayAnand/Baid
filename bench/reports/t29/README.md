# T29 ranked packing on Neo4j

**The four fixed traces show no meaningful token savings.** Direct reads returned
14,650,540 tokens and cache-only reads returned 14,650,538. All 30,432 measured
direct answers already fit their individual recall budgets. The two modes returned
the same item count in every paired recall. All 74,736 measured calls succeeded.

## Tokens per task and memory wait

Each cell shows the median of three per-run statistics. A task is one session.
The harness rounds each run's mean token count down to an integer. The totals
above sum raw charges before rounding. Direct and packed totals differed on 99
recalls, with fewer tokens on 53 packed recalls and more on 46.

| Profile | Direct p50 / p95 / mean tokens | Packed p50 / p95 / mean tokens | Direct p95 wait (ms) | Packed p95 wait (ms) |
|---|---:|---:|---:|---:|
| Uniform | [3,231 / 6,713 / 3,470](small-s42-v1.uniform-s1-v1-off-bolt.md) | [3,231 / 6,713 / 3,470](small-s42-v1.uniform-s1-v1-cache-only-bolt.md) | 255.6 | 311.8 |
| Low | [3,531 / 7,512 / 3,882](small-s42-v1.low-s1-v1-off-bolt.md) | [3,531 / 7,512 / 3,882](small-s42-v1.low-s1-v1-cache-only-bolt.md) | 302.1 | 306.2 |
| Medium | [4,052 / 8,899 / 4,428](small-s42-v1.medium-s1-v1-off-bolt.md) | [4,052 / 8,899 / 4,428](small-s42-v1.medium-s1-v1-cache-only-bolt.md) | 674.1 | 294.1 |
| High | [4,022 / 9,639 / 4,496](small-s42-v1.high-s1-v1-off-bolt.md) | [4,022 / 9,639 / 4,496](small-s42-v1.high-s1-v1-cache-only-bolt.md) | 301.0 | 286.3 |

Wait includes recalls and writes. The cache path also includes HTTP and server
work. Its p95 was higher for uniform and low locality. Run-to-run variation was
large, including a direct low-locality p95 range of 214 to 2,647 ms. These runs
cannot isolate the latency cost of ranking.

## Answer agreement

Each profile has 7,608 paired recalls. The last column counts ordered text
differences on cache hits. Content digests include order. Storage IDs can change
when the harness purges and recreates trace writes.

| Comparison | HTTP hits | Matching ordered IDs | Matching ordered texts | Text differences on hits |
|---|---:|---:|---:|---:|
| [Uniform](small-s42-v1.uniform-s1-v1-comparison-bolt.json) | 6 | 5,082 | 7,521 | 3 |
| [Low](small-s42-v1.low-s1-v1-comparison-bolt.json) | 229 | 4,875 | 7,534 | 2 |
| [Medium](small-s42-v1.medium-s1-v1-comparison-bolt.json) | 617 | 4,774 | 7,489 | 5 |
| [High](small-s42-v1.high-s1-v1-comparison-bolt.json) | 1,046 | 4,775 | 7,541 | 8 |

Ordered text matched on 30,085 of 30,432 pairs. Of the 347 differences,
329 were misses and 18 were hits. Comparing all three pairs of runs within each
mode also gave 550 differences for direct reads and 340 for cache-only reads,
each out of 30,432 comparisons. Concurrent writes and ordering can affect both.

Three trace positions had a stable digest within each mode but different digests
between modes in all three runs. In each case a cache hit repeated the prior
matching answer while the direct answer had changed.

| Profile | Session | Step | Budget | Earlier tokens | Direct tokens | Hit tokens |
|---|---:|---:|---:|---:|---:|---:|
| Uniform | 143 | 1 | 1,024 | 456 | 444 | 456 |
| Medium | 109 | 6 | 4,096 | 2,060 | 2,056 | 2,060 |
| High | 109 | 6 | 4,096 | 2,060 | 2,056 | 2,060 |

These are useful cases for a controlled write and invalidation test. The runs
have independent write schedules. Digests alone cannot establish staleness,
answer quality or the cause of a difference.

## Packing under pressure

A separate release probe used the first 200 distinct texts from the seeded
dataset. All 200 fit and summed to 4,643 tokens in Rust and Python tiktoken.
Three sets of 1,000 warm calls without concurrent compilation took 0.700–0.710 ms
at p50, 0.735–0.777 ms at p95 and 0.819–0.925 ms at p99. An earlier set during
compilation took 1.506 / 2.230 / 3.194 ms. The 3 ms target was exceeded at p99
under load. These are elapsed times measured by the [probe](../../../crates/pack/examples/packing.rs).

To exercise selection, a separate local test split all 10,000 seeded texts into
50 groups of 200. It assigned score `(index * 17) % 31`, a stale one-token hint
and budgets of 64, 128, 256, 512, 1,024 and 4,096. A Python reference using
tiktoken 0.14.0 checked all 300 packs for ordered IDs, per-item and total charges
and drop counts. All matched. Mean utilization ranged from 93.12% to 99.86%.
This synthetic stress test says nothing about relevance or production savings.

## Reproduction and limits

Both modes count ordinary `cl100k_base` tokens per item, excluding chat framing.
The [direct revision](https://github.com/SoumaCloud/BAiD/commit/6ffcada87bc88ae314228fdcc290d2f1c640c757)
includes the shared counter. The [cache-only revision](https://github.com/SoumaCloud/BAiD/commit/7979b0b0ec0802fb4195e89d49eeb2f28ea450ce)
also includes ranked packing. Keep earlier byte-estimate reports separate.

Use the [replay instructions](../../README.md) with a fresh output root and
these revisions. Both modes used the same trace hashes, Neo4j 5.26.0 settings
and seeded data on Apple Silicon. Each profile used real think time, 32 concurrent
sessions at most, a discarded warm-up and three measured passes of 300 sessions.
Direct and cache passes ran serially across different host sessions. Some local
checks overlapped direct runs. Interrupted attempts and a disk-full warm-up
were discarded. The affected profile restarted from the seeded store. No failed
pass contributed to the tables.

Rust regenerated each report and comparison from raw steps. Lean independently
checked the run summaries, paired results and every cache-only recall against its
trace budget. With raw files under `$root/raw` and the regenerated trace available,
check each profile from the repository root with the following command.

```sh
name=small-s42-v1.high-s1-v1
lean --run crates/memharness/tests/lean/RecallBudgets.lean "$root" \
  "bench/traces/$name/trace.jsonl" "bench/reports/t29/$name-cache-only-bolt.json"
```
