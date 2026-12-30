# bench/

Benchmark datasets, traces and published memharness reports. Raw run output goes in
`bench/raw/`, which is not committed.

## Datasets

`memharness datagen` writes a synthetic agent memory into `bench/datasets/<name>/`:

- `memories.jsonl`: one memory per line (tenant, text, entities, label, `as_of`, and a
  letters-only word unique to that memory). **Not committed**: it is regenerated from its
  seed.
- `manifest.json`: scale, seed, generator version, counts, and the blake3 hash of the JSONL.
  **Committed.** `datagen` refuses to overwrite a manifest with different output, and
  `memharness load` refuses a JSONL that does not match its manifest.

The name is `<scale>-s<seed>-v<generator version>`, and tenant ids are `<name>-<n>`, so
datasets never share tenants. Generation is a pure function of scale and seed on every
platform (SplitMix64, integer-only sampling); `crates/memharness/tests/datagen.rs` pins the
hash of the `tiny` dataset.

| Scale | Tenants | Memories per tenant | Entities | JSONL size | Generation |
|---|---|---|---|---|---|
| tiny | 2 | 100 | 160 | 52 KB | instant (tests) |
| small | 2 | 5,000 | 3,693 | 2.6 MB | 0.1 s |
| medium | 4 | 50,000 | 76,674 | 53 MB | 1.3 s |
| large | 8 | 250,000 | 788,480 | 526 MB | 18 s |

What the data looks like, and why, is documented in `crates/memharness/src/datagen.rs`.

## Loading

With the local stack up (`just up`) and **BAiD stopped**:

```sh
just load               # small, seed 42, into Neo4j and SeaweedFS, then --verify
just load medium 7      # another scale or seed
```

Loading writes straight to the backends through the adapters, bypassing BAiD's write log,
so a running BAiD could keep serving results it cached before the load. `memharness load`
refuses while anything listens on BAiD's ports (127.0.0.1:7070 and :7071); after flushing
BAiD's caches for the dataset's tenants, pass `--allow-running-baid`.

Each fact carries the idempotency key `load:<dataset>:<n>`: re-running a load, or resuming
one that failed, stores nothing twice. `--verify` samples rows and entities per tenant and
checks neighbourhoods, entity lookups, unique-word searches and tenant isolation against the
dataset, then prints what it checked.

The Bolt loader uses one transaction at a time with up to 128 facts per transaction.
Chunks split at tenant boundaries. Set `--bolt-batch-size` from 2 to 256 to tune it.
Use `--bolt-batch-size 1` to compare against individual writes. `--concurrency`
controls individual Bolt writes and S3 writes. Each run prints the number of
acknowledged batches and a digest of the row-to-node mapping. Compare digests on
repeat loads into the same database.

On Apple Silicon with Neo4j 5.26.0 and the seed-42 dataset, loading 10,000 facts
took 63.5 s with 16 individual writes in flight and 5.9 s with 128-row batches.
Each run started with an empty instance. A repeat of the batched load produced
the same acknowledgement digest. The medium dataset (200,000 facts) took 33.5 s
on the warmed instance. All three verification samples passed.

### Earlier measurements with individual writes

The original loader ran in local Docker on Windows with 16 writes in flight.

| Backend | small (10,000) | medium (200,000), extrapolated | large (2,000,000), extrapolated |
|---|---|---|---|
| Neo4j | 108 rows/s, 93 s | ~31 min | ~5 h |
| SeaweedFS | 333 rows/s, 30 s | ~10 min | ~1.7 h |

Extrapolations are linear and therefore optimistic for Neo4j. More writes in flight do not
help Neo4j (64 in flight gave ~117 rows/s with a p99 of 8 s: writes queue on the locks of hub
entities).

## T19 direct-backend replay

Generate the dataset and all four traces, then load the synthetic dataset into a dedicated
benchmark backend with BAiD stopped. This example uses the local Neo4j instance and the
credentials from `deploy/docker-compose.yml`.

```sh
cargo build --release -p memharness
bench=target/release/memharness
export BAID_LOAD_NEO4J_URL=bolt://127.0.0.1:7687
export BAID_LOAD_NEO4J_PASSWORD=baid-dev-password
"$bench" datagen --scale small
"$bench" tracegen --scale small
"$bench" load --scale small --target bolt --verify
for profile in uniform low medium high; do
  trace=small-s42-v1.$profile-s1-v1
  "$bench" replay --scale small --target bolt --trace "bench/traces/$trace" \
    --backend-version 5.26 --backend-setting db.transaction.timeout=30s
  report="bench/reports/$trace-off-bolt.json"
  "$bench" report --check "$report" > /dev/null
  lean --run crates/memharness/tests/lean/ReplayReport.lean bench "$report"
done
```

Use `--target s3` with the URL and credentials from `load` for SeaweedFS. The trace manifest
pins the dataset and trace hashes. Replay purges only that trace's writes in the loaded
dataset's tenants, checks memory and entity counts, discards a warm-up and measures three
passes at real think time by default. Run profiles serially on a dedicated backend so their
writes and load do not interfere. The reports show memory wait and tokens per task, and
the Lean checker recomputes those metrics from the raw JSONL files.

For a smoke run, pass `--time-scale 0.005 --runs 1 --no-warmup --out <directory>`.
The report records those settings as unsuitable for publication. Pass `--root <directory>`
to `report --check` when using a custom output directory.

On Apple Silicon macOS, all four `small` profiles completed an accelerated smoke pass on
Neo4j 5.26.0 with 3,114 steps each and zero failed calls. A `tiny` high-locality trace also
completed a warm-up and three measured passes on Neo4j and SeaweedFS 3.97. The Rust report
command and the Lean check agreed with the raw results in every case.

## T20 cache-only replay

Build both executables together. Use the same loaded dataset, backend and replay flags as
the direct run. Each pass starts a new BAiD process on loopback with a cold RAM cache.
The harness authenticates as the trace tenant and calls the public recall and remember
endpoints. It disables prefetch, stale-if-error and the write guard. Cleanup and store count
checks use the same adapter and trace prefix as the direct replay.

```sh
cargo build --release -p server --bin baid -p memharness --bin memharness
bench=target/release/memharness
for profile in uniform low medium high; do
  name="small-s42-v1.$profile-s1-v1"
  for mode in off cache-only; do
    "$bench" replay --mode "$mode" --dataset bench/datasets/small-s42-v1 \
      --trace "bench/traces/$name" --target bolt --backend-version 5.26.0
    report="bench/reports/$name-$mode-bolt.json"
    "$bench" report --root bench --check "$report" > /dev/null
    lean --run crates/memharness/tests/lean/ReplayReport.lean bench "$report"
  done
  off="bench/reports/$name-off-bolt.json"
  cached="bench/reports/$name-cache-only-bolt.json"
  comparison="bench/reports/$name-comparison-bolt.json"
  "$bench" compare --off "$off" --cache-only "$cached" --root bench > "$comparison"
  lean --run crates/memharness/tests/lean/CacheComparison.lean bench "$off" bench "$cached" "$comparison"
done
```

Set the same `BAID_LOAD_*` connection variables used by `load`. Record the installed
backend version and settings for both modes. Use `--baid-bin` for an executable outside the
harness directory. Keep each trace on the same loaded store across modes so seeded facts
keep their storage IDs. The reports include the BAiD executable hash and cold-cache settings.

The comparison pairs measured steps by run, session and step. Each run shows memory wait
per task in microseconds (p50, p95 and mean), total errors in each mode, and hits and misses
reported by successful HTTP recalls. Ordered ID agreement uses recalls that succeeded in
both modes. Ordered text agreement uses the subset with a text digest on both sides.
Older T19 reports support ID agreement only. Purging and recreating a trace write can assign
a new ID to the same text. Packing and concurrent writes can also change the delivered list.
These numbers measure what the agent received. A mismatch needs inspection before it can
be attributed to cache invalidation. HTTP request counts include hits and concurrent
requests that share a backend load.

## T28 prefetch replay

The target depends on the profile. Each compares the median of the measured per-run
p50 task waits with direct reads.

| Profile | Target | Why |
|---|---|---|
| low, medium, high | at most half the direct wait | sessions repeat questions and move between neighbours |
| uniform | at most 10% above the direct wait | nothing repeats, so this checks what prefetch costs when it cannot help |

One command runs all of it on a dedicated machine with a clean checkout. It builds, loads
the dataset, replays the three modes on each profile, checks every report with Rust and Lean
and fails if a profile misses its target. Allow about four and a half hours. BAiD must be stopped.

```sh
just up
just bench-small       # a few minutes: proves the setup, measures nothing
just bench             # or name profiles: just bench medium high
```

On Windows, run `bench/t28.sh --smoke` and `bench/t28.sh` from Git Bash instead.

Output goes to `bench/raw/t28-<revision>/`, which is not committed. Set `OUT` to change it
and `BACKEND_VERSION` to record the exact Neo4j version. Copy `reports/` from there to
publish.

To run the steps by hand, use the T20 loop with `for mode in off cache-only prefetch`.
Keep the store, trace, server build and settings fixed. After each profile, also run this
comparison.

```sh
prefetch="bench/reports/$name-prefetch-bolt.json"
pair="bench/reports/$name-prefetch-comparison-bolt.json"
"$bench" compare --off "$off" --prefetch "$prefetch" --root bench > "$pair"
lean --run crates/memharness/tests/lean/CacheComparison.lean bench "$off" bench "$prefetch" "$pair"
```

Each cold server enables tenant prefetch and `--execute-prefetch` with default limits.
After the last reply, the harness waits for outstanding reads to finish and saves
`run-N.prom` beside `run-N.jsonl`. Keep both files for Rust and Lean verification.
Starts count speculative backend reads. A fill is counted as used only on its first
demand promotion. Unused removals are wasted and entries still resident are pending.

The comparison's `cache_*` fields describe the selected HTTP mode. `t28.goal` names the
profile's target (`halve` or `no_worse`) and `t28.met` says whether it held.
`--require-target` makes `compare` fail unless it did. `t28.halved` always reports the 50%
cut. `met` and `halved` are null for scaled runs, missing warm-up, fewer than three runs, call errors, other
publication problems or a zero baseline. Inspect p95, mean, ordered answers and the
cache-only baseline alongside it to distinguish cache gains from prefetch effects.

## T29 exact token counts

The [T29 measurements](reports/t29/README.md) compare direct and cache-only
replay using the same `cl100k_base` counter. Earlier reports use byte estimates.
Use a separate output directory to preserve historical results.
