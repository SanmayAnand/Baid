//! Replay results: per-step raw output, per-run summaries, the spread over runs, and the
//! published report (G31, G33).
//!
//! Everything here is integers (microseconds, tokens, counts) and nearest-rank percentiles
//! ([`crate::stats`]), so a report is exactly reproducible from its raw files:
//! `memharness report --check <report.json>` recomputes it and fails on any difference.
//!
//! - **Memory wait per task** (the headline): time a session spent blocked on its recalls
//!   and remembers, summed. Also recall wait alone.
//! - **Tokens per task**: [`baid_core::estimate_tokens`] of every item returned to the
//!   session's recalls, summed (mode `off` packs nothing).
//! - Per-call latency of recalls and of remembers.

use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::path::{Component, Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::stats::{fmt_bp, fmt_us, fmt_x100, mean, median, percentile};
use crate::trace::{DatasetRef, Profile, Realised};

/// Version of the report and raw layouts.
pub const REPORT_FORMAT: u32 = 1;

/// Kind of step.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StepKind {
    /// A recall.
    Recall,
    /// A remember.
    Remember,
}

/// What one step of one run did: a line of `bench/raw/*.jsonl`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepOut {
    /// Run number; 0 is the discarded warm-up pass.
    pub run: u32,
    /// Session.
    pub session: u32,
    /// Step within the session.
    pub step: u32,
    /// Recall or remember.
    pub kind: StepKind,
    /// When the call was issued, in µs after the pass started.
    pub offset_us: u64,
    /// From issue to answer, in µs.
    pub latency_us: u64,
    /// Step 0 only: how long the concurrency cap held the session back after it was due.
    pub start_delay_us: u64,
    /// Items returned (recalls).
    pub items: u64,
    /// Tokens of the items returned (recalls).
    pub tokens: u64,
    /// Client calls issued at the measured boundary (adapter or public HTTP).
    pub calls: u64,
    /// The error, if the call failed.
    pub error: Option<String>,
    /// blake3 of the returned item ids in order (recalls), so later modes can be checked
    /// against `off` for accuracy.
    pub digest: Option<String>,
    /// Ordered digest of returned texts. Synthetic facts have a unique word that survives purge.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_digest: Option<String>,
    /// Cache source reported by BAiD. Direct reads have no cache source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<CacheSource>,
}

/// The source of a successful HTTP recall.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CacheSource {
    /// BAiD served the complete reply from RAM.
    Hit,
    /// A neighbourhood supplied part of the packed reply.
    Partial,
    /// BAiD reported a miss, including callers joining a shared load.
    Miss,
}

/// Cache sources reported in successful HTTP recalls.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheCounts {
    /// Answers served from cache.
    pub hits: u64,
    /// Answers that included a fact from a cached neighbourhood.
    #[serde(default, skip_serializing_if = "no_partials")]
    pub partials: u64,
    /// Answers classified as misses by BAiD.
    pub misses: u64,
}

fn no_partials(n: &u64) -> bool {
    *n == 0
}

/// Per-task distribution: median, 95th percentile and mean.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Dist {
    /// Median.
    pub p50: u64,
    /// 95th percentile.
    pub p95: u64,
    /// Mean, rounded down.
    pub mean: u64,
}

/// Per-call latency, µs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Latency {
    /// Median.
    pub p50: u64,
    /// 95th percentile.
    pub p95: u64,
    /// 99th percentile.
    pub p99: u64,
}

/// Calls observed at the boundary used for this replay.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Calls {
    /// Calls issued directly to the adapter.
    BackendCalls(Dist),
    /// Requests issued to the BAiD HTTP API.
    HttpCalls(Dist),
}
impl Default for Calls {
    fn default() -> Self {
        Self::BackendCalls(Dist::default())
    }
}

/// Process totals after all speculative reads have finished, before teardown.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrefetchCounts {
    pub starts: u64,
    pub fills: u64,
    pub used: u64,
    pub wasted: u64,
    pub pending: u64,
}

impl PrefetchCounts {
    /// A busy process can still change its counters. Only accept a drained snapshot.
    pub fn from_scrape(text: &str) -> Result<Option<Self>, String> {
        let value = |name: &str| {
            let mut values = text.lines().filter_map(|line| {
                let (key, v) = line.split_once(' ')?;
                (key == name).then_some(v)
            });
            match (values.next(), values.next()) {
                (Some(v), None) => v.parse::<u64>().map_err(|_| format!("invalid {name}")),
                _ => Err(format!("missing or duplicate {name}")),
            }
        };
        if value("baid_prefetch_in_flight")? != 0 {
            return Ok(None);
        }
        let totals = Self {
            starts: value("baid_prefetch_starts_total")?,
            fills: value("baid_prefetch_fills_total")?,
            used: value("baid_prefetch_used_total")?,
            wasted: value("baid_prefetch_wasted_total")?,
            pending: value("baid_prefetch_pending")?,
        };
        let resolved = totals.used.checked_add(totals.wasted);
        if resolved.and_then(|n| n.checked_add(totals.pending)) != Some(totals.fills)
            || totals.fills > totals.starts
        {
            return Err("inconsistent prefetch counters".into());
        }
        Ok(Some(totals))
    }

    /// The raw Prometheus snapshot shares the corresponding step file's stem.
    pub fn read(steps: &Path) -> io::Result<Self> {
        let text = std::fs::read_to_string(steps.with_extension("prom"))?;
        Self::from_scrape(&text)
            .map_err(io::Error::other)?
            .ok_or_else(|| io::Error::other("unfinished prefetch reads"))
    }
}

fn http_mode(mode: &str) -> bool {
    matches!(mode, "cache-only" | "prefetch")
}

/// One run, summarised.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunSummary {
    /// Run number (0: warm-up).
    pub run: u32,
    /// Tasks (sessions).
    pub tasks: u64,
    /// Recalls issued.
    pub recalls: u64,
    /// Remembers issued.
    pub remembers: u64,
    /// Failed calls.
    pub errors: u64,
    /// Memory wait per task (recalls and remembers), µs.
    pub memory_wait_us: Dist,
    /// Recall wait per task, µs.
    pub recall_wait_us: Dist,
    /// Tokens returned per task.
    pub tokens: Dist,
    /// Calls per task at the observed boundary.
    #[serde(flatten)]
    pub calls: Calls,
    /// Successful HTTP recalls, grouped by cache source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_recalls: Option<CacheCounts>,
    /// Background work, separate from the foreground HTTP request counts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefetch: Option<PrefetchCounts>,
    /// Errors per task.
    pub errors_per_task: Dist,
    /// Recall latency, µs.
    pub recall_latency_us: Latency,
    /// Remember latency, µs.
    pub remember_latency_us: Latency,
    /// Longest time the concurrency cap held a session back, µs.
    pub max_start_delay_us: u64,
    /// From the pass start to the last answer, ms.
    pub wall_ms: u64,
}

fn dist(mut v: Vec<u64>) -> Dist {
    v.sort_unstable();
    Dist {
        p50: median(&v).unwrap_or(0),
        p95: percentile(&v, 95).unwrap_or(0),
        mean: mean(&v).unwrap_or(0),
    }
}

fn latency(mut v: Vec<u64>) -> Latency {
    v.sort_unstable();
    Latency {
        p50: median(&v).unwrap_or(0),
        p95: percentile(&v, 95).unwrap_or(0),
        p99: percentile(&v, 99).unwrap_or(0),
    }
}

/// Summarises one run's steps (in any order).
pub fn summarise(run: u32, steps: &[StepOut]) -> RunSummary {
    summarise_for("off", run, steps)
}

/// Computes the distributions at the observation boundary of the given replay mode.
pub fn summarise_for(mode: &str, run: u32, steps: &[StepOut]) -> RunSummary {
    use std::collections::BTreeMap;
    #[derive(Default)]
    struct Task {
        wait: u64,
        recall_wait: u64,
        tokens: u64,
        calls: u64,
        errors: u64,
    }
    let mut tasks: BTreeMap<u32, Task> = BTreeMap::new();
    let (mut recall_lat, mut remember_lat) = (Vec::new(), Vec::new());
    let mut s = RunSummary {
        run,
        cache_recalls: http_mode(mode).then(CacheCounts::default),
        ..RunSummary::default()
    };
    for st in steps.iter().filter(|st| st.run == run) {
        let t = tasks.entry(st.session).or_default();
        t.wait += st.latency_us;
        t.calls += st.calls;
        t.tokens += st.tokens;
        if st.error.is_some() {
            t.errors += 1;
            s.errors += 1;
        }
        match st.kind {
            StepKind::Recall => {
                s.recalls += 1;
                if let Some(counts) = &mut s.cache_recalls {
                    match st.cache {
                        Some(CacheSource::Hit) => counts.hits += 1,
                        Some(CacheSource::Partial) => counts.partials += 1,
                        Some(CacheSource::Miss) => counts.misses += 1,
                        None => {}
                    }
                }
                t.recall_wait += st.latency_us;
                recall_lat.push(st.latency_us);
            }
            StepKind::Remember => {
                s.remembers += 1;
                remember_lat.push(st.latency_us);
            }
        }
        s.max_start_delay_us = s.max_start_delay_us.max(st.start_delay_us);
        s.wall_ms = s.wall_ms.max((st.offset_us + st.latency_us) / 1_000);
    }
    s.tasks = tasks.len() as u64;
    let col = |f: fn(&Task) -> u64| tasks.values().map(f).collect::<Vec<_>>();
    s.memory_wait_us = dist(col(|t| t.wait));
    s.recall_wait_us = dist(col(|t| t.recall_wait));
    s.tokens = dist(col(|t| t.tokens));
    let calls = dist(col(|t| t.calls));
    s.calls = if http_mode(mode) {
        Calls::HttpCalls(calls)
    } else {
        Calls::BackendCalls(calls)
    };
    s.errors_per_task = dist(col(|t| t.errors));
    s.recall_latency_us = latency(recall_lat);
    s.remember_latency_us = latency(remember_lat);
    s
}

/// One metric over the measured runs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpreadRow {
    /// What is measured.
    pub metric: String,
    /// Unit: `us`, `tokens`, `calls` or `count`.
    pub unit: String,
    /// Median over runs (nearest rank).
    pub median: u64,
    /// Smallest run.
    pub min: u64,
    /// Largest run.
    pub max: u64,
    /// Every run, in run order.
    pub runs: Vec<u64>,
}

/// The headline metrics over the measured runs (G31: median, min, max and every run).
pub fn spread(runs: &[RunSummary]) -> Vec<SpreadRow> {
    type Get = fn(&RunSummary) -> u64;
    let call_metric = if runs
        .first()
        .is_some_and(|r| matches!(r.calls, Calls::HttpCalls(_)))
    {
        "HTTP calls per task, mean"
    } else {
        "backend calls per task, mean"
    };
    let metrics: [(&str, &str, Get); 17] = [
        ("memory wait per task, p50", "us", |r| r.memory_wait_us.p50),
        ("memory wait per task, p95", "us", |r| r.memory_wait_us.p95),
        ("memory wait per task, mean", "us", |r| {
            r.memory_wait_us.mean
        }),
        ("recall wait per task, p50", "us", |r| r.recall_wait_us.p50),
        ("recall wait per task, p95", "us", |r| r.recall_wait_us.p95),
        ("recall wait per task, mean", "us", |r| {
            r.recall_wait_us.mean
        }),
        ("tokens per task, p50", "tokens", |r| r.tokens.p50),
        ("tokens per task, p95", "tokens", |r| r.tokens.p95),
        ("tokens per task, mean", "tokens", |r| r.tokens.mean),
        ("recall latency, p50", "us", |r| r.recall_latency_us.p50),
        ("recall latency, p95", "us", |r| r.recall_latency_us.p95),
        ("recall latency, p99", "us", |r| r.recall_latency_us.p99),
        ("remember latency, p50", "us", |r| r.remember_latency_us.p50),
        ("remember latency, p95", "us", |r| r.remember_latency_us.p95),
        ("remember latency, p99", "us", |r| r.remember_latency_us.p99),
        (call_metric, "calls", |r| match r.calls {
            Calls::BackendCalls(c) | Calls::HttpCalls(c) => c.mean,
        }),
        ("errors (all tasks)", "count", |r| r.errors),
    ];
    metrics
        .iter()
        .map(|(metric, unit, get)| {
            let per: Vec<u64> = runs.iter().map(get).collect();
            let mut sorted = per.clone();
            sorted.sort_unstable();
            SpreadRow {
                metric: (*metric).to_owned(),
                unit: (*unit).to_owned(),
                median: median(&sorted).unwrap_or(0),
                min: sorted.first().copied().unwrap_or(0),
                max: sorted.last().copied().unwrap_or(0),
                runs: per,
            }
        })
        .collect()
}

/// A purge before (or after) a run, and its cost (G32).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PurgeRecord {
    /// Purged before this run (0: before the warm-up); `None`: after the last run.
    pub before_run: Option<u32>,
    /// Memories examined.
    pub scanned: u64,
    /// Memories deleted.
    pub deleted: u64,
    /// Time taken, including the count check, ms.
    pub ms: u64,
}

/// The trace a report replayed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceRef {
    /// Its name.
    pub name: String,
    /// blake3 of its JSONL.
    pub blake3: String,
}

/// Everything a reader needs to judge and reproduce a report.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Header {
    /// Layout version.
    pub format: u32,
    /// Replay mode (`off`, `cache-only`, `prefetch`).
    pub mode: String,
    /// Backend target (`bolt`, `s3`).
    pub target: String,
    /// `git rev-parse HEAD`.
    pub git_rev: String,
    /// Whether the working tree had uncommitted changes.
    pub git_dirty: bool,
    /// Operating system and architecture.
    pub os: String,
    /// When the replay started (RFC 3339, UTC).
    pub started_at: String,
    /// Backend version and settings, as `(name, value)`.
    pub backend: Vec<(String, String)>,
    /// How the harness reached the backend, as `(name, value)`.
    pub client: Vec<(String, String)>,
    /// The dataset.
    pub dataset: DatasetRef,
    /// The trace.
    pub trace: TraceRef,
    /// Its locality profile.
    pub profile: Profile,
    /// Its realised locality, as tracegen measured it.
    pub realised: Realised,
    /// Measured runs.
    pub runs: u32,
    /// Whether a discarded warm-up pass ran first.
    pub warmup: bool,
    /// Think time scale in thousandths (1000: real time).
    pub time_scale_permille: u64,
    /// Most sessions at once.
    pub max_concurrent: u32,
    /// The assumptions, including the warm/cold statement.
    pub assumptions: Vec<String>,
    /// Why this report must not be published; empty if it may be.
    pub not_for_publication: Vec<String>,
    /// The raw files, relative to the repository root.
    pub raw: Vec<String>,
}

/// A replay report.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    /// The header.
    pub header: Header,
    /// The discarded warm-up pass (not in the spread).
    pub warmup: Option<RunSummary>,
    /// Each measured run.
    pub runs: Vec<RunSummary>,
    /// The headline metrics over the measured runs.
    pub spread: Vec<SpreadRow>,
    /// Every purge and its cost.
    pub purges: Vec<PurgeRecord>,
}

/// Reasons a replay may not be published (G31): fewer than 3 runs, no warm-up, or scaled
/// think time.
pub fn publication_problems(runs: u32, warmup: bool, time_scale_permille: u64) -> Vec<String> {
    let mut v = Vec::new();
    if runs < 3 {
        v.push(format!(
            "{runs} measured run(s); publication needs at least 3"
        ));
    }
    if !warmup {
        v.push("no warm-up pass".into());
    }
    if time_scale_permille != 1_000 {
        v.push(format!(
            "think time scaled to {} (smoke run)",
            fmt_permille(time_scale_permille)
        ));
    }
    v
}

fn fmt_permille(p: u64) -> String {
    format!("{}.{:03}x", p / 1_000, p % 1_000)
}

/// The assumptions every report of `mode` states (G31).
pub fn assumptions(
    mode: &str,
    warmup: bool,
    time_scale_permille: u64,
    max_concurrent: u32,
) -> Vec<String> {
    let cached = http_mode(mode);
    vec![
        if mode == "prefetch" {
            "Loopback HTTP with tenant prefetch and --execute-prefetch enabled. The stale-write guard and stale-if-error are disabled. Background reads drain after the final request, outside memory wait.".into()
        } else if cached {
            "Cache-only requests use the public recall and remember APIs over loopback HTTP. Prefetch, the stale-write guard and stale-if-error are disabled.".into()
        } else {
            format!(
                "Mode `{mode}`: the agent calls the backend itself, through the adapters and \
             `Resilient` with BAiD's defaults, sending exactly the query BAiD sends on a miss \
             (`RecallRequest::backend_query`). BAiD is not involved."
            )
        },
        if warmup {
            "Backend caches are warm: one full pass of the trace ran first and was discarded."
                .into()
        } else {
            "The replay skipped the warm-up pass.".into()
        },
        if cached {
            "A fresh BAiD process starts each pass with an empty RAM cache and idempotency table."
                .into()
        } else {
            "BAiD's cache is not involved in mode `off`; in later modes it is cold at the start \
         of every run."
                .into()
        },
        "Before every run the trace's own writes were purged and each tenant's memory and \
         entity counts were checked against the dataset (G32)."
            .into(),
        format!(
            "Sessions start uniformly over the trace's ramp, at most {max_concurrent} at once; \
             a session past the cap waits. Each awaits every call, as an agent would."
        ),
        if time_scale_permille == 1_000 {
            "Think time is slept in real time.".into()
        } else {
            format!(
                "Think time is scaled to {}: a smoke run, not for publication.",
                fmt_permille(time_scale_permille)
            )
        },
        if cached {
            "Tokens are the packed token counts returned by BAiD. Calls count HTTP requests issued by the replay client. Concurrent misses can share a backend load.".into()
        } else {
            "Tokens count ordinary `cl100k_base` tokens separately for every item \
         returned, with no packing or chat framing (G33)."
                .into()
        },
        "Percentiles are nearest-rank over integer microseconds; `memharness report --check` \
         recomputes this report from the raw files."
            .into(),
    ]
}

/// Writes steps as JSONL.
pub fn write_raw(path: &Path, steps: &[StepOut]) -> io::Result<()> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let mut w = BufWriter::new(File::create(path)?);
    for s in steps {
        serde_json::to_writer(&mut w, s).map_err(io::Error::other)?;
        w.write_all(b"\n")?;
    }
    w.flush()
}

/// Reads steps written by [`write_raw`].
pub fn read_raw(path: &Path) -> io::Result<Vec<StepOut>> {
    BufReader::new(File::open(path)?)
        .lines()
        .map(|l| serde_json::from_str(&l?).map_err(io::Error::other))
        .collect()
}

/// The file stem of a report: `<trace>-<mode>-<target>`.
pub fn report_stem(trace: &str, mode: &str, target: &str) -> String {
    format!("{trace}-{mode}-{target}")
}

/// Writes `<dir>/<stem>.json` and `.md`; returns both paths.
pub fn write_report(dir: &Path, stem: &str, r: &Report) -> io::Result<(PathBuf, PathBuf)> {
    std::fs::create_dir_all(dir)?;
    let json = dir.join(format!("{stem}.json"));
    let md = dir.join(format!("{stem}.md"));
    let mut text = serde_json::to_string_pretty(r).map_err(io::Error::other)?;
    text.push('\n');
    std::fs::write(&json, text)?;
    std::fs::write(&md, markdown(r))?;
    Ok((json, md))
}

/// Recomputes the run summaries and the spread of `r` from its raw files (paths relative
/// to `root`). `Err` names the first difference.
pub fn check_against_raw(r: &Report, root: &Path) -> Result<(), String> {
    checked_steps(r, root).map(drop)
}

/// Loads the raw rows once and verifies the report against those exact rows.
pub fn checked_steps(r: &Report, root: &Path) -> Result<Vec<StepOut>, String> {
    if r.header.format != REPORT_FORMAT
        || r.header.runs == 0
        || r.header.warmup != r.warmup.is_some()
    {
        return Err("unsupported report format or inconsistent run count or warm-up".into());
    }
    let first = u32::from(!r.header.warmup);
    let mut prefetch = std::collections::BTreeMap::new();
    let mut steps = Vec::new();
    for (run, p) in (first..).zip(&r.header.raw) {
        let path = Path::new(p);
        if !path.components().all(|c| matches!(c, Component::Normal(_))) {
            return Err(format!("raw path must stay under the report root: {p}"));
        }
        let path = root.join(path);
        let rows = read_raw(&path).map_err(|e| format!("{p}: {e}"))?;
        if r.header.mode == "prefetch" {
            if rows.is_empty() || rows.iter().any(|s| s.run != run) {
                return Err(format!("unexpected run in {p}"));
            }
            prefetch.insert(
                run,
                PrefetchCounts::read(&path).map_err(|e| format!("{p}: {e}"))?,
            );
        }
        steps.extend(rows);
    }
    if http_mode(&r.header.mode)
        && steps.iter().any(|s| {
            let successful_recall = s.kind == StepKind::Recall && s.error.is_none();
            successful_recall != s.cache.is_some()
                || (successful_recall && (s.digest.is_none() || s.content_digest.is_none()))
        })
    {
        return Err("invalid cache source or digest on an HTTP replay step".into());
    }
    let seen: std::collections::BTreeSet<_> = steps.iter().map(|step| step.run).collect();
    if !seen.iter().copied().eq(first..=r.header.runs) {
        return Err("raw output is missing a run or includes an unexpected run".into());
    }
    let recompute = |run| RunSummary {
        prefetch: prefetch.get(&run).copied(),
        ..summarise_for(&r.header.mode, run, &steps)
    };
    if let Some(w) = &r.warmup {
        let again = recompute(0);
        if &again != w {
            return Err(format!("warm-up differs: report {w:?}, raw {again:?}"));
        }
    }
    let runs: Vec<RunSummary> = (1..=r.header.runs).map(recompute).collect();
    if runs != r.runs {
        return Err("run summaries differ from the raw output".into());
    }
    if spread(&runs) != r.spread {
        return Err("the spread differs from the raw output".into());
    }
    Ok(steps)
}

fn fmt_unit(v: u64, unit: &str) -> String {
    match unit {
        "us" => fmt_us(v),
        _ => v.to_string(),
    }
}

/// The report as Markdown.
pub fn markdown(r: &Report) -> String {
    let h = &r.header;
    let mut s = String::new();
    let mut line = |t: String| {
        s.push_str(&t);
        s.push('\n');
    };
    line(format!(
        "# {} — mode `{}` on `{}`\n",
        h.trace.name, h.mode, h.target
    ));
    if !h.not_for_publication.is_empty() {
        line(format!(
            "> **Not for publication:** {}.\n",
            h.not_for_publication.join("; ")
        ));
    }
    line("## Setup\n".into());
    line("| | |\n|---|---|".into());
    let rows: Vec<(String, String)> = vec![
        (
            "git".into(),
            format!(
                "`{}`{}",
                h.git_rev,
                if h.git_dirty {
                    " (uncommitted changes)"
                } else {
                    ""
                }
            ),
        ),
        ("os".into(), h.os.clone()),
        ("started".into(), h.started_at.clone()),
        (
            "dataset".into(),
            format!(
                "`{}` (blake3 `{}`)",
                h.dataset.name,
                h.dataset.blake3.chars().take(16).collect::<String>()
            ),
        ),
        (
            "trace".into(),
            format!(
                "`{}` (blake3 `{}`)",
                h.trace.name,
                h.trace.blake3.chars().take(16).collect::<String>()
            ),
        ),
        (
            "profile".into(),
            format!(
                "`{}` v{}: accounts {:?}, repeat {}, neighbour {}, account {}, anywhere {}",
                h.profile.name,
                h.profile.version,
                h.profile.accounts,
                h.profile.repeat,
                h.profile.neighbour,
                h.profile.account,
                h.profile.anywhere
            ),
        ),
        (
            "runs".into(),
            format!(
                "{} measured{}",
                h.runs,
                if h.warmup {
                    ", after one discarded warm-up pass"
                } else {
                    ", no warm-up"
                }
            ),
        ),
        ("time scale".into(), fmt_permille(h.time_scale_permille)),
        ("sessions at once".into(), h.max_concurrent.to_string()),
    ];
    for (k, v) in rows
        .into_iter()
        .chain(
            h.backend
                .iter()
                .map(|(k, v)| (format!("backend: {k}"), v.clone())),
        )
        .chain(
            h.client
                .iter()
                .map(|(k, v)| (format!("client: {k}"), v.clone())),
        )
    {
        line(format!("| {k} | {v} |"));
    }
    if http_mode(&h.mode) {
        line("\n## Cache responses\n".into());
        let partial = r
            .runs
            .iter()
            .any(|r| r.cache_recalls.is_some_and(|c| c.partials > 0));
        if partial {
            line("| measured run | hits | partials | misses |\n|---|---|---|---|".into());
        } else {
            line("| measured run | hits | misses |\n|---|---|---|".into());
        }
        for run in &r.runs {
            if let Some(c) = run.cache_recalls {
                if partial {
                    line(format!(
                        "| {} | {} | {} | {} |",
                        run.run, c.hits, c.partials, c.misses
                    ));
                } else {
                    line(format!("| {} | {} | {} |", run.run, c.hits, c.misses));
                }
            }
        }
    }
    if h.mode == "prefetch" {
        line("\n## Speculative reads after draining each pass\n".into());
        line("| measured run | starts | fills | used | wasted | pending |\n|---|---|---|---|---|---|".into());
        for run in &r.runs {
            if let Some(c) = run.prefetch {
                line(format!(
                    "| {} | {} | {} | {} | {} | {} |",
                    run.run, c.starts, c.fills, c.used, c.wasted, c.pending
                ));
            }
        }
    }
    let q = &h.realised;
    line("\n## Realised locality (measured on the trace)\n".into());
    line(format!(
        "Exact repeats within a session {}, across sessions {}; neighbour moves {}; distinct \
         entities per session {} (p95 {}); {} recalls and {} remembers per session; think time \
         p50 {} ms, p95 {} ms.",
        fmt_bp(q.repeat_within_session_bp),
        fmt_bp(q.repeat_across_sessions_bp),
        fmt_bp(q.neighbour_moves_bp),
        fmt_x100(q.distinct_entities_mean_x100),
        q.distinct_entities_p95,
        fmt_x100(q.recalls_per_session_x100),
        fmt_x100(q.remembers_per_session_x100),
        q.think_ms_p50,
        q.think_ms_p95
    ));
    line("\n## Results (median over runs, [min – max])\n".into());
    line("| metric | median | min – max | runs |\n|---|---|---|---|".into());
    for row in &r.spread {
        let runs: Vec<String> = row.runs.iter().map(|v| fmt_unit(*v, &row.unit)).collect();
        line(format!(
            "| {} | {} | {} – {} | {} |",
            row.metric,
            fmt_unit(row.median, &row.unit),
            fmt_unit(row.min, &row.unit),
            fmt_unit(row.max, &row.unit),
            runs.join(", ")
        ));
    }
    line("\n## Runs\n".into());
    line(
        "| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |\n|---|---|---|---|---|---|---|---|---|---|"
            .into(),
    );
    for run in r.warmup.iter().chain(&r.runs) {
        line(format!(
            "| {} | {} | {} | {} | {} | {} / {} | {} / {} / {} | {} | {} | {} s |",
            if run.run == 0 {
                "warm-up (discarded)".to_owned()
            } else {
                run.run.to_string()
            },
            run.tasks,
            run.recalls,
            run.remembers,
            run.errors,
            fmt_us(run.memory_wait_us.p50),
            fmt_us(run.memory_wait_us.p95),
            fmt_us(run.recall_latency_us.p50),
            fmt_us(run.recall_latency_us.p95),
            fmt_us(run.recall_latency_us.p99),
            run.tokens.p50,
            fmt_us(run.max_start_delay_us),
            run.wall_ms / 1_000
        ));
    }
    line("\n## Purges (G32)\n".into());
    line("| before | scanned | deleted | ms |\n|---|---|---|---|".into());
    for p in &r.purges {
        line(format!(
            "| {} | {} | {} | {} |",
            p.before_run.map_or("end".to_owned(), |n| if n == 0 {
                "warm-up".to_owned()
            } else {
                format!("run {n}")
            }),
            p.scanned,
            p.deleted,
            p.ms
        ));
    }
    line("\n## Assumptions\n".into());
    for a in &h.assumptions {
        line(format!("- {a}"));
    }
    s
}

/// `git rev-parse HEAD` and whether the tree is dirty; "unknown" outside a git checkout.
pub fn git_revision(root: &Path) -> (String, bool) {
    let run = |args: &[&str]| {
        std::process::Command::new("git")
            .args(args)
            .current_dir(root)
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
    };
    let rev = run(&["rev-parse", "HEAD"]).unwrap_or_else(|| "unknown".into());
    let dirty = run(&["status", "--porcelain"]).is_some_and(|s| !s.is_empty());
    (rev, dirty)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn step(run: u32, session: u32, step: u32, kind: StepKind, latency_us: u64) -> StepOut {
        StepOut {
            run,
            session,
            step,
            kind,
            offset_us: u64::from(step) * 1_000_000,
            latency_us,
            start_delay_us: 0,
            items: 2,
            tokens: 10,
            calls: 1,
            error: None,
            digest: None,
            content_digest: None,
            cache: None,
        }
    }

    #[test]
    fn only_drained_consistent_prefetch_snapshots_count() {
        let text = "baid_prefetch_in_flight 0\nbaid_prefetch_starts_total 8\n\
            baid_prefetch_fills_total 6\nbaid_prefetch_used_total 1\n\
            baid_prefetch_wasted_total 2\nbaid_prefetch_pending 3";
        let parse = PrefetchCounts::from_scrape;
        assert_eq!(parse(text).unwrap().unwrap().used, 1);
        assert_eq!(parse("baid_prefetch_in_flight 1").unwrap(), None);
        assert!(parse(&text.replace("pending 3", "pending 4")).is_err());
        assert!(parse(&text.replace("starts_total 8", "starts_total 4")).is_err());
        assert!(parse(&format!("{text}\nbaid_prefetch_pending 3")).is_err());
        assert!(parse("").is_err());
    }

    #[test]
    fn summaries_add_up_per_task() {
        let r = StepKind::Recall;
        let steps = vec![
            step(1, 0, 0, r, 100),
            step(1, 0, 1, StepKind::Remember, 300),
            step(1, 1, 0, r, 50),
            step(1, 1, 1, r, 70),
            step(2, 0, 0, r, 9_999),
        ];
        let s = summarise(1, &steps);
        assert_eq!((s.tasks, s.recalls, s.remembers, s.errors), (2, 3, 1, 0));
        // Task 0 waited 400 us (recall 100); task 1 waited 120 us.
        assert_eq!(
            s.memory_wait_us,
            Dist {
                p50: 120,
                p95: 400,
                mean: 260
            }
        );
        assert_eq!(s.recall_wait_us.p95, 120);
        assert_eq!(s.recall_wait_us.p50, 100);
        assert_eq!(s.tokens.mean, 20);
        assert_eq!(
            s.recall_latency_us,
            Latency {
                p50: 70,
                p95: 100,
                p99: 100
            }
        );
        assert_eq!(s.wall_ms, 1_000);
    }

    #[test]
    fn spread_gives_median_min_max_and_every_run() {
        let runs: Vec<RunSummary> = [300, 100, 200]
            .iter()
            .enumerate()
            .map(|(i, &w)| RunSummary {
                run: i as u32 + 1,
                memory_wait_us: Dist {
                    p50: w,
                    ..Dist::default()
                },
                ..RunSummary::default()
            })
            .collect();
        let row = &spread(&runs)[0];
        assert_eq!(row.metric, "memory wait per task, p50");
        assert_eq!((row.median, row.min, row.max), (200, 100, 300));
        assert_eq!(row.runs, [300, 100, 200]);
    }

    #[test]
    fn publication_needs_three_runs_a_warmup_and_real_time() {
        assert!(publication_problems(3, true, 1_000).is_empty());
        assert_eq!(publication_problems(2, true, 1_000).len(), 1);
        assert_eq!(publication_problems(3, false, 1_000).len(), 1);
        assert_eq!(
            publication_problems(3, true, 10),
            ["think time scaled to 0.010x (smoke run)"]
        );
    }
}
