//! Compare the answers delivered to corresponding agent steps in the two modes.
use std::collections::BTreeMap;
use std::io::{self, BufReader};
use std::path::{Path, PathBuf};

use anyhow::{ensure, Context, Result};
use memharness::report::{self, CacheSource, Dist, Report, StepKind, StepOut};
use serde::Serialize;

#[derive(clap::Args)]
pub(crate) struct Args {
    /// Direct-backend report JSON.
    #[arg(long)]
    off: PathBuf,
    /// Cache-only report JSON.
    #[arg(
        long,
        required_unless_present = "prefetch",
        conflicts_with = "prefetch"
    )]
    cache_only: Option<PathBuf>,
    /// Prefetch report JSON.
    #[arg(long)]
    prefetch: Option<PathBuf>,
    /// Directory containing both reports' raw paths.
    #[arg(long, default_value = "bench")]
    root: PathBuf,
    /// Override the raw directory for a separately archived direct-backend report.
    #[arg(long)]
    off_root: Option<PathBuf>,
    /// Exit with failure unless the prefetch replay meets its profile's T28 target.
    #[arg(long, requires = "prefetch", conflicts_with = "cache_only")]
    require_target: bool,
}

/// What T28 asks of prefetch on one locality profile, against direct reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Goal {
    /// The profile repeats questions, so prefetch must at least halve the wait.
    Halve,
    /// The profile repeats nothing, so prefetch may cost at most 10%.
    NoWorse,
}

impl Goal {
    fn of(profile: &str) -> Option<Self> {
        match profile {
            "uniform" => Some(Self::NoWorse),
            "low" | "medium" | "high" => Some(Self::Halve),
            _ => None,
        }
    }

    fn met(self, baseline: u64, observed: u64) -> bool {
        let (baseline, observed) = (u128::from(baseline), u128::from(observed));
        match self {
            Self::Halve => 2 * observed <= baseline,
            Self::NoWorse => 10 * observed <= 11 * baseline,
        }
    }
}

#[derive(Default, Serialize)]
struct Agreement {
    recall_pairs: u64,
    successful_pairs: u64,
    ordered_id_matches: u64,
    comparable_text_pairs: u64,
    ordered_text_matches: u64,
    cache_hits: u64,
    cache_partials: u64,
    cache_misses: u64,
}

#[derive(Serialize)]
struct Run {
    run: u32,
    off_memory_wait_us: Dist,
    cache_memory_wait_us: Dist,
    off_errors: u64,
    cache_errors: u64,
    #[serde(flatten)]
    agreement: Agreement,
}

type Key = (u32, u32, u32);

fn index(steps: Vec<StepOut>) -> Result<BTreeMap<Key, StepOut>> {
    let mut map = BTreeMap::new();
    for row in steps.into_iter().filter(|r| r.run != 0) {
        let key = (row.run, row.session, row.step);
        ensure!(map.insert(key, row).is_none(), "duplicate step {key:?}");
    }
    Ok(map)
}

impl Agreement {
    fn observe(&mut self, direct: &StepOut, cached: &StepOut) -> Result<()> {
        ensure!(direct.kind == cached.kind, "step kinds differ");
        if direct.kind == StepKind::Remember {
            return Ok(());
        }
        self.recall_pairs += 1;
        if cached.error.is_none() {
            match cached
                .cache
                .context("missing cache source on successful recall")?
            {
                CacheSource::Hit => self.cache_hits += 1,
                CacheSource::Partial => self.cache_partials += 1,
                CacheSource::Miss => self.cache_misses += 1,
            }
        }
        if direct.error.is_some() || cached.error.is_some() {
            return Ok(());
        }
        self.successful_pairs += 1;
        let a = direct.digest.as_ref().context("missing direct ID digest")?;
        let b = cached.digest.as_ref().context("missing cached ID digest")?;
        self.ordered_id_matches += u64::from(a == b);
        if let (Some(a), Some(b)) = (&direct.content_digest, &cached.content_digest) {
            self.comparable_text_pairs += 1;
            self.ordered_text_matches += u64::from(a == b);
        }
        Ok(())
    }
}

fn read(path: &Path) -> Result<Report> {
    serde_json::from_reader(BufReader::new(std::fs::File::open(path)?))
        .with_context(|| format!("reading report {}", path.display()))
}

pub(crate) fn run(args: Args) -> Result<bool> {
    let direct = read(&args.off)?;
    let (mode, path) = match &args.prefetch {
        Some(path) => ("prefetch", path),
        None => (
            "cache-only",
            args.cache_only.as_ref().context("missing cache report")?,
        ),
    };
    let cached = read(path)?;
    let (a, b) = (&direct.header, &cached.header);
    ensure!(
        a.mode == "off" && b.mode == mode,
        "expected off and {mode} modes"
    );
    ensure!(
        a.dataset == b.dataset
            && a.trace == b.trace
            && a.profile == b.profile
            && a.realised == b.realised,
        "different datasets or traces"
    );
    let mut a_backend = a.backend.clone();
    let mut b_backend = b.backend.clone();
    a_backend.sort();
    b_backend.sort();
    ensure!(
        a.target == b.target
            && a_backend == b_backend
            && a.os == b.os
            && a.runs == b.runs
            && a.warmup == b.warmup
            && a.time_scale_permille == b.time_scale_permille
            && a.max_concurrent == b.max_concurrent,
        "different replay or backend settings"
    );
    let load = |r, root: &Path| index(report::checked_steps(r, root).map_err(anyhow::Error::msg)?);
    let off = load(&direct, args.off_root.as_deref().unwrap_or(&args.root))?;
    let mut cache = load(&cached, &args.root)?;
    let mut runs: Vec<_> = direct
        .runs
        .iter()
        .zip(&cached.runs)
        .map(|(d, c)| Run {
            run: d.run,
            off_memory_wait_us: d.memory_wait_us,
            cache_memory_wait_us: c.memory_wait_us,
            off_errors: d.errors,
            cache_errors: c.errors,
            agreement: Agreement::default(),
        })
        .collect();
    for (key, row) in off {
        let other = cache
            .remove(&key)
            .with_context(|| format!("missing {mode} step {key:?}"))?;
        runs[(row.run - 1) as usize]
            .agreement
            .observe(&row, &other)
            .with_context(|| format!("run/session/step {key:?}"))?;
    }
    ensure!(cache.is_empty(), "{mode} report contains extra steps");
    let mut output = serde_json::json!({
        "trace": a.trace, "dataset": a.dataset, "target": a.target, "runs": runs,
        "off_revision": a.git_rev, "cache_revision": b.git_rev,
        "off_git_dirty": a.git_dirty, "cache_git_dirty": b.git_dirty,
        "time_scale_permille": a.time_scale_permille, "max_concurrent": a.max_concurrent,
        "warmup": a.warmup, "backend": a.backend,
        "off_publication_problems": a.not_for_publication,
        "cache_publication_problems": b.not_for_publication,
    });
    let mut passed = true;
    if mode == "prefetch" {
        // G31 uses the nearest-rank median across measured runs, excluding warm-up.
        let median_p50 = |r: &Report| {
            let mut values: Vec<_> = r.runs.iter().map(|s| s.memory_wait_us.p50).collect();
            values.sort_unstable();
            memharness::stats::median(&values).context("no measured runs")
        };
        let baseline = median_p50(&direct)?;
        let observed = median_p50(&cached)?;
        let eligible = report::publication_problems(a.runs, a.warmup, a.time_scale_permille)
            .is_empty()
            && baseline > 0
            && [&direct, &cached].iter().all(|r| {
                r.header.not_for_publication.is_empty()
                    && r.warmup.iter().chain(&r.runs).all(|s| s.errors == 0)
            });
        let goal = Goal::of(&a.profile.name);
        let met = goal
            .filter(|_| eligible)
            .map(|goal| goal.met(baseline, observed));
        output["cache_mode"] = mode.into();
        output["t28"] = serde_json::json!({
            "off_median_p50_us": baseline, "prefetch_median_p50_us": observed,
            "halved": eligible.then(|| Goal::Halve.met(baseline, observed)),
            "goal": goal, "met": met,
        });
        if args.require_target {
            passed = met == Some(true);
            eprintln!(
                "T28 {}: direct p50 {baseline} us, prefetch p50 {observed} us, goal {goal:?}: {}",
                a.profile.name,
                match met {
                    Some(true) => "met",
                    Some(false) => "MISSED",
                    None => "not measurable (smoke run, call errors or unknown profile)",
                }
            );
        }
    }
    serde_json::to_writer_pretty(io::stdout().lock(), &output)?;
    println!();
    Ok(passed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_profile_has_an_exact_target() {
        for p in memharness::tracegen::PROFILES {
            let goal = Goal::of(&p.name).expect("every profile has a target");
            // Only a trace that never repeats a question is excused from the 50% cut.
            assert_eq!(goal == Goal::NoWorse, p.repeat == 0, "{}", p.name);
        }
        assert_eq!(Goal::of("other"), None);
        for (goal, baseline, limit) in [
            (Goal::Halve, 100, 50),
            (Goal::Halve, 101, 50),
            (Goal::NoWorse, 100, 110),
            (Goal::NoWorse, 101, 111),
        ] {
            assert!(goal.met(baseline, limit), "{goal:?} {baseline}");
            assert!(!goal.met(baseline, limit + 1), "{goal:?} {baseline}");
        }
        assert!(!Goal::Halve.met(u64::MAX, u64::MAX));
        assert!(Goal::NoWorse.met(u64::MAX, u64::MAX));
    }

    fn row(run: u32) -> StepOut {
        StepOut {
            run,
            session: 3,
            step: 2,
            kind: StepKind::Recall,
            offset_us: 0,
            latency_us: 1,
            start_delay_us: 0,
            items: 1,
            tokens: 2,
            calls: 1,
            error: None,
            digest: Some("id".into()),
            content_digest: Some("text".into()),
            cache: None,
        }
    }

    #[test]
    fn recreated_ids_match_text_and_legacy_rows_have_no_text_denominator() {
        let mut direct = row(1);
        let mut cached = row(1);
        cached.digest = Some("recreated".into());
        cached.cache = Some(CacheSource::Hit);
        let mut a = Agreement::default();
        a.observe(&direct, &cached).unwrap();
        direct.content_digest = None;
        cached.cache = Some(CacheSource::Miss);
        a.observe(&direct, &cached).unwrap();
        direct.error = Some("failed".into());
        a.observe(&direct, &cached).unwrap();
        assert_eq!(
            (a.recall_pairs, a.successful_pairs, a.ordered_id_matches),
            (3, 2, 0)
        );
        assert_eq!((a.comparable_text_pairs, a.ordered_text_matches), (1, 1));
        assert_eq!((a.cache_hits, a.cache_misses), (1, 2));
        cached.cache = Some(CacheSource::Partial);
        a.observe(&row(1), &cached).unwrap();
        assert_eq!((a.cache_hits, a.cache_partials, a.cache_misses), (1, 1, 2));
    }

    #[test]
    fn pairing_rejects_duplicate_keys_mixed_step_kinds_and_unclassified_cache_reads() {
        assert!(index(vec![row(1), row(1)]).is_err());
        assert_eq!(index(vec![row(0), row(1)]).unwrap().len(), 1);
        let mut a = Agreement::default();
        assert!(a.observe(&row(1), &row(1)).is_err());
        let mut other = row(1);
        other.kind = StepKind::Remember;
        assert!(a.observe(&row(1), &other).is_err());
    }
}
