use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use anyhow::{bail, ensure, Context, Result};
use memharness::dataset::Dataset;
use memharness::replay::{self, ReplayOptions, ReplayOutcome, TimeScale};
use memharness::report::{self, Header, Report, TraceRef, REPORT_FORMAT};
use memharness::trace::Trace;
use time::{format_description::well_known::Rfc3339, OffsetDateTime};

use crate::{Conn, DatasetSel, Target, CALL_DEADLINE, DRIVER_TIMEOUT};

#[derive(clap::ValueEnum, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Off,
    CacheOnly,
    Prefetch,
}

#[derive(clap::Args)]
pub(crate) struct ReplayArgs {
    #[command(flatten)]
    sel: DatasetSel,
    /// Replay direct adapter calls or BAiD's public HTTP endpoints.
    #[arg(long, value_enum, default_value = "off")]
    mode: Mode,
    /// BAiD executable to start fresh for each HTTP replay pass (default: sibling of memharness).
    #[arg(long, value_name = "PATH")]
    baid_bin: Option<PathBuf>,
    /// Directory containing the trace manifest and trace.jsonl.
    #[arg(long)]
    trace: PathBuf,
    /// Backend holding the loaded synthetic dataset.
    #[arg(long, value_enum)]
    target: Target,
    /// Directory for raw output and reports.
    #[arg(long, default_value = "bench")]
    out: PathBuf,
    /// Measured passes, after one discarded warm-up pass.
    #[arg(long, default_value_t = 3, value_parser = clap::value_parser!(u32).range(1..))]
    runs: u32,
    /// Skip the discarded pass for a smoke run.
    #[arg(long)]
    no_warmup: bool,
    /// Multiply each think time and start offset. Use 1 for comparable baselines.
    #[arg(long, default_value = "1", value_parser = TimeScale::parse)]
    time_scale: TimeScale,
    /// Concurrent sessions. Defaults to the trace manifest's limit.
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
    max_concurrent: Option<u32>,
    /// Server version to record in the report.
    #[arg(long)]
    backend_version: Option<String>,
    /// Backend setting to record as NAME=VALUE (repeatable).
    #[arg(long = "backend-setting", value_parser = setting)]
    backend_settings: Vec<(String, String)>,
    #[command(flatten)]
    conn: Conn,
}

fn setting(s: &str) -> Result<(String, String), String> {
    s.split_once('=')
        .filter(|(name, value)| !name.is_empty() && !value.is_empty())
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .ok_or_else(|| "use NAME=VALUE".to_owned())
}

pub(crate) async fn replay_cmd(a: ReplayArgs) -> Result<bool> {
    if let Some(addr) = a.conn.listening().await? {
        bail!("something is listening on {addr} (a BAiD port). Stop BAiD before replaying against its backend");
    }
    let dataset = Dataset::open(a.sel.dir()?)?;
    let trace = Trace::open(&a.trace)?;
    trace.check_dataset(&dataset)?;
    let sessions = trace.sessions()?;
    let expected = replay::expected_counts(&dataset, &sessions)?;
    let manifest = trace.manifest();
    let max_concurrent = a.max_concurrent.unwrap_or(manifest.model.max_concurrent);
    ensure!(
        (1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&(max_concurrent as usize)),
        "invalid concurrent session count {max_concurrent}"
    );
    let opts = ReplayOptions {
        runs: a.runs,
        warmup: !a.no_warmup,
        time_scale: a.time_scale,
        max_concurrent: max_concurrent as usize,
        progress: true,
    };
    let started = OffsetDateTime::now_utc();
    let (git_rev, git_dirty) = git_info();
    let target = match a.target {
        Target::Bolt => "bolt",
        Target::S3 => "s3",
    };
    let binary = match (a.mode, a.baid_bin.as_deref()) {
        (Mode::Off, Some(_)) => bail!("--baid-bin requires --mode cache-only or prefetch"),
        (Mode::Off, None) => None,
        (Mode::CacheOnly | Mode::Prefetch, path) => {
            let path = match path {
                Some(p) => p.to_owned(),
                _ => std::env::current_exe()?
                    .with_file_name(format!("baid{}", std::env::consts::EXE_SUFFIX)),
            };
            Some(
                path.canonicalize()
                    .with_context(|| format!("locating BAiD at {}", path.display()))?,
            )
        }
    };
    let fingerprint = |path: &Path| -> std::io::Result<blake3::Hash> {
        Ok(blake3::Hasher::new()
            .update_reader(std::fs::File::open(path)?)?
            .finalize())
    };
    let initial_hash = binary.as_deref().map(fingerprint).transpose()?;
    let mode = match a.mode {
        Mode::Off => "off",
        Mode::CacheOnly => "cache-only",
        Mode::Prefetch => "prefetch",
    };
    let stem = report::report_stem(trace.name(), mode, target);
    let raw_dir = PathBuf::from("raw")
        .join(&stem)
        .join(started.unix_timestamp_nanos().to_string());
    let metrics_dir = a.out.join(&raw_dir);
    let server = binary.as_deref().map(|binary| crate::http_replay::Server {
        binary,
        prefetch_dir: (a.mode == Mode::Prefetch).then_some(metrics_dir.as_path()),
    });
    let outcome = match a.target {
        Target::Bolt => {
            let backend = Arc::new(a.conn.bolt(opts.max_concurrent + 4).await?);
            run_backend(
                backend,
                &a,
                server,
                trace.name(),
                &sessions,
                &expected,
                &opts,
            )
            .await?
        }
        Target::S3 => {
            let backend = Arc::new(a.conn.s3()?);
            run_backend(
                backend,
                &a,
                server,
                trace.name(),
                &sessions,
                &expected,
                &opts,
            )
            .await?
        }
    };
    let mut notes = report::publication_problems(opts.runs, opts.warmup, opts.time_scale.0);
    let mut backend = a.backend_settings;
    let version = a.backend_version.unwrap_or_else(|| "unrecorded".to_owned());
    backend.insert(0, ("version".into(), version));
    let mut client = vec![
        ("deadline".into(), format!("{} s", CALL_DEADLINE.as_secs())),
        (
            "driver timeout".into(),
            format!("{} s", DRIVER_TIMEOUT.as_secs()),
        ),
    ];
    if let (Some(binary), Some(hash)) = (binary, initial_hash) {
        if fingerprint(&binary)? != hash {
            notes.push("BAiD executable changed during the replay".into());
        }
        client = vec![
            ("transport".into(), "loopback HTTP".into()),
            ("BAiD executable blake3".into(), hash.to_hex().to_string()),
            ("RAM / TTL per tenant".into(), "256 MiB / 300 s".into()),
            ("backend timeout".into(), "30 s".into()),
        ];
    }
    let (warmup, runs, raw) = save_steps(mode, &a.out, &raw_dir, &outcome)?;
    let failed: u64 = warmup.iter().chain(&runs).map(|r| r.errors).sum();
    if failed > 0 {
        notes.push(format!("{failed} failed calls"));
    }
    let built = Report {
        header: Header {
            format: REPORT_FORMAT,
            mode: mode.into(),
            target: target.into(),
            git_rev,
            git_dirty,
            os: format!("{} {}", std::env::consts::OS, std::env::consts::ARCH),
            started_at: started.format(&Rfc3339)?,
            backend,
            client,
            dataset: manifest.dataset.clone(),
            trace: TraceRef {
                name: manifest.name.clone(),
                blake3: manifest.blake3.clone(),
            },
            profile: manifest.profile.clone(),
            realised: manifest.realised.clone(),
            runs: opts.runs,
            warmup: opts.warmup,
            time_scale_permille: opts.time_scale.0,
            max_concurrent,
            assumptions: report::assumptions(mode, opts.warmup, opts.time_scale.0, max_concurrent),
            not_for_publication: notes,
            raw,
        },
        warmup,
        spread: report::spread(&runs),
        runs,
        purges: outcome.purges,
    };
    report::check_against_raw(&built, &a.out).map_err(anyhow::Error::msg)?;
    let (json, markdown) = report::write_report(&a.out.join("reports"), &stem, &built)?;
    println!("{}\n{}", json.display(), markdown.display());
    Ok(failed == 0)
}

async fn run_backend<T: replay::Target>(
    backend: Arc<T>,
    args: &ReplayArgs,
    server: Option<crate::http_replay::Server<'_>>,
    trace: &str,
    sessions: &[memharness::trace::Session],
    expected: &std::collections::BTreeMap<baid_core::TenantId, adapters::StoredCounts>,
    opts: &ReplayOptions,
) -> Result<ReplayOutcome> {
    let scope: Vec<_> = expected.keys().cloned().collect();
    if let Some(server) = server {
        Ok(replay::replay_with(
            backend.as_ref(),
            trace,
            sessions,
            &scope,
            expected,
            opts,
            |pass_opts| async {
                crate::http_replay::pass(
                    server,
                    &args.conn,
                    args.target,
                    &scope,
                    trace,
                    sessions,
                    pass_opts,
                )
                .await
                .map_err(|e| replay::ReplayError::Server(format!("{e:#}")))
            },
        )
        .await?)
    } else {
        Ok(replay::replay(backend, trace, sessions, &scope, expected, opts).await?)
    }
}

fn save_steps(
    mode: &str,
    root: &Path,
    dir: &Path,
    outcome: &ReplayOutcome,
) -> Result<(
    Option<report::RunSummary>,
    Vec<report::RunSummary>,
    Vec<String>,
)> {
    let mut raw = Vec::new();
    let mut save = |run, steps: &[report::StepOut]| {
        let path = dir.join(format!("run-{run}.jsonl"));
        report::write_raw(&root.join(&path), steps)?;
        raw.push(path.to_string_lossy().replace('\\', "/"));
        let mut summary = report::summarise_for(mode, run, steps);
        if mode == "prefetch" {
            summary.prefetch = Some(report::PrefetchCounts::read(&root.join(path))?);
        }
        Ok::<_, std::io::Error>(summary)
    };
    let warmup = outcome
        .warmup
        .as_ref()
        .map(|steps| save(0, steps))
        .transpose()?;
    let runs = outcome
        .runs
        .iter()
        .zip(1..)
        .map(|(steps, run)| save(run, steps))
        .collect::<std::io::Result<_>>()?;
    Ok((warmup, runs, raw))
}

fn git_info() -> (String, bool) {
    let git = |args: &[&str]| {
        let out = Command::new("git").args(args).output().ok()?;
        out.status
            .success()
            .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
    };
    let rev = git(&["rev-parse", "HEAD"]).unwrap_or_else(|| "unknown".into());
    let dirty = git(&["status", "--porcelain"]).is_none_or(|status| !status.is_empty());
    (rev, dirty)
}

pub(crate) fn report_cmd(path: &Path, root: &Path) -> Result<bool> {
    let file = std::fs::File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let report: Report = serde_json::from_reader(std::io::BufReader::new(file))?;
    report::check_against_raw(&report, root).map_err(anyhow::Error::msg)?;
    print!("{}", report::markdown(&report));
    Ok(true)
}
