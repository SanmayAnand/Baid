//! Exercise the actual CLI against a local Bolt backend. `just test-live` builds the
//! sibling BAiD executable and supplies BAID_TEST_NEO4J_URL.
use std::path::Path;
use std::process::{Command, Output};

use memharness::datagen::{write_dataset, Scale};
use memharness::dataset::Dataset;
use memharness::tracegen::{write_trace, HIGH};
use serde_json::Value;

fn exec(cmd: &mut Command) -> Output {
    let out = cmd.output().expect("launch memharness");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    out
}

#[test]
fn cache_replay_checks_all_modes_and_the_paired_cli_report() {
    let Ok(url) = std::env::var("BAID_TEST_NEO4J_URL") else {
        return;
    };
    let bin = std::env::var_os("BAID_TEST_REPLAY_BIN")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_BIN_EXE_memharness"))
                .with_file_name(format!("baid{}", std::env::consts::EXE_SUFFIX))
        });
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let (ds, _) = write_dataset(root, Scale::Tiny, 2020).unwrap();
    let (trace, manifest) = write_trace(root, &Dataset::open(&ds).unwrap(), &HIGH, 1).unwrap();
    let cli = || {
        let mut c = Command::new(env!("CARGO_BIN_EXE_memharness"));
        c.env("BAID_LOAD_NEO4J_URL", &url).env(
            "BAID_LOAD_NEO4J_PASSWORD",
            std::env::var("BAID_TEST_NEO4J_PASSWORD")
                .unwrap_or_else(|_| "baid-dev-password".into()),
        );
        c
    };
    exec(
        cli()
            .args(["load", "--target", "bolt", "--dataset"])
            .arg(&ds),
    );
    let report = |mode: &str| {
        root.join("reports")
            .join(format!("{}-{mode}-bolt.json", manifest.name))
    };
    for mode in ["off", "cache-only", "prefetch"] {
        let mut cmd = cli();
        cmd.args([
            "replay",
            "--target",
            "bolt",
            "--runs",
            "3",
            "--max-concurrent",
            "1",
            "--time-scale",
            "0.005",
            "--mode",
            mode,
        ])
        .arg("--dataset")
        .arg(&ds)
        .arg("--trace")
        .arg(&trace)
        .arg("--out")
        .arg(root);
        if mode != "off" {
            cmd.arg("--baid-bin").arg(&bin);
        }
        exec(&mut cmd);
        exec(
            cli()
                .arg("report")
                .arg("--root")
                .arg(root)
                .arg("--check")
                .arg(report(mode)),
        );
    }
    let prefetch: memharness::report::Report =
        serde_json::from_slice(&std::fs::read(report("prefetch")).unwrap()).unwrap();
    for run in prefetch.warmup.iter().chain(&prefetch.runs) {
        let c = run.prefetch.unwrap();
        assert_eq!(c.fills, c.used + c.wasted + c.pending);
        assert!(run.cache_recalls.is_some());
    }
    let cached_report: memharness::report::Report =
        serde_json::from_slice(&std::fs::read(report("cache-only")).unwrap()).unwrap();
    for relative in cached_report.header.raw {
        let rows = memharness::report::read_raw(&root.join(relative)).unwrap();
        let first = rows.iter().min_by_key(|row| row.offset_us).unwrap();
        assert_eq!(
            first.cache,
            Some(memharness::report::CacheSource::Miss),
            "each pass starts cold"
        );
        assert!(
            rows.iter()
                .any(|row| row.cache == Some(memharness::report::CacheSource::Hit)),
            "repeated recall served from cache"
        );
    }
    let compare = |mode: &str| {
        let mut cmd = cli();
        cmd.arg("compare")
            .arg("--off")
            .arg(report("off"))
            .arg(format!("--{mode}"))
            .arg(report(mode))
            .arg("--root")
            .arg(root);
        cmd
    };
    let counts: Value = serde_json::from_slice(&exec(&mut compare("cache-only")).stdout).unwrap();
    let runs = counts["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 3);
    for r in runs {
        assert_eq!(r["successful_pairs"], manifest.counts.recalls);
        assert_eq!(r["comparable_text_pairs"], manifest.counts.recalls);
        assert_eq!(
            r["cache_hits"].as_u64().unwrap()
                + r["cache_partials"].as_u64().unwrap()
                + r["cache_misses"].as_u64().unwrap(),
            manifest.counts.recalls
        );
        assert_eq!(r["cache_errors"], 0);
        assert_eq!(r["off_errors"], 0);
    }
    let output = exec(&mut compare("prefetch"));
    let paired: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(paired["cache_mode"], "prefetch");
    assert_eq!(paired["t28"].get("halved"), Some(&Value::Null));
    assert_eq!(paired["t28"]["goal"], "halve");
    assert_eq!(paired["t28"].get("met"), Some(&Value::Null));
    let gated = compare("prefetch")
        .arg("--require-target")
        .output()
        .unwrap();
    assert!(
        !gated.status.success(),
        "a smoke run cannot meet the target"
    );
    assert_eq!(
        gated.stdout, output.stdout,
        "the gate changes only the exit"
    );
    assert_eq!(
        paired["runs"][0]["successful_pairs"],
        manifest.counts.recalls
    );
    let lean = || {
        Command::new("lean")
            .arg("--run")
            .arg("tests/lean/ReplayReport.lean")
            .arg(root)
            .arg(report("prefetch"))
            .output()
            .unwrap()
    };
    let check_lean = std::env::var_os("BAID_TEST_LEAN").is_some();
    if check_lean {
        let checked = lean();
        assert!(checked.status.success(), "{checked:?}");
        let path = root.join("comparison.json");
        std::fs::write(&path, output.stdout).unwrap();
        exec(
            Command::new("lean")
                .args(["--run", "tests/lean/CacheComparison.lean"])
                .arg(root)
                .arg(report("off"))
                .arg(root)
                .arg(report("prefetch"))
                .arg(path),
        );
        println!("Lean verified prefetch counters, timing and paired answers");
    }
    // Relabel the smoke run as real time to exercise the verdict itself.
    for mode in ["off", "prefetch"] {
        let path = report(mode);
        let mut r: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        r["header"]["time_scale_permille"] = 1000.into();
        r["header"]["not_for_publication"] = Value::Array(vec![]);
        std::fs::write(path, serde_json::to_vec(&r).unwrap()).unwrap();
    }
    let gated = compare("prefetch")
        .arg("--require-target")
        .output()
        .unwrap();
    let mut verdict: Value = serde_json::from_slice(&gated.stdout).unwrap();
    let met = verdict["t28"]["met"].as_bool().expect("a verdict");
    assert_eq!(gated.status.success(), met, "the gate follows the verdict");
    if check_lean {
        let path = root.join("verdict.json");
        let check = |v: &Value| {
            std::fs::write(&path, serde_json::to_vec(v).unwrap()).unwrap();
            Command::new("lean")
                .args(["--run", "tests/lean/CacheComparison.lean"])
                .arg(root)
                .arg(report("off"))
                .arg(root)
                .arg(report("prefetch"))
                .arg(&path)
                .output()
                .unwrap()
        };
        let checked = check(&verdict);
        assert!(checked.status.success(), "{checked:?}");
        verdict["t28"]["met"] = (!met).into();
        assert!(
            !check(&verdict).status.success(),
            "Lean accepted a wrong verdict"
        );
        println!("Lean verified the T28 verdict and rejected the opposite one");
    }
    let scrape = root.join(&prefetch.header.raw[1]).with_extension("prom");
    // Even a valid snapshot with a changed start count must invalidate the report.
    let raw = std::fs::read_to_string(&scrape).unwrap();
    // Scaled gaps can suppress every start. The executor must still see proposals.
    assert!(raw
        .lines()
        .any(|line| line.starts_with("baid_prefetch_tasks_total{")
            && line.rsplit_once(' ').is_some_and(|(_, n)| n != "0")));
    let starts = prefetch.runs[0].prefetch.unwrap().starts;
    let key = "baid_prefetch_starts_total";
    std::fs::write(
        scrape,
        raw.replace(&format!("{key} {starts}"), &format!("{key} {}", starts + 1)),
    )
    .unwrap();
    assert!(!cli()
        .arg("report")
        .arg("--root")
        .arg(root)
        .arg("--check")
        .arg(report("prefetch"))
        .output()
        .unwrap()
        .status
        .success());
    if check_lean {
        assert!(!lean().status.success(), "Lean accepted a changed scrape");
        println!("Lean rejected tampered prefetch evidence");
    }
    let path = report("off");
    let mut changed: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    changed["header"]["trace"]["blake3"] = "another trace".into();
    std::fs::write(path, serde_json::to_vec(&changed).unwrap()).unwrap();
    assert!(!compare("cache-only").output().unwrap().status.success());
}
