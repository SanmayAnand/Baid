//! The Grafana dashboards in `deploy/grafana/dashboards/` (T35) and the alert rules in
//! `deploy/prometheus/alerts.yml` against a real `/metrics` scrape: every metric a query
//! names is exported, `rate` and `increase` only take counters, every label a query groups
//! by or matches on is on the metric, and dashboard ids are unique.

#![allow(clippy::unwrap_used)] // test file

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use axum::body::{to_bytes, Body};
use axum::http::Request;
use baid_core::Config;
use serde_json::Value;
use server::config::resolve_secrets;
use server::http::admin_router;
use server::state::State;
use tower::ServiceExt;

async fn scrape() -> String {
    let config: Config = toml::from_str(
        "[[tenants]]\nid = \"acme\"\napi_key_env = \"K\"\nadapter = \"memory\"\nadapter_url = \"memory://\"\n",
    )
    .unwrap();
    let secrets = resolve_secrets(&config, |_| Some("acme-key-0123456789".into())).unwrap();
    let state = State::build(config, secrets).await.unwrap();
    let resp = admin_router(state)
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    String::from_utf8(to_bytes(resp.into_body(), 1 << 20).await.unwrap().to_vec()).unwrap()
}

/// Metric name → (type, label names seen on its samples).
fn exported(text: &str) -> HashMap<String, (String, HashSet<String>)> {
    let mut m: HashMap<String, (String, HashSet<String>)> = HashMap::new();
    for l in text.lines() {
        if let Some(rest) = l.strip_prefix("# TYPE ") {
            let (name, kind) = rest.split_once(' ').unwrap();
            m.entry(name.into()).or_default().0 = kind.into();
        } else if let Some((name, labels)) = l.split_once('{') {
            let labels = labels.split('}').next().unwrap();
            let set = &mut m.entry(name.into()).or_default().1;
            set.extend(
                labels
                    .split(',')
                    .map(|kv| kv.split('=').next().unwrap().to_owned()),
            );
        }
    }
    m
}

/// Every `baid_*` name in a query, and whether `rate(` or `increase(` takes it.
fn metrics_in(expr: &str) -> Vec<(String, bool)> {
    let mut out = Vec::new();
    let mut rest = expr;
    while let Some(i) = rest.find("baid_") {
        let name: String = rest[i..]
            .chars()
            .take_while(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == '_')
            .collect();
        let before = &rest[..i];
        out.push((
            name.clone(),
            before.ends_with("rate(") || before.ends_with("increase("),
        ));
        rest = &rest[i + name.len()..];
    }
    out
}

/// The label names `name{...}` matches on in a query.
fn matched_labels(expr: &str, name: &str) -> Vec<String> {
    expr.split(&format!("{name}{{"))
        .skip(1)
        .flat_map(|s| s.split('}').next().unwrap().split(','))
        .map(|m| m.split(['=', '!', '~']).next().unwrap().trim().to_owned())
        .filter(|l| !l.is_empty() && l != "job")
        .collect()
}

/// Every check on one query: each `baid_*` metric is exported, `rate` and `increase` take
/// only counters, and every label it groups by or matches on is on the metric.
fn check(
    place: &str,
    expr: &str,
    metrics: &HashMap<String, (String, HashSet<String>)>,
    lifetime_totals: &[&str],
    problems: &mut Vec<String>,
) {
    for (name, rated) in metrics_in(expr) {
        let Some((kind, labels)) = metrics.get(&name) else {
            problems.push(format!("{place}: {name} is not exported"));
            continue;
        };
        let counter = rated || lifetime_totals.contains(&name.as_str());
        if counter != (kind == "counter") {
            let expected = if counter { "counter" } else { "gauge" };
            problems.push(format!(
                "{place}: {name} is a {kind}, expected a {expected}"
            ));
        }
        for l in grouped_by(expr)
            .into_iter()
            .chain(matched_labels(expr, &name))
        {
            if !labels.contains(&l) {
                problems.push(format!("{place}: {name} has no label {l}"));
            }
        }
    }
}

/// The labels of every `by (...)` in a query.
fn grouped_by(expr: &str) -> Vec<String> {
    expr.split("by (")
        .skip(1)
        .flat_map(|s| s.split(')').next().unwrap().split(','))
        .map(|l| l.trim().to_owned())
        .collect()
}

fn dashboards() -> Vec<(PathBuf, Value)> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../deploy/grafana/dashboards");
    let mut v: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "json"))
        .map(|p| {
            let d = serde_json::from_str(&std::fs::read_to_string(&p).unwrap()).unwrap();
            (p, d)
        })
        .collect();
    v.sort_by(|a, b| a.0.cmp(&b.0));
    v
}

#[tokio::test]
async fn every_dashboard_query_matches_what_baid_exports() {
    let metrics = exported(&scrape().await);
    let boards = dashboards();
    assert!(boards.len() >= 2, "engine and memory safety dashboards");
    let mut uids = HashSet::new();
    let mut problems = Vec::new();
    for (path, d) in &boards {
        let file = path.file_name().unwrap().to_string_lossy();
        assert!(
            uids.insert(d["uid"].as_str().unwrap().to_owned()),
            "{file}: uid used twice"
        );
        let mut ids = HashSet::new();
        for p in d["panels"].as_array().unwrap() {
            let title = p["title"].as_str().unwrap();
            assert!(
                ids.insert(p["id"].as_u64().unwrap()),
                "{file}: panel id used twice"
            );
            // Only this panel divides lifetime counters. Other counter panels
            // show rates or increases over the selected interval.
            let totals: &[&str] = if d["uid"] == "baid-engine" && p["id"] == 11 {
                &[
                    "baid_prefetch_fills_total",
                    "baid_prefetch_used_total",
                    "baid_prefetch_wasted_total",
                ]
            } else {
                &[]
            };
            for t in p["targets"].as_array().unwrap() {
                let expr = t["expr"].as_str().unwrap();
                assert!(
                    !metrics_in(expr).is_empty(),
                    "{file} / {title}: no baid_ metric in `{expr}`"
                );
                check(
                    &format!("{file} / {title}"),
                    expr,
                    &metrics,
                    totals,
                    &mut problems,
                );
            }
        }
    }

    // The alert rules shipped next to the Prometheus config, read the same way.
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../deploy/prometheus/alerts.yml");
    let rules: serde_json::Value =
        serde_norway::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let mut alerts = 0;
    for group in rules["groups"].as_array().unwrap() {
        for rule in group["rules"].as_array().unwrap() {
            let name = rule["alert"].as_str().unwrap();
            check(
                &format!("alerts.yml / {name}"),
                rule["expr"].as_str().unwrap(),
                &metrics,
                &[],
                &mut problems,
            );
            alerts += 1;
        }
    }
    assert!(alerts >= 5, "the alert rules were read");
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn the_checks_catch_mistakes() {
    assert_eq!(
        metrics_in("sum(rate(baid_a_total{job=\"baid\"}[1m])) + sum(baid_b)"),
        [
            ("baid_a_total".to_owned(), true),
            ("baid_b".to_owned(), false)
        ]
    );
    assert_eq!(
        metrics_in("rate(baid_s3_gets_saved_total[1m])"),
        [("baid_s3_gets_saved_total".to_owned(), true)]
    );
    assert_eq!(
        matched_labels(
            "rate(baid_r{job=\"baid\",outcome=\"error\"}[5m]) / rate(baid_r[5m])",
            "baid_r"
        ),
        ["outcome"]
    );
    assert_eq!(
        grouped_by("sum by (source, ending) (x)"),
        ["source", "ending"]
    );
    let m = exported("# TYPE baid_x counter\nbaid_x{outcome=\"hit\",tier=\"ram\"} 1\n");
    assert_eq!(m["baid_x"].0, "counter");
    assert!(m["baid_x"].1.contains("tier"));

    let mut problems = Vec::new();
    check("rate panel", "sum(baid_x)", &m, &[], &mut problems);
    assert_eq!(problems.len(), 1, "an unapproved raw counter");
    problems.clear();
    check("ratio panel", "sum(baid_x)", &m, &["baid_x"], &mut problems);
    assert!(problems.is_empty());
    let gauge = exported("# TYPE baid_x gauge\nbaid_x 0\n");
    check(
        "ratio panel",
        "sum(baid_x)",
        &gauge,
        &["baid_x"],
        &mut problems,
    );
    assert_eq!(problems.len(), 1, "a lifetime total must be a counter");
}
