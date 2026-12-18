//! The loaders against the local stack: Neo4j (`BAID_TEST_NEO4J_URL`) and S3
//! (`BAID_TEST_S3_URL`, SeaweedFS). Each half is skipped unless its variable is set; `just
//! test-live` sets both. The `tiny-s1-v1` tenants are left in place: re-runs are idempotent.

use std::path::PathBuf;
use std::time::Duration;

use adapters::{BoltBackend, BoltConfig, Resilient, S3Backend, S3Config};
use baid_core::{Backend, BackendQuery, Filters};
use memharness::datagen::{unique_in_text, write_dataset, Scale};
use memharness::dataset::{Dataset, Row};
use memharness::load::{load, load_bolt, LoadOptions};
use memharness::verify::{verify, VerifyOptions};

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn tiny(tag: &str) -> (Scratch, Dataset) {
    let root = std::env::temp_dir().join(format!("memharness-live-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let (dir, _) = write_dataset(&root, Scale::Tiny, 1).expect("datagen");
    (Scratch(root), Dataset::open(&dir).expect("open"))
}

fn quiet() -> LoadOptions {
    LoadOptions {
        concurrency: 8,
        progress_every: None,
    }
}

async fn bolt() -> Option<Resilient<BoltBackend>> {
    let Ok(url) = std::env::var("BAID_TEST_NEO4J_URL") else {
        eprintln!("skipped: set BAID_TEST_NEO4J_URL (see `just test-live`)");
        return None;
    };
    let password =
        std::env::var("BAID_TEST_NEO4J_PASSWORD").unwrap_or_else(|_| "baid-dev-password".into());
    let b = BoltBackend::connect(BoltConfig {
        user: Some("neo4j".into()),
        password: Some(password),
        max_connections: 12,
        call_timeout: Duration::from_secs(10),
        ..BoltConfig::new(url)
    })
    .await
    .expect("connect");
    Some(Resilient::with_defaults(b, Duration::from_secs(30)))
}

fn s3() -> Option<Resilient<S3Backend>> {
    let Ok(url) = std::env::var("BAID_TEST_S3_URL") else {
        eprintln!("skipped: set BAID_TEST_S3_URL (see `just test-live`)");
        return None;
    };
    let b = S3Backend::connect(S3Config {
        url,
        access_key: Some(std::env::var("BAID_TEST_S3_KEY").unwrap_or_else(|_| "baid".into())),
        secret_key: Some(
            std::env::var("BAID_TEST_S3_SECRET").unwrap_or_else(|_| "baid-dev-password".into()),
        ),
        call_timeout: Duration::from_secs(10),
        scan_limit: 1_000,
    })
    .expect("s3");
    Some(Resilient::with_defaults(b, Duration::from_secs(30)))
}

async fn load_twice_and_verify<B: Backend>(b: &B, ds: &Dataset, full_text: bool) {
    let first = load(b, ds, &quiet(), "first").await.expect("load");
    let second = load(b, ds, &quiet(), "second").await.expect("load");
    assert_eq!(first.written, 200);
    assert_eq!(first.acks, second.acks, "a re-load stored new memories");
    let r = verify(
        b,
        ds,
        &VerifyOptions {
            samples_per_tenant: 40,
            full_text,
            ..VerifyOptions::default()
        },
    )
    .await
    .expect("verify");
    eprintln!("{r}");
    assert!(r.ok(), "verification failed:\n{r}");
}

#[tokio::test]
async fn loads_into_neo4j() {
    let Some(b) = bolt().await else { return };
    let (_tmp, ds) = tiny("bolt");
    load_twice_and_verify(&b, &ds, true).await;
}

#[tokio::test]
async fn loads_into_s3() {
    let Some(b) = s3() else { return };
    let (_tmp, ds) = tiny("s3");
    load_twice_and_verify(&b, &ds, false).await;
}

/// Unique words are letters only, so Neo4j's full-text analyser keeps each one as a single
/// token: an unfiltered search for one returns exactly its memory.
#[tokio::test]
async fn a_unique_word_search_on_neo4j_returns_exactly_one_memory() {
    let Some(b) = bolt().await else { return };
    let (_tmp, ds) = tiny("bolt-words");
    load(&b, &ds, &quiet(), "words").await.expect("load");
    let rows: Vec<Row> = ds
        .rows()
        .expect("rows")
        .map(|r| r.expect("row"))
        .filter(|r| r.n % 5 == 0)
        .collect();
    assert_eq!(rows.len(), 40);
    for row in rows {
        let q = BackendQuery::Search {
            text: row.unique.clone(),
            filters: Filters::default(),
            limit: 10,
        };
        let res = b
            .query_batch(&row.tenant, std::slice::from_ref(&q))
            .await
            .expect("search");
        let items = &res[0].items;
        assert_eq!(items.len(), 1, "{}: {items:?}", row.unique);
        assert_eq!(unique_in_text(&items[0].text), Some(row.n));
        assert_eq!(&*items[0].text, row.text.as_str());
    }
}

/// G29 regression: a write storm in which many calls time out mid-transaction must leave
/// every pooled connection in step. Without plan G29's fix A (each call runs to completion
/// on its own task), neo4rs 0.8 recycles connections dropped while awaiting a reply, and
/// this fails: a `COMMIT` answered by a record, a write that "returned no row", or reads
/// that return another request's rows.
///
/// 3,000 rows of `small`, one fresh tenant (so the hub entities are contended), 64 writes in
/// flight, a 2 s call timeout. Then every row is searched for by its unique word on the
/// same backend, so every pooled connection is exercised. The tenant is deleted at the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_timeout_storm_leaves_bolt_connections_in_step() {
    use futures::{stream, StreamExt};
    use memharness::datagen::generate;

    const ROWS: usize = 3_000;
    const IN_FLIGHT: usize = 64;
    let Ok(url) = std::env::var("BAID_TEST_NEO4J_URL") else {
        eprintln!("skipped: set BAID_TEST_NEO4J_URL (see `just test-live`)");
        return;
    };
    let password =
        std::env::var("BAID_TEST_NEO4J_PASSWORD").unwrap_or_else(|_| "baid-dev-password".into());
    let started = std::time::Instant::now();
    let b = BoltBackend::connect(BoltConfig {
        password: Some(password.clone()),
        max_connections: IN_FLIGHT + 4,
        call_timeout: Duration::from_secs(2),
        // Generous caps keep the storm heavy; the caps themselves are tested in bolt.rs.
        max_detached_per_tenant: IN_FLIGHT,
        max_detached: IN_FLIGHT,
        ..BoltConfig::new(url.clone())
    })
    .await
    .expect("connect");
    let raw = neo4rs::Graph::new(url, "neo4j", password)
        .await
        .expect("raw");
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_millis();
    let tenant = baid_core::TenantId::new(format!("g29-{stamp}")).expect("tenant");
    let mut rows: Vec<Row> = Vec::new();
    generate(Scale::Small, 46, |mut r| {
        if rows.len() < ROWS {
            r.tenant = tenant.clone();
            rows.push(r);
        }
        Ok(())
    })
    .expect("generate");

    // A desynced connection shows itself as one of these (or as wrong rows, below).
    let desync = |m: &str| {
        m.contains("returned no row")
            || m.contains("another tenant")
            || ["Record(", "Success("].iter().any(|r| {
                m.contains(&format!("unexpected response for COMMIT: {r}"))
                    || m.contains(&format!("unexpected response for BEGIN: {r}"))
                    || m.contains(&format!(": Ok({r}"))
            })
    };
    let outcomes: Vec<(u64, Vec<String>, bool)> = stream::iter(rows.iter())
        .map(|r| {
            let b = &b;
            async move {
                let fact = r.fact("g29");
                let mut errors = Vec::new();
                for attempt in 0..30 {
                    match b.write(&r.tenant, &fact).await {
                        Ok(_) => return (r.n, errors, true),
                        Err(e) => {
                            errors.push(e.to_string());
                            tokio::time::sleep(Duration::from_millis(50 * (attempt + 1))).await;
                        }
                    }
                }
                (r.n, errors, false)
            }
        })
        .buffer_unordered(IN_FLIGHT)
        .collect()
        .await;
    let storm = started.elapsed();
    let errors: Vec<&String> = outcomes.iter().flat_map(|(_, e, _)| e).collect();
    let timeouts = errors.iter().filter(|e| e.contains("timed out")).count();
    let desynced: Vec<&&String> = errors.iter().filter(|e| desync(e)).collect();
    let unwritten = outcomes.iter().filter(|(_, _, ok)| !ok).count();
    eprintln!(
        "storm: {ROWS} writes in {storm:?}, {} errors ({timeouts} timeouts), {} desync errors, {unwritten} unwritten; {:?}",
        errors.len(),
        desynced.len(),
        b.stats()
    );
    let first_desync = desynced
        .first()
        .map(|e| e.chars().take(300).collect::<String>());

    // Let the detached calls finish, then search for every row on the same backend.
    let drain = std::time::Instant::now();
    while b.stats().detached > 0 && drain.elapsed() < Duration::from_secs(60) {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let wrong: Vec<String> = stream::iter(rows.iter())
        .map(|r| {
            let b = &b;
            async move {
                let q = BackendQuery::Search {
                    text: r.unique.clone(),
                    filters: Filters::default(),
                    limit: 10,
                };
                let mut last = String::new();
                // Errors (timeouts, the detached-call cap) are retried with backoff, as a
                // caller would; only wrong answers and persistent errors count.
                for attempt in 0..20 {
                    match b.query_batch(&r.tenant, std::slice::from_ref(&q)).await {
                        Ok(res) => {
                            let items = &res[0].items;
                            if items.len() == 1 && &*items[0].text == r.text.as_str() {
                                return None;
                            }
                            return Some(format!("row {}: {} items", r.n, items.len()));
                        }
                        Err(e) => {
                            last = e.to_string();
                            tokio::time::sleep(Duration::from_millis(100 * (attempt + 1))).await;
                        }
                    }
                }
                Some(format!("row {}: {last}", r.n))
            }
        })
        .buffer_unordered(IN_FLIGHT)
        .filter_map(|x| async move { x })
        .collect()
        .await;
    let stats = b.stats();
    for w in wrong.iter().take(4) {
        eprintln!("wrong: {}", w.chars().take(400).collect::<String>());
    }
    eprintln!(
        "check: {ROWS} searches, {} wrong; total {:?}; {stats:?}",
        wrong.len(),
        started.elapsed()
    );

    raw.run(
        neo4rs::query(
            "MATCH (n) WHERE (n:BaidMemory OR n:BaidEntity) AND n.tenant = $t DETACH DELETE n",
        )
        .param("t", tenant.as_str()),
    )
    .await
    .expect("cleanup");

    assert!(
        timeouts > 0,
        "the storm must time calls out mid-transaction to test anything"
    );
    assert_eq!(first_desync, None, "{} desync errors", desynced.len());
    assert_eq!((stats.desyncs, stats.foreign_rows), (0, 0), "{stats:?}");
    assert_eq!(unwritten, 0, "rows never written");
    assert!(
        wrong.is_empty(),
        "{} wrong answers, e.g. {:?}",
        wrong.len(),
        wrong.first()
    );
}

/// 128 straddles the 100-row tenant boundary. Re-slicing and reverting to the
/// singleton path must return exactly the same row-to-node mapping.
#[tokio::test]
async fn bolt_batches_resume_across_tenants_and_batch_sizes() {
    let Some(b) = bolt().await else { return };
    let root = tempfile::tempdir().expect("scratch dataset");
    let (dir, _) = write_dataset(root.path(), Scale::Tiny, 427).expect("generate");
    let ds = Dataset::open(dir).expect("dataset");
    let first = load_bolt(&b, &ds, &quiet(), 128).await.expect("batch");
    assert_eq!((first.written, first.batches), (200, 3));
    for size in [37, 1] {
        let again = load_bolt(&b, &ds, &quiet(), size).await.expect("resume");
        assert_eq!(first.acks, again.acks);
        assert_eq!(again.written, 200);
        if size == 1 {
            assert_eq!(again.batches, 200);
        }
    }
    let report = verify(
        &b,
        &ds,
        &VerifyOptions {
            full_text: true,
            ..VerifyOptions::default()
        },
    )
    .await
    .expect("verify");
    assert!(report.ok(), "{report}");
}
