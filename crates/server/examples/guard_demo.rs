//! BAiD stale-write demo (TG2): a team of agents shares one memory and keeps updating the same
//! few tasks. Each agent reads a task, thinks, then writes the next version of it. When two
//! agents read the same version and both write, one of them silently builds on an outdated
//! view: a lost update.
//!
//! The demo keeps its own ground truth of every write, so it can tell how many updates
//! were really lost, and compares that with what BAiD reported (shadow) or refused
//! (protect). With `--audit-to-neo4j` it also writes the result to Neo4j as a graph. With
//! `--audit-dir` BAiD keeps its audit log (ADR-016) there, and the demo checks the log's
//! report against its own counts. With `--undo` (shadow mode) it then undoes one stale
//! write (ADR-020) and shows that the teammate's fact it buried is back.
//!
//! ```text
//! # in-process memory backend, no setup
//! cargo run -p server --example guard_demo -- --agents 5 --mode shadow
//! cargo run -p server --example guard_demo -- --agents 5 --mode protect
//! cargo run -p server --example guard_demo -- --mode protect --audit-dir target/audit-demo
//! cargo run -p server --example guard_demo -- --mode shadow --undo
//! # Neo4j (see docs/demo-neo4j.md)
//! cargo run -p server --example guard_demo -- --backend bolt --audit-to-neo4j
//! ```

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::print_stdout)] // demo binary

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use adapters::{Credentials, Registry};
use baid_core::AuditConfig;
use baid_core::{
    Config, EntityId, Fact, Filters, MemoryItem, NodeId, RecallRequest, SessionId, TokenBudget,
};
use cache::{RamStore, SystemClock, TierConfig};
use clap::{Parser, ValueEnum};
use pack::TruncatingPacker;
use server::audit::{report, AuditLog};
use server::auth::Tenant;
use server::engine::{Engine, Undo};
use server::http::error::ApiError;
use session::guard::{StaleWrite, WriteState};
use session::Sessions;

#[derive(Clone, Copy, Debug, ValueEnum, PartialEq)]
enum Mode {
    Off,
    Shadow,
    Protect,
}

#[derive(Clone, Copy, Debug, ValueEnum, PartialEq)]
enum BackendKind {
    Memory,
    Bolt,
}

#[derive(Parser, Debug)]
#[command(about = "Agents sharing one memory: how many updates are lost, and what BAiD sees")]
struct Args {
    /// Agents working at the same time.
    #[arg(long, default_value_t = 5)]
    agents: usize,
    /// Updates each agent makes.
    #[arg(long, default_value_t = 20)]
    rounds: usize,
    /// Shared tasks the agents update.
    #[arg(long, default_value_t = 3)]
    tasks: usize,
    /// Longest think time between reading and writing, in ms.
    #[arg(long, default_value_t = 40)]
    think_ms: u64,
    /// The `guard` setting to run with.
    #[arg(long, value_enum, default_value_t = Mode::Shadow)]
    mode: Mode,
    /// Memory backend.
    #[arg(long, value_enum, default_value_t = BackendKind::Memory)]
    backend: BackendKind,
    /// Bolt URL for `--backend bolt` and `--audit-to-neo4j`.
    #[arg(long, default_value = "bolt://127.0.0.1:7687")]
    neo4j_url: String,
    /// Neo4j user.
    #[arg(long, default_value = "neo4j")]
    neo4j_user: String,
    /// Neo4j password (or set NEO4J_PASSWORD).
    #[arg(long, env = "NEO4J_PASSWORD", default_value = "baid-dev-password")]
    neo4j_password: String,
    /// Write the run to Neo4j as a graph of agents, tasks and stale writes.
    #[arg(long)]
    audit_to_neo4j: bool,
    /// Keep BAiD's audit log in this directory and check its report against the run.
    #[arg(long)]
    audit_dir: Option<std::path::PathBuf>,
    /// Seed for the agents' choices.
    #[arg(long, default_value_t = 42)]
    seed: u64,
    /// In protect mode, retry a refused update at once, even when the teammate's write it
    /// was refused for is still pending. By default the agent first waits as the Python SDK's
    /// `StaleWriteError.backoff(attempt)` says (ADR-017).
    #[arg(long)]
    retry_at_once: bool,
    /// After a shadow run, undo one stale write that is still its task's newest, and show
    /// the fact it buried is back (ADR-020).
    #[arg(long)]
    undo: bool,
}

/// SplitMix64: small, deterministic, no dependency.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
}

/// One stale write BAiD reported or refused, for the summary and the Neo4j graph.
#[derive(Clone, Debug)]
struct Event {
    agent: String,
    task: String,
    seen: u64,
    latest: u64,
    by: String,
    refused: bool,
    /// The stale write's item, if it was applied.
    node: Option<NodeId>,
}

#[derive(Default)]
struct Tally {
    applied: usize,
    lost: usize,
    reported: usize,
    caught: usize,
    missed: usize,
    extra: usize,
    refused: usize,
    pending: usize,
    waited: Duration,
    gave_up: usize,
    latencies: Vec<Duration>,
    events: Vec<Event>,
}

fn tenant_config(args: &Args) -> Config {
    let (adapter, url) = match args.backend {
        BackendKind::Memory => ("memory", "memory://".to_owned()),
        BackendKind::Bolt => ("bolt", args.neo4j_url.clone()),
    };
    let guard = match args.mode {
        Mode::Off => "off",
        Mode::Shadow => "shadow",
        Mode::Protect => "protect",
    };
    toml::from_str(&format!(
        "[[tenants]]\nid = \"demo\"\napi_key_env = \"BAID_DEMO_KEY\"\nadapter = \"{adapter}\"\nadapter_url = \"{url}\"\nbackend_timeout = \"5s\"\nguard = \"{guard}\"\n"
    ))
    .expect("valid demo config")
}

fn ent(s: &str) -> EntityId {
    EntityId::new(s).unwrap()
}

#[tokio::main]
async fn main() {
    let args = Args::parse();
    let config = tenant_config(&args);
    let t = Tenant {
        id: config.tenants[0].id.clone(),
        config: Arc::new(config.tenants[0].clone()),
    };
    let user = args.neo4j_user.clone();
    let password = args.neo4j_password.clone();
    let registry = Registry::from_config(&config, |_| Credentials {
        user: Some(user.clone()),
        password: Some(password.clone()),
    })
    .await
    .expect("backend");
    let store = RamStore::new(Arc::new(SystemClock));
    store.add_tenant(t.id.clone(), TierConfig::with_capacity(64 << 20));
    let mut audit_config = AuditConfig::default();
    audit_config.dir.clone_from(&args.audit_dir);
    let (audit_log, audit_writer) = AuditLog::open(&audit_config).expect("audit dir");
    let engine = Arc::new(
        Engine::new(
            Arc::new(store),
            registry,
            Arc::new(TruncatingPacker),
            Arc::new(Sessions::new()),
        )
        .with_audit(audit_log),
    );
    // What the log held for this tenant today before the run, so reruns can share a dir.
    let audit_day = server::audit::today();
    let audit_before = audit_writer
        .as_ref()
        .map(|w| report::build(w.dir(), &t.id, audit_day, audit_day).expect("audit report"));
    let audit_stop = tokio_util::sync::CancellationToken::new();
    let audit_task = audit_writer.clone().map(|w| {
        let engine = Arc::clone(&engine);
        let stop = audit_stop.clone();
        // spawn-ok: demo binary; awaited below before the report is read
        tokio::spawn(async move { w.run(engine.fail_open().counters(), stop).await })
    });

    // A fresh namespace per run, so reruns against Neo4j don't see old versions.
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let run = format!(
        "r{:x}",
        (now.as_micros() as u64) ^ u64::from(std::process::id())
    );
    let tasks: Vec<String> = (1..=args.tasks)
        .map(|i| format!("{run}-task-{i}"))
        .collect();
    let seed_session = SessionId::new("seed").unwrap();
    let mut acknowledged = HashMap::new();
    for task in &tasks {
        let seed = engine
            .remember(&t, &seed_session, fact(task, 0, "seed"))
            .await
            .expect("seed write");
        acknowledged.insert(task.clone(), seed.node);
    }

    // Exact revisions, in the order the demo records write acknowledgements.
    let acknowledged = Arc::new(Mutex::new(acknowledged));
    let tally = Arc::new(Mutex::new(Tally::default()));

    println!(
        "BAiD stale-write demo: {} agents x {} updates on {} shared tasks, mode {:?}, backend {:?}",
        args.agents, args.rounds, args.tasks, args.mode, args.backend
    );
    let started = Instant::now();
    let mut handles = Vec::new();
    for a in 0..args.agents {
        let engine = Arc::clone(&engine);
        let t = t.clone();
        let tasks = tasks.clone();
        let acknowledged = Arc::clone(&acknowledged);
        let tally = Arc::clone(&tally);
        let (rounds, think_ms, mode) = (args.rounds, args.think_ms, args.mode);
        let back_off = !args.retry_at_once;
        let mut rng = Rng(args.seed.wrapping_add(a as u64 * 7919));
        // spawn-ok: demo binary; every task is awaited below before exit
        handles.push(tokio::spawn(async move {
            let name = format!("agent-{}", a + 1);
            let session = SessionId::new(&name).unwrap();
            for _ in 0..rounds {
                let task = tasks[rng.below(tasks.len() as u64) as usize].clone();
                let mut attempts = 0;
                let mut previous: Vec<(String, u64)> = Vec::new();
                loop {
                    attempts += 1;
                    let recall = engine
                        .recall(&t, about(&session, &task))
                        .await
                        .expect("recall");
                    let seen = read_version(&task, &recall.packed.items)
                        .expect("recall returned at least one demo version");
                    tokio::time::sleep(Duration::from_millis(1 + rng.below(think_ms.max(1)))).await;
                    let began = Instant::now();
                    let res = engine
                        .remember(&t, &session, fact(&task, seen + 1, &name))
                        .await;
                    let took = began.elapsed();
                    match res {
                        Ok(w) => {
                            let lost = record_ack(
                                acknowledged.lock().unwrap().get_mut(&task).unwrap(),
                                &recall.packed.items,
                                w.node.clone(),
                            );
                            let reported = !w.stale_writes.is_empty();
                            let node = w.node.clone();
                            let mut tl = tally.lock().unwrap();
                            tl.applied += 1;
                            tl.latencies.push(took);
                            tl.lost += usize::from(lost);
                            tl.reported += usize::from(reported);
                            tl.caught += usize::from(lost && reported);
                            tl.missed += usize::from(lost && !reported);
                            tl.extra += usize::from(reported && !lost);
                            for s in w.stale_writes {
                                tl.events.push(Event {
                                    agent: name.clone(),
                                    task: s.entity.to_string(),
                                    seen: s.seen,
                                    latest: s.latest,
                                    by: s.by.to_string(),
                                    refused: false,
                                    node: Some(node.clone()),
                                });
                            }
                            break;
                        }
                        Err(ApiError::StaleWrite { writes: stale, .. })
                            if mode == Mode::Protect =>
                        {
                            let wait = if back_off {
                                backoff(&stale, attempts, &previous, &mut rng)
                            } else {
                                Duration::ZERO
                            };
                            let give_up = attempts >= 10;
                            previous = reservations(&stale);
                            {
                                let mut tl = tally.lock().unwrap();
                                tl.refused += 1;
                                tl.pending += usize::from(pending(&stale));
                                tl.gave_up += usize::from(give_up);
                                if !give_up {
                                    tl.waited += wait;
                                }
                                for s in stale {
                                    tl.events.push(Event {
                                        agent: name.clone(),
                                        task: s.entity.to_string(),
                                        seen: s.seen,
                                        latest: s.latest,
                                        by: s.by.to_string(),
                                        refused: true,
                                        node: None,
                                    });
                                }
                            }
                            if give_up {
                                break;
                            }
                            // Wait if the teammate's write is still pending, then read again
                            // and retry.
                            tokio::time::sleep(wait).await;
                        }
                        Err(e) => panic!("remember failed: {e}"),
                    }
                }
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    let elapsed = started.elapsed();

    let mut tl = std::mem::take(&mut *tally.lock().unwrap());
    tl.latencies.sort_unstable();
    let pct = |p: f64| {
        tl.latencies
            .get(((tl.latencies.len() as f64 - 1.0) * p).round() as usize)
            .map_or(0.0, |d| d.as_secs_f64() * 1000.0)
    };
    println!();
    println!("  writes applied ............ {}", tl.applied);
    println!(
        "  updates lost .............. {} (previous acknowledged revision absent from the recall)",
        tl.lost
    );
    match args.mode {
        Mode::Off => println!("  BAiD guard ................ off"),
        Mode::Shadow => {
            println!("  reported by BAiD .......... {}", tl.reported);
            println!("    lost and reported ....... {}", tl.caught);
            println!("    lost, not reported ...... {}", tl.missed);
            println!("    reported, not lost ...... {}", tl.extra);
        }
        Mode::Protect => {
            println!(
                "  refused by BAiD ........... {} (agent read again and retried)",
                tl.refused
            );
            println!(
                "    against a pending write . {} ({})",
                tl.pending,
                if args.retry_at_once {
                    "retried at once".to_owned()
                } else {
                    format!("waited {:.2} s in all", tl.waited.as_secs_f64())
                }
            );
            println!("  gave up after 10 tries .... {}", tl.gave_up);
        }
    }
    println!(
        "  remember latency .......... p50 {:.2} ms, p99 {:.2} ms",
        pct(0.50),
        pct(0.99)
    );
    println!(
        "  wall time ................. {:.2} s",
        elapsed.as_secs_f64()
    );

    if let (Some(w), Some(task), Some(before)) = (&audit_writer, audit_task, &audit_before) {
        audit_stop.cancel();
        task.await.unwrap();
        let after =
            report::build(w.dir(), &t.id, audit_day, server::audit::today()).expect("audit report");
        let (sw, b) = (after.total.stale_writes, before.total.stale_writes);
        let (written, refused) = (sw.written - b.written, sw.refused - b.refused);
        let matches = written == tl.reported as u64 && refused == tl.refused as u64;
        println!(
            "  audit log ................. {written} stale writes applied, {refused} refused, in {} ({})",
            w.dir().display(),
            if matches {
                "matches the run"
            } else {
                "DOES NOT match the run"
            }
        );
        assert!(matches, "audit report differs from the demo's own counts");
    }

    if args.undo {
        let newest = acknowledged.lock().unwrap().clone();
        undo_one(&engine, &t, &tl.events, &newest).await;
    }

    if args.audit_to_neo4j {
        match audit_to_neo4j(&args, &run, &tasks, &tl.events).await {
            Ok(n) => println!(
                "\n  wrote {n} stale-write edges to Neo4j (run {run}). In Neo4j Browser:\n  MATCH p=(:BaidAgent)-[s:STALE_WRITE {{run:'{run}'}}]->(:BaidTask)<-[:CHANGED_FIRST {{run:'{run}'}}]-(b:BaidAgent) WHERE b.name = s.by RETURN p"
            ),
            Err(e) => println!("\n  Neo4j audit failed: {e}"),
        }
    }
}

/// Every finding is a teammate's write reserved but not yet confirmed (ADR-017).
fn pending(stale: &[StaleWrite]) -> bool {
    !stale.is_empty()
        && stale
            .iter()
            .all(|s| matches!(s.state, WriteState::Pending { .. }))
}

/// The pending writes a refusal names, as (entity, write number).
fn reservations(stale: &[StaleWrite]) -> Vec<(String, u64)> {
    stale
        .iter()
        .filter(|s| matches!(s.state, WriteState::Pending { .. }))
        .map(|s| (s.entity.to_string(), s.latest))
        .collect()
}

/// The Python SDK's `StaleWriteError.backoff(attempt, previous)`: nothing unless the refusal
/// is pending; then a random wait between half and all of 10 ms, doubling per attempt up to
/// 1 s. From then on, until the reservation expires if the same one (`previous`, the
/// previous refusal's reservations) blocked again, otherwise 0.5 to 1 s.
fn backoff(
    stale: &[StaleWrite],
    attempt: u32,
    previous: &[(String, u64)],
    rng: &mut Rng,
) -> Duration {
    if !pending(stale) {
        return Duration::ZERO;
    }
    let wait_ms = 10u64.saturating_mul(1 << attempt.saturating_sub(1).min(20));
    if wait_ms >= 1000 {
        if reservations(stale).iter().any(|r| previous.contains(r)) {
            return stale
                .iter()
                .filter_map(|s| match s.state {
                    WriteState::Pending { expires_in } => Some(expires_in),
                    _ => None,
                })
                .max()
                .unwrap_or_default();
        }
        return Duration::from_micros(500_000 + rng.below(500_001));
    }
    let half_us = wait_ms * 500;
    Duration::from_micros(half_us + rng.below(half_us + 1))
}

fn about(session: &SessionId, task: &str) -> RecallRequest {
    RecallRequest {
        session: session.clone(),
        query: task.into(),
        // Keep as much task history visible as the recall contract allows. Equal scores
        // need not sort by recency on every backend.
        budget: TokenBudget::new(TokenBudget::MAX).unwrap(),
        filters: Filters {
            entity_ids: vec![ent(task)],
            ..Filters::default()
        },
        max_staleness: None,
    }
}

/// Undoes the latest applied stale write that is still its task's newest acknowledged
/// write, then recalls the task afresh: the fact it buried is back.
async fn undo_one(
    engine: &Engine,
    t: &Tenant,
    events: &[Event],
    acknowledged: &HashMap<String, NodeId>,
) {
    let target = events
        .iter()
        .rev()
        .find(|e| !e.refused && e.node.is_some() && e.node.as_ref() == acknowledged.get(&e.task));
    let Some(e) = target else {
        println!("  undo ...................... no stale write is still its task's newest");
        return;
    };
    let node = e.node.clone().unwrap();
    match engine.undo(t, &node, false, false).await {
        Ok(Undo::Done { item, seq, .. }) => {
            let reader = SessionId::new("after-undo").unwrap();
            let r = engine.recall(t, about(&reader, &e.task)).await.unwrap();
            assert!(
                r.packed.items.iter().all(|i| i.id != node),
                "undone item recalled"
            );
            let suffix = format!(" by {}", e.by);
            let back = r
                .packed
                .items
                .iter()
                .filter(|i| i.text.ends_with(&suffix))
                .max_by_key(|i| read_version(&e.task, std::slice::from_ref(*i)))
                .map(|i| i.text.to_string());
            println!(
                "  undo ...................... removed \"{}\" (undo #{}), written by {} on #{} after #{} by {}",
                item.text,
                seq.unwrap_or_default(),
                e.agent,
                e.seen,
                e.latest,
                e.by
            );
            println!(
                "    buried fact, back ....... \"{}\"",
                back.as_deref().unwrap_or("(not found)")
            );
            assert!(back.is_some(), "the buried fact did not come back");
        }
        Ok(other) => println!("  undo ...................... not done: {other:?}"),
        Err(err) => println!("  undo ...................... refused or failed: {err:?}"),
    }
}

fn read_version(task: &str, items: &[MemoryItem]) -> Option<u64> {
    items
        .iter()
        .filter_map(|item| {
            let rest = item.text.strip_prefix(task)?.strip_prefix(" v")?;
            let (version, _) = rest.split_once(" by ")?;
            version.parse().ok()
        })
        .max()
}

fn record_ack(previous: &mut NodeId, observed: &[MemoryItem], written: NodeId) -> bool {
    // Concurrent writes from the same base can share a display version. The backend id
    // distinguishes the exact revisions, including ones confirmed during this recall.
    let lost = !observed.iter().any(|item| item.id == *previous);
    *previous = written;
    lost
}

fn fact(task: &str, version: u64, by: &str) -> Fact {
    Fact {
        text: format!("{task} v{version} by {by}"),
        entities: vec![ent(task)],
        labels: vec!["guard-demo".into()],
        as_of: None,
        idempotency_key: None,
    }
}

/// Writes the run as a graph: agents, tasks, and one `STALE_WRITE` edge per stale write,
/// from the agent that wrote on an outdated view to the task, plus `CHANGED_FIRST` from the
/// agent whose change it had not seen.
async fn audit_to_neo4j(
    args: &Args,
    run: &str,
    tasks: &[String],
    events: &[Event],
) -> Result<usize, neo4rs::Error> {
    let g = neo4rs::Graph::new(&args.neo4j_url, &args.neo4j_user, &args.neo4j_password).await?;
    for task in tasks {
        g.run(
            neo4rs::query("MERGE (:BaidTask {id: $id, run: $run})")
                .param("id", task.as_str())
                .param("run", run),
        )
        .await?;
    }
    for e in events {
        g.run(
            neo4rs::query(
                "MERGE (a:BaidAgent {name: $agent}) \
                 MERGE (b:BaidAgent {name: $by}) \
                 MERGE (t:BaidTask {id: $task, run: $run}) \
                 CREATE (a)-[:STALE_WRITE {run: $run, seen: $seen, latest: $latest, by: $by, refused: $refused}]->(t) \
                 MERGE (b)-[:CHANGED_FIRST {run: $run}]->(t)",
            )
            .param("agent", e.agent.as_str())
            .param("by", e.by.as_str())
            .param("task", e.task.as_str())
            .param("run", run)
            .param("seen", i64::try_from(e.seen).unwrap_or(i64::MAX))
            .param("latest", i64::try_from(e.latest).unwrap_or(i64::MAX))
            .param("refused", e.refused),
        )
        .await?;
    }
    Ok(events.len())
}

#[cfg(test)]
mod tests {
    use baid_core::MemoryBackend;

    use super::*;

    #[tokio::test]
    async fn counts_an_acknowledgement_the_recall_did_not_contain() {
        let args = Args::parse_from(["guard_demo", "--mode", "off"]);
        let config = tenant_config(&args);
        let tenant = Tenant {
            id: config.tenants[0].id.clone(),
            config: Arc::new(config.tenants[0].clone()),
        };
        let mut registry = Registry::new();
        registry.insert(tenant.id.clone(), Arc::new(MemoryBackend::new()));
        let store = RamStore::new(Arc::new(SystemClock));
        store.add_tenant(tenant.id.clone(), TierConfig::with_capacity(16 << 20));
        let engine = Engine::new(
            Arc::new(store),
            registry,
            Arc::new(TruncatingPacker),
            Arc::new(Sessions::new()),
        );
        let task = "task-one";
        let reader = SessionId::new("reader").unwrap();
        let teammate = SessionId::new("teammate").unwrap();
        let write =
            |session, version, by| engine.remember(&tenant, session, fact(task, version, by));

        write(&teammate, 0, "seed").await.unwrap();
        let earlier = engine.recall(&tenant, about(&reader, task)).await.unwrap();
        let mut previous = write(&teammate, 1, "teammate").await.unwrap().node;
        // Process the earlier snapshot after the teammate's acknowledgement.
        let seen = read_version(task, &earlier.packed.items).unwrap();
        assert_eq!(seen, 0);

        let teammate_view = engine
            .recall(&tenant, about(&teammate, task))
            .await
            .unwrap();
        assert_eq!(read_version(task, &teammate_view.packed.items), Some(1));
        let reader_write = write(&reader, seen + 1, "reader").await.unwrap().node;
        assert!(record_ack(
            &mut previous,
            &earlier.packed.items,
            reader_write
        ));
        // Both revisions display v1. A view containing only the first still missed the second.
        let next = write(&teammate, 2, "teammate").await.unwrap().node;
        assert!(record_ack(&mut previous, &teammate_view.packed.items, next));

        let current = engine.recall(&tenant, about(&reader, task)).await.unwrap();
        assert_eq!(read_version(task, &current.packed.items), Some(2));
        let latest = write(&reader, 3, "reader").await.unwrap().node;
        assert!(!record_ack(&mut previous, &current.packed.items, latest));
    }
}
