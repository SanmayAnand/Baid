//! What the stale-write guard costs (plan task P4): the time it adds to each call and the
//! memory it keeps per session.
//!
//! **Time.** Each run starts three BAiDs, one each with `guard = off`, `shadow` and
//! `protect`, and three teams of agents replay the same seeded workload against them at
//! the same time, so whatever else the machine does falls on every mode alike. A mode's
//! percentiles minus `off`'s, in the same run, are what the guard adds. Each is measured two
//! ways: `--via engine` calls BAiD's engine in process, which is the work BAiD itself does;
//! `--via http` calls a real BAiD on loopback (its own runtime and thread), which is what an
//! agent on the same host sees. Two paths, measured separately:
//!
//! - **proxy**: agents `recall` an entity, think, then `remember` a fact about it. BAiD is in
//!   the path with the guard off too, so the guard's cost is the difference from `off`.
//! - **wrapper** (ADR-014): agents keep their memory in their own store and tell BAiD about
//!   it: `ledger/reads` before a read, `ledger/check` with `reserve` before a write, then
//!   `ledger/writes` once the store has it. Without the guard a wrapper makes none of these
//!   calls, so all of their time is added; `off` shows the floor.
//!
//! A fourth team runs `shadow` with the write history off (`history_max_records = 0`), so
//! `shadow` minus that team, in the same run, is what the history (ADR-020) adds per call.
//!
//! In protect a refused write is read again and retried (up to 10 tries, waiting first when
//! the teammate's write is still pending). Refused calls skip the backend, so they are
//! counted but kept out of the write percentiles; `first try` is the proxy writes that went
//! through at once.
//!
//! **Memory.** A counting allocator measures the session table and the ledger directly:
//! bytes per session, with the guard off (session table only) and on, after it has seen
//! 1, 10, 100, 1000 and 4096 entities (the cap per session), and bytes per entity written
//! (tenant-wide, not per session). And the write history (ADR-020) at the default cap of
//! 65,536 records: bytes per record, in total, and what `baid_history_bytes` estimates.
//!
//! ```text
//! cargo run --release -p server --example guard_overhead
//! cargo run --release -p server --example guard_overhead -- --agents 50 --rounds 40
//! cargo run --release -p server --example guard_overhead -- --backend bolt
//! cargo run --release -p server --example guard_overhead -- --path proxy --via http
//! cargo run --release -p server --example guard_overhead -- --only memory
//! ```

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::print_stdout)] // benchmark binary
#![allow(unsafe_code)] // the counting allocator below; it only delegates to `System`

use std::alloc::{GlobalAlloc, Layout, System};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use adapters::{Credentials, Registry};
use baid_core::{
    Config, EntityId, Fact, Filters, NodeId, RecallRequest, SessionId, TenantId, TokenBudget,
};
use cache::RamStore;
use clap::{Parser, ValueEnum};
use pack::TruncatingPacker;
use reqwest::StatusCode;
use serde_json::{json, Value};
use server::auth::Tenant;
use server::config::resolve_secrets;
use server::engine::Engine;
use server::history::{History, HistoryPath, WriteRecord};
use server::http::error::ApiError;
use server::http::public_router;
use server::state::State;
use session::{EntityView, ReservationId, Sessions, WriteState};

/// Live heap bytes, kept by [`Counting`].
static LIVE: AtomicI64 = AtomicI64::new(0);

/// `System`, counting the bytes it holds.
struct Counting;

// SAFETY: every method forwards to `System` with the caller's arguments unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller upholds `GlobalAlloc::alloc`'s contract.
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            LIVE.fetch_add(layout.size() as i64, Ordering::Relaxed);
        }
        p
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: as for `alloc`.
        let p = unsafe { System.alloc_zeroed(layout) };
        if !p.is_null() {
            LIVE.fetch_add(layout.size() as i64, Ordering::Relaxed);
        }
        p
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `ptr` came from this allocator with `layout`.
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub(layout.size() as i64, Ordering::Relaxed);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: the caller upholds `GlobalAlloc::realloc`'s contract.
        let p = unsafe { System.realloc(ptr, layout, new_size) };
        if !p.is_null() {
            LIVE.fetch_add(new_size as i64 - layout.size() as i64, Ordering::Relaxed);
        }
        p
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

const KEY: &str = "guard-overhead-key-0123456789";
const MODES: [Mode; 4] = [Mode::Off, Mode::NoHistory, Mode::Shadow, Mode::Protect];
const MAX_TRIES: u32 = 10;

#[derive(Clone, Copy, Debug, ValueEnum, PartialEq)]
enum Mode {
    Off,
    /// Shadow with the write history off.
    NoHistory,
    Shadow,
    Protect,
}

impl Mode {
    fn as_str(self) -> &'static str {
        match self {
            Mode::Off => "off",
            Mode::NoHistory => "no-hist",
            Mode::Shadow => "shadow",
            Mode::Protect => "protect",
        }
    }

    fn guard(self) -> &'static str {
        match self {
            Mode::Off => "off",
            Mode::NoHistory | Mode::Shadow => "shadow",
            Mode::Protect => "protect",
        }
    }

    fn history_max_records(self) -> u32 {
        match self {
            Mode::NoHistory => 0,
            _ => 65_536,
        }
    }
}

#[derive(Clone, Copy, Debug, ValueEnum, PartialEq)]
enum Path {
    Proxy,
    Wrapper,
}

#[derive(Clone, Copy, Debug, ValueEnum, PartialEq)]
enum Via {
    Engine,
    Http,
}

#[derive(Clone, Copy, Debug, ValueEnum, PartialEq)]
enum Only {
    Time,
    Memory,
}

#[derive(Clone, Copy, Debug, ValueEnum, PartialEq)]
enum BackendKind {
    Memory,
    Bolt,
}

#[derive(Parser, Debug)]
#[command(about = "What the stale-write guard adds per call, and what it keeps per session")]
struct Args {
    /// Agents working at the same time.
    #[arg(long, default_value_t = 5)]
    agents: usize,
    /// Updates each agent makes per run.
    #[arg(long, default_value_t = 200)]
    rounds: usize,
    /// Entities the agents pick from. Fewer means more conflicts, so more refusals in protect.
    #[arg(long, default_value_t = 1000)]
    entities: u64,
    /// Longest think time between reading and writing, in ms; 0 for none.
    #[arg(long, default_value_t = 10)]
    think_ms: u64,
    /// Wrapper path: time the team's own store takes to apply a write, in ms; 0 for none.
    #[arg(long, default_value_t = 2)]
    store_ms: u64,
    /// Runs. Each starts a fresh BAiD per mode.
    #[arg(long, default_value_t = 3)]
    runs: usize,
    /// Which path to measure; both if not given.
    #[arg(long, value_enum)]
    path: Option<Path>,
    /// Measure in process or over HTTP; both if not given.
    #[arg(long, value_enum)]
    via: Option<Via>,
    /// Measure only time or only memory.
    #[arg(long, value_enum)]
    only: Option<Only>,
    /// Memory backend for the proxy path (the wrapper path never reaches one).
    #[arg(long, value_enum, default_value_t = BackendKind::Memory)]
    backend: BackendKind,
    /// Bolt URL for `--backend bolt`.
    #[arg(long, default_value = "bolt://127.0.0.1:7687")]
    neo4j_url: String,
    /// Neo4j user.
    #[arg(long, default_value = "neo4j")]
    neo4j_user: String,
    /// Neo4j password (or set NEO4J_PASSWORD).
    #[arg(long, env = "NEO4J_PASSWORD", default_value = "baid-dev-password")]
    neo4j_password: String,
    /// Seed for the agents' choices.
    #[arg(long, default_value_t = 42)]
    seed: u64,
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

fn main() {
    let args = Args::parse();
    if args.only != Some(Only::Time) {
        memory();
    }
    if args.only != Some(Only::Memory) {
        let paths = match args.path {
            Some(p) => vec![p],
            None => vec![Path::Proxy, Path::Wrapper],
        };
        let vias = match args.via {
            Some(v) => vec![v],
            None => vec![Via::Engine, Via::Http],
        };
        let rt = tokio::runtime::Runtime::new().unwrap();
        for path in paths {
            for &via in &vias {
                rt.block_on(time(&args, path, via));
            }
        }
    }
}

// --- Time --------------------------------------------------------------------------------

/// One team's calls in one run, by kind. Proxy: `recall`, `remember` (applied), `refused`.
/// Wrapper: `read`, `check` (let through), `report`, `write` (check plus report), `refused`.
#[derive(Default)]
struct Samples {
    kinds: Vec<(&'static str, Vec<Duration>)>,
    refused: usize,
    gave_up: usize,
}

impl Samples {
    fn push(&mut self, kind: &'static str, d: Duration) {
        match self.kinds.iter_mut().find(|(k, _)| *k == kind) {
            Some((_, v)) => v.push(d),
            None => self.kinds.push((kind, vec![d])),
        }
    }

    fn merge(&mut self, other: Samples) {
        for (k, v) in other.kinds {
            for d in v {
                self.push(k, d);
            }
        }
        self.refused += other.refused;
        self.gave_up += other.gave_up;
    }

    /// The `p` quantile of `kind`, in µs.
    fn pct(&mut self, kind: &str, p: f64) -> Option<f64> {
        let v = &mut self.kinds.iter_mut().find(|(k, _)| *k == kind)?.1;
        v.sort_unstable();
        let i = ((v.len() as f64 - 1.0) * p).round() as usize;
        v.get(i).map(|d| d.as_secs_f64() * 1e6)
    }
}

/// A BAiD on its own runtime and thread, serving the public API on loopback.
struct Server {
    addr: SocketAddr,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Server {
    fn start(config: Config) -> Server {
        let (tx, rx) = std::sync::mpsc::channel();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let thread = std::thread::spawn(move || {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async move {
                let secrets = resolve_secrets(&config, |k| match k {
                    "BAID_BENCH_KEY" => Some(KEY.to_owned()),
                    _ => std::env::var(k).ok(),
                })
                .expect("secrets");
                let state = State::build(config, secrets).await.expect("BAiD state");
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                tx.send(listener.local_addr().unwrap()).unwrap();
                axum::serve(listener, public_router(state))
                    .with_graceful_shutdown(async {
                        let _ = stopped.await;
                    })
                    .await
                    .unwrap();
            });
        });
        let addr = rx.recv().expect("BAiD started");
        Server {
            addr,
            stop: Some(stop),
            thread: Some(thread),
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

fn config(args: &Args, path: Path, mode: Mode) -> Config {
    let backend = match (path, args.backend) {
        (Path::Proxy, BackendKind::Bolt) => {
            // The adapter reads its credentials through `*_env` names; hand them over.
            std::env::set_var("BAID_BENCH_NEO4J_USER", &args.neo4j_user);
            std::env::set_var("BAID_BENCH_NEO4J_PASSWORD", &args.neo4j_password);
            format!(
                "adapter = \"bolt\"\nadapter_url = \"{}\"\nadapter_user_env = \"BAID_BENCH_NEO4J_USER\"\nadapter_password_env = \"BAID_BENCH_NEO4J_PASSWORD\"\n",
                args.neo4j_url
            )
        }
        // The wrapper path never reaches a backend.
        _ => "adapter = \"memory\"\nadapter_url = \"memory://\"\n".to_owned(),
    };
    toml::from_str(&format!(
        "[[tenants]]\nid = \"bench\"\napi_key_env = \"BAID_BENCH_KEY\"\n{backend}backend_timeout = \"5s\"\nguard = \"{}\"\nhistory_max_records = {}\n",
        mode.guard(),
        mode.history_max_records()
    ))
    .expect("valid config")
}

/// An engine built as `State::build` builds it, called in process.
async fn engine(args: &Args, config: &Config) -> Target {
    let tenant = Tenant {
        id: config.tenants[0].id.clone(),
        config: Arc::new(config.tenants[0].clone()),
    };
    let (user, password) = (args.neo4j_user.clone(), args.neo4j_password.clone());
    let registry = Registry::from_config(config, |_| Credentials {
        user: Some(user.clone()),
        password: Some(password.clone()),
    })
    .await
    .expect("backend");
    let engine = Engine::new(
        Arc::new(RamStore::from_config(config)),
        registry,
        Arc::new(TruncatingPacker),
        Arc::new(Sessions::new()),
    );
    Target::Engine {
        engine: Arc::new(engine),
        tenant,
    }
}

async fn time(args: &Args, path: Path, via: Via) {
    let backend = match (path, args.backend) {
        (Path::Proxy, BackendKind::Bolt) => "Neo4j",
        _ => "memory",
    };
    println!(
        "\n{path:?} path via {via:?}: {} agents x {} updates on {} entities, think up to {} ms{}, backend {backend}, {} runs",
        args.agents,
        args.rounds,
        args.entities,
        args.think_ms,
        if path == Path::Wrapper {
            format!(", store write {} ms", args.store_ms)
        } else {
            String::new()
        },
        args.runs,
    );
    let kinds: &[&str] = match path {
        Path::Proxy => &["recall", "remember", "first try"],
        Path::Wrapper => &["read", "check", "report", "write"],
    };
    let mut results: Vec<Vec<RunStats>> = vec![Vec::new(); MODES.len()];
    for run in 0..args.runs {
        // One BAiD per mode, the three teams at once: whatever the machine does meanwhile
        // falls on every mode alike.
        let mut servers = Vec::new();
        let mut targets = Vec::new();
        for mode in MODES {
            let config = config(args, path, mode);
            targets.push(match via {
                Via::Engine => engine(args, &config).await,
                Via::Http => {
                    let server = Server::start(config);
                    let target = Target::Http {
                        http: reqwest::Client::builder()
                            .pool_max_idle_per_host(args.agents)
                            .build()
                            .unwrap(),
                        base: format!("http://{}", server.addr),
                    };
                    servers.push(server);
                    target
                }
            });
        }
        let teams = MODES
            .iter()
            .zip(&targets)
            .map(|(&mode, target)| run_agents(args, mode, target, run, path));
        let samples = futures::future::join_all(teams).await;
        drop(servers);
        for (m, mut s) in samples.into_iter().enumerate() {
            let stats = kinds
                .iter()
                .map(|kind| {
                    (
                        s.pct(kind, 0.50).unwrap_or(f64::NAN),
                        s.pct(kind, 0.99).unwrap_or(f64::NAN),
                    )
                })
                .collect();
            results[m].push((stats, s.refused, s.gave_up));
        }
    }

    println!("  per call, µs, p50 / p99, ranges across runs; \"+\" is the difference from off in the same run");
    for (m, mode) in MODES.iter().enumerate() {
        let r = &results[m];
        let mut line = format!("  {:<8}", mode.as_str());
        for (i, kind) in kinds.iter().enumerate() {
            let p50: Vec<f64> = r.iter().map(|x| x.0[i].0).collect();
            let p99: Vec<f64> = r.iter().map(|x| x.0[i].1).collect();
            line += &format!(" | {kind} {} / {}", range(&p50), range(&p99));
            if *mode != Mode::Off {
                let d = |q: fn(&(f64, f64)) -> f64| -> Vec<f64> {
                    (0..r.len())
                        .map(|j| q(&r[j].0[i]) - q(&results[0][j].0[i]))
                        .collect()
                };
                line += &format!(" (+{} / +{})", range(&d(|x| x.0)), range(&d(|x| x.1)));
            }
        }
        if *mode == Mode::Protect {
            let refused: Vec<f64> = r.iter().map(|x| x.1 as f64).collect();
            let gave_up: Vec<f64> = r.iter().map(|x| x.2 as f64).collect();
            line += &format!(
                " | refused {} | gave up {}",
                range(&refused),
                range(&gave_up)
            );
        }
        println!("{line}");
    }
    // What the write history adds: shadow minus shadow without it, run by run.
    let at = |m: Mode| MODES.iter().position(|x| *x == m).unwrap();
    let (on, off) = (&results[at(Mode::Shadow)], &results[at(Mode::NoHistory)]);
    let mut line = format!("  {:<8}", "history");
    for (i, kind) in kinds.iter().enumerate() {
        let d = |q: fn(&(f64, f64)) -> f64| -> Vec<f64> {
            (0..on.len())
                .map(|j| q(&on[j].0[i]) - q(&off[j].0[i]))
                .collect()
        };
        line += &format!(
            " | {kind} +{} / +{}",
            range(&d(|x| x.0)),
            range(&d(|x| x.1))
        );
    }
    println!("{line}   (shadow minus no-hist)");
}

/// One team's run: (p50, p99) per kind in µs, then refusals and give-ups.
type RunStats = (Vec<(f64, f64)>, usize, usize);

/// `a to b`, or `a` when equal, to whole µs below 100 µs and to 10 µs above.
fn range(v: &[f64]) -> String {
    let round = |x: f64| {
        if x.abs() < 100.0 {
            x.round()
        } else {
            (x / 10.0).round() * 10.0
        }
    };
    let lo = round(v.iter().copied().fold(f64::INFINITY, f64::min));
    let hi = round(v.iter().copied().fold(f64::NEG_INFINITY, f64::max));
    if lo == hi {
        format!("{lo}")
    } else {
        format!("{lo} to {hi}")
    }
}

async fn run_agents(args: &Args, mode: Mode, target: &Target, run: usize, path: Path) -> Samples {
    // Entities unique to this run and mode, so runs on Neo4j don't share history.
    let prefix = format!("r{run}-{}-{:x}", mode.as_str(), std::process::id());
    let teams = (0..args.agents).map(|a| {
        let agent = Agent {
            target: target.clone(),
            session: format!("agent-{}", a + 1),
            prefix: prefix.clone(),
            rng: Rng(args.seed.wrapping_add(a as u64 * 7919)),
            entities: args.entities,
            think_ms: args.think_ms,
            store_ms: args.store_ms,
            mode,
        };
        let rounds = args.rounds;
        // spawn-ok: benchmark binary; every task is awaited below
        tokio::spawn(async move {
            agent.target.warm_up().await;
            match path {
                Path::Proxy => agent.proxy(rounds).await,
                Path::Wrapper => agent.wrapper(rounds).await,
            }
        })
    });
    let mut all = Samples::default();
    for s in futures::future::join_all(teams).await {
        all.merge(s.unwrap());
    }
    all
}

/// What the agents call: BAiD over HTTP, or its engine in process.
#[derive(Clone)]
enum Target {
    Http { http: reqwest::Client, base: String },
    Engine { engine: Arc<Engine>, tenant: Tenant },
}

/// How a write or a check went.
enum Outcome {
    /// Let through, with the reservation's id when one was made.
    Done(Option<String>),
    /// Refused (protect); `true` when every finding is a teammate's pending write.
    Refused(bool),
}

impl Target {
    /// Opens the connection first, so no measured call pays for it.
    async fn warm_up(&self) {
        if let Target::Http { http, base } = self {
            let res = http.get(format!("{base}/healthz")).send().await;
            assert!(res.expect("BAiD answers").status().is_success());
        }
    }

    async fn post(
        http: &reqwest::Client,
        base: &str,
        path: &str,
        body: Value,
    ) -> (StatusCode, Value) {
        let res = http
            .post(format!("{base}{path}"))
            .bearer_auth(KEY)
            .json(&body)
            .send()
            .await
            .expect("BAiD answers");
        let status = res.status();
        let bytes = res.bytes().await.expect("body");
        let value = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).expect("JSON body")
        };
        (status, value)
    }

    async fn recall(&self, session: &str, entity: &str) -> Duration {
        match self {
            Target::Http { http, base } => {
                let body = json!({"session_id": session, "query": entity, "entity_ids": [entity]});
                let began = Instant::now();
                let (status, _) = Self::post(http, base, "/v1/recall", body).await;
                let took = began.elapsed();
                assert_eq!(status, StatusCode::OK, "recall");
                took
            }
            Target::Engine { engine, tenant } => {
                let req = RecallRequest {
                    session: SessionId::new(session).unwrap(),
                    query: entity.into(),
                    budget: TokenBudget::default(),
                    filters: Filters {
                        entity_ids: vec![EntityId::new(entity).unwrap()],
                        ..Filters::default()
                    },
                    max_staleness: None,
                };
                let began = Instant::now();
                engine.recall(tenant, req).await.expect("recall");
                began.elapsed()
            }
        }
    }

    async fn remember(
        &self,
        session: &str,
        entity: &str,
        text: String,
        key: String,
    ) -> (Outcome, Duration) {
        match self {
            Target::Http { http, base } => {
                let body = json!({
                    "session_id": session, "text": text, "entities": [entity], "idempotency_key": key,
                });
                let began = Instant::now();
                let (status, body) = Self::post(http, base, "/v1/remember", body).await;
                (http_outcome(status, &body, "remember"), began.elapsed())
            }
            Target::Engine { engine, tenant } => {
                let session = SessionId::new(session).unwrap();
                let fact = Fact {
                    text,
                    entities: vec![EntityId::new(entity).unwrap()],
                    labels: Vec::new(),
                    as_of: None,
                    idempotency_key: Some(key),
                };
                let began = Instant::now();
                let res = engine.remember(tenant, &session, fact).await;
                let took = began.elapsed();
                (engine_outcome(res.map(|_| None)), took)
            }
        }
    }

    async fn read(&self, session: &str, entity: &str) -> Duration {
        match self {
            Target::Http { http, base } => {
                let body = json!({"session_id": session, "entities": [entity]});
                let began = Instant::now();
                let (status, _) = Self::post(http, base, "/v1/ledger/reads", body).await;
                let took = began.elapsed();
                assert_eq!(status, StatusCode::NO_CONTENT, "ledger reads");
                took
            }
            Target::Engine { engine, tenant } => {
                let (session, entity) = (
                    SessionId::new(session).unwrap(),
                    [EntityId::new(entity).unwrap()],
                );
                let began = Instant::now();
                engine
                    .ledger_read(tenant, &session, &entity)
                    .expect("ledger read");
                began.elapsed()
            }
        }
    }

    async fn check(&self, session: &str, entity: &str) -> (Outcome, Duration) {
        match self {
            Target::Http { http, base } => {
                let body = json!({"session_id": session, "entities": [entity], "reserve": true});
                let began = Instant::now();
                let (status, body) = Self::post(http, base, "/v1/ledger/check", body).await;
                let took = began.elapsed();
                let outcome = match http_outcome(status, &body, "ledger check") {
                    Outcome::Done(_) => {
                        Outcome::Done(body["reservation"]["id"].as_str().map(str::to_owned))
                    }
                    refused => refused,
                };
                (outcome, took)
            }
            Target::Engine { engine, tenant } => {
                let (session, entity) = (
                    SessionId::new(session).unwrap(),
                    [EntityId::new(entity).unwrap()],
                );
                let began = Instant::now();
                let res = engine.ledger_check(tenant, &session, &entity, &[], true);
                let took = began.elapsed();
                let res = res.map(|c| c.reservation.map(|r| r.id.as_str().to_owned()));
                (engine_outcome(res), took)
            }
        }
    }

    async fn report(&self, session: &str, entity: &str, reservation: Option<String>) -> Duration {
        match self {
            Target::Http { http, base } => {
                let mut body = json!({"session_id": session, "entities": [entity]});
                if let Some(id) = reservation {
                    body["reservation"] = json!(id);
                }
                let began = Instant::now();
                let (status, body) = Self::post(http, base, "/v1/ledger/writes", body).await;
                let took = began.elapsed();
                assert_eq!(status, StatusCode::NO_CONTENT, "ledger writes: {body}");
                took
            }
            Target::Engine { engine, tenant } => {
                let (session, entity) = (
                    SessionId::new(session).unwrap(),
                    [EntityId::new(entity).unwrap()],
                );
                let id = reservation.map(|r| ReservationId::new(r).unwrap());
                let began = Instant::now();
                engine
                    .ledger_written(tenant, &session, &entity, &[], id.as_ref())
                    .await
                    .expect("ledger write");
                began.elapsed()
            }
        }
    }

    async fn end(&self, session: &str) {
        match self {
            Target::Http { http, base } => {
                let res = http
                    .delete(format!("{base}/v1/sessions/{session}"))
                    .bearer_auth(KEY)
                    .send()
                    .await
                    .expect("BAiD answers");
                assert!(res.status().is_success(), "end session");
            }
            Target::Engine { engine, tenant } => {
                engine.end_session(tenant, &SessionId::new(session).unwrap());
            }
        }
    }
}

fn http_outcome(status: StatusCode, body: &Value, what: &str) -> Outcome {
    match status {
        StatusCode::OK => Outcome::Done(None),
        StatusCode::CONFLICT => {
            let findings = body["error"]["stale_writes"].as_array();
            Outcome::Refused(findings.is_some_and(|f| {
                !f.is_empty() && f.iter().all(|w| w["pending"].as_bool() == Some(true))
            }))
        }
        other => panic!("{what} answered {other}: {body}"),
    }
}

fn engine_outcome(res: Result<Option<String>, ApiError>) -> Outcome {
    match res {
        Ok(reservation) => Outcome::Done(reservation),
        Err(ApiError::StaleWrite { writes, .. }) => Outcome::Refused(
            !writes.is_empty()
                && writes
                    .iter()
                    .all(|w| matches!(w.state, WriteState::Pending { .. })),
        ),
        Err(e) => panic!("write failed: {e}"),
    }
}

struct Agent {
    target: Target,
    session: String,
    prefix: String,
    rng: Rng,
    entities: u64,
    think_ms: u64,
    store_ms: u64,
    mode: Mode,
}

impl Agent {
    fn entity(&mut self) -> String {
        format!("{}-entity-{}", self.prefix, self.rng.below(self.entities))
    }

    /// 1 to `think_ms` ms; with 0, calls follow each other at once.
    async fn think(&mut self) {
        if self.think_ms == 0 {
            tokio::task::yield_now().await;
            return;
        }
        let ms = 1 + self.rng.below(self.think_ms);
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }

    /// After a refusal: counts it, and says whether to give up. Otherwise waits if every
    /// finding was a teammate's pending write (as the SDK's backoff does while it doubles,
    /// 10 ms up to 1 s), and the agent reads again.
    async fn refused(&mut self, s: &mut Samples, pending: bool, attempt: u32) -> bool {
        assert_eq!(self.mode, Mode::Protect, "only protect refuses");
        s.refused += 1;
        if attempt >= MAX_TRIES {
            s.gave_up += 1;
            return true;
        }
        if pending {
            let ms = (10u64 << attempt.saturating_sub(1).min(7)).min(1000);
            let us = ms * 500 + self.rng.below(ms * 500 + 1);
            tokio::time::sleep(Duration::from_micros(us)).await;
        }
        false
    }

    async fn proxy(mut self, rounds: usize) -> Samples {
        let mut s = Samples::default();
        for round in 0..rounds {
            let entity = self.entity();
            for attempt in 1..=MAX_TRIES {
                s.push("recall", self.target.recall(&self.session, &entity).await);
                self.think().await;
                let text = format!("{entity} updated by {} in round {round}", self.session);
                let key = format!("{}-{}-{round}-{attempt}", self.prefix, self.session);
                let (outcome, took) = self
                    .target
                    .remember(&self.session, &entity, text, key)
                    .await;
                match outcome {
                    Outcome::Done(_) => {
                        s.push("remember", took);
                        if attempt == 1 {
                            s.push("first try", took);
                        }
                        break;
                    }
                    Outcome::Refused(pending) => {
                        s.push("refused", took);
                        if self.refused(&mut s, pending, attempt).await {
                            break;
                        }
                    }
                }
            }
        }
        self.target.end(&self.session).await;
        s
    }

    async fn wrapper(mut self, rounds: usize) -> Samples {
        let mut s = Samples::default();
        for _ in 0..rounds {
            let entity = self.entity();
            for attempt in 1..=MAX_TRIES {
                // A key lookup: reported before the store is read.
                s.push("read", self.target.read(&self.session, &entity).await);
                self.think().await;
                let (outcome, check) = self.target.check(&self.session, &entity).await;
                let reservation = match outcome {
                    Outcome::Done(reservation) => reservation,
                    Outcome::Refused(pending) => {
                        s.push("refused", check);
                        if self.refused(&mut s, pending, attempt).await {
                            break;
                        }
                        continue;
                    }
                };
                // The team's own store applies the write.
                if self.store_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(self.store_ms)).await;
                }
                let took = self
                    .target
                    .report(&self.session, &entity, reservation)
                    .await;
                s.push("check", check);
                s.push("report", took);
                s.push("write", check + took);
                break;
            }
        }
        self.target.end(&self.session).await;
        s
    }
}

// --- Memory ------------------------------------------------------------------------------

/// Bytes the session table and the ledger hold, per session and per entity written. These
/// are the bytes asked of the allocator; it adds its own overhead on top.
fn memory() {
    let tenant = TenantId::new("bench").unwrap();
    let now = Instant::now();
    // Fresh ids for everything, as each request brings its own.
    let session = |i: usize| SessionId::new(format!("agent-{i:04}")).unwrap();
    let entity = |e: usize| EntityId::new(format!("customer-{e:06}")).unwrap();
    println!("\nMemory: session ids like \"agent-0001\", entity ids like \"customer-000123\"");

    // Guard off: only the session table (last write, last seen).
    const SESSIONS: usize = 1000;
    let s = Sessions::new();
    let before = LIVE.load(Ordering::Relaxed);
    for i in 0..SESSIONS {
        s.touch(&tenant, &session(i), now);
    }
    let off = (LIVE.load(Ordering::Relaxed) - before) as f64 / SESSIONS as f64;
    drop(s);
    println!("  guard off, session table only ......... {off:>9.0} bytes per session");

    for seen in [1usize, 10, 100, 1000, 4096] {
        let n = (1_000_000 / seen).clamp(50, SESSIONS);
        let s = Sessions::new();
        let before = LIVE.load(Ordering::Relaxed);
        for i in 0..n {
            let id = session(i);
            s.touch(&tenant, &id, now);
            let ids: Vec<EntityId> = (0..seen).map(|e| entity((i * 7 + e) % 100_000)).collect();
            s.note_read(&tenant, &id, &ids, 1, now);
        }
        let per = (LIVE.load(Ordering::Relaxed) - before) as f64 / n as f64;
        println!(
            "  guard on, {seen:>4} entities seen ......... {per:>9.0} bytes per session ({:.0} per entity over off; {n} sessions)",
            (per - off) / seen as f64
        );
        drop(s);
    }

    // Tenant-wide: who wrote each entity last. The writer has already seen as many entities
    // as a session records, so its writes add nothing to its own view.
    const WRITTEN: usize = 10_000;
    let s = Sessions::new();
    let writer = session(0);
    s.touch(&tenant, &writer, now);
    let full: Vec<EntityId> = (0..session::MAX_SEEN_PER_SESSION)
        .map(|e| entity(900_000 + e))
        .collect();
    s.note_read(&tenant, &writer, &full, 1, now);
    let before = LIVE.load(Ordering::Relaxed);
    for e in 0..WRITTEN {
        s.note_entities_written(&tenant, &writer, &[entity(e)], e as u64 + 2, now);
    }
    let per = (LIVE.load(Ordering::Relaxed) - before) as f64 / WRITTEN as f64;
    println!("  guard on, per entity written .......... {per:>9.0} bytes (tenant-wide; {WRITTEN} entities)");

    // The write history at the default cap: fresh ids per record, as each write brings its
    // own, so this counts them in full like `baid_history_bytes` does.
    const CAP: usize = 65_536;
    for entities in [1usize, 3] {
        let h = History::new();
        let before = LIVE.load(Ordering::Relaxed);
        for i in 0..CAP {
            let seq = i as u64 + 1;
            let views = (0..entities)
                .map(|k| EntityView {
                    entity: entity((i * 3 + k) % 100_000),
                    seen: Some(seq - 1),
                    prev: Some((seq - 1, session(i % 50))),
                })
                .collect();
            h.insert(
                &tenant,
                WriteRecord {
                    seq,
                    at: time::OffsetDateTime::now_utc(),
                    session: session(i % 50),
                    path: HistoryPath::Remember,
                    node: Some(NodeId::new(format!("{:032x}", seq * 0x9E37_79B9)).unwrap()),
                    guard: baid_core::GuardMode::Shadow,
                    entities: views,
                    based_on: Vec::new(),
                    unchecked: Vec::new(),
                    undoes: None,
                    forced_over: Vec::new(),
                    undone_by: None,
                },
                CAP,
            );
        }
        let total = (LIVE.load(Ordering::Relaxed) - before) as f64;
        println!(
            "  history, {entities} entit{} per write ......... {:>9.0} bytes per record, {:.1} MiB at the default cap of {CAP} (baid_history_bytes says {:.1} MiB)",
            if entities == 1 { "y " } else { "ies" },
            total / CAP as f64,
            total / (1 << 20) as f64,
            h.bytes() as f64 / (1 << 20) as f64
        );
    }
}
