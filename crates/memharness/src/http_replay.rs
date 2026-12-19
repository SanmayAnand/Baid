//! One benchmark-owned BAiD process per pass. The public HTTP API is the measurement boundary.
use std::collections::HashMap;
use std::io::Write;
use std::net::TcpListener;
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, ensure, Context, Result};
use baid_core::{BackendResult, Fact, MemoryItem, SessionId, TenantId};
use memharness::replay::{self, Answer, PassOptions, ReplayClient};
use memharness::report::{CacheSource, PrefetchCounts, StepOut};
use memharness::trace::{Recall, Remember, Session};
use serde::{Deserialize, Serialize};
use tokio::process::Command;
use tokio::time::{sleep, Instant};

use crate::{Conn, Target};

struct HttpClient {
    base: String,
    client: reqwest::Client,
    keys: HashMap<TenantId, String>,
}

#[derive(Deserialize)]
struct RecallResponse {
    items: Vec<MemoryItem>,
    tokens: u64,
    cache: CacheSource,
}

impl HttpClient {
    fn key(&self, tenant: &TenantId) -> Result<&str, String> {
        self.keys
            .get(tenant)
            .map(String::as_str)
            .ok_or_else(|| format!("unknown replay tenant {tenant}"))
    }
    async fn post(
        &self,
        tenant: &TenantId,
        path: &str,
        body: impl Serialize,
    ) -> Result<reqwest::Response, String> {
        self.client
            .post(format!("{}/{path}", self.base))
            .bearer_auth(self.key(tenant)?)
            .json(&body)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|e| e.without_url().to_string())
    }
}

impl ReplayClient for HttpClient {
    async fn recall(
        &self,
        tenant: &TenantId,
        sid: &SessionId,
        r: &Recall,
    ) -> Result<Answer, String> {
        #[derive(Serialize)]
        struct Body<'a> {
            session_id: &'a SessionId,
            query: &'a str,
            token_budget: u32,
            #[serde(flatten)]
            filters: &'a baid_core::Filters,
        }
        let body = Body {
            session_id: sid,
            query: &r.query,
            token_budget: r.budget,
            filters: &r.filters,
        };
        let answer: RecallResponse = self
            .post(tenant, "v1/recall", body)
            .await?
            .json()
            .await
            .map_err(|e| e.to_string())?;
        Ok(Answer {
            result: BackendResult {
                items: answer.items,
            },
            tokens: Some(answer.tokens),
            cache: Some(answer.cache),
        })
    }
    async fn remember(
        &self,
        tenant: &TenantId,
        sid: &SessionId,
        m: &Remember,
    ) -> Result<(), String> {
        #[derive(Serialize)]
        struct Body<'a> {
            session_id: &'a SessionId,
            #[serde(flatten)]
            fact: &'a Fact,
        }
        #[derive(Deserialize)]
        struct Ack {
            id: baid_core::NodeId,
            replayed: bool,
        }
        let ack: Ack = self
            .post(
                tenant,
                "v1/remember",
                Body {
                    session_id: sid,
                    fact: &m.fact,
                },
            )
            .await?
            .json()
            .await
            .map_err(|e| e.to_string())?;
        if ack.replayed {
            return Err(format!("unexpected replayed write {}", ack.id));
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Server<'a> {
    pub binary: &'a Path,
    /// Only prefetch passes collect a final scrape alongside each raw step file.
    pub prefetch_dir: Option<&'a Path>,
}

pub(crate) async fn pass(
    server: Server<'_>,
    conn: &Conn,
    target: Target,
    tenants: &[TenantId],
    trace: &str,
    sessions: &[Session],
    opts: PassOptions,
) -> Result<Vec<StepOut>> {
    let (adapter, url, user, password) = match target {
        Target::Bolt => (
            "bolt",
            conn.neo4j_url.as_deref(),
            Some(&conn.neo4j_user),
            conn.neo4j_password.as_ref(),
        ),
        Target::S3 => (
            "s3",
            conn.s3_url.as_deref(),
            conn.s3_key.as_ref(),
            conn.s3_secret.as_ref(),
        ),
    };
    let url = url.context("missing target backend URL")?;
    let mut command = Command::new(server.binary);
    // Keep unrelated service and audit settings on the host out of this benchmark.
    for (k, _) in std::env::vars_os() {
        if [
            "BAID_SERVER__",
            "BAID_AUDIT__",
            "BAID_CACHE__",
            "BAID_TELEMETRY__",
        ]
        .iter()
        .any(|prefix| k.to_string_lossy().to_ascii_uppercase().starts_with(prefix))
        {
            command.env_remove(k);
        }
    }
    let mut rows = Vec::new();
    let mut keys = HashMap::new();
    for (i, tenant) in tenants.iter().enumerate() {
        let mut random = [0; 32];
        getrandom::fill(&mut random).map_err(|e| anyhow!("generating a replay key: {e}"))?;
        let key = blake3::Hash::from_bytes(random).to_hex().to_string();
        let var = format!("BAID_T20_KEY_{i}");
        command.env(&var, &key);
        keys.insert(tenant.clone(), key);
        let mut row = serde_json::json!({
            "id": tenant, "api_key_env": var, "adapter": adapter, "adapter_url": url,
            "guard": "off", "prefetch": {"enabled": server.prefetch_dir.is_some()}, "stale_if_error": "0s",
            "backend_timeout": "30s", "ram_bytes": "256MiB", "ttl": "300s",
        });
        if let Some(user) = user {
            row["adapter_user_env"] = "BAID_T20_USER".into();
            command.env("BAID_T20_USER", user);
        }
        if let Some(password) = password {
            row["adapter_password_env"] = "BAID_T20_PASSWORD".into();
            command.env("BAID_T20_PASSWORD", password);
        }
        rows.push(row);
    }
    let mut config = tempfile::NamedTempFile::new()?;
    config.write_all(toml::to_string(&serde_json::json!({"tenants": rows}))?.as_bytes())?;
    config.flush()?;
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    let addr = listener.local_addr()?;
    let http = HttpClient {
        base: format!("http://{addr}"),
        keys,
        client: reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(40))
            .build()?,
    };
    let admin = TcpListener::bind(("127.0.0.1", 0))?;
    let admin_addr = admin.local_addr()?;
    drop((listener, admin));
    let mut child = command
        .arg("--config")
        .arg(config.path())
        .args(["serve", "--listen"])
        .arg(addr.to_string())
        .arg("--admin-listen")
        .arg(admin_addr.to_string())
        .args(server.prefetch_dir.map(|_| "--execute-prefetch"))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .with_context(|| format!("launching {}", server.binary.display()))?;
    let started = Instant::now();
    let probe_key = http
        .keys
        .values()
        .next()
        .context("empty dataset tenant list")?;
    loop {
        if let Some(status) = child.try_wait()? {
            anyhow::bail!("BAiD exited during startup ({status})");
        }
        let ready = http
            .client
            .delete(format!("{}/v1/sessions/t20-readiness", http.base))
            .bearer_auth(probe_key)
            .timeout(Duration::from_secs(1))
            .send()
            .await;
        if ready.is_ok_and(|r| r.status() == reqwest::StatusCode::NO_CONTENT) {
            break;
        }
        ensure!(
            started.elapsed() < Duration::from_secs(60),
            "BAiD did not become ready within 60s"
        );
        sleep(Duration::from_millis(50)).await;
    }
    let http = Arc::new(http);
    let steps = replay::pass(http.clone(), trace, sessions, &opts).await;
    if let Some(dir) = server.prefetch_dir {
        // Admission is synchronous. Wait for all outstanding reads outside agent timings.
        let url = format!("http://{admin_addr}/metrics");
        let scrape = tokio::time::timeout(Duration::from_secs(40), async {
            // The server reads cache totals before the in-flight gauge. A last fill
            // can land between those two reads, so scrape again after observing zero.
            let mut drained = false;
            loop {
                let text = http
                    .client
                    .get(&url)
                    .send()
                    .await?
                    .error_for_status()?
                    .text()
                    .await?;
                let metrics: String = text
                    .lines()
                    .filter(|s| s.starts_with("baid_prefetch_"))
                    .map(|s| format!("{s}\n"))
                    .collect();
                let idle = PrefetchCounts::from_scrape(&metrics)
                    .map_err(anyhow::Error::msg)?
                    .is_some();
                if idle && drained {
                    return Ok::<_, anyhow::Error>(metrics);
                }
                drained = idle;
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .context("waiting for prefetch reads to finish")??;
        std::fs::create_dir_all(dir)?;
        std::fs::write(dir.join(format!("run-{}.prom", opts.run)), scrape)?;
    }
    child
        .kill()
        .await
        .context("stopping the replay's BAiD process")?;
    Ok(steps)
}
