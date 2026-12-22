//! MCP over Streamable HTTP at `/mcp` (T32, ADR-019) against a real BAiD on local ports,
//! driven by rmcp's own HTTP client: the tools, a fact remembered and recalled, the note on
//! a stale write in shadow mode and the refusal in protect mode, each agent named by its
//! `BAiD-Session` header; and, over raw HTTP, the requests `/mcp` turns away.

#![allow(clippy::unwrap_used)] // test file

use std::collections::HashMap;

use baid_core::Config;
use reqwest::header::{HeaderName, HeaderValue};
use rmcp::model::{CallToolRequestParams, CallToolResult};
use rmcp::service::RunningService;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::{RoleClient, ServiceExt};
use serde_json::{json, Value};
use server::config::resolve_secrets;
use server::state::State;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

const ACME: &str = "acme-key-0123456789"; // guard = shadow
const GLOBEX: &str = "globex-key-0123456789"; // guard = protect

/// A BAiD serving on local ports until dropped.
struct Baid {
    url: String,
    admin: String,
    stop: CancellationToken,
}

impl Drop for Baid {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

async fn baid() -> Baid {
    let config: Config = toml::from_str(
        r#"
[[tenants]]
id = "acme"
api_key_env = "K_ACME"
adapter = "memory"
adapter_url = "memory://"
guard = "shadow"

[[tenants]]
id = "globex"
api_key_env = "K_GLOBEX"
adapter = "memory"
adapter_url = "memory://"
guard = "protect"
"#,
    )
    .unwrap();
    config.validate().unwrap();
    let env: HashMap<&str, &str> = [("K_ACME", ACME), ("K_GLOBEX", GLOBEX)].into();
    let secrets = resolve_secrets(&config, |k| env.get(k).map(|v| v.to_string())).unwrap();
    let state = State::build(config, secrets).await.unwrap();
    let public = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let admin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", public.local_addr().unwrap());
    let admin_url = format!("http://{}", admin.local_addr().unwrap());
    let stop = CancellationToken::new();
    // spawn-ok: serves until `stop` (cancelled on drop), which `serve` watches.
    tokio::spawn(server::run::serve(state, public, admin, stop.clone()));
    Baid {
        url,
        admin: admin_url,
        stop,
    }
}

/// An MCP client connected to `/mcp` as session `session`.
async fn agent(b: &Baid, key: &str, session: &str) -> RunningService<RoleClient, ()> {
    let headers: HashMap<HeaderName, HeaderValue> = [(
        HeaderName::from_static("baid-session"),
        HeaderValue::from_str(session).unwrap(),
    )]
    .into();
    let config = StreamableHttpClientTransportConfig::with_uri(format!("{}/mcp", b.url))
        .auth_header(key)
        .custom_headers(headers);
    ().serve(StreamableHttpClientTransport::from_config(config))
        .await
        .unwrap()
}

async fn call(a: &RunningService<RoleClient, ()>, tool: &str, args: Value) -> CallToolResult {
    let Value::Object(args) = args else {
        panic!("arguments must be an object")
    };
    a.call_tool(CallToolRequestParams::new(tool.to_owned()).with_arguments(args))
        .await
        .unwrap()
}

fn text(r: &CallToolResult) -> String {
    r.content
        .iter()
        .filter_map(|c| c.as_text().map(|t| t.text.clone()))
        .collect::<Vec<_>>()
        .join("\n")
}

fn ok(r: &CallToolResult) -> bool {
    r.is_error != Some(true)
}

#[tokio::test]
async fn an_http_mcp_client_sees_the_tools_and_remembers_and_recalls() {
    let b = baid().await;
    let a = agent(&b, ACME, "planner").await;
    let info = a.peer_info().unwrap();
    assert_eq!(info.server_info.as_ref().unwrap().name, "baid");
    let mut names: Vec<_> = a
        .list_all_tools()
        .await
        .unwrap()
        .into_iter()
        .map(|t| t.name.to_string())
        .collect();
    names.sort();
    assert_eq!(names, ["recall", "remember", "why"]);

    let r = call(
        &a,
        "remember",
        json!({"fact": "Acme renews in March.", "entities": ["acme"]}),
    )
    .await;
    assert!(ok(&r), "{}", text(&r));
    let t = text(&call(&a, "recall", json!({"query": "acme renews"})).await);
    assert!(t.contains("Acme renews in March."), "{t}");

    // The call went through the public API: its counters moved.
    let m = reqwest::get(format!("{}/metrics", b.admin))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(m.contains("baid_recalls_total{outcome=\"miss\"} 1"), "{m}");
    a.cancel().await.unwrap();
}

#[tokio::test]
async fn each_session_header_is_its_own_agent_for_the_guard() {
    let b = baid().await;

    // Shadow: the stale write is saved, and the model is told who changed what.
    let planner = agent(&b, ACME, "planner").await;
    let coder = agent(&b, ACME, "coder").await;
    let read = json!({"query": "acme", "entities": ["acme"]});
    assert!(ok(&call(&planner, "recall", read.clone()).await));
    let moved = json!({"fact": "Acme moved to plan B.", "entities": ["acme"]});
    assert!(ok(&call(&coder, "remember", moved.clone()).await));
    let stale = json!({"fact": "Acme is on plan A.", "entities": ["acme"]});
    let r = call(&planner, "remember", stale.clone()).await;
    assert!(ok(&r), "shadow never refuses");
    assert!(
        text(&r).contains(
            "Note: acme changed after you last read it (by coder). Your fact was saved anyway"
        ),
        "{}",
        text(&r)
    );

    // Protect: refused, with what to do instead; doing it works.
    let planner = agent(&b, GLOBEX, "planner").await;
    let coder = agent(&b, GLOBEX, "coder").await;
    assert!(ok(&call(&planner, "recall", read.clone()).await));
    assert!(ok(&call(&coder, "remember", moved).await));
    let r = call(&planner, "remember", stale).await;
    assert!(!ok(&r), "protect refuses");
    assert_eq!(
        text(&r),
        "Not saved: acme changed after you last read it (by coder). Recall acme, rebuild the \
         fact from what it says now, then call remember again."
    );
    assert!(ok(&call(&planner, "recall", read).await));
    let r = call(
        &planner,
        "remember",
        json!({"fact": "Acme is on plan B, confirmed.", "entities": ["acme"]}),
    )
    .await;
    assert!(ok(&r), "{}", text(&r));
}

#[tokio::test]
async fn mcp_turns_away_requests_without_a_key_or_a_session() {
    let b = baid().await;
    let http = reqwest::Client::new();
    let init = json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
        "protocolVersion": "2025-06-18", "capabilities": {},
        "clientInfo": {"name": "t", "version": "0"}}});
    let post = |key: Option<&str>, session: Option<&str>, origin: Option<&str>| {
        let mut r = http
            .post(format!("{}/mcp", b.url))
            .header("accept", "application/json, text/event-stream")
            .json(&init);
        if let Some(k) = key {
            r = r.bearer_auth(k);
        }
        if let Some(s) = session {
            r = r.header("BAiD-Session", s);
        }
        if let Some(o) = origin {
            r = r.header("origin", o);
        }
        r.send()
    };
    let code = |r: &Value| r["error"]["code"].as_str().unwrap().to_owned();

    let r = post(None, Some("planner"), None).await.unwrap();
    assert_eq!(r.status(), 401);
    assert_eq!(code(&r.json().await.unwrap()), "unauthorized");
    let r = post(Some("wrong-key-0123456789"), Some("planner"), None)
        .await
        .unwrap();
    assert_eq!(r.status(), 401);

    let r = post(Some(ACME), None, None).await.unwrap();
    assert_eq!(r.status(), 400);
    let body: Value = r.json().await.unwrap();
    assert_eq!(code(&body), "invalid_argument");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("BAiD-Session header"),
        "{body}"
    );
    let long = "x".repeat(129);
    let r = post(Some(ACME), Some(&long), None).await.unwrap();
    assert_eq!(r.status(), 400);

    // A web page cannot drive it, even with a key.
    let r = post(Some(ACME), Some("planner"), Some("https://evil.example"))
        .await
        .unwrap();
    assert_eq!(r.status(), 403);

    // With both, the handshake is answered as JSON.
    let r = post(Some(ACME), Some("planner"), None).await.unwrap();
    assert_eq!(r.status(), 200);
    let body: Value = r.json().await.unwrap();
    assert_eq!(body["result"]["serverInfo"]["name"], "baid", "{body}");
}

// Reuse both the entity and the session names across tenants. The id also has
// to survive the MCP client's encoding as a single /v1 path segment.
const ENTITY: &str = "contracts/café ?#%";
type Agent = RunningService<RoleClient, ()>;

/// Retain attribution, staleness and truncation, discarding timestamps and
/// absolute sequence numbers (which need only be strictly newest first).
async fn history(a: &Agent, limit: Option<u32>) -> String {
    let mut args = json!({"entity": ENTITY});
    if let Some(n) = limit {
        args["limit"] = json!(n);
    }
    let r = call(a, "why", args).await;
    let t = text(&r);
    if !ok(&r) {
        assert!(
            t.contains("limit must be 1 to 200 (invalid_argument)"),
            "{t}"
        );
        return "invalid".into();
    }
    let (t, _) = t.rsplit_once("\n\nBAiD's history starts at ").unwrap();
    if t == format!("No writes to {ENTITY} are recorded.") {
        return "empty".into();
    }
    let mut blocks = t.split("\n\n");
    assert_eq!(
        blocks.next().unwrap(),
        format!("Writes to {ENTITY}, newest first:")
    );
    let mut previous = u64::MAX;
    let mut missed_seq = None;
    let mut rows = Vec::new();
    for (i, block) in blocks.enumerate() {
        if block.starts_with("Older writes left out:") {
            rows.push("more".to_owned());
            continue;
        }
        let (seq, rest) = block
            .strip_prefix(&format!("{}. #", i + 1))
            .unwrap()
            .split_once(" by ")
            .unwrap();
        let seq = seq.parse::<u64>().unwrap();
        assert!(seq < previous, "{t}");
        if let Some(missed) = missed_seq.take() {
            assert_eq!(seq, missed, "stale write must name its predecessor: {t}");
        }
        previous = seq;
        let (writer, _) = rest.split_once(" at ").unwrap();
        let mut row = writer.to_owned();
        if let Some((_, note)) = rest.split_once('\n') {
            let missed = note
                .trim()
                .strip_prefix("Stale: its writer had last read #0 and missed #")
                .unwrap();
            let (id, who) = missed.split_once(" by ").unwrap();
            missed_seq = Some(id.parse::<u64>().unwrap());
            row.push('!');
            row.push_str(who.strip_suffix('.').unwrap());
        }
        rows.push(row);
    }
    assert!(
        missed_seq.is_none() || rows.last().is_some_and(|r| r == "more"),
        "{t}"
    );
    rows.join(",")
}

async fn save(a: &Agent, fact: &str) -> &'static str {
    let r = call(a, "remember", json!({"fact": fact, "entities": [ENTITY]})).await;
    let t = text(&r);
    if !ok(&r) {
        assert!(
            t.starts_with("Not saved:") && t.contains("(by coder)"),
            "{t}"
        );
        "refused"
    } else {
        assert!(t.starts_with("Saved (id "), "{t}");
        if t.contains("Note:") {
            assert!(
                t.contains("changed after you last read it (by coder)"),
                "{t}"
            );
            "warned"
        } else {
            "saved"
        }
    }
}

async fn read(a: &Agent, marker: &str, other: &str) -> &'static str {
    let r = call(
        a,
        "recall",
        json!({"query": "renewal", "entities": [ENTITY]}),
    )
    .await;
    let t = text(&r);
    assert!(ok(&r) && !t.contains(other), "{t}");
    if t == "Nothing is stored about this yet." {
        "empty"
    } else {
        assert!(t.contains(marker), "{t}");
        "present"
    }
}

#[tokio::test]
async fn mcp_history_trace() {
    println!(); // Separate the trace from the test harness's name prefix.
    for depth in [1, 20] {
        let b = baid().await;
        for (mode, key, marker, other) in [
            ("shadow", ACME, "amber", "violet"),
            ("protect", GLOBEX, "violet", "amber"),
        ] {
            let planner = agent(&b, key, "planner").await;
            let coder = agent(&b, key, "coder").await;
            let trace = |op: &str, result: &str| println!("MCP {depth} {mode} {op} {result}");
            let empty = history(&planner, None).await;
            assert_eq!(empty, "empty");
            trace("planner.why", &empty);
            let initial = read(&planner, marker, other).await;
            assert_eq!(initial, "empty");
            trace("planner.recall", initial);
            for i in 0..depth {
                let fact = format!("renewal {marker} revision {i}");
                let result = save(&coder, &fact).await;
                assert_eq!(result, "saved");
                trace("coder.remember", result);
            }

            // Reconnecting with the same BAiD-Session keeps the old view.
            // Looking at history must not advance it as recall would.
            planner.cancel().await.unwrap();
            let planner = agent(&b, key, "planner").await;
            trace("planner.why", &history(&planner, None).await);
            let attempt = save(&planner, &format!("renewal {marker} outdated")).await;
            assert_eq!(
                attempt,
                if mode == "shadow" {
                    "warned"
                } else {
                    "refused"
                }
            );
            trace("planner.remember", attempt);
            trace("coder.why", &history(&coder, None).await);
            let refreshed = read(&planner, marker, other).await;
            assert_eq!(refreshed, "present");
            trace("planner.recall", refreshed);
            let retry = save(&planner, &format!("renewal {marker} confirmed")).await;
            assert_eq!(retry, "saved");
            trace("planner.remember", retry);
            trace("planner.why", &history(&planner, None).await);
            for n in [0, 1, 200, 201] {
                let result = history(&planner, Some(n)).await;
                assert_eq!(result == "invalid", !(1..=200).contains(&n));
                trace(&format!("planner.why.{n}"), &result);
            }
            planner.cancel().await.unwrap();
            coder.cancel().await.unwrap();
        }
    }
}
