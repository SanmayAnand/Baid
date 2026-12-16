//! The MCP bridge (plan P3, ADR-019) against a real BAiD on local ports: the tools an MCP
//! client sees, a fact remembered and recalled, the note on a stale write in shadow mode,
//! the refusal in protect mode, failures as tool errors, the session ended on disconnect,
//! and the `baid mcp` binary driven over stdio by an MCP client.

#![allow(clippy::unwrap_used)] // test file

use std::collections::HashMap;
use std::time::Duration;

use baid_core::Config;
use rmcp::model::{CallToolRequestParams, CallToolResult};
use rmcp::service::RunningService;
use rmcp::transport::{ConfigureCommandExt, TokioChildProcess};
use rmcp::{RoleClient, ServiceExt};
use serde_json::{json, Value};
use server::config::resolve_secrets;
use server::state::{AppState, State};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

const ACME: &str = "acme-key-0123456789"; // guard = shadow
const GLOBEX: &str = "globex-key-0123456789"; // guard = protect

/// A BAiD serving on local ports until dropped.
struct Baid {
    url: String,
    state: AppState,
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
    let stop = CancellationToken::new();
    // spawn-ok: serves until `stop` (cancelled on drop), which `serve` watches.
    tokio::spawn(server::run::serve(
        state.clone(),
        public,
        admin,
        stop.clone(),
    ));
    Baid { url, state, stop }
}

/// An MCP client connected to an in-process bridge for one session.
struct Bridge {
    peer: RunningService<RoleClient, ()>,
    session: String,
    done: tokio::task::JoinHandle<Result<(), String>>,
}

async fn bridge(options: mcp::Options, name: &str) -> Bridge {
    let session = mcp::new_session_id(name).unwrap();
    let client = mcp::Client::new(&options, session.clone()).unwrap();
    let (client_io, server_io) = tokio::io::duplex(1 << 16);
    // spawn-ok: ends when the MCP client disconnects; the test awaits it.
    let done = tokio::spawn(mcp::serve(client, server_io, std::future::pending()));
    let peer = ().serve(client_io).await.unwrap();
    Bridge {
        peer,
        session,
        done,
    }
}

async fn call(b: &Bridge, tool: &str, args: Value) -> CallToolResult {
    let Value::Object(args) = args else {
        panic!("arguments must be an object")
    };
    b.peer
        .call_tool(CallToolRequestParams::new(tool.to_owned()).with_arguments(args))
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
async fn an_mcp_client_sees_the_three_tools() {
    let b = baid().await;
    let br = bridge(mcp::Options::new(&b.url, ACME), "lister").await;
    let info = br.peer.peer_info().unwrap();
    assert_eq!(info.server_info.as_ref().unwrap().name, "baid");
    assert!(info
        .instructions
        .as_deref()
        .unwrap()
        .contains("Recall before"));

    let tools = br.peer.list_all_tools().await.unwrap();
    let names: Vec<&str> = tools.iter().map(|t| t.name.as_ref()).collect();
    assert_eq!(names.len(), 3, "{names:?}");
    for n in ["recall", "remember", "why"] {
        assert!(names.contains(&n), "{names:?}");
    }
    for t in &tools {
        let schema = Value::Object((*t.input_schema).clone());
        let required = &schema["required"];
        let read_only = t.annotations.as_ref().unwrap().read_only_hint;
        match t.name.as_ref() {
            "recall" => {
                assert_eq!(required, &json!(["query"]));
                assert!(schema["properties"]["entities"].is_object());
                assert_eq!(read_only, Some(true));
            }
            "why" => {
                assert_eq!(required, &json!(["entity"]));
                assert_eq!(read_only, Some(true), "no tool may undo");
            }
            _ => {
                assert_eq!(required, &json!(["fact"]));
                assert!(schema["properties"]["based_on"].is_object());
                assert_eq!(read_only, Some(false));
            }
        }
    }
    br.peer.cancel().await.unwrap();
    br.done.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_fact_remembered_is_recalled() {
    let b = baid().await;
    let br = bridge(mcp::Options::new(&b.url, ACME), "agent").await;
    let r = call(
        &br,
        "remember",
        json!({"fact": "Acme renews on 1 March 2027.", "entities": ["acme"]}),
    )
    .await;
    assert!(ok(&r), "{}", text(&r));
    assert!(text(&r).starts_with("Saved (id "), "{}", text(&r));

    let r = call(
        &br,
        "recall",
        json!({"query": "When does Acme renew?", "entities": ["acme"]}),
    )
    .await;
    assert!(ok(&r));
    let t = text(&r);
    assert!(t.starts_with("1 memory, most relevant first:"), "{t}");
    assert!(t.contains("1. Acme renews on 1 March 2027."), "{t}");
    assert!(t.contains("about: acme"), "{t}");

    // Unknown arguments are refused by the tool's schema, before BAiD is called.
    let bad = br
        .peer
        .call_tool(
            CallToolRequestParams::new("recall").with_arguments(
                json!({"query": "x", "tenant": "globex"})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        )
        .await;
    assert!(bad.is_err() || bad.is_ok_and(|r| !ok(&r)));
    br.peer.cancel().await.unwrap();
    br.done.await.unwrap().unwrap();
}

#[tokio::test]
async fn shadow_mode_saves_a_stale_write_with_a_note() {
    let b = baid().await;
    let a = bridge(mcp::Options::new(&b.url, ACME), "planner").await;
    let c = bridge(mcp::Options::new(&b.url, ACME), "coder").await;

    // planner reads acme; coder then changes it; planner writes on its old view.
    assert!(ok(&call(
        &a,
        "recall",
        json!({"query": "acme", "entities": ["acme"]})
    )
    .await));
    assert!(ok(&call(
        &c,
        "remember",
        json!({"fact": "Acme moved to plan B.", "entities": ["acme"]})
    )
    .await));
    let r = call(
        &a,
        "remember",
        json!({"fact": "Acme is on plan A.", "entities": ["acme"]}),
    )
    .await;
    assert!(ok(&r), "shadow never refuses");
    let t = text(&r);
    assert!(
        t.contains(&format!(
            "Note: acme changed after you last read it (by {}). Your fact was saved anyway: \
             recall acme and check it still holds.",
            c.session
        )),
        "{t}"
    );

    // `why` shows the chain: the planner's stale write missed the coder's.
    let t = text(&call(&a, "why", json!({"entity": "acme"})).await);
    assert!(t.starts_with("Writes to acme, newest first:"), "{t}");
    assert!(t.contains("1. #"), "{t}");
    assert!(t.contains(" by you at "), "{t}");
    assert!(
        t.contains("Stale: its writer had last read #0 and missed #"),
        "{t}"
    );
    assert!(t.contains(&format!("by {}", c.session)), "{t}");

    // A third agent that never read acme writes about it: unchecked.
    let n = bridge(mcp::Options::new(&b.url, ACME), "newcomer").await;
    let t = text(
        &call(
            &n,
            "remember",
            json!({"fact": "Acme is on plan C.", "entities": ["acme"]}),
        )
        .await,
    );
    assert!(
        t.contains(
            "Note: another agent has written acme, which you have not recalled in this session"
        ),
        "{t}"
    );
    // And a fact about nothing in particular gets the tip.
    let t = text(&call(&n, "remember", json!({"fact": "Fridays are quiet."})).await);
    assert!(t.contains("Tip: name the entities"), "{t}");

    for br in [a, c, n] {
        br.peer.cancel().await.unwrap();
        br.done.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn protect_mode_refuses_a_stale_write_and_says_what_to_do() {
    let b = baid().await;
    let a = bridge(mcp::Options::new(&b.url, GLOBEX), "planner").await;
    let c = bridge(mcp::Options::new(&b.url, GLOBEX), "coder").await;

    assert!(ok(&call(
        &a,
        "recall",
        json!({"query": "acme", "entities": ["acme"]})
    )
    .await));
    assert!(ok(&call(
        &c,
        "remember",
        json!({"fact": "Acme moved to plan B.", "entities": ["acme"]})
    )
    .await));
    let r = call(
        &a,
        "remember",
        json!({"fact": "Acme is on plan A.", "entities": ["acme"]}),
    )
    .await;
    assert!(!ok(&r), "protect refuses");
    assert_eq!(
        text(&r),
        format!(
            "Not saved: acme changed after you last read it (by {}). Recall acme, rebuild the \
             fact from what it says now, then call remember again.",
            c.session
        )
    );

    // Doing what the note says works: recall, then write again.
    let t = text(
        &call(
            &a,
            "recall",
            json!({"query": "acme plan", "entities": ["acme"]}),
        )
        .await,
    );
    assert!(t.contains("Acme moved to plan B."), "{t}");
    assert!(
        !t.contains("plan A"),
        "the refused fact was not stored: {t}"
    );
    let r = call(
        &a,
        "remember",
        json!({"fact": "Acme is on plan B, confirmed.", "entities": ["acme"]}),
    )
    .await;
    assert!(ok(&r), "{}", text(&r));
    assert_eq!(text(&r).lines().count(), 1, "no notes: {}", text(&r));

    for br in [a, c] {
        br.peer.cancel().await.unwrap();
        br.done.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn failures_come_back_as_tool_errors() {
    let b = baid().await;

    // A wrong key: the model is told someone must fix the setup.
    let br = bridge(mcp::Options::new(&b.url, "not-a-key-0123456789"), "lost").await;
    let r = call(&br, "recall", json!({"query": "anything"})).await;
    assert!(!ok(&r));
    assert!(
        text(&r).contains("BAiD did not accept the API key"),
        "{}",
        text(&r)
    );
    // An empty query: BAiD's own message.
    let br2 = bridge(mcp::Options::new(&b.url, ACME), "sloppy").await;
    let r = call(&br2, "recall", json!({"query": "  "})).await;
    assert!(!ok(&r));
    assert!(text(&r).contains("(invalid_argument)"), "{}", text(&r));

    // Nothing listening: no retries here, to keep the test short.
    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", closed.local_addr().unwrap());
    drop(closed);
    let mut o = mcp::Options::new(url, ACME);
    o.retry.attempts = 1;
    o.connect_timeout = Duration::from_millis(500);
    let br3 = bridge(o, "alone").await;
    let r = call(&br3, "remember", json!({"fact": "x", "entities": ["acme"]})).await;
    assert!(!ok(&r));
    let t = text(&r);
    assert!(
        t.starts_with("Could not save this: ")
            && (t.contains("could not connect to BAiD at") || t.contains("timed out")),
        "{t}"
    );
    for br in [br, br2, br3] {
        br.peer.cancel().await.unwrap();
        br.done.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn the_session_ends_when_the_client_disconnects() {
    let b = baid().await;
    let br = bridge(mcp::Options::new(&b.url, ACME), "brief").await;
    assert!(ok(&call(
        &br,
        "recall",
        json!({"query": "x", "entities": ["acme"]})
    )
    .await));
    let sessions = || b.state.engine.sessions().len();
    assert_eq!(sessions(), 1);
    br.peer.cancel().await.unwrap();
    br.done.await.unwrap().unwrap();
    assert_eq!(sessions(), 0, "the bridge ended its session");
}

#[tokio::test]
async fn the_baid_binary_serves_mcp_over_stdio() {
    let b = baid().await;
    let child = TokioChildProcess::new(
        tokio::process::Command::new(env!("CARGO_BIN_EXE_baid")).configure(|c| {
            c.args(["mcp", "--url", &b.url, "--session", "stdio"])
                .env("BAID_API_KEY", ACME)
                .env("BAID_LOG", "info")
                .env_remove("BAID_URL");
        }),
    )
    .unwrap();
    let peer = ().serve(child).await.unwrap();
    assert_eq!(
        peer.peer_info().unwrap().server_info.as_ref().unwrap().name,
        "baid"
    );
    assert_eq!(peer.list_all_tools().await.unwrap().len(), 3);
    let args = |v: Value| v.as_object().unwrap().clone();
    let r = peer
        .call_tool(
            CallToolRequestParams::new("remember")
                .with_arguments(args(json!({"fact": "Over stdio.", "entities": ["pipe"]}))),
        )
        .await
        .unwrap();
    assert!(ok(&r), "{}", text(&r));
    let r = peer
        .call_tool(
            CallToolRequestParams::new("recall")
                .with_arguments(args(json!({"query": "stdio", "entities": ["pipe"]}))),
        )
        .await
        .unwrap();
    assert!(text(&r).contains("Over stdio."), "{}", text(&r));
    assert_eq!(b.state.engine.sessions().len(), 1);
    // Closing stdin ends the bridge, which ends its session before exiting.
    peer.cancel().await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !b.state.engine.sessions().is_empty() {
        assert!(tokio::time::Instant::now() < deadline, "session not ended");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
