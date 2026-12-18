//! `baid check-config` (production guide): offline by default, so it can run before every
//! start even while a store is down; with `--connect`, one round trip to each tenant's store,
//! failing on any it cannot reach. Driven through the `baid` binary.

#![allow(clippy::unwrap_used)] // test file

use std::process::Output;

use tokio::net::TcpListener;

/// A memory tenant that always works, and a Bolt tenant whose store refuses connections.
const CONFIG: &str = r#"
[[tenants]]
id = "notes"
api_key_env = "K_NOTES"
adapter = "memory"
adapter_url = "memory://"

[[tenants]]
id = "graph"
api_key_env = "K_GRAPH"
adapter = "bolt"
adapter_url = "bolt://127.0.0.1:PORT"
adapter_user_env = "NEO4J_USER"
adapter_password_env = "NEO4J_PASSWORD"
"#;

async fn check_config(dir: &std::path::Path, port: u16, connect: bool) -> Output {
    let path = dir.join("baid.toml");
    std::fs::write(&path, CONFIG.replace("PORT", &port.to_string())).unwrap();
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_baid"));
    cmd.arg("-c").arg(&path).arg("check-config");
    if connect {
        cmd.arg("--connect");
    }
    cmd.env("K_NOTES", "notes-key-0123456789")
        .env("K_GRAPH", "graph-key-0123456789")
        .env("NEO4J_USER", "neo4j")
        .env("NEO4J_PASSWORD", "secret")
        .env("BAID_LOG", "off")
        .output()
        .await
        .unwrap()
}

/// A local port nothing listens on.
async fn closed_port() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    drop(l);
    port
}

fn stdout(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).into_owned()
}

#[tokio::test]
async fn without_connect_a_store_that_is_down_does_not_fail_the_check() {
    let dir = tempdir();
    let o = check_config(&dir, closed_port().await, false).await;
    assert!(
        o.status.success(),
        "{}{}",
        stdout(&o),
        String::from_utf8_lossy(&o.stderr)
    );
    let out = stdout(&o);
    assert!(out.contains("baid.toml: ok (2 tenant(s))"), "{out}");
    assert!(!out.contains("store of"), "offline by default: {out}");
}

#[tokio::test]
async fn with_connect_every_store_is_tried_and_an_unreached_one_fails() {
    let dir = tempdir();
    let o = check_config(&dir, closed_port().await, true).await;
    assert!(!o.status.success(), "{}", stdout(&o));
    let out = stdout(&o);
    assert!(
        out.contains("store of notes (memory): reached in "),
        "{out}"
    );
    assert!(
        out.contains("store of graph (bolt): NOT reached: "),
        "{out}"
    );
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(err.contains("1 of 2 store(s) not reached"), "{err}");
}

/// A fresh directory under the system temp dir.
fn tempdir() -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "baid-check-config-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}
