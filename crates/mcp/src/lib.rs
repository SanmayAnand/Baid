//! MCP server for BAiD (ADR-019): the `recall` and `remember` tools and the read-only `why`
//! (ADR-020), served over stdio by
//! `baid mcp`, each forwarded to BAiD's HTTP API as one session per MCP client.
//!
//! The bridge holds no logic of its own beyond turning answers into text for the model:
//! the stale-write check, the guard mode and everything else stay in the server, so the
//! MCP, HTTP and SDK surfaces cannot drift apart.

pub mod client;
pub mod text;
pub mod tools;

use std::time::Duration;

use rmcp::ServiceExt;
use tracing::{info, warn};

pub use client::{new_session_id, CallError, Client, Options};
pub use tools::Tools;

/// How long ending the session may take once the MCP client has gone.
pub const END_SESSION_TIMEOUT: Duration = Duration::from_secs(2);

/// Serves the tools over `transport` (stdin and stdout for `baid mcp`) until the MCP client
/// closes it or `stop` resolves, then ends the BAiD session.
pub async fn serve<T, E, A>(
    client: Client,
    transport: T,
    stop: impl std::future::Future<Output = ()>,
) -> Result<(), String>
where
    T: rmcp::transport::IntoTransport<rmcp::RoleServer, E, A>,
    E: std::error::Error + Send + Sync + 'static,
{
    match client.whoami().await {
        Ok(tenant) => {
            info!(url = client.url(), %tenant, session = client.session(), "BAiD MCP bridge ready")
        }
        // Not fatal: BAiD may start after the MCP client launched the bridge; each tool
        // call reports the failure to the model.
        Err(e) => warn!(url = client.url(), "BAiD is not answering yet: {e}"),
    }
    let service = Tools::new(client.clone())
        .serve(transport)
        .await
        .map_err(|e| format!("MCP handshake failed: {e}"))?;
    let cancel = service.cancellation_token();
    tokio::select! {
        r = service.waiting() => {
            if let Err(e) = r {
                warn!("MCP session ended with an error: {e}");
            }
        }
        () = stop => cancel.cancel(),
    }
    match tokio::time::timeout(END_SESSION_TIMEOUT, client.end_session()).await {
        Ok(Ok(())) => info!(session = client.session(), "BAiD session ended"),
        Ok(Err(e)) => warn!("could not end the BAiD session (it expires when idle): {e}"),
        Err(_) => warn!("ending the BAiD session timed out (it expires when idle)"),
    }
    Ok(())
}

/// [`serve`] on stdin and stdout.
pub async fn serve_stdio(
    client: Client,
    stop: impl std::future::Future<Output = ()>,
) -> Result<(), String> {
    serve(client, rmcp::transport::stdio(), stop).await
}
