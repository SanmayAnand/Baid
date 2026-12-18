//! MCP server for BAiD (ADR-019): the `recall` and `remember` tools and the read-only `why`
//! (ADR-020), served two ways: over stdio by `baid mcp`, each call forwarded to BAiD's HTTP
//! API as one session per MCP client, and as Streamable HTTP at the server's own `/mcp`
//! ([`streamable_http`]), each call sent in process as the session the request names.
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

pub use client::{new_session_id, CallError, Client, LocalApi, Options};
pub use tools::{Caller, Tools};

use rmcp::transport::streamable_http_server::session::never::NeverSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};

/// The `/mcp` service type.
pub type HttpService = StreamableHttpService<Tools, NeverSessionManager>;

/// The `/mcp` endpoint (Streamable HTTP, stateless): every POST is answered on its own as
/// JSON, with no MCP session kept between requests. The server authenticates each request
/// and names its [`Caller`] before it gets here.
///
/// Any `Host` is accepted, since every request must carry a tenant's API key; a request
/// from a web page (one with an `Origin` header) is refused, as no browser client is
/// expected. With no sessions and no event streams, nothing outlives a request, so the
/// listener's graceful shutdown is enough.
pub fn streamable_http(api: LocalApi, timeout: Duration, max_body_bytes: usize) -> HttpService {
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(false)
        .with_json_response(true)
        .with_sse_keep_alive(None)
        .with_max_request_body_bytes(max_body_bytes)
        .disable_allowed_hosts()
        .enforce_origin_validation();
    StreamableHttpService::new(
        move || Ok(Tools::per_request(api.clone(), timeout)),
        std::sync::Arc::new(NeverSessionManager::default()),
        config,
    )
}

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
