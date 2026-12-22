//! Command line of the `baid` binary.

use std::net::SocketAddr;
use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};

/// BAiD: fast, safe shared memory for teams of AI agents.
#[derive(Debug, Parser)]
#[command(name = "baid", version, about)]
pub struct Cli {
    /// Path to the config file.
    #[arg(
        long,
        short,
        global = true,
        env = "BAID_CONFIG",
        default_value = "baid.toml"
    )]
    pub config: PathBuf,

    /// What to do; `serve` when omitted.
    #[command(subcommand)]
    pub command: Option<Command>,
}

/// Subcommands.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Run the server (the default).
    Serve(ServeArgs),
    /// Load and validate the config and its secrets, then exit. Does not contact the stores
    /// unless `--connect` is given, so it can run before every start.
    CheckConfig(CheckConfigArgs),
    /// Read the audit log of stale and unchecked writes (ADR-016).
    #[command(subcommand)]
    Audit(AuditCommand),
    /// Serve the `recall` and `remember` tools to an MCP client over stdin and stdout,
    /// forwarding each call to a running BAiD (ADR-019). The API key is read from
    /// `BAID_API_KEY`. One BAiD session per run, ended when the client disconnects.
    Mcp(McpArgs),
}

/// Flags for `baid mcp`.
#[derive(Debug, Args)]
pub struct McpArgs {
    /// BAiD's public API.
    #[arg(long, env = "BAID_URL", default_value = "http://localhost:7070")]
    pub url: String,
    /// The session name: the session id is this name and 12 random hex digits, new on
    /// every run, and is what other agents see in BAiD's reports (`by`).
    #[arg(long, default_value = "mcp")]
    pub session: String,
}

/// Flags for `check-config`.
#[derive(Debug, Default, Args)]
pub struct CheckConfigArgs {
    /// Also make one round trip to every tenant's store (a wrong address, password or
    /// bucket fails here instead of on the first call). Fails if any store is not reached.
    #[arg(long)]
    pub connect: bool,
}

/// `baid audit` subcommands.
#[derive(Debug, Subcommand)]
pub enum AuditCommand {
    /// Print a tenant's report as JSON, read straight from the day files: per UTC day, the
    /// writes with stale writes, stale reads and unchecked entities, and the entities and
    /// sessions with the most. Works with the server down, or on files copied off the host.
    Report(AuditReportArgs),
}

/// Flags for `baid audit report`.
#[derive(Debug, Args)]
pub struct AuditReportArgs {
    /// The tenant.
    #[arg(long)]
    pub tenant: String,
    /// First day, YYYY-MM-DD (UTC), inclusive. Default: 6 days before `--to`.
    #[arg(long)]
    pub from: Option<String>,
    /// Last day, YYYY-MM-DD (UTC), inclusive. Default: today.
    #[arg(long)]
    pub to: Option<String>,
    /// The audit directory. Default: `[audit] dir` from the config file.
    #[arg(long)]
    pub dir: Option<PathBuf>,
}

/// Flags for `serve`; they override the config file and environment.
#[derive(Debug, Default, Args)]
pub struct ServeArgs {
    /// Execute eligible search and neighbourhood predictions in the background (experimental).
    #[arg(long)]
    pub execute_prefetch: bool,
    /// Maximum in-flight speculative tasks across all tenants (default 64).
    #[arg(long, requires = "execute_prefetch")]
    pub prefetch_max_in_flight: Option<std::num::NonZeroUsize>,
    /// Public API address, e.g. 0.0.0.0:7070.
    #[arg(long)]
    pub listen: Option<SocketAddr>,
    /// Admin API address, e.g. 127.0.0.1:7071.
    #[arg(long)]
    pub admin_listen: Option<SocketAddr>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_to_serve_with_default_config() {
        let cli = Cli::try_parse_from(["baid"]).unwrap();
        assert!(cli.command.is_none());
        assert_eq!(cli.config, PathBuf::from("baid.toml"));
    }

    #[test]
    fn serve_flags_and_global_config() {
        let cli = Cli::try_parse_from(["baid", "serve", "--listen", "127.0.0.1:1", "-c", "x.toml"])
            .unwrap();
        assert_eq!(cli.config, PathBuf::from("x.toml"));
        let Some(Command::Serve(a)) = cli.command else {
            panic!("expected serve")
        };
        assert_eq!(a.listen, Some("127.0.0.1:1".parse().unwrap()));
    }

    #[test]
    fn bad_address_is_rejected() {
        assert!(Cli::try_parse_from(["baid", "serve", "--listen", "nope"]).is_err());
    }

    #[test]
    fn audit_report_subcommand() {
        let cli = Cli::try_parse_from([
            "baid",
            "audit",
            "report",
            "--tenant",
            "acme",
            "--from",
            "2026-12-01",
            "--dir",
            "a",
        ])
        .unwrap();
        let Some(Command::Audit(AuditCommand::Report(a))) = cli.command else {
            panic!("expected audit report")
        };
        assert_eq!(a.tenant, "acme");
        assert_eq!(a.from.as_deref(), Some("2026-12-01"));
        assert_eq!(a.to, None);
        assert_eq!(a.dir, Some(PathBuf::from("a")));
        assert!(
            Cli::try_parse_from(["baid", "audit", "report"]).is_err(),
            "tenant required"
        );
    }

    #[test]
    fn mcp_subcommand() {
        let cli = Cli::try_parse_from(["baid", "mcp", "--session", "planner"]).unwrap();
        let Some(Command::Mcp(a)) = cli.command else {
            panic!("expected mcp")
        };
        assert_eq!(a.session, "planner");
        let cli = Cli::try_parse_from(["baid", "mcp", "--url", "http://h:1"]).unwrap();
        let Some(Command::Mcp(a)) = cli.command else {
            panic!("expected mcp")
        };
        assert_eq!(a.url, "http://h:1");
        assert_eq!(a.session, "mcp");
    }

    #[test]
    fn check_config_subcommand() {
        let cli = Cli::try_parse_from(["baid", "check-config"]).unwrap();
        assert!(matches!(
            cli.command,
            Some(Command::CheckConfig(CheckConfigArgs { connect: false }))
        ));
        let cli = Cli::try_parse_from(["baid", "check-config", "--connect"]).unwrap();
        assert!(matches!(
            cli.command,
            Some(Command::CheckConfig(CheckConfigArgs { connect: true }))
        ));
    }
}
