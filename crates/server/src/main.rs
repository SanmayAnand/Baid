//! The `baid` binary.

use std::process::ExitCode;

use anyhow::Context;
use clap::Parser;
use server::cli::{AuditCommand, AuditReportArgs, Cli, Command, McpArgs, ServeArgs};
use server::config::{check_stores, load, resolve_secrets, Overrides, STORE_CHECK_TIMEOUT};
use server::run::{serve, shutdown_on_signal};
use server::state::{credentials, State};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::info;

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    server::failopen::install_panic_hook();
    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> anyhow::Result<()> {
    if !matches!(cli.command, None | Some(Command::Serve(_))) {
        telemetry::init(None, matches!(cli.command, Some(Command::Mcp(_))))?;
    }
    let args = match cli.command {
        None => ServeArgs::default(),
        Some(Command::Serve(a)) => a,
        Some(Command::CheckConfig(a)) => {
            let config = load(&cli.config, &Overrides::default())?;
            telemetry::check_endpoint(config.telemetry.otlp_endpoint.as_deref())?;
            let secrets = resolve_secrets(&config, |k| std::env::var(k).ok())?;
            let registry =
                adapters::Registry::from_config(&config, |t| credentials(&secrets, t)).await?;
            println!(
                "{}: ok ({} tenant(s))",
                cli.config.display(),
                config.tenants.len()
            );
            let mut unreached = 0;
            if a.connect {
                for c in check_stores(&config, &registry, STORE_CHECK_TIMEOUT).await {
                    match c.result {
                        Ok(took) => println!(
                            "store of {} ({}): reached in {} ms",
                            c.tenant,
                            c.adapter,
                            took.as_millis()
                        ),
                        Err(why) => {
                            unreached += 1;
                            println!("store of {} ({}): NOT reached: {why}", c.tenant, c.adapter);
                        }
                    }
                }
            }
            match &config.audit.dir {
                Some(d) => println!(
                    "audit log: on, in {}, kept {} days",
                    d.display(),
                    config.audit.retention_days()
                ),
                None => println!("audit log: off (set [audit] dir to turn it on)"),
            }
            if unreached > 0 {
                anyhow::bail!(
                    "{unreached} of {} store(s) not reached",
                    config.tenants.len()
                );
            }
            return Ok(());
        }
        Some(Command::Audit(AuditCommand::Report(a))) => return audit_report(&cli.config, a),
        Some(Command::Mcp(a)) => return mcp_bridge(a).await,
    };
    let overrides = Overrides {
        listen: args.listen,
        admin_listen: args.admin_listen,
    };
    let config = load(&cli.config, &overrides)?;
    let reload_overrides = overrides.clone();
    let _telemetry = telemetry::init(config.telemetry.otlp_endpoint.as_deref(), false)?;
    let secrets = resolve_secrets(&config, |k| std::env::var(k).ok())?;

    let public = TcpListener::bind(config.server.listen)
        .await
        .with_context(|| format!("binding {}", config.server.listen))?;
    let admin = TcpListener::bind(config.server.admin_listen)
        .await
        .with_context(|| format!("binding {}", config.server.admin_listen))?;
    info!(
        listen = %config.server.listen,
        admin_listen = %config.server.admin_listen,
        tenants = config.tenants.len(),
        "baid started"
    );

    let state = State::build(config, secrets).await?;
    state.set_reload_source(cli.config.clone(), reload_overrides);
    if args.execute_prefetch {
        match args.prefetch_max_in_flight {
            Some(cap) => state.engine.prefetch().enable_with_limit(cap),
            None => state.engine.prefetch().enable(),
        }
    }
    let shutdown = CancellationToken::new();
    let server = serve(state.clone(), public, admin, shutdown.clone());
    tokio::pin!(server);
    tokio::select! {
        r = &mut server => r?,
        () = shutdown_on_signal(state, shutdown) => server.await?,
    }
    info!("stopped");
    Ok(())
}

/// `baid mcp`: the stdio bridge, until the MCP client disconnects or a signal arrives.
async fn mcp_bridge(a: McpArgs) -> anyhow::Result<()> {
    let key = std::env::var("BAID_API_KEY")
        .ok()
        .filter(|k| !k.is_empty())
        .context("set BAID_API_KEY to the tenant's API key")?;
    let session = mcp::new_session_id(&a.session).map_err(anyhow::Error::msg)?;
    let client =
        mcp::Client::new(&mcp::Options::new(a.url, key), session).map_err(anyhow::Error::msg)?;
    let stop = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    mcp::serve_stdio(client, stop)
        .await
        .map_err(anyhow::Error::msg)
}

/// `baid audit report`: the report as JSON on stdout. With `--dir` the config file is not
/// read, and the window may span the longest retention allowed.
fn audit_report(config: &std::path::Path, a: AuditReportArgs) -> anyhow::Result<()> {
    let (dir, max_days) = match a.dir {
        Some(d) => (d, baid_core::MAX_AUDIT_RETENTION_DAYS),
        None => {
            let c = load(config, &Overrides::default())?;
            let d = c
                .audit
                .dir
                .clone()
                .context("the audit log is off in the config ([audit] dir); pass --dir")?;
            (d, c.audit.retention_days())
        }
    };
    let tenant = baid_core::TenantId::new(&a.tenant).context("--tenant")?;
    let (from, to) = server::audit::report::window(
        a.from.as_deref(),
        a.to.as_deref(),
        max_days,
        server::audit::today(),
    )
    .map_err(anyhow::Error::msg)?;
    let r = server::audit::report::build(&dir, &tenant, from, to)
        .with_context(|| format!("reading {}", dir.display()))?;
    println!("{}", serde_json::to_string_pretty(&r)?);
    Ok(())
}
