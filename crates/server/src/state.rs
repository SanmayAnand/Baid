//! State shared by every request handler, and how it is built from config.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use adapters::{BuildError, Credentials, Registry};
use baid_core::{Config, TenantConfig, TenantId};
use cache::RamStore;
use pack::TruncatingPacker;
use session::Sessions;

use crate::audit::{AuditLog, AuditWriter};
use crate::config::Secrets;
use crate::engine::Engine;

/// The backend credentials resolved for `tenant` (empty if it has none).
pub fn credentials(secrets: &Secrets, tenant: &TenantId) -> Credentials {
    secrets
        .adapters
        .get(tenant)
        .map(|c| Credentials {
            user: c.user.as_ref().map(|s| s.expose().to_owned()),
            password: c.password.as_ref().map(|s| s.expose().to_owned()),
        })
        .unwrap_or_default()
}

/// Handlers receive this; cloning is a reference-count bump.
pub type AppState = Arc<State>;

/// Why the state could not be built.
#[derive(Debug, thiserror::Error)]
pub enum StateError {
    /// A backend could not be set up.
    #[error(transparent)]
    Backend(#[from] BuildError),
    /// The audit directory could not be created.
    #[error("audit.dir {dir}: {source}")]
    Audit {
        /// The configured directory.
        dir: String,
        /// Why.
        source: std::io::Error,
    },
}

/// Configuration, secrets, the engine and readiness.
#[derive(Debug)]
pub struct State {
    /// The validated configuration.
    pub config: Config,
    /// Resolved secrets (API keys, backend credentials).
    pub secrets: Secrets,
    /// The recall engine.
    pub engine: Engine,
    audit: Option<AuditWriter>,
    tenants: HashMap<TenantId, Arc<TenantConfig>>,
    ready: AtomicBool,
}

impl State {
    /// Assembles the state from an already-built engine. It starts ready, with no audit
    /// writer.
    pub fn new(config: Config, secrets: Secrets, engine: Engine) -> AppState {
        Self::with_audit(config, secrets, engine, None)
    }

    /// [`State::new`] with the writer of the engine's audit log, which [`crate::run::serve`]
    /// runs and the admin API reads from.
    pub fn with_audit(
        config: Config,
        secrets: Secrets,
        engine: Engine,
        audit: Option<AuditWriter>,
    ) -> AppState {
        let tenants = config
            .tenants
            .iter()
            .map(|t| (t.id.clone(), Arc::new(t.clone())))
            .collect();
        Arc::new(State {
            config,
            secrets,
            engine,
            audit,
            tenants,
            ready: AtomicBool::new(true),
        })
    }

    /// Builds the production engine from config: a RAM tier per tenant, one backend per
    /// tenant, the truncating packer, a session tracker and, with `[audit] dir`, the audit
    /// log (whose directory is created here).
    pub async fn build(config: Config, secrets: Secrets) -> Result<AppState, StateError> {
        let backends = Registry::from_config(&config, |t| credentials(&secrets, t)).await?;
        let (log, writer) = AuditLog::open(&config.audit).map_err(|source| StateError::Audit {
            dir: config
                .audit
                .dir
                .as_ref()
                .map(|d| d.display().to_string())
                .unwrap_or_default(),
            source,
        })?;
        let engine = Engine::new(
            Arc::new(RamStore::from_config(&config)),
            backends,
            Arc::new(TruncatingPacker),
            Arc::new(Sessions::new()),
        )
        .with_audit(log);
        Ok(Self::with_audit(config, secrets, engine, writer))
    }

    /// The audit log's writer, when the log is on.
    pub fn audit_writer(&self) -> Option<&AuditWriter> {
        self.audit.as_ref()
    }

    /// A tenant's configuration.
    pub fn tenant_config(&self, id: &TenantId) -> Option<Arc<TenantConfig>> {
        self.tenants.get(id).cloned()
    }

    /// Every configured tenant, in no particular order.
    pub fn tenant_ids(&self) -> Vec<TenantId> {
        self.tenants.keys().cloned().collect()
    }

    /// False once shutdown has begun, so load balancers stop sending traffic.
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::SeqCst)
    }

    /// Sets readiness.
    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::SeqCst);
    }
}
