//! State shared by every request handler, and how it is built from config.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, PoisonError, RwLock};

use adapters::{BuildError, Credentials, Registry};
use baid_core::{Config, TenantConfig, TenantId};
use cache::RamStore;
use pack::RankedPacker;
use session::Sessions;

use crate::audit::{AuditLog, AuditWriter};
use crate::config::Secrets;
use crate::engine::Engine;
use crate::reload::ReloadSource;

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
    /// Opening the configured disk cache failed.
    #[error("opening cache.nvme_dir: {0}")]
    Nvme(std::io::Error),
    /// The audit directory could not be created.
    #[error("audit.dir {dir}: {source}")]
    Audit {
        /// The configured directory.
        dir: String,
        /// Why.
        source: std::io::Error,
    },
}

/// The configuration in force, its secrets and the tenant table built from it. A reload
/// replaces it whole, so a request reads one consistent version.
#[derive(Debug)]
pub struct Live {
    /// The validated configuration. Only `tenants` changes on a reload; the other
    /// sections keep their start-up values until a restart.
    pub config: Config,
    /// Resolved secrets (API keys, backend credentials).
    pub secrets: Secrets,
    pub(crate) tenants: HashMap<TenantId, Arc<TenantConfig>>,
}

impl Live {
    pub(crate) fn new(config: Config, secrets: Secrets) -> Self {
        let tenants = config
            .tenants
            .iter()
            .map(|t| (t.id.clone(), Arc::new(t.clone())))
            .collect();
        Live {
            config,
            secrets,
            tenants,
        }
    }
}

/// Configuration, secrets, the engine and readiness.
pub struct State {
    /// The recall engine.
    pub engine: Engine,
    audit: Option<AuditWriter>,
    live: RwLock<Arc<Live>>,
    /// The RAM tiers, when built from config: a reload adds, resizes and drops them.
    pub(crate) tiers: Option<Arc<RamStore>>,
    pub(crate) reload_from: OnceLock<ReloadSource>,
    pub(crate) reloading: tokio::sync::Mutex<()>,
    ready: AtomicBool,
}

impl fmt::Debug for State {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("State")
            .field("engine", &self.engine)
            .field("live", &self.live())
            .field("ready", &self.is_ready())
            .finish_non_exhaustive()
    }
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
        Arc::new(Self::assemble(config, secrets, engine, audit, None))
    }

    fn assemble(
        config: Config,
        secrets: Secrets,
        engine: Engine,
        audit: Option<AuditWriter>,
        tiers: Option<Arc<RamStore>>,
    ) -> State {
        State {
            engine,
            audit,
            live: RwLock::new(Arc::new(Live::new(config, secrets))),
            tiers,
            reload_from: OnceLock::new(),
            reloading: tokio::sync::Mutex::new(()),
            ready: AtomicBool::new(true),
        }
    }

    /// Builds the production engine from config: a RAM tier per tenant, one backend per
    /// tenant, the ranked packer, a session tracker and, with `[audit] dir`, the audit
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
        let tiers = Arc::new(RamStore::open(&config).await.map_err(StateError::Nvme)?);
        let engine = Engine::new(
            tiers.clone(),
            backends,
            Arc::new(RankedPacker),
            Arc::new(Sessions::new()),
        )
        .with_audit(log);
        // Warm the embedded vocabulary before serving traffic, under the
        // same failure boundary as a normal pack call.
        engine
            .fail_open()
            .run(crate::failopen::Component::Packer, || {
                baid_core::estimate_tokens("")
            });
        Ok(Arc::new(Self::assemble(
            config,
            secrets,
            engine,
            writer,
            Some(tiers),
        )))
    }

    /// The configuration in force now.
    pub fn live(&self) -> Arc<Live> {
        Arc::clone(&self.live.read().unwrap_or_else(PoisonError::into_inner))
    }

    pub(crate) fn set_live(&self, live: Live) {
        *self.live.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(live);
    }

    /// The tenant an API key belongs to, with its configuration, from one version of the
    /// configuration.
    pub fn authenticate(&self, key: &str) -> Option<(TenantId, Arc<TenantConfig>)> {
        let live = self.live();
        let id = live.secrets.api_keys.tenant_for(key)?;
        let config = live.tenants.get(id)?;
        Some((id.clone(), Arc::clone(config)))
    }

    /// The audit log's writer, when the log is on.
    pub fn audit_writer(&self) -> Option<&AuditWriter> {
        self.audit.as_ref()
    }

    /// A tenant's configuration.
    pub fn tenant_config(&self, id: &TenantId) -> Option<Arc<TenantConfig>> {
        self.live().tenants.get(id).cloned()
    }

    /// Every configured tenant, in no particular order.
    pub fn tenant_ids(&self) -> Vec<TenantId> {
        self.live().tenants.keys().cloned().collect()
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
