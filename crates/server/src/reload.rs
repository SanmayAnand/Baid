//! Config reload (T34): SIGHUP, or `POST /reload` on the admin listener, re-reads the config
//! file and the environment and applies the `tenants` section while BAiD keeps serving.
//!
//! - **All or nothing.** If the file does not load or validate, a secret is missing, or a
//!   backend cannot be built, nothing changes and the previous configuration stays in force.
//! - **Added** tenants get a backend, a RAM tier and their API key.
//! - **Removed** tenants lose their API key, backend and tier; their cache is flushed first.
//!   Their sessions expire as usual; their ledger and write history stay until a restart.
//! - **Rebuilt:** a changed adapter, URL, backend timeout or credentials gives the tenant a
//!   new backend. What its cache holds came from the old one, so it is flushed, with the
//!   tenant in cache bypass across the swap: no load from the old backend can store.
//! - **Resized:** a changed `ram_bytes` replaces the tenant's tier, dropping its entries.
//! - **Updated:** any other tenant setting (TTL, guard, prefetch, timeouts, the key's
//!   variable) applies from the next request. The cache is kept.
//! - `[server]`, `[cache]`, `[telemetry]` and `[audit]` keep their start-up values: a change
//!   there is reported as `ignored` and needs a restart. Tenant RAM must still fit the
//!   running instance's cache budget.
//!
//! Secrets come from the process environment, which is fixed when BAiD starts: a variable
//! changed outside the process is not seen by a reload. To rotate an API key without a
//! restart, point `api_key_env` at another variable that was set at start-up.

use std::path::PathBuf;

use adapters::BuildError;
use baid_core::{Config, ConfigError, TenantConfig, TenantId};
use cache::TierConfig;
use serde::Serialize;
use tracing::{error, info, warn};

use crate::config::{load, resolve_secrets, LoadError, Overrides, Secrets};
use crate::state::{credentials, Live, State};

/// Where a reload reads the configuration from: what the server started with.
#[derive(Clone, Debug)]
pub struct ReloadSource {
    /// The config file.
    pub path: PathBuf,
    /// The command-line flags, which still override the file.
    pub overrides: Overrides,
}

/// What a reload changed. Tenant lists are sorted.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct ReloadReport {
    /// Tenants that were added.
    pub added: Vec<TenantId>,
    /// Tenants that were removed.
    pub removed: Vec<TenantId>,
    /// Tenants with a new backend (their cache was flushed).
    pub rebuilt: Vec<TenantId>,
    /// Tenants whose RAM tier was replaced (its entries dropped).
    pub resized: Vec<TenantId>,
    /// Tenants with other changed settings (the cache kept).
    pub updated: Vec<TenantId>,
    /// Sections whose changes need a restart.
    pub ignored: Vec<&'static str>,
    /// Rebuilt or removed tenants whose flush failed: they stay in cache bypass until
    /// housekeeping's retry succeeds.
    pub flush_failed: Vec<TenantId>,
}

/// Why a reload changed nothing.
#[derive(Debug, thiserror::Error)]
pub enum ReloadError {
    /// This server was not started from a config file (tests, embedding).
    #[error("reload is not available: the server was not started from a config file")]
    NotConfigured,
    /// The file could not be read, parsed or validated.
    #[error(transparent)]
    Load(#[from] LoadError),
    /// A `*_env` reference could not be resolved.
    #[error(transparent)]
    Secrets(#[from] ConfigError),
    /// A tenant's backend could not be built.
    #[error(transparent)]
    Backend(#[from] BuildError),
}

/// A setting that decides which store the tenant's backend talks to, or how.
fn backend_changed(old: &TenantConfig, new: &TenantConfig) -> bool {
    old.adapter != new.adapter
        || old.adapter_url != new.adapter_url
        || old.adapter_user_env != new.adapter_user_env
        || old.adapter_password_env != new.adapter_password_env
        || old.backend_timeout != new.backend_timeout
}

fn credentials_changed(old: &Secrets, new: &Secrets, tenant: &TenantId) -> bool {
    match (old.adapters.get(tenant), new.adapters.get(tenant)) {
        (Some(a), Some(b)) => a.user != b.user || a.password != b.password,
        (a, b) => a.is_some() != b.is_some(),
    }
}

impl State {
    /// Lets [`State::reload`] re-read `path` with the same flags. Set once, at start-up.
    pub fn set_reload_source(&self, path: PathBuf, overrides: Overrides) {
        let _ = self.reload_from.set(ReloadSource { path, overrides });
    }

    /// Re-reads the config file and the environment and applies them (the module docs say
    /// what changes). Logs the outcome. Reloads run one at a time.
    pub async fn reload(&self) -> Result<ReloadReport, ReloadError> {
        let r = match self.reload_from.get() {
            None => Err(ReloadError::NotConfigured),
            Some(src) => match load(&src.path, &src.overrides) {
                Ok(config) => self.apply_config(config, |k| std::env::var(k).ok()).await,
                Err(e) => Err(e.into()),
            },
        };
        if let Err(e) = &r {
            error!(error = %e, "config reload refused; the previous configuration stays");
        }
        r
    }

    /// Applies an already loaded and validated configuration, resolving secrets through
    /// `lookup`. [`State::reload`] is this with the file and the process environment.
    pub async fn apply_config(
        &self,
        new: Config,
        lookup: impl Fn(&str) -> Option<String>,
    ) -> Result<ReloadReport, ReloadError> {
        let _one_at_a_time = self.reloading.lock().await;
        let old = self.live();
        let mut r = ReloadReport::default();
        for (section, changed) in [
            ("server", new.server != old.config.server),
            ("cache", new.cache != old.config.cache),
            ("telemetry", new.telemetry != old.config.telemetry),
            ("audit", new.audit != old.config.audit),
        ] {
            if changed {
                r.ignored.push(section);
            }
        }

        // The file may be valid only after a restart (for example, it raises
        // the cache budget). Validate exactly what we will publish, before
        // building backends or replacing any live RAM tier.
        let effective = Config {
            tenants: new.tenants,
            ..old.config.clone()
        };
        effective.validate().map_err(LoadError::Invalid)?;
        let secrets = resolve_secrets(&effective, lookup)?;

        // Build every new backend before changing anything.
        let mut registry = (*self.engine.backends()).clone();
        for t in &effective.tenants {
            let creds = credentials(&secrets, &t.id);
            let Some(o) = old.tenants.get(&t.id) else {
                registry.build(t, creds).await?;
                r.added.push(t.id.clone());
                continue;
            };
            let rebuild =
                backend_changed(o, t) || credentials_changed(&old.secrets, &secrets, &t.id);
            if rebuild {
                registry.build(t, creds).await?;
                r.rebuilt.push(t.id.clone());
            }
            if o.ram_bytes != t.ram_bytes {
                r.resized.push(t.id.clone());
            }
            if !rebuild && o.ram_bytes == t.ram_bytes && **o != *t {
                r.updated.push(t.id.clone());
            }
        }
        r.removed = old
            .tenants
            .keys()
            .filter(|id| !effective.tenants.iter().any(|t| &t.id == *id))
            .cloned()
            .collect();
        for v in [
            &mut r.added,
            &mut r.removed,
            &mut r.rebuilt,
            &mut r.resized,
            &mut r.updated,
        ] {
            v.sort();
        }

        // Commit. Nothing below fails. Backends and tiers for new tenants exist before
        // their keys work; removed tenants' keys stop before their backends go.
        if let Some(tiers) = &self.tiers {
            for t in effective
                .tenants
                .iter()
                .filter(|t| r.added.contains(&t.id) || r.resized.contains(&t.id))
            {
                let bytes = usize::try_from(t.ram_bytes.bytes()).unwrap_or(usize::MAX);
                tiers.add_tenant(t.id.clone(), TierConfig::with_capacity(bytes));
            }
        }
        r.flush_failed = self
            .engine
            .swap_backends(registry.clone(), &r.rebuilt)
            .await;
        self.set_live(Live::new(effective, secrets));
        if !r.removed.is_empty() {
            for id in &r.removed {
                registry.remove(id);
            }
            r.flush_failed
                .extend(self.engine.swap_backends(registry, &r.removed).await);
            if let Some(tiers) = &self.tiers {
                for id in &r.removed {
                    tiers.remove_tenant(id);
                }
            }
        }
        r.flush_failed.sort();

        if !r.ignored.is_empty() {
            warn!(sections = ?r.ignored, "config reload: these sections changed and need a restart");
        }
        info!(
            added = ?r.added,
            removed = ?r.removed,
            rebuilt = ?r.rebuilt,
            resized = ?r.resized,
            updated = ?r.updated,
            flush_failed = ?r.flush_failed,
            "config reloaded"
        );
        Ok(r)
    }
}
