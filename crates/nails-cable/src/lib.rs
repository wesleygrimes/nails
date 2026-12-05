//! Solid Cable-style RDBMS Action Cable adapter for
//! [Nails](https://github.com/wesleygrimes/nails) (SQLite and PostgreSQL).
//!
//! Install in `app/channels/mod.rs`:
//! ```ignore
//! pub fn register(cable: &mut nails::Cable) {
//!     nails_cable::install(cable);
//!     cable.connection::<ApplicationConnection>();
//!     cable.channel::<ChatChannel>();
//! }
//! ```
//!
//! Or customize Solid Cable settings programmatically via [`install_with`]:
//! ```ignore
//! pub fn register(cable: &mut nails::Cable) {
//!     nails_cable::install_with(cable, |cfg| {
//!         cfg.polling_interval(std::time::Duration::from_millis(50));
//!         cfg.message_retention(std::time::Duration::from_secs(300));
//!         Ok(())
//!     })
//!     .expect("valid nails-cable configuration");
//! }
//! ```
//!
//! When `config/cable.yml` is present, [`install`] selects the adapter named
//! for the active `NAILS_ENV` (`solid_cable`, `async`, `inline`, or `test`) and
//! loads all Solid Cable options (`polling_interval`, `message_retention`,
//! `autotrim`, `trim_batch_size`, `writer_batch_size`, `writer_batch_delay`,
//! `inline_broadcasts`, `encrypt`, `connects_to`, `channel_prefix`).

pub mod adapter;
pub mod broadcaster;
pub mod config;
pub mod encryption;
pub mod message;
pub mod postgres_adapter;
pub mod redis_adapter;
mod runtime;
pub mod schema;
pub mod trimming;

use std::any::Any;
use std::path::Path;
use std::sync::{Arc, RwLock};

use nails::cable::backend::{CableBackend, ResolvedAdapter, SubscriptionAdapter, active_backend};
use nails::cable::{AsyncAdapter, Cable, CableError, InlineAdapter, TestAdapter};
use nails::error::{Error, Result};

pub use adapter::SolidCableAdapter;
pub use broadcaster::{BatchedBroadcaster, ErrorReporter};
pub use config::{
    CableEnvConfig, DEFAULT_MESSAGE_RETENTION, DEFAULT_POLLING_INTERVAL, DEFAULT_TRIM_BATCH_SIZE, DEFAULT_WRITER_BATCH_DELAY, DEFAULT_WRITER_BATCH_SIZE,
    SolidCableConfig, parse_duration,
};
pub use encryption::PayloadEncryptor;
pub use message::{SolidMessage, channel_hash_for};
#[cfg(feature = "postgres")]
pub use postgres_adapter::PostgresAdapter;
pub use postgres_adapter::{MAX_NOTIFY_PAYLOAD_BYTES, PostgresCableConfig, postgres_channel_identifier};
#[cfg(feature = "redis")]
pub use redis_adapter::RedisAdapter;
pub use redis_adapter::{DEFAULT_REDIS_URL, RedisCableConfig};
pub use trimming::{TRIM_MULTIPLIER, TrimJob, trim_batches};

/// Focused imports for application channel files (`use nails_cable::prelude::*;`).
pub mod prelude {
    #[cfg(feature = "postgres")]
    pub use crate::PostgresAdapter;
    #[cfg(feature = "redis")]
    pub use crate::RedisAdapter;
    pub use crate::{PostgresCableConfig, RedisCableConfig, SolidCableAdapter, SolidCableConfig, TrimJob};
}

/// Installs [`SolidCableBackend`] with default [`SolidCableConfig`] onto `cable`.
///
/// At boot, `config/cable.yml` (if present) overrides defaults for the active
/// environment. Without `config/cable.yml`, tests use [`TestAdapter`] and
/// development/production use [`SolidCableAdapter`].
pub fn install(cable: &mut Cable) -> &mut Cable {
    cable.backend(Arc::new(SolidCableBackend::new(SolidCableConfig::default())))
}

/// Like [`install`], with a closure to customize [`SolidCableConfig`].
pub fn install_with(cable: &mut Cable, configure: impl FnOnce(&mut SolidCableConfig) -> Result<()>) -> Result<&mut Cable> {
    let mut cfg = SolidCableConfig::default();
    configure(&mut cfg)?;
    Ok(cable.backend(Arc::new(SolidCableBackend::new(cfg.normalized()))))
}

/// Returns the active [`SolidCableConfig`] from the installed [`SolidCableBackend`],
/// or defaults if none is installed.
pub fn active_config() -> SolidCableConfig {
    active_backend().and_then(|b| b.as_any().downcast_ref::<SolidCableBackend>().map(SolidCableBackend::active_config)).unwrap_or_default()
}

/// [`CableBackend`] wiring `config/cable.yml`, `solid_cable_messages` schema
/// preparation, and `nails cable:*` CLI commands into [`nails::Application`].
pub struct SolidCableBackend {
    base_config: SolidCableConfig,
    resolved_config: RwLock<SolidCableConfig>,
    resolved_adapter: RwLock<String>,
}

impl SolidCableBackend {
    pub fn new(config: SolidCableConfig) -> Self {
        let normalized = config.normalized();
        Self { base_config: normalized.clone(), resolved_config: RwLock::new(normalized), resolved_adapter: RwLock::new("solid_cable".into()) }
    }

    pub fn active_config(&self) -> SolidCableConfig {
        self.resolved_config.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
    }
}

impl CableBackend for SolidCableBackend {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn prepare_schema(&self) -> Result<()> {
        let adapter = self.resolved_adapter.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
        if adapter != "solid_cable" {
            return Ok(());
        }
        let cfg = self.active_config();
        schema::ensure_table(cfg.database.as_ref())
    }

    fn resolve_adapter(&self, root: &Path, env: &str, for_test: bool) -> Result<Option<ResolvedAdapter>> {
        if let Some(mut env_cfg) = CableEnvConfig::load_file_with_base(root, env, self.base_config.clone())? {
            *self.resolved_config.write().unwrap_or_else(std::sync::PoisonError::into_inner) = env_cfg.solid_cable.clone();
            self.resolved_adapter.write().unwrap_or_else(std::sync::PoisonError::into_inner).clone_from(&env_cfg.adapter);
            let prefix = env_cfg.channel_prefix.take();
            let adapter: Arc<dyn SubscriptionAdapter> = match env_cfg.adapter.as_str() {
                "solid_cable" => {
                    // Let `nails::cable::ChannelPrefixAdapter` be the single prefix layer
                    // on `CableServer` so `Cable::channel_prefix` and YAML `channel_prefix`
                    // never double-prefix.
                    env_cfg.solid_cable.channel_prefix = None;
                    Arc::new(SolidCableAdapter::new(env_cfg.solid_cable)?)
                }
                "postgresql" | "postgres" => {
                    #[cfg(feature = "postgres")]
                    {
                        let pg_cfg = PostgresCableConfig {
                            database: env_cfg.solid_cable.database.clone(),
                            channel_prefix: None,
                            application_name: env_cfg.id.clone(),
                            reconnect_attempts: env_cfg.solid_cable.reconnect_attempts.clone(),
                            ..PostgresCableConfig::default()
                        };
                        Arc::new(PostgresAdapter::new(pg_cfg)?)
                    }
                    #[cfg(not(feature = "postgres"))]
                    {
                        return Err(Error::Cable(CableError::Configuration(
                            "config/cable.yml uses adapter: postgresql, but nails-cable was built without it; add `features = [\"postgres\"]` to nails-cable in Cargo.toml".into(),
                        )));
                    }
                }
                "redis" => {
                    #[cfg(feature = "redis")]
                    {
                        let mut redis_cfg = env_cfg.redis;
                        redis_cfg.channel_prefix = None;
                        Arc::new(RedisAdapter::new(redis_cfg)?)
                    }
                    #[cfg(not(feature = "redis"))]
                    {
                        return Err(Error::Cable(CableError::Configuration(
                            "config/cable.yml uses adapter: redis, but nails-cable was built without it; add `features = [\"redis\"]` to nails-cable in Cargo.toml".into(),
                        )));
                    }
                }
                "async" => Arc::new(AsyncAdapter::new()),
                "inline" => Arc::new(InlineAdapter::new()),
                "test" => Arc::new(TestAdapter::new()),
                other => {
                    return Err(Error::Cable(CableError::Configuration(format!(
                        "Could not load the '{other}' Action Cable pubsub adapter from config/cable.yml (expected solid_cable, postgresql, redis, async, inline, or test)"
                    ))));
                }
            };
            return Ok(Some((adapter, prefix)));
        }

        if for_test {
            *self.resolved_adapter.write().unwrap_or_else(std::sync::PoisonError::into_inner) = "test".into();
            return Ok(Some((Arc::new(TestAdapter::new()), self.base_config.channel_prefix.clone())));
        }

        let mut cfg = self.base_config.clone();
        *self.resolved_config.write().unwrap_or_else(std::sync::PoisonError::into_inner) = cfg.clone();
        *self.resolved_adapter.write().unwrap_or_else(std::sync::PoisonError::into_inner) = "solid_cable".into();
        let prefix = cfg.channel_prefix.take();
        let adapter = SolidCableAdapter::new(cfg)?;
        Ok(Some((Arc::new(adapter), prefix)))
    }

    fn run_command(&self, command: &str, args: &[String], _root: &Path, _env: &str) -> Option<Result<()>> {
        let cfg = self.active_config();
        match command {
            "cable:status" => Some(run_status(&cfg)),
            "cable:trim" => Some(run_trim(&cfg, args)),
            _ => None,
        }
    }
}

fn run_status(cfg: &SolidCableConfig) -> Result<()> {
    let total = message::count(cfg.database.as_ref())?;
    let last_id = message::last_message_id(cfg.database.as_ref())?;
    println!("Solid Cable status:");
    println!("  messages:          {total}");
    println!("  last_id:           {last_id}");
    println!("  polling_interval:  {:?}", cfg.polling_interval);
    println!("  message_retention: {:?}", cfg.message_retention);
    println!("  autotrim:          {}", cfg.autotrim);
    println!("  encrypt:           {}", cfg.encrypt);
    Ok(())
}

fn run_trim(cfg: &SolidCableConfig, args: &[String]) -> Result<()> {
    let batch_size = args.get(1).and_then(|s| s.parse::<usize>().ok()).unwrap_or(cfg.trim_batch_size);
    let deleted = message::trim(cfg.database.as_ref(), cfg.message_retention, batch_size, cfg.use_skip_locked)?;
    println!("Trimmed {deleted} expired Solid Cable message(s)");
    Ok(())
}
