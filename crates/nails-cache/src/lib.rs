//! Solid Cache-style database-backed cache store for
//! [Nails](https://github.com/wesleygrimes/nails) (SQLite and PostgreSQL).
//!
//! Install in `src/lib.rs` (or `app/cache.rs`):
//! ```ignore
//! nails::Application::new("myapp")
//!     .cache(nails_cache::install)
//! ```
//!
//! Or customize Solid Cache settings programmatically via [`install_with`]:
//! ```ignore
//! nails::Application::new("myapp")
//!     .cache(|c| {
//!         nails_cache::install_with(c, |cfg| {
//!             cfg.max_age(Some(std::time::Duration::from_secs(60 * 86_400)));
//!             cfg.max_size(Some(256 * 1024 * 1024));
//!             Ok(())
//!         })
//!         .expect("valid nails-cache configuration");
//!     })
//! ```
//!
//! When `config/cache.yml` (or `config/solid_cache.yml` / `SOLID_CACHE_CONFIG`)
//! is present, [`install`] selects the store for the active `NAILS_ENV`
//! (`solid_cache`, `memory_store`, `null_store`, or `file_store`) and loads all
//! Solid Cache options (`database`, `databases`, `connects_to`, `shards`,
//! `store_options`, `max_age`, `max_entries`, `max_size`, `expiry_batch_size`,
//! `expiry_method`, `expiry_queue`, `size_estimate_samples`, `encrypt`,
//! `clear_with`, `max_key_bytesize`).

pub mod configuration;
pub mod connections;
pub mod encryption;
pub mod entry;
pub mod execution;
pub mod expiration;
pub mod failsafe;
pub mod maglev_hash;
pub mod mem_cache_store;
pub mod redis_cache_store;
pub mod schema;
pub mod size;
pub mod stats;
pub mod store;

use std::any::Any;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use nails::cache::backend::{CacheBackend, active_backend};
use nails::cache::{Cache, CacheError, FileStore, MemoryStore, NullStore, Store};
use nails::error::{Error, Result};

pub use configuration::{
    CacheEnvConfig, ClearWith, ConnectionConfig, DEFAULT_EXPIRY_BATCH_SIZE, DEFAULT_MAX_AGE, DEFAULT_MAX_KEY_BYTESIZE, DEFAULT_SIZE_ESTIMATE_SAMPLES,
    ExpiryMethod, SolidCacheConfig, parse_bytes, parse_duration,
};
pub use connections::Connections;
pub use encryption::{LazyEncryptor, ValueEncryptor};
pub use entry::{ESTIMATED_ENCRYPTION_OVERHEAD, ESTIMATED_ROW_OVERHEAD, MULTI_BATCH_SIZE, byte_size_for, key_hash_for};
pub use expiration::{EXPIRY_MULTIPLIER, ExpiryJob, ExpiryLimits};
pub use failsafe::{ErrorHandler, default_error_handler, default_store_error_handler, is_transient_db_error, raising_error_handler};
pub use maglev_hash::{MaglevHash, TABLE_SIZE as MAGLEV_TABLE_SIZE};
pub use mem_cache_store::{DEFAULT_MEMCACHE_SERVER, MemCacheConfig, MemCacheStore, escape_memcache_key};
#[cfg(feature = "redis")]
pub use redis_cache_store::RedisCacheStore;
pub use redis_cache_store::{DEFAULT_REDIS_URL, RedisCacheConfig, SCAN_BATCH_SIZE};
pub use size::{ESTIMATES_KEY, Estimate, MovingAverageEstimate, estimated_size};
pub use stats::{ShardStats, SolidCacheStats};
pub use store::SolidCacheStore;

/// Focused imports for application cache setup (`use nails_cache::prelude::*;`).
pub mod prelude {
    #[cfg(feature = "redis")]
    pub use crate::RedisCacheStore;
    pub use crate::{
        ClearWith, ExpiryJob, ExpiryMethod, MaglevHash, MemCacheConfig, MemCacheStore, RedisCacheConfig, SolidCacheConfig, SolidCacheStats, SolidCacheStore,
    };
}

/// Installs [`SolidCacheBackend`] with default [`SolidCacheConfig`] onto `cache`.
///
/// At boot, `config/cache.yml` (if present) overrides defaults for the active
/// environment. Without `config/cache.yml`, tests use [`MemoryStore`] and
/// development/production use [`SolidCacheStore`].
pub fn install(cache: &mut Cache) {
    cache.backend(Arc::new(SolidCacheBackend::new(SolidCacheConfig::default())));
}

/// Like [`install`], with a closure to customize [`SolidCacheConfig`].
pub fn install_with(cache: &mut Cache, configure: impl FnOnce(&mut SolidCacheConfig) -> Result<()>) -> Result<&mut Cache> {
    let mut cfg = SolidCacheConfig::default();
    configure(&mut cfg)?;
    Ok(cache.backend(Arc::new(SolidCacheBackend::new(cfg.normalized()))))
}

/// Returns the active [`SolidCacheConfig`] from the installed [`SolidCacheBackend`],
/// or defaults if none is installed.
pub fn active_config() -> SolidCacheConfig {
    active_backend().and_then(|b| b.as_any().downcast_ref::<SolidCacheBackend>().map(SolidCacheBackend::active_config)).unwrap_or_default()
}

/// [`CacheBackend`] wiring `config/cache.yml`, `solid_cache_entries` schema
/// preparation, and `nails cache:*` CLI commands into [`nails::Application`].
pub struct SolidCacheBackend {
    base_config: SolidCacheConfig,
    resolved_config: RwLock<SolidCacheConfig>,
    resolved_adapter: RwLock<String>,
}

impl SolidCacheBackend {
    pub fn new(config: SolidCacheConfig) -> Self {
        let normalized = config.normalized();
        Self { base_config: normalized.clone(), resolved_config: RwLock::new(normalized), resolved_adapter: RwLock::new("solid_cache".into()) }
    }

    pub fn active_config(&self) -> SolidCacheConfig {
        self.resolved_config.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
    }
}

impl CacheBackend for SolidCacheBackend {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn prepare_schema(&self) -> Result<()> {
        let adapter = self.resolved_adapter.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
        if adapter != "solid_cache" && adapter != "solid_cache_store" {
            return Ok(());
        }
        let cfg = self.active_config();
        let connections = Connections::from_config(&cfg.connections, cfg.shards.as_deref())?;
        connections.ensure_tables()
    }

    fn resolve_store(&self, root: &Path, env: &str, for_test: bool) -> Result<Option<Store>> {
        if let Some(env_cfg) = CacheEnvConfig::load_file_with_base(root, env, self.base_config.clone())? {
            *self.resolved_config.write().unwrap_or_else(std::sync::PoisonError::into_inner) = env_cfg.solid_cache.clone();
            self.resolved_adapter.write().unwrap_or_else(std::sync::PoisonError::into_inner).clone_from(&env_cfg.adapter);

            let store = match env_cfg.adapter.as_str() {
                "solid_cache" | "solid_cache_store" => SolidCacheStore::new(env_cfg.solid_cache)?.into_store(),
                "redis" | "redis_cache_store" => {
                    #[cfg(feature = "redis")]
                    {
                        RedisCacheStore::new(env_cfg.redis)?.into_store()
                    }
                    #[cfg(not(feature = "redis"))]
                    {
                        return Err(Error::Cache(CacheError::Configuration(
                            "config/cache.yml uses adapter: redis, but nails-cache was built without it; add `features = [\"redis\"]` to nails-cache in Cargo.toml".into(),
                        )));
                    }
                }
                "memcache" | "mem_cache_store" | "memcached" => MemCacheStore::new(env_cfg.memcache)?.into_store(),
                "memory_store" | "memory" => {
                    let mut opts = env_cfg.solid_cache.store_options;
                    opts.compress = false;
                    if opts.max_key_size.is_none() {
                        opts.max_key_size = Some(nails::cache::MAX_KEY_SIZE);
                    }
                    let size = env_cfg.memory_size.unwrap_or(nails::cache::DEFAULT_MEMORY_STORE_SIZE);
                    let prune_time = env_cfg.max_prune_time.unwrap_or(nails::cache::DEFAULT_MAX_PRUNE_TIME);
                    MemoryStore::with_options(opts, size, prune_time).into_store()
                }
                "null_store" | "null" => {
                    let mut opts = env_cfg.solid_cache.store_options;
                    if opts.max_key_size.is_none() {
                        opts.max_key_size = Some(nails::cache::MAX_KEY_SIZE);
                    }
                    NullStore::with_options(opts).into_store()
                }
                "file_store" | "file" => {
                    let mut opts = env_cfg.solid_cache.store_options;
                    if opts.max_key_size.is_none() {
                        opts.max_key_size = Some(nails::cache::MAX_KEY_SIZE);
                    }
                    let path = env_cfg.file_path.map_or_else(|| root.join("tmp/cache"), PathBuf::from);
                    FileStore::with_options(path, opts).into_store()
                }
                other => {
                    return Err(Error::Cache(CacheError::Configuration(format!(
                        "Could not load the '{other}' cache store from config/cache.yml (expected solid_cache, redis, memcache, memory_store, null_store, or file_store)"
                    ))));
                }
            };
            return Ok(Some(store));
        }

        if for_test {
            *self.resolved_adapter.write().unwrap_or_else(std::sync::PoisonError::into_inner) = "memory_store".into();
            return Ok(Some(MemoryStore::new().into_store()));
        }

        let cfg = self.base_config.clone();
        *self.resolved_config.write().unwrap_or_else(std::sync::PoisonError::into_inner) = cfg.clone();
        *self.resolved_adapter.write().unwrap_or_else(std::sync::PoisonError::into_inner) = "solid_cache".into();
        Ok(Some(SolidCacheStore::new(cfg)?.into_store()))
    }

    fn run_command(&self, command: &str, args: &[String], _root: &Path, _env: &str) -> Option<Result<()>> {
        let cfg = self.active_config();
        match command {
            "cache:status" => Some(run_status(&cfg)),
            "cache:clear" => Some(run_clear(&cfg)),
            "cache:expire" => Some(run_expire(&cfg, args)),
            _ => None,
        }
    }
}

fn run_status(cfg: &SolidCacheConfig) -> Result<()> {
    let store = SolidCacheStore::new(cfg.clone())?;
    store.setup()?;
    let stats = store.stats()?;
    println!("Solid Cache status ({} shard(s)):", stats.connections);
    for (shard, s) in &stats.connection_stats {
        println!("  shard `{shard}`:");
        println!("    entries (id_range): {}", s.entries);
        println!("    max_entries:        {:?}", s.max_entries);
        println!("    max_age:            {:?}", s.max_age);
        println!("    oldest_age:         {:?}", s.oldest_age);
    }
    println!("  encrypt:              {}", cfg.is_encrypted());
    println!("  expiry_batch_size:    {}", cfg.expiry_batch_size);
    println!("  expiry_method:        {:?}", cfg.expiry_method);
    Ok(())
}

fn run_clear(cfg: &SolidCacheConfig) -> Result<()> {
    let store = SolidCacheStore::new(cfg.clone())?.into_store();
    store.clear()?;
    println!("Cleared Solid Cache");
    Ok(())
}

fn run_expire(cfg: &SolidCacheConfig, args: &[String]) -> Result<()> {
    let batch_size = args.get(1).and_then(|s| s.parse::<usize>().ok());
    let store = SolidCacheStore::new(cfg.clone())?;
    store.setup()?;
    let deleted = store.expire_now(batch_size)?;
    println!("Expired {deleted} Solid Cache entry/entries");
    Ok(())
}
