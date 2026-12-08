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
pub mod entry;
pub mod expiration;
pub mod maglev_hash;
pub mod mem_cache_store;
pub mod pool;
pub mod redis_cache_store;
pub mod schema;
pub mod size;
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
pub use entry::{ESTIMATED_ENCRYPTION_OVERHEAD, ESTIMATED_ROW_OVERHEAD, LazyEncryptor, MULTI_BATCH_SIZE, ValueEncryptor, byte_size_for, key_hash_for};
pub use expiration::{EXPIRY_MULTIPLIER, ExpiryJob, ExpiryLimits};
pub use maglev_hash::{MaglevHash, TABLE_SIZE as MAGLEV_TABLE_SIZE};
pub use mem_cache_store::{DEFAULT_MEMCACHE_SERVER, MemCacheConfig, MemCacheStore, escape_memcache_key};
pub use pool::{ErrorHandler, PoolConfig, default_error_handler, default_store_error_handler, is_transient_db_error, raising_error_handler};
#[cfg(feature = "redis")]
pub use redis_cache_store::RedisCacheStore;
pub use redis_cache_store::{DEFAULT_REDIS_URL, RedisCacheConfig, SCAN_BATCH_SIZE};
pub use size::{ESTIMATES_KEY, Estimate, MovingAverageEstimate, estimated_size};
pub use store::{MAX_BACKGROUND_QUEUE, ShardStats, SolidCacheStats, SolidCacheStore};

/// Focused imports for application cache setup (`use nails_cache::prelude::*;`).
pub mod prelude {
    #[cfg(feature = "redis")]
    pub use crate::RedisCacheStore;
    pub use crate::{
        CacheAdapter, ClearWith, ExpiryJob, ExpiryMethod, MaglevHash, MemCacheConfig, MemCacheStore, RedisCacheConfig, SolidCacheConfig, SolidCacheStats,
        SolidCacheStore,
    };
}

/// Installs [`SolidCacheBackend`] with default [`SolidCacheConfig`] onto `cache`.
///
/// At boot, `config/cache.yml` (if present) overrides defaults for the active
/// environment. Without `config/cache.yml`, tests use [`NullStore`] and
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

/// Cache store adapter selected by `config/cache.yml` or default environment rules.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CacheAdapter {
    SolidCache,
    Redis,
    Memcache,
    Memory,
    File,
    Null,
}

impl CacheAdapter {
    pub fn parse(raw: &str) -> Result<Self> {
        match raw {
            "solid_cache" | "solid_cache_store" => Ok(Self::SolidCache),
            "redis" | "redis_cache_store" => Ok(Self::Redis),
            "memcache" | "mem_cache_store" | "memcached" => Ok(Self::Memcache),
            "memory_store" | "memory" => Ok(Self::Memory),
            "file_store" | "file" => Ok(Self::File),
            "null_store" | "null" => Ok(Self::Null),
            other => Err(Error::Cache(CacheError::Configuration(format!(
                "Could not load the '{other}' cache store from config/cache.yml (expected solid_cache, redis, memcache, memory_store, null_store, or file_store)"
            )))),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SolidCache => "solid_cache",
            Self::Redis => "redis",
            Self::Memcache => "memcache",
            Self::Memory => "memory_store",
            Self::File => "file_store",
            Self::Null => "null_store",
        }
    }
}

enum BackendState {
    Unresolved(SolidCacheConfig),
    Resolved { adapter: CacheAdapter, config: SolidCacheConfig, store: Store },
}

/// [`CacheBackend`] wiring `config/cache.yml`, `solid_cache_entries` schema
/// preparation, `SolidCache::ExpiryJob` registration, and `nails cache:*` CLI
/// commands into [`nails::Application`].
pub struct SolidCacheBackend {
    base_config: SolidCacheConfig,
    state: RwLock<BackendState>,
}

impl SolidCacheBackend {
    pub fn new(config: SolidCacheConfig) -> Self {
        let normalized = config.normalized();
        Self { base_config: normalized.clone(), state: RwLock::new(BackendState::Unresolved(normalized)) }
    }

    pub fn active_config(&self) -> SolidCacheConfig {
        match &*self.state.read().unwrap_or_else(std::sync::PoisonError::into_inner) {
            BackendState::Unresolved(cfg) | BackendState::Resolved { config: cfg, .. } => cfg.clone(),
        }
    }

    pub fn adapter(&self) -> CacheAdapter {
        match &*self.state.read().unwrap_or_else(std::sync::PoisonError::into_inner) {
            BackendState::Unresolved(_) => CacheAdapter::SolidCache,
            BackendState::Resolved { adapter, .. } => *adapter,
        }
    }

    pub fn active_adapter(&self) -> String {
        self.adapter().as_str().to_string()
    }

    fn snapshot(&self) -> (CacheAdapter, SolidCacheConfig, Option<Store>) {
        match &*self.state.read().unwrap_or_else(std::sync::PoisonError::into_inner) {
            BackendState::Unresolved(cfg) => (CacheAdapter::SolidCache, cfg.clone(), None),
            BackendState::Resolved { adapter, config, store } => (*adapter, config.clone(), Some(store.clone())),
        }
    }

    fn set_resolved(&self, adapter: CacheAdapter, config: SolidCacheConfig, store: Store) -> Store {
        *self.state.write().unwrap_or_else(std::sync::PoisonError::into_inner) = BackendState::Resolved { adapter, config, store: store.clone() };
        store
    }
}

impl CacheBackend for SolidCacheBackend {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn register_jobs(&self, jobs: &mut nails::Jobs) {
        jobs.register::<ExpiryJob>();
    }

    fn prepare_schema(&self) -> Result<()> {
        let (adapter, cfg, _) = self.snapshot();
        if adapter != CacheAdapter::SolidCache {
            return Ok(());
        }
        let connections = Connections::from_config(&cfg.connections, cfg.shards.as_deref())?;
        connections.ensure_tables()
    }

    fn resolve_store(&self, root: &Path, env: &str, for_test: bool) -> Result<Option<Store>> {
        if let Some(env_cfg) = CacheEnvConfig::load_file_with_base(root, env, self.base_config.clone())? {
            let solid_cfg = env_cfg.solid_cache.clone();

            // `nails dev:cache` toggles `tmp/caching-dev.txt` in development (matching
            // Rails' `bin/rails dev:cache`): without the marker file, use `NullStore`.
            if env == "development" && env_cfg.dev_cache && !root.join("tmp/caching-dev.txt").exists() {
                let mut opts = env_cfg.solid_cache.store_options;
                if opts.max_key_size.is_none() {
                    opts.max_key_size = Some(nails::cache::MAX_KEY_SIZE);
                }
                let store = NullStore::with_options(opts).into_store();
                return Ok(Some(self.set_resolved(CacheAdapter::Null, solid_cfg, store)));
            }

            let adapter = CacheAdapter::parse(&env_cfg.adapter)?;
            let store = match adapter {
                CacheAdapter::SolidCache => SolidCacheStore::new(env_cfg.solid_cache)?.into_store(),
                CacheAdapter::Redis => {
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
                CacheAdapter::Memcache => MemCacheStore::new(env_cfg.memcache)?.into_store(),
                CacheAdapter::Memory => {
                    let mut opts = env_cfg.solid_cache.store_options;
                    opts.compress = false;
                    if opts.max_key_size.is_none() {
                        opts.max_key_size = Some(nails::cache::MAX_KEY_SIZE);
                    }
                    let size = env_cfg.memory_size.unwrap_or(nails::cache::DEFAULT_MEMORY_STORE_SIZE);
                    let prune_time = env_cfg.max_prune_time.unwrap_or(nails::cache::DEFAULT_MAX_PRUNE_TIME);
                    MemoryStore::with_options(opts, size, prune_time).into_store()
                }
                CacheAdapter::Null => {
                    let mut opts = env_cfg.solid_cache.store_options;
                    if opts.max_key_size.is_none() {
                        opts.max_key_size = Some(nails::cache::MAX_KEY_SIZE);
                    }
                    NullStore::with_options(opts).into_store()
                }
                CacheAdapter::File => {
                    let mut opts = env_cfg.solid_cache.store_options;
                    if opts.max_key_size.is_none() {
                        opts.max_key_size = Some(nails::cache::MAX_KEY_SIZE);
                    }
                    let path = env_cfg.file_path.map_or_else(|| root.join("tmp/cache"), PathBuf::from);
                    FileStore::with_options(path, opts).into_store()
                }
            };
            return Ok(Some(self.set_resolved(adapter, solid_cfg, store)));
        }

        if for_test {
            let store = NullStore::new().into_store();
            return Ok(Some(self.set_resolved(CacheAdapter::Null, self.base_config.clone(), store)));
        }

        let cfg = self.base_config.clone();
        let store = SolidCacheStore::new(cfg.clone())?.into_store();
        Ok(Some(self.set_resolved(CacheAdapter::SolidCache, cfg, store)))
    }

    fn run_command(&self, command: &str, args: &[String], _root: &Path, _env: &str) -> Option<Result<()>> {
        let (adapter, cfg, store) = self.snapshot();
        match command {
            "cache:status" => Some(run_status(adapter, &cfg, store.as_ref())),
            "cache:clear" => Some(run_clear(adapter, &cfg, store.as_ref())),
            "cache:expire" => Some(run_expire(adapter, &cfg, store.as_ref(), args)),
            _ => None,
        }
    }
}

fn run_status(adapter: CacheAdapter, cfg: &SolidCacheConfig, store: Option<&Store>) -> Result<()> {
    match adapter {
        CacheAdapter::SolidCache => {
            let stats = if let Some(solid) = store.and_then(|s| s.downcast_ref::<SolidCacheStore>()) {
                solid.setup()?;
                solid.stats()?
            } else {
                let solid = SolidCacheStore::new(cfg.clone())?;
                solid.setup()?;
                solid.stats()?
            };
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
        CacheAdapter::Redis => {
            #[cfg(feature = "redis")]
            {
                let rc = store
                    .and_then(|s| s.downcast_ref::<RedisCacheStore>())
                    .ok_or_else(|| Error::Cache(CacheError::Configuration("RedisCacheStore is not initialized".into())))?;
                let stats = rc.stats()?;
                println!("Redis Cache status ({} node(s)):", stats.len());
                for (node, info) in &stats {
                    println!("  node `{node}`:");
                    for key in ["redis_version", "role", "connected_clients", "used_memory_human"] {
                        if let Some(val) = info.get(key) {
                            println!("    {key}: {val}");
                        }
                    }
                }
                Ok(())
            }
            #[cfg(not(feature = "redis"))]
            {
                Err(Error::Cache(CacheError::NotSupported("cache:status for adapter 'redis' requires `features = [\"redis\"]` on nails-cache".into())))
            }
        }
        CacheAdapter::Memcache => {
            let mc = store
                .and_then(|s| s.downcast_ref::<MemCacheStore>())
                .ok_or_else(|| Error::Cache(CacheError::Configuration("MemCacheStore is not initialized".into())))?;
            let stats = mc.stats()?;
            println!("MemCache status ({} server(s)):", stats.len());
            for (server, info) in &stats {
                println!("  server `{server}`:");
                for key in ["version", "curr_items", "bytes", "uptime"] {
                    if let Some(val) = info.get(key) {
                        println!("    {key}: {val}");
                    }
                }
            }
            Ok(())
        }
        other => Err(Error::Cache(CacheError::NotSupported(format!("cache:status is not supported for adapter '{}'", other.as_str())))),
    }
}

fn run_clear(adapter: CacheAdapter, cfg: &SolidCacheConfig, store: Option<&Store>) -> Result<()> {
    match adapter {
        CacheAdapter::SolidCache => {
            if let Some(s) = store {
                s.clear()?;
            } else {
                SolidCacheStore::new(cfg.clone())?.into_store().clear()?;
            }
            println!("Cleared Solid Cache");
            Ok(())
        }
        CacheAdapter::Redis | CacheAdapter::Memcache | CacheAdapter::File => {
            let name = adapter.as_str();
            let s = store.ok_or_else(|| Error::Cache(CacheError::Configuration(format!("cache store for adapter '{name}' is not initialized"))))?;
            s.clear()?;
            println!("Cleared {name} cache");
            Ok(())
        }
        CacheAdapter::Memory | CacheAdapter::Null => {
            Err(Error::Cache(CacheError::NotSupported(format!("cache:clear is not supported from the CLI for in-process adapter '{}'", adapter.as_str()))))
        }
    }
}

fn run_expire(adapter: CacheAdapter, cfg: &SolidCacheConfig, store: Option<&Store>, args: &[String]) -> Result<()> {
    if adapter != CacheAdapter::SolidCache {
        return Err(Error::Cache(CacheError::NotSupported(format!(
            "cache:expire is only supported for solid_cache (active adapter is '{}')",
            adapter.as_str()
        ))));
    }
    let batch_size = match args.get(1) {
        Some(raw) => Some(raw.parse::<usize>().map_err(|_| Error::Cache(CacheError::InvalidArgument(format!("invalid batch size {raw:?}"))))?),
        None => None,
    };
    let deleted = if let Some(solid) = store.and_then(|s| s.downcast_ref::<SolidCacheStore>()) {
        solid.setup()?;
        solid.expire_now(batch_size)?
    } else {
        let solid = SolidCacheStore::new(cfg.clone())?;
        solid.setup()?;
        solid.expire_now(batch_size)?
    };
    println!("Expired {deleted} Solid Cache entry/entries");
    Ok(())
}
