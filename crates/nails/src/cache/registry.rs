//! Global cache registry (`Rails.cache`), [`Cache`] configuration builder, and
//! [`CacheBackend`] SPI for external cache store crates like `nails-cache`.

use std::any::Any;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, RwLock};

use crate::cache::file_store::FileStore;
use crate::cache::memory_store::MemoryStore;
use crate::cache::null_store::NullStore;
use crate::cache::options::{Namespace, StoreOptions};
use crate::cache::store::Store;
use crate::error::Result;

/// Service Provider Interface (SPI) implemented by cache backend crates (such as `nails-cache`).
pub trait CacheBackend: Send + Sync {
    fn as_any(&self) -> &dyn Any;

    /// Creates any tables/indexes required by the backend (idempotent).
    fn prepare_schema(&self) -> Result<()> {
        Ok(())
    }

    /// Registers any background jobs required by the backend (for example `SolidCache::ExpiryJob`).
    fn register_jobs(&self, _jobs: &mut crate::jobs::Jobs) {}

    /// Resolves the [`Store`] for the booted application environment (reading
    /// `config/cache.yml` or programmatic settings).
    fn resolve_store(&self, root: &Path, env: &str, for_test: bool) -> Result<Option<Store>>;

    /// Dispatches `nails cache:*` CLI commands (e.g. `cache:status`, `cache:clear`, `cache:expire`).
    fn run_command(&self, _command: &str, _args: &[String], _root: &Path, _env: &str) -> Option<Result<()>> {
        None
    }
}

/// Application cache configurator passed to [`crate::Application::cache`].
#[derive(Default)]
pub struct Cache {
    explicit_store: Option<Store>,
    backend: Option<Arc<dyn CacheBackend>>,
    namespace: Option<Namespace>,
}

impl Cache {
    pub fn new() -> Self {
        Self::default()
    }

    /// Configures an explicit [`Store`] (`config.cache_store = ...`).
    pub fn store(&mut self, store: impl Into<Store>) -> &mut Self {
        self.explicit_store = Some(store.into());
        self
    }

    /// Installs a [`CacheBackend`] crate (e.g. `nails_cache::install(cache)`).
    pub fn backend(&mut self, backend: Arc<dyn CacheBackend>) -> &mut Self {
        self.backend = Some(backend);
        self
    }

    /// Sets a default namespace applied to the resolved store if none is configured.
    pub fn namespace(&mut self, ns: impl Into<Namespace>) -> &mut Self {
        self.namespace = Some(ns.into());
        self
    }

    /// Configures an in-memory LRU cache (`:memory_store`).
    pub fn memory_store(&mut self) -> &mut Self {
        self.store(MemoryStore::new())
    }

    /// Configures a no-op cache (`:null_store`).
    pub fn null_store(&mut self) -> &mut Self {
        self.store(NullStore::new())
    }

    /// Configures a filesystem cache (`:file_store`).
    pub fn file_store(&mut self, path: impl Into<PathBuf>) -> &mut Self {
        self.store(FileStore::new(path))
    }

    pub(crate) fn register_jobs(&self, jobs: &mut crate::jobs::Jobs) {
        if let Some(ref b) = self.backend {
            b.register_jobs(jobs);
        }
    }

    pub(crate) fn build_for_env(self, root: &Path, env: &str, for_test: bool) -> Result<(Store, Option<Arc<dyn CacheBackend>>)> {
        let backend = self.backend;
        let fallback = || if for_test { NullStore::new().into_store() } else { MemoryStore::new().into_store() };
        let store = if let Some(explicit) = self.explicit_store {
            explicit
        } else if let Some(ref b) = backend {
            if let Some(resolved) = b.resolve_store(root, env, for_test)? { resolved } else { fallback() }
        } else {
            fallback()
        };

        if let Some(ns) = self.namespace
            && store.namespace().is_none()
        {
            store.set_namespace(Some(ns));
        }

        Ok((store, backend))
    }
}

/// `ActiveSupport::Cache.lookup_store(store, options)` for built-in stores.
pub fn lookup_store(name: Option<&str>, path: Option<PathBuf>, options: StoreOptions) -> Result<Store> {
    match name {
        None | Some("memory_store") => {
            let mut opts = options;
            // Rails MemoryStore defaults compress to false unless explicitly enabled,
            // while StoreOptions::default() sets compress to true.
            if opts.compress {
                opts.compress = false;
            }
            Ok(MemoryStore::with_options(opts, crate::cache::memory_store::DEFAULT_MEMORY_STORE_SIZE, crate::cache::memory_store::DEFAULT_MAX_PRUNE_TIME)
                .into_store())
        }
        Some("null_store") => Ok(NullStore::with_options(options).into_store()),
        Some("file_store") => {
            let dir = path.unwrap_or_else(|| PathBuf::from("tmp/cache"));
            Ok(FileStore::with_options(dir, options).into_store())
        }
        Some(other) => Err(crate::error::Error::Cache(crate::cache::CacheError::Configuration(format!("Could not find cache store adapter for {other}")))),
    }
}

static CURRENT_STORE: OnceLock<RwLock<Store>> = OnceLock::new();
static ACTIVE_BACKEND: RwLock<Option<Arc<dyn CacheBackend>>> = RwLock::new(None);

fn store_lock() -> &'static RwLock<Store> {
    CURRENT_STORE.get_or_init(|| RwLock::new(MemoryStore::new().into_store()))
}

/// Returns the application's active cache store (`Rails.cache`).
pub fn store() -> Store {
    store_lock().read().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
}

/// Installs the global cache store (`Rails.cache = store`).
pub fn install_store(store: impl Into<Store>) {
    *store_lock().write().unwrap_or_else(std::sync::PoisonError::into_inner) = store.into();
}

/// Installs a [`Cache`] configuration for the current process.
pub fn install(cache: Cache, root: &Path, env: &str, for_test: bool) -> Result<()> {
    let (resolved, backend) = cache.build_for_env(root, env, for_test)?;
    *ACTIVE_BACKEND.write().unwrap_or_else(std::sync::PoisonError::into_inner) = backend;
    install_store(resolved);
    Ok(())
}

/// Returns the installed [`CacheBackend`], if any.
pub fn active_backend() -> Option<Arc<dyn CacheBackend>> {
    ACTIVE_BACKEND.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
}

/// Ensures the installed backend's schema is ready (no-op if no backend is installed).
pub(crate) fn prepare_schema() -> Result<()> {
    if let Some(backend) = active_backend() {
        backend.prepare_schema()?;
    }
    Ok(())
}

/// Shuts down the active cache store (draining background expiry threads).
pub fn shutdown() {
    if let Some(lock) = CURRENT_STORE.get() {
        let current = lock.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
        current.shutdown();
    }
}

pub(crate) fn shutdown_global() {
    shutdown();
}
