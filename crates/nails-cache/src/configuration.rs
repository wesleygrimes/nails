//! Solid Cache configuration (`SolidCache::Configuration`) and `config/cache.yml`
//! / `config/solid_cache.yml` loader.

use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;
use std::time::Duration;

use nails::cache::{CacheError, StoreOptions};
use nails::db::Config as DbConfig;
use nails::error::{Error, Result};

use crate::failsafe::{ErrorHandler, default_error_handler};
use crate::mem_cache_store::MemCacheConfig;
use crate::redis_cache_store::RedisCacheConfig;

/// Default expiry batch size (`100`).
pub const DEFAULT_EXPIRY_BATCH_SIZE: usize = 100;
/// Default maximum entry age (`2.weeks` = 336 hours).
pub const DEFAULT_MAX_AGE: Duration = Duration::from_hours(336);
/// Default maximum key byte length (`1024`).
pub const DEFAULT_MAX_KEY_BYTESIZE: usize = 1024;
/// Default sample count for `max_size` estimation (`10_000`).
pub const DEFAULT_SIZE_ESTIMATE_SAMPLES: usize = 10_000;

/// How background expiry runs (`expiry_method: :thread | :job`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum ExpiryMethod {
    #[default]
    Thread,
    Job,
}

/// How `clear` empties `solid_cache_entries` (`clear_with: :truncate | :delete`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum ClearWith {
    #[default]
    Truncate,
    Delete,
}

/// Target database configuration for `SolidCache::Record`.
#[derive(Clone, Debug, Default)]
pub enum ConnectionConfig {
    /// Uses the application's primary Nails database connection (`Unmanaged`).
    #[default]
    Primary,
    /// Uses a single named or explicit database (`Single`).
    Single { name: String, db: DbConfig },
    /// Uses multiple named database shards routed via Maglev hashing (`Sharded`).
    Sharded(BTreeMap<String, DbConfig>),
}

impl ConnectionConfig {
    pub fn is_sharded(&self) -> bool {
        matches!(self, ConnectionConfig::Single { .. } | ConnectionConfig::Sharded(_))
    }

    pub fn shard_keys(&self) -> Vec<String> {
        match self {
            ConnectionConfig::Primary => Vec::new(),
            ConnectionConfig::Single { name, .. } => vec![name.clone()],
            ConnectionConfig::Sharded(map) => map.keys().cloned().collect(),
        }
    }

    pub fn db_for(&self, shard: &str) -> Option<&DbConfig> {
        match self {
            ConnectionConfig::Primary => None,
            ConnectionConfig::Single { name, db } => (name == shard).then_some(db),
            ConnectionConfig::Sharded(map) => map.get(shard),
        }
    }

    pub fn all_dbs(&self) -> Vec<Option<&DbConfig>> {
        match self {
            ConnectionConfig::Primary => vec![None],
            ConnectionConfig::Single { db, .. } => vec![Some(db)],
            ConnectionConfig::Sharded(map) => map.values().map(Some).collect(),
        }
    }
}

/// Configuration for [`crate::SolidCacheStore`] (`SolidCache::Configuration` + store options).
#[derive(Clone)]
pub struct SolidCacheConfig {
    /// Base `ActiveSupport::Cache::Store` options (`namespace`, `compress`, `expires_in`, etc.).
    pub store_options: StoreOptions,
    /// Database connection topology (`Primary`, `Single`, or `Sharded`).
    pub connections: ConnectionConfig,
    /// Optional subset of shard names to use (matching `shards:` store option).
    pub shards: Option<Vec<String>>,
    /// Number of samples for `max_size` estimation (default `10_000`).
    pub size_estimate_samples: usize,
    /// Encrypt stored `solid_cache_entries.value` blobs with AES-256-GCM (default `false`).
    pub encrypt: bool,
    /// Optional explicit 32-byte encryption key (falls back to `secret_key_base`).
    pub encryption_key: Option<[u8; 32]>,
    /// Batch size for deleting expired entries (default `100`).
    pub expiry_batch_size: usize,
    /// Background expiry strategy: `Thread` (default) or `Job`.
    pub expiry_method: ExpiryMethod,
    /// Queue name when `expiry_method == ExpiryMethod::Job` (default `"default"`).
    pub expiry_queue: String,
    /// Maximum age of entries in the cache (default `Some(2 weeks)`).
    pub max_age: Option<Duration>,
    /// Maximum number of entries in the cache (default `None`).
    pub max_entries: Option<i64>,
    /// Maximum estimated byte size of the cache (default `None`).
    pub max_size: Option<i64>,
    /// How `clear` empties the table (`Truncate` in dev/prod, `Delete` in test).
    pub clear_with: ClearWith,
    /// Maximum normalized key size in bytes (default `1024`).
    pub max_key_bytesize: usize,
    /// Whether to instrument DB queries (default `true`).
    pub active_record_instrumentation: bool,
    /// Handler called when a transient DB error is caught by `Failsafe`.
    pub error_handler: Option<ErrorHandler>,
}

impl fmt::Debug for SolidCacheConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SolidCacheConfig")
            .field("store_options", &self.store_options)
            .field("connections", &self.connections)
            .field("shards", &self.shards)
            .field("size_estimate_samples", &self.size_estimate_samples)
            .field("encrypt", &self.encrypt)
            .field("expiry_batch_size", &self.expiry_batch_size)
            .field("expiry_method", &self.expiry_method)
            .field("expiry_queue", &self.expiry_queue)
            .field("max_age", &self.max_age)
            .field("max_entries", &self.max_entries)
            .field("max_size", &self.max_size)
            .field("clear_with", &self.clear_with)
            .field("max_key_bytesize", &self.max_key_bytesize)
            .field("active_record_instrumentation", &self.active_record_instrumentation)
            .finish_non_exhaustive()
    }
}

impl Default for SolidCacheConfig {
    fn default() -> Self {
        // Solid Cache enforces `max_key_bytesize` (1024) rather than base `Store::MAX_KEY_SIZE` (250).
        let store_options = StoreOptions { max_key_size: None, ..StoreOptions::default() };
        Self {
            store_options,
            connections: ConnectionConfig::Primary,
            shards: None,
            size_estimate_samples: DEFAULT_SIZE_ESTIMATE_SAMPLES,
            encrypt: false,
            encryption_key: None,
            expiry_batch_size: DEFAULT_EXPIRY_BATCH_SIZE,
            expiry_method: ExpiryMethod::Thread,
            expiry_queue: "default".to_string(),
            max_age: Some(DEFAULT_MAX_AGE),
            max_entries: None,
            max_size: None,
            clear_with: ClearWith::Truncate,
            max_key_bytesize: DEFAULT_MAX_KEY_BYTESIZE,
            active_record_instrumentation: true,
            error_handler: Some(default_error_handler()),
        }
    }
}

impl SolidCacheConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn namespace(&mut self, ns: impl Into<String>) -> &mut Self {
        self.store_options = self.store_options.clone().namespace(ns.into());
        self
    }

    pub fn database(&mut self, db: DbConfig) -> &mut Self {
        self.connections = ConnectionConfig::Single { name: "cache".into(), db };
        self
    }

    pub fn named_database(&mut self, name: impl Into<String>, db: DbConfig) -> &mut Self {
        self.connections = ConnectionConfig::Single { name: name.into(), db };
        self
    }

    pub fn databases(&mut self, shards: impl IntoIterator<Item = (impl Into<String>, DbConfig)>) -> &mut Self {
        let map: BTreeMap<String, DbConfig> = shards.into_iter().map(|(k, v)| (k.into(), v)).collect();
        self.connections = if map.is_empty() {
            ConnectionConfig::Primary
        } else if map.len() == 1 {
            let (name, db) = map.into_iter().next().expect("1 item");
            ConnectionConfig::Single { name, db }
        } else {
            ConnectionConfig::Sharded(map)
        };
        self
    }

    pub fn shards(&mut self, shards: Vec<String>) -> &mut Self {
        self.shards = Some(shards);
        self
    }

    pub fn size_estimate_samples(&mut self, samples: usize) -> &mut Self {
        self.size_estimate_samples = samples.max(1);
        self
    }

    pub fn encrypt(&mut self, enabled: bool) -> &mut Self {
        self.encrypt = enabled;
        self
    }

    pub fn encryption_key(&mut self, key: [u8; 32]) -> &mut Self {
        self.encrypt = true;
        self.encryption_key = Some(key);
        self
    }

    pub fn expiry_batch_size(&mut self, batch_size: usize) -> &mut Self {
        self.expiry_batch_size = batch_size.max(1);
        self
    }

    pub fn expiry_method(&mut self, method: ExpiryMethod) -> &mut Self {
        self.expiry_method = method;
        self
    }

    pub fn expiry_queue(&mut self, queue: impl Into<String>) -> &mut Self {
        self.expiry_queue = queue.into();
        self
    }

    pub fn max_age(&mut self, max_age: Option<Duration>) -> &mut Self {
        self.max_age = max_age;
        self
    }

    pub fn max_entries(&mut self, max_entries: Option<i64>) -> &mut Self {
        self.max_entries = max_entries;
        self
    }

    pub fn max_size(&mut self, max_size: Option<i64>) -> &mut Self {
        self.max_size = max_size;
        self
    }

    pub fn clear_with(&mut self, clear_with: ClearWith) -> &mut Self {
        self.clear_with = clear_with;
        self
    }

    pub fn max_key_bytesize(&mut self, max_bytes: usize) -> &mut Self {
        self.max_key_bytesize = max_bytes;
        self
    }

    pub fn active_record_instrumentation(&mut self, enabled: bool) -> &mut Self {
        self.active_record_instrumentation = enabled;
        self
    }

    pub fn error_handler(&mut self, handler: Option<ErrorHandler>) -> &mut Self {
        self.error_handler = handler;
        self
    }

    pub fn compress(&mut self, enabled: bool) -> &mut Self {
        self.store_options.compress = enabled;
        self
    }

    pub fn compress_threshold(&mut self, threshold: usize) -> &mut Self {
        self.store_options.compress_threshold = threshold;
        self
    }

    pub fn expires_in(&mut self, ttl: Duration) -> &mut Self {
        self.store_options.expires_in = Some(ttl);
        self
    }

    pub fn is_encrypted(&self) -> bool {
        self.encrypt || self.encryption_key.is_some()
    }

    pub(crate) fn normalized(mut self) -> Self {
        if self.expiry_batch_size < 1 {
            self.expiry_batch_size = 1;
        }
        if self.size_estimate_samples < 1 {
            self.size_estimate_samples = 1;
        }
        self
    }
}

/// Parsed environment section from `config/cache.yml` or `config/solid_cache.yml`.
#[derive(Clone, Debug)]
pub struct CacheEnvConfig {
    /// Store adapter name: `"solid_cache"` (default), `"redis"`, `"memcache"`,
    /// `"memory_store"`, `"null_store"`, or `"file_store"`.
    pub adapter: String,
    /// Path when `adapter == "file_store"`.
    pub file_path: Option<String>,
    /// Maximum size in bytes when `adapter == "memory_store"` (`size:`).
    pub memory_size: Option<usize>,
    /// Maximum prune duration when `adapter == "memory_store"` (`max_prune_time:`).
    pub max_prune_time: Option<Duration>,
    pub solid_cache: SolidCacheConfig,
    pub redis: RedisCacheConfig,
    pub memcache: MemCacheConfig,
}

impl CacheEnvConfig {
    /// Looks up `SOLID_CACHE_CONFIG`, then `config/cache.yml`, then `config/solid_cache.yml`
    /// (exact same search order as `SolidCache::Engine`).
    pub fn load_file_with_base(root: &Path, env: &str, base: SolidCacheConfig) -> Result<Option<Self>> {
        let candidate = if let Ok(explicit) = std::env::var("SOLID_CACHE_CONFIG")
            && !explicit.is_empty()
        {
            let p = Path::new(&explicit);
            let resolved = if p.is_absolute() { p.to_path_buf() } else { root.join(p) };
            resolved.exists().then_some(resolved)
        } else {
            ["config/cache.yml", "config/solid_cache.yml"].iter().map(|rel| root.join(rel)).find(|p| p.exists())
        };

        let Some(path) = candidate else {
            return Ok(None);
        };
        let source = std::fs::read_to_string(&path)?;
        Self::from_yaml_with_base(root, &source, env, base).map_err(|e| Error::Cache(CacheError::Configuration(format!("{}: {e}", path.display()))))
    }

    pub fn from_yaml(root: &Path, source: &str, env: &str) -> std::result::Result<Option<Self>, String> {
        Self::from_yaml_with_base(root, source, env, SolidCacheConfig::default())
    }

    pub fn from_yaml_with_base(root: &Path, source: &str, env: &str, base: SolidCacheConfig) -> std::result::Result<Option<Self>, String> {
        let mut doc: serde_yaml::Value = serde_yaml::from_str(source).map_err(|e| e.to_string())?;
        doc.apply_merge().map_err(|e| e.to_string())?;
        let Some(section) = doc.get(env) else {
            return Ok(None);
        };
        if section.is_null() {
            return Ok(None);
        }

        let adapter = section.get("adapter").or_else(|| section.get("store")).and_then(serde_yaml::Value::as_str).unwrap_or("solid_cache").to_string();
        let file_path = section.get("path").and_then(serde_yaml::Value::as_str).map(str::to_string);
        let memory_size = section.get("size").and_then(parse_yaml_bytes).map(|n| n as usize);
        let max_prune_time = section.get("max_prune_time").and_then(parse_yaml_duration);

        let mut cfg = base;
        if env == "test" {
            cfg.clear_with = ClearWith::Delete;
        }

        let is_solid = matches!(adapter.as_str(), "solid_cache" | "solid_cache_store");
        if is_solid {
            // Enforce mutual exclusivity of `database`, `databases`, and `connects_to`
            // (matching `SolidCache::Configuration#set_connects_to`).
            let has_database = section.get("database").is_some_and(|v| !v.is_null());
            let has_databases = section.get("databases").is_some_and(|v| !v.is_null());
            let has_connects_to = section.get("connects_to").is_some_and(|v| !v.is_null());
            let conn_specs = usize::from(has_database) + usize::from(has_databases) + usize::from(has_connects_to);
            if conn_specs > 1 {
                return Err("You can only specify one of :database, :databases, or :connects_to".into());
            }

            if has_database && let Some(db_val) = section.get("database").and_then(serde_yaml::Value::as_str) {
                let db_cfg = resolve_db_reference(root, env, db_val)?;
                cfg.connections = ConnectionConfig::Single { name: db_val.to_string(), db: db_cfg };
            } else if has_databases && let Some(dbs_val) = section.get("databases") {
                let db_names: Vec<&str> = if let Some(s) = dbs_val.as_str() {
                    vec![s]
                } else if let Some(seq) = dbs_val.as_sequence() {
                    seq.iter().filter_map(serde_yaml::Value::as_str).collect()
                } else {
                    Vec::new()
                };
                let mut shards = BTreeMap::new();
                for name in db_names {
                    let db_cfg = resolve_db_reference(root, env, name)?;
                    shards.insert(name.to_string(), db_cfg);
                }
                cfg.connections = if shards.is_empty() {
                    ConnectionConfig::Primary
                } else if shards.len() == 1 {
                    let (name, db) = shards.into_iter().next().expect("1 shard");
                    ConnectionConfig::Single { name, db }
                } else {
                    ConnectionConfig::Sharded(shards)
                };
            } else if has_connects_to && let Some(ct) = section.get("connects_to") {
                cfg.connections = parse_connects_to(root, env, ct)?;
            }
        }

        if let Some(v) = section.get("size_estimate_samples").and_then(yaml_as_usize) {
            cfg.size_estimate_samples(v);
        }
        if let Some(v) = section.get("encrypt").and_then(serde_yaml::Value::as_bool) {
            cfg.encrypt = v;
        }

        // Apply `store_options` (and also accept top-level store options for convenience).
        apply_store_options(&mut cfg, section)?;
        if let Some(so) = section.get("store_options")
            && !so.is_null()
        {
            apply_store_options(&mut cfg, so)?;
        }

        let mut base_store_opts = cfg.store_options.clone();
        if !is_solid && base_store_opts.max_key_size.is_none() {
            base_store_opts.max_key_size = Some(nails::cache::MAX_KEY_SIZE);
        }

        let redis = parse_redis_config(section, base_store_opts.clone());
        let memcache = parse_memcache_config(section, base_store_opts);

        Ok(Some(Self { adapter, file_path, memory_size, max_prune_time, solid_cache: cfg.normalized(), redis, memcache }))
    }
}

fn apply_store_options(cfg: &mut SolidCacheConfig, mapping: &serde_yaml::Value) -> std::result::Result<(), String> {
    if let Some(v) = mapping.get("namespace").and_then(serde_yaml::Value::as_str)
        && !v.is_empty()
    {
        cfg.store_options = cfg.store_options.clone().namespace(v.to_string());
    }
    if let Some(v) = mapping.get("compress").and_then(serde_yaml::Value::as_bool) {
        cfg.store_options.compress = v;
    }
    if let Some(v) = mapping.get("compress_threshold")
        && let Some(bytes) = parse_yaml_bytes(v)
    {
        cfg.store_options.compress_threshold = bytes as usize;
    }
    if let Some(v) = mapping.get("expires_in").or_else(|| mapping.get("expire_in")).or_else(|| mapping.get("expired_in"))
        && let Some(d) = parse_yaml_duration(v)
    {
        cfg.store_options.expires_in = Some(d);
    }
    if let Some(v) = mapping.get("race_condition_ttl")
        && let Some(d) = parse_yaml_duration(v)
    {
        cfg.store_options.race_condition_ttl = Some(d);
    }
    if let Some(v) = mapping.get("skip_nil").and_then(serde_yaml::Value::as_bool) {
        cfg.store_options.skip_nil = v;
    } else if let Some(v) = mapping.get("cache_nils").and_then(serde_yaml::Value::as_bool) {
        cfg.store_options.skip_nil = !v;
    }
    if let Some(v) = mapping.get("max_age") {
        if v.is_null() {
            cfg.max_age = None;
        } else if let Some(d) = parse_yaml_duration(v) {
            cfg.max_age = Some(d);
        }
    }
    if let Some(v) = mapping.get("max_entries") {
        if v.is_null() {
            cfg.max_entries = None;
        } else if let Some(n) = yaml_as_i64(v) {
            cfg.max_entries = Some(n);
        }
    }
    if let Some(v) = mapping.get("max_size") {
        if v.is_null() {
            cfg.max_size = None;
        } else if let Some(bytes) = parse_yaml_bytes(v) {
            cfg.max_size = Some(bytes);
        }
    }
    if let Some(v) = mapping.get("expiry_batch_size").and_then(yaml_as_usize) {
        cfg.expiry_batch_size(v);
    }
    if let Some(v) = mapping.get("expiry_method").and_then(serde_yaml::Value::as_str) {
        cfg.expiry_method = match v {
            "thread" => ExpiryMethod::Thread,
            "job" => ExpiryMethod::Job,
            other => return Err(format!("Expiry method must be one of `thread` or `job` (got {other:?})")),
        };
    }
    if let Some(v) = mapping.get("expiry_queue").and_then(serde_yaml::Value::as_str) {
        cfg.expiry_queue = v.to_string();
    }
    if let Some(v) = mapping.get("clear_with").and_then(serde_yaml::Value::as_str) {
        cfg.clear_with = match v {
            "truncate" => ClearWith::Truncate,
            "delete" => ClearWith::Delete,
            other => return Err(format!("`clear_with` must be either `truncate` or `delete` (got {other:?})")),
        };
    }
    if let Some(v) = mapping.get("max_key_bytesize").and_then(yaml_as_usize) {
        cfg.max_key_bytesize = v;
    }
    if let Some(v) = mapping.get("active_record_instrumentation").and_then(serde_yaml::Value::as_bool) {
        cfg.active_record_instrumentation = v;
    }
    if let Some(v) = mapping.get("shards") {
        if v.is_null() {
            cfg.shards = None;
        } else if let Some(seq) = v.as_sequence() {
            cfg.shards = Some(seq.iter().filter_map(|i| i.as_str().map(str::to_string)).collect());
        } else {
            return Err("`shards` should be an array or null".into());
        }
    } else if let Some(cluster) = mapping.get("cluster")
        && let Some(seq) = cluster.get("shards").and_then(serde_yaml::Value::as_sequence)
    {
        cfg.shards = Some(seq.iter().filter_map(|i| i.as_str().map(str::to_string)).collect());
    } else if let Some(clusters) = mapping.get("clusters").and_then(serde_yaml::Value::as_sequence) {
        if clusters.len() > 1 {
            return Err("Multiple clusters are no longer supported".into());
        }
        if let Some(first) = clusters.first()
            && let Some(seq) = first.get("shards").and_then(serde_yaml::Value::as_sequence)
        {
            cfg.shards = Some(seq.iter().filter_map(|i| i.as_str().map(str::to_string)).collect());
        }
    }
    Ok(())
}

fn parse_redis_config(section: &serde_yaml::Value, store_options: StoreOptions) -> RedisCacheConfig {
    let mut cfg = RedisCacheConfig { store_options, ..RedisCacheConfig::default() };

    if let Some(urls) = section.get("urls").or_else(|| section.get("url")) {
        if let Some(s) = urls.as_str()
            && !s.is_empty()
        {
            cfg.urls = vec![s.to_string()];
        } else if let Some(seq) = urls.as_sequence() {
            cfg.urls = seq.iter().filter_map(|v| v.as_str().filter(|s| !s.is_empty()).map(str::to_string)).collect();
        }
    } else {
        let host = section.get("host").and_then(serde_yaml::Value::as_str);
        let port = section.get("port").and_then(yaml_as_usize);
        let db = section.get("db").and_then(yaml_as_usize);
        let username = section.get("username").and_then(serde_yaml::Value::as_str);
        let password = section.get("password").and_then(serde_yaml::Value::as_str);
        let ssl = section.get("ssl").and_then(serde_yaml::Value::as_bool).unwrap_or(false);
        if host.is_some() || port.is_some() || db.is_some() || username.is_some() || password.is_some() || ssl {
            let scheme = if ssl { "rediss" } else { "redis" };
            let h = host.unwrap_or("127.0.0.1");
            let p = port.unwrap_or(6379) as u16;
            let d = db.unwrap_or(0);
            if let Ok(mut parsed) = url::Url::parse(&format!("{scheme}://{h}:{p}/{d}")) {
                if let Some(u) = username {
                    let _ = parsed.set_username(u);
                }
                if let Some(pw) = password {
                    let _ = parsed.set_password(Some(pw));
                }
                cfg.urls = vec![parsed.into()];
            }
        }
    }

    if let Some(sentinels) = section.get("sentinels").and_then(serde_yaml::Value::as_sequence) {
        cfg.sentinels = sentinels.iter().filter_map(parse_sentinel_entry).collect();
    }
    cfg.sentinel_service_name =
        section.get("sentinel_service_name").or_else(|| section.get("name")).and_then(serde_yaml::Value::as_str).filter(|s| !s.is_empty()).map(str::to_string);

    if let Some(pool) = section.get("pool") {
        if let Some(sz) = pool.get("size").and_then(yaml_as_usize) {
            cfg.pool_size(sz);
        }
        if let Some(t) = pool.get("timeout").and_then(parse_yaml_duration) {
            cfg.pool_timeout(t);
        }
    }
    if let Some(sz) = section.get("pool_size").and_then(yaml_as_usize) {
        cfg.pool_size(sz);
    }
    if let Some(t) = section.get("pool_timeout").and_then(parse_yaml_duration) {
        cfg.pool_timeout(t);
    }
    if let Some(t) = section.get("connect_timeout").and_then(parse_yaml_duration) {
        cfg.connect_timeout(t);
    }
    if let Some(t) = section.get("read_timeout").and_then(parse_yaml_duration) {
        cfg.read_timeout(t);
    }
    if let Some(t) = section.get("write_timeout").and_then(parse_yaml_duration) {
        cfg.write_timeout(t);
    }
    cfg
}

fn parse_sentinel_entry(v: &serde_yaml::Value) -> Option<String> {
    if let Some(s) = v.as_str() {
        return Some(if s.contains("://") { s.to_string() } else { format!("redis://{s}") });
    }
    let host = v.get("host").and_then(serde_yaml::Value::as_str)?;
    let port = v.get("port").and_then(yaml_as_usize).unwrap_or(26379) as u16;
    let mut parsed = url::Url::parse(&format!("redis://{host}:{port}")).ok()?;
    if let Some(pw) = v.get("password").and_then(serde_yaml::Value::as_str) {
        let _ = parsed.set_password(Some(pw));
    }
    Some(parsed.into())
}

fn parse_memcache_config(section: &serde_yaml::Value, store_options: StoreOptions) -> MemCacheConfig {
    let mut cfg = MemCacheConfig { store_options, ..MemCacheConfig::default() };

    if let Some(servers) = section.get("servers").or_else(|| section.get("addresses")).or_else(|| section.get("url")) {
        if let Some(s) = servers.as_str()
            && !s.is_empty()
        {
            cfg.servers = s.split(',').map(|p| p.trim().to_string()).filter(|p| !p.is_empty()).collect();
        } else if let Some(seq) = servers.as_sequence() {
            cfg.servers = seq.iter().filter_map(|v| v.as_str().filter(|s| !s.is_empty()).map(str::to_string)).collect();
        }
    }
    if let Some(u) = section.get("username").and_then(serde_yaml::Value::as_str) {
        cfg.username = Some(u.to_string());
    }
    if let Some(p) = section.get("password").and_then(serde_yaml::Value::as_str) {
        cfg.password = Some(p.to_string());
    }
    if let Some(pool) = section.get("pool") {
        if let Some(sz) = pool.get("size").and_then(yaml_as_usize) {
            cfg.pool_size(sz);
        }
        if let Some(t) = pool.get("timeout").and_then(parse_yaml_duration) {
            cfg.pool_timeout(t);
        }
    }
    if let Some(sz) = section.get("pool_size").and_then(yaml_as_usize) {
        cfg.pool_size(sz);
    }
    if let Some(t) = section.get("pool_timeout").and_then(parse_yaml_duration) {
        cfg.pool_timeout(t);
    }
    if let Some(t) = section.get("connect_timeout").and_then(parse_yaml_duration) {
        cfg.connect_timeout(t);
    }
    if let Some(t) = section.get("read_timeout").and_then(parse_yaml_duration) {
        cfg.read_timeout(t);
    }
    if let Some(t) = section.get("write_timeout").and_then(parse_yaml_duration) {
        cfg.write_timeout(t);
    }
    if let Some(t) = section.get("down_retry_delay").and_then(parse_yaml_duration) {
        cfg.down_retry_delay(t);
    }
    cfg
}

fn parse_connects_to(root: &Path, env: &str, ct: &serde_yaml::Value) -> std::result::Result<ConnectionConfig, String> {
    if let Some(shards_map) = ct.get("shards").and_then(serde_yaml::Value::as_mapping) {
        let mut shards = BTreeMap::new();
        for (k, v) in shards_map {
            let Some(shard_name) = k.as_str() else { continue };
            let db_name = v.get("writing").or_else(|| v.get("reading")).and_then(serde_yaml::Value::as_str).unwrap_or(shard_name);
            let db_cfg = resolve_db_reference(root, env, db_name)?;
            shards.insert(shard_name.to_string(), db_cfg);
        }
        return Ok(if shards.is_empty() {
            ConnectionConfig::Primary
        } else if shards.len() == 1 {
            let (name, db) = shards.into_iter().next().expect("1 shard");
            ConnectionConfig::Single { name, db }
        } else {
            ConnectionConfig::Sharded(shards)
        });
    }
    if let Some(db) = ct.get("database") {
        let db_name = if let Some(s) = db.as_str() { Some(s) } else { db.get("writing").or_else(|| db.get("reading")).and_then(serde_yaml::Value::as_str) };
        if let Some(name) = db_name {
            let db_cfg = resolve_db_reference(root, env, name)?;
            return Ok(ConnectionConfig::Single { name: name.to_string(), db: db_cfg });
        }
    }
    Ok(ConnectionConfig::Primary)
}

/// Resolves a database name (e.g. `cache`, `cache_shard1`) from `config/database.yml`,
/// or treats a URL / `.sqlite3` path / `:memory:` directly as a `DbConfig`.
fn resolve_db_reference(root: &Path, env: &str, name: &str) -> std::result::Result<DbConfig, String> {
    if name.starts_with("postgres://") || name.starts_with("postgresql://") || name.starts_with("sqlite3:") || name.starts_with("sqlite:") {
        return DbConfig::from_url(root, name).map_err(|e| e.to_string());
    }
    if name == ":memory:" {
        return Ok(DbConfig::Sqlite(":memory:".into()));
    }
    if let Some(cfg) = load_named_database(root, env, name)? {
        return Ok(cfg);
    }
    if name.contains('/') || name.ends_with(".sqlite3") || name.ends_with(".db") {
        return Ok(DbConfig::Sqlite(root.join(name)));
    }
    // Fall back to primary database if no named section exists in database.yml.
    DbConfig::load_file(root, env).map_err(|e| e.to_string())
}

fn load_named_database(root: &Path, env: &str, name: &str) -> std::result::Result<Option<DbConfig>, String> {
    let file = root.join("config/database.yml");
    if !file.exists() {
        return Ok(None);
    }
    let source = std::fs::read_to_string(&file).map_err(|e| e.to_string())?;
    let mut doc: serde_yaml::Value = serde_yaml::from_str(&source).map_err(|e| e.to_string())?;
    doc.apply_merge().map_err(|e| e.to_string())?;
    let Some(section) = doc.get(env).and_then(|e| e.get(name)) else {
        return Ok(None);
    };
    let mut wrapper = serde_yaml::Mapping::new();
    wrapper.insert(serde_yaml::Value::String(env.to_string()), section.clone());
    let serialized = serde_yaml::to_string(&serde_yaml::Value::Mapping(wrapper)).map_err(|e| e.to_string())?;
    DbConfig::from_yaml(root, &serialized, env).map(Some)
}

fn yaml_as_usize(v: &serde_yaml::Value) -> Option<usize> {
    match v {
        serde_yaml::Value::Number(n) => n.as_u64().and_then(|x| usize::try_from(x).ok()),
        serde_yaml::Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

fn yaml_as_i64(v: &serde_yaml::Value) -> Option<i64> {
    match v {
        serde_yaml::Value::Number(n) => n.as_i64(),
        serde_yaml::Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

fn parse_yaml_duration(v: &serde_yaml::Value) -> Option<Duration> {
    match v {
        serde_yaml::Value::Number(n) => {
            let secs = n.as_f64()?;
            if secs.is_sign_negative() || !secs.is_finite() { None } else { Some(Duration::from_secs_f64(secs)) }
        }
        serde_yaml::Value::String(s) => parse_duration(s),
        _ => None,
    }
}

/// Parses a Rails-style duration string (`"2.weeks"`, `"60.days"`, `"1.hour"`, `"3600"`).
pub fn parse_duration(raw: &str) -> Option<Duration> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(secs) = trimmed.parse::<f64>() {
        return (secs >= 0.0 && secs.is_finite()).then(|| Duration::from_secs_f64(secs));
    }
    let (amount_str, unit) = trimmed.rsplit_once('.')?;
    let amount: f64 = amount_str.trim().parse().ok()?;
    if amount < 0.0 || !amount.is_finite() {
        return None;
    }
    let multiplier = match unit.trim().to_ascii_lowercase().as_str() {
        "millisecond" | "milliseconds" | "ms" => 0.001,
        "second" | "seconds" | "sec" | "secs" => 1.0,
        "minute" | "minutes" | "min" | "mins" => 60.0,
        "hour" | "hours" => 3_600.0,
        "day" | "days" => 86_400.0,
        "week" | "weeks" => 604_800.0,
        _ => return None,
    };
    Some(Duration::from_secs_f64(amount * multiplier))
}

fn parse_yaml_bytes(v: &serde_yaml::Value) -> Option<i64> {
    match v {
        serde_yaml::Value::Number(n) => n.as_i64(),
        serde_yaml::Value::String(s) => parse_bytes(s),
        _ => None,
    }
}

/// Parses Rails-style byte sizes (`"256.megabytes"`, `"1.gigabyte"`, `"1024"`, `"64.kilobytes"`).
pub fn parse_bytes(raw: &str) -> Option<i64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(n) = trimmed.parse::<i64>() {
        return (n >= 0).then_some(n);
    }
    let (amount_str, unit) = trimmed.rsplit_once('.')?;
    let amount: f64 = amount_str.trim().parse().ok()?;
    if amount < 0.0 || !amount.is_finite() {
        return None;
    }
    let multiplier: f64 = match unit.trim().to_ascii_lowercase().as_str() {
        "byte" | "bytes" | "b" => 1.0,
        "kilobyte" | "kilobytes" | "kb" => 1_024.0,
        "megabyte" | "megabytes" | "mb" => 1_024.0 * 1_024.0,
        "gigabyte" | "gigabytes" | "gb" => 1_024.0 * 1_024.0 * 1_024.0,
        "terabyte" | "terabytes" | "tb" => 1_024.0 * 1_024.0 * 1_024.0 * 1_024.0,
        _ => return None,
    };
    Some((amount * multiplier).round() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_durations_and_byte_sizes() {
        assert_eq!(parse_duration("2.weeks"), Some(Duration::from_hours(336)));
        assert_eq!(parse_duration("60.days"), Some(Duration::from_hours(1440)));
        assert_eq!(parse_duration("3600"), Some(Duration::from_secs(3600)));

        assert_eq!(parse_bytes("256.megabytes"), Some(256 * 1024 * 1024));
        assert_eq!(parse_bytes("2.gigabytes"), Some(2 * 1024 * 1024 * 1024));
        assert_eq!(parse_bytes("1.kilobyte"), Some(1024));
        assert_eq!(parse_bytes("4096"), Some(4096));
    }

    #[test]
    fn rejects_conflicting_database_options_in_yaml() {
        let yaml = "
production:
  database: cache1
  databases: [cache1, cache2]
";
        let err = CacheEnvConfig::from_yaml(Path::new("/tmp"), yaml, "production").unwrap_err();
        assert!(err.contains("only specify one of"));
    }

    #[test]
    fn parses_solid_cache_yaml_with_anchors_and_store_options() {
        let yaml = "
default: &default
  size_estimate_samples: 5000
  encrypt: true
  store_options:
    max_age: 60.days
    max_size: 256.megabytes
    expiry_batch_size: 200
    expiry_method: job
    expiry_queue: cache_expiry
    namespace: myapp

development:
  <<: *default

test:
  adapter: memory_store

production:
  <<: *default
";
        let dev = CacheEnvConfig::from_yaml(Path::new("/tmp"), yaml, "development").unwrap().unwrap();
        assert_eq!(dev.adapter, "solid_cache");
        assert_eq!(dev.solid_cache.size_estimate_samples, 5000);
        assert!(dev.solid_cache.encrypt);
        assert_eq!(dev.solid_cache.max_age, Some(Duration::from_hours(1440)));
        assert_eq!(dev.solid_cache.max_size, Some(256 * 1024 * 1024));
        assert_eq!(dev.solid_cache.expiry_batch_size, 200);
        assert_eq!(dev.solid_cache.expiry_method, ExpiryMethod::Job);
        assert_eq!(dev.solid_cache.expiry_queue, "cache_expiry");
        assert_eq!(dev.solid_cache.store_options.namespace.as_ref().and_then(nails::cache::Namespace::resolve).as_deref(), Some("myapp"));

        let test_cfg = CacheEnvConfig::from_yaml(Path::new("/tmp"), yaml, "test").unwrap().unwrap();
        assert_eq!(test_cfg.adapter, "memory_store");
    }
}
