//! Solid Cache configuration (`SolidCache::Configuration`) and `config/cache.yml`
//! / `config/solid_cache.yml` loader.

use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;
use std::time::Duration;

use nails::cache::{CacheError, StoreOptions};
use nails::db::Config as DbConfig;
use nails::error::{Error, Result};
use serde::Deserialize;

use crate::mem_cache_store::MemCacheConfig;
use crate::pool::{ErrorHandler, default_error_handler};
use crate::redis_cache_store::RedisCacheConfig;

pub const DEFAULT_EXPIRY_BATCH_SIZE: usize = 100;
/// Default maximum entry age (`2.weeks` = 336 hours).
pub const DEFAULT_MAX_AGE: Duration = Duration::from_hours(336);
pub const DEFAULT_MAX_KEY_BYTESIZE: usize = 1024;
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
    #[default]
    Primary,
    Single {
        name: String,
        db: DbConfig,
    },
    Sharded(BTreeMap<String, DbConfig>),
}

impl ConnectionConfig {
    pub fn from_shards(shards: BTreeMap<String, DbConfig>) -> Self {
        match shards.len() {
            0 => ConnectionConfig::Primary,
            1 => {
                let (name, db) = shards.into_iter().next().expect("1 shard");
                ConnectionConfig::Single { name, db }
            }
            _ => ConnectionConfig::Sharded(shards),
        }
    }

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

/// Configuration for [`crate::SolidCacheStore`].
#[derive(Clone)]
pub struct SolidCacheConfig {
    pub store_options: StoreOptions,
    pub connections: ConnectionConfig,
    pub shards: Option<Vec<String>>,
    pub size_estimate_samples: usize,
    pub encrypt: bool,
    pub encryption_key: Option<[u8; 32]>,
    pub expiry_batch_size: usize,
    pub expiry_method: ExpiryMethod,
    pub expiry_queue: String,
    pub max_age: Option<Duration>,
    pub max_entries: Option<i64>,
    pub max_size: Option<i64>,
    pub clear_with: ClearWith,
    pub max_key_bytesize: usize,
    pub active_record_instrumentation: bool,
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
        self.connections = ConnectionConfig::from_shards(shards.into_iter().map(|(k, v)| (k.into(), v)).collect());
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
        self.expiry_batch_size = self.expiry_batch_size.max(1);
        self.size_estimate_samples = self.size_estimate_samples.max(1);
        self
    }
}

/// Parsed environment section from `config/cache.yml` or `config/solid_cache.yml`.
#[derive(Clone, Debug)]
pub struct CacheEnvConfig {
    pub adapter: String,
    pub dev_cache: bool,
    pub file_path: Option<String>,
    pub memory_size: Option<usize>,
    pub max_prune_time: Option<Duration>,
    pub solid_cache: SolidCacheConfig,
    pub redis: RedisCacheConfig,
    pub memcache: MemCacheConfig,
}

// ---------------------------------------------------------------------------
// Serde YAML schema (`config/cache.yml` / `config/solid_cache.yml`)
// ---------------------------------------------------------------------------

#[derive(Deserialize, Default)]
#[serde(default)]
struct RawCacheEnv {
    #[serde(alias = "store")]
    adapter: Option<String>,
    dev_cache: Option<bool>,
    path: Option<String>,
    size: Option<ScalarVal>,
    max_prune_time: Option<ScalarVal>,
    database: Option<String>,
    databases: Option<OneOrMany>,
    connects_to: Option<RawConnectsTo>,
    size_estimate_samples: Option<ScalarVal>,
    encrypt: Option<bool>,
    #[serde(flatten)]
    top_store: RawStoreOptions,
    store_options: Option<RawStoreOptions>,
    // Network store fields (Redis / Memcached)
    #[serde(alias = "url", alias = "nodes")]
    urls: Option<OneOrMany>,
    #[serde(alias = "addresses")]
    servers: Option<OneOrMany>,
    host: Option<String>,
    port: Option<ScalarVal>,
    db: Option<ScalarVal>,
    username: Option<String>,
    password: Option<String>,
    ssl: Option<bool>,
    sentinels: Option<Vec<RawSentinel>>,
    #[serde(alias = "name")]
    sentinel_service_name: Option<String>,
    down_retry_delay: Option<ScalarVal>,
    #[serde(flatten)]
    pool: RawPoolOptions,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct RawStoreOptions {
    namespace: Option<String>,
    compress: Option<bool>,
    compress_threshold: Option<ScalarVal>,
    #[serde(alias = "expire_in", alias = "expired_in")]
    expires_in: Option<ScalarVal>,
    race_condition_ttl: Option<ScalarVal>,
    skip_nil: Option<bool>,
    cache_nils: Option<bool>,
    max_age: Nullable<ScalarVal>,
    max_entries: Nullable<ScalarVal>,
    max_size: Nullable<ScalarVal>,
    expiry_batch_size: Option<ScalarVal>,
    expiry_method: Option<String>,
    expiry_queue: Option<String>,
    clear_with: Option<String>,
    max_key_bytesize: Option<ScalarVal>,
    active_record_instrumentation: Option<bool>,
    shards: Nullable<Vec<String>>,
    cluster: Option<RawClusterOrBool>,
    clusters: Option<Vec<RawCluster>>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum RawClusterOrBool {
    Bool(bool),
    Shards(RawCluster),
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct RawPoolOptions {
    pool: Option<RawPoolBlock>,
    pool_size: Option<ScalarVal>,
    pool_timeout: Option<ScalarVal>,
    connect_timeout: Option<ScalarVal>,
    read_timeout: Option<ScalarVal>,
    write_timeout: Option<ScalarVal>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct RawPoolBlock {
    size: Option<ScalarVal>,
    timeout: Option<ScalarVal>,
}

#[derive(Deserialize)]
struct RawCluster {
    shards: Option<Vec<String>>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum RawSentinel {
    Url(String),
    Map { host: String, port: Option<ScalarVal>, password: Option<String> },
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct RawConnectsTo {
    shards: Option<BTreeMap<String, RawRoleMap>>,
    database: Option<RawDbOrRoleMap>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct RawRoleMap {
    writing: Option<String>,
    reading: Option<String>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum RawDbOrRoleMap {
    Name(String),
    Roles(RawRoleMap),
}

#[derive(Deserialize)]
#[serde(untagged)]
enum OneOrMany {
    One(String),
    Many(Vec<String>),
}

impl OneOrMany {
    fn into_vec(self) -> Vec<String> {
        match self {
            OneOrMany::One(s) if !s.is_empty() => vec![s],
            OneOrMany::One(_) => Vec::new(),
            OneOrMany::Many(v) => v.into_iter().filter(|s| !s.is_empty()).collect(),
        }
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ScalarVal {
    Int(i64),
    Float(f64),
    Str(String),
}

impl ScalarVal {
    fn display_raw(&self) -> String {
        match self {
            ScalarVal::Int(n) => n.to_string(),
            ScalarVal::Float(f) => f.to_string(),
            ScalarVal::Str(s) => format!("{s:?}"),
        }
    }

    fn as_usize(&self) -> Option<usize> {
        match self {
            ScalarVal::Int(n) => usize::try_from(*n).ok(),
            ScalarVal::Float(_) => None,
            ScalarVal::Str(s) => s.trim().replace('_', "").parse().ok(),
        }
    }

    fn as_i64(&self) -> Option<i64> {
        match self {
            ScalarVal::Int(n) => Some(*n),
            ScalarVal::Float(_) => None,
            ScalarVal::Str(s) => s.trim().replace('_', "").parse().ok(),
        }
    }

    fn as_duration(&self) -> Option<Duration> {
        match self {
            ScalarVal::Int(n) => (*n >= 0).then(|| Duration::from_secs(*n as u64)),
            ScalarVal::Float(f) => (*f >= 0.0 && f.is_finite()).then(|| Duration::from_secs_f64(*f)),
            ScalarVal::Str(s) => parse_duration(s),
        }
    }

    fn as_bytes(&self) -> Option<i64> {
        match self {
            ScalarVal::Int(n) => (*n >= 0).then_some(*n),
            ScalarVal::Float(_) => None,
            ScalarVal::Str(s) => parse_bytes(s),
        }
    }

    fn require_usize(&self, field: &str) -> std::result::Result<usize, String> {
        self.as_usize().ok_or_else(|| format!("invalid `{field}` value {}", self.display_raw()))
    }

    fn require_u16(&self, field: &str) -> std::result::Result<u16, String> {
        self.as_usize().and_then(|n| u16::try_from(n).ok()).ok_or_else(|| format!("invalid `{field}` value {}", self.display_raw()))
    }

    fn require_non_negative_i64(&self, field: &str) -> std::result::Result<i64, String> {
        self.as_i64().filter(|&n| n >= 0).ok_or_else(|| format!("invalid `{field}` value {}", self.display_raw()))
    }

    fn require_duration(&self, field: &str) -> std::result::Result<Duration, String> {
        self.as_duration().ok_or_else(|| format!("invalid duration for `{field}`: {}", self.display_raw()))
    }

    fn require_bytes(&self, field: &str) -> std::result::Result<i64, String> {
        self.as_bytes().ok_or_else(|| format!("invalid byte size for `{field}`: {}", self.display_raw()))
    }
}

/// Distinguishes an omitted YAML field (`Unset`) from an explicit `null` (`Null`).
#[derive(Default)]
enum Nullable<T> {
    #[default]
    Unset,
    Null,
    Set(T),
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Nullable<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        Ok(match Option::<T>::deserialize(deserializer)? {
            Some(v) => Nullable::Set(v),
            None => Nullable::Null,
        })
    }
}

impl CacheEnvConfig {
    /// Looks up `SOLID_CACHE_CONFIG`, then `config/cache.yml`, then `config/solid_cache.yml`.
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

        let mut raw: RawCacheEnv = serde_yaml::from_value(section.clone()).map_err(|e| e.to_string())?;
        let adapter = raw.adapter.take().unwrap_or_else(|| "solid_cache".into());
        let is_solid = matches!(adapter.as_str(), "solid_cache" | "solid_cache_store");

        let mut cfg = base;
        if env == "test" {
            cfg.clear_with = ClearWith::Delete;
        }

        if is_solid {
            let specs = usize::from(raw.database.is_some()) + usize::from(raw.databases.is_some()) + usize::from(raw.connects_to.is_some());
            if specs > 1 {
                return Err("You can only specify one of :database, :databases, or :connects_to".into());
            }
            if let Some(name) = raw.database.take() {
                cfg.connections = ConnectionConfig::Single { db: resolve_db_reference(root, env, &name)?, name };
            } else if let Some(dbs) = raw.databases.take() {
                let mut shards = BTreeMap::new();
                for name in dbs.into_vec() {
                    shards.insert(name.clone(), resolve_db_reference(root, env, &name)?);
                }
                cfg.connections = ConnectionConfig::from_shards(shards);
            } else if let Some(ct) = raw.connects_to.take() {
                cfg.connections = resolve_connects_to(root, env, ct)?;
            }
        }

        if let Some(samples) = raw.size_estimate_samples.as_ref() {
            cfg.size_estimate_samples(samples.require_usize("size_estimate_samples")?);
        }
        if let Some(enc) = raw.encrypt {
            cfg.encrypt = enc;
        }

        let redis_cluster = matches!(raw.top_store.cluster, Some(RawClusterOrBool::Bool(true)))
            || matches!(raw.store_options.as_ref().and_then(|s| s.cluster.as_ref()), Some(RawClusterOrBool::Bool(true)));
        std::mem::take(&mut raw.top_store).apply_to(&mut cfg)?;
        if let Some(nested) = raw.store_options.take() {
            nested.apply_to(&mut cfg)?;
        }

        let mut net_store_opts = cfg.store_options.clone();
        if !is_solid && net_store_opts.max_key_size.is_none() {
            net_store_opts.max_key_size = Some(nails::cache::MAX_KEY_SIZE);
        }

        let pool_cfg = raw.pool.to_pool_config()?;
        let mut redis = build_redis_config(&raw, net_store_opts.clone(), &pool_cfg)?;
        if redis_cluster {
            redis.cluster = true;
        }
        let memcache = build_memcache_config(&raw, net_store_opts, &pool_cfg)?;

        let memory_size = match raw.size {
            Some(v) => Some(usize::try_from(v.require_bytes("size")?).map_err(|_| format!("invalid byte size for `size`: {}", v.display_raw()))?),
            None => None,
        };
        let max_prune_time = match raw.max_prune_time {
            Some(v) => Some(v.require_duration("max_prune_time")?),
            None => None,
        };

        Ok(Some(Self {
            adapter,
            dev_cache: raw.dev_cache.unwrap_or(false),
            file_path: raw.path,
            memory_size,
            max_prune_time,
            solid_cache: cfg.normalized(),
            redis,
            memcache,
        }))
    }
}

impl RawStoreOptions {
    fn apply_to(self, cfg: &mut SolidCacheConfig) -> std::result::Result<(), String> {
        if let Some(ns) = self.namespace.filter(|s| !s.is_empty()) {
            cfg.store_options = cfg.store_options.clone().namespace(ns);
        }
        if let Some(v) = self.compress {
            cfg.store_options.compress = v;
        }
        if let Some(v) = self.compress_threshold {
            let bytes = v.require_bytes("compress_threshold")?;
            cfg.store_options.compress_threshold =
                usize::try_from(bytes).map_err(|_| format!("invalid byte size for `compress_threshold`: {}", v.display_raw()))?;
        }
        if let Some(v) = self.expires_in {
            cfg.store_options.expires_in = Some(v.require_duration("expires_in")?);
        }
        if let Some(v) = self.race_condition_ttl {
            cfg.store_options.race_condition_ttl = Some(v.require_duration("race_condition_ttl")?);
        }
        if let Some(skip) = self.skip_nil {
            cfg.store_options.skip_nil = skip;
        } else if let Some(cache_nils) = self.cache_nils {
            cfg.store_options.skip_nil = !cache_nils;
        }
        match self.max_age {
            Nullable::Unset => {}
            Nullable::Null => cfg.max_age = None,
            Nullable::Set(s) => cfg.max_age = Some(s.require_duration("max_age")?),
        }
        match self.max_entries {
            Nullable::Unset => {}
            Nullable::Null => cfg.max_entries = None,
            Nullable::Set(s) => cfg.max_entries = Some(s.require_non_negative_i64("max_entries")?),
        }
        match self.max_size {
            Nullable::Unset => {}
            Nullable::Null => cfg.max_size = None,
            Nullable::Set(s) => cfg.max_size = Some(s.require_bytes("max_size")?),
        }
        if let Some(v) = self.expiry_batch_size {
            cfg.expiry_batch_size(v.require_usize("expiry_batch_size")?);
        }
        if let Some(method) = self.expiry_method {
            cfg.expiry_method = match method.as_str() {
                "thread" => ExpiryMethod::Thread,
                "job" => ExpiryMethod::Job,
                other => return Err(format!("Expiry method must be one of `thread` or `job` (got {other:?})")),
            };
        }
        if let Some(q) = self.expiry_queue {
            cfg.expiry_queue = q;
        }
        if let Some(clear) = self.clear_with {
            cfg.clear_with = match clear.as_str() {
                "truncate" => ClearWith::Truncate,
                "delete" => ClearWith::Delete,
                other => return Err(format!("`clear_with` must be either `truncate` or `delete` (got {other:?})")),
            };
        }
        if let Some(v) = self.max_key_bytesize {
            cfg.max_key_bytesize = v.require_usize("max_key_bytesize")?;
        }
        if let Some(inst) = self.active_record_instrumentation {
            cfg.active_record_instrumentation = inst;
        }
        match self.shards {
            Nullable::Null => cfg.shards = None,
            Nullable::Set(s) => cfg.shards = Some(s),
            Nullable::Unset => {
                if let Some(RawClusterOrBool::Shards(cluster)) = self.cluster {
                    if let Some(s) = cluster.shards {
                        cfg.shards = Some(s);
                    }
                } else if let Some(clusters) = self.clusters {
                    if clusters.len() > 1 {
                        return Err("Multiple clusters are no longer supported".into());
                    }
                    if let Some(first) = clusters.into_iter().next()
                        && let Some(s) = first.shards
                    {
                        cfg.shards = Some(s);
                    }
                }
            }
        }
        Ok(())
    }
}

impl RawPoolOptions {
    fn to_pool_config(&self) -> std::result::Result<crate::pool::PoolConfig, String> {
        let mut pool = crate::pool::PoolConfig::default();
        if let Some(sz) = self.pool_size.as_ref().or(self.pool.as_ref().and_then(|p| p.size.as_ref())) {
            pool.pool_size = sz.require_usize("pool_size")?.max(1);
        }
        if let Some(t) = self.pool_timeout.as_ref().or(self.pool.as_ref().and_then(|p| p.timeout.as_ref())) {
            pool.pool_timeout = t.require_duration("pool_timeout")?;
        }
        if let Some(t) = self.connect_timeout.as_ref() {
            pool.connect_timeout = t.require_duration("connect_timeout")?;
        }
        if let Some(t) = self.read_timeout.as_ref() {
            pool.read_timeout = t.require_duration("read_timeout")?;
        }
        if let Some(t) = self.write_timeout.as_ref() {
            pool.write_timeout = t.require_duration("write_timeout")?;
        }
        Ok(pool)
    }
}

fn build_redis_config(raw: &RawCacheEnv, store_options: StoreOptions, pool: &crate::pool::PoolConfig) -> std::result::Result<RedisCacheConfig, String> {
    let mut cfg = RedisCacheConfig { store_options, ..RedisCacheConfig::default() };
    cfg.apply_pool(pool);

    if let Some(urls) = &raw.urls {
        cfg.urls = match urls {
            OneOrMany::One(s) if !s.is_empty() => vec![s.clone()],
            OneOrMany::One(_) => Vec::new(),
            OneOrMany::Many(v) => v.iter().filter(|s| !s.is_empty()).cloned().collect(),
        };
    } else if raw.host.is_some() || raw.port.is_some() || raw.db.is_some() || raw.username.is_some() || raw.password.is_some() || raw.ssl.unwrap_or(false) {
        let scheme = if raw.ssl.unwrap_or(false) { "rediss" } else { "redis" };
        let host = raw.host.as_deref().unwrap_or("127.0.0.1");
        let port = match raw.port.as_ref() {
            Some(v) => v.require_u16("port")?,
            None => 6379,
        };
        let db = match raw.db.as_ref() {
            Some(v) => v.require_usize("db")?,
            None => 0,
        };
        let mut parsed = url::Url::parse(&format!("{scheme}://{host}:{port}/{db}")).map_err(|e| format!("invalid Redis host/port configuration: {e}"))?;
        if let Some(u) = &raw.username {
            let _ = parsed.set_username(u);
        }
        if let Some(pw) = &raw.password {
            let _ = parsed.set_password(Some(pw));
        }
        cfg.urls = vec![parsed.into()];
    }

    if let Some(sentinels) = &raw.sentinels {
        let mut parsed_sentinels = Vec::with_capacity(sentinels.len());
        for entry in sentinels {
            match entry {
                RawSentinel::Url(s) => parsed_sentinels.push(if s.contains("://") { s.clone() } else { format!("redis://{s}") }),
                RawSentinel::Map { host, port, password } => {
                    let p = match port.as_ref() {
                        Some(v) => v.require_u16("sentinel port")?,
                        None => 26379,
                    };
                    let mut parsed = url::Url::parse(&format!("redis://{host}:{p}")).map_err(|e| format!("invalid Redis Sentinel host {host:?}: {e}"))?;
                    if let Some(pw) = password {
                        let _ = parsed.set_password(Some(pw));
                    }
                    parsed_sentinels.push(parsed.into());
                }
            }
        }
        cfg.sentinels = parsed_sentinels;
    }
    cfg.sentinel_service_name = raw.sentinel_service_name.as_deref().filter(|s| !s.is_empty()).map(str::to_string);
    Ok(cfg)
}

fn build_memcache_config(raw: &RawCacheEnv, store_options: StoreOptions, pool: &crate::pool::PoolConfig) -> std::result::Result<MemCacheConfig, String> {
    let mut cfg = MemCacheConfig { store_options, ..MemCacheConfig::default() };
    cfg.apply_pool(pool);

    if let Some(servers) = raw.servers.as_ref().or(raw.urls.as_ref()) {
        cfg.servers = match servers {
            OneOrMany::One(s) => s.split(',').map(|p| p.trim().to_string()).filter(|p| !p.is_empty()).collect(),
            OneOrMany::Many(v) => v.iter().filter(|s| !s.is_empty()).cloned().collect(),
        };
    }
    cfg.username.clone_from(&raw.username);
    cfg.password.clone_from(&raw.password);
    if let Some(t) = raw.down_retry_delay.as_ref() {
        cfg.down_retry_delay(t.require_duration("down_retry_delay")?);
    }
    Ok(cfg)
}

fn resolve_connects_to(root: &Path, env: &str, ct: RawConnectsTo) -> std::result::Result<ConnectionConfig, String> {
    if let Some(shards_map) = ct.shards {
        let mut shards = BTreeMap::new();
        for (shard_name, roles) in shards_map {
            let db_name = roles.writing.or(roles.reading).unwrap_or_else(|| shard_name.clone());
            shards.insert(shard_name, resolve_db_reference(root, env, &db_name)?);
        }
        return Ok(ConnectionConfig::from_shards(shards));
    }
    if let Some(db) = ct.database {
        let name = match db {
            RawDbOrRoleMap::Name(s) => Some(s),
            RawDbOrRoleMap::Roles(r) => r.writing.or(r.reading),
        };
        if let Some(name) = name {
            return Ok(ConnectionConfig::Single { db: resolve_db_reference(root, env, &name)?, name });
        }
    }
    Ok(ConnectionConfig::Primary)
}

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
    Err(format!("Unknown database {name:?} for environment {env:?} in config/database.yml"))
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

/// Parses Rails-style duration strings (`"2.weeks"`, `"60 days"`, `"1.hour"`, `"3600"`).
pub fn parse_duration(raw: &str) -> Option<Duration> {
    let trimmed = raw.trim();
    if let Ok(secs) = trimmed.parse::<f64>() {
        return (secs >= 0.0 && secs.is_finite()).then(|| Duration::from_secs_f64(secs));
    }
    let (amount_str, unit) = trimmed.rsplit_once(['.', ' '])?;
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

/// Parses Rails-style byte sizes (`"256.megabytes"`, `"1 gigabyte"`, `"1024"`, `"64.kilobytes"`).
pub fn parse_bytes(raw: &str) -> Option<i64> {
    let trimmed = raw.trim();
    if let Ok(n) = trimmed.parse::<i64>() {
        return (n >= 0).then_some(n);
    }
    let (amount_str, unit) = trimmed.rsplit_once(['.', ' '])?;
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
        assert_eq!(parse_duration("60 days"), Some(Duration::from_hours(1440)));
        assert_eq!(parse_duration("3600"), Some(Duration::from_secs(3600)));

        assert_eq!(parse_bytes("256.megabytes"), Some(256 * 1024 * 1024));
        assert_eq!(parse_bytes("2 gigabytes"), Some(2 * 1024 * 1024 * 1024));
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
