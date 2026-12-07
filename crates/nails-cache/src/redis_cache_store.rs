//! Redis cache store (`ActiveSupport::Cache::RedisCacheStore`).
//!
//! Direct port of `activesupport/lib/active_support/cache/redis_cache_store.rb`.
//! Supports single-node and multi-node consistent-hash rings, TLS (`rediss://`),
//! Unix sockets (`redis+unix://`), Redis Sentinel, connection pooling,
//! pipelined `write_multi`, `MGET`, `UNLINK`, `GETDEL` (`read(..., delete: true)`),
//! `SCAN` + `UNLINK` (`delete_matched_glob`), atomic `INCRBY` + `EXPIRE NX`
//! (with `TTL` fallback on Redis < 7.0), `LocalCache`, and failsafe error handling.

use std::fmt;
use std::time::Duration;

use nails::cache::StoreOptions;

use crate::failsafe::{ErrorHandler, default_store_error_handler};

/// Default Redis URL when omitted from `config/cache.yml` and `REDIS_URL`.
pub const DEFAULT_REDIS_URL: &str = "redis://127.0.0.1:6379/0";
/// Maximum entries scanned per `SCAN` batch (`RedisCacheStore::SCAN_BATCH_SIZE`).
pub const SCAN_BATCH_SIZE: usize = 1000;
/// Default connection pool size per node (`DEFAULT_POOL_OPTIONS[:size]`).
pub const DEFAULT_POOL_SIZE: usize = 5;
/// Default connection pool checkout timeout (`DEFAULT_POOL_OPTIONS[:timeout]`).
pub const DEFAULT_POOL_TIMEOUT: Duration = Duration::from_secs(5);
/// Default Redis connect / read / write timeout (`DEFAULT_REDIS_OPTIONS`).
pub const DEFAULT_REDIS_TIMEOUT: Duration = Duration::from_secs(1);

/// Configuration for [`RedisCacheStore`] (`adapter: redis` / `redis_cache_store` in `config/cache.yml`).
#[derive(Clone)]
pub struct RedisCacheConfig {
    /// One or more Redis URLs (`redis://`, `rediss://`, `redis+unix://`).
    /// Multiple URLs form a consistent-hash ring (`RedisClient::HashRing` equivalent).
    /// When empty, falls back to `REDIS_URL` or [`DEFAULT_REDIS_URL`].
    pub urls: Vec<String>,
    /// Optional Redis Sentinel node URLs (`sentinels:`).
    pub sentinels: Vec<String>,
    /// Redis Sentinel service/master name (defaults to host in first URL or `"mymaster"`).
    pub sentinel_service_name: Option<String>,
    /// Connection pool size per node (default `5`).
    pub pool_size: usize,
    /// Pool checkout timeout (default `5s`).
    pub pool_timeout: Duration,
    /// Connect timeout (default `1s`).
    pub connect_timeout: Duration,
    /// Read timeout (default `1s`).
    pub read_timeout: Duration,
    /// Write timeout (default `1s`).
    pub write_timeout: Duration,
    /// Base `ActiveSupport::Cache::Store` options.
    pub store_options: StoreOptions,
    /// Failsafe error handler (defaults to logging via `nails::log`).
    pub error_handler: Option<ErrorHandler>,
}

impl fmt::Debug for RedisCacheConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedisCacheConfig")
            .field("urls", &self.urls)
            .field("sentinels", &self.sentinels)
            .field("sentinel_service_name", &self.sentinel_service_name)
            .field("pool_size", &self.pool_size)
            .field("pool_timeout", &self.pool_timeout)
            .field("connect_timeout", &self.connect_timeout)
            .field("read_timeout", &self.read_timeout)
            .field("write_timeout", &self.write_timeout)
            .field("store_options", &self.store_options)
            .finish_non_exhaustive()
    }
}

impl Default for RedisCacheConfig {
    fn default() -> Self {
        Self {
            urls: Vec::new(),
            sentinels: Vec::new(),
            sentinel_service_name: None,
            pool_size: DEFAULT_POOL_SIZE,
            pool_timeout: DEFAULT_POOL_TIMEOUT,
            connect_timeout: DEFAULT_REDIS_TIMEOUT,
            read_timeout: DEFAULT_REDIS_TIMEOUT,
            write_timeout: DEFAULT_REDIS_TIMEOUT,
            store_options: StoreOptions::default(),
            error_handler: Some(default_store_error_handler("RedisCacheStore")),
        }
    }
}

impl RedisCacheConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn url(&mut self, url: impl Into<String>) -> &mut Self {
        self.urls = vec![url.into()];
        self
    }

    pub fn urls(&mut self, urls: impl IntoIterator<Item = impl Into<String>>) -> &mut Self {
        self.urls = urls.into_iter().map(Into::into).collect();
        self
    }

    pub fn sentinels(&mut self, sentinels: Vec<String>) -> &mut Self {
        self.sentinels = sentinels;
        self
    }

    pub fn sentinel_service_name(&mut self, name: impl Into<String>) -> &mut Self {
        self.sentinel_service_name = Some(name.into());
        self
    }

    pub fn namespace(&mut self, ns: impl Into<String>) -> &mut Self {
        self.store_options = self.store_options.clone().namespace(ns.into());
        self
    }

    pub fn pool_size(&mut self, size: usize) -> &mut Self {
        self.pool_size = size.max(1);
        self
    }

    pub fn pool_timeout(&mut self, timeout: Duration) -> &mut Self {
        self.pool_timeout = timeout;
        self
    }

    pub fn connect_timeout(&mut self, timeout: Duration) -> &mut Self {
        self.connect_timeout = timeout;
        self
    }

    pub fn read_timeout(&mut self, timeout: Duration) -> &mut Self {
        self.read_timeout = timeout;
        self
    }

    pub fn write_timeout(&mut self, timeout: Duration) -> &mut Self {
        self.write_timeout = timeout;
        self
    }

    pub fn error_handler(&mut self, handler: Option<ErrorHandler>) -> &mut Self {
        self.error_handler = handler;
        self
    }

    pub fn effective_urls(&self) -> Vec<String> {
        if !self.urls.is_empty() {
            return self.urls.clone();
        }
        if let Ok(env_url) = std::env::var("REDIS_URL")
            && !env_url.trim().is_empty()
        {
            return vec![env_url.trim().to_string()];
        }
        vec![DEFAULT_REDIS_URL.to_string()]
    }

    pub fn effective_sentinel_service_name(&self) -> String {
        if let Some(name) = &self.sentinel_service_name
            && !name.is_empty()
        {
            return name.clone();
        }
        self.effective_urls()
            .first()
            .and_then(|u| url::Url::parse(u).ok())
            .and_then(|u| u.host_str().map(str::to_string))
            .filter(|h| !h.is_empty() && h != "127.0.0.1" && h != "localhost")
            .unwrap_or_else(|| "mymaster".to_string())
    }
}

#[cfg(feature = "redis")]
mod live {
    use std::any::Any;
    use std::collections::{BTreeMap, HashMap};
    use std::sync::{Arc, Condvar, Mutex, OnceLock};
    use std::time::{Duration, Instant};

    use nails::cache::backend::{CacheStore, next_local_cache_id};
    use nails::cache::{CacheError, Entry, MergedOptions, Store, StoreOptions};
    use nails::error::{Error, Result};
    use redis::{ConnectionAddr, IntoConnectionInfo, TlsMode};

    use super::{RedisCacheConfig, SCAN_BATCH_SIZE};
    use crate::failsafe::{ErrorHandler, failsafe_any};
    use crate::maglev_hash::MaglevHash;

    /// Extra TTL added when `race_condition_ttl` is set (matching Rails `5.minutes`).
    const RACE_CONDITION_TTL_PAD_SECS: f64 = 300.0;

    fn redis_err(err: redis::RedisError) -> Error {
        Error::Cache(CacheError::Store(format!("Redis error: {err}")))
    }

    /// Redis cache store (`ActiveSupport::Cache::RedisCacheStore`).
    pub struct RedisCacheStore {
        config: RedisCacheConfig,
        ring: MaglevHash,
        nodes: HashMap<String, Arc<RedisNodePool>>,
        node_order: Vec<String>,
        supports_expire_nx: OnceLock<bool>,
        local_cache_id: u64,
    }

    impl RedisCacheStore {
        pub fn new(config: RedisCacheConfig) -> Result<Self> {
            let urls = config.effective_urls();
            // Validate every URL eagerly so configuration mistakes fail fast.
            for u in &urls {
                let _ = redis::Client::open(u.as_str()).map_err(|e| Error::Cache(CacheError::Configuration(format!("invalid Redis URL {u:?}: {e}"))))?;
            }
            for s in &config.sentinels {
                let _ =
                    redis::Client::open(s.as_str()).map_err(|e| Error::Cache(CacheError::Configuration(format!("invalid Redis Sentinel URL {s:?}: {e}"))))?;
            }

            let ring = MaglevHash::new(urls.iter().cloned())?;
            let mut nodes = HashMap::with_capacity(urls.len());
            for url in &urls {
                nodes.insert(url.clone(), Arc::new(RedisNodePool::new(url.clone(), &config)));
            }
            Ok(Self { config, ring, nodes, node_order: urls, supports_expire_nx: OnceLock::new(), local_cache_id: next_local_cache_id() })
        }

        /// Convenience constructor for a single Redis URL.
        pub fn connect(url: impl Into<String>) -> Result<Self> {
            let mut cfg = RedisCacheConfig::new();
            cfg.url(url);
            Self::new(cfg)
        }

        pub fn into_store(self) -> Store {
            Store::new(Arc::new(self))
        }

        pub fn config(&self) -> &RedisCacheConfig {
            &self.config
        }

        /// Returns parsed `INFO` sections from each configured Redis node (`RedisCacheStore#stats`).
        pub fn stats(&self) -> Result<BTreeMap<String, BTreeMap<String, String>>> {
            let mut out = BTreeMap::new();
            for url in &self.node_order {
                let pool = &self.nodes[url];
                let raw_info: String = pool.with_conn(|c| redis::cmd("INFO").query(c).map_err(redis_err))?;
                out.insert(url.clone(), parse_redis_info(&raw_info));
            }
            Ok(out)
        }

        fn error_handler(&self) -> Option<&ErrorHandler> {
            self.config.error_handler.as_ref()
        }

        fn node_for(&self, key: &str) -> &Arc<RedisNodePool> {
            let url = self.ring.node_str(key);
            &self.nodes[url]
        }

        fn serialize(&self, entry: &Entry, options: &MergedOptions) -> Result<Vec<u8>> {
            if options.raw {
                return entry.value_bytes();
            }
            let coder = &self.config.store_options.coder;
            if coder.supports_compression() && options.compress { coder.dump_compressed(entry, options.compress_threshold) } else { coder.dump(entry) }
        }

        fn deserialize(&self, payload: &[u8], raw: bool) -> Option<Entry> {
            if raw { Some(Entry::from_raw_bytes(payload.to_vec(), None, None)) } else { self.config.store_options.coder.load(payload).ok().flatten() }
        }

        fn supports_expire_nx(&self) -> bool {
            *self.supports_expire_nx.get_or_init(|| {
                self.node_order.iter().all(|url| {
                    self.nodes[url]
                        .with_conn(|c| redis::cmd("INFO").arg("server").query::<String>(c).map_err(redis_err))
                        .ok()
                        .and_then(|info| parse_redis_version(&info))
                        .is_some_and(|(major, _, _)| major >= 7)
                })
            })
        }

        fn change_counter(&self, key: &str, amount: i64, options: &MergedOptions) -> Result<i64> {
            let node = self.node_for(key);
            node.with_conn(|c| {
                if let Some(expires_in) = options.expires_in
                    && expires_in > 0.0
                {
                    let ttl_secs = expires_in as i64;
                    if self.supports_expire_nx() {
                        let (count, _): (i64, i64) =
                            redis::pipe().cmd("INCRBY").arg(key).arg(amount).cmd("EXPIRE").arg(key).arg(ttl_secs).arg("NX").query(c).map_err(redis_err)?;
                        return Ok(count);
                    }
                    let (count, ttl): (i64, i64) = redis::pipe().cmd("INCRBY").arg(key).arg(amount).cmd("TTL").arg(key).query(c).map_err(redis_err)?;
                    if ttl < 0 {
                        let _: () = redis::cmd("EXPIRE").arg(key).arg(ttl_secs).query(c).map_err(redis_err)?;
                    }
                    return Ok(count);
                }
                redis::cmd("INCRBY").arg(key).arg(amount).query(c).map_err(redis_err)
            })
        }

        fn scan_and_unlink(&self, pattern: &str) -> Result<()> {
            for url in &self.node_order {
                let pool = &self.nodes[url];
                pool.with_conn(|c| {
                    let mut cursor: u64 = 0;
                    loop {
                        let (next_cursor, keys): (u64, Vec<Vec<u8>>) =
                            redis::cmd("SCAN").arg(cursor).arg("MATCH").arg(pattern).arg("COUNT").arg(SCAN_BATCH_SIZE).query(c).map_err(redis_err)?;
                        for chunk in keys.chunks(SCAN_BATCH_SIZE) {
                            if !chunk.is_empty() {
                                let mut cmd = redis::cmd("UNLINK");
                                for k in chunk {
                                    cmd.arg(k.as_slice());
                                }
                                let _: usize = cmd.query(c).map_err(redis_err)?;
                            }
                        }
                        cursor = next_cursor;
                        if cursor == 0 {
                            break;
                        }
                    }
                    Ok(())
                })?;
            }
            Ok(())
        }
    }

    impl CacheStore for RedisCacheStore {
        fn store_name(&self) -> &'static str {
            "ActiveSupport::Cache::RedisCacheStore"
        }

        fn store_options(&self) -> &StoreOptions {
            &self.config.store_options
        }

        fn local_cache_id(&self) -> Option<u64> {
            Some(self.local_cache_id)
        }

        fn read_entry(&self, key: &str, options: &MergedOptions) -> Result<Option<Entry>> {
            let raw = failsafe_any("read_entry", "None", None, self.error_handler(), || {
                let cmd_name = if options.delete { "GETDEL" } else { "GET" };
                self.node_for(key).with_conn(|c| redis::cmd(cmd_name).arg(key).query::<Option<Vec<u8>>>(c).map_err(redis_err))
            })?;
            Ok(raw.and_then(|bytes| self.deserialize(&bytes, options.raw)))
        }

        fn read_multi_entries(&self, keys: &[String], options: &MergedOptions) -> Result<HashMap<String, Entry>> {
            if keys.is_empty() {
                return Ok(HashMap::new());
            }
            let mut grouped: HashMap<&str, Vec<&str>> = HashMap::new();
            for key in keys {
                grouped.entry(self.ring.node_str(key)).or_default().push(key.as_str());
            }

            let mut results = HashMap::with_capacity(keys.len());
            for (url, subset) in grouped {
                let pool = &self.nodes[url];
                let values: Vec<Option<Vec<u8>>> = failsafe_any("read_multi_entries", "{}", Vec::new(), self.error_handler(), || {
                    pool.with_conn(|c| {
                        let mut cmd = redis::cmd("MGET");
                        for k in &subset {
                            cmd.arg(*k);
                        }
                        cmd.query(c).map_err(redis_err)
                    })
                })?;

                for (k, maybe_bytes) in subset.iter().zip(values) {
                    if let Some(bytes) = maybe_bytes
                        && let Some(entry) = self.deserialize(&bytes, options.raw)
                    {
                        results.insert((*k).to_string(), entry);
                    }
                }
            }
            Ok(results)
        }

        fn write_entry(&self, key: &str, entry: Entry, options: &MergedOptions) -> Result<bool> {
            let payload = self.serialize(&entry, options)?;
            let px_ms = compute_px_ms(options);
            failsafe_any("write_entry", "false", false, self.error_handler(), || {
                self.node_for(key).with_conn(|c| {
                    let mut cmd = redis::cmd("SET");
                    cmd.arg(key).arg(payload.as_slice());
                    if options.unless_exist {
                        cmd.arg("NX");
                    }
                    if let Some(ms) = px_ms {
                        cmd.arg("PX").arg(ms);
                    }
                    let resp: Option<String> = cmd.query(c).map_err(redis_err)?;
                    Ok(resp.as_deref() == Some("OK"))
                })
            })
        }

        fn write_multi_entries(&self, entries: Vec<(String, Entry)>, options: &MergedOptions) -> Result<bool> {
            if entries.is_empty() {
                return Ok(true);
            }
            let px_ms = compute_px_ms(options);
            let mut grouped: HashMap<String, Vec<(String, Vec<u8>)>> = HashMap::new();
            for (key, entry) in entries {
                let payload = self.serialize(&entry, options)?;
                let url = self.ring.node_str(&key).to_string();
                grouped.entry(url).or_default().push((key, payload));
            }

            let mut all_ok = true;
            for (url, batch) in grouped {
                let pool = &self.nodes[&url];
                let ok = failsafe_any("write_multi_entries", "false", false, self.error_handler(), || {
                    pool.with_conn(|c| {
                        let mut pipe = redis::pipe();
                        for (key, payload) in &batch {
                            let cmd = pipe.cmd("SET").arg(key.as_str()).arg(payload.as_slice());
                            if options.unless_exist {
                                cmd.arg("NX");
                            }
                            if let Some(ms) = px_ms {
                                cmd.arg("PX").arg(ms);
                            }
                        }
                        let _: Vec<Option<String>> = pipe.query(c).map_err(redis_err)?;
                        Ok(true)
                    })
                })?;
                if !ok {
                    all_ok = false;
                }
            }
            Ok(all_ok)
        }

        fn delete_entry(&self, key: &str, _options: &MergedOptions) -> Result<bool> {
            failsafe_any("delete_entry", "false", false, self.error_handler(), || {
                self.node_for(key).with_conn(|c| {
                    let count: usize = redis::cmd("UNLINK").arg(key).query(c).map_err(redis_err)?;
                    Ok(count == 1)
                })
            })
        }

        fn delete_multi_entries(&self, keys: &[String], _options: &MergedOptions) -> Result<usize> {
            if keys.is_empty() {
                return Ok(0);
            }
            let mut grouped: HashMap<&str, Vec<&str>> = HashMap::new();
            for key in keys {
                grouped.entry(self.ring.node_str(key)).or_default().push(key.as_str());
            }

            let mut total = 0;
            for (url, subset) in grouped {
                let pool = &self.nodes[url];
                let deleted = failsafe_any("delete_multi_entries", "0", 0, self.error_handler(), || {
                    pool.with_conn(|c| {
                        let mut cmd = redis::cmd("UNLINK");
                        for k in &subset {
                            cmd.arg(*k);
                        }
                        cmd.query::<usize>(c).map_err(redis_err)
                    })
                })?;
                total += deleted;
            }
            Ok(total)
        }

        /// Failsafe: raises errors, matching `RedisCacheStore#delete_matched`.
        fn delete_matched_glob_entries(&self, pattern: &str, _options: &MergedOptions) -> Result<()> {
            self.scan_and_unlink(pattern)
        }

        /// Only Redis glob strings are supported (`delete_matched_glob`), matching Rails.
        fn delete_matched_entries(&self, matcher: &nails::cache::backend::Regex, _options: &MergedOptions) -> Result<()> {
            Err(Error::Cache(CacheError::InvalidArgument(format!("Only Redis glob strings are supported (use `delete_matched_glob`): {}", matcher.as_str()))))
        }

        fn increment_entry(&self, key: &str, amount: i64, _version: Option<&str>, options: &MergedOptions) -> Result<Option<i64>> {
            failsafe_any("increment", "None", None, self.error_handler(), || self.change_counter(key, amount, options).map(Some))
        }

        fn decrement_entry(&self, key: &str, amount: i64, _version: Option<&str>, options: &MergedOptions) -> Result<Option<i64>> {
            failsafe_any("decrement", "None", None, self.error_handler(), || self.change_counter(key, -amount, options).map(Some))
        }

        fn cleanup_entries(&self, _options: &MergedOptions) -> Result<()> {
            Err(Error::Cache(CacheError::NotSupported(format!("{} does not support cleanup", self.store_name()))))
        }

        fn clear_entries(&self, options: &MergedOptions) -> Result<()> {
            failsafe_any("clear", "()", (), self.error_handler(), || {
                if let Some(ns) = options.namespace.as_deref()
                    && !ns.is_empty()
                {
                    return self.scan_and_unlink(&format!("{ns}:*"));
                }
                for url in &self.node_order {
                    self.nodes[url].with_conn(|c| redis::cmd("FLUSHDB").query::<()>(c).map_err(redis_err))?;
                }
                Ok(())
            })
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    impl From<RedisCacheStore> for Store {
        fn from(store: RedisCacheStore) -> Self {
            store.into_store()
        }
    }

    fn compute_px_ms(options: &MergedOptions) -> Option<u64> {
        let mut secs = options.expires_in?;
        if options.race_condition_ttl.is_some() && secs > 0.0 && !options.raw {
            secs += RACE_CONDITION_TTL_PAD_SECS;
        }
        if secs <= 0.0 {
            return None;
        }
        Some((1000.0 * secs).ceil() as u64)
    }

    fn parse_redis_info(raw: &str) -> BTreeMap<String, String> {
        let mut map = BTreeMap::new();
        for line in raw.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            if let Some((k, v)) = trimmed.split_once(':') {
                map.insert(k.to_string(), v.to_string());
            }
        }
        map
    }

    fn parse_redis_version(raw: &str) -> Option<(u32, u32, u32)> {
        for line in raw.lines() {
            if let Some((_, ver)) = line.trim().split_once("edis_version:") {
                let mut parts = ver.trim().split('.');
                let major = parts.next()?.parse().ok()?;
                let minor = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
                let patch = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
                return Some((major, minor, patch));
            }
        }
        None
    }

    // -----------------------------------------------------------------------
    // Pooled Redis connection per node (with Sentinel support)
    // -----------------------------------------------------------------------

    struct PoolInner {
        idle: Vec<redis::Connection>,
        checked_out: usize,
    }

    struct RedisNodePool {
        url: String,
        sentinels: Vec<String>,
        sentinel_service_name: String,
        max_size: usize,
        pool_timeout: Duration,
        connect_timeout: Duration,
        read_timeout: Duration,
        write_timeout: Duration,
        inner: Mutex<PoolInner>,
        available: Condvar,
    }

    impl RedisNodePool {
        fn new(url: String, cfg: &RedisCacheConfig) -> Self {
            Self {
                url,
                sentinels: cfg.sentinels.clone(),
                sentinel_service_name: cfg.effective_sentinel_service_name(),
                max_size: cfg.pool_size.max(1),
                pool_timeout: cfg.pool_timeout,
                connect_timeout: cfg.connect_timeout,
                read_timeout: cfg.read_timeout,
                write_timeout: cfg.write_timeout,
                inner: Mutex::new(PoolInner { idle: Vec::new(), checked_out: 0 }),
                available: Condvar::new(),
            }
        }

        fn with_conn<T>(&self, op: impl FnOnce(&mut redis::Connection) -> Result<T>) -> Result<T> {
            let mut conn = self.checkout()?;
            let outcome = op(&mut conn);
            let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            inner.checked_out = inner.checked_out.saturating_sub(1);
            if outcome.is_ok() {
                inner.idle.push(conn);
            }
            self.available.notify_one();
            outcome
        }

        fn checkout(&self) -> Result<redis::Connection> {
            let deadline = Instant::now() + self.pool_timeout;
            let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            loop {
                if let Some(conn) = inner.idle.pop() {
                    inner.checked_out += 1;
                    return Ok(conn);
                }
                if inner.checked_out < self.max_size {
                    inner.checked_out += 1;
                    drop(inner);
                    match self.open_connection() {
                        Ok(conn) => return Ok(conn),
                        Err(err) => {
                            let mut guard = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                            guard.checked_out = guard.checked_out.saturating_sub(1);
                            self.available.notify_one();
                            return Err(err);
                        }
                    }
                }
                let now = Instant::now();
                if now >= deadline {
                    return Err(Error::Cache(CacheError::Store(format!("RedisCacheStore connection pool timed out for {}", self.url))));
                }
                let (guard, timeout_res) = self.available.wait_timeout(inner, deadline - now).unwrap_or_else(std::sync::PoisonError::into_inner);
                inner = guard;
                if timeout_res.timed_out() && inner.idle.is_empty() && inner.checked_out >= self.max_size {
                    return Err(Error::Cache(CacheError::Store(format!("RedisCacheStore connection pool timed out for {}", self.url))));
                }
            }
        }

        fn open_connection(&self) -> Result<redis::Connection> {
            if !self.sentinels.is_empty() {
                return self.open_sentinel_connection();
            }
            let client = redis::Client::open(self.url.as_str()).map_err(redis_err)?;
            let conn = client.get_connection_with_timeout(self.connect_timeout).map_err(redis_err)?;
            let _ = conn.set_read_timeout(Some(self.read_timeout));
            let _ = conn.set_write_timeout(Some(self.write_timeout));
            Ok(conn)
        }

        fn open_sentinel_connection(&self) -> Result<redis::Connection> {
            let info = self.url.as_str().into_connection_info().map_err(redis_err)?;
            let master_tls = match info.addr() {
                ConnectionAddr::TcpTls { insecure: true, .. } => Some(TlsMode::Insecure),
                ConnectionAddr::TcpTls { insecure: false, .. } => Some(TlsMode::Secure),
                _ => None,
            };
            let master_settings = info.redis_settings().clone();
            let mut last_err: Option<Error> = None;

            for sentinel_url in &self.sentinels {
                let Ok(s_client) = redis::Client::open(sentinel_url.as_str()) else { continue };
                let mut s_conn = match s_client.get_connection_with_timeout(self.connect_timeout) {
                    Ok(c) => c,
                    Err(e) => {
                        last_err = Some(redis_err(e));
                        continue;
                    }
                };
                let _ = s_conn.set_read_timeout(Some(self.read_timeout));
                let _ = s_conn.set_write_timeout(Some(self.write_timeout));

                let addr: Option<(String, u16)> =
                    match redis::cmd("SENTINEL").arg("get-master-addr-by-name").arg(&self.sentinel_service_name).query(&mut s_conn) {
                        Ok(res) => res,
                        Err(e) => {
                            last_err = Some(redis_err(e));
                            continue;
                        }
                    };
                let Some((host, port)) = addr else {
                    last_err = Some(Error::Cache(CacheError::Store(format!("Redis Sentinel returned no master for service {:?}", self.sentinel_service_name))));
                    continue;
                };

                let master_addr = match master_tls {
                    Some(TlsMode::Insecure) => ConnectionAddr::TcpTls { host, port, insecure: true, tls_params: None },
                    Some(_) => ConnectionAddr::TcpTls { host, port, insecure: false, tls_params: None },
                    None => ConnectionAddr::Tcp(host, port),
                };
                let master_info = match master_addr.into_connection_info() {
                    Ok(i) => i.set_redis_settings(master_settings.clone()),
                    Err(e) => {
                        last_err = Some(redis_err(e));
                        continue;
                    }
                };
                let master_client = match redis::Client::open(master_info) {
                    Ok(c) => c,
                    Err(e) => {
                        last_err = Some(redis_err(e));
                        continue;
                    }
                };
                let mut master_conn = match master_client.get_connection_with_timeout(self.connect_timeout) {
                    Ok(c) => c,
                    Err(e) => {
                        last_err = Some(redis_err(e));
                        continue;
                    }
                };
                let _ = master_conn.set_read_timeout(Some(self.read_timeout));
                let _ = master_conn.set_write_timeout(Some(self.write_timeout));

                if let Ok(role) = redis::cmd("ROLE").query::<Vec<redis::Value>>(&mut master_conn)
                    && matches!(role.first(), Some(redis::Value::BulkString(b)) if b.eq_ignore_ascii_case(b"master"))
                {
                    return Ok(master_conn);
                }
                last_err = Some(Error::Cache(CacheError::Store("Redis Sentinel target did not confirm ROLE master".into())));
            }

            Err(last_err.unwrap_or_else(|| Error::Cache(CacheError::Store("failed to connect to Redis Sentinel".into()))))
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn parses_redis_and_valkey_versions() {
            assert_eq!(parse_redis_version("# Server\r\nredis_version:7.2.4\r\n"), Some((7, 2, 4)));
            assert_eq!(parse_redis_version("redis_version:6.2.14\n"), Some((6, 2, 14)));
        }
    }
}

#[cfg(feature = "redis")]
pub use live::RedisCacheStore;
