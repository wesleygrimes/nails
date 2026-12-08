//! Redis cache store (`ActiveSupport::Cache::RedisCacheStore`).
//!
//! Direct port of `activesupport/lib/active_support/cache/redis_cache_store.rb`.
//! Supports single-node, multi-node consistent-hash rings, Redis Cluster
//! (`MOVED`/`ASK` slot routing), TLS (`rediss://`), Unix sockets (`redis+unix://`),
//! Redis Sentinel, connection pooling, pipelined `write_multi`, `MGET`, `UNLINK`,
//! `GETDEL` (`read(..., delete: true)`), `SCAN` + `UNLINK` (`delete_matched_glob`),
//! atomic `INCRBY` + `EXPIRE NX` (with `TTL` fallback on Redis < 7.0), `LocalCache`,
//! and failsafe error handling.

use std::fmt;
use std::time::Duration;

use nails::cache::StoreOptions;

use crate::pool::{
    DEFAULT_POOL_SIZE, DEFAULT_POOL_TIMEOUT, DEFAULT_SOCKET_TIMEOUT as DEFAULT_REDIS_TIMEOUT, ErrorHandler, default_store_error_handler, redact_url,
};

/// Default Redis URL when omitted from `config/cache.yml` and `REDIS_URL`.
pub const DEFAULT_REDIS_URL: &str = "redis://127.0.0.1:6379/0";
/// Maximum entries scanned per `SCAN` batch (`RedisCacheStore::SCAN_BATCH_SIZE`).
pub const SCAN_BATCH_SIZE: usize = 1000;

/// Configuration for [`RedisCacheStore`] (`adapter: redis` / `redis_cache_store` in `config/cache.yml`).
#[derive(Clone)]
pub struct RedisCacheConfig {
    /// One or more Redis URLs (`redis://`, `rediss://`, `redis+unix://`).
    /// Multiple URLs form a consistent-hash ring (`RedisClient::HashRing` equivalent)
    /// unless [`Self::cluster`] is `true`, in which case they act as Redis Cluster
    /// seed nodes (`CLUSTER SLOTS` + `MOVED`/`ASK` routing).
    /// When empty, falls back to `REDIS_URL` or [`DEFAULT_REDIS_URL`].
    pub urls: Vec<String>,
    /// Connects in Redis Cluster mode (`CLUSTER SLOTS`, `MOVED`/`ASK` redirects).
    pub cluster: bool,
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
        let urls: Vec<String> = self.urls.iter().map(|u| redact_url(u)).collect();
        let sentinels: Vec<String> = self.sentinels.iter().map(|s| redact_url(s)).collect();
        f.debug_struct("RedisCacheConfig")
            .field("urls", &urls)
            .field("cluster", &self.cluster)
            .field("sentinels", &sentinels)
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
            cluster: false,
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

    pub fn cluster(&mut self, enabled: bool) -> &mut Self {
        self.cluster = enabled;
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

    pub(crate) fn apply_pool(&mut self, pool: &crate::pool::PoolConfig) {
        self.pool_size = pool.pool_size.max(1);
        self.pool_timeout = pool.pool_timeout;
        self.connect_timeout = pool.connect_timeout;
        self.read_timeout = pool.read_timeout;
        self.write_timeout = pool.write_timeout;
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
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU8, Ordering};
    use std::time::Duration;

    use nails::cache::backend::{CacheStore, deserialize_entry, next_local_cache_id, padded_ttl_secs, serialize_entry};
    use nails::cache::{CacheError, Entry, MergedOptions, Store, StoreOptions};
    use nails::error::{Error, Result};
    use redis::cluster::{ClusterClient, ClusterClientBuilder, ClusterConnection, cluster_pipe};
    use redis::cluster_routing::{MultipleNodeRoutingInfo, ResponsePolicy, RoutingInfo, SingleNodeRoutingInfo};
    use redis::{ConnectionAddr, IntoConnectionInfo, TlsMode};

    use super::{RedisCacheConfig, SCAN_BATCH_SIZE};
    use crate::maglev_hash::MaglevHash;
    use crate::pool::{ErrorHandler, build_r2d2_pool, failsafe_any, redact_url, unique_redacted_key};

    const EXPIRE_NX_UNKNOWN: u8 = 0;
    const EXPIRE_NX_SUPPORTED: u8 = 1;
    const EXPIRE_NX_UNSUPPORTED: u8 = 2;

    fn redis_err(err: redis::RedisError) -> Error {
        Error::Cache(CacheError::Store(format!("Redis error: {err}")))
    }

    enum RedisBackend {
        Ring { ring: MaglevHash, nodes: HashMap<String, Arc<RedisNodePool>>, node_order: Vec<String> },
        Cluster(Arc<RedisClusterPool>),
    }

    /// Redis cache store (`ActiveSupport::Cache::RedisCacheStore`).
    pub struct RedisCacheStore {
        config: RedisCacheConfig,
        backend: RedisBackend,
        local_cache_id: u64,
    }

    impl RedisCacheStore {
        pub fn new(config: RedisCacheConfig) -> Result<Self> {
            let urls = config.effective_urls();
            // Validate every URL eagerly so configuration mistakes fail fast.
            for u in &urls {
                let _ = redis::Client::open(u.as_str())
                    .map_err(|e| Error::Cache(CacheError::Configuration(format!("invalid Redis URL {:?}: {e}", redact_url(u)))))?;
            }
            for s in &config.sentinels {
                let _ = redis::Client::open(s.as_str())
                    .map_err(|e| Error::Cache(CacheError::Configuration(format!("invalid Redis Sentinel URL {:?}: {e}", redact_url(s)))))?;
            }

            let backend = if config.cluster {
                RedisBackend::Cluster(Arc::new(RedisClusterPool::new(urls, &config)?))
            } else {
                let ring = MaglevHash::new(urls.iter().cloned())?;
                let mut nodes = HashMap::with_capacity(urls.len());
                for url in &urls {
                    nodes.insert(url.clone(), Arc::new(RedisNodePool::new(url.clone(), &config)));
                }
                RedisBackend::Ring { ring, nodes, node_order: urls }
            };
            Ok(Self { config, backend, local_cache_id: next_local_cache_id() })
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

        /// Returns parsed `INFO` sections from each configured Redis node (`RedisCacheStore#stats`),
        /// keyed by credential-redacted URL.
        pub fn stats(&self) -> Result<BTreeMap<String, BTreeMap<String, String>>> {
            let mut out = BTreeMap::new();
            match &self.backend {
                RedisBackend::Ring { nodes, node_order, .. } => {
                    for url in node_order {
                        let pool = &nodes[url];
                        let raw_info: String = pool.with_conn(|c| redis::cmd("INFO").query(c).map_err(redis_err))?;
                        let key = unique_redacted_key(&out, url);
                        out.insert(key, parse_redis_info(&raw_info));
                    }
                }
                RedisBackend::Cluster(cluster) => {
                    cluster.with_conn(|c| {
                        let val =
                            c.route_command(&redis::cmd("INFO"), RoutingInfo::MultiNode((MultipleNodeRoutingInfo::AllMasters, None))).map_err(redis_err)?;
                        if let redis::Value::Map(entries) = val {
                            for (addr_val, info_val) in entries {
                                let addr = redis_value_to_string(&addr_val).unwrap_or_else(|| "cluster".to_string());
                                let info = redis_value_to_string(&info_val).unwrap_or_default();
                                let key = unique_redacted_key(&out, &addr);
                                out.insert(key, parse_redis_info(&info));
                            }
                        }
                        Ok(())
                    })?;
                }
            }
            Ok(out)
        }

        fn error_handler(&self) -> Option<&ErrorHandler> {
            self.config.error_handler.as_ref()
        }

        fn serialize(&self, entry: &Entry, options: &MergedOptions) -> Result<Vec<u8>> {
            serialize_entry(&self.config.store_options, entry, options)
        }

        fn deserialize(&self, payload: &[u8], raw: bool) -> Option<Entry> {
            deserialize_entry(&self.config.store_options, payload, raw)
        }

        fn change_counter(&self, key: &str, amount: i64, options: &MergedOptions) -> Result<i64> {
            match &self.backend {
                RedisBackend::Ring { ring, nodes, .. } => {
                    let node = &nodes[ring.node_str(key)];
                    node.with_conn(|c| {
                        if let Some(expires_in) = options.expires_in
                            && expires_in > 0.0
                        {
                            let ttl_secs = expires_in as i64;
                            if node.supports_expire_nx_on(c) {
                                let (count, _): (i64, i64) = redis::pipe()
                                    .cmd("INCRBY")
                                    .arg(key)
                                    .arg(amount)
                                    .cmd("EXPIRE")
                                    .arg(key)
                                    .arg(ttl_secs)
                                    .arg("NX")
                                    .query(c)
                                    .map_err(redis_err)?;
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
                RedisBackend::Cluster(cluster) => cluster.with_conn(|c| {
                    if let Some(expires_in) = options.expires_in
                        && expires_in > 0.0
                    {
                        let ttl_secs = expires_in as i64;
                        if cluster.supports_expire_nx_on(c) {
                            let (count, _): (i64, i64) =
                                cluster_pipe().cmd("INCRBY").arg(key).arg(amount).cmd("EXPIRE").arg(key).arg(ttl_secs).arg("NX").query(c).map_err(redis_err)?;
                            return Ok(count);
                        }
                        let (count, ttl): (i64, i64) = cluster_pipe().cmd("INCRBY").arg(key).arg(amount).cmd("TTL").arg(key).query(c).map_err(redis_err)?;
                        if ttl < 0 {
                            let _: () = redis::cmd("EXPIRE").arg(key).arg(ttl_secs).query(c).map_err(redis_err)?;
                        }
                        return Ok(count);
                    }
                    redis::cmd("INCRBY").arg(key).arg(amount).query(c).map_err(redis_err)
                }),
            }
        }

        fn scan_and_unlink(&self, pattern: &str) -> Result<()> {
            match &self.backend {
                RedisBackend::Ring { nodes, node_order, .. } => {
                    for url in node_order {
                        let pool = &nodes[url];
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
                }
                RedisBackend::Cluster(cluster) => {
                    cluster.with_conn(|c| {
                        let primaries = cluster_primary_addresses(c)?;
                        for (host, port) in primaries {
                            let mut cursor: u64 = 0;
                            loop {
                                let routing = RoutingInfo::SingleNode(SingleNodeRoutingInfo::ByAddress { host: host.clone(), port });
                                let scan_cmd = redis::cmd("SCAN").arg(cursor).arg("MATCH").arg(pattern).arg("COUNT").arg(SCAN_BATCH_SIZE).clone();
                                let reply = c.route_command(&scan_cmd, routing).map_err(redis_err)?;
                                let (next_cursor, keys): (u64, Vec<Vec<u8>>) =
                                    redis::from_redis_value(reply).map_err(|e| Error::Cache(CacheError::Store(format!("Redis parse error: {e}"))))?;
                                for chunk in keys.chunks(SCAN_BATCH_SIZE) {
                                    if !chunk.is_empty() {
                                        let mut pipe = cluster_pipe();
                                        for k in chunk {
                                            pipe.cmd("UNLINK").arg(k.as_slice());
                                        }
                                        let _: Vec<usize> = pipe.query(c).map_err(redis_err)?;
                                    }
                                }
                                cursor = next_cursor;
                                if cursor == 0 {
                                    break;
                                }
                            }
                        }
                        Ok(())
                    })?;
                }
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
                match &self.backend {
                    RedisBackend::Ring { ring, nodes, .. } => {
                        nodes[ring.node_str(key)].with_conn(|c| redis::cmd(cmd_name).arg(key).query::<Option<Vec<u8>>>(c).map_err(redis_err))
                    }
                    RedisBackend::Cluster(cluster) => cluster.with_conn(|c| redis::cmd(cmd_name).arg(key).query::<Option<Vec<u8>>>(c).map_err(redis_err)),
                }
            })?;
            Ok(raw.and_then(|bytes| self.deserialize(&bytes, options.raw)))
        }

        fn read_multi_entries(&self, keys: &[String], options: &MergedOptions) -> Result<HashMap<String, Entry>> {
            if keys.is_empty() {
                return Ok(HashMap::new());
            }
            let mut results = HashMap::with_capacity(keys.len());
            match &self.backend {
                RedisBackend::Ring { ring, nodes, .. } => {
                    let mut grouped: HashMap<&str, Vec<&str>> = HashMap::new();
                    for key in keys {
                        grouped.entry(ring.node_str(key)).or_default().push(key.as_str());
                    }
                    for (url, subset) in grouped {
                        let pool = &nodes[url];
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
                }
                RedisBackend::Cluster(cluster) => {
                    let values: Vec<Option<Vec<u8>>> = failsafe_any("read_multi_entries", "{}", Vec::new(), self.error_handler(), || {
                        cluster.with_conn(|c| {
                            let mut pipe = cluster_pipe();
                            for k in keys {
                                pipe.cmd("GET").arg(k.as_str());
                            }
                            pipe.query(c).map_err(redis_err)
                        })
                    })?;
                    for (k, maybe_bytes) in keys.iter().zip(values) {
                        if let Some(bytes) = maybe_bytes
                            && let Some(entry) = self.deserialize(&bytes, options.raw)
                        {
                            results.insert(k.clone(), entry);
                        }
                    }
                }
            }
            Ok(results)
        }

        fn write_entry(&self, key: &str, entry: Entry, options: &MergedOptions) -> Result<bool> {
            let payload = self.serialize(&entry, options)?;
            let px_ms = compute_px_ms(options);
            failsafe_any("write_entry", "false", false, self.error_handler(), || {
                let mut cmd = redis::cmd("SET");
                cmd.arg(key).arg(payload.as_slice());
                if options.unless_exist {
                    cmd.arg("NX");
                }
                if let Some(ms) = px_ms {
                    cmd.arg("PX").arg(ms);
                }
                let resp: Option<String> = match &self.backend {
                    RedisBackend::Ring { ring, nodes, .. } => nodes[ring.node_str(key)].with_conn(|c| cmd.query(c).map_err(redis_err))?,
                    RedisBackend::Cluster(cluster) => cluster.with_conn(|c| cmd.query(c).map_err(redis_err))?,
                };
                Ok(resp.as_deref() == Some("OK"))
            })
        }

        fn write_multi_entries(&self, entries: Vec<(String, Entry)>, options: &MergedOptions) -> Result<bool> {
            if entries.is_empty() {
                return Ok(true);
            }
            let px_ms = compute_px_ms(options);
            match &self.backend {
                RedisBackend::Ring { ring, nodes, .. } => {
                    let mut grouped: HashMap<String, Vec<(String, Vec<u8>)>> = HashMap::new();
                    for (key, entry) in entries {
                        let payload = self.serialize(&entry, options)?;
                        let url = ring.node_str(&key).to_string();
                        grouped.entry(url).or_default().push((key, payload));
                    }

                    let mut all_ok = true;
                    for (url, batch) in grouped {
                        let pool = &nodes[&url];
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
                                let replies: Vec<Option<String>> = pipe.query(c).map_err(redis_err)?;
                                Ok(replies.iter().all(|r| r.as_deref() == Some("OK")))
                            })
                        })?;
                        if !ok {
                            all_ok = false;
                        }
                    }
                    Ok(all_ok)
                }
                RedisBackend::Cluster(cluster) => {
                    let mut serialized = Vec::with_capacity(entries.len());
                    for (key, entry) in entries {
                        serialized.push((key, self.serialize(&entry, options)?));
                    }
                    failsafe_any("write_multi_entries", "false", false, self.error_handler(), || {
                        cluster.with_conn(|c| {
                            let mut pipe = cluster_pipe();
                            for (key, payload) in &serialized {
                                let cmd = pipe.cmd("SET").arg(key.as_str()).arg(payload.as_slice());
                                if options.unless_exist {
                                    cmd.arg("NX");
                                }
                                if let Some(ms) = px_ms {
                                    cmd.arg("PX").arg(ms);
                                }
                            }
                            let replies: Vec<Option<String>> = pipe.query(c).map_err(redis_err)?;
                            Ok(replies.iter().all(|r| r.as_deref() == Some("OK")))
                        })
                    })
                }
            }
        }

        fn delete_entry(&self, key: &str, _options: &MergedOptions) -> Result<bool> {
            failsafe_any("delete_entry", "false", false, self.error_handler(), || {
                let count: usize = match &self.backend {
                    RedisBackend::Ring { ring, nodes, .. } => {
                        nodes[ring.node_str(key)].with_conn(|c| redis::cmd("UNLINK").arg(key).query(c).map_err(redis_err))?
                    }
                    RedisBackend::Cluster(cluster) => cluster.with_conn(|c| redis::cmd("UNLINK").arg(key).query(c).map_err(redis_err))?,
                };
                Ok(count == 1)
            })
        }

        fn delete_multi_entries(&self, keys: &[String], _options: &MergedOptions) -> Result<usize> {
            if keys.is_empty() {
                return Ok(0);
            }
            match &self.backend {
                RedisBackend::Ring { ring, nodes, .. } => {
                    let mut grouped: HashMap<&str, Vec<&str>> = HashMap::new();
                    for key in keys {
                        grouped.entry(ring.node_str(key)).or_default().push(key.as_str());
                    }

                    let mut total = 0;
                    for (url, subset) in grouped {
                        let pool = &nodes[url];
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
                RedisBackend::Cluster(cluster) => failsafe_any("delete_multi_entries", "0", 0, self.error_handler(), || {
                    cluster.with_conn(|c| {
                        let mut pipe = cluster_pipe();
                        for k in keys {
                            pipe.cmd("UNLINK").arg(k.as_str());
                        }
                        let counts: Vec<usize> = pipe.query(c).map_err(redis_err)?;
                        Ok(counts.into_iter().sum())
                    })
                }),
            }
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
                match &self.backend {
                    RedisBackend::Ring { nodes, node_order, .. } => {
                        for url in node_order {
                            nodes[url].with_conn(|c| redis::cmd("FLUSHDB").query::<()>(c).map_err(redis_err))?;
                        }
                    }
                    RedisBackend::Cluster(cluster) => {
                        cluster.with_conn(|c| {
                            let _ = c
                                .route_command(
                                    &redis::cmd("FLUSHDB"),
                                    RoutingInfo::MultiNode((MultipleNodeRoutingInfo::AllMasters, Some(ResponsePolicy::AllSucceeded))),
                                )
                                .map_err(redis_err)?;
                            Ok(())
                        })?;
                    }
                }
                Ok(())
            })
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    fn redis_value_to_string(val: &redis::Value) -> Option<String> {
        match val {
            redis::Value::SimpleString(s) => Some(s.clone()),
            redis::Value::BulkString(b) => Some(String::from_utf8_lossy(b).into_owned()),
            _ => None,
        }
    }

    fn parse_host_port(addr: &str) -> Option<(String, u16)> {
        let trimmed = addr.trim();
        let (host, port_str) = trimmed.rsplit_once(':')?;
        let port = port_str.parse::<u16>().ok()?;
        let host = host.trim_start_matches('[').trim_end_matches(']').to_string();
        Some((host, port))
    }

    fn cluster_primary_addresses(conn: &mut ClusterConnection) -> Result<Vec<(String, u16)>> {
        let val = conn.route_command(&redis::cmd("PING"), RoutingInfo::MultiNode((MultipleNodeRoutingInfo::AllMasters, None))).map_err(redis_err)?;
        let mut addrs = Vec::new();
        if let redis::Value::Map(entries) = val {
            for (addr_val, _) in entries {
                if let Some(s) = redis_value_to_string(&addr_val)
                    && let Some(hp) = parse_host_port(&s)
                {
                    addrs.push(hp);
                }
            }
        }
        Ok(addrs)
    }

    impl From<RedisCacheStore> for Store {
        fn from(store: RedisCacheStore) -> Self {
            store.into_store()
        }
    }

    fn compute_px_ms(options: &MergedOptions) -> Option<u64> {
        padded_ttl_secs(options).map(|secs| (1000.0 * secs).ceil() as u64)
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
    // r2d2 pooled Redis Cluster connection (`CLUSTER SLOTS` + `MOVED`/`ASK`)
    // -----------------------------------------------------------------------

    struct ManagedClusterConn {
        conn: ClusterConnection,
        broken: bool,
    }

    struct ClusterConnectionManager {
        client: ClusterClient,
        read_timeout: Duration,
        write_timeout: Duration,
    }

    impl r2d2::ManageConnection for ClusterConnectionManager {
        type Connection = ManagedClusterConn;
        type Error = Error;

        fn connect(&self) -> Result<Self::Connection> {
            let conn = self.client.get_connection().map_err(redis_err)?;
            let _ = conn.set_read_timeout(Some(self.read_timeout));
            let _ = conn.set_write_timeout(Some(self.write_timeout));
            Ok(ManagedClusterConn { conn, broken: false })
        }

        fn is_valid(&self, conn: &mut Self::Connection) -> Result<()> {
            let _ = conn.conn.route_command(&redis::cmd("PING"), RoutingInfo::SingleNode(SingleNodeRoutingInfo::RandomPrimary)).map_err(redis_err)?;
            Ok(())
        }

        fn has_broken(&self, conn: &mut Self::Connection) -> bool {
            conn.broken
        }
    }

    struct RedisClusterPool {
        pool: r2d2::Pool<ClusterConnectionManager>,
        expire_nx: AtomicU8,
    }

    impl RedisClusterPool {
        fn new(urls: Vec<String>, cfg: &RedisCacheConfig) -> Result<Self> {
            let client = ClusterClientBuilder::new(urls)
                .connection_timeout(cfg.connect_timeout)
                .response_timeout(cfg.read_timeout.max(cfg.write_timeout))
                .build()
                .map_err(|e| Error::Cache(CacheError::Configuration(format!("invalid Redis Cluster config: {e}"))))?;
            let manager = ClusterConnectionManager { client, read_timeout: cfg.read_timeout, write_timeout: cfg.write_timeout };
            Ok(Self { pool: build_r2d2_pool(manager, cfg.pool_size, cfg.pool_timeout, false), expire_nx: AtomicU8::new(EXPIRE_NX_UNKNOWN) })
        }

        fn supports_expire_nx_on(&self, conn: &mut ClusterConnection) -> bool {
            match self.expire_nx.load(Ordering::Relaxed) {
                EXPIRE_NX_SUPPORTED => return true,
                EXPIRE_NX_UNSUPPORTED => return false,
                _ => {}
            }
            if let Ok(val) = conn.route_command(&redis::cmd("INFO").arg("server").clone(), RoutingInfo::SingleNode(SingleNodeRoutingInfo::RandomPrimary))
                && let Some(info) = redis_value_to_string(&val)
                && let Some((major, _, _)) = parse_redis_version(&info)
            {
                let supported = major >= 7;
                self.expire_nx.store(if supported { EXPIRE_NX_SUPPORTED } else { EXPIRE_NX_UNSUPPORTED }, Ordering::Relaxed);
                return supported;
            }
            false
        }

        fn with_conn<T>(&self, op: impl FnOnce(&mut ClusterConnection) -> Result<T>) -> Result<T> {
            let mut managed = self.pool.get().map_err(|e| Error::Cache(CacheError::Store(format!("Redis cluster pool error: {e}"))))?;
            let outcome = op(&mut managed.conn);
            if outcome.is_err() {
                managed.broken = true;
            }
            outcome
        }
    }

    // -----------------------------------------------------------------------
    // r2d2 pooled Redis connection per node (with Sentinel support)
    // -----------------------------------------------------------------------

    struct ManagedRedisConn {
        conn: redis::Connection,
        broken: bool,
    }

    struct RedisConnectionManager {
        url: String,
        sentinels: Vec<String>,
        sentinel_service_name: String,
        connect_timeout: Duration,
        read_timeout: Duration,
        write_timeout: Duration,
    }

    impl r2d2::ManageConnection for RedisConnectionManager {
        type Connection = ManagedRedisConn;
        type Error = Error;

        fn connect(&self) -> Result<Self::Connection> {
            Ok(ManagedRedisConn { conn: self.open_connection()?, broken: false })
        }

        fn is_valid(&self, conn: &mut Self::Connection) -> Result<()> {
            let _: String = redis::cmd("PING").query(&mut conn.conn).map_err(redis_err)?;
            Ok(())
        }

        fn has_broken(&self, conn: &mut Self::Connection) -> bool {
            conn.broken
        }
    }

    struct RedisNodePool {
        pool: r2d2::Pool<RedisConnectionManager>,
        expire_nx: AtomicU8,
    }

    impl RedisNodePool {
        fn new(url: String, cfg: &RedisCacheConfig) -> Self {
            let manager = RedisConnectionManager {
                url,
                sentinels: cfg.sentinels.clone(),
                sentinel_service_name: cfg.effective_sentinel_service_name(),
                connect_timeout: cfg.connect_timeout,
                read_timeout: cfg.read_timeout,
                write_timeout: cfg.write_timeout,
            };
            Self { pool: build_r2d2_pool(manager, cfg.pool_size, cfg.pool_timeout, false), expire_nx: AtomicU8::new(EXPIRE_NX_UNKNOWN) }
        }

        /// Probes `EXPIRE ... NX` support (Redis 7+) on an already-checked-out connection
        /// so `pool_size: 1` never deadlocks on a nested checkout and transient errors are
        /// not permanently cached.
        fn supports_expire_nx_on(&self, conn: &mut redis::Connection) -> bool {
            match self.expire_nx.load(Ordering::Relaxed) {
                EXPIRE_NX_SUPPORTED => return true,
                EXPIRE_NX_UNSUPPORTED => return false,
                _ => {}
            }
            if let Ok(info) = redis::cmd("INFO").arg("server").query::<String>(conn)
                && let Some((major, _, _)) = parse_redis_version(&info)
            {
                let supported = major >= 7;
                self.expire_nx.store(if supported { EXPIRE_NX_SUPPORTED } else { EXPIRE_NX_UNSUPPORTED }, Ordering::Relaxed);
                return supported;
            }
            false
        }

        fn with_conn<T>(&self, op: impl FnOnce(&mut redis::Connection) -> Result<T>) -> Result<T> {
            let mut managed = self.pool.get().map_err(|e| Error::Cache(CacheError::Store(format!("Redis pool error: {e}"))))?;
            let outcome = op(&mut managed.conn);
            if outcome.is_err() {
                managed.broken = true;
            }
            outcome
        }
    }

    impl RedisConnectionManager {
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
