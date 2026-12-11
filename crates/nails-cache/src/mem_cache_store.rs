//! Memcached cache store (`ActiveSupport::Cache::MemCacheStore`).
//!
//! Backed by the `memcache` crate (`r2d2` connection pooling, binary/ASCII
//! protocols, TCP/Unix/UDP transports, and SASL PLAIN authentication) with
//! Maglev consistent-hash clustering, dead-server failover, Rails key escaping,
//! `+5 min` `race_condition_ttl` padding, `LocalCache`, and failsafe handling.

use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use memcache::{Client, CommandError, ConnectionManager, MemcacheError};
use nails::cache::backend::{CacheStore, deserialize_entry, next_local_cache_id, padded_ttl_secs, serialize_entry};
use nails::cache::{CacheError, Entry, MAX_KEY_SIZE, MergedOptions, Store, StoreOptions, truncate_key};
use nails::error::{Error, Result};
use url::Url;

use crate::maglev_hash::MaglevHash;
use crate::pool::{
    DEFAULT_POOL_SIZE, DEFAULT_POOL_TIMEOUT, DEFAULT_SOCKET_TIMEOUT, ErrorHandler, PoolConfig, build_r2d2_pool, default_store_error_handler, failsafe_any,
    redact_url, unique_redacted_key,
};

/// Default Memcached address when none is configured (`127.0.0.1:11211`).
pub const DEFAULT_MEMCACHE_SERVER: &str = "127.0.0.1:11211";
/// Default backoff before retrying a failed Memcached server (60s).
pub const DEFAULT_DOWN_RETRY_DELAY: Duration = Duration::from_secs(60);

/// Memcached treats expiration values > 30 days as Unix timestamps rather than relative seconds.
const MAX_RELATIVE_TTL_SECS: u64 = 30 * 24 * 3600;
const STATUS_ITEM_NOT_STORED: u16 = 0x0005;
const STATUS_INCR_DECR_NON_NUMERIC: u16 = 0x0006;

/// Configuration for [`MemCacheStore`].
#[derive(Clone)]
pub struct MemCacheConfig {
    /// One or more Memcached server addresses (`"host"`, `"host:port"`, or `"memcache://..."`).
    /// When empty, falls back to `MEMCACHE_SERVERS` or `"127.0.0.1:11211"`.
    pub servers: Vec<String>,
    /// Optional SASL PLAIN username.
    pub username: Option<String>,
    /// Optional SASL PLAIN password.
    pub password: Option<String>,
    /// Connection pool size per server (default `5`).
    pub pool_size: usize,
    /// Maximum wait to borrow a pooled connection (default `5s`).
    pub pool_timeout: Duration,
    /// Socket connect timeout (default `1s`).
    pub connect_timeout: Duration,
    /// Socket read timeout (default `1s`).
    pub read_timeout: Duration,
    /// Socket write timeout (default `1s`).
    pub write_timeout: Duration,
    /// Cooldown before retrying a downed server (default `60s`).
    pub down_retry_delay: Duration,
    /// Base `ActiveSupport::Cache::Store` options.
    pub store_options: StoreOptions,
    /// Failsafe error handler (defaults to logging via `nails::log`).
    pub error_handler: Option<ErrorHandler>,
}

impl fmt::Debug for MemCacheConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let servers: Vec<String> = self.servers.iter().map(|s| redact_url(s)).collect();
        f.debug_struct("MemCacheConfig")
            .field("servers", &servers)
            .field("username", &self.username)
            .field("pool_size", &self.pool_size)
            .field("pool_timeout", &self.pool_timeout)
            .field("connect_timeout", &self.connect_timeout)
            .field("read_timeout", &self.read_timeout)
            .field("write_timeout", &self.write_timeout)
            .field("down_retry_delay", &self.down_retry_delay)
            .field("store_options", &self.store_options)
            .finish_non_exhaustive()
    }
}

impl Default for MemCacheConfig {
    fn default() -> Self {
        let store_options = StoreOptions { max_key_size: Some(MAX_KEY_SIZE), ..StoreOptions::default() };
        Self {
            servers: Vec::new(),
            username: None,
            password: None,
            pool_size: DEFAULT_POOL_SIZE,
            pool_timeout: DEFAULT_POOL_TIMEOUT,
            connect_timeout: DEFAULT_SOCKET_TIMEOUT,
            read_timeout: DEFAULT_SOCKET_TIMEOUT,
            write_timeout: DEFAULT_SOCKET_TIMEOUT,
            down_retry_delay: DEFAULT_DOWN_RETRY_DELAY,
            store_options,
            error_handler: Some(default_store_error_handler("MemCacheStore")),
        }
    }
}

impl MemCacheConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn server(&mut self, addr: impl Into<String>) -> &mut Self {
        self.servers = vec![addr.into()];
        self
    }

    pub fn servers(&mut self, addrs: impl IntoIterator<Item = impl Into<String>>) -> &mut Self {
        self.servers = addrs.into_iter().map(Into::into).collect();
        self
    }

    pub fn credentials(&mut self, username: impl Into<String>, password: impl Into<String>) -> &mut Self {
        self.username = Some(username.into());
        self.password = Some(password.into());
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

    pub fn down_retry_delay(&mut self, delay: Duration) -> &mut Self {
        self.down_retry_delay = delay;
        self
    }

    pub fn error_handler(&mut self, handler: Option<ErrorHandler>) -> &mut Self {
        self.error_handler = handler;
        self
    }

    pub(crate) fn apply_pool(&mut self, pool: &PoolConfig) {
        self.pool_size = pool.pool_size.max(1);
        self.pool_timeout = pool.pool_timeout;
        self.connect_timeout = pool.connect_timeout;
        self.read_timeout = pool.read_timeout;
        self.write_timeout = pool.write_timeout;
    }

    pub fn effective_servers(&self) -> Vec<String> {
        let raw = if !self.servers.is_empty() {
            self.servers.clone()
        } else if let Ok(env_servers) = std::env::var("MEMCACHE_SERVERS")
            && !env_servers.trim().is_empty()
        {
            env_servers.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect()
        } else {
            vec![DEFAULT_MEMCACHE_SERVER.to_string()]
        };
        raw.into_iter().map(|s| normalize_server_addr(&s)).collect()
    }
}

fn normalize_server_addr(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.contains("://") {
        return trimmed.to_string();
    }
    if trimmed.contains(':') { trimmed.to_string() } else { format!("{trimmed}:11211") }
}

fn build_server_url(addr: &str, cfg: &MemCacheConfig) -> Result<Url> {
    let raw = if addr.contains("://") { addr.to_string() } else { format!("memcache://{addr}") };
    let mut url = Url::parse(&raw).map_err(|e| Error::Cache(CacheError::Configuration(format!("invalid Memcached server {:?}: {e}", redact_url(addr)))))?;
    if let (Some(user), Some(pass)) = (&cfg.username, &cfg.password) {
        let _ = url.set_username(user);
        let _ = url.set_password(Some(pass));
    }
    let timeout_secs = cfg.read_timeout.max(cfg.write_timeout).as_secs_f64();
    let has_timeout = url.query_pairs().any(|(k, _)| k == "timeout");
    if !has_timeout {
        url.query_pairs_mut().append_pair("timeout", &format!("{timeout_secs}"));
    }
    Ok(url)
}

fn memcache_err(err: MemcacheError) -> Error {
    Error::Cache(CacheError::Store(format!("Memcached error: {err}")))
}

#[derive(Clone, Copy, Debug, Default)]
enum NodeHealth {
    #[default]
    Healthy,
    DownUntil(Instant),
}

impl NodeHealth {
    fn is_down(&mut self, now: Instant) -> bool {
        match *self {
            Self::Healthy => false,
            Self::DownUntil(until) if now < until => true,
            Self::DownUntil(_) => {
                *self = Self::Healthy;
                false
            }
        }
    }
}

struct ServerNode {
    addr: String,
    client: Client,
    down_retry_delay: Duration,
    health: Mutex<NodeHealth>,
}

impl ServerNode {
    fn new(addr: String, cfg: &MemCacheConfig) -> Result<Self> {
        let url = build_server_url(&addr, cfg)?;
        let pool = build_r2d2_pool(ConnectionManager::new(url), cfg.pool_size, cfg.pool_timeout, true);
        let client = Client::with_pool(pool).map_err(memcache_err)?;
        Ok(Self { addr, client, down_retry_delay: cfg.down_retry_delay, health: Mutex::new(NodeHealth::Healthy) })
    }

    fn is_down(&self) -> bool {
        self.health.lock().unwrap_or_else(std::sync::PoisonError::into_inner).is_down(Instant::now())
    }

    fn run<T>(&self, op: impl FnOnce(&Client) -> std::result::Result<T, MemcacheError>) -> Result<T> {
        match op(&self.client) {
            Ok(v) => {
                *self.health.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = NodeHealth::Healthy;
                Ok(v)
            }
            Err(err) => {
                if matches!(err, MemcacheError::IOError(_) | MemcacheError::PoolError(_)) {
                    *self.health.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = NodeHealth::DownUntil(Instant::now() + self.down_retry_delay);
                }
                Err(memcache_err(err))
            }
        }
    }
}

/// Memcached cache store (`ActiveSupport::Cache::MemCacheStore`).
pub struct MemCacheStore {
    config: MemCacheConfig,
    ring: MaglevHash,
    nodes: HashMap<String, Arc<ServerNode>>,
    server_order: Vec<String>,
    local_cache_id: u64,
}

impl MemCacheStore {
    pub fn new(config: MemCacheConfig) -> Result<Self> {
        let servers = config.effective_servers();
        if servers.is_empty() {
            return Err(Error::Cache(CacheError::Configuration("MemCacheStore requires at least one server".into())));
        }
        let ring = MaglevHash::new(servers.clone())?;
        let mut nodes = HashMap::with_capacity(servers.len());
        for addr in &servers {
            nodes.insert(addr.clone(), Arc::new(ServerNode::new(addr.clone(), &config)?));
        }
        Ok(Self { config, ring, nodes, server_order: servers, local_cache_id: next_local_cache_id() })
    }

    pub fn into_store(self) -> Store {
        Store::new(Arc::new(self))
    }

    pub fn config(&self) -> &MemCacheConfig {
        &self.config
    }

    /// Returns Memcached server statistics (`MemCacheStore#stats`) keyed by credential-redacted server address.
    pub fn stats(&self) -> Result<BTreeMap<String, BTreeMap<String, String>>> {
        let mut out = BTreeMap::new();
        for addr in &self.server_order {
            let entries = self.nodes[addr].run(Client::stats)?;
            let mut merged = BTreeMap::new();
            for (_url, map) in entries {
                merged.extend(map);
            }
            let key = unique_redacted_key(&out, addr);
            out.insert(key, merged);
        }
        Ok(out)
    }

    fn error_handler(&self) -> Option<&ErrorHandler> {
        self.config.error_handler.as_ref()
    }

    fn node_for_key(&self, key: &str) -> &Arc<ServerNode> {
        let primary = self.ring.node_str(key);
        let node = &self.nodes[primary];
        if !node.is_down() || self.server_order.len() == 1 {
            return node;
        }
        for candidate in &self.server_order {
            let n = &self.nodes[candidate];
            if !n.is_down() {
                return n;
            }
        }
        node
    }

    fn serialize(&self, entry: &Entry, options: &MergedOptions) -> Result<Vec<u8>> {
        serialize_entry(&self.config.store_options, entry, options)
    }

    fn deserialize(&self, payload: &[u8], raw: bool) -> Option<Entry> {
        deserialize_entry(&self.config.store_options, payload, raw)
    }

    fn run_per_server<V: Sync, R: Send>(&self, grouped: HashMap<&str, Vec<V>>, op: impl Fn(&ServerNode, &[V]) -> Result<R> + Sync) -> Result<Vec<R>> {
        if grouped.len() <= 1 {
            return grouped.into_iter().map(|(addr, batch)| op(&self.nodes[addr], &batch)).collect();
        }
        let op = &op;
        std::thread::scope(|scope| {
            let handles: Vec<_> = grouped
                .iter()
                .map(|(&addr, batch)| {
                    let node = &self.nodes[addr];
                    scope.spawn(move || op(node, batch))
                })
                .collect();
            let mut out = Vec::with_capacity(handles.len());
            for h in handles {
                out.push(h.join().map_err(|_| Error::Cache(CacheError::Store("Memcached worker thread panicked".into())))??);
            }
            Ok(out)
        })
    }
}

fn write_one(c: &Client, key: &str, payload: &[u8], ttl: u32, unless_exist: bool) -> std::result::Result<bool, MemcacheError> {
    let res = if unless_exist { c.add(key, payload, ttl) } else { c.set(key, payload, ttl) };
    match res {
        Ok(()) => Ok(true),
        Err(MemcacheError::CommandError(CommandError::KeyExists | CommandError::Unknown(STATUS_ITEM_NOT_STORED))) => Ok(false),
        Err(err) => Err(err),
    }
}

impl CacheStore for MemCacheStore {
    fn store_name(&self) -> &'static str {
        "ActiveSupport::Cache::MemCacheStore"
    }

    fn store_options(&self) -> &StoreOptions {
        &self.config.store_options
    }

    fn local_cache_id(&self) -> Option<u64> {
        Some(self.local_cache_id)
    }

    /// Escapes `[\x00-\x20%\x7F-\xFF]` as uppercase `%XX`, then truncates to `max_key_size`.
    fn normalize_key_for_store(&self, key: String, _options: &MergedOptions) -> String {
        truncate_key(escape_memcache_key(&key), self.config.store_options.max_key_size)
    }

    fn read_entry(&self, key: &str, options: &MergedOptions) -> Result<Option<Entry>> {
        let raw = failsafe_any("read_entry", "None", None, self.error_handler(), || self.node_for_key(key).run(|c| c.get::<Vec<u8>>(key)))?;
        Ok(raw.and_then(|bytes| self.deserialize(&bytes, options.raw)))
    }

    fn write_entry(&self, key: &str, entry: Entry, options: &MergedOptions) -> Result<bool> {
        let payload = self.serialize(&entry, options)?;
        let ttl = memcache_ttl(options);
        failsafe_any("write_entry", "false", false, self.error_handler(), || {
            self.node_for_key(key).run(|c| write_one(c, key, &payload, ttl, options.unless_exist))
        })
    }

    fn read_multi_entries(&self, keys: &[String], options: &MergedOptions) -> Result<HashMap<String, Entry>> {
        if keys.is_empty() {
            return Ok(HashMap::new());
        }
        let mut grouped: HashMap<&str, Vec<&str>> = HashMap::new();
        for key in keys {
            grouped.entry(self.node_for_key(key).addr.as_str()).or_default().push(key.as_str());
        }

        let batches = self.run_per_server(grouped, |node, batch| {
            failsafe_any("read_multi_entries", "{}", HashMap::new(), self.error_handler(), || node.run(|c| c.gets::<Vec<u8>>(batch)))
        })?;
        let mut results = HashMap::with_capacity(keys.len());
        for fetched in batches {
            for (k, val_bytes) in fetched {
                if let Some(entry) = self.deserialize(&val_bytes, options.raw) {
                    results.insert(k, entry);
                }
            }
        }
        Ok(results)
    }

    fn write_multi_entries(&self, entries: Vec<(String, Entry)>, options: &MergedOptions) -> Result<bool> {
        if entries.is_empty() {
            return Ok(true);
        }
        let ttl = memcache_ttl(options);
        let mut grouped: HashMap<&str, Vec<(String, Vec<u8>)>> = HashMap::new();
        for (key, entry) in entries {
            let payload = self.serialize(&entry, options)?;
            let addr = self.node_for_key(&key).addr.as_str();
            grouped.entry(addr).or_default().push((key, payload));
        }

        let outcomes = self.run_per_server(grouped, |node, batch| {
            let mut all_written = true;
            for (key, payload) in batch {
                let mut transport_err = false;
                let ok = failsafe_any("write_multi_entries", "false", false, self.error_handler(), || {
                    match node.run(|c| write_one(c, key, payload, ttl, options.unless_exist)) {
                        Ok(written) => Ok(written),
                        Err(err) => {
                            if node.is_down() {
                                transport_err = true;
                            }
                            Err(err)
                        }
                    }
                })?;
                all_written &= ok;
                if transport_err {
                    break;
                }
            }
            Ok(all_written)
        })?;
        Ok(outcomes.into_iter().all(|ok| ok))
    }

    fn delete_entry(&self, key: &str, _options: &MergedOptions) -> Result<bool> {
        failsafe_any("delete_entry", "false", false, self.error_handler(), || self.node_for_key(key).run(|c| c.delete(key)))
    }

    fn delete_multi_entries(&self, keys: &[String], _options: &MergedOptions) -> Result<usize> {
        if keys.is_empty() {
            return Ok(0);
        }
        let mut grouped: HashMap<&str, Vec<&str>> = HashMap::new();
        for key in keys {
            grouped.entry(self.node_for_key(key).addr.as_str()).or_default().push(key.as_str());
        }

        let counts = self.run_per_server(grouped, |node, batch| {
            failsafe_any("delete_multi_entries", "0", 0, self.error_handler(), || {
                node.run(|c| {
                    let mut count = 0usize;
                    for k in batch {
                        if c.delete(k)? {
                            count += 1;
                        }
                    }
                    Ok(count)
                })
            })
        })?;
        Ok(counts.into_iter().sum())
    }

    fn increment_entry(&self, key: &str, amount: i64, _version: Option<&str>, options: &MergedOptions) -> Result<Option<i64>> {
        if amount < 0 {
            return self.decrement_entry(key, amount.saturating_neg(), None, options);
        }
        let delta = amount as u64;
        let ttl = memcache_ttl_raw(options.expires_in);
        failsafe_any("increment", "None", None, self.error_handler(), || {
            self.node_for_key(key).run(|c| {
                // `memcache::Client::increment` initializes missing keys to 0 with TTL 0;
                // `add` first matches Rails' `initial: amount, expires_in: ttl` atomically.
                match c.add(key, delta.to_string().as_bytes(), ttl) {
                    Ok(()) => Ok(Some(delta as i64)),
                    Err(MemcacheError::CommandError(CommandError::KeyExists | CommandError::Unknown(STATUS_ITEM_NOT_STORED))) => {
                        match c.increment(key, delta) {
                            // If the key vanished between `add` and `increment`, `memcache`
                            // creates it with initial 0 and TTL 0 (impossible for an existing
                            // counter when `delta > 0`). Repair value and expiration.
                            Ok(0) if delta > 0 => {
                                c.set(key, delta.to_string().as_bytes(), ttl)?;
                                Ok(Some(delta as i64))
                            }
                            Ok(n) => Ok(Some(n as i64)),
                            Err(MemcacheError::CommandError(CommandError::KeyNotFound | CommandError::Unknown(STATUS_INCR_DECR_NON_NUMERIC))) => Ok(None),
                            Err(err) => Err(err),
                        }
                    }
                    Err(err) => Err(err),
                }
            })
        })
    }

    fn decrement_entry(&self, key: &str, amount: i64, _version: Option<&str>, options: &MergedOptions) -> Result<Option<i64>> {
        if amount < 0 {
            return self.increment_entry(key, amount.saturating_neg(), None, options);
        }
        let delta = amount as u64;
        let ttl = memcache_ttl_raw(options.expires_in);
        failsafe_any("decrement", "None", None, self.error_handler(), || {
            self.node_for_key(key).run(|c| match c.add(key, b"0".as_slice(), ttl) {
                Ok(()) => Ok(Some(0)),
                Err(MemcacheError::CommandError(CommandError::KeyExists | CommandError::Unknown(STATUS_ITEM_NOT_STORED))) => match c.decrement(key, delta) {
                    Ok(n) => Ok(Some(n as i64)),
                    Err(MemcacheError::CommandError(CommandError::KeyNotFound | CommandError::Unknown(STATUS_INCR_DECR_NON_NUMERIC))) => Ok(None),
                    Err(err) => Err(err),
                },
                Err(err) => Err(err),
            })
        })
    }

    fn clear_entries(&self, _options: &MergedOptions) -> Result<()> {
        for addr in &self.server_order {
            failsafe_any("clear", "()", (), self.error_handler(), || self.nodes[addr].run(Client::flush))?;
        }
        Ok(())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl From<MemCacheStore> for Store {
    fn from(store: MemCacheStore) -> Self {
        store.into_store()
    }
}

/// Escapes `[\x00-\x20%\x7F-\xFF]` as uppercase `%XX` (matching `MemCacheStore#normalize_key`).
pub fn escape_memcache_key(key: &str) -> String {
    let mut out = String::with_capacity(key.len());
    for byte in key.as_bytes() {
        if *byte <= 0x20 || *byte == b'%' || *byte >= 0x7F {
            use std::fmt::Write as _;
            let _ = write!(&mut out, "%{byte:02X}");
        } else {
            out.push(*byte as char);
        }
    }
    out
}

fn memcache_ttl(options: &MergedOptions) -> u32 {
    memcache_ttl_raw(padded_ttl_secs(options))
}

fn memcache_ttl_raw(expires_in: Option<f64>) -> u32 {
    let secs = expires_in.unwrap_or(0.0);
    if secs <= 0.0 {
        return 0;
    }
    let rounded = secs.ceil() as u64;
    if rounded > MAX_RELATIVE_TTL_SECS {
        let now = jiff::tz::Offset::UTC.to_timestamp(nails::now()).map_or(0, |ts| ts.as_second().max(0)) as u64;
        now.saturating_add(rounded).min(u64::from(u32::MAX)) as u32
    } else {
        rounded as u32
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escapes_memcache_keys_matching_rails() {
        assert_eq!(escape_memcache_key("simple/key:1"), "simple/key:1");
        assert_eq!(escape_memcache_key("hello world%20\n\x00"), "hello%20world%2520%0A%00");
        assert_eq!(escape_memcache_key("café"), "caf%C3%A9");
    }

    #[test]
    fn normalizes_server_addresses() {
        assert_eq!(normalize_server_addr("localhost"), "localhost:11211");
        assert_eq!(normalize_server_addr("10.0.0.1:11212"), "10.0.0.1:11212");
        assert_eq!(normalize_server_addr("memcache+unix:///tmp/mc.sock"), "memcache+unix:///tmp/mc.sock");
    }
}
