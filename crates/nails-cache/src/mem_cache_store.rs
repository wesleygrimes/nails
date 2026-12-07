//! Memcached cache store (`ActiveSupport::Cache::MemCacheStore`).
//!
//! Direct port of `activesupport/lib/active_support/cache/mem_cache_store.rb`
//! using a zero-dependency Memcached Binary Protocol client with connection
//! pooling, Maglev consistent-hash clustering, dead-server failover, optional
//! SASL PLAIN authentication, pipelined multi-key operations, and `LocalCache`.

use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use nails::cache::backend::{CacheStore, next_local_cache_id};
use nails::cache::{CacheError, Entry, MAX_KEY_SIZE, MergedOptions, Store, StoreOptions, truncate_key};
use nails::error::{Error, Result};

use crate::failsafe::{ErrorHandler, default_store_error_handler, failsafe_any};
use crate::maglev_hash::MaglevHash;

/// Default Memcached address when none is configured (`127.0.0.1:11211`).
pub const DEFAULT_MEMCACHE_SERVER: &str = "127.0.0.1:11211";
/// Default pool size (`ActiveSupport::Cache::Store::DEFAULT_POOL_OPTIONS`).
pub const DEFAULT_POOL_SIZE: usize = 5;
/// Default pool checkout timeout (5s).
pub const DEFAULT_POOL_TIMEOUT: Duration = Duration::from_secs(5);
/// Default socket timeout (1s).
pub const DEFAULT_SOCKET_TIMEOUT: Duration = Duration::from_secs(1);
/// Default backoff before retrying a failed Memcached server (60s).
pub const DEFAULT_DOWN_RETRY_DELAY: Duration = Duration::from_secs(60);

const REQ_MAGIC: u8 = 0x80;
const RES_MAGIC: u8 = 0x81;

const OP_GET: u8 = 0x00;
const OP_SET: u8 = 0x01;
const OP_ADD: u8 = 0x02;
const OP_DELETE: u8 = 0x04;
const OP_INCREMENT: u8 = 0x05;
const OP_DECREMENT: u8 = 0x06;
const OP_FLUSH: u8 = 0x08;
const OP_NOOP: u8 = 0x0A;
const OP_GETKQ: u8 = 0x0D;
const OP_STAT: u8 = 0x10;
const OP_SETQ: u8 = 0x11;
const OP_SASL_AUTH: u8 = 0x21;

const STATUS_OK: u16 = 0x0000;
const STATUS_KEY_NOT_FOUND: u16 = 0x0001;
const STATUS_KEY_EXISTS: u16 = 0x0002;
const STATUS_ITEM_NOT_STORED: u16 = 0x0005;
const STATUS_INCR_DECR_NON_NUMERIC: u16 = 0x0006;

/// Memcached treats expiration values > 30 days as Unix timestamps rather than relative seconds.
const MAX_RELATIVE_TTL_SECS: u64 = 30 * 24 * 3600;
/// Extra TTL added when `race_condition_ttl` is set (matching Rails `5.minutes`).
const RACE_CONDITION_TTL_PAD_SECS: f64 = 300.0;

/// Configuration for [`MemCacheStore`].
#[derive(Clone)]
pub struct MemCacheConfig {
    /// One or more Memcached server addresses (`"host"` or `"host:port"`).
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
        f.debug_struct("MemCacheConfig")
            .field("servers", &self.servers)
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

        raw.into_iter().map(|addr| normalize_server_addr(&addr)).collect()
    }
}

fn normalize_server_addr(addr: &str) -> String {
    let trimmed = addr.trim().strip_prefix("memcache://").or_else(|| addr.trim().strip_prefix("memcached://")).unwrap_or(addr.trim());
    if trimmed.contains(':') { trimmed.to_string() } else { format!("{trimmed}:11211") }
}

/// Memcached cache store (`ActiveSupport::Cache::MemCacheStore`).
pub struct MemCacheStore {
    config: MemCacheConfig,
    ring: MaglevHash,
    pools: HashMap<String, Arc<ServerPool>>,
    server_order: Vec<String>,
    local_cache_id: u64,
}

impl MemCacheStore {
    pub fn new(config: MemCacheConfig) -> Result<Self> {
        let mut config = config;
        if config.store_options.max_key_size.is_none() {
            config.store_options.max_key_size = Some(MAX_KEY_SIZE);
        }
        let servers = config.effective_servers();
        let ring = MaglevHash::new(servers.iter().cloned())?;
        let mut pools = HashMap::with_capacity(servers.len());
        for addr in &servers {
            pools.insert(addr.clone(), Arc::new(ServerPool::new(addr.clone(), &config)));
        }
        Ok(Self { config, ring, pools, server_order: servers, local_cache_id: next_local_cache_id() })
    }

    /// Convenience constructor for one or more Memcached addresses.
    pub fn connect(servers: impl IntoIterator<Item = impl Into<String>>) -> Result<Self> {
        let mut cfg = MemCacheConfig::new();
        cfg.servers(servers);
        Self::new(cfg)
    }

    pub fn into_store(self) -> Store {
        Store::new(Arc::new(self))
    }

    pub fn config(&self) -> &MemCacheConfig {
        &self.config
    }

    /// Returns Memcached server statistics (`MemCacheStore#stats`) keyed by server address.
    pub fn stats(&self) -> Result<BTreeMap<String, BTreeMap<String, String>>> {
        let mut out = BTreeMap::new();
        for addr in &self.server_order {
            let pool = &self.pools[addr];
            let server_stats = pool.with_conn(BinaryConn::stats)?;
            out.insert(addr.clone(), server_stats);
        }
        Ok(out)
    }

    fn error_handler(&self) -> Option<&ErrorHandler> {
        self.config.error_handler.as_ref()
    }

    fn pool_for_key(&self, key: &str) -> Result<&Arc<ServerPool>> {
        let primary = self.ring.node_str(key);
        let pool = &self.pools[primary];
        if !pool.is_marked_down() || self.server_order.len() == 1 {
            return Ok(pool);
        }
        // Failover to the first healthy server when the primary is marked down.
        for candidate in &self.server_order {
            let p = &self.pools[candidate];
            if !p.is_marked_down() {
                return Ok(p);
            }
        }
        Ok(pool)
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

    /// Escapes `[\x00-\x20%\x7F-\xFF]` as uppercase `%XX`, then truncates to `max_key_size`
    /// (`MemCacheStore#normalize_key`).
    fn normalize_key_for_store(&self, key: String, _options: &MergedOptions) -> String {
        let escaped = escape_memcache_key(&key);
        truncate_key(escaped, self.config.store_options.max_key_size)
    }

    fn read_entry(&self, key: &str, options: &MergedOptions) -> Result<Option<Entry>> {
        let raw = failsafe_any("read_entry", "None", None, self.error_handler(), || {
            let pool = self.pool_for_key(key)?;
            pool.with_conn(|c| c.get(key.as_bytes()))
        })?;
        Ok(raw.and_then(|bytes| self.deserialize(&bytes, options.raw)))
    }

    fn write_entry(&self, key: &str, entry: Entry, options: &MergedOptions) -> Result<bool> {
        let payload = self.serialize(&entry, options)?;
        let ttl = memcache_ttl(options);
        failsafe_any("write_entry", "false", false, self.error_handler(), || {
            let pool = self.pool_for_key(key)?;
            pool.with_conn(|c| if options.unless_exist { c.add(key.as_bytes(), &payload, ttl) } else { c.set(key.as_bytes(), &payload, ttl) })
        })
    }

    fn read_multi_entries(&self, keys: &[String], options: &MergedOptions) -> Result<HashMap<String, Entry>> {
        if keys.is_empty() {
            return Ok(HashMap::new());
        }
        let mut grouped: HashMap<&str, Vec<&[u8]>> = HashMap::new();
        for key in keys {
            let server = self.pool_for_key(key)?.addr.as_str();
            grouped.entry(server).or_default().push(key.as_bytes());
        }

        let mut results = HashMap::with_capacity(keys.len());
        for (addr, batch) in grouped {
            let pool = &self.pools[addr];
            let fetched = failsafe_any("read_multi_entries", "{}", HashMap::new(), self.error_handler(), || pool.with_conn(|c| c.get_multi(&batch)))?;
            for (k_bytes, val_bytes) in fetched {
                if let Some(entry) = self.deserialize(&val_bytes, options.raw) {
                    results.insert(String::from_utf8_lossy(&k_bytes).into_owned(), entry);
                }
            }
        }
        Ok(results)
    }

    fn write_multi_entries(&self, entries: Vec<(String, Entry)>, options: &MergedOptions) -> Result<bool> {
        if entries.is_empty() {
            return Ok(true);
        }
        if options.unless_exist {
            let mut all_ok = true;
            for (k, e) in entries {
                if !self.write_entry(&k, e, options)? {
                    all_ok = false;
                }
            }
            return Ok(all_ok);
        }

        type EntryBatch = Vec<(Vec<u8>, Vec<u8>)>;
        let ttl = memcache_ttl(options);
        let mut grouped: HashMap<String, EntryBatch> = HashMap::new();
        for (key, entry) in entries {
            let payload = self.serialize(&entry, options)?;
            let server = self.pool_for_key(&key)?.addr.clone();
            grouped.entry(server).or_default().push((key.into_bytes(), payload));
        }

        let mut all_ok = true;
        for (addr, batch) in grouped {
            let pool = &self.pools[&addr];
            let ok = failsafe_any("write_multi_entries", "false", false, self.error_handler(), || {
                pool.with_conn(|c| c.set_multi(&batch, ttl))?;
                Ok(true)
            })?;
            if !ok {
                all_ok = false;
            }
        }
        Ok(all_ok)
    }

    fn delete_entry(&self, key: &str, _options: &MergedOptions) -> Result<bool> {
        failsafe_any("delete_entry", "false", false, self.error_handler(), || {
            let pool = self.pool_for_key(key)?;
            pool.with_conn(|c| c.delete(key.as_bytes()))
        })
    }

    fn delete_multi_entries(&self, keys: &[String], _options: &MergedOptions) -> Result<usize> {
        if keys.is_empty() {
            return Ok(0);
        }
        let mut grouped: HashMap<&str, Vec<&[u8]>> = HashMap::new();
        for key in keys {
            let server = self.pool_for_key(key)?.addr.as_str();
            grouped.entry(server).or_default().push(key.as_bytes());
        }

        let mut total = 0;
        for (addr, batch) in grouped {
            let pool = &self.pools[addr];
            let deleted = failsafe_any("delete_multi_entries", "0", 0, self.error_handler(), || pool.with_conn(|c| c.delete_multi(&batch)))?;
            total += deleted;
        }
        Ok(total)
    }

    fn increment_entry(&self, key: &str, amount: i64, _version: Option<&str>, options: &MergedOptions) -> Result<Option<i64>> {
        if amount < 0 {
            return self.decrement_entry(key, amount.saturating_neg(), None, options);
        }
        let delta = amount as u64;
        let ttl = memcache_ttl_raw(options.expires_in);
        failsafe_any("increment", "None", None, self.error_handler(), || {
            let pool = self.pool_for_key(key)?;
            pool.with_conn(|c| c.incr(key.as_bytes(), delta, delta, ttl))
        })
    }

    fn decrement_entry(&self, key: &str, amount: i64, _version: Option<&str>, options: &MergedOptions) -> Result<Option<i64>> {
        if amount < 0 {
            return self.increment_entry(key, amount.saturating_neg(), None, options);
        }
        let delta = amount as u64;
        let ttl = memcache_ttl_raw(options.expires_in);
        failsafe_any("decrement", "None", None, self.error_handler(), || {
            let pool = self.pool_for_key(key)?;
            pool.with_conn(|c| c.decr(key.as_bytes(), delta, 0, ttl))
        })
    }

    fn clear_entries(&self, _options: &MergedOptions) -> Result<()> {
        for addr in &self.server_order {
            let pool = &self.pools[addr];
            failsafe_any("clear", "()", (), self.error_handler(), || pool.with_conn(BinaryConn::flush_all))?;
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
    let mut secs = options.expires_in.unwrap_or(0.0);
    if options.race_condition_ttl.is_some() && secs > 0.0 && !options.raw {
        secs += RACE_CONDITION_TTL_PAD_SECS;
    }
    memcache_ttl_raw(Some(secs))
}

fn memcache_ttl_raw(expires_in: Option<f64>) -> u32 {
    let secs = expires_in.unwrap_or(0.0);
    if secs <= 0.0 {
        return 0;
    }
    let rounded = secs.ceil() as u64;
    if rounded > MAX_RELATIVE_TTL_SECS {
        let now = nails::now().and_utc().timestamp().max(0) as u64;
        now.saturating_add(rounded).min(u64::from(u32::MAX)) as u32
    } else {
        rounded as u32
    }
}

// ---------------------------------------------------------------------------
// Per-server connection pool with dead-server cooldown
// ---------------------------------------------------------------------------

struct PoolInner {
    idle: Vec<BinaryConn>,
    checked_out: usize,
    down_until: Option<Instant>,
}

struct ServerPool {
    addr: String,
    max_size: usize,
    pool_timeout: Duration,
    connect_timeout: Duration,
    read_timeout: Duration,
    write_timeout: Duration,
    down_retry_delay: Duration,
    username: Option<String>,
    password: Option<String>,
    inner: Mutex<PoolInner>,
    available: Condvar,
}

impl ServerPool {
    fn new(addr: String, cfg: &MemCacheConfig) -> Self {
        Self {
            addr,
            max_size: cfg.pool_size.max(1),
            pool_timeout: cfg.pool_timeout,
            connect_timeout: cfg.connect_timeout,
            read_timeout: cfg.read_timeout,
            write_timeout: cfg.write_timeout,
            down_retry_delay: cfg.down_retry_delay,
            username: cfg.username.clone(),
            password: cfg.password.clone(),
            inner: Mutex::new(PoolInner { idle: Vec::new(), checked_out: 0, down_until: None }),
            available: Condvar::new(),
        }
    }

    fn is_marked_down(&self) -> bool {
        let inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.down_until.is_some_and(|until| Instant::now() < until)
    }

    fn mark_down(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.idle.clear();
        inner.down_until = Some(Instant::now() + self.down_retry_delay);
    }

    fn with_conn<T>(&self, op: impl FnOnce(&mut BinaryConn) -> Result<T>) -> Result<T> {
        let mut conn = self.checkout()?;
        let outcome = op(&mut conn);
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.checked_out = inner.checked_out.saturating_sub(1);
        match &outcome {
            Ok(_) => {
                inner.down_until = None;
                inner.idle.push(conn);
            }
            Err(Error::Cache(CacheError::Store(_))) => {
                inner.down_until = Some(Instant::now() + self.down_retry_delay);
            }
            Err(_) => {
                inner.idle.push(conn);
            }
        }
        self.available.notify_one();
        outcome
    }

    fn checkout(&self) -> Result<BinaryConn> {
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
                match BinaryConn::connect(
                    &self.addr,
                    self.connect_timeout,
                    self.read_timeout,
                    self.write_timeout,
                    self.username.as_deref(),
                    self.password.as_deref(),
                ) {
                    Ok(conn) => return Ok(conn),
                    Err(err) => {
                        let mut guard = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                        guard.checked_out = guard.checked_out.saturating_sub(1);
                        self.available.notify_one();
                        drop(guard);
                        self.mark_down();
                        return Err(err);
                    }
                }
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(Error::Cache(CacheError::Store(format!("MemCacheStore connection pool timed out for {}", self.addr))));
            }
            let (guard, timeout_res) = self.available.wait_timeout(inner, deadline - now).unwrap_or_else(std::sync::PoisonError::into_inner);
            inner = guard;
            if timeout_res.timed_out() && inner.idle.is_empty() && inner.checked_out >= self.max_size {
                return Err(Error::Cache(CacheError::Store(format!("MemCacheStore connection pool timed out for {}", self.addr))));
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Memcached Binary Protocol connection
// ---------------------------------------------------------------------------

struct BinaryConn {
    stream: TcpStream,
    opaque: u32,
}

struct BinaryResponse {
    opcode: u8,
    status: u16,
    key: Vec<u8>,
    value: Vec<u8>,
}

impl BinaryConn {
    fn connect(
        addr: &str,
        connect_timeout: Duration,
        read_timeout: Duration,
        write_timeout: Duration,
        username: Option<&str>,
        password: Option<&str>,
    ) -> Result<Self> {
        let sock_addr = addr
            .to_socket_addrs()
            .map_err(|e| Error::Cache(CacheError::Store(format!("Memcached resolve {addr}: {e}"))))?
            .next()
            .ok_or_else(|| Error::Cache(CacheError::Store(format!("Memcached address {addr} resolved to nothing"))))?;

        let stream =
            TcpStream::connect_timeout(&sock_addr, connect_timeout).map_err(|e| Error::Cache(CacheError::Store(format!("Memcached connect {addr}: {e}"))))?;
        let _ = stream.set_nodelay(true);
        let _ = stream.set_read_timeout(Some(read_timeout));
        let _ = stream.set_write_timeout(Some(write_timeout));

        let mut conn = Self { stream, opaque: 0 };
        if let (Some(user), Some(pass)) = (username, password) {
            conn.sasl_plain_auth(user, pass)?;
        }
        Ok(conn)
    }

    fn next_opaque(&mut self) -> u32 {
        self.opaque = self.opaque.wrapping_add(1);
        self.opaque
    }

    fn write_frame(&mut self, opcode: u8, extras: &[u8], key: &[u8], value: &[u8]) -> Result<u32> {
        let opaque = self.next_opaque();
        let total_body = (extras.len() + key.len() + value.len()) as u32;
        let mut header = [0u8; 24];
        header[0] = REQ_MAGIC;
        header[1] = opcode;
        header[2..4].copy_from_slice(&(key.len() as u16).to_be_bytes());
        header[4] = extras.len() as u8;
        header[8..12].copy_from_slice(&total_body.to_be_bytes());
        header[12..16].copy_from_slice(&opaque.to_be_bytes());

        self.stream.write_all(&header).map_err(io_store_err)?;
        if !extras.is_empty() {
            self.stream.write_all(extras).map_err(io_store_err)?;
        }
        if !key.is_empty() {
            self.stream.write_all(key).map_err(io_store_err)?;
        }
        if !value.is_empty() {
            self.stream.write_all(value).map_err(io_store_err)?;
        }
        Ok(opaque)
    }

    fn read_response(&mut self) -> Result<BinaryResponse> {
        let mut header = [0u8; 24];
        self.stream.read_exact(&mut header).map_err(io_store_err)?;
        if header[0] != RES_MAGIC {
            return Err(Error::Cache(CacheError::Store(format!("invalid Memcached response magic 0x{:02x}", header[0]))));
        }
        let opcode = header[1];
        let key_len = u16::from_be_bytes([header[2], header[3]]) as usize;
        let extras_len = header[4] as usize;
        let status = u16::from_be_bytes([header[6], header[7]]);
        let total_body = u32::from_be_bytes([header[8], header[9], header[10], header[11]]) as usize;

        let mut body = vec![0u8; total_body];
        if total_body > 0 {
            self.stream.read_exact(&mut body).map_err(io_store_err)?;
        }
        if extras_len + key_len > body.len() {
            return Err(Error::Cache(CacheError::Store("truncated Memcached response body".into())));
        }
        let key = body[extras_len..extras_len + key_len].to_vec();
        let value = body[extras_len + key_len..].to_vec();
        Ok(BinaryResponse { opcode, status, key, value })
    }

    fn sasl_plain_auth(&mut self, username: &str, password: &str) -> Result<()> {
        let mut payload = Vec::with_capacity(2 + username.len() + password.len());
        payload.push(0);
        payload.extend_from_slice(username.as_bytes());
        payload.push(0);
        payload.extend_from_slice(password.as_bytes());
        self.write_frame(OP_SASL_AUTH, &[], b"PLAIN", &payload)?;
        self.stream.flush().map_err(io_store_err)?;
        let resp = self.read_response()?;
        if resp.status != STATUS_OK {
            return Err(Error::Cache(CacheError::Store(format!("Memcached SASL auth failed (status 0x{:04x})", resp.status))));
        }
        Ok(())
    }

    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.write_frame(OP_GET, &[], key, &[])?;
        self.stream.flush().map_err(io_store_err)?;
        let resp = self.read_response()?;
        match resp.status {
            STATUS_OK => Ok(Some(resp.value)),
            STATUS_KEY_NOT_FOUND => Ok(None),
            other => Err(Error::Cache(CacheError::Store(format!("Memcached GET failed (status 0x{other:04x})")))),
        }
    }

    fn get_multi(&mut self, keys: &[&[u8]]) -> Result<HashMap<Vec<u8>, Vec<u8>>> {
        for key in keys {
            self.write_frame(OP_GETKQ, &[], key, &[])?;
        }
        self.write_frame(OP_NOOP, &[], &[], &[])?;
        self.stream.flush().map_err(io_store_err)?;

        let mut results = HashMap::with_capacity(keys.len());
        loop {
            let resp = self.read_response()?;
            if resp.opcode == OP_NOOP {
                break;
            }
            if resp.status == STATUS_OK {
                results.insert(resp.key, resp.value);
            }
        }
        Ok(results)
    }

    fn set(&mut self, key: &[u8], value: &[u8], ttl: u32) -> Result<bool> {
        let mut extras = [0u8; 8];
        extras[4..8].copy_from_slice(&ttl.to_be_bytes());
        self.write_frame(OP_SET, &extras, key, value)?;
        self.stream.flush().map_err(io_store_err)?;
        let resp = self.read_response()?;
        match resp.status {
            STATUS_OK => Ok(true),
            STATUS_ITEM_NOT_STORED => Ok(false),
            other => Err(Error::Cache(CacheError::Store(format!("Memcached SET failed (status 0x{other:04x})")))),
        }
    }

    fn add(&mut self, key: &[u8], value: &[u8], ttl: u32) -> Result<bool> {
        let mut extras = [0u8; 8];
        extras[4..8].copy_from_slice(&ttl.to_be_bytes());
        self.write_frame(OP_ADD, &extras, key, value)?;
        self.stream.flush().map_err(io_store_err)?;
        let resp = self.read_response()?;
        match resp.status {
            STATUS_OK => Ok(true),
            STATUS_KEY_EXISTS | STATUS_ITEM_NOT_STORED => Ok(false),
            other => Err(Error::Cache(CacheError::Store(format!("Memcached ADD failed (status 0x{other:04x})")))),
        }
    }

    fn set_multi(&mut self, entries: &[(Vec<u8>, Vec<u8>)], ttl: u32) -> Result<()> {
        let mut extras = [0u8; 8];
        extras[4..8].copy_from_slice(&ttl.to_be_bytes());
        for (key, value) in entries {
            self.write_frame(OP_SETQ, &extras, key, value)?;
        }
        self.write_frame(OP_NOOP, &[], &[], &[])?;
        self.stream.flush().map_err(io_store_err)?;
        loop {
            let resp = self.read_response()?;
            if resp.opcode == OP_NOOP {
                break;
            }
        }
        Ok(())
    }

    fn delete(&mut self, key: &[u8]) -> Result<bool> {
        self.write_frame(OP_DELETE, &[], key, &[])?;
        self.stream.flush().map_err(io_store_err)?;
        let resp = self.read_response()?;
        match resp.status {
            STATUS_OK => Ok(true),
            STATUS_KEY_NOT_FOUND => Ok(false),
            other => Err(Error::Cache(CacheError::Store(format!("Memcached DELETE failed (status 0x{other:04x})")))),
        }
    }

    fn delete_multi(&mut self, keys: &[&[u8]]) -> Result<usize> {
        for key in keys {
            self.write_frame(OP_DELETE, &[], key, &[])?;
        }
        self.stream.flush().map_err(io_store_err)?;
        let mut deleted = 0;
        for _ in keys {
            let resp = self.read_response()?;
            if resp.status == STATUS_OK {
                deleted += 1;
            }
        }
        Ok(deleted)
    }

    fn incr(&mut self, key: &[u8], delta: u64, initial: u64, ttl: u32) -> Result<Option<i64>> {
        self.counter_op(OP_INCREMENT, key, delta, initial, ttl)
    }

    fn decr(&mut self, key: &[u8], delta: u64, initial: u64, ttl: u32) -> Result<Option<i64>> {
        self.counter_op(OP_DECREMENT, key, delta, initial, ttl)
    }

    fn counter_op(&mut self, opcode: u8, key: &[u8], delta: u64, initial: u64, ttl: u32) -> Result<Option<i64>> {
        let mut extras = [0u8; 20];
        extras[0..8].copy_from_slice(&delta.to_be_bytes());
        extras[8..16].copy_from_slice(&initial.to_be_bytes());
        extras[16..20].copy_from_slice(&ttl.to_be_bytes());
        self.write_frame(opcode, &extras, key, &[])?;
        self.stream.flush().map_err(io_store_err)?;
        let resp = self.read_response()?;
        match resp.status {
            STATUS_OK if resp.value.len() == 8 => {
                let n = u64::from_be_bytes(resp.value[..8].try_into().expect("8 bytes"));
                Ok(Some(n as i64))
            }
            STATUS_KEY_NOT_FOUND | STATUS_INCR_DECR_NON_NUMERIC => Ok(None),
            other => Err(Error::Cache(CacheError::Store(format!("Memcached counter op failed (status 0x{other:04x})")))),
        }
    }

    fn flush_all(&mut self) -> Result<()> {
        self.write_frame(OP_FLUSH, &[0u8; 4], &[], &[])?;
        self.stream.flush().map_err(io_store_err)?;
        let resp = self.read_response()?;
        if resp.status != STATUS_OK {
            return Err(Error::Cache(CacheError::Store(format!("Memcached FLUSH failed (status 0x{:04x})", resp.status))));
        }
        Ok(())
    }

    fn stats(&mut self) -> Result<BTreeMap<String, String>> {
        self.write_frame(OP_STAT, &[], &[], &[])?;
        self.stream.flush().map_err(io_store_err)?;
        let mut out = BTreeMap::new();
        loop {
            let resp = self.read_response()?;
            if resp.key.is_empty() && resp.value.is_empty() {
                break;
            }
            out.insert(String::from_utf8_lossy(&resp.key).into_owned(), String::from_utf8_lossy(&resp.value).into_owned());
        }
        Ok(out)
    }
}

fn io_store_err(err: std::io::Error) -> Error {
    Error::Cache(CacheError::Store(format!("Memcached I/O error: {err}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escapes_memcache_keys_matching_rails() {
        assert_eq!(escape_memcache_key("hello world"), "hello%20world");
        assert_eq!(escape_memcache_key("100%"), "100%25");
        assert_eq!(escape_memcache_key("a\nb\x7f"), "a%0Ab%7F");
        assert_eq!(escape_memcache_key("safe:key/1_2-3"), "safe:key/1_2-3");
    }

    #[test]
    fn normalizes_server_addresses() {
        assert_eq!(normalize_server_addr("localhost"), "localhost:11211");
        assert_eq!(normalize_server_addr("10.0.0.5:11212"), "10.0.0.5:11212");
        assert_eq!(normalize_server_addr("memcached://cache.internal:11211"), "cache.internal:11211");
    }
}
