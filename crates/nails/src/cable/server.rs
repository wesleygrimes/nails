//! Action Cable server (`ActionCable::Server::Base`), configuration, worker pool,
//! broadcaster, origin verification, remote connections, and the global registry.

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime};

use serde::Serialize;

use crate::cable::adapter::{AsyncAdapter, CableBackend, ChannelPrefixAdapter, DebugAdapter, SubscriptionAdapter, TestAdapter};
use crate::cable::channel::{Channel, ChannelFactory};
use crate::cable::connection::{Broadcastable, Connection, ConnectionFactory, ConnectionIdentifiers, ConnectionStats, DefaultConnection};
use crate::cable::protocol::{BEAT_INTERVAL_SECS, CableError, DEFAULT_MOUNT_PATH, disconnect_reasons, truncate_log};
use crate::controller::{Request, Response};
use crate::error::{Error, Result};

// ---------------------------------------------------------------------------
// Origin matching (CSRF protection for WebSocket upgrades)
// ---------------------------------------------------------------------------

/// Rule matching an HTTP `Origin` header (`config.action_cable.allowed_request_origins`).
#[derive(Clone)]
pub enum OriginMatcher {
    /// Exact origin match, e.g. `"https://example.com"`.
    Exact(String),
    /// Custom predicate (equivalent to Rails' Regexp matcher).
    Predicate(Arc<dyn Fn(&str) -> bool + Send + Sync>),
}

impl OriginMatcher {
    pub fn matches(&self, origin: &str) -> bool {
        match self {
            OriginMatcher::Exact(expected) => origin == expected,
            OriginMatcher::Predicate(pred) => pred(origin),
        }
    }
}

impl From<&str> for OriginMatcher {
    fn from(s: &str) -> Self {
        OriginMatcher::Exact(s.to_string())
    }
}

impl From<String> for OriginMatcher {
    fn from(s: String) -> Self {
        OriginMatcher::Exact(s)
    }
}

/// Custom health check handler (`config.action_cable.health_check_application`).
pub type HealthCheckFn = Arc<dyn Fn(&Request) -> Response + Send + Sync>;

/// Dynamic connection log tag function (`config.action_cable.log_tags`).
pub type LogTagFn = Arc<dyn Fn(&Request) -> Option<String> + Send + Sync>;

/// Static or per-request dynamic connection log tag (`config.action_cable.log_tags`).
#[derive(Clone)]
pub enum LogTag {
    Static(String),
    Dynamic(LogTagFn),
}

impl LogTag {
    pub fn resolve(&self, request: &Request) -> Option<String> {
        match self {
            LogTag::Static(s) => (!s.is_empty()).then(|| s.clone()),
            LogTag::Dynamic(f) => f(request).filter(|s| !s.is_empty()),
        }
    }
}

impl From<&str> for LogTag {
    fn from(s: &str) -> Self {
        LogTag::Static(s.to_string())
    }
}

impl From<String> for LogTag {
    fn from(s: String) -> Self {
        LogTag::Static(s)
    }
}

fn is_dev_localhost_origin(origin: &str) -> bool {
    let rest = origin.strip_prefix("http://localhost:").or_else(|| origin.strip_prefix("https://localhost:"));
    matches!(rest, Some(port) if !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()))
}

// ---------------------------------------------------------------------------
// CableConfig (`ActionCable::Configuration`)
// ---------------------------------------------------------------------------

/// Default maximum inbound WebSocket message & frame size (1 MiB).
pub const DEFAULT_MAX_MESSAGE_SIZE: usize = 1024 * 1024;

/// Server configuration (`ActionCable.server.config`).
#[derive(Clone)]
pub struct CableConfig {
    /// WebSocket mount path (default: `Some("/cable")`). Set to `None` to disable mounting.
    pub mount_path: Option<String>,
    /// External Action Cable URL rendered by `action_cable_meta_tag` (overrides `mount_path`).
    pub url: Option<String>,
    /// Allow `Origin` matching the request's scheme + host + port (default: `true`).
    pub allow_same_origin_as_host: bool,
    /// Additional explicitly allowed `Origin` headers.
    pub allowed_request_origins: Vec<OriginMatcher>,
    /// Disable Origin verification entirely (default: `false`).
    pub disable_request_forgery_protection: bool,
    /// Heartbeat ping interval (default: 3 seconds, matching `BEAT_INTERVAL = 3`).
    pub heartbeat_interval: Duration,
    /// Maximum inbound WebSocket message & frame size in bytes (default: 1 MiB).
    pub max_message_size: usize,
    /// Bounded worker thread pool size for connection & channel callbacks (default: 4).
    pub worker_pool_size: usize,
    /// Extra sensitive parameter substrings filtered from Action Cable logs.
    pub filter_parameters: Vec<String>,
    /// Optional prefix prepended to every pub/sub channel name (`channel_prefix` in `cable.yml`).
    pub channel_prefix: Option<String>,
    /// Optional standalone health check path (returns 200 OK or runs `health_check_handler`).
    pub health_check_path: Option<String>,
    /// Optional custom health check handler (`config.action_cable.health_check_application`).
    pub health_check_handler: Option<HealthCheckFn>,
    /// Static or dynamic per-request log tags applied to every connection logger (`config.action_cable.log_tags`).
    pub log_tags: Vec<LogTag>,
    /// Opt-in debug logging for subscriptions, adapter broadcast outcomes, and
    /// local socket delivery counts without logging message bodies (`NAILS_CABLE_DEBUG=1`).
    pub debug: bool,
}

impl Default for CableConfig {
    fn default() -> Self {
        Self {
            mount_path: Some(DEFAULT_MOUNT_PATH.to_string()),
            url: None,
            allow_same_origin_as_host: true,
            allowed_request_origins: Vec::new(),
            disable_request_forgery_protection: false,
            heartbeat_interval: Duration::from_secs(BEAT_INTERVAL_SECS),
            max_message_size: DEFAULT_MAX_MESSAGE_SIZE,
            worker_pool_size: 4,
            filter_parameters: Vec::new(),
            channel_prefix: None,
            health_check_path: None,
            health_check_handler: None,
            log_tags: Vec::new(),
            debug: false,
        }
    }
}

// ---------------------------------------------------------------------------
// Bounded blocking worker pool (`ActionCable::Server::Worker`)
// ---------------------------------------------------------------------------

type WorkerTask = Box<dyn FnOnce() + Send + 'static>;

/// Bounded pool of worker threads running synchronous connection & channel
/// callbacks so each thread holds at most one thread-local database connection.
pub(crate) struct WorkerPool {
    tx: Mutex<Option<mpsc::Sender<WorkerTask>>>,
    threads: Mutex<Vec<JoinHandle<()>>>,
}

impl WorkerPool {
    pub(crate) fn new(size: usize) -> Self {
        let count = size.max(1);
        let (tx, rx) = mpsc::channel::<WorkerTask>();
        let rx = Arc::new(Mutex::new(rx));
        let mut threads = Vec::with_capacity(count);
        for idx in 0..count {
            let rx = rx.clone();
            let handle = thread::Builder::new()
                .name(format!("nails_cable_worker_{idx}"))
                .spawn(move || {
                    loop {
                        let next = rx.lock().unwrap_or_else(std::sync::PoisonError::into_inner).recv();
                        match next {
                            Ok(task) => {
                                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(task));
                            }
                            Err(_) => break,
                        }
                    }
                })
                .expect("spawn nails_cable_worker thread");
            threads.push(handle);
        }
        Self { tx: Mutex::new(Some(tx)), threads: Mutex::new(threads) }
    }

    pub(crate) fn spawn(&self, task: impl FnOnce() + Send + 'static) {
        if let Some(tx) = self.tx.lock().unwrap_or_else(std::sync::PoisonError::into_inner).as_ref() {
            let _ = tx.send(Box::new(task));
        }
    }

    pub(crate) fn shutdown(&self) {
        let _ = self.tx.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
        let handles: Vec<JoinHandle<()>> = std::mem::take(&mut *self.threads.lock().unwrap_or_else(std::sync::PoisonError::into_inner));
        for h in handles {
            let _ = h.join();
        }
    }
}

impl Drop for WorkerPool {
    fn drop(&mut self) {
        self.shutdown();
    }
}

// ---------------------------------------------------------------------------
// Live connection tracking (`ActionCable::Server::Connections`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct ConnectionId(u64);

impl ConnectionId {
    pub(crate) fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }

    pub(crate) fn raw(self) -> u64 {
        self.0
    }
}

pub(crate) type CloseFn = Arc<dyn Fn(Option<&str>, bool) + Send + Sync>;

pub(crate) struct LiveConnectionEntry {
    pub(crate) started_at: SystemTime,
    pub(crate) request_id: Option<String>,
    pub(crate) identifier: Arc<RwLock<String>>,
    pub(crate) subscriptions: Arc<RwLock<Vec<String>>>,
    pub(crate) close_fn: CloseFn,
}

impl LiveConnectionEntry {
    pub(crate) fn statistics(&self) -> ConnectionStats {
        ConnectionStats {
            identifier: self.identifier.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone(),
            started_at: self.started_at,
            subscriptions: self.subscriptions.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone(),
            request_id: self.request_id.clone(),
        }
    }
}

// ---------------------------------------------------------------------------
// Cable Builder (`Application::cable(|c| ...)`)
// ---------------------------------------------------------------------------

/// Application Action Cable registry and configuration builder.
///
/// Configured in `app/channels/mod.rs`:
/// ```ignore
/// pub fn register(cable: &mut nails::Cable) {
///     nails_cable::install(cable);
///     cable.connection::<ApplicationConnection>();
///     cable.channel::<ChatChannel>();
/// }
/// ```
pub struct Cable {
    config: CableConfig,
    connection: ConnectionFactory,
    channels: HashMap<String, ChannelFactory>,
    adapter: Option<Arc<dyn SubscriptionAdapter>>,
    explicit_adapter: bool,
    explicit_debug: bool,
    backend: Option<Arc<dyn CableBackend>>,
}

impl Default for Cable {
    fn default() -> Self {
        Self {
            config: CableConfig::default(),
            connection: ConnectionFactory::for_type::<DefaultConnection>(),
            channels: HashMap::new(),
            adapter: None,
            explicit_adapter: false,
            explicit_debug: false,
            backend: None,
        }
    }
}

impl Cable {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers the application's [`Connection`] type (`ApplicationCable::Connection`).
    pub fn connection<C: Connection>(&mut self) -> &mut Self {
        self.connection = ConnectionFactory::for_type::<C>();
        self
    }

    /// Registers a [`Channel`] type so clients can subscribe to it by [`Channel::name`].
    pub fn channel<C: Channel>(&mut self) -> &mut Self {
        let factory = ChannelFactory::for_type::<C>();
        self.channels.insert(factory.wire_name.to_string(), factory);
        self
    }

    /// Installs an explicit [`SubscriptionAdapter`] (overriding `config/cable.yml` and defaults).
    pub fn adapter(&mut self, adapter: Arc<dyn SubscriptionAdapter>) -> &mut Self {
        self.adapter = Some(adapter);
        self.explicit_adapter = true;
        self
    }

    /// Installs a [`CableBackend`] SPI implementation (called by `nails_cable::install`).
    pub fn backend(&mut self, backend: Arc<dyn CableBackend>) -> &mut Self {
        self.backend = Some(backend);
        self
    }

    pub fn has_explicit_adapter(&self) -> bool {
        self.explicit_adapter
    }

    pub fn mount_path(&mut self, path: Option<impl Into<String>>) -> &mut Self {
        self.config.mount_path = path.map(Into::into);
        self
    }

    pub fn url(&mut self, url: impl Into<String>) -> &mut Self {
        self.config.url = Some(url.into());
        self
    }

    pub fn allow_same_origin_as_host(&mut self, allow: bool) -> &mut Self {
        self.config.allow_same_origin_as_host = allow;
        self
    }

    pub fn allowed_origin(&mut self, origin: impl Into<OriginMatcher>) -> &mut Self {
        self.config.allowed_request_origins.push(origin.into());
        self
    }

    pub fn allowed_origin_matching(&mut self, pred: impl Fn(&str) -> bool + Send + Sync + 'static) -> &mut Self {
        self.config.allowed_request_origins.push(OriginMatcher::Predicate(Arc::new(pred)));
        self
    }

    pub fn disable_request_forgery_protection(&mut self, disable: bool) -> &mut Self {
        self.config.disable_request_forgery_protection = disable;
        self
    }

    pub fn heartbeat_interval(&mut self, interval: Duration) -> &mut Self {
        self.config.heartbeat_interval = interval;
        self
    }

    pub fn max_message_size(&mut self, bytes: usize) -> &mut Self {
        self.config.max_message_size = bytes.max(1);
        self
    }

    pub fn worker_pool_size(&mut self, size: usize) -> &mut Self {
        self.config.worker_pool_size = size.max(1);
        self
    }

    pub fn filter_parameter(&mut self, key: impl Into<String>) -> &mut Self {
        self.config.filter_parameters.push(key.into());
        self
    }

    pub fn channel_prefix(&mut self, prefix: impl Into<String>) -> &mut Self {
        self.config.channel_prefix = Some(prefix.into());
        self
    }

    pub fn health_check_path(&mut self, path: impl Into<String>) -> &mut Self {
        self.config.health_check_path = Some(path.into());
        self
    }

    pub fn health_check_handler(&mut self, handler: impl Fn(&Request) -> Response + Send + Sync + 'static) -> &mut Self {
        self.config.health_check_handler = Some(Arc::new(handler));
        self
    }

    pub fn log_tag(&mut self, tag: impl Into<LogTag>) -> &mut Self {
        self.config.log_tags.push(tag.into());
        self
    }

    pub fn log_tag_fn(&mut self, f: impl Fn(&Request) -> Option<String> + Send + Sync + 'static) -> &mut Self {
        self.config.log_tags.push(LogTag::Dynamic(Arc::new(f)));
        self
    }

    /// Enables or disables opt-in debug logging for subscriptions, adapter
    /// broadcast outcomes, and local socket delivery counts without logging
    /// message bodies (also controllable via `NAILS_CABLE_DEBUG=1`).
    pub fn debug(&mut self, enabled: bool) -> &mut Self {
        self.config.debug = enabled;
        self.explicit_debug = true;
        self
    }

    pub fn config(&self) -> &CableConfig {
        &self.config
    }

    pub fn config_mut(&mut self) -> &mut CableConfig {
        &mut self.config
    }

    /// Finalizes this builder into a runnable [`CableServer`].
    ///
    /// Automatically registers the built-in [`crate::cable::TurboStreamsChannel`]
    /// (`"Turbo::StreamsChannel"`) unless the application registered its own channel
    /// under that name.
    pub fn build(mut self) -> Arc<CableServer> {
        if !self.channels.contains_key(crate::cable::turbo::TURBO_STREAMS_CHANNEL) {
            self.channel::<crate::cable::turbo::TurboStreamsChannel>();
        }
        let base_adapter = self.adapter.unwrap_or_else(|| Arc::new(AsyncAdapter::new()));
        let prefixed = ChannelPrefixAdapter::wrap(self.config.channel_prefix.clone(), base_adapter);
        let pubsub = DebugAdapter::wrap(self.config.debug, prefixed);
        Arc::new(CableServer {
            config: self.config,
            connection: self.connection,
            channels: self.channels,
            pubsub: RwLock::new(pubsub),
            backend: self.backend,
            connections: Mutex::new(HashMap::new()),
            active_actors: (Mutex::new(0), Condvar::new()),
            worker_pool: OnceLock::new(),
        })
    }

    /// Resolves backend adapter (e.g. from `config/cable.yml`) when no explicit
    /// adapter was set, applies Rails' development localhost origin default, then
    /// builds the [`CableServer`].
    pub fn build_for_env(mut self, root: &Path, env: &str, for_test: bool) -> Result<Arc<CableServer>> {
        if !self.explicit_debug
            && let Ok(val) = std::env::var("NAILS_CABLE_DEBUG")
        {
            self.config.debug = val == "1" || val.eq_ignore_ascii_case("true");
        }
        // Matches `action_cable/engine.rb`: in development, default to allowing
        // `http://localhost:<port>` and `https://localhost:<port>` when no explicit
        // origins were configured.
        if env == "development" && self.config.allowed_request_origins.is_empty() && !self.config.disable_request_forgery_protection {
            self.config.allowed_request_origins.push(OriginMatcher::Predicate(Arc::new(is_dev_localhost_origin)));
        }
        if !self.explicit_adapter {
            if let Some(backend) = &self.backend
                && let Some((adapter, prefix)) = backend.resolve_adapter(root, env, for_test)?
            {
                self.adapter = Some(adapter);
                if self.config.channel_prefix.is_none() {
                    self.config.channel_prefix = prefix;
                }
            }
            if self.adapter.is_none() && for_test {
                self.adapter = Some(Arc::new(TestAdapter::new()));
            }
        }
        Ok(self.build())
    }
}

// ---------------------------------------------------------------------------
// CableServer (`ActionCable::Server::Base`)
// ---------------------------------------------------------------------------

/// Live Action Cable server instance (`ActionCable.server`).
pub struct CableServer {
    config: CableConfig,
    connection: ConnectionFactory,
    channels: HashMap<String, ChannelFactory>,
    pubsub: RwLock<Arc<dyn SubscriptionAdapter>>,
    backend: Option<Arc<dyn CableBackend>>,
    connections: Mutex<HashMap<ConnectionId, LiveConnectionEntry>>,
    active_actors: (Mutex<usize>, Condvar),
    worker_pool: OnceLock<WorkerPool>,
}

impl CableServer {
    pub fn config(&self) -> &CableConfig {
        &self.config
    }

    /// Evaluates static and dynamic [`LogTag`]s for a connection's HTTP upgrade request.
    pub fn resolve_log_tags(&self, request: &Request) -> Vec<String> {
        let mut tags = Vec::new();
        for tag in &self.config.log_tags {
            if let Some(resolved) = tag.resolve(request)
                && !tags.contains(&resolved)
            {
                tags.push(resolved);
            }
        }
        tags
    }

    /// Active pub/sub subscription adapter.
    pub fn pubsub(&self) -> Arc<dyn SubscriptionAdapter> {
        self.pubsub.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
    }

    /// Swaps the pub/sub adapter at runtime (useful in tests).
    pub fn swap_pubsub(&self, adapter: Arc<dyn SubscriptionAdapter>) -> Arc<dyn SubscriptionAdapter> {
        let prefixed = ChannelPrefixAdapter::wrap(self.config.channel_prefix.clone(), adapter);
        let wrapped = DebugAdapter::wrap(self.config.debug, prefixed);
        let mut guard = self.pubsub.write().unwrap_or_else(std::sync::PoisonError::into_inner);
        std::mem::replace(&mut *guard, wrapped)
    }

    pub fn backend(&self) -> Option<&Arc<dyn CableBackend>> {
        self.backend.as_ref()
    }

    pub(crate) fn worker_pool(&self) -> &WorkerPool {
        self.worker_pool.get_or_init(|| WorkerPool::new(self.config.worker_pool_size))
    }

    pub(crate) fn new_connection(&self) -> Box<dyn crate::cable::connection::ErasedConnection> {
        (self.connection.make)()
    }

    pub fn connection_identifiers(&self) -> &'static [&'static str] {
        self.connection.identifiers
    }

    pub(crate) fn channel_factory(&self, wire_name: &str) -> Option<&ChannelFactory> {
        self.channels.get(wire_name)
    }

    pub(crate) fn add_connection(&self, id: ConnectionId, entry: LiveConnectionEntry) {
        self.connections.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(id, entry);
    }

    pub(crate) fn remove_connection(&self, id: ConnectionId) {
        self.connections.lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&id);
    }

    /// Number of currently open WebSocket connections on this server.
    pub fn connection_count(&self) -> usize {
        self.connections.lock().unwrap_or_else(std::sync::PoisonError::into_inner).len()
    }

    /// Snapshot of statistics for every open connection (`open_connections_statistics`).
    pub fn open_connections_statistics(&self) -> Vec<ConnectionStats> {
        self.connections.lock().unwrap_or_else(std::sync::PoisonError::into_inner).values().map(LiveConnectionEntry::statistics).collect()
    }

    /// Broadcasts a JSON-serializable `message` to `broadcasting`
    /// (`ActionCable.server.broadcast(broadcasting, message)`).
    pub fn broadcast<T: Serialize>(&self, broadcasting: &str, message: &T) -> Result<()> {
        self.broadcaster_for(broadcasting).broadcast(message)
    }

    /// Broadcasts a pre-encoded raw string `payload` directly to `broadcasting`
    /// (`ActionCable.server.broadcast(broadcasting, raw, coder: nil)`).
    pub fn broadcast_raw(&self, broadcasting: &str, payload: &str) -> Result<()> {
        if !self.config.debug {
            crate::log(format!("[ActionCable] Broadcasting to {broadcasting}: {}", truncate_log(payload, 300)));
        }
        self.pubsub().broadcast(broadcasting, payload)
    }

    /// Returns a reusable [`Broadcaster`] bound to `broadcasting`.
    pub fn broadcaster_for(&self, broadcasting: impl Into<String>) -> Broadcaster<'_> {
        Broadcaster { server: self, broadcasting: broadcasting.into() }
    }

    /// Gateway to [`RemoteConnections`] for disconnecting identified connections across servers.
    pub fn remote_connections(&self) -> RemoteConnections<'_> {
        RemoteConnections { server: self }
    }

    /// Shorthand for `server.remote_connections().where_identifiers(...).disconnect(true)`.
    pub fn disconnect(&self, identifiers: &ConnectionIdentifiers) -> Result<()> {
        self.remote_connections().where_identifiers(identifiers.clone()).disconnect(true)
    }

    /// Checks whether the WebSocket upgrade request's `Origin` header is allowed
    /// (`ActionCable::Server::Base#allow_request_origin?`).
    pub fn allow_request_origin(&self, request: &Request) -> bool {
        if self.config.disable_request_forgery_protection {
            return true;
        }
        let origin = request.header("origin").unwrap_or("");
        if self.config.allow_same_origin_as_host {
            let proto = if request.is_ssl() { "https" } else { "http" };
            if let Some(host) = effective_host_with_port(request) {
                let expected = format!("{proto}://{host}");
                if origin == expected {
                    return true;
                }
            }
        }
        if self.config.allowed_request_origins.iter().any(|m| m.matches(origin)) {
            return true;
        }
        crate::log(format!("Request origin not allowed: {origin}"));
        false
    }

    pub(crate) fn actor_started(&self) {
        let mut count = self.active_actors.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        *count += 1;
    }

    pub(crate) fn actor_finished(&self) {
        let mut count = self.active_actors.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        *count = count.saturating_sub(1);
        if *count == 0 {
            self.active_actors.1.notify_all();
        }
    }

    fn wait_for_actors(&self, timeout: Duration) {
        let deadline = std::time::Instant::now() + timeout;
        let mut count = self.active_actors.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        while *count > 0 {
            let now = std::time::Instant::now();
            if now >= deadline {
                break;
            }
            let (next, res) = self.active_actors.1.wait_timeout(count, deadline - now).unwrap_or_else(std::sync::PoisonError::into_inner);
            count = next;
            if res.timed_out() {
                break;
            }
        }
    }

    /// Closes all active connections with `reason: "server_restart"`, clears the
    /// connection table, and restarts/shuts down the pub/sub adapter
    /// (`ActionCable::Server::Base#restart`). Adapters remain reusable for
    /// reconnecting clients.
    pub fn restart(&self) {
        let closers: Vec<CloseFn> = {
            let mut map = self.connections.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let list = map.values().map(|e| e.close_fn.clone()).collect();
            map.clear();
            list
        };
        for close in closers {
            close(Some(disconnect_reasons::SERVER_RESTART), true);
        }
        self.pubsub().shutdown();
    }

    /// Gracefully closes live connections, waits for `handle_close` callbacks to
    /// finish (up to 5 seconds), then shuts down the pub/sub adapter and worker pool.
    pub fn shutdown(&self) {
        let closers: Vec<CloseFn> = {
            let mut map = self.connections.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let list = map.values().map(|e| e.close_fn.clone()).collect();
            map.clear();
            list
        };
        for close in closers {
            close(Some(disconnect_reasons::SERVER_RESTART), true);
        }
        // Only block waiting for connection teardown when we are not already on
        // the Tokio runtime that drives those connection actors (waiting on the
        // same current-thread runtime would deadlock; multi-thread runtimes and
        // normal post-runtime shutdown drain cleanly).
        if tokio::runtime::Handle::try_current().map_or(true, |h| h.runtime_flavor() != tokio::runtime::RuntimeFlavor::CurrentThread) {
            self.wait_for_actors(Duration::from_secs(5));
        }
        self.pubsub().shutdown();
        if let Some(pool) = self.worker_pool.get() {
            pool.shutdown();
        }
    }
}

/// Computes `request.host_with_port` matching Rails' `ActionDispatch::Request#host_with_port`
/// while honoring Nails' trusted-proxy boundary (`request.trusted_proxy`).
fn effective_host_with_port(request: &Request) -> Option<&str> {
    request.host_with_port()
}

/// Reusable broadcaster bound to a single stream name (`ActionCable::Server::Broadcasting::Broadcaster`).
pub struct Broadcaster<'a> {
    server: &'a CableServer,
    broadcasting: String,
}

impl Broadcaster<'_> {
    pub fn broadcasting(&self) -> &str {
        &self.broadcasting
    }

    pub fn broadcast<T: Serialize>(&self, message: &T) -> Result<()> {
        let encoded = serde_json::to_string(message).map_err(|e| Error::Cable(CableError::Serialization(e.to_string())))?;
        self.server.broadcast_raw(&self.broadcasting, &encoded)
    }

    pub fn broadcast_raw(&self, payload: &str) -> Result<()> {
        self.server.broadcast_raw(&self.broadcasting, payload)
    }
}

// ---------------------------------------------------------------------------
// RemoteConnections (`ActionCable::RemoteConnections`)
// ---------------------------------------------------------------------------

/// Finds and disconnects connections across all servers via the internal pub/sub channel.
pub struct RemoteConnections<'a> {
    server: &'a CableServer,
}

impl<'a> RemoteConnections<'a> {
    /// Targets connections identified by a single key/value pair.
    pub fn where_id(&self, key: impl Into<String>, value: &(impl Broadcastable + ?Sized)) -> RemoteConnection<'a> {
        let mut ids = ConnectionIdentifiers::new();
        ids.set(key, value);
        RemoteConnection { server: self.server, identifiers: ids }
    }

    /// Targets connections identified by a [`ConnectionIdentifiers`] set.
    pub fn where_identifiers(&self, identifiers: ConnectionIdentifiers) -> RemoteConnection<'a> {
        RemoteConnection { server: self.server, identifiers }
    }
}

/// A remote connection selector returned by [`RemoteConnections::where_id`] /
/// [`RemoteConnections::where_identifiers`].
pub struct RemoteConnection<'a> {
    server: &'a CableServer,
    identifiers: ConnectionIdentifiers,
}

impl RemoteConnection<'_> {
    /// Adds another identifier constraint (for connections with multiple `identified_by` keys).
    pub fn and_id(mut self, key: impl Into<String>, value: &(impl Broadcastable + ?Sized)) -> Self {
        self.identifiers.set(key, value);
        self
    }

    /// Broadcasts a remote disconnect command (`{ "type": "disconnect", "reconnect": reconnect }`)
    /// to the connection's internal channel.
    ///
    /// Returns [`CableError::InvalidIdentifiers`] if any identifier key declared by
    /// `Connection::identifiers()` is missing, or if no identifier values are set.
    pub fn disconnect(&self, reconnect: bool) -> Result<()> {
        let required = self.server.connection_identifiers();
        for key in required {
            if self.identifiers.get(key).is_none() {
                return Err(Error::Cable(CableError::InvalidIdentifiers(format!("missing required connection identifier '{key}'"))));
            }
        }
        let channel = self
            .identifiers
            .internal_channel()
            .ok_or_else(|| Error::Cable(CableError::InvalidIdentifiers("at least one non-empty identifier is required".into())))?;

        self.server.broadcast(&channel, &serde_json::json!({ "type": "disconnect", "reconnect": reconnect }))
    }

    /// Convenience for `disconnect(false)`.
    pub fn disconnect_without_reconnect(&self) -> Result<()> {
        self.disconnect(false)
    }
}

// ---------------------------------------------------------------------------
// Global singleton (`ActionCable.server`)
// ---------------------------------------------------------------------------

static SERVER: OnceLock<RwLock<Arc<CableServer>>> = OnceLock::new();

fn server_slot() -> &'static RwLock<Arc<CableServer>> {
    SERVER.get_or_init(|| RwLock::new(Cable::default().build()))
}

/// Installs a configured [`Cable`] registry as the global [`CableServer`].
pub fn install(cable: Cable) -> Arc<CableServer> {
    let srv = cable.build();
    install_server(srv.clone());
    srv
}

/// Installs an already-built [`CableServer`] as the global server.
pub fn install_server(server: Arc<CableServer>) {
    let mut guard = server_slot().write().unwrap_or_else(std::sync::PoisonError::into_inner);
    *guard = server;
}

/// The active Action Cable server (`ActionCable.server`).
pub fn server() -> Arc<CableServer> {
    server_slot().read().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
}

/// Broadcasts a JSON-serializable `message` to `broadcasting` via the global server
/// (`ActionCable.server.broadcast(broadcasting, message)`).
pub fn broadcast<T: Serialize>(broadcasting: &str, message: &T) -> Result<()> {
    server().broadcast(broadcasting, message)
}

/// Broadcasts a raw string `payload` to `broadcasting` via the global server.
pub fn broadcast_raw(broadcasting: &str, payload: &str) -> Result<()> {
    server().broadcast_raw(broadcasting, payload)
}

/// Returns the active [`CableBackend`], if one was installed (e.g. `nails-cable`).
pub fn active_backend() -> Option<Arc<dyn CableBackend>> {
    server().backend().cloned()
}

/// Ensures the active cable backend's schema exists (called on boot & test setup).
pub(crate) fn prepare_schema() -> Result<()> {
    if let Some(backend) = active_backend() {
        backend.prepare_schema()?;
    }
    Ok(())
}

/// Shuts down the global Action Cable server cleanly, flushing any batched
/// pub/sub broadcasts (called automatically on server/CLI exit and by `nails runner`).
pub fn shutdown() {
    shutdown_global();
}

/// Shuts down the global cable server cleanly (called during graceful server stop).
pub(crate) fn shutdown_global() {
    if let Some(slot) = SERVER.get() {
        let srv = slot.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
        srv.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(origin: &str, host: &str, forwarded_host: Option<&str>, forwarded_proto: Option<&str>, trusted_proxy: bool) -> Request {
        let mut headers = vec![("host".into(), host.into()), ("origin".into(), origin.into())];
        if let Some(fh) = forwarded_host {
            headers.push(("x-forwarded-host".into(), fh.into()));
        }
        if let Some(fp) = forwarded_proto {
            headers.push(("x-forwarded-proto".into(), fp.into()));
        }
        Request {
            method: "GET".into(),
            path: "/cable".into(),
            query_string: String::new(),
            headers,
            body: vec![],
            remote_ip: "127.0.0.1".into(),
            trusted_proxy,
        }
    }

    #[test]
    fn origin_respects_trusted_proxy_and_forwarded_headers() {
        let srv = Cable::new().build();
        assert!(srv.allow_request_origin(&req("http://proxy2.example.com", "app.local", Some("proxy1.example.com, proxy2.example.com"), None, true)));
        assert!(!srv.allow_request_origin(&req("http://proxy1.example.com", "app.local", Some("proxy1.example.com, proxy2.example.com"), None, true)));
        assert!(!srv.allow_request_origin(&req("http://app.local", "app.local", Some("proxy.example.com"), None, true)));
        assert!(srv.allow_request_origin(&req("https://app.local", "app.local", None, Some("https"), true)));
        assert!(!srv.allow_request_origin(&req("http://app.local", "app.local", None, Some("https"), true)));

        // Untrusted proxy cannot spoof X-Forwarded-Host or X-Forwarded-Proto.
        assert!(!srv.allow_request_origin(&req("http://evil.com", "app.local", Some("evil.com"), None, false)));
        assert!(srv.allow_request_origin(&req("http://app.local", "app.local", Some("evil.com"), Some("https"), false)));
    }
}
