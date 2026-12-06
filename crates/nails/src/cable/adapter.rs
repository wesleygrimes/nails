//! Action Cable subscription adapters (`SubscriptionAdapter`), [`SubscriberMap`],
//! [`ChannelPrefixAdapter`], [`InlineAdapter`], [`AsyncAdapter`], [`TestAdapter`],
//! and the [`CableBackend`] SPI for external adapter crates (such as `nails-cable`).

use std::any::Any;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::{self, JoinHandle};

use crate::error::Result;

/// Unique handle identifying a single subscriber registration so it can be
/// cleanly unsubscribed later (Rust closures have no pointer equality).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SubscriptionId(u64);

impl SubscriptionId {
    pub fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }

    pub fn as_u64(self) -> u64 {
        self.0
    }
}

/// Callback invoked whenever a message is broadcast to a subscribed channel.
pub type MessageCallback = Arc<dyn Fn(&str) + Send + Sync + 'static>;

/// Optional callback invoked once a pub/sub subscription has been confirmed.
pub type SuccessCallback = Box<dyn FnOnce() + Send + 'static>;

/// Pub/sub subscription adapter contract (`ActionCable::SubscriptionAdapter::Base`).
pub trait SubscriptionAdapter: Send + Sync + 'static {
    fn name(&self) -> &'static str;

    /// Publishes an already-encoded `payload` to `channel`.
    fn broadcast(&self, channel: &str, payload: &str) -> Result<()>;

    /// Subscribes `callback` to `channel`, optionally invoking `on_success` once active.
    /// Returns a [`SubscriptionId`] to pass to [`SubscriptionAdapter::unsubscribe`].
    fn subscribe(&self, channel: &str, callback: MessageCallback, on_success: Option<SuccessCallback>) -> SubscriptionId;

    /// Removes the subscription registered under `id` from `channel`.
    fn unsubscribe(&self, channel: &str, id: SubscriptionId);

    /// Cleanly releases background threads, connections, or timers.
    fn shutdown(&self) {}

    /// Downcast hook for [`TestAdapter`] inspection by test helpers.
    fn as_test_adapter(&self) -> Option<&TestAdapter> {
        None
    }

    /// Channel prefix applied by this adapter (e.g. from [`ChannelPrefixAdapter`]),
    /// so test helpers inspect and clear the same prefixed keyspace as `broadcast`.
    fn channel_prefix(&self) -> Option<&str> {
        None
    }

    /// Downcast hook for adapter-specific introspection.
    fn as_any(&self) -> &dyn Any;
}

/// Adapter + optional channel prefix returned by [`CableBackend::resolve_adapter`].
pub type ResolvedAdapter = (Arc<dyn SubscriptionAdapter>, Option<String>);

type TestBroadcastBuckets = HashMap<Option<thread::ThreadId>, HashMap<String, Vec<String>>>;

/// Optional lifecycle and CLI backend SPI implemented by companion crates
/// such as `nails-cable` (mirroring `nails::jobs::backend::JobBackend`).
pub trait CableBackend: Send + Sync + 'static {
    fn as_any(&self) -> &dyn Any;

    /// Ensures backend tables or schema exist (called on boot and test setup).
    fn prepare_schema(&self) -> Result<()> {
        Ok(())
    }

    /// Resolves the active subscription adapter and optional channel prefix from
    /// environment configuration (e.g. `config/cable.yml`). Returning `Ok(None)`
    /// leaves the currently configured adapter unchanged.
    fn resolve_adapter(&self, _root: &Path, _env: &str, _for_test: bool) -> Result<Option<ResolvedAdapter>> {
        Ok(None)
    }

    /// Handles `nails cable:*` CLI commands. Returns `None` if unrecognized.
    fn run_command(&self, _command: &str, _args: &[String], _root: &Path, _env: &str) -> Option<Result<()>> {
        None
    }
}

// ---------------------------------------------------------------------------
// SubscriberMap (`ActionCable::SubscriptionAdapter::SubscriberMap`)
// ---------------------------------------------------------------------------

/// Thread-safe channel -> subscriber map matching Rails' `SubscriberMap`.
///
/// Tracks per-channel subscriber lists and tells the caller when a channel
/// transitions between 0 and 1 subscribers so external pub/sub backends only
/// subscribe/unsubscribe the underlying channel once.
pub struct SubscriberMap {
    subscribers: Mutex<HashMap<String, Vec<(SubscriptionId, MessageCallback)>>>,
}

impl Default for SubscriberMap {
    fn default() -> Self {
        Self::new()
    }
}

impl SubscriberMap {
    pub fn new() -> Self {
        Self { subscribers: Mutex::new(HashMap::new()) }
    }

    /// Adds a subscriber and invokes `on_added(id, is_new_channel)` while holding
    /// the subscriber map lock, giving async adapters full control over when
    /// confirmation callbacks fire.
    pub fn add_subscriber_hooked<F>(&self, channel: &str, callback: MessageCallback, on_added: F) -> SubscriptionId
    where
        F: FnOnce(SubscriptionId, bool),
    {
        let id = SubscriptionId::next();
        let mut map = self.subscribers.lock().unwrap_or_else(|e| e.into_inner());
        let is_new = !map.contains_key(channel);
        map.entry(channel.to_string()).or_default().push((id, callback));
        on_added(id, is_new);
        id
    }

    /// Adds a subscriber and returns its [`SubscriptionId`].
    ///
    /// If `on_new_channel` is supplied, it runs under the lock when the channel
    /// had no prior subscribers (matching `SubscriberMap#add_channel`);
    /// otherwise `on_success` runs immediately.
    pub fn add_subscriber_with<F>(&self, channel: &str, callback: MessageCallback, on_success: Option<SuccessCallback>, on_new_channel: F) -> SubscriptionId
    where
        F: FnOnce(&str, Option<SuccessCallback>),
    {
        self.add_subscriber_hooked(channel, callback, |_, is_new| {
            if is_new {
                on_new_channel(channel, on_success);
            } else if let Some(cb) = on_success {
                cb();
            }
        })
    }

    /// Adds a subscriber with no external channel hook, firing `on_success` immediately.
    pub fn add_subscriber(&self, channel: &str, callback: MessageCallback, on_success: Option<SuccessCallback>) -> SubscriptionId {
        self.add_subscriber_with(channel, callback, on_success, |_, cb| {
            if let Some(cb) = cb {
                cb();
            }
        })
    }

    /// Removes `id` from `channel`, calling `on_empty_channel` under the lock
    /// if the last subscriber for `channel` was removed.
    pub fn remove_subscriber_with<F>(&self, channel: &str, id: SubscriptionId, on_empty_channel: F) -> bool
    where
        F: FnOnce(&str),
    {
        let mut map = self.subscribers.lock().unwrap_or_else(|e| e.into_inner());
        let Some(list) = map.get_mut(channel) else {
            return false;
        };
        let before = list.len();
        list.retain(|(sub_id, _)| *sub_id != id);
        if list.len() == before {
            return false;
        }
        if list.is_empty() {
            map.remove(channel);
            on_empty_channel(channel);
        }
        true
    }

    pub fn remove_subscriber(&self, channel: &str, id: SubscriptionId) -> bool {
        self.remove_subscriber_with(channel, id, |_| {})
    }

    /// Snapshots all callbacks currently subscribed to `channel` (releasing the
    /// lock before invocation so callbacks can safely mutate subscriptions).
    pub fn snapshot(&self, channel: &str) -> Vec<MessageCallback> {
        let map = self.subscribers.lock().unwrap_or_else(|e| e.into_inner());
        map.get(channel).map_or_default(|list| list.iter().map(|(_, cb)| cb.clone()).collect())
    }

    /// Synchronously delivers `message` to every current subscriber of `channel`.
    pub fn broadcast(&self, channel: &str, message: &str) {
        let callbacks = self.snapshot(channel);
        if callbacks.is_empty() {
            return;
        }
        let guard = DeliveryGuard::enter();
        for callback in callbacks {
            callback(message);
        }
        guard.finish(channel, message.len());
    }

    /// Currently subscribed channel names (for tests and diagnostics).
    pub fn channels(&self) -> Vec<String> {
        let map = self.subscribers.lock().unwrap_or_else(|e| e.into_inner());
        map.keys().cloned().collect()
    }
}

// ---------------------------------------------------------------------------
// ChannelPrefixAdapter (`ActionCable::SubscriptionAdapter::ChannelPrefix`)
// ---------------------------------------------------------------------------

/// Prepends `"{prefix}:"` to every channel name before delegating to `inner`,
/// matching Rails' `ActionCable::SubscriptionAdapter::ChannelPrefix`.
pub struct ChannelPrefixAdapter {
    prefix: String,
    inner: Arc<dyn SubscriptionAdapter>,
}

impl ChannelPrefixAdapter {
    pub fn new(prefix: impl Into<String>, inner: Arc<dyn SubscriptionAdapter>) -> Self {
        Self { prefix: prefix.into(), inner }
    }

    pub fn wrap(prefix: Option<String>, inner: Arc<dyn SubscriptionAdapter>) -> Arc<dyn SubscriptionAdapter> {
        match prefix.filter(|p| !p.is_empty()) {
            Some(p) => Arc::new(Self::new(p, inner)),
            None => inner,
        }
    }

    fn prefixed(&self, channel: &str) -> String {
        format!("{}:{channel}", self.prefix)
    }
}

impl SubscriptionAdapter for ChannelPrefixAdapter {
    fn name(&self) -> &'static str {
        self.inner.name()
    }

    fn broadcast(&self, channel: &str, payload: &str) -> Result<()> {
        self.inner.broadcast(&self.prefixed(channel), payload)
    }

    fn subscribe(&self, channel: &str, callback: MessageCallback, on_success: Option<SuccessCallback>) -> SubscriptionId {
        self.inner.subscribe(&self.prefixed(channel), callback, on_success)
    }

    fn unsubscribe(&self, channel: &str, id: SubscriptionId) {
        self.inner.unsubscribe(&self.prefixed(channel), id);
    }

    fn shutdown(&self) {
        self.inner.shutdown();
    }

    fn as_test_adapter(&self) -> Option<&TestAdapter> {
        self.inner.as_test_adapter()
    }

    fn channel_prefix(&self) -> Option<&str> {
        Some(&self.prefix)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

// ---------------------------------------------------------------------------
// Opt-in DebugAdapter (body-free broadcast, subscription, and delivery logs)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct DeliveryFrame {
    debug_active: bool,
    stream: Option<String>,
    sockets: Vec<u64>,
}

thread_local! {
    static DELIVERY_STACK: RefCell<Vec<DeliveryFrame>> = const { RefCell::new(Vec::new()) };
}

struct DeliveryGuard {
    active: bool,
}

impl DeliveryGuard {
    fn enter() -> Self {
        DELIVERY_STACK.with(|stack| stack.borrow_mut().push(DeliveryFrame::default()));
        Self { active: true }
    }

    fn finish(mut self, fallback_stream: &str, bytes: usize) {
        self.active = false;
        let frame = DELIVERY_STACK.with(|stack| stack.borrow_mut().pop());
        if let Some(frame) = frame
            && frame.debug_active
        {
            let stream = frame.stream.as_deref().unwrap_or(fallback_stream);
            crate::log(format!("[ActionCable][debug] delivered stream={stream} bytes={bytes} local_sockets={}", frame.sockets.len()));
        }
    }
}

impl Drop for DeliveryGuard {
    fn drop(&mut self) {
        if self.active {
            let _ = DELIVERY_STACK.with(|stack| stack.borrow_mut().pop());
        }
    }
}

fn mark_debug_delivery_stream(stream: &str) {
    DELIVERY_STACK.with(|stack| {
        if let Some(top) = stack.borrow_mut().last_mut() {
            top.debug_active = true;
            if top.stream.is_none() {
                top.stream = Some(stream.to_string());
            }
        }
    });
}

/// Records that local socket `conn_id` had a WebSocket frame queued during the
/// active `SubscriberMap::broadcast` fanout (no-op outside a fanout).
pub(crate) fn record_debug_socket_delivery(conn_id: u64) {
    DELIVERY_STACK.with(|stack| {
        if let Some(top) = stack.borrow_mut().last_mut() {
            top.debug_active = true;
            if !top.sockets.contains(&conn_id) {
                top.sockets.push(conn_id);
            }
        }
    });
}

/// Pass-through [`SubscriptionAdapter`] enabled by `Cable::debug(true)` or
/// `NAILS_CABLE_DEBUG=1`. Logs adapter broadcast outcomes and marks local
/// delivery fanouts without ever logging message bodies.
pub(crate) struct DebugAdapter {
    inner: Arc<dyn SubscriptionAdapter>,
    local_subscribers: Mutex<HashMap<String, HashSet<SubscriptionId>>>,
}

impl DebugAdapter {
    pub(crate) fn wrap(debug: bool, inner: Arc<dyn SubscriptionAdapter>) -> Arc<dyn SubscriptionAdapter> {
        if debug { Arc::new(Self { inner, local_subscribers: Mutex::new(HashMap::new()) }) } else { inner }
    }

    fn local_subscriber_count(&self, channel: &str) -> usize {
        self.local_subscribers.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(channel).map_or(0, HashSet::len)
    }
}

impl SubscriptionAdapter for DebugAdapter {
    fn name(&self) -> &'static str {
        self.inner.name()
    }

    fn broadcast(&self, channel: &str, payload: &str) -> Result<()> {
        let adapter = self.inner.name();
        let bytes = payload.len();
        let local_subs = self.local_subscriber_count(channel);
        match self.inner.broadcast(channel, payload) {
            Ok(()) => {
                crate::log(format!("[ActionCable][debug] broadcast stream={channel} adapter={adapter} bytes={bytes} local_subscribers={local_subs} status=ok"));
                Ok(())
            }
            Err(err) => {
                crate::log(format!(
                    "[ActionCable][debug] broadcast stream={channel} adapter={adapter} bytes={bytes} local_subscribers={local_subs} status=error error={} ({err})",
                    err.class_name()
                ));
                Err(err)
            }
        }
    }

    fn subscribe(&self, channel: &str, callback: MessageCallback, on_success: Option<SuccessCallback>) -> SubscriptionId {
        let logical_stream = channel.to_string();
        let wrapped: MessageCallback = Arc::new(move |raw: &str| {
            mark_debug_delivery_stream(&logical_stream);
            callback(raw);
        });
        let id = self.inner.subscribe(channel, wrapped, on_success);
        self.local_subscribers.lock().unwrap_or_else(std::sync::PoisonError::into_inner).entry(channel.to_string()).or_default().insert(id);
        id
    }

    fn unsubscribe(&self, channel: &str, id: SubscriptionId) {
        {
            let mut map = self.local_subscribers.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(ids) = map.get_mut(channel) {
                ids.remove(&id);
                if ids.is_empty() {
                    map.remove(channel);
                }
            }
        }
        self.inner.unsubscribe(channel, id);
    }

    fn shutdown(&self) {
        self.inner.shutdown();
    }

    fn as_test_adapter(&self) -> Option<&TestAdapter> {
        self.inner.as_test_adapter()
    }

    fn channel_prefix(&self) -> Option<&str> {
        self.inner.channel_prefix()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

// ---------------------------------------------------------------------------
// InlineAdapter (`ActionCable::SubscriptionAdapter::Inline`)
// ---------------------------------------------------------------------------

/// Synchronous in-process pub/sub adapter. Invokes subscriber callbacks inline
/// on the broadcasting thread.
#[derive(Default)]
pub struct InlineAdapter {
    subscribers: SubscriberMap,
}

impl InlineAdapter {
    pub fn new() -> Self {
        Self::default()
    }
}

impl SubscriptionAdapter for InlineAdapter {
    fn name(&self) -> &'static str {
        "inline"
    }

    fn broadcast(&self, channel: &str, payload: &str) -> Result<()> {
        self.subscribers.broadcast(channel, payload);
        Ok(())
    }

    fn subscribe(&self, channel: &str, callback: MessageCallback, on_success: Option<SuccessCallback>) -> SubscriptionId {
        self.subscribers.add_subscriber(channel, callback, on_success)
    }

    fn unsubscribe(&self, channel: &str, id: SubscriptionId) {
        self.subscribers.remove_subscriber(channel, id);
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

// ---------------------------------------------------------------------------
// AsyncAdapter (`ActionCable::SubscriptionAdapter::Async`)
// ---------------------------------------------------------------------------

enum AsyncOp {
    Subscribe { channel: String, id: SubscriptionId, callback: MessageCallback, on_success: Option<SuccessCallback> },
    Unsubscribe { channel: String, id: SubscriptionId },
    Deliver { channel: String, payload: String },
}

/// Asynchronous in-process pub/sub adapter (Rails' default development adapter).
///
/// Executes subscribe, unsubscribe, and broadcast delivery on a dedicated
/// background executor thread in FIFO order so callers never block on slow
/// subscribers, while preserving relative ordering of subscribes and broadcasts.
pub struct AsyncAdapter {
    subscribers: Arc<SubscriberMap>,
    worker: Mutex<Option<(mpsc::Sender<AsyncOp>, JoinHandle<()>)>>,
}

impl Default for AsyncAdapter {
    fn default() -> Self {
        Self::new()
    }
}

impl AsyncAdapter {
    pub fn new() -> Self {
        let adapter = Self { subscribers: Arc::new(SubscriberMap::new()), worker: Mutex::new(None) };
        adapter.ensure_worker_tx();
        adapter
    }

    fn ensure_worker_tx(&self) -> mpsc::Sender<AsyncOp> {
        let mut slot = self.worker.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((tx, _)) = slot.as_ref() {
            return tx.clone();
        }
        let (tx, rx) = mpsc::channel::<AsyncOp>();
        let subscribers = self.subscribers.clone();
        let handle = thread::Builder::new()
            .name("nails_cable_async".into())
            .spawn(move || {
                while let Ok(op) = rx.recv() {
                    match op {
                        AsyncOp::Subscribe { channel, id, callback, on_success } => {
                            let mut map = subscribers.subscribers.lock().unwrap_or_else(|e| e.into_inner());
                            map.entry(channel).or_default().push((id, callback));
                            drop(map);
                            if let Some(cb) = on_success {
                                cb();
                            }
                        }
                        AsyncOp::Unsubscribe { channel, id } => {
                            subscribers.remove_subscriber(&channel, id);
                        }
                        AsyncOp::Deliver { channel, payload } => {
                            subscribers.broadcast(&channel, &payload);
                        }
                    }
                }
            })
            .expect("spawn nails_cable_async thread");
        *slot = Some((tx.clone(), handle));
        tx
    }

    fn push(&self, op: AsyncOp) {
        let _ = self.ensure_worker_tx().send(op);
    }
}

impl SubscriptionAdapter for AsyncAdapter {
    fn name(&self) -> &'static str {
        "async"
    }

    fn broadcast(&self, channel: &str, payload: &str) -> Result<()> {
        self.push(AsyncOp::Deliver { channel: channel.to_string(), payload: payload.to_string() });
        Ok(())
    }

    fn subscribe(&self, channel: &str, callback: MessageCallback, on_success: Option<SuccessCallback>) -> SubscriptionId {
        let id = SubscriptionId::next();
        self.push(AsyncOp::Subscribe { channel: channel.to_string(), id, callback, on_success });
        id
    }

    fn unsubscribe(&self, channel: &str, id: SubscriptionId) {
        let tx = self.worker.lock().unwrap_or_else(std::sync::PoisonError::into_inner).as_ref().map(|(tx, _)| tx.clone());
        if let Some(tx) = tx {
            let _ = tx.send(AsyncOp::Unsubscribe { channel: channel.to_string(), id });
        } else {
            self.subscribers.remove_subscriber(channel, id);
        }
    }

    fn shutdown(&self) {
        let taken = self.worker.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
        if let Some((tx, handle)) = taken {
            drop(tx);
            let _ = handle.join();
        }
        self.subscribers.subscribers.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl Drop for AsyncAdapter {
    fn drop(&mut self) {
        self.shutdown();
    }
}

// ---------------------------------------------------------------------------
// TestAdapter (`ActionCable::SubscriptionAdapter::Test`)
// ---------------------------------------------------------------------------

/// Recording subscription adapter used automatically in tests.
///
/// Extends [`AsyncAdapter`] so it works both in unit tests (recording every
/// broadcast per channel) and in system / live WebSocket tests (delivering
/// broadcasts asynchronously to live subscribers), matching Rails'
/// `ActionCable::SubscriptionAdapter::Test < Async`.
///
/// When running inside a Nails [`crate::testing::TestTransaction`], recorded
/// broadcasts are scoped to the current test thread so parallel `nails test`
/// runs never pollute each other. Outside a test transaction (such as system
/// tests or multi-threaded WebSocket tests), broadcasts share a single bucket.
pub struct TestAdapter {
    inner: AsyncAdapter,
    channels_data: Mutex<TestBroadcastBuckets>,
}

impl Default for TestAdapter {
    fn default() -> Self {
        Self::new()
    }
}

impl TestAdapter {
    pub fn new() -> Self {
        Self { inner: AsyncAdapter::new(), channels_data: Mutex::new(HashMap::new()) }
    }

    fn bucket_key() -> Option<thread::ThreadId> {
        crate::testing::in_test_transaction().then(|| thread::current().id())
    }

    /// Recorded raw JSON payloads broadcast to `channel`.
    pub fn broadcasts(&self, channel: &str) -> Vec<String> {
        let key = Self::bucket_key();
        self.channels_data.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&key).and_then(|m| m.get(channel)).cloned().unwrap_or_default()
    }

    /// Clears recorded payloads for a single `channel`.
    pub fn clear_messages(&self, channel: &str) {
        let key = Self::bucket_key();
        let mut guard = self.channels_data.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.entry(key).or_default().insert(channel.to_string(), Vec::new());
    }

    /// Clears all recorded payloads in the current test scope.
    pub fn clear(&self) {
        let key = Self::bucket_key();
        self.channels_data.lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&key);
    }

    /// Replaces the recorded payloads for `channel` (used by `new_broadcasts_from`).
    pub(crate) fn set_messages(&self, channel: &str, messages: Vec<String>) {
        let key = Self::bucket_key();
        let mut guard = self.channels_data.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.entry(key).or_default().insert(channel.to_string(), messages);
    }
}

impl SubscriptionAdapter for TestAdapter {
    fn name(&self) -> &'static str {
        "test"
    }

    fn broadcast(&self, channel: &str, payload: &str) -> Result<()> {
        let key = Self::bucket_key();
        self.channels_data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(key)
            .or_default()
            .entry(channel.to_string())
            .or_default()
            .push(payload.to_string());
        self.inner.broadcast(channel, payload)
    }

    fn subscribe(&self, channel: &str, callback: MessageCallback, on_success: Option<SuccessCallback>) -> SubscriptionId {
        self.inner.subscribe(channel, callback, on_success)
    }

    fn unsubscribe(&self, channel: &str, id: SubscriptionId) {
        self.inner.unsubscribe(channel, id);
    }

    fn shutdown(&self) {
        self.inner.shutdown();
    }

    fn as_test_adapter(&self) -> Option<&TestAdapter> {
        Some(self)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}
