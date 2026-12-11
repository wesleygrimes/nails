//! Action Cable testing helpers mirroring `ActionCable::TestHelper`,
//! `ActionCable::Connection::TestCase`, and `ActionCable::Channel::TestCase`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Serialize;

use crate::cable::adapter::{InlineAdapter, SubscriptionAdapter, TestAdapter};
use crate::cable::channel::{ActionData, Channel, ChannelCtx, ChannelTransport, CustomStreamFn, ErasedChannel, TypedChannel};
use crate::cable::connection::{Broadcastable, Connection, ConnectionCtx, ConnectionIdentifiers, ConnectionSink, ConnectionValues};
use crate::cable::protocol::{CableError, disconnect_frame};
use crate::cable::server;
use crate::controller::Request;
use crate::cookies::Cookies;
use crate::error::{Error, Result};
use crate::params::Params;
use crate::session::Session;

const TEST_SIGNING_KEY: [u8; 32] = [0x11; 32];
const TEST_ENCRYPTION_KEY: [u8; 32] = [0x22; 32];
const CHANNEL_IDENTIFIER: &str = "test_stub";

fn require_test_adapter() -> Arc<dyn SubscriptionAdapter> {
    let pubsub = server::server().pubsub();
    assert!(pubsub.as_test_adapter().is_some(), "Action Cable broadcast assertions require TestAdapter (active adapter is {:?})", pubsub.name());
    pubsub
}

fn with_test_adapter<T>(stream: &str, f: impl FnOnce(&TestAdapter, &str) -> T) -> T {
    let pubsub = require_test_adapter();
    let test = pubsub.as_test_adapter().expect("checked above");
    match pubsub.channel_prefix() {
        Some(prefix) if !prefix.is_empty() => {
            let prefixed = format!("{prefix}:{stream}");
            f(test, &prefixed)
        }
        _ => f(test, stream),
    }
}

/// Clears all recorded broadcasts in the current test scope (no-op if the active
/// adapter is not [`TestAdapter`]).
pub fn clear_broadcasts() {
    let pubsub = server::server().pubsub();
    if let Some(test) = pubsub.as_test_adapter() {
        test.clear();
    }
}

/// Clears recorded broadcasts for a single stream.
pub fn clear_broadcasts_for(stream: impl AsRef<str>) {
    with_test_adapter(stream.as_ref(), super::adapter::TestAdapter::clear_messages);
}

/// Returns all raw JSON payload strings broadcast to `stream` so far.
pub fn raw_broadcasts(stream: impl AsRef<str>) -> Vec<String> {
    with_test_adapter(stream.as_ref(), super::adapter::TestAdapter::broadcasts)
}

/// Returns all JSON-decoded messages broadcast to `stream` so far.
pub fn broadcasts(stream: impl AsRef<str>) -> Vec<serde_json::Value> {
    raw_broadcasts(stream).into_iter().map(|raw| serde_json::from_str(&raw).unwrap_or(serde_json::Value::String(raw))).collect()
}

fn new_broadcasts_from<R>(stream: &str, block: impl FnOnce() -> R) -> (Vec<String>, R) {
    let old = with_test_adapter(stream, |t, key| {
        let old = t.broadcasts(key);
        t.clear_messages(key);
        old
    });
    let result = block();
    let new = with_test_adapter(stream, |t, key| {
        let new = t.broadcasts(key);
        let mut restored = old;
        restored.extend(new.iter().cloned());
        t.set_messages(key, restored);
        new
    });
    (new, result)
}

/// `capture_broadcasts("messages") { ... }`: returns JSON-decoded messages
/// broadcast to `stream` while `block` executes.
pub fn capture_broadcasts<R>(stream: impl AsRef<str>, block: impl FnOnce() -> R) -> Vec<serde_json::Value> {
    let (raw, _) = new_broadcasts_from(stream.as_ref(), block);
    raw.into_iter().map(|m| serde_json::from_str(&m).unwrap_or(serde_json::Value::String(m))).collect()
}

/// `assert_broadcasts("messages", 2) { ... }`: asserts `block` broadcasts
/// exactly `expected` messages to `stream`.
#[track_caller]
pub fn assert_broadcasts<R>(stream: impl AsRef<str>, expected: usize, block: impl FnOnce() -> R) -> R {
    let stream = stream.as_ref();
    let (new, result) = new_broadcasts_from(stream, block);
    assert_eq!(new.len(), expected, "{expected} broadcasts to {stream} expected, but {} were sent", new.len());
    result
}

/// Non-block form: asserts `stream` currently has `expected` recorded broadcasts.
#[track_caller]
pub fn assert_broadcasts_count(stream: impl AsRef<str>, expected: usize) {
    let stream = stream.as_ref();
    let actual = raw_broadcasts(stream).len();
    assert_eq!(actual, expected, "{expected} broadcasts to {stream} expected, but {actual} were sent");
}

/// `assert_no_broadcasts("messages") { ... }`
#[track_caller]
pub fn assert_no_broadcasts<R>(stream: impl AsRef<str>, block: impl FnOnce() -> R) -> R {
    assert_broadcasts(stream, 0, block)
}

/// Non-block form: asserts zero broadcasts have been recorded on `stream`.
#[track_caller]
pub fn assert_no_broadcasts_on(stream: impl AsRef<str>) {
    assert_broadcasts_count(stream, 0);
}

/// `assert_broadcast_on("messages", json!({ "text": "hello" })) { ... }`:
/// asserts `block` broadcasts a message JSON-equal to `expected` on `stream`.
#[track_caller]
pub fn assert_broadcast_on<T: Serialize, R>(stream: impl AsRef<str>, expected: &T, block: impl FnOnce() -> R) -> R {
    let stream = stream.as_ref();
    let expected_val = serde_json::to_value(expected).expect("serialize expected broadcast");
    let (new, result) = new_broadcasts_from(stream, block);
    check_broadcast_present(stream, &expected_val, &new);
    result
}

/// Non-block form: asserts a message JSON-equal to `expected` was broadcast to `stream`.
#[track_caller]
pub fn assert_broadcast_sent<T: Serialize>(stream: impl AsRef<str>, expected: &T) {
    let stream = stream.as_ref();
    let expected_val = serde_json::to_value(expected).expect("serialize expected broadcast");
    let messages = raw_broadcasts(stream);
    check_broadcast_present(stream, &expected_val, &messages);
}

/// Channel-scoped broadcast assertions for tests, blanket-implemented for every
/// [`Channel`] whenever `nails::testing::*` is in scope:
///
/// ```ignore
/// ChatChannel::assert_broadcasts(&room, 1, || {
///     ch.perform("speak", json!({ "body": "hi" }));
/// });
/// ```
pub trait ChannelTestAssertions: Channel + Sized {
    /// Returns all JSON-decoded broadcasts recorded for `target` on this channel.
    fn broadcasts(target: &(impl Broadcastable + ?Sized)) -> Vec<serde_json::Value> {
        broadcasts(Self::broadcasting_for(target))
    }

    /// Clears recorded broadcasts for `target` on this channel.
    fn clear_broadcasts(target: &(impl Broadcastable + ?Sized)) {
        clear_broadcasts_for(Self::broadcasting_for(target));
    }

    /// Captures JSON-decoded broadcasts sent for `target` on this channel while `block` executes.
    fn capture_broadcasts<R>(target: &(impl Broadcastable + ?Sized), block: impl FnOnce() -> R) -> Vec<serde_json::Value> {
        capture_broadcasts(Self::broadcasting_for(target), block)
    }

    /// Asserts `block` broadcasts exactly `expected` messages for `target` on this channel.
    #[track_caller]
    fn assert_broadcasts<R>(target: &(impl Broadcastable + ?Sized), expected: usize, block: impl FnOnce() -> R) -> R {
        assert_broadcasts(Self::broadcasting_for(target), expected, block)
    }

    /// Non-block form: asserts `target` on this channel currently has `expected` recorded broadcasts.
    #[track_caller]
    fn assert_broadcasts_count(target: &(impl Broadcastable + ?Sized), expected: usize) {
        assert_broadcasts_count(Self::broadcasting_for(target), expected);
    }

    /// Asserts `block` sends zero broadcasts for `target` on this channel.
    #[track_caller]
    fn assert_no_broadcasts<R>(target: &(impl Broadcastable + ?Sized), block: impl FnOnce() -> R) -> R {
        assert_no_broadcasts(Self::broadcasting_for(target), block)
    }

    /// Non-block form: asserts zero broadcasts have been recorded for `target` on this channel.
    #[track_caller]
    fn assert_no_broadcasts_on(target: &(impl Broadcastable + ?Sized)) {
        assert_no_broadcasts_on(Self::broadcasting_for(target));
    }

    /// Asserts `block` broadcasts a message JSON-equal to `expected` for `target` on this channel.
    #[track_caller]
    fn assert_broadcast_on<T: Serialize, R>(target: &(impl Broadcastable + ?Sized), expected: &T, block: impl FnOnce() -> R) -> R {
        assert_broadcast_on(Self::broadcasting_for(target), expected, block)
    }

    /// Non-block form: asserts a message JSON-equal to `expected` was broadcast for `target` on this channel.
    #[track_caller]
    fn assert_broadcast_sent<T: Serialize>(target: &(impl Broadcastable + ?Sized), expected: &T) {
        assert_broadcast_sent(Self::broadcasting_for(target), expected);
    }
}

impl<C: Channel> ChannelTestAssertions for C {}

#[track_caller]
fn check_broadcast_present(stream: &str, expected: &serde_json::Value, messages: &[String]) {
    let decoded: Vec<serde_json::Value> = messages.iter().map(|m| serde_json::from_str(m).unwrap_or_else(|_| serde_json::Value::String(m.clone()))).collect();
    if decoded.iter().any(|m| m == expected) {
        return;
    }
    assert!(!decoded.is_empty(), "No messages sent with {expected} to {stream}\nNo message found for {stream}");
    let found: Vec<String> = decoded.iter().map(ToString::to_string).collect();
    panic!("No messages sent with {expected} to {stream}\nMessage(s) found:\n{}", found.join("\n"));
}

// ---------------------------------------------------------------------------
// ConnectionTest (`ActionCable::Connection::TestCase`)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct TestConnectionSink {
    frames: Mutex<Vec<serde_json::Value>>,
    closed: std::sync::atomic::AtomicBool,
}

impl ConnectionSink for TestConnectionSink {
    fn transmit(&self, frame: serde_json::Value) {
        self.frames.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push(frame);
    }

    fn close(&self, reason: Option<String>, reconnect: bool) {
        if !self.closed.swap(true, std::sync::atomic::Ordering::AcqRel) {
            self.frames.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push(disconnect_frame(reason.as_deref(), reconnect));
        }
    }
}

/// Unit test harness for [`Connection`] implementations (`ActionCable::Connection::TestCase`).
pub struct ConnectionTest<C: Connection> {
    path: String,
    headers: Vec<(String, String)>,
    params: Params,
    cookies_plain: BTreeMap<String, String>,
    cookies_signed: BTreeMap<String, String>,
    cookies_encrypted: BTreeMap<String, String>,
    session: Session,
    connection: Option<C>,
    ctx: Option<ConnectionCtx>,
    sink: Arc<TestConnectionSink>,
}

impl<C: Connection> Default for ConnectionTest<C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<C: Connection> ConnectionTest<C> {
    pub fn new() -> Self {
        Self {
            path: crate::cable::protocol::DEFAULT_MOUNT_PATH.to_string(),
            headers: vec![("host".into(), "www.example.com".into())],
            params: Params::new(),
            cookies_plain: BTreeMap::new(),
            cookies_signed: BTreeMap::new(),
            cookies_encrypted: BTreeMap::new(),
            session: Session::default(),
            connection: None,
            ctx: None,
            sink: Arc::new(TestConnectionSink::default()),
        }
    }

    pub fn path(mut self, path: impl Into<String>) -> Self {
        self.path = path.into();
        self
    }

    pub fn header(&mut self, name: impl Into<String>, value: impl Into<String>) -> &mut Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    pub fn param(&mut self, name: impl Into<String>, value: impl Into<String>) -> &mut Self {
        self.params.insert(name, value);
        self
    }

    pub fn cookie(&mut self, name: impl Into<String>, value: impl Into<String>) -> &mut Self {
        self.cookies_plain.insert(name.into(), value.into());
        self
    }

    pub fn signed_cookie(&mut self, name: impl Into<String>, value: impl Into<String>) -> &mut Self {
        self.cookies_signed.insert(name.into(), value.into());
        self
    }

    pub fn encrypted_cookie(&mut self, name: impl Into<String>, value: impl Into<String>) -> &mut Self {
        self.cookies_encrypted.insert(name.into(), value.into());
        self
    }

    pub fn session_value(&mut self, key: impl Into<String>, value: impl Into<String>) -> &mut Self {
        self.session.insert(&key.into(), value);
        self
    }

    fn build_ctx(&self) -> ConnectionCtx {
        let mut jar = Cookies::new(None, TEST_SIGNING_KEY, TEST_ENCRYPTION_KEY);
        for (k, v) in &self.cookies_plain {
            jar.set(k, v);
        }
        for (k, v) in &self.cookies_signed {
            jar.set_signed(k, v);
        }
        for (k, v) in &self.cookies_encrypted {
            jar.set_encrypted(k, v);
        }
        let header: Vec<String> = jar.outgoing.iter().filter_map(|c| c.split(';').next().map(str::to_string)).collect();
        let cookie_header = if header.is_empty() { None } else { Some(header.join("; ")) };
        let cookies = Cookies::new(cookie_header.as_deref(), TEST_SIGNING_KEY, TEST_ENCRYPTION_KEY);

        let mut headers = self.headers.clone();
        if let Some(ch) = cookie_header {
            headers.push(("cookie".into(), ch));
        }

        let (path, query) = self.path.split_once('?').map(|(p, q)| (p.to_string(), q.to_string())).unwrap_or((self.path.clone(), String::new()));
        let mut params = Params::new();
        params.parse_urlencoded(query.as_bytes());
        for (k, v) in self.params.iter() {
            params.insert(k, v);
        }

        let request = Request { method: "GET".into(), path, query_string: query, headers, body: vec![], remote_ip: "127.0.0.1".into(), trusted_proxy: true };
        let mut ctx = ConnectionCtx::new(request, params, cookies, self.session.clone(), None, Vec::new());
        ctx.set_sink(self.sink.clone());
        ctx
    }

    /// Runs `C::connect`. Only stores the connection if `connect` succeeds.
    pub fn connect(&mut self) -> Result<()> {
        self.sink = Arc::new(TestConnectionSink::default());
        let mut ctx = self.build_ctx();
        let mut conn = C::default();
        conn.connect(&mut ctx)?;
        self.connection = Some(conn);
        self.ctx = Some(ctx);
        Ok(())
    }

    /// Asserts that `connect()` rejects the connection with [`CableError::Unauthorized`]
    /// (`assert_reject_connection { connect }`).
    #[track_caller]
    pub fn assert_reject_connection(&mut self) {
        match self.connect() {
            Err(Error::Cable(CableError::Unauthorized)) => {}
            Ok(()) => panic!("Expected to reject connection but no rejection was made"),
            Err(other) => panic!("Expected connection rejection (Unauthorized), got: {other}"),
        }
    }

    /// Runs `C::disconnect` on the connected instance.
    pub fn disconnect(&mut self) {
        let mut conn = self.connection.take().expect("Must be connected!");
        let mut ctx = self.ctx.take().expect("Must be connected!");
        conn.disconnect(&mut ctx);
    }

    pub fn connection(&self) -> &C {
        self.connection.as_ref().expect("Must be connected!")
    }

    pub fn ctx(&self) -> &ConnectionCtx {
        self.ctx.as_ref().expect("Must be connected!")
    }

    pub fn connection_identifier(&self) -> String {
        self.ctx().connection_identifier()
    }

    /// Frames transmitted via `ctx.transmit` or `ctx.close` during connection callbacks.
    pub fn transmissions(&self) -> Vec<serde_json::Value> {
        self.sink.frames.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
    }

    /// Returns `true` if `ctx.close(...)` was called during connection callbacks.
    pub fn is_closed(&self) -> bool {
        self.sink.closed.load(std::sync::atomic::Ordering::Acquire)
    }
}

// ---------------------------------------------------------------------------
// ChannelTest (`ActionCable::Channel::TestCase`)
// ---------------------------------------------------------------------------

struct TestTransport {
    frames: Mutex<Vec<serde_json::Value>>,
    pending_custom: Mutex<Vec<(String, CustomStreamFn)>>,
}

impl TestTransport {
    fn new() -> Self {
        Self { frames: Mutex::new(Vec::new()), pending_custom: Mutex::new(Vec::new()) }
    }
}

impl ChannelTransport for TestTransport {
    fn send_frame(&self, frame: serde_json::Value) {
        self.frames.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push(frame);
    }

    fn dispatch_custom_stream(&self, _identifier: String, payload: String, callback: CustomStreamFn) {
        self.pending_custom.lock().unwrap_or_else(|e| e.into_inner()).push((payload, callback));
    }
}

struct TestTimerState {
    interval: Duration,
    elapsed: Duration,
    stopped: bool,
}

/// Functional test harness for [`Channel`] implementations (`ActionCable::Channel::TestCase`).
pub struct ChannelTest<C: Channel> {
    identifiers: ConnectionIdentifiers,
    values: ConnectionValues,
    local_adapter: Arc<InlineAdapter>,
    transport: Arc<TestTransport>,
    subscription: Option<TypedChannel<C>>,
    timers: Vec<TestTimerState>,
}

impl<C: Channel> Default for ChannelTest<C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<C: Channel> ChannelTest<C> {
    pub fn new() -> Self {
        Self {
            identifiers: ConnectionIdentifiers::new(),
            values: ConnectionValues::default(),
            local_adapter: Arc::new(InlineAdapter::new()),
            transport: Arc::new(TestTransport::new()),
            subscription: None,
            timers: Vec::new(),
        }
    }

    /// Stubs a connection identifier (`stub_connection(current_user: user)`).
    pub fn stub_connection(&mut self, key: impl Into<String>, value: &(impl Broadcastable + ?Sized)) -> &mut Self {
        self.identifiers.set(key, value);
        self
    }

    /// Stubs a raw string connection identifier.
    pub fn stub_connection_raw(&mut self, key: impl Into<String>, value: impl Into<String>) -> &mut Self {
        self.identifiers.set_raw(key, value);
        self
    }

    /// Stubs a typed `Current` value readable via `Current::user(ctx)` or `ctx.current::<T>()`.
    pub fn stub_current<T: Send + Sync + 'static>(&mut self, value: T) -> &mut Self {
        self.values.set(value);
        if let Some(sub) = self.subscription.as_mut() {
            sub.sync_connection_values(Arc::new(self.values.clone()));
        }
        self
    }

    /// Alias for [`ChannelTest::stub_current`].
    pub fn stub_value<T: Send + Sync + 'static>(&mut self, value: T) -> &mut Self {
        self.stub_current(value)
    }

    /// Subscribes to the channel with the given JSON object parameters.
    pub fn subscribe(&mut self, params: serde_json::Value) -> &mut Self {
        let map = match params {
            serde_json::Value::Object(m) => m,
            serde_json::Value::Null => serde_json::Map::new(),
            other => panic!("ChannelTest::subscribe expects a JSON object or null, got {other}"),
        };
        let transport = Arc::new(TestTransport::new());
        let local_adapter = Arc::new(InlineAdapter::new());
        // ChannelTest uses an adapter that forwards `broadcast` to the global server
        // (so `assert_broadcasts` / `assert_broadcast_on` see broadcasts made by the channel)
        // while keeping stream subscriptions synchronous & isolated in `local_adapter`.
        let bridge = Arc::new(TestChannelAdapter { local: local_adapter.clone() });
        let ctx = ChannelCtx::new(
            CHANNEL_IDENTIFIER.to_string(),
            C::name().to_string(),
            C::channel_name(),
            map,
            self.identifiers.clone(),
            Arc::new(self.values.clone()),
            bridge,
            transport.clone(),
            Vec::new(),
            false,
        );
        let mut ch = TypedChannel::new(C::default(), ctx);
        let accepted = ch.subscribe_to_channel().expect("subscribe_to_channel failed");
        let timers = if accepted {
            ch.timer_intervals().into_iter().map(|interval| TestTimerState { interval, elapsed: Duration::ZERO, stopped: false }).collect()
        } else {
            Vec::new()
        };
        self.transport = transport;
        self.local_adapter = local_adapter;
        self.timers = timers;
        self.subscription = Some(ch);
        self.drain_custom_streams();
        self
    }

    /// Subscribes to the channel with empty parameters.
    pub fn subscribe_empty(&mut self) -> &mut Self {
        self.subscribe(serde_json::json!({}))
    }

    /// Unsubscribes the active subscription and stops all periodic timers.
    pub fn unsubscribe(&mut self) {
        self.check_subscribed();
        for timer in &mut self.timers {
            timer.stopped = true;
        }
        if let Some(sub) = self.subscription.as_mut() {
            sub.unsubscribe_from_channel();
        }
    }

    /// Invokes a named channel action (`perform :speak, message: "Hello"`).
    pub fn perform(&mut self, action: &str, data: impl Into<ActionData>) {
        self.check_subscribed();
        let ActionData(data) = data.into();
        let mut obj = match data {
            serde_json::Value::Object(m) => m,
            serde_json::Value::Null => serde_json::Map::new(),
            other => panic!("ChannelTest::perform expects a JSON object or null, got {other}"),
        };
        obj.insert("action".into(), serde_json::Value::String(action.to_string()));
        let sub = self.subscription.as_mut().unwrap();
        sub.perform_action(serde_json::Value::Object(obj), &[]).expect("perform_action failed");
        self.drain_custom_streams();
    }

    /// Invokes a named channel action with empty data (`perform :appear`).
    pub fn perform_empty(&mut self, action: &str) {
        self.perform(action, serde_json::json!({}));
    }

    /// Invokes the default `receive` action (no `"action"` key).
    pub fn receive(&mut self, data: impl Into<ActionData>) {
        self.check_subscribed();
        let ActionData(data) = data.into();
        let sub = self.subscription.as_mut().unwrap();
        sub.perform_action(data, &[]).expect("receive failed");
        self.drain_custom_streams();
    }

    /// Advances simulated periodic timer time by `duration`, firing any registered
    /// timers for every elapsed interval (`advance_time 5.seconds`).
    pub fn advance_time(&mut self, duration: Duration) {
        let count = self.timers.len();
        for idx in 0..count {
            if self.timers[idx].stopped {
                continue;
            }
            let interval = self.timers[idx].interval;
            self.timers[idx].elapsed += duration;
            while !self.timers[idx].stopped && self.timers[idx].elapsed >= interval {
                self.timers[idx].elapsed -= interval;
                if let Some(sub) = self.subscription.as_mut() {
                    sub.fire_timer(idx).expect("periodic timer callback failed");
                }
                self.drain_custom_streams();
            }
        }
    }

    /// Delivers a JSON broadcast directly into the test channel's active stream
    /// subscribers so both default and custom stream handlers can be unit-tested.
    pub fn deliver_broadcast<T: Serialize>(&mut self, stream: &str, message: &T) {
        let encoded = serde_json::to_string(message).expect("serialize test broadcast");
        self.local_adapter.broadcast(stream, &encoded).expect("deliver local broadcast");
        self.drain_custom_streams();
    }

    /// Delivers a raw string broadcast directly into the test channel's active stream.
    pub fn deliver_raw_broadcast(&mut self, stream: &str, raw: &str) {
        self.local_adapter.broadcast(stream, raw).expect("deliver local raw broadcast");
        self.drain_custom_streams();
    }

    fn drain_custom_streams(&mut self) {
        loop {
            let pending: Vec<(String, CustomStreamFn)> = std::mem::take(&mut *self.transport.pending_custom.lock().unwrap_or_else(|e| e.into_inner()));
            if pending.is_empty() {
                break;
            }
            if let Some(sub) = self.subscription.as_mut() {
                for (payload, cb) in pending {
                    sub.handle_custom_stream(&payload, &cb).expect("custom stream callback failed");
                }
            }
        }
    }

    pub fn channel(&self) -> &C {
        &self.subscription.as_ref().expect("Must be subscribed!").inner
    }

    pub fn channel_mut(&mut self) -> &mut C {
        &mut self.subscription.as_mut().expect("Must be subscribed!").inner
    }

    pub fn ctx(&self) -> &ChannelCtx {
        &self.subscription.as_ref().expect("Must be subscribed!").ctx
    }

    pub fn is_confirmed(&self) -> bool {
        self.subscription.as_ref().is_some_and(|s| s.ctx.is_confirmed())
    }

    pub fn is_rejected(&self) -> bool {
        self.subscription.as_ref().is_some_and(|s| s.ctx.is_rejected())
    }

    #[track_caller]
    pub fn assert_confirmed(&self) {
        assert!(self.is_confirmed(), "Expected subscription to be confirmed, but it was not");
    }

    #[track_caller]
    pub fn assert_rejected(&self) {
        assert!(self.is_rejected(), "Expected subscription to be rejected, but it was not");
    }

    /// All message payloads transmitted via `ctx.transmit` or default streams
    /// (excluding protocol control frames like `confirm_subscription`).
    pub fn transmissions(&self) -> Vec<serde_json::Value> {
        self.transport.frames.lock().unwrap_or_else(std::sync::PoisonError::into_inner).iter().filter_map(|frame| frame.get("message").cloned()).collect()
    }

    /// All raw wire frames emitted by the channel, including `confirm_subscription`
    /// and `reject_subscription`.
    pub fn raw_frames(&self) -> Vec<serde_json::Value> {
        self.transport.frames.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
    }

    /// Names of all streams currently started by this channel.
    pub fn stream_names(&self) -> Vec<String> {
        self.ctx().stream_names()
    }

    #[track_caller]
    pub fn assert_no_streams(&self) {
        self.check_subscribed();
        let names = self.stream_names();
        assert!(names.is_empty(), "No streams started was expected, but {} found: {names:?}", names.len());
    }

    #[track_caller]
    pub fn assert_has_stream(&self, stream: &str) {
        self.check_subscribed();
        let names = self.stream_names();
        assert!(names.iter().any(|s| s == stream), "Stream {stream} has not been started (active: {names:?})");
    }

    #[track_caller]
    pub fn assert_has_stream_for(&self, target: &(impl Broadcastable + ?Sized)) {
        self.assert_has_stream(&C::broadcasting_for(target));
    }

    #[track_caller]
    pub fn assert_has_no_stream(&self, stream: &str) {
        self.check_subscribed();
        let names = self.stream_names();
        assert!(!names.iter().any(|s| s == stream), "Stream {stream} has been started");
    }

    #[track_caller]
    pub fn assert_has_no_stream_for(&self, target: &(impl Broadcastable + ?Sized)) {
        self.assert_has_no_stream(&C::broadcasting_for(target));
    }

    #[track_caller]
    fn check_subscribed(&self) {
        assert!(self.subscription.is_some() && !self.is_rejected(), "Must be subscribed!");
    }
}

/// Bridges `ChannelTest`: `subscribe`/`unsubscribe` go to the synchronous local
/// `InlineAdapter`, while `broadcast` goes through the global `CableServer` so
/// `assert_broadcasts` / `assert_broadcast_on` observe channel broadcasts.
struct TestChannelAdapter {
    local: Arc<InlineAdapter>,
}

impl SubscriptionAdapter for TestChannelAdapter {
    fn name(&self) -> &'static str {
        "test_channel"
    }

    fn broadcast(&self, channel: &str, payload: &str) -> Result<()> {
        server::broadcast_raw(channel, payload)
    }

    fn subscribe(
        &self,
        channel: &str,
        callback: crate::cable::adapter::MessageCallback,
        on_success: Option<crate::cable::adapter::SuccessCallback>,
    ) -> crate::cable::adapter::SubscriptionId {
        self.local.subscribe(channel, callback, on_success)
    }

    fn unsubscribe(&self, channel: &str, id: crate::cable::adapter::SubscriptionId) {
        self.local.unsubscribe(channel, id);
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}
