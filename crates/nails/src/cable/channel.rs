//! Action Cable channels (`ActionCable::Channel::Base`), naming, streams,
//! callbacks, periodic timers, and channel-scoped broadcasting.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Serialize;

use crate::cable::adapter::{MessageCallback, SubscriptionAdapter, SubscriptionId};
use crate::cable::connection::{Broadcastable, ConnectionIdentifiers, ConnectionValues};
use crate::cable::protocol::{CableError, confirm_subscription_frame, message_frame, reject_subscription_frame, truncate_log};
use crate::controller::HasCurrent;
use crate::error::{Error, Result};

/// Structured JSON payload passed to [`Channel::perform`] and [`Channel::receive`].
///
/// Wraps `serde_json::Value` (`Json`) with typed field helpers (`str`, `i64`, `bool`),
/// serde deserialization (`parse::<T>()`), and Rails-style [`crate::Params`] conversion
/// (`to_params()`), while implementing `Deref<Target = serde_json::Value>` for direct
/// JSON indexing (`data["key"]`) and `Serialize` for forwarding via `ctx.transmit(&data)`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct ActionData(pub serde_json::Value);

impl ActionData {
    /// Returns a string field from a JSON object payload.
    pub fn str(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(serde_json::Value::as_str)
    }

    /// Returns an integer field (accepting JSON numbers or numeric strings).
    pub fn i64(&self, key: &str) -> Option<i64> {
        match self.0.get(key)? {
            serde_json::Value::Number(n) => n.as_i64(),
            serde_json::Value::String(s) => s.parse().ok(),
            _ => None,
        }
    }

    /// Returns a boolean field from a JSON object payload.
    pub fn bool(&self, key: &str) -> Option<bool> {
        self.0.get(key).and_then(serde_json::Value::as_bool)
    }

    /// Returns a floating-point field (accepting JSON numbers or numeric strings).
    pub fn f64(&self, key: &str) -> Option<f64> {
        match self.0.get(key)? {
            serde_json::Value::Number(n) => n.as_f64(),
            serde_json::Value::String(s) => s.parse().ok(),
            _ => None,
        }
    }

    /// Deserializes the payload into a strongly typed `serde::Deserialize` struct.
    pub fn parse<T: serde::de::DeserializeOwned>(&self) -> Result<T> {
        serde_json::from_value(self.0.clone()).map_err(|e| Error::Cable(CableError::MalformedCommand(safe_serde_error(&e))))
    }

    /// Flattens the JSON object into Rails-style [`crate::Params`] (`{"post": {"title": "x"}}` -> `post[title]`),
    /// matching controller JSON body parsing so `Model::new(&data.to_params().require("post")?)` works identically.
    pub fn to_params(&self) -> crate::Params {
        let mut params = crate::Params::new();
        crate::app::flatten_json("", &self.0, &mut params);
        params
    }

    pub fn as_json(&self) -> &serde_json::Value {
        &self.0
    }

    pub fn into_json(self) -> serde_json::Value {
        self.0
    }
}

impl std::ops::Deref for ActionData {
    type Target = serde_json::Value;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl From<serde_json::Value> for ActionData {
    fn from(value: serde_json::Value) -> Self {
        Self(value)
    }
}

impl From<ActionData> for serde_json::Value {
    fn from(data: ActionData) -> Self {
        data.0
    }
}

/// Formats a `serde_json::Error` without embedding raw user input literals (which
/// could leak `filter_parameters` values like PINs/passwords on type mismatches).
fn safe_serde_error(err: &serde_json::Error) -> String {
    match err.classify() {
        serde_json::error::Category::Syntax | serde_json::error::Category::Eof => "malformed JSON payload".to_string(),
        serde_json::error::Category::Io => "I/O error deserializing payload".to_string(),
        serde_json::error::Category::Data => {
            let msg = err.to_string();
            if msg.starts_with("missing field ") { msg } else { "invalid payload data (type or value mismatch)".to_string() }
        }
    }
}

/// Computes the wire class name for a Rust [`Channel`] type (defaulting to the
/// short type name, e.g. `app::channels::chat::ChatChannel` -> `"ChatChannel"`),
/// matching `nails::jobs::default_job_name`.
pub fn default_channel_name<C: Channel>() -> &'static str {
    let full = std::any::type_name::<C>();
    full.rsplit("::").next().unwrap_or(full)
}

/// Computes Rails' `Channel::Naming.channel_name`: strips a trailing `"Channel"`,
/// converts `"::"` namespace separators to `":"`, and underscores each segment.
///
/// ```
/// assert_eq!(nails::cable::channel_name_from_wire("ChatChannel"), "chat");
/// assert_eq!(nails::cable::channel_name_from_wire("Chats::AppearancesChannel"), "chats:appearances");
/// assert_eq!(nails::cable::channel_name_from_wire("FooChats::BarAppearancesChannel"), "foo_chats:bar_appearances");
/// ```
pub fn channel_name_from_wire(wire_name: &str) -> String {
    let stripped = wire_name.strip_suffix("Channel").unwrap_or(wire_name);
    stripped.split("::").map(cruet::to_snake_case).collect::<Vec<_>>().join(":")
}

/// Computes `broadcasting_for` for a channel's `channel_name` and a [`Broadcastable`] target.
pub fn format_broadcasting(channel_name: &str, target: &(impl Broadcastable + ?Sized)) -> String {
    let param = target.to_broadcasting_param();
    if param.is_empty() { channel_name.to_string() } else { format!("{channel_name}:{param}") }
}

type PeriodicCallback<C> = Arc<dyn Fn(&mut C, &mut ChannelCtx) -> Result<()> + Send + Sync>;

/// Periodic timer declaration on a [`Channel`] (`periodically :tick, every: 5.seconds`).
pub struct PeriodicTimer<C: Channel> {
    pub(crate) interval: Duration,
    pub(crate) callback: PeriodicCallback<C>,
}

impl<C: Channel> PeriodicTimer<C> {
    /// Schedules `callback` to run every `interval` while a client is subscribed.
    ///
    /// # Panics
    /// Panics if `interval` is zero (matching Rails' `Expected every: to be a positive number of seconds`).
    pub fn every(interval: Duration, callback: impl Fn(&mut C, &mut ChannelCtx) -> Result<()> + Send + Sync + 'static) -> Self {
        assert!(!interval.is_zero(), "Expected periodic timer interval to be positive");
        Self { interval, callback: Arc::new(callback) }
    }

    pub fn interval(&self) -> Duration {
        self.interval
    }
}

/// How incoming custom stream payloads are dispatched to user callbacks.
pub(crate) type CustomStreamFn = Arc<dyn Fn(&mut dyn std::any::Any, &str, &mut ChannelCtx) -> Result<()> + Send + Sync>;

/// Sink used by [`ChannelCtx`] to send wire frames back to the WebSocket (or `TestSocket`)
/// and schedule custom stream callbacks on the connection's serial executor.
pub(crate) trait ChannelTransport: Send + Sync {
    fn send_frame(&self, frame: serde_json::Value);
    fn dispatch_custom_stream(&self, identifier: String, payload: String, callback: CustomStreamFn);
}

/// Exactly-once settlement token for a single stream's deferred confirmation slot.
#[derive(Clone)]
struct StreamConfirm {
    settled: Arc<AtomicBool>,
    state: SubscriptionState,
}

impl StreamConfirm {
    fn new(state: SubscriptionState) -> Self {
        state.defer_confirmation();
        Self { settled: Arc::new(AtomicBool::new(false)), state }
    }

    /// Settles this stream's deferred confirmation slot once. Returns `true` if
    /// this call performed the settlement, `false` if already settled/canceled.
    fn settle(&self) -> bool {
        if self.settled.swap(true, Ordering::AcqRel) {
            false
        } else {
            self.state.ensure_confirmation_sent();
            true
        }
    }
}

/// Active stream subscriptions owned by a single subscribed channel instance.
#[derive(Default)]
struct StreamRegistry {
    streams: BTreeMap<String, (SubscriptionId, StreamConfirm)>,
}

/// Confirmation & rejection state shared between [`ChannelCtx`] and async pub/sub
/// `on_success` callbacks (mirroring `@defer_subscription_confirmation_counter`).
#[derive(Clone)]
pub(crate) struct SubscriptionState {
    identifier: String,
    channel_class: String,
    defer_counter: Arc<AtomicUsize>,
    rejected: Arc<AtomicBool>,
    confirmed: Arc<AtomicBool>,
    unsubscribed: Arc<AtomicBool>,
    transport: Arc<dyn ChannelTransport>,
    log_tags: Arc<Vec<String>>,
}

impl SubscriptionState {
    pub(crate) fn new(identifier: String, channel_class: String, transport: Arc<dyn ChannelTransport>, log_tags: Vec<String>) -> Self {
        Self {
            identifier,
            channel_class,
            // Starts at 1, awaiting `subscribe_to_channel` completion (matches ActionCable::Channel::Base#initialize).
            defer_counter: Arc::new(AtomicUsize::new(1)),
            rejected: Arc::new(AtomicBool::new(false)),
            confirmed: Arc::new(AtomicBool::new(false)),
            unsubscribed: Arc::new(AtomicBool::new(false)),
            transport,
            log_tags: Arc::new(log_tags),
        }
    }

    pub(crate) fn defer_confirmation(&self) {
        self.defer_counter.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn ensure_confirmation_sent(&self) {
        if self.is_rejected() || self.is_unsubscribed() {
            return;
        }
        let prev = self.defer_counter.fetch_sub(1, Ordering::AcqRel);
        if prev <= 1 {
            self.transmit_confirmation();
        }
    }

    fn transmit_confirmation(&self) {
        if !self.confirmed.swap(true, Ordering::AcqRel) {
            self.log(&format!("{} is transmitting the subscription confirmation", self.channel_class));
            self.transport.send_frame(confirm_subscription_frame(&self.identifier));
        }
    }

    pub(crate) fn transmit_rejection(&self) {
        self.log(&format!("{} is transmitting the subscription rejection", self.channel_class));
        self.transport.send_frame(reject_subscription_frame(&self.identifier));
    }

    pub(crate) fn reject(&self) {
        self.rejected.store(true, Ordering::Release);
    }

    pub(crate) fn is_rejected(&self) -> bool {
        self.rejected.load(Ordering::Acquire)
    }

    pub(crate) fn is_confirmed(&self) -> bool {
        self.confirmed.load(Ordering::Acquire)
    }

    pub(crate) fn mark_unsubscribed(&self) {
        self.unsubscribed.store(true, Ordering::Release);
    }

    pub(crate) fn is_unsubscribed(&self) -> bool {
        self.unsubscribed.load(Ordering::Acquire)
    }

    fn log(&self, message: &str) {
        if self.log_tags.is_empty() {
            crate::log(message);
        } else {
            let prefix: String = self.log_tags.iter().map(|t| format!("[{t}] ")).collect();
            crate::log(format!("{prefix}{message}"));
        }
    }
}

/// Context passed to [`Channel`] lifecycle methods, actions, stream handlers, and
/// periodic timers.
pub struct ChannelCtx {
    identifier: String,
    channel_class: String,
    channel_name: String,
    params: serde_json::Map<String, serde_json::Value>,
    connection_identifiers: ConnectionIdentifiers,
    connection_values: Arc<ConnectionValues>,
    adapter: Arc<dyn SubscriptionAdapter>,
    transport: Arc<dyn ChannelTransport>,
    state: SubscriptionState,
    streams: Arc<Mutex<StreamRegistry>>,
    log_tags: Vec<String>,
    debug: bool,
}

impl ChannelCtx {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        identifier: String,
        channel_class: String,
        channel_name: String,
        params: serde_json::Map<String, serde_json::Value>,
        connection_identifiers: ConnectionIdentifiers,
        connection_values: Arc<ConnectionValues>,
        adapter: Arc<dyn SubscriptionAdapter>,
        transport: Arc<dyn ChannelTransport>,
        log_tags: Vec<String>,
        debug: bool,
    ) -> Self {
        let state = SubscriptionState::new(identifier.clone(), channel_class.clone(), transport.clone(), log_tags.clone());
        Self {
            identifier,
            channel_class,
            channel_name,
            params,
            connection_identifiers,
            connection_values,
            adapter,
            transport,
            state,
            streams: Arc::new(Mutex::new(StreamRegistry::default())),
            log_tags,
            debug,
        }
    }

    /// Raw JSON identifier string sent by the client (e.g. `{"channel":"ChatChannel","room_id":1}`).
    pub fn identifier(&self) -> &str {
        &self.identifier
    }

    /// Subscription parameters parsed from the identifier JSON object (`params`).
    pub fn params(&self) -> &serde_json::Map<String, serde_json::Value> {
        &self.params
    }

    /// Convenience accessor for a string param (or stringified number/bool).
    pub fn param_str(&self, key: &str) -> Option<String> {
        match self.params.get(key)? {
            serde_json::Value::String(s) => Some(s.clone()),
            serde_json::Value::Number(n) => Some(n.to_string()),
            serde_json::Value::Bool(b) => Some(b.to_string()),
            _ => None,
        }
    }

    /// Convenience accessor for an integer param (accepting JSON numbers or numeric strings).
    pub fn param_i64(&self, key: &str) -> Option<i64> {
        match self.params.get(key)? {
            serde_json::Value::Number(n) => n.as_i64(),
            serde_json::Value::String(s) => s.parse().ok(),
            _ => None,
        }
    }

    /// Convenience accessor for a boolean param (accepting JSON booleans or `"true"`/`"false"` strings).
    pub fn param_bool(&self, key: &str) -> Option<bool> {
        match self.params.get(key)? {
            serde_json::Value::Bool(b) => Some(*b),
            serde_json::Value::String(s) => match s.as_str() {
                "true" => Some(true),
                "false" => Some(false),
                _ => None,
            },
            _ => None,
        }
    }

    /// Deserializes subscription parameters into a strongly typed `serde::Deserialize` struct.
    pub fn parse_params<T: serde::de::DeserializeOwned>(&self) -> Result<T> {
        let value = serde_json::Value::Object(self.params.clone());
        serde_json::from_value(value).map_err(|e| Error::Cable(CableError::MalformedCommand(safe_serde_error(&e))))
    }

    /// Flattens subscription parameters into Rails-style [`crate::Params`], matching
    /// controller JSON body parsing.
    pub fn to_params(&self) -> crate::Params {
        let mut params = crate::Params::new();
        let value = serde_json::Value::Object(self.params.clone());
        crate::app::flatten_json("", &value, &mut params);
        params
    }

    /// Connection identifiers established during `Connection::connect`.
    pub fn connection_identifiers(&self) -> &ConnectionIdentifiers {
        &self.connection_identifiers
    }

    /// Looks up a single connection identifier value by key (mirroring Rails'
    /// delegation of `identified_by` attributes onto channels).
    pub fn identified(&self, key: &str) -> Option<&str> {
        self.connection_identifiers.get(key)
    }

    /// Reads a typed `Current` value stored on the connection via [`crate::cable::ConnectionCtx::set_current`].
    pub fn current<T: std::any::Any + 'static>(&self) -> Option<&T> {
        self.connection_values.get::<T>()
    }

    /// Updates the shared copy-on-write connection values snapshot before a
    /// channel callback runs so updates from `before_command`/`around_command`
    /// are visible to already-subscribed channels.
    pub(crate) fn sync_connection_values(&mut self, values: Arc<ConnectionValues>) {
        self.connection_values = values;
    }

    /// Underscored channel name (`ChatChannel` -> `"chat"`).
    pub fn channel_name(&self) -> &str {
        &self.channel_name
    }

    /// Rejects this subscription request (`reject`).
    pub fn reject(&mut self) {
        self.state.reject();
    }

    /// Rejects this subscription request and returns [`CableError::SubscriptionRejected`]
    /// for ergonomic `?` early returns inside `before_subscribe` / `subscribed`:
    ///
    /// ```ignore
    /// let user = Current::user(ctx).ok_or_else(|| ctx.reject_subscription())?;
    /// ```
    ///
    /// Takes `&self` so it can be used inside `.ok_or_else(|| ctx.reject_subscription())?`
    /// even while `ctx` is immutably borrowed (for example by `Current::user(ctx)`).
    pub fn reject_subscription(&self) -> Error {
        self.state.reject();
        Error::Cable(CableError::SubscriptionRejected)
    }

    pub fn is_rejected(&self) -> bool {
        self.state.is_rejected()
    }

    pub fn is_confirmed(&self) -> bool {
        self.state.is_confirmed()
    }

    pub fn is_unsubscribed(&self) -> bool {
        self.state.is_unsubscribed()
    }

    pub(crate) fn state(&self) -> &SubscriptionState {
        &self.state
    }

    /// Transmits a JSON-serializable payload directly to this subscriber (`transmit data`).
    pub fn transmit<T: Serialize>(&self, data: &T) -> Result<()> {
        self.transmit_via(data, None)
    }

    /// Transmits a JSON-serializable payload with an optional `via:` log note.
    pub fn transmit_via<T: Serialize>(&self, data: &T, via: Option<&str>) -> Result<()> {
        let value = serde_json::to_value(data).map_err(|e| Error::Cable(CableError::Serialization(e.to_string())))?;
        if self.debug {
            let bytes = value.to_string().len();
            let mut status = format!("[ActionCable][debug] transmit channel={} bytes={bytes}", self.channel_class);
            if let Some(via) = via {
                status.push_str(&format!(" via={via}"));
            }
            self.log(&status);
        } else {
            let mut status = format!("{} transmitting {}", self.channel_class, truncate_log(&value.to_string(), 300));
            if let Some(via) = via {
                status.push_str(&format!(" (via {via})"));
            }
            self.log(&status);
        }
        self.transport.send_frame(message_frame(&self.identifier, value));
        Ok(())
    }

    /// Broadcasts `message` to a raw stream name through the active pub/sub adapter
    /// (`connection.broadcast(stream, message)`).
    pub fn broadcast<T: Serialize>(&self, stream: &str, message: &T) -> Result<()> {
        let encoded = serde_json::to_string(message).map_err(|e| Error::Cable(CableError::Serialization(e.to_string())))?;
        self.adapter.broadcast(stream, &encoded)
    }

    /// Computes `broadcasting_for(target)` scoped to this channel.
    pub fn broadcasting_for(&self, target: &(impl Broadcastable + ?Sized)) -> String {
        format_broadcasting(&self.channel_name, target)
    }

    /// Broadcasts `message` to `broadcasting_for(target)` (`broadcast_to model, message`).
    pub fn broadcast_to<T: Serialize>(&self, target: &(impl Broadcastable + ?Sized), message: &T) -> Result<()> {
        let stream = self.broadcasting_for(target);
        self.broadcast(&stream, message)
    }

    /// Starts streaming from `broadcasting`, decoding JSON messages and
    /// transmitting them straight to this subscriber (`stream_from`).
    pub fn stream_from(&mut self, broadcasting: impl Into<String>) -> Result<()> {
        if self.is_unsubscribed() {
            return Ok(());
        }
        let broadcasting = broadcasting.into();
        let identifier = self.identifier.clone();
        let channel_class = self.channel_class.clone();
        let transport = self.transport.clone();
        let log_tags = self.log_tags.clone();
        let debug = self.debug;
        let via = format!("streamed from {broadcasting}");

        let callback: MessageCallback = Arc::new(move |raw: &str| {
            let decoded: serde_json::Value = match serde_json::from_str(raw) {
                Ok(v) => v,
                Err(_) => serde_json::Value::String(raw.to_string()),
            };
            if !debug {
                let status = format!("{channel_class} transmitting {} (via {via})", truncate_log(&decoded.to_string(), 300));
                if log_tags.is_empty() {
                    crate::log(&status);
                } else {
                    let prefix: String = log_tags.iter().map(|t| format!("[{t}] ")).collect();
                    crate::log(format!("{prefix}{status}"));
                }
            }
            transport.send_frame(message_frame(&identifier, decoded));
        });

        self.register_stream(broadcasting, callback);
        Ok(())
    }

    /// Starts streaming from `broadcasting` with a custom callback receiving the
    /// raw encoded pub/sub string (matching Rails `stream_from(name) { |raw| ... }`
    /// where `coder:` defaults to `nil`).
    pub fn stream_from_raw(
        &mut self,
        broadcasting: impl Into<String>,
        handler: impl Fn(&str, &mut ChannelCtx) -> Result<()> + Send + Sync + 'static,
    ) -> Result<()> {
        self.register_custom_stream(broadcasting.into(), Arc::new(move |_ch, raw, ctx| handler(raw, ctx)))
    }

    /// Starts streaming from `broadcasting` with a custom callback receiving
    /// `&mut C` (the live channel instance state), the raw encoded pub/sub string,
    /// and `&mut ChannelCtx`.
    pub fn stream_from_with<C: Channel>(
        &mut self,
        broadcasting: impl Into<String>,
        handler: impl Fn(&mut C, &str, &mut ChannelCtx) -> Result<()> + Send + Sync + 'static,
    ) -> Result<()> {
        self.register_custom_stream(
            broadcasting.into(),
            Arc::new(move |any, raw, ctx| {
                let channel = any
                    .downcast_mut::<C>()
                    .ok_or_else(|| Error::Cable(CableError::Adapter(format!("stream_from_with channel type mismatch for {}", C::name()))))?;
                handler(channel, raw, ctx)
            }),
        )
    }

    /// Starts streaming from `broadcasting` with a custom callback receiving
    /// JSON-decoded values (matching Rails `stream_from(name, coder: ActiveSupport::JSON) { |msg| ... }`).
    pub fn stream_from_json(
        &mut self,
        broadcasting: impl Into<String>,
        handler: impl Fn(serde_json::Value, &mut ChannelCtx) -> Result<()> + Send + Sync + 'static,
    ) -> Result<()> {
        self.stream_from_raw(broadcasting, move |raw, ctx| {
            let decoded = serde_json::from_str::<serde_json::Value>(raw).map_err(|e| Error::Cable(CableError::Serialization(e.to_string())))?;
            handler(decoded, ctx)
        })
    }

    /// Starts streaming from `broadcasting` with a custom callback receiving
    /// `&mut C` (the live channel instance state), a JSON-decoded payload, and
    /// `&mut ChannelCtx`.
    pub fn stream_from_json_with<C: Channel>(
        &mut self,
        broadcasting: impl Into<String>,
        handler: impl Fn(&mut C, serde_json::Value, &mut ChannelCtx) -> Result<()> + Send + Sync + 'static,
    ) -> Result<()> {
        self.stream_from_with::<C>(broadcasting, move |channel, raw, ctx| {
            let decoded = serde_json::from_str::<serde_json::Value>(raw).map_err(|e| Error::Cable(CableError::Serialization(e.to_string())))?;
            handler(channel, decoded, ctx)
        })
    }

    fn register_custom_stream(&mut self, broadcasting: String, custom: CustomStreamFn) -> Result<()> {
        if self.is_unsubscribed() {
            return Ok(());
        }
        let identifier = self.identifier.clone();
        let transport = self.transport.clone();

        let callback: MessageCallback = Arc::new(move |raw: &str| {
            transport.dispatch_custom_stream(identifier.clone(), raw.to_string(), custom.clone());
        });

        self.register_stream(broadcasting, callback);
        Ok(())
    }

    /// Starts streaming for `target` scoped to this channel (`stream_for model`).
    pub fn stream_for(&mut self, target: &(impl Broadcastable + ?Sized)) -> Result<()> {
        let name = self.broadcasting_for(target);
        self.stream_from(name)
    }

    /// Starts streaming for `target` with a custom raw callback.
    pub fn stream_for_raw(
        &mut self,
        target: &(impl Broadcastable + ?Sized),
        handler: impl Fn(&str, &mut ChannelCtx) -> Result<()> + Send + Sync + 'static,
    ) -> Result<()> {
        let name = self.broadcasting_for(target);
        self.stream_from_raw(name, handler)
    }

    /// Starts streaming for `target` with a custom raw callback that can access
    /// and mutate the channel instance (`&mut C`).
    pub fn stream_for_with<C: Channel>(
        &mut self,
        target: &(impl Broadcastable + ?Sized),
        handler: impl Fn(&mut C, &str, &mut ChannelCtx) -> Result<()> + Send + Sync + 'static,
    ) -> Result<()> {
        let name = self.broadcasting_for(target);
        self.stream_from_with::<C>(name, handler)
    }

    /// Starts streaming for `target` with a custom JSON-decoding callback.
    pub fn stream_for_json(
        &mut self,
        target: &(impl Broadcastable + ?Sized),
        handler: impl Fn(serde_json::Value, &mut ChannelCtx) -> Result<()> + Send + Sync + 'static,
    ) -> Result<()> {
        let name = self.broadcasting_for(target);
        self.stream_from_json(name, handler)
    }

    /// Starts streaming for `target` with a custom JSON-decoding callback that
    /// can access and mutate the channel instance (`&mut C`).
    pub fn stream_for_json_with<C: Channel>(
        &mut self,
        target: &(impl Broadcastable + ?Sized),
        handler: impl Fn(&mut C, serde_json::Value, &mut ChannelCtx) -> Result<()> + Send + Sync + 'static,
    ) -> Result<()> {
        let name = self.broadcasting_for(target);
        self.stream_from_json_with::<C>(name, handler)
    }

    /// Calls `stream_for` if `target` is `Some`, otherwise rejects the subscription
    /// (`stream_or_reject_for`).
    pub fn stream_or_reject_for<B: Broadcastable>(&mut self, target: Option<&B>) -> Result<()> {
        if let Some(t) = target {
            self.stream_for(t)
        } else {
            self.reject();
            Ok(())
        }
    }

    /// Stops streaming from a single named broadcasting (`stop_stream_from`).
    pub fn stop_stream_from(&mut self, broadcasting: &str) {
        let removed = self.streams.lock().unwrap_or_else(std::sync::PoisonError::into_inner).streams.remove(broadcasting);
        if let Some((id, confirm)) = removed {
            self.adapter.unsubscribe(broadcasting, id);
            confirm.settle();
            if self.debug {
                self.log(&format!("[ActionCable][debug] stream_stop channel={} stream={broadcasting}", self.channel_class));
            } else {
                self.log(&format!("{} stopped streaming from {broadcasting}", self.channel_class));
            }
        }
    }

    /// Stops streaming for `target` (`stop_stream_for`).
    pub fn stop_stream_for(&mut self, target: &(impl Broadcastable + ?Sized)) {
        let name = self.broadcasting_for(target);
        self.stop_stream_from(&name);
    }

    /// Stops every active stream on this channel (`stop_all_streams`).
    pub fn stop_all_streams(&mut self) {
        let drained: Vec<(String, (SubscriptionId, StreamConfirm))> = {
            let mut guard = self.streams.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            std::mem::take(&mut guard.streams).into_iter().collect()
        };
        for (broadcasting, (id, confirm)) in drained {
            self.adapter.unsubscribe(&broadcasting, id);
            confirm.settle();
            if self.debug {
                self.log(&format!("[ActionCable][debug] stream_stop channel={} stream={broadcasting}", self.channel_class));
            } else {
                self.log(&format!("{} stopped streaming from {broadcasting}", self.channel_class));
            }
        }
    }

    /// Names of all currently active streams on this channel (for inspection and tests).
    pub fn stream_names(&self) -> Vec<String> {
        self.streams.lock().unwrap_or_else(std::sync::PoisonError::into_inner).streams.keys().cloned().collect()
    }

    pub fn log(&self, message: &str) {
        if self.log_tags.is_empty() {
            crate::log(message);
        } else {
            let prefix: String = self.log_tags.iter().map(|t| format!("[{t}] ")).collect();
            crate::log(format!("{prefix}{message}"));
        }
    }

    fn register_stream(&mut self, broadcasting: String, callback: MessageCallback) {
        // Reserve the replacement's deferred confirmation slot BEFORE settling any
        // replaced stream so `defer_counter` never transiently reaches 0.
        let confirm = StreamConfirm::new(self.state.clone());

        let prev = self.streams.lock().unwrap_or_else(std::sync::PoisonError::into_inner).streams.remove(&broadcasting);
        if let Some((old_id, old_confirm)) = prev {
            self.adapter.unsubscribe(&broadcasting, old_id);
            old_confirm.settle();
        }

        let confirm_cb = confirm.clone();
        let state = self.state.clone();
        let class_name = self.channel_class.clone();
        let stream_name = broadcasting.clone();
        let adapter_name = self.adapter.name();
        let debug = self.debug;
        let on_success = Box::new(move || {
            if confirm_cb.settle() {
                if debug {
                    state.log(&format!("[ActionCable][debug] stream_start channel={class_name} stream={stream_name} adapter={adapter_name}"));
                } else {
                    state.log(&format!("{class_name} is streaming from {stream_name}"));
                }
            }
        });

        let sub_id = self.adapter.subscribe(&broadcasting, callback, Some(on_success));
        self.streams.lock().unwrap_or_else(std::sync::PoisonError::into_inner).streams.insert(broadcasting, (sub_id, confirm));
    }
}

impl HasCurrent for ChannelCtx {
    fn current<T: std::any::Any + 'static>(&self) -> Option<&T> {
        ChannelCtx::current(self)
    }
}

impl Drop for ChannelCtx {
    fn drop(&mut self) {
        self.stop_all_streams();
    }
}

/// An Action Cable channel (`ApplicationCable::Channel < ActionCable::Channel::Base`).
///
/// Channel instances are long-lived: one is created when a client subscribes and
/// dropped when the client unsubscribes or disconnects.
pub trait Channel: Default + Send + 'static {
    /// Wire class name matched against the client identifier's `"channel"` key
    /// (e.g. `"ChatChannel"`). Override to rename or namespace a channel.
    fn name() -> &'static str
    where
        Self: Sized,
    {
        default_channel_name::<Self>()
    }

    /// Underscored channel prefix used by `stream_for` / `broadcast_to`
    /// (`ChatChannel` -> `"chat"`, `Chats::AppearancesChannel` -> `"chats:appearances"`).
    fn channel_name() -> String
    where
        Self: Sized,
    {
        channel_name_from_wire(Self::name())
    }

    /// Computes the channel-scoped broadcasting name for `target`
    /// (`ChatChannel::broadcasting_for(&room)` -> `"chat:Room:1"`).
    fn broadcasting_for(target: &(impl Broadcastable + ?Sized)) -> String
    where
        Self: Sized,
    {
        format_broadcasting(&Self::channel_name(), target)
    }

    /// Broadcasts `message` to `Self::broadcasting_for(target)` via the active
    /// Action Cable server (`ChatChannel::broadcast_to(&room, &msg)`).
    fn broadcast_to<T: Serialize>(target: &(impl Broadcastable + ?Sized), message: &T) -> Result<()>
    where
        Self: Sized,
    {
        crate::cable::broadcast(&Self::broadcasting_for(target), message)
    }

    /// Runs before [`Channel::subscribed`]. If `ctx.reject()` is called here,
    /// `subscribed` is skipped (matching Rails `before_subscribe`).
    fn before_subscribe(&mut self, _ctx: &mut ChannelCtx) -> Result<()> {
        Ok(())
    }

    /// Called when a client subscribes to this channel. Set up streams with
    /// `ctx.stream_from` / `ctx.stream_for` or reject with `ctx.reject()`.
    fn subscribed(&mut self, _ctx: &mut ChannelCtx) -> Result<()> {
        Ok(())
    }

    /// Runs after [`Channel::subscribed`], even if rejected (check `ctx.is_rejected()`).
    fn after_subscribe(&mut self, _ctx: &mut ChannelCtx) {}

    /// Runs before [`Channel::unsubscribed`].
    fn before_unsubscribe(&mut self, _ctx: &mut ChannelCtx) {}

    /// Called when a client unsubscribes or disconnects. Active streams and
    /// periodic timers are stopped automatically afterwards.
    fn unsubscribed(&mut self, _ctx: &mut ChannelCtx) {}

    /// Runs after [`Channel::unsubscribed`].
    fn after_unsubscribe(&mut self, _ctx: &mut ChannelCtx) {}

    /// Called when the client sends a `message` command with an explicit `"action"` key.
    fn perform(&mut self, action: &str, _data: ActionData, _ctx: &mut ChannelCtx) -> Result<()> {
        Err(Error::Cable(CableError::UnknownAction(action.to_string())))
    }

    /// Called when the client sends a `message` command without an `"action"` key
    /// (Rails' default `receive(data)` action).
    fn receive(&mut self, _data: ActionData, _ctx: &mut ChannelCtx) -> Result<()> {
        Err(Error::Cable(CableError::UnknownAction("receive".into())))
    }

    /// `rescue_from`: intercept errors returned from `perform` / `receive`.
    /// Return `Ok(())` to swallow, or `Err(err)` to log/propagate.
    fn rescue_from(&mut self, err: Error, _ctx: &mut ChannelCtx) -> Result<()> {
        Err(err)
    }

    /// Periodic timer definitions (`periodically ... every: ...`). Started
    /// automatically after a confirmed subscription and stopped on unsubscribe.
    fn periodic_timers() -> Vec<PeriodicTimer<Self>>
    where
        Self: Sized,
    {
        Vec::new()
    }
}

/// Object-safe wrapper around a concrete [`Channel`] instance owned by a connection.
pub(crate) trait ErasedChannel: Send {
    fn channel_class(&self) -> &'static str;
    fn sync_connection_values(&mut self, values: Arc<ConnectionValues>);
    fn subscribe_to_channel(&mut self) -> Result<bool>;
    fn unsubscribe_from_channel(&mut self);
    fn perform_action(&mut self, data: serde_json::Value, filter_parameters: &[String]) -> Result<()>;
    fn handle_custom_stream(&mut self, payload: &str, callback: &CustomStreamFn) -> Result<()>;
    fn timer_intervals(&self) -> Vec<Duration>;
    fn fire_timer(&mut self, index: usize) -> Result<()>;
}

pub(crate) struct TypedChannel<C: Channel> {
    pub(crate) inner: C,
    pub(crate) ctx: ChannelCtx,
    timers: Vec<PeriodicTimer<C>>,
}

impl<C: Channel> TypedChannel<C> {
    pub(crate) fn new(inner: C, ctx: ChannelCtx) -> Self {
        let timers = C::periodic_timers();
        Self { inner, ctx, timers }
    }
}

impl<C: Channel> ErasedChannel for TypedChannel<C> {
    fn channel_class(&self) -> &'static str {
        C::name()
    }

    fn sync_connection_values(&mut self, values: Arc<ConnectionValues>) {
        self.ctx.sync_connection_values(values);
    }

    /// Runs `before_subscribe` -> `subscribed` (unless rejected) -> `after_subscribe`.
    /// Returns `Ok(true)` if subscription remains active, `Ok(false)` if rejected.
    fn subscribe_to_channel(&mut self) -> Result<bool> {
        let res: Result<()> = (|| {
            self.inner.before_subscribe(&mut self.ctx)?;
            if !self.ctx.is_rejected() {
                self.inner.subscribed(&mut self.ctx)?;
            }
            Ok(())
        })();
        match res {
            Ok(()) => {}
            Err(Error::Cable(CableError::SubscriptionRejected)) => {
                self.ctx.reject();
            }
            Err(err) => {
                self.ctx.stop_all_streams();
                return Err(err);
            }
        }
        self.inner.after_subscribe(&mut self.ctx);

        if self.ctx.is_rejected() {
            if self.ctx.debug {
                self.ctx.log(&format!("[ActionCable][debug] subscribe channel={} status=rejected streams=0", self.ctx.channel_class));
            }
            self.unsubscribe_from_channel();
            self.ctx.state().transmit_rejection();
            return Ok(false);
        }

        if self.ctx.debug {
            let stream_count = self.ctx.stream_names().len();
            self.ctx.log(&format!("[ActionCable][debug] subscribe channel={} status=confirmed streams={stream_count}", self.ctx.channel_class));
        }
        self.ctx.state().ensure_confirmation_sent();
        Ok(true)
    }

    fn unsubscribe_from_channel(&mut self) {
        self.ctx.state().mark_unsubscribed();
        if self.ctx.debug && !self.ctx.is_rejected() {
            self.ctx.log(&format!("[ActionCable][debug] unsubscribe channel={}", self.ctx.channel_class));
        }
        self.inner.before_unsubscribe(&mut self.ctx);
        self.inner.unsubscribed(&mut self.ctx);
        self.inner.after_unsubscribe(&mut self.ctx);
        self.ctx.stop_all_streams();
    }

    fn perform_action(&mut self, data: serde_json::Value, filter_parameters: &[String]) -> Result<()> {
        if self.ctx.is_rejected() {
            return Ok(());
        }
        let action = data.get("action").and_then(|v| v.as_str()).filter(|s| !s.is_empty()).map(str::to_string);

        let action_name = action.as_deref().unwrap_or("receive");
        if self.ctx.debug {
            self.ctx.log(&format!("[ActionCable][debug] perform channel={} action={action_name}", C::name()));
        } else {
            let sig = format_action_signature(C::name(), action_name, &data, filter_parameters);
            self.ctx.log(&sig);
        }

        let res = match action.as_deref() {
            Some(act) => self.inner.perform(act, ActionData(data), &mut self.ctx),
            None => self.inner.receive(ActionData(data), &mut self.ctx),
        };

        match res {
            Ok(()) => Ok(()),
            Err(Error::Cable(CableError::UnknownAction(_))) => {
                if self.ctx.debug {
                    self.ctx.log(&format!("[ActionCable][debug] perform channel={} action={action_name} status=unknown_action", C::name()));
                } else {
                    self.ctx.log(&format!("Unable to process {}#{action_name}", C::name()));
                }
                Ok(())
            }
            Err(err) => self.inner.rescue_from(err, &mut self.ctx),
        }
    }

    fn handle_custom_stream(&mut self, payload: &str, callback: &CustomStreamFn) -> Result<()> {
        if self.ctx.is_unsubscribed() || self.ctx.is_rejected() {
            return Ok(());
        }
        if let Err(err) = callback(&mut self.inner as &mut dyn std::any::Any, payload, &mut self.ctx) {
            return self.inner.rescue_from(err, &mut self.ctx);
        }
        Ok(())
    }

    fn timer_intervals(&self) -> Vec<Duration> {
        self.timers.iter().map(|t| t.interval).collect()
    }

    fn fire_timer(&mut self, index: usize) -> Result<()> {
        if self.ctx.is_unsubscribed() || self.ctx.is_rejected() {
            return Ok(());
        }
        if let Some(timer) = self.timers.get(index) {
            let cb = timer.callback.clone();
            if let Err(err) = cb(&mut self.inner, &mut self.ctx) {
                return self.inner.rescue_from(err, &mut self.ctx);
            }
        }
        Ok(())
    }
}

fn format_action_signature(class_name: &str, action: &str, data: &serde_json::Value, filter_parameters: &[String]) -> String {
    let mut args = match data {
        serde_json::Value::Object(map) => {
            let mut filtered = map.clone();
            filtered.remove("action");
            serde_json::Value::Object(filtered)
        }
        _ => return format!("{class_name}#{action}"),
    };
    if args.as_object().is_some_and(serde_json::Map::is_empty) {
        format!("{class_name}#{action}")
    } else {
        crate::cable::protocol::filter_json_with(&mut args, filter_parameters);
        format!("{class_name}#{action}({args})")
    }
}

pub(crate) struct ChannelFactory {
    pub(crate) wire_name: &'static str,
    pub(crate) channel_name: String,
    pub(crate) make: Arc<dyn Fn(ChannelCtx) -> Box<dyn ErasedChannel> + Send + Sync>,
}

impl ChannelFactory {
    pub(crate) fn for_type<C: Channel>() -> Self {
        Self { wire_name: C::name(), channel_name: C::channel_name(), make: Arc::new(|ctx| Box::new(TypedChannel::new(C::default(), ctx))) }
    }
}
