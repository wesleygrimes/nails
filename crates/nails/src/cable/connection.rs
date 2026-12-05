//! Action Cable connections (`ActionCable::Connection::Base`), identification
//! (`identified_by`), authorization (`reject_unauthorized_connection`),
//! command callbacks (`before_command`, `around_command`, `after_command`),
//! internal disconnect channel, and [`Broadcastable`] serialization.

use std::any::{Any, TypeId};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::SystemTime;

use crate::cable::protocol::{CableError, ClientCommand};
use crate::controller::{HasCurrent, Request};
use crate::cookies::Cookies;
use crate::error::{Error, Result};
use crate::jobs::{Callback, RecordRef};
use crate::params::Params;
use crate::record::Model;
use crate::session::Session;

/// Anything that can identify a broadcast stream target (`stream_for`,
/// `broadcast_to`) or a connection identifier (`identified_by`).
///
/// `#[nails::model]` implements this automatically as `"{ModelName}:{id}"`
/// (equivalent to Rails' `to_gid_param`), while primitives serialize via
/// `to_string()` (equivalent to Rails' `to_param`). Slices, `Vec`s, and tuples
/// join their elements with `":"`, matching `Channel::Broadcasting#serialize_broadcasting`.
pub trait Broadcastable {
    fn to_broadcasting_param(&self) -> String;
}

impl<T: Broadcastable + ?Sized> Broadcastable for &T {
    fn to_broadcasting_param(&self) -> String {
        (**self).to_broadcasting_param()
    }
}

macro_rules! broadcastable_display {
    ($($t:ty),*) => {$(
        impl Broadcastable for $t {
            fn to_broadcasting_param(&self) -> String {
                self.to_string()
            }
        }
    )*};
}
broadcastable_display!(str, String, i64, i32, i16, i8, u64, u32, u16, u8, usize, bool);

impl<M: Model> Broadcastable for RecordRef<M> {
    fn to_broadcasting_param(&self) -> String {
        format!("{}:{}", M::MODEL_NAME, self.id())
    }
}

impl<T: Broadcastable> Broadcastable for [T] {
    fn to_broadcasting_param(&self) -> String {
        self.iter().map(Broadcastable::to_broadcasting_param).collect::<Vec<_>>().join(":")
    }
}

impl<T: Broadcastable, const N: usize> Broadcastable for [T; N] {
    fn to_broadcasting_param(&self) -> String {
        self.as_slice().to_broadcasting_param()
    }
}

impl<T: Broadcastable> Broadcastable for Vec<T> {
    fn to_broadcasting_param(&self) -> String {
        self.as_slice().to_broadcasting_param()
    }
}

impl<A: Broadcastable, B: Broadcastable> Broadcastable for (A, B) {
    fn to_broadcasting_param(&self) -> String {
        format!("{}:{}", self.0.to_broadcasting_param(), self.1.to_broadcasting_param())
    }
}

impl<A: Broadcastable, B: Broadcastable, C: Broadcastable> Broadcastable for (A, B, C) {
    fn to_broadcasting_param(&self) -> String {
        format!("{}:{}:{}", self.0.to_broadcasting_param(), self.1.to_broadcasting_param(), self.2.to_broadcasting_param())
    }
}

/// Identifies a connection across all servers (`ActionCable::Connection::Identification`).
///
/// Mirrors Rails' `connection_identifier`: the serialized values of all assigned
/// identifiers sorted lexicographically and joined with `":"`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConnectionIdentifiers {
    entries: BTreeMap<String, String>,
}

impl ConnectionIdentifiers {
    pub fn new() -> Self {
        Self::default()
    }

    /// Assigns an identifier key using [`Broadcastable`].
    pub fn set(&mut self, key: impl Into<String>, value: &(impl Broadcastable + ?Sized)) {
        self.entries.insert(key.into(), value.to_broadcasting_param());
    }

    /// Assigns a raw string identifier value.
    pub fn set_raw(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.entries.insert(key.into(), value.into());
    }

    /// Looks up the serialized value of an identifier key.
    pub fn get(&self, key: &str) -> Option<&str> {
        self.entries.get(key).map(String::as_str)
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.entries.keys().map(String::as_str)
    }

    /// Combines all identifier values sorted lexicographically and joined with `":"`,
    /// matching `ActionCable::Connection::Identification#connection_identifier`.
    pub fn connection_identifier(&self) -> String {
        let mut values: Vec<&str> = self.entries.values().filter(|v| !v.is_empty()).map(String::as_str).collect();
        values.sort_unstable();
        values.join(":")
    }

    /// The internal pub/sub channel subscribed to for remote disconnects:
    /// `"action_cable/{connection_identifier}"`.
    pub fn internal_channel(&self) -> Option<String> {
        let id = self.connection_identifier();
        if id.is_empty() { None } else { Some(format!("action_cable/{id}")) }
    }
}

/// Typed per-connection shared state accessible from channels (like `Current` or
/// `identified_by` attributes delegated onto channels in Rails).
#[derive(Clone, Default)]
pub struct ConnectionValues {
    values: HashMap<TypeId, Arc<dyn Any + Send + Sync>>,
}

impl ConnectionValues {
    pub fn set<T: Send + Sync + 'static>(&mut self, value: T) {
        self.values.insert(TypeId::of::<T>(), Arc::new(value));
    }

    pub fn get<T: Any + 'static>(&self) -> Option<&T> {
        self.values.get(&TypeId::of::<T>()).and_then(|v| (&**v as &dyn Any).downcast_ref::<T>())
    }
}

/// Snapshot of a live connection's statistics (`ActionCable::Connection::Base#statistics`).
#[derive(Clone, Debug)]
pub struct ConnectionStats {
    pub identifier: String,
    pub started_at: SystemTime,
    pub subscriptions: Vec<String>,
    pub request_id: Option<String>,
}

/// Sink connecting [`ConnectionCtx::transmit`] / [`ConnectionCtx::close`] to the
/// active WebSocket (or [`crate::cable::testing::ConnectionTest`]).
pub(crate) trait ConnectionSink: Send + Sync {
    fn transmit(&self, frame: serde_json::Value);
    fn close(&self, reason: Option<String>, reconnect: bool);
}

/// Request and lifecycle context passed to [`Connection`] hooks.
pub struct ConnectionCtx {
    pub request: Request,
    pub params: Params,
    pub cookies: Cookies,
    pub session: Session,
    pub protocol: Option<String>,
    identifiers: ConnectionIdentifiers,
    values: Arc<ConnectionValues>,
    log_tags: Vec<String>,
    sink: Option<Arc<dyn ConnectionSink>>,
    closed: bool,
}

impl ConnectionCtx {
    pub(crate) fn new(request: Request, params: Params, cookies: Cookies, session: Session, protocol: Option<String>, log_tags: Vec<String>) -> Self {
        Self {
            request,
            params,
            cookies,
            session,
            protocol,
            identifiers: ConnectionIdentifiers::new(),
            values: Arc::new(ConnectionValues::default()),
            log_tags,
            sink: None,
            closed: false,
        }
    }

    pub(crate) fn set_sink(&mut self, sink: Arc<dyn ConnectionSink>) {
        self.sink = Some(sink);
    }

    /// Declares a connection identifier (`self.current_user = user` with `identified_by :current_user`).
    pub fn identify(&mut self, key: impl Into<String>, value: &(impl Broadcastable + ?Sized)) {
        self.identifiers.set(key, value);
    }

    /// Declares a raw string connection identifier.
    pub fn identify_raw(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.identifiers.set_raw(key, value);
    }

    /// Stores a typed `Current` value on the connection (mirroring [`crate::Ctx::set_current`])
    /// so every channel subscribed on this connection can read it via `Current::user(ctx)`
    /// or `ctx.current::<T>()`.
    ///
    /// Uses copy-on-write (`Arc::make_mut`), so updates made inside `before_command` or
    /// `around_command` are synced into already-subscribed channels without locks or cloning `T`.
    pub fn set_current<T: Send + Sync + 'static>(&mut self, value: T) {
        Arc::make_mut(&mut self.values).set(value);
    }

    /// Reads a typed `Current` value stored on this connection (`ctx.current::<Current>()`).
    pub fn current<T: Any + 'static>(&self) -> Option<&T> {
        self.values.get::<T>()
    }

    /// Alias for [`ConnectionCtx::set_current`].
    pub fn set<T: Send + Sync + 'static>(&mut self, value: T) {
        self.set_current(value);
    }

    /// Alias for [`ConnectionCtx::current`].
    pub fn get<T: Any + 'static>(&self) -> Option<&T> {
        self.current::<T>()
    }

    pub fn identifiers(&self) -> &ConnectionIdentifiers {
        &self.identifiers
    }

    pub(crate) fn values_arc(&self) -> Arc<ConnectionValues> {
        self.values.clone()
    }

    /// Combined connection identifier string (`connection_identifier`).
    pub fn connection_identifier(&self) -> String {
        self.identifiers.connection_identifier()
    }

    /// Adds a log tag to this connection's logger (`logger.add_tags`), ignoring duplicates.
    pub fn add_log_tag(&mut self, tag: impl Into<String>) {
        let tag = tag.into();
        if !self.log_tags.iter().any(|existing| existing == &tag) {
            self.log_tags.push(tag);
        }
    }

    pub fn log_tags(&self) -> &[String] {
        &self.log_tags
    }

    /// Formats a log message prefixed with this connection's tags.
    pub fn log(&self, message: impl AsRef<str>) {
        if self.log_tags.is_empty() {
            crate::log(message.as_ref());
        } else {
            let prefix: String = self.log_tags.iter().map(|t| format!("[{t}] ")).collect();
            crate::log(format!("{prefix}{}", message.as_ref()));
        }
    }

    /// Transmits a raw JSON frame directly over the WebSocket connection
    /// (`ActionCable::Connection::Base#transmit`).
    pub fn transmit<T: serde::Serialize>(&self, data: &T) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        let frame = serde_json::to_value(data).map_err(|e| Error::Cable(CableError::Serialization(e.to_string())))?;
        if let Some(sink) = &self.sink {
            sink.transmit(frame);
        }
        Ok(())
    }

    /// Closes this WebSocket connection after sending a `disconnect` frame
    /// (`ActionCable::Connection::Base#close(reason:, reconnect:)`).
    pub fn close(&mut self, reason: Option<&str>, reconnect: bool) {
        if !self.closed {
            self.closed = true;
            if let Some(sink) = &self.sink {
                sink.close(reason.map(str::to_string), reconnect);
            }
        }
    }

    /// Returns `true` if [`ConnectionCtx::close`] has been called on this connection.
    pub fn is_closed(&self) -> bool {
        self.closed
    }

    /// `reject_unauthorized_connection`: logs rejection and returns [`CableError::Unauthorized`].
    /// Return this error from [`Connection::connect`] (via `return Err(ctx.reject_unauthorized_connection())`)
    /// to send a `disconnect` frame with `reason: "unauthorized", reconnect: false` and close the socket.
    pub fn reject_unauthorized_connection(&self) -> Error {
        self.log("An unauthorized connection attempt was rejected");
        Error::Cable(CableError::Unauthorized)
    }
}

impl HasCurrent for ConnectionCtx {
    fn current<T: Any + 'static>(&self) -> Option<&T> {
        ConnectionCtx::current(self)
    }
}

type CommandNextFn<'a, C> = Box<dyn FnOnce(&mut C, &mut ConnectionCtx) -> Result<()> + 'a>;

/// Continuation passed to [`Connection::around_command`].
pub struct CommandNext<'a, C: Connection> {
    inner: CommandNextFn<'a, C>,
}

impl<'a, C: Connection> CommandNext<'a, C> {
    pub(crate) fn new(f: impl FnOnce(&mut C, &mut ConnectionCtx) -> Result<()> + 'a) -> Self {
        Self { inner: Box::new(f) }
    }

    pub fn run(self, conn: &mut C, ctx: &mut ConnectionCtx) -> Result<()> {
        (self.inner)(conn, ctx)
    }
}

/// Application WebSocket connection (`ApplicationCable::Connection < ActionCable::Connection::Base`).
///
/// One instance is created per accepted WebSocket connection and lives until the
/// client disconnects.
pub trait Connection: Default + Send + 'static {
    /// Declared identifier keys (`identified_by :current_user, :current_account`).
    ///
    /// When non-empty, [`crate::cable::RemoteConnections`] verifies that every
    /// declared identifier key is supplied before broadcasting a remote disconnect.
    fn identifiers() -> &'static [&'static str]
    where
        Self: Sized,
    {
        &[]
    }

    /// Called when a client establishes a WebSocket connection. Authenticate via
    /// `ctx.cookies`, `ctx.session`, `ctx.params`, or `ctx.request.header(...)`,
    /// call `ctx.identify(...)`, or return `Err(ctx.reject_unauthorized_connection())`.
    fn connect(&mut self, _ctx: &mut ConnectionCtx) -> Result<()> {
        Ok(())
    }

    /// Called after all channel subscriptions have been unsubscribed and the
    /// WebSocket closes.
    fn disconnect(&mut self, _ctx: &mut ConnectionCtx) {}

    /// Runs before every client command (`subscribe`, `unsubscribe`, `message`).
    /// Return `Ok(Callback::Halt)` to skip executing the command and `after_command`.
    fn before_command(&mut self, _command: &ClientCommand, _ctx: &mut ConnectionCtx) -> Result<Callback> {
        Ok(Callback::Continue)
    }

    /// Wraps command execution (`around_command`). Call `next.run(self, ctx)` to
    /// proceed.
    fn around_command(&mut self, _command: &ClientCommand, ctx: &mut ConnectionCtx, next: CommandNext<'_, Self>) -> Result<()>
    where
        Self: Sized,
    {
        next.run(self, ctx)
    }

    /// Runs after every client command completes successfully.
    fn after_command(&mut self, _command: &ClientCommand, _ctx: &mut ConnectionCtx) {}

    /// `rescue_from`: intercept errors raised during command execution. Return
    /// `Ok(())` to swallow the error, or `Err(err)` to log/propagate it.
    fn rescue_from(&mut self, err: Error, _ctx: &mut ConnectionCtx) -> Result<()> {
        Err(err)
    }
}

/// Default pass-through connection (`ActionCable::Connection::Base`) used when
/// an application has not registered a custom [`Connection`].
#[derive(Default)]
pub struct DefaultConnection;

impl Connection for DefaultConnection {}

/// Object-safe wrapper around a concrete [`Connection`] type used internally by
/// the socket runtime.
pub(crate) trait ErasedConnection: Send {
    fn connect(&mut self, ctx: &mut ConnectionCtx) -> Result<()>;
    fn disconnect(&mut self, ctx: &mut ConnectionCtx);
    fn execute_with_callbacks(
        &mut self,
        command: &ClientCommand,
        ctx: &mut ConnectionCtx,
        exec: &mut dyn FnMut(&mut ConnectionCtx) -> Result<()>,
    ) -> Result<()>;
}

struct TypedConnection<C: Connection>(C);

impl<C: Connection> ErasedConnection for TypedConnection<C> {
    fn connect(&mut self, ctx: &mut ConnectionCtx) -> Result<()> {
        self.0.connect(ctx)
    }

    fn disconnect(&mut self, ctx: &mut ConnectionCtx) {
        self.0.disconnect(ctx);
    }

    fn execute_with_callbacks(
        &mut self,
        command: &ClientCommand,
        ctx: &mut ConnectionCtx,
        exec: &mut dyn FnMut(&mut ConnectionCtx) -> Result<()>,
    ) -> Result<()> {
        let outcome = (|| -> Result<()> {
            if matches!(self.0.before_command(command, ctx)?, Callback::Halt) {
                return Ok(());
            }
            let next = CommandNext::new(|_conn, ctx| exec(ctx));
            self.0.around_command(command, ctx, next)?;
            self.0.after_command(command, ctx);
            Ok(())
        })();
        match outcome {
            Ok(()) => Ok(()),
            Err(err) => self.0.rescue_from(err, ctx),
        }
    }
}

pub(crate) struct ConnectionFactory {
    pub(crate) make: Arc<dyn Fn() -> Box<dyn ErasedConnection> + Send + Sync>,
    pub(crate) identifiers: &'static [&'static str],
}

impl ConnectionFactory {
    pub(crate) fn for_type<C: Connection>() -> Self {
        Self { make: Arc::new(|| Box::new(TypedConnection(C::default()))), identifiers: C::identifiers() }
    }
}
