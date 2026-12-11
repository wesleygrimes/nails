//! WebSocket transport (`ActionCable::Server::Socket` & `MessageBuffer`) built
//! on Axum's WebSocket extractor, per-connection serialized execution on the
//! bounded worker pool, deferred subscription confirmations, periodic timers,
//! and 3-second heartbeats.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime};

use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::AbortHandle;

use crate::app::AppState;
use crate::cable::adapter::SubscriptionId;
use crate::cable::channel::{ChannelCtx, ChannelTransport, CustomStreamFn, ErasedChannel};
use crate::cable::connection::{ConnectionCtx, ConnectionSink, ErasedConnection};
use crate::cable::protocol::{
    CableError, ClientCommand, PROTOCOLS, disconnect_frame, disconnect_reasons, filter_identifier, filter_raw_message, ping_frame, welcome_frame,
};
use crate::cable::server::{CableServer, ConnectionId, LiveConnectionEntry};
use crate::controller::Request;
use crate::cookies::Cookies;
use crate::error::{Error, Result};
use crate::params::Params;
use crate::session::Session;

/// Maximum queued incoming commands/callbacks per connection before applying
/// backpressure to the WebSocket reader.
const MAX_INBOUND_QUEUE: usize = 256;

/// Maximum queued outgoing frames per connection before disconnecting a slow consumer.
const MAX_OUTBOUND_QUEUE: usize = 1024;

/// Maximum time to wait for a single WebSocket write before closing a stalled peer.
const WS_WRITE_TIMEOUT: Duration = Duration::from_secs(15);

/// Maximum total time to wait for the disconnect + Close handshake on shutdown/eviction.
const WS_CLOSE_WRITE_TIMEOUT: Duration = Duration::from_secs(2);

struct DisconnectSpec {
    reason: Option<String>,
    reconnect: bool,
    drain: bool,
}

/// Outgoing WebSocket messages pushed from any thread without blocking.
#[derive(Clone)]
struct Outbound {
    tx: mpsc::Sender<String>,
    close_reason: Arc<Mutex<Option<DisconnectSpec>>>,
    closing: Arc<AtomicBool>,
    close_notify: Arc<Notify>,
}

impl Outbound {
    fn new() -> (Self, mpsc::Receiver<String>) {
        let (tx, rx) = mpsc::channel(MAX_OUTBOUND_QUEUE);
        let out = Self { tx, close_reason: Arc::new(Mutex::new(None)), closing: Arc::new(AtomicBool::new(false)), close_notify: Arc::new(Notify::new()) };
        (out, rx)
    }

    fn is_closing(&self) -> bool {
        self.closing.load(Ordering::Acquire)
    }

    fn send_text(&self, text: String) -> bool {
        if self.is_closing() {
            return false;
        }
        match self.tx.try_send(text) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                crate::log("ActionCable closing slow consumer (outbound queue full)");
                self.close_with(None, true, false);
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        }
    }

    fn close(&self, reason: Option<String>, reconnect: bool) {
        self.close_with(reason, reconnect, true);
    }

    fn close_with(&self, reason: Option<String>, reconnect: bool, drain: bool) {
        if !self.closing.swap(true, Ordering::AcqRel) {
            *self.close_reason.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(DisconnectSpec { reason, reconnect, drain });
            self.close_notify.notify_one();
        }
    }
}

/// Serialized work items executed strictly one at a time per connection on the
/// server's bounded blocking [`crate::cable::server::WorkerPool`].
enum ConnWork {
    Open,
    IncomingText(String),
    CustomStream { identifier: String, generation: u64, payload: String, callback: CustomStreamFn },
    PeriodicTimer { identifier: String, generation: u64, timer_index: usize },
    Close,
}

/// Builds a standalone Axum router serving Action Cable WebSocket upgrades
/// (and optional health check path) for `server`. Useful for mounting a
/// dedicated server or running isolated WebSocket integration tests.
pub fn router(server: Arc<CableServer>) -> axum::Router {
    use axum::extract::{ConnectInfo, FromRequestParts, State};
    use std::net::SocketAddr;

    async fn fallback(
        State((app, server)): State<(Arc<AppState>, Arc<CableServer>)>,
        ConnectInfo(addr): ConnectInfo<SocketAddr>,
        req: axum::extract::Request,
    ) -> axum::response::Response {
        let (mut parts, _body) = req.into_parts();
        let request = Request {
            method: parts.method.to_string(),
            path: parts.uri.path().to_string(),
            query_string: parts.uri.query().unwrap_or("").to_string(),
            headers: parts.headers.iter().map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_string())).collect(),
            body: vec![],
            remote_ip: crate::controller::remote_ip(
                addr.ip(),
                &parts.headers.get_all("x-forwarded-for").iter().filter_map(|v| v.to_str().ok()).collect::<Vec<_>>().join(","),
            ),
            trusted_proxy: crate::controller::trusted_proxy(addr.ip()),
        };

        let is_cable_path =
            server.config().mount_path.as_deref() == Some(request.path.as_str()) || server.config().health_check_path.as_deref() == Some(request.path.as_str());
        if !is_cable_path {
            return (StatusCode::NOT_FOUND, "Not Found").into_response();
        }
        let ws = WebSocketUpgrade::from_request_parts(&mut parts, &app).await;
        handle_cable_request(app, server, request, ws)
    }

    let app = match crate::app::current().cloned() {
        Some(app) => {
            // Resolve cookie keys eagerly at router construction so missing
            // production secrets fail fast instead of on the first upgrade.
            let _ = app.cookie_signing_key();
            app
        }
        None => AppState::minimal(),
    };
    axum::Router::new().fallback(fallback).with_state((app, server))
}

/// Serves an Action Cable server on an existing [`tokio::net::TcpListener`]
/// without requiring callers to depend on `axum` directly.
pub async fn serve_on(listener: tokio::net::TcpListener, server: Arc<CableServer>) -> std::io::Result<()> {
    let app = router(server);
    axum::serve(listener, app.into_make_service_with_connect_info::<std::net::SocketAddr>()).await
}

/// Handles an incoming HTTP request to the configured Action Cable mount path
/// (or health check path).
pub(crate) fn handle_cable_request(
    app: Arc<AppState>,
    server: Arc<CableServer>,
    request: Request,
    ws: std::result::Result<WebSocketUpgrade, axum::extract::ws::rejection::WebSocketUpgradeRejection>,
) -> axum::response::Response {
    if server.config().health_check_path.as_deref() == Some(request.path.as_str()) {
        if let Some(handler) = &server.config().health_check_handler {
            return crate::app::to_axum(&app, handler(&request));
        }
        return (StatusCode::OK, [(axum::http::header::CONTENT_TYPE, "text/html")], "").into_response();
    }

    let is_ws = ws.is_ok();
    crate::log(format!(
        "Started {} \"{}\"{} for {} at {}",
        request.method,
        request.path,
        if is_ws { " [WebSocket]" } else { "[non-WebSocket]" },
        request.remote_ip,
        jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S %z")
    ));

    let Ok(ws) = ws else {
        return invalid_request_response(&request);
    };

    if !server.allow_request_origin(&request) {
        return invalid_request_response(&request);
    }

    crate::log(format!(
        "Successfully upgraded to WebSocket (REQUEST_METHOD: {}, HTTP_CONNECTION: {}, HTTP_UPGRADE: {})",
        request.method,
        request.header("connection").unwrap_or(""),
        request.header("upgrade").unwrap_or(""),
    ));

    let max_msg = server.config().max_message_size;
    let ws = ws.protocols(PROTOCOLS).max_message_size(max_msg).max_frame_size(max_msg);
    ws.on_upgrade(move |socket| async move {
        run_websocket(app, server, request, socket).await;
    })
}

fn invalid_request_response(request: &Request) -> axum::response::Response {
    crate::log(format!(
        "Failed to upgrade to WebSocket (REQUEST_METHOD: {}, HTTP_CONNECTION: {}, HTTP_UPGRADE: {})",
        request.method,
        request.header("connection").unwrap_or(""),
        request.header("upgrade").unwrap_or(""),
    ));
    crate::log(format!(
        "Finished \"{}\"[non-WebSocket] for {} at {}",
        request.path,
        request.remote_ip,
        jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S %z")
    ));
    (StatusCode::NOT_FOUND, [(axum::http::header::CONTENT_TYPE, "text/plain; charset=utf-8")], "Page not found").into_response()
}

struct LiveTransport {
    conn_id: ConnectionId,
    debug: bool,
    out: Outbound,
    work_tx: mpsc::Sender<ConnWork>,
    generation: u64,
}

impl ConnectionSink for Outbound {
    fn transmit(&self, frame: serde_json::Value) {
        let _ = self.send_text(frame.to_string());
    }

    fn close(&self, reason: Option<String>, reconnect: bool) {
        Outbound::close(self, reason, reconnect);
    }
}

impl ChannelTransport for LiveTransport {
    fn send_frame(&self, frame: serde_json::Value) {
        let sent = self.out.send_text(frame.to_string());
        if self.debug && sent {
            crate::cable::adapter::record_debug_socket_delivery(self.conn_id.raw());
        }
    }

    fn dispatch_custom_stream(&self, identifier: String, payload: String, callback: CustomStreamFn) {
        if let Err(mpsc::error::TrySendError::Full(_)) =
            self.work_tx.try_send(ConnWork::CustomStream { identifier, generation: self.generation, payload, callback })
        {
            crate::log("ActionCable dropping custom stream callback (inbound queue full)");
        }
    }
}

/// Per-connection subscription registry and runtime handles shared across
/// channel commands (kept separate from `connection` and `ctx` so command
/// callbacks can borrow all three disjointly).
struct SubscriptionHost {
    conn_id: ConnectionId,
    server: Arc<CableServer>,
    subscriptions: HashMap<String, (u64, Box<dyn ErasedChannel>)>,
    next_generation: u64,
    timers: HashMap<String, Vec<AbortHandle>>,
    out: Outbound,
    work_tx: mpsc::Sender<ConnWork>,
    tokio_handle: tokio::runtime::Handle,
    stats_subscriptions: Arc<RwLock<Vec<String>>>,
}

impl SubscriptionHost {
    fn execute_command(&mut self, ctx: &mut ConnectionCtx, cmd: &ClientCommand) -> Result<()> {
        let filter_params = &self.server.config().filter_parameters;
        match cmd.command.as_str() {
            "subscribe" => {
                let id_key = cmd
                    .identifier
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| Error::Cable(CableError::MalformedCommand("missing identifier".into())))?;
                if self.subscriptions.contains_key(id_key) {
                    return Err(Error::Cable(CableError::AlreadySubscribed(filter_identifier(id_key, filter_params))));
                }
                let parsed: serde_json::Map<String, serde_json::Value> = serde_json::from_str::<serde_json::Value>(id_key)
                    .ok()
                    .and_then(|v| v.as_object().cloned())
                    .ok_or_else(|| Error::Cable(CableError::MalformedCommand(filter_identifier(id_key, filter_params))))?;
                let channel_name = parsed.get("channel").and_then(|v| v.as_str()).unwrap_or("");
                let factory = self.server.channel_factory(channel_name).ok_or_else(|| Error::Cable(CableError::ChannelNotFound(channel_name.to_string())))?;

                self.next_generation = self.next_generation.wrapping_add(1);
                let generation = self.next_generation;
                let debug = self.server.config().debug;
                let transport = Arc::new(LiveTransport { conn_id: self.conn_id, debug, out: self.out.clone(), work_tx: self.work_tx.clone(), generation });
                let channel_ctx = ChannelCtx::new(
                    id_key.to_string(),
                    factory.wire_name.to_string(),
                    factory.channel_name.clone(),
                    parsed,
                    ctx.identifiers().clone(),
                    ctx.values_arc(),
                    self.server.pubsub(),
                    transport,
                    ctx.log_tags().to_vec(),
                    debug,
                );
                let mut channel = (factory.make)(channel_ctx);
                let accepted = channel.subscribe_to_channel()?;
                if accepted {
                    let intervals = channel.timer_intervals();
                    if !intervals.is_empty() {
                        let mut handles = Vec::with_capacity(intervals.len());
                        for (idx, every) in intervals.into_iter().enumerate() {
                            let tx = self.work_tx.clone();
                            let id_owned = id_key.to_string();
                            let join = self.tokio_handle.spawn(async move {
                                let mut ticker = tokio::time::interval(every);
                                // First tick fires immediately in tokio; consume it so the timer fires after `every`.
                                ticker.tick().await;
                                loop {
                                    ticker.tick().await;
                                    match tx.try_send(ConnWork::PeriodicTimer { identifier: id_owned.clone(), generation, timer_index: idx }) {
                                        Ok(()) => {}
                                        Err(mpsc::error::TrySendError::Full(_)) => {}
                                        Err(mpsc::error::TrySendError::Closed(_)) => break,
                                    }
                                }
                            });
                            handles.push(join.abort_handle());
                        }
                        self.timers.insert(id_key.to_string(), handles);
                    }
                    self.subscriptions.insert(id_key.to_string(), (generation, channel));
                    *self.stats_subscriptions.write().unwrap_or_else(std::sync::PoisonError::into_inner) = self.subscriptions.keys().cloned().collect();
                }
                Ok(())
            }
            "unsubscribe" => {
                let id_key = cmd.identifier.as_deref().filter(|s| !s.is_empty()).ok_or(Error::Cable(CableError::MissingIdentifier))?;
                ctx.log(format!("Unsubscribing from channel: {}", filter_identifier(id_key, filter_params)));
                if let Some(handles) = self.timers.remove(id_key) {
                    for h in handles {
                        h.abort();
                    }
                }
                if let Some((_, mut channel)) = self.subscriptions.remove(id_key) {
                    channel.sync_connection_values(ctx.values_arc());
                    channel.unsubscribe_from_channel();
                    *self.stats_subscriptions.write().unwrap_or_else(std::sync::PoisonError::into_inner) = self.subscriptions.keys().cloned().collect();
                }
                Ok(())
            }
            "message" => {
                let id_key = cmd.identifier.as_deref().unwrap_or("");
                let (_, channel) = self
                    .subscriptions
                    .get_mut(id_key)
                    .ok_or_else(|| Error::Cable(CableError::UnknownSubscription(filter_identifier(id_key, filter_params))))?;
                channel.sync_connection_values(ctx.values_arc());
                let raw_data = cmd.data.as_deref().unwrap_or("{}");
                let data: serde_json::Value = serde_json::from_str(raw_data).map_err(|e| Error::Cable(CableError::MalformedCommand(e.to_string())))?;
                channel.perform_action(data, filter_params)
            }
            other => Err(Error::Cable(CableError::UnknownCommand(other.to_string()))),
        }
    }
}

/// Per-connection mutable state owned exclusively by one blocking task at a time
/// (no lock contention while user callbacks run).
struct ConnectionRuntime {
    conn_id: ConnectionId,
    connection: Box<dyn ErasedConnection>,
    ctx: ConnectionCtx,
    host: SubscriptionHost,
    internal_sub: Option<(String, SubscriptionId)>,
    out: Outbound,
    stats_identifier: Arc<RwLock<String>>,
    opened: bool,
    closed: bool,
}

impl ConnectionRuntime {
    fn handle_work(&mut self, item: ConnWork) -> bool {
        match item {
            ConnWork::Open => run_checked(self, ConnectionRuntime::handle_open),
            ConnWork::IncomingText(msg) => run_checked(self, |rt| {
                rt.handle_incoming_text(&msg);
                true
            }),
            ConnWork::CustomStream { identifier, generation, payload, callback } => run_checked(self, |rt| {
                rt.handle_custom_stream(&identifier, generation, &payload, callback);
                true
            }),
            ConnWork::PeriodicTimer { identifier, generation, timer_index } => run_checked(self, |rt| {
                rt.handle_periodic_timer(&identifier, generation, timer_index);
                true
            }),
            ConnWork::Close => {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.handle_close()));
                false
            }
        }
    }

    fn handle_open(&mut self) -> bool {
        if let Err(err) = self.connection.connect(&mut self.ctx) {
            match err {
                Error::Cable(CableError::Unauthorized) => {
                    self.out.close(Some(disconnect_reasons::UNAUTHORIZED.into()), false);
                }
                other => {
                    self.ctx.log(format!("Connection error during connect: {} ({other})", other.class_name()));
                    // Non-authorization failures (e.g. transient DB blips) allow clients to retry.
                    self.out.close(None, true);
                }
            }
            self.closed = true;
            return false;
        }
        if self.ctx.is_closed() {
            self.closed = true;
            return false;
        }

        let conn_identifier = self.ctx.connection_identifier();
        self.stats_identifier.write().unwrap_or_else(std::sync::PoisonError::into_inner).clone_from(&conn_identifier);

        if let Some(internal_channel) = self.ctx.identifiers().internal_channel() {
            let out = self.out.clone();
            let id_for_log = conn_identifier.clone();
            let sub_id = self.host.server.pubsub().subscribe(
                &internal_channel,
                Arc::new(move |raw: &str| {
                    if let Ok(val) = serde_json::from_str::<serde_json::Value>(raw)
                        && val.get("type").and_then(|v| v.as_str()) == Some("disconnect")
                    {
                        crate::log(format!("Removing connection ({id_for_log})"));
                        let reconnect = val.get("reconnect").and_then(serde_json::Value::as_bool).unwrap_or(true);
                        out.close(Some(disconnect_reasons::REMOTE.into()), reconnect);
                    }
                }),
                None,
            );
            self.internal_sub = Some((internal_channel, sub_id));
            self.ctx.log(format!("Registered connection ({conn_identifier})"));
        }

        self.out.send_text(welcome_frame().to_string());
        self.opened = true;

        let out_for_close = self.out.clone();
        self.host.server.add_connection(
            self.conn_id,
            LiveConnectionEntry {
                started_at: SystemTime::now(),
                request_id: self.ctx.request.header("x-request-id").map(str::to_string),
                identifier: self.stats_identifier.clone(),
                subscriptions: self.host.stats_subscriptions.clone(),
                close_fn: Arc::new(move |reason, reconnect| {
                    out_for_close.close(reason.map(str::to_string), reconnect);
                }),
            },
        );
        true
    }

    fn handle_incoming_text(&mut self, raw: &str) {
        if self.closed || self.out.is_closing() {
            let filtered = filter_raw_message(raw, &self.host.server.config().filter_parameters);
            self.ctx.log(format!("Ignoring message processed after the WebSocket was closed: {filtered}"));
            return;
        }
        let cmd = match ClientCommand::parse(raw) {
            Ok(cmd) => cmd,
            Err(e) => {
                let filtered = filter_raw_message(raw, &self.host.server.config().filter_parameters);
                self.ctx.log(format!("Could not handle incoming message: {filtered} [{} - {e}]", e.class_name()));
                return;
            }
        };

        let host = &mut self.host;
        let res = self.connection.execute_with_callbacks(&cmd, &mut self.ctx, &mut |ctx| host.execute_command(ctx, &cmd));

        if let Err(err) = res {
            let filtered = filter_raw_message(raw, &self.host.server.config().filter_parameters);
            self.ctx.log(format!("Could not handle incoming message: {filtered} [{} - {err}]", err.class_name()));
        }
    }

    fn handle_custom_stream(&mut self, identifier: &str, generation: u64, payload: &str, callback: CustomStreamFn) {
        if self.closed {
            return;
        }
        if let Some((current_gen, channel)) = self.host.subscriptions.get_mut(identifier)
            && *current_gen == generation
        {
            channel.sync_connection_values(self.ctx.values_arc());
            if let Err(err) = channel.handle_custom_stream(payload, &callback) {
                self.ctx.log(format!("Stream callback error on {}: {} ({err})", channel.channel_class(), err.class_name()));
            }
        }
    }

    fn handle_periodic_timer(&mut self, identifier: &str, generation: u64, timer_index: usize) {
        if self.closed {
            return;
        }
        if let Some((current_gen, channel)) = self.host.subscriptions.get_mut(identifier)
            && *current_gen == generation
        {
            channel.sync_connection_values(self.ctx.values_arc());
            if let Err(err) = channel.fire_timer(timer_index) {
                self.ctx.log(format!("Periodic timer error on {}: {} ({err})", channel.channel_class(), err.class_name()));
            }
        }
    }

    fn handle_close(&mut self) {
        if self.closed && !self.opened {
            return;
        }
        self.closed = true;
        self.ctx.log(format!(
            "Finished \"{}\" [WebSocket] for {} at {}",
            self.ctx.request.path,
            self.ctx.request.remote_ip,
            jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S %z")
        ));

        self.host.server.remove_connection(self.conn_id);

        for (_, handles) in self.host.timers.drain() {
            for h in handles {
                h.abort();
            }
        }

        let values = self.ctx.values_arc();
        let subs: Vec<_> = self.host.subscriptions.drain().collect();
        for (_, (_, mut ch)) in subs {
            ch.sync_connection_values(values.clone());
            ch.unsubscribe_from_channel();
        }
        self.host.stats_subscriptions.write().unwrap_or_else(std::sync::PoisonError::into_inner).clear();

        if let Some((channel, sub_id)) = self.internal_sub.take() {
            self.host.server.pubsub().unsubscribe(&channel, sub_id);
        }

        if self.opened {
            self.connection.disconnect(&mut self.ctx);
        }
    }
}

struct ActorGuard(Arc<CableServer>);

impl ActorGuard {
    fn new(server: Arc<CableServer>) -> Self {
        server.actor_started();
        Self(server)
    }
}

impl Drop for ActorGuard {
    fn drop(&mut self) {
        self.0.actor_finished();
    }
}

enum SendOutcome {
    Sent,
    CloseRequested,
    Failed,
}

/// Sends one WebSocket frame bounded by `write_timeout` and interruptible by
/// `close_notify`.
async fn send_frame_bounded<S>(ws_sink: &mut S, msg: WsMessage, write_timeout: Duration, close_notify: &Notify) -> SendOutcome
where
    S: futures_util::Sink<WsMessage> + Unpin,
{
    tokio::select! {
        biased;
        () = close_notify.notified() => SendOutcome::CloseRequested,
        res = tokio::time::timeout(write_timeout, ws_sink.send(msg)) => {
            if matches!(res, Ok(Ok(()))) { SendOutcome::Sent } else { SendOutcome::Failed }
        }
    }
}

/// Drains already-queued outbound frames on graceful close (bounded to half of
/// `close_write_timeout` so the disconnect + Close frames always keep dedicated
/// budget), then sends the disconnect frame (if any) and WebSocket Close frame.
async fn flush_close<S>(ws_sink: &mut S, out_rx: &mut mpsc::Receiver<String>, spec: Option<DisconnectSpec>, close_write_timeout: Duration)
where
    S: futures_util::Sink<WsMessage> + Unpin,
{
    let drain = spec.as_ref().is_some_and(|s| s.drain);
    let drain_budget = if drain { close_write_timeout / 2 } else { Duration::ZERO };
    if drain && !drain_budget.is_zero() {
        let _ = tokio::time::timeout(drain_budget, async {
            while let Ok(text) = out_rx.try_recv() {
                if ws_sink.send(WsMessage::Text(text.into())).await.is_err() {
                    break;
                }
            }
        })
        .await;
    }
    let disconnect_budget = close_write_timeout.saturating_sub(drain_budget);
    let _ = tokio::time::timeout(disconnect_budget, async {
        if let Some(spec) = spec {
            let frame = disconnect_frame(spec.reason.as_deref(), spec.reconnect).to_string();
            let _ = ws_sink.send(WsMessage::Text(frame.into())).await;
        }
        let _ = ws_sink.send(WsMessage::Close(None)).await;
    })
    .await;
}

async fn run_writer<S>(
    mut ws_sink: S,
    mut out_rx: mpsc::Receiver<String>,
    close_reason: Arc<Mutex<Option<DisconnectSpec>>>,
    close_notify: Arc<Notify>,
    heartbeat_interval: Duration,
    write_timeout: Duration,
    close_write_timeout: Duration,
) where
    S: futures_util::Sink<WsMessage> + Unpin,
{
    let mut ping_ticker = if heartbeat_interval > Duration::ZERO { Some(tokio::time::interval(heartbeat_interval)) } else { None };
    if let Some(t) = &mut ping_ticker {
        // Consume immediate tick so first ping goes out after `heartbeat_interval`.
        t.tick().await;
    }

    loop {
        tokio::select! {
            biased;
            () = close_notify.notified() => {
                let pending = close_reason.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
                flush_close(&mut ws_sink, &mut out_rx, pending, close_write_timeout).await;
                break;
            }
            maybe_text = out_rx.recv() => {
                match maybe_text {
                    Some(text) => match send_frame_bounded(&mut ws_sink, WsMessage::Text(text.into()), write_timeout, &close_notify).await {
                        SendOutcome::Sent => {}
                        SendOutcome::CloseRequested => {
                            let pending = close_reason.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
                            flush_close(&mut ws_sink, &mut out_rx, pending, close_write_timeout).await;
                            break;
                        }
                        SendOutcome::Failed => break,
                    },
                    None => break,
                }
            }
            _ = async {
                match &mut ping_ticker {
                    Some(t) => t.tick().await,
                    None => std::future::pending().await,
                }
            } => {
                let ts = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default().as_secs() as i64;
                let frame = ping_frame(ts).to_string();
                match send_frame_bounded(&mut ws_sink, WsMessage::Text(frame.into()), write_timeout, &close_notify).await {
                    SendOutcome::Sent => {}
                    SendOutcome::CloseRequested => {
                        let pending = close_reason.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
                        flush_close(&mut ws_sink, &mut out_rx, pending, close_write_timeout).await;
                        break;
                    }
                    SendOutcome::Failed => break,
                }
            }
        }
    }
}

/// Runs `step` on `rt` inside `catch_unwind`; if a user callback panics, runs
/// `handle_close()` and signals socket close so no registrations or tasks leak.
fn run_checked(rt: &mut ConnectionRuntime, step: impl FnOnce(&mut ConnectionRuntime) -> bool) -> bool {
    if let Ok(keep_open) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| step(rt))) {
        keep_open
    } else {
        rt.ctx.log("ActionCable worker panicked; closing connection");
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| rt.handle_close()));
        rt.out.close(None, false);
        false
    }
}

async fn run_websocket(app: Arc<AppState>, server: Arc<CableServer>, request: Request, socket: WebSocket) {
    // Keep the server's graceful shutdown waiting until BOTH actor teardown
    // (`unsubscribed`/`disconnect`) AND writer_task frame flushing finish.
    let _conn_guard = ActorGuard::new(server.clone());
    let protocol = socket.protocol().and_then(|v| v.to_str().ok()).map(str::to_string);
    let (ws_sink, mut ws_stream) = socket.split();

    let mut params = Params::new();
    params.parse_urlencoded(request.query_string.as_bytes());
    let cookies = Cookies::new(request.cookie_header().as_deref(), app.cookie_signing_key(), app.cookie_encryption_key());
    let session =
        if app.api_only { Session::default() } else { Session::load_from_cookies(&cookies, &app.session_cookie_name(), &app.cookie_encryption_key()) };
    let log_tags = server.resolve_log_tags(&request);
    let mut ctx = ConnectionCtx::new(request, params, cookies, session, protocol, log_tags);

    let (out, out_rx) = Outbound::new();
    ctx.set_sink(Arc::new(out.clone()));
    let (work_tx, mut work_rx) = mpsc::channel::<ConnWork>(MAX_INBOUND_QUEUE);

    let conn_id = ConnectionId::next();
    let runtime = ConnectionRuntime {
        conn_id,
        connection: server.new_connection(),
        ctx,
        host: SubscriptionHost {
            conn_id,
            server: server.clone(),
            subscriptions: HashMap::new(),
            next_generation: 0,
            timers: HashMap::new(),
            out: out.clone(),
            work_tx: work_tx.clone(),
            tokio_handle: tokio::runtime::Handle::current(),
            stats_subscriptions: Arc::new(RwLock::new(Vec::new())),
        },
        internal_sub: None,
        out: out.clone(),
        stats_identifier: Arc::new(RwLock::new(String::new())),
        opened: false,
        closed: false,
    };

    // Dedicated writer task: sends text frames, immediate disconnect+close frames, and heartbeats.
    // Only clone `close_reason` + `close_notify` (NOT `out.tx`) so dropping `out` closes `out_rx`.
    let heartbeat_interval = server.config().heartbeat_interval;
    let writer_close_reason = out.close_reason.clone();
    let writer_close_notify = out.close_notify.clone();
    let writer_task =
        tokio::spawn(run_writer(ws_sink, out_rx, writer_close_reason, writer_close_notify, heartbeat_interval, WS_WRITE_TIMEOUT, WS_CLOSE_WRITE_TIMEOUT));

    // Serial actor task: dispatches ConnWork items one at a time onto the bounded WorkerPool.
    let actor_server = server.clone();
    let actor_task = tokio::spawn(async move {
        let mut state = Some(runtime);

        while let Some(item) = work_rx.recv().await {
            let Some(mut rt) = state.take() else { break };
            let (tx, rx) = oneshot::channel();
            actor_server.worker_pool().spawn(move || {
                let keep = rt.handle_work(item);
                let _ = tx.send((rt, keep));
            });
            match rx.await {
                Ok((returned, true)) => state = Some(returned),
                _ => break,
            }
        }
    });

    // Kick off `handle_open` immediately (guaranteed to be first in `work_rx`).
    let _ = work_tx.send(ConnWork::Open).await;

    // Reader loop: forward incoming WebSocket frames with backpressure until either
    // the client disconnects or the server initiates a close (writer_task exits).
    let mut writer_task = writer_task;
    let work_tx_reader = work_tx.clone();
    let reader = async move {
        while let Some(frame) = ws_stream.next().await {
            match frame {
                Ok(WsMessage::Text(text)) => {
                    if work_tx_reader.send(ConnWork::IncomingText(text.to_string())).await.is_err() {
                        break;
                    }
                }
                Ok(WsMessage::Binary(_)) => {
                    crate::log("Couldn't handle non-string message: Binary");
                }
                Ok(WsMessage::Close(_)) => break,
                Ok(WsMessage::Ping(_) | WsMessage::Pong(_)) => {}
                Err(err) => {
                    crate::log(format!("WebSocket error occurred: {err}"));
                    break;
                }
            }
        }
    };

    let writer_done = tokio::select! {
        () = reader => false,
        _ = &mut writer_task => true,
    };

    // Signal clean disconnect and wait for actor + writer to finish.
    let _ = work_tx.send(ConnWork::Close).await;
    drop(work_tx);
    let _ = actor_task.await;
    drop(out);
    if !writer_done {
        let _ = writer_task.await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cable::Cable;

    #[test]
    fn malformed_command_does_not_leak_payload_secrets() {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let (out, _rx) = Outbound::new();
        let (work_tx, _work_rx) = mpsc::channel(4);
        let mut host = SubscriptionHost {
            conn_id: ConnectionId::next(),
            server: Cable::new().build(),
            subscriptions: HashMap::new(),
            next_generation: 0,
            timers: HashMap::new(),
            out,
            work_tx,
            tokio_handle: rt.handle().clone(),
            stats_subscriptions: Arc::new(RwLock::new(Vec::new())),
        };
        let mut conn_ctx = ConnectionCtx::new(
            Request::default(),
            crate::params::Params::default(),
            crate::cookies::Cookies::new(None, [0; 32], [0; 32]),
            crate::session::Session::load(None, "_test_session", &[0; 32]),
            None,
            Vec::new(),
        );
        let cmd = ClientCommand { command: "subscribe".into(), identifier: None, data: Some(r#"{"secret_token":"top-secret-123"}"#.into()) };
        let err = host.execute_command(&mut conn_ctx, &cmd).unwrap_err();
        let msg = err.to_string();
        assert!(matches!(err, Error::Cable(CableError::MalformedCommand(_))));
        assert!(!msg.contains("top-secret-123"), "MalformedCommand must not echo cmd.data: {msg}");
    }

    struct StalledSink;

    impl futures_util::Sink<WsMessage> for StalledSink {
        type Error = ();
        fn poll_ready(self: std::pin::Pin<&mut Self>, _cx: &mut std::task::Context<'_>) -> std::task::Poll<std::result::Result<(), Self::Error>> {
            std::task::Poll::Pending
        }
        fn start_send(self: std::pin::Pin<&mut Self>, _item: WsMessage) -> std::result::Result<(), Self::Error> {
            Ok(())
        }
        fn poll_flush(self: std::pin::Pin<&mut Self>, _cx: &mut std::task::Context<'_>) -> std::task::Poll<std::result::Result<(), Self::Error>> {
            std::task::Poll::Pending
        }
        fn poll_close(self: std::pin::Pin<&mut Self>, _cx: &mut std::task::Context<'_>) -> std::task::Poll<std::result::Result<(), Self::Error>> {
            std::task::Poll::Pending
        }
    }

    #[test]
    fn writer_exits_on_stalled_sink_timeout_and_close_interrupt() {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            // 1. Stalled send hits write_timeout promptly.
            let (out, rx) = Outbound::new();
            out.send_text("hello".into());
            let task = tokio::spawn(run_writer(
                StalledSink,
                rx,
                out.close_reason.clone(),
                out.close_notify.clone(),
                Duration::ZERO,
                Duration::from_millis(50),
                Duration::from_millis(50),
            ));
            tokio::time::timeout(Duration::from_secs(1), task).await.expect("writer must exit on write timeout").unwrap();

            // 2. Slow-consumer / remote close interrupts a stalled in-flight send immediately.
            let (out2, rx2) = Outbound::new();
            out2.send_text("hello".into());
            let task2 = tokio::spawn(run_writer(
                StalledSink,
                rx2,
                out2.close_reason.clone(),
                out2.close_notify.clone(),
                Duration::ZERO,
                Duration::from_secs(60),
                Duration::from_millis(50),
            ));
            tokio::time::sleep(Duration::from_millis(20)).await;
            out2.close(Some("slow".into()), true);
            tokio::time::timeout(Duration::from_secs(1), task2).await.expect("close must interrupt stalled send").unwrap();
        });
    }

    #[derive(Default)]
    struct GenTestChannel {
        ticks: usize,
    }

    impl crate::cable::Channel for GenTestChannel {
        fn periodic_timers() -> Vec<crate::cable::PeriodicTimer<Self>> {
            vec![crate::cable::PeriodicTimer::every(Duration::from_secs(60), |ch: &mut Self, ctx| {
                ch.ticks += 1;
                ctx.transmit(&serde_json::json!({ "tick": ch.ticks }))
            })]
        }
    }

    #[test]
    fn stale_generation_work_is_ignored_after_resubscribe() {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let _guard = rt.enter();
        let mut cable = Cable::new();
        cable.channel::<GenTestChannel>().adapter(Arc::new(crate::cable::InlineAdapter::new()));
        let srv = cable.build();

        let (out, mut out_rx) = Outbound::new();
        let (work_tx, _work_rx) = mpsc::channel(8);
        let mut conn_ctx = ConnectionCtx::new(
            Request::default(),
            crate::params::Params::default(),
            crate::cookies::Cookies::new(None, [0; 32], [0; 32]),
            crate::session::Session::load(None, "_test_session", &[0; 32]),
            None,
            Vec::new(),
        );
        conn_ctx.set_sink(Arc::new(out.clone()));

        let conn_id = ConnectionId::next();
        let mut runtime = ConnectionRuntime {
            conn_id,
            connection: srv.new_connection(),
            ctx: conn_ctx,
            host: SubscriptionHost {
                conn_id,
                server: srv,
                subscriptions: HashMap::new(),
                next_generation: 0,
                timers: HashMap::new(),
                out: out.clone(),
                work_tx,
                tokio_handle: rt.handle().clone(),
                stats_subscriptions: Arc::new(RwLock::new(Vec::new())),
            },
            internal_sub: None,
            out,
            stats_identifier: Arc::new(RwLock::new(String::new())),
            opened: true,
            closed: false,
        };

        let id = r#"{"channel":"GenTestChannel"}"#;
        let sub = format!(r#"{{"command":"subscribe","identifier":{id:?}}}"#);
        let unsub = format!(r#"{{"command":"unsubscribe","identifier":{id:?}}}"#);

        // Subscribe (gen 1) -> unsubscribe -> resubscribe (gen 2).
        runtime.handle_incoming_text(&sub);
        let gen1 = runtime.host.subscriptions.get(id).unwrap().0;
        runtime.handle_incoming_text(&unsub);
        runtime.handle_incoming_text(&sub);
        let gen2 = runtime.host.subscriptions.get(id).unwrap().0;
        assert_ne!(gen1, gen2);

        // Drain confirm_subscription frames.
        while out_rx.try_recv().is_ok() {}

        // Stale gen1 timer tick MUST be ignored; current gen2 tick MUST transmit.
        runtime.handle_periodic_timer(id, gen1, 0);
        assert!(out_rx.try_recv().is_err(), "stale generation timer must not fire on replacement subscription");

        runtime.handle_periodic_timer(id, gen2, 0);
        let frame = out_rx.try_recv().expect("current generation timer must fire");
        assert!(frame.contains(r#""tick":1"#), "expected tick 1, got {frame}");
        runtime.handle_close();
    }
}
