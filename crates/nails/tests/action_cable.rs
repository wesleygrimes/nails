use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use nails::cable::{
    ActionData, AsyncAdapter, Broadcastable, Cable, CableError, CableServer, Channel, ChannelCtx, ChannelPrefixAdapter, ClientCommand, CommandNext, Connection,
    ConnectionCtx, InlineAdapter, PeriodicTimer, SubscriberMap, SubscriptionAdapter, TestAdapter, channel_name_from_wire, router,
};
use nails::controller::{HasCurrent, Request};
use nails::error::{Error, Result};
use nails::jobs::Callback;
use nails::testing::{
    ChannelTest, ChannelTestAssertions, ConnectionTest, assert_broadcast_on, assert_broadcast_sent, assert_broadcasts, assert_broadcasts_count,
    assert_no_broadcasts, assert_no_broadcasts_on, capture_broadcasts, clear_broadcasts, clear_broadcasts_for, json,
};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMsg;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

// ---------------------------------------------------------------------------
// Test models, connections, and channels
// ---------------------------------------------------------------------------

#[nails::model]
#[derive(Debug, Clone, Default)]
struct Room {
    pub id: i64,
    pub name: String,
}

impl nails::Validations for Room {}

#[derive(Default)]
struct AuthConnection {
    pub user_id: Option<String>,
    pub disconnected: bool,
}

impl Connection for AuthConnection {
    fn identifiers() -> &'static [&'static str] {
        &["current_user"]
    }

    fn connect(&mut self, ctx: &mut ConnectionCtx) -> Result<()> {
        let user_id = ctx
            .cookies
            .signed("user_id")
            .or_else(|| ctx.cookies.encrypted("enc_user_id"))
            .or_else(|| ctx.params.get("user_id").map(str::to_string))
            .or_else(|| ctx.request.header("x-user-id").map(str::to_string))
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ctx.reject_unauthorized_connection())?;
        self.user_id = Some(user_id.clone());
        ctx.identify_raw("current_user", user_id.clone());
        ctx.set(user_id);
        Ok(())
    }

    fn disconnect(&mut self, _ctx: &mut ConnectionCtx) {
        self.disconnected = true;
    }
}

#[derive(Default)]
struct MultiIdConnection;

impl Connection for MultiIdConnection {
    fn identifiers() -> &'static [&'static str] {
        &["username", "account"]
    }

    fn connect(&mut self, ctx: &mut ConnectionCtx) -> Result<()> {
        let username = ctx.params.get("username").unwrap_or("anon").to_string();
        let account = ctx.params.get("account").unwrap_or("default").to_string();
        ctx.identify_raw("username", username);
        ctx.identify_raw("account", account);
        Ok(())
    }
}

#[derive(Default)]
struct ChatChannel {
    pub events: Vec<String>,
    pub ticks: usize,
}

impl Channel for ChatChannel {
    fn before_subscribe(&mut self, ctx: &mut ChannelCtx) -> Result<()> {
        self.events.push("before_subscribe".into());
        if ctx.params().get("deny_before").and_then(serde_json::Value::as_bool) == Some(true) {
            ctx.reject();
        }
        Ok(())
    }

    fn subscribed(&mut self, ctx: &mut ChannelCtx) -> Result<()> {
        self.events.push("subscribed".into());
        if ctx.params().get("reject").and_then(serde_json::Value::as_bool) == Some(true) {
            ctx.reject();
            return Ok(());
        }
        if let Some(room_id) = ctx.param_i64("room_id") {
            let room = Room { id: room_id, name: format!("Room {room_id}"), ..Default::default() };
            ctx.stream_for(&room)?;
        } else if let Some(stream) = ctx.param_str("stream") {
            ctx.stream_from(stream)?;
        }
        Ok(())
    }

    fn after_subscribe(&mut self, _ctx: &mut ChannelCtx) {
        self.events.push("after_subscribe".into());
    }

    fn before_unsubscribe(&mut self, _ctx: &mut ChannelCtx) {
        self.events.push("before_unsubscribe".into());
    }

    fn unsubscribed(&mut self, _ctx: &mut ChannelCtx) {
        self.events.push("unsubscribed".into());
    }

    fn after_unsubscribe(&mut self, _ctx: &mut ChannelCtx) {
        self.events.push("after_unsubscribe".into());
    }

    fn perform(&mut self, action: &str, data: ActionData, ctx: &mut ChannelCtx) -> Result<()> {
        match action {
            "speak" => {
                let text = data.get("message").and_then(|v| v.as_str()).unwrap_or("");
                let user = ctx.identified("current_user").unwrap_or("guest").to_string();
                if let Some(room_id) = ctx.param_i64("room_id") {
                    let room = Room { id: room_id, name: String::new(), ..Default::default() };
                    ctx.broadcast_to(&room, &json!({ "text": text, "user": user }))?;
                } else {
                    ctx.transmit(&json!({ "text": text, "user": user }))?;
                }
                Ok(())
            }
            "ping" => ctx.transmit(&json!({ "type": "pong" })),
            "stop_room" => {
                if let Some(room_id) = ctx.param_i64("room_id") {
                    let room = Room { id: room_id, name: String::new(), ..Default::default() };
                    ctx.stop_stream_for(&room);
                }
                Ok(())
            }
            "boom" => Err(Error::Other("channel boom".into())),
            other => Err(Error::Cable(CableError::UnknownAction(other.to_string()))),
        }
    }

    fn receive(&mut self, data: ActionData, ctx: &mut ChannelCtx) -> Result<()> {
        ctx.transmit(&json!({ "received": data }))
    }

    fn rescue_from(&mut self, err: Error, ctx: &mut ChannelCtx) -> Result<()> {
        if err.to_string().contains("channel boom") {
            ctx.transmit(&json!({ "rescued": true }))?;
            return Ok(());
        }
        Err(err)
    }

    fn periodic_timers() -> Vec<PeriodicTimer<Self>> {
        vec![PeriodicTimer::<Self>::every(Duration::from_secs(5), |ch, ctx| {
            ch.ticks += 1;
            ctx.transmit(&json!({ "tick": ch.ticks }))
        })]
    }
}

#[derive(Default)]
struct CustomStreamChannel;

impl Channel for CustomStreamChannel {
    fn subscribed(&mut self, ctx: &mut ChannelCtx) -> Result<()> {
        ctx.stream_from_json("events", |val, ctx| {
            let n = val.get("n").and_then(serde_json::Value::as_i64).unwrap_or(0);
            ctx.transmit(&json!({ "doubled": n * 2 }))
        })?;
        ctx.stream_from_raw("raw_events", |raw, ctx| ctx.transmit(&json!({ "raw": raw })))?;
        Ok(())
    }
}

#[derive(Default)]
struct StreamOrRejectChannel;

impl Channel for StreamOrRejectChannel {
    fn subscribed(&mut self, ctx: &mut ChannelCtx) -> Result<()> {
        let room = ctx.param_i64("room_id").filter(|&id| id > 0).map(|id| Room { id, ..Default::default() });
        ctx.stream_or_reject_for(room.as_ref())
    }
}

#[derive(Default)]
struct NamespacedChannel;

impl Channel for NamespacedChannel {
    fn name() -> &'static str {
        "Chats::AppearancesChannel"
    }
}

// ---------------------------------------------------------------------------
// Naming & Broadcastable tests
// ---------------------------------------------------------------------------

#[test]
fn channel_naming_matches_rails() {
    assert_eq!(ChatChannel::name(), "ChatChannel");
    assert_eq!(ChatChannel::channel_name(), "chat");
    assert_eq!(NamespacedChannel::channel_name(), "chats:appearances");
    assert_eq!(channel_name_from_wire("FooChats::BarAppearancesChannel"), "foo_chats:bar_appearances");

    let room = Room { id: 7, name: "Lobby".into(), ..Default::default() };
    assert_eq!(room.to_broadcasting_param(), "Room:7");
    assert_eq!(ChatChannel::broadcasting_for(&room), "chat:Room:7");
    assert_eq!(ChatChannel::broadcasting_for("all"), "chat:all");
    assert_eq!(ChatChannel::broadcasting_for(&(&room, "sub")), "chat:Room:7:sub");
}

// ---------------------------------------------------------------------------
// Subscription adapters (SubscriberMap, Inline, Async, Test, ChannelPrefix)
// ---------------------------------------------------------------------------

#[test]
fn subscriber_map_lifecycle_and_channel_hooks() {
    let map = SubscriberMap::new();
    let added = Arc::new(AtomicUsize::new(0));
    let removed = Arc::new(AtomicUsize::new(0));
    let received = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));

    let r1 = received.clone();
    let a1 = added.clone();
    let id1 = map.add_subscriber_with(
        "news",
        Arc::new(move |m| r1.lock().unwrap().push(format!("1:{m}"))),
        Some(Box::new(move || {
            a1.fetch_add(1, Ordering::SeqCst);
        })),
        |_, cb| {
            if let Some(cb) = cb {
                cb();
            }
        },
    );

    let r2 = received.clone();
    let new_chan_calls = Arc::new(AtomicUsize::new(0));
    let nc = new_chan_calls.clone();
    let id2 = map.add_subscriber_with("news", Arc::new(move |m| r2.lock().unwrap().push(format!("2:{m}"))), None, move |_, _| {
        nc.fetch_add(1, Ordering::SeqCst);
    });
    assert_eq!(added.load(Ordering::SeqCst), 1);
    assert_eq!(new_chan_calls.load(Ordering::SeqCst), 0, "second subscriber reuses existing channel");

    map.broadcast("news", "hi");
    assert_eq!(*received.lock().unwrap(), vec!["1:hi", "2:hi"]);

    let rem = removed.clone();
    map.remove_subscriber_with("news", id1, move |_| {
        rem.fetch_add(1, Ordering::SeqCst);
    });
    assert_eq!(removed.load(Ordering::SeqCst), 0);

    let rem = removed.clone();
    map.remove_subscriber_with("news", id2, move |_| {
        rem.fetch_add(1, Ordering::SeqCst);
    });
    assert_eq!(removed.load(Ordering::SeqCst), 1);
}

#[test]
fn inline_async_and_channel_prefix_adapters() {
    let inline = Arc::new(InlineAdapter::new());
    let prefixed = ChannelPrefixAdapter::new("app_prod", inline.clone());

    let seen_raw = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let s1 = seen_raw.clone();
    let raw_id = inline.subscribe("app_prod:room", Arc::new(move |m| s1.lock().unwrap().push(m.to_string())), None);

    let seen_prefixed = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let s2 = seen_prefixed.clone();
    let pref_id = prefixed.subscribe("room", Arc::new(move |m| s2.lock().unwrap().push(m.to_string())), None);

    prefixed.broadcast("room", "hello").unwrap();
    assert_eq!(*seen_raw.lock().unwrap(), vec!["hello"]);
    assert_eq!(*seen_prefixed.lock().unwrap(), vec!["hello"]);

    prefixed.unsubscribe("room", pref_id);
    inline.unsubscribe("app_prod:room", raw_id);

    // Async adapter delivers asynchronously and confirms via on_success.
    let async_adapter = AsyncAdapter::new();
    let (tx, rx) = std::sync::mpsc::channel();
    let (ok_tx, ok_rx) = std::sync::mpsc::channel();
    let sub = async_adapter.subscribe(
        "updates",
        Arc::new(move |m| {
            let _ = tx.send(m.to_string());
        }),
        Some(Box::new(move || {
            let _ = ok_tx.send(());
        })),
    );
    ok_rx.recv_timeout(Duration::from_secs(2)).expect("subscribe confirmed");
    async_adapter.broadcast("updates", "payload").unwrap();
    assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), "payload");
    async_adapter.unsubscribe("updates", sub);
    async_adapter.shutdown();
}

// ---------------------------------------------------------------------------
// Origin forgery protection (`CrossSiteForgeryTest`)
// ---------------------------------------------------------------------------

fn origin_request(origin: &str, host: &str) -> Request {
    let mut req = Request::default();
    req.method = "GET".into();
    req.path = "/cable".into();
    req.headers = vec![("host".into(), host.into()), ("origin".into(), origin.into())];
    req.remote_ip = "127.0.0.1".into();
    req
}

#[test]
fn origin_forgery_protection_matches_rails() {
    let mut cable = Cable::new();
    cable.allow_same_origin_as_host(true).allowed_origin("https://trusted.example");
    let srv = cable.build();

    assert!(srv.allow_request_origin(&origin_request("http://rubyonrails.com", "rubyonrails.com")));
    assert!(!srv.allow_request_origin(&origin_request("http://hax.com", "rubyonrails.com")));
    assert!(srv.allow_request_origin(&origin_request("https://trusted.example", "rubyonrails.com")));

    // Predicate origin matcher (equivalent to Regexp).
    let mut pred_cable = Cable::new();
    pred_cable.allow_same_origin_as_host(false).allowed_origin_matching(|o| o.ends_with(".example.org"));
    let pred_srv = pred_cable.build();
    assert!(pred_srv.allow_request_origin(&origin_request("https://app.example.org", "other.com")));
    assert!(!pred_srv.allow_request_origin(&origin_request("https://hax.com", "other.com")));

    // Disabled protection allows any origin.
    let mut open_cable = Cable::new();
    open_cable.disable_request_forgery_protection(true);
    let open_srv = open_cable.build();
    assert!(open_srv.allow_request_origin(&origin_request("http://anywhere.invalid", "localhost")));
}

// ---------------------------------------------------------------------------
// ConnectionTest & ChannelTest & Broadcast Assertions
// ---------------------------------------------------------------------------

#[test]
fn connection_test_auth_cookies_and_identifiers() {
    let mut t = ConnectionTest::<AuthConnection>::new();
    t.assert_reject_connection();

    let mut t = ConnectionTest::<AuthConnection>::new();
    t.signed_cookie("user_id", "42");
    t.connect().unwrap();
    assert_eq!(t.connection().user_id.as_deref(), Some("42"));
    assert_eq!(t.connection_identifier(), "42");
    t.disconnect();

    let mut t = ConnectionTest::<AuthConnection>::new();
    t.encrypted_cookie("enc_user_id", "99");
    t.connect().unwrap();
    assert_eq!(t.connection_identifier(), "99");

    // Multiple identifiers sort lexicographically by value and join with ":"
    let mut multi = ConnectionTest::<MultiIdConnection>::new();
    multi.param("username", "zoe").param("account", "acme");
    multi.connect().unwrap();
    assert_eq!(multi.connection_identifier(), "acme:zoe");
}

static GLOBAL_CABLE_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[test]
fn channel_test_lifecycle_streams_actions_callbacks_and_timers() {
    let _guard = GLOBAL_CABLE_TEST_LOCK.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    // Ensure TestAdapter is active on global server for broadcast assertions.
    let mut cable = Cable::new();
    cable.adapter(Arc::new(TestAdapter::new()));
    nails::cable::install(cable);
    clear_broadcasts();

    // 1. Subscribe + streams + callbacks + actions + rescue_from
    let mut ch = ChannelTest::<ChatChannel>::new();
    ch.stub_connection_raw("current_user", "42");
    ch.subscribe(json!({ "room_id": 10 }));
    ch.assert_confirmed();
    assert_eq!(ch.channel().events, vec!["before_subscribe", "subscribed", "after_subscribe"]);

    let room = Room { id: 10, name: "General".into(), ..Default::default() };
    ch.assert_has_stream_for(&room);
    ch.assert_has_no_stream("other");

    // Perform action that broadcasts to room
    ChatChannel::assert_broadcast_on(&room, &json!({ "text": "Hello!", "user": "42" }), || {
        ch.perform("speak", json!({ "message": "Hello!" }));
    });
    ChatChannel::assert_broadcasts(&room, 1, || {
        ch.perform("speak", json!({ "message": "Again" }));
    });
    let captured = ChatChannel::capture_broadcasts(&room, || {
        ch.perform("speak", json!({ "message": "Captured" }));
    });
    assert_eq!(captured, vec![json!({ "text": "Captured", "user": "42" })]);
    ChatChannel::assert_broadcasts_count(&room, 3);
    ChatChannel::assert_broadcast_sent(&room, &json!({ "text": "Hello!", "user": "42" }));
    assert_eq!(ChatChannel::broadcasts(&room).len(), 3);
    // Owned String stream names work without a leading `&` too:
    assert_broadcasts_count(ChatChannel::broadcasting_for(&room), 3);

    // Direct transmit & receive fallback & rescue_from
    ch.perform("ping", json!({}));
    assert_eq!(ch.transmissions().last(), Some(&json!({ "type": "pong" })));

    ch.receive(json!({ "hello": "world" }));
    assert_eq!(ch.transmissions().last(), Some(&json!({ "received": { "hello": "world" } })));

    ch.perform("boom", json!({}));
    assert_eq!(ch.transmissions().last(), Some(&json!({ "rescued": true })));

    // Deterministic periodic timer testing (`advance_time`)
    assert_eq!(ch.channel().ticks, 0);
    ch.advance_time(Duration::from_secs(4));
    assert_eq!(ch.channel().ticks, 0);
    ch.advance_time(Duration::from_secs(1));
    assert_eq!(ch.channel().ticks, 1);
    ch.advance_time(Duration::from_secs(12));
    assert_eq!(ch.channel().ticks, 3);
    assert_eq!(ch.transmissions().last(), Some(&json!({ "tick": 3 })));

    // Stopping a single stream and unsubscribing stops timers + runs callbacks
    ch.perform("stop_room", json!({}));
    ch.assert_has_no_stream_for(&room);
    ch.assert_no_streams();

    ch.unsubscribe();
    assert_eq!(ch.channel().events, vec!["before_subscribe", "subscribed", "after_subscribe", "before_unsubscribe", "unsubscribed", "after_unsubscribe"]);
    ch.advance_time(Duration::from_secs(100));
    assert_eq!(ch.channel().ticks, 3, "timer must stop firing after unsubscribe");

    // 2. Rejection in before_subscribe skips subscribed, still runs after_subscribe + unsubscribe cleanup
    let mut rej = ChannelTest::<ChatChannel>::new();
    rej.subscribe(json!({ "deny_before": true }));
    rej.assert_rejected();
    assert!(!rej.is_confirmed());
    assert_eq!(rej.channel().events, vec!["before_subscribe", "after_subscribe", "before_unsubscribe", "unsubscribed", "after_unsubscribe"]);
    assert_eq!(rej.raw_frames().last().unwrap()["type"], "reject_subscription");

    // 3. stream_or_reject_for
    let mut sor = ChannelTest::<StreamOrRejectChannel>::new();
    sor.subscribe(json!({}));
    sor.assert_rejected();

    let mut sor_ok = ChannelTest::<StreamOrRejectChannel>::new();
    sor_ok.subscribe(json!({ "room_id": 5 }));
    sor_ok.assert_confirmed();
    sor_ok.assert_has_stream("stream_or_reject:Room:5");

    // 4. Custom JSON & raw stream callbacks
    let mut custom = ChannelTest::<CustomStreamChannel>::new();
    custom.subscribe_empty();
    custom.assert_confirmed();
    custom.deliver_broadcast("events", &json!({ "n": 21 }));
    custom.deliver_raw_broadcast("raw_events", "plain-text");
    assert_eq!(custom.transmissions(), vec![json!({ "doubled": 42 }), json!({ "raw": "plain-text" })]);

    // 5. Non-block broadcast assertions
    clear_broadcasts();
    assert_no_broadcasts_on("alerts");
    assert_no_broadcasts("alerts", || {});
    assert_broadcasts("alerts", 1, || {
        nails::cable::broadcast("alerts", &json!({ "level": "info" })).unwrap();
    });
    assert_broadcasts_count("alerts", 1);
    assert_broadcast_sent("alerts", &json!({ "level": "info" }));
    assert_broadcast_on("alerts", &json!({ "level": "warn" }), || {
        nails::cable::broadcast("alerts", &json!({ "level": "warn" })).unwrap();
    });
    let cap = capture_broadcasts("alerts", || {
        nails::cable::broadcast("alerts", &json!({ "level": "err" })).unwrap();
    });
    assert_eq!(cap, vec![json!({ "level": "err" })]);

    // 6. Broadcast assertions work transparently when `channel_prefix` is configured.
    let mut prefixed = Cable::new();
    prefixed.adapter(Arc::new(TestAdapter::new())).channel_prefix("myapp_test");
    nails::cable::install(prefixed);
    clear_broadcasts();
    assert_no_broadcasts("alerts", || {});
    assert_broadcasts("alerts", 1, || {
        nails::cable::broadcast("alerts", &json!({ "prefixed": true })).unwrap();
    });
    assert_broadcast_on("alerts", &json!({ "prefixed": 2 }), || {
        nails::cable::broadcast("alerts", &json!({ "prefixed": 2 })).unwrap();
    });
    let prefixed_cap = capture_broadcasts("alerts", || {
        nails::cable::broadcast("alerts", &json!({ "prefixed": 3 })).unwrap();
    });
    assert_eq!(prefixed_cap, vec![json!({ "prefixed": 3 })]);
    clear_broadcasts_for("alerts");
    assert_no_broadcasts_on("alerts");
    ChatChannel::clear_broadcasts(&room);
    ChatChannel::assert_no_broadcasts(&room, || {});
    ChatChannel::assert_no_broadcasts_on(&room);
}

#[test]
fn remote_connections_validates_identifiers() {
    let mut cable = Cable::new();
    cable.connection::<MultiIdConnection>().adapter(Arc::new(TestAdapter::new()));
    let srv = cable.build();

    // Missing `account` identifier fails with InvalidIdentifiers.
    let err = srv.remote_connections().where_id("username", "alice").disconnect(true).unwrap_err();
    assert!(matches!(err, Error::Cable(CableError::InvalidIdentifiers(_))));

    // Providing all declared identifiers broadcasts disconnect to internal channel.
    srv.remote_connections().where_id("username", "alice").and_id("account", "acme").disconnect(false).unwrap();
    let test = srv.pubsub();
    let recorded = test.as_test_adapter().unwrap().broadcasts("action_cable/acme:alice");
    assert_eq!(recorded.len(), 1);
    let parsed: serde_json::Value = serde_json::from_str(&recorded[0]).unwrap();
    assert_eq!(parsed, json!({ "type": "disconnect", "reconnect": false }));
}

// ---------------------------------------------------------------------------
// Live WebSocket End-to-End Tests (`tokio-tungstenite` <-> Axum `cable::router`)
// ---------------------------------------------------------------------------

async fn spawn_ws_server(server: Arc<CableServer>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = router(server);
    tokio::spawn(async move {
        let _ = axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>()).await;
    });
    addr
}

async fn connect_ws(
    addr: SocketAddr,
    path: &str,
    origin: &str,
    extra_headers: &[(&str, &str)],
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let url = format!("ws://{addr}{path}");
    let mut req = url.into_client_request().unwrap();
    req.headers_mut().insert("Origin", origin.parse().unwrap());
    req.headers_mut().insert("Sec-WebSocket-Protocol", "actioncable-v1-json, actioncable-unsupported".parse().unwrap());
    for (k, v) in extra_headers {
        req.headers_mut().insert(tokio_tungstenite::tungstenite::http::header::HeaderName::from_bytes(k.as_bytes()).unwrap(), v.parse().unwrap());
    }
    let (stream, resp) = tokio_tungstenite::connect_async(req).await.expect("websocket handshake");
    assert_eq!(resp.headers().get("sec-websocket-protocol").and_then(|v| v.to_str().ok()), Some("actioncable-v1-json"));
    stream
}

async fn next_json(ws: &mut tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>) -> serde_json::Value {
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(3), ws.next())
            .await
            .expect("timed out waiting for ws frame")
            .expect("ws stream ended")
            .expect("ws read error");
        if let WsMsg::Text(t) = msg {
            return serde_json::from_str(&t).expect("valid json frame");
        }
    }
}

async fn next_non_ping(ws: &mut tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>) -> serde_json::Value {
    loop {
        let f = next_json(ws).await;
        if f.get("type").and_then(|v| v.as_str()) == Some("ping") {
            continue;
        }
        return f;
    }
}

#[derive(Default)]
struct CallbackOrderConnection {
    seen: Vec<String>,
}

impl Connection for CallbackOrderConnection {
    fn before_command(&mut self, cmd: &ClientCommand, _ctx: &mut ConnectionCtx) -> Result<Callback> {
        self.seen.push(format!("before:{}", cmd.command));
        if cmd.command == "message" && cmd.data.as_deref().is_some_and(|d| d.contains("halt_me")) {
            return Ok(Callback::Halt);
        }
        Ok(Callback::Continue)
    }

    fn around_command(&mut self, cmd: &ClientCommand, ctx: &mut ConnectionCtx, next: CommandNext<'_, Self>) -> Result<()> {
        self.seen.push(format!("around_start:{}", cmd.command));
        let res = next.run(self, ctx);
        self.seen.push(format!("around_end:{}", cmd.command));
        res
    }

    fn after_command(&mut self, cmd: &ClientCommand, _ctx: &mut ConnectionCtx) {
        self.seen.push(format!("after:{}", cmd.command));
    }
}

#[derive(Default)]
struct FastTickChannel {
    count: usize,
}

impl Channel for FastTickChannel {
    fn periodic_timers() -> Vec<PeriodicTimer<Self>> {
        vec![PeriodicTimer::<Self>::every(Duration::from_millis(40), |ch, ctx| {
            ch.count += 1;
            ctx.transmit(&json!({ "fast_tick": ch.count }))
        })]
    }
}

#[tokio::test]
async fn live_websocket_end_to_end_protocol_broadcast_remote_disconnect_and_restart() {
    let mut cable = Cable::new();
    cable
        .connection::<AuthConnection>()
        .channel::<ChatChannel>()
        .channel::<FastTickChannel>()
        .adapter(Arc::new(AsyncAdapter::new()))
        .heartbeat_interval(Duration::from_millis(120))
        .health_check_path("/cable/health");
    let srv = cable.build();
    let addr = spawn_ws_server(srv.clone()).await;
    let origin = format!("http://{addr}");

    // 1. Health check endpoint returns 200 OK; non-WS GET to /cable returns 404.
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        s.write_all(b"GET /cable/health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await.unwrap();
        let mut buf = String::new();
        s.read_to_string(&mut buf).await.unwrap();
        assert!(buf.starts_with("HTTP/1.1 200"));

        let mut s2 = tokio::net::TcpStream::connect(addr).await.unwrap();
        s2.write_all(b"GET /cable HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await.unwrap();
        let mut buf2 = String::new();
        s2.read_to_string(&mut buf2).await.unwrap();
        assert!(buf2.starts_with("HTTP/1.1 404"));
        assert!(buf2.contains("Page not found"));
    }

    // 2. Disallowed Origin is rejected with 404 before WebSocket upgrade.
    {
        let mut req = format!("ws://{addr}/cable?user_id=1").into_client_request().unwrap();
        req.headers_mut().insert("Origin", "http://evil.example".parse().unwrap());
        let err = tokio_tungstenite::connect_async(req).await.unwrap_err();
        match err {
            tokio_tungstenite::tungstenite::Error::Http(resp) => assert_eq!(resp.status(), 404),
            other => panic!("expected HTTP 404 rejection, got {other:?}"),
        }
    }

    // 3. Unauthorized connection gets disconnect(reason: "unauthorized", reconnect: false).
    {
        let mut ws = connect_ws(addr, "/cable", &origin, &[]).await;
        let frame = next_json(&mut ws).await;
        assert_eq!(frame, json!({ "type": "disconnect", "reason": "unauthorized", "reconnect": false }));
    }

    // 4. Two authorized clients subscribe to the same room and exchange broadcasts.
    let mut ws1 = connect_ws(addr, "/cable?user_id=alice", &origin, &[]).await;
    assert_eq!(next_json(&mut ws1).await, json!({ "type": "welcome" }));

    let mut ws2 = connect_ws(addr, "/cable?user_id=bob", &origin, &[]).await;
    assert_eq!(next_json(&mut ws2).await, json!({ "type": "welcome" }));

    let id_str = json!({ "channel": "ChatChannel", "room_id": 7 }).to_string();
    let sub_cmd = json!({ "command": "subscribe", "identifier": id_str }).to_string();
    ws1.send(WsMsg::Text(sub_cmd.clone().into())).await.unwrap();
    ws2.send(WsMsg::Text(sub_cmd.into())).await.unwrap();

    // Wait for confirm_subscription (ignoring any interleaved heartbeat ping frames).
    assert_eq!(next_non_ping(&mut ws1).await, json!({ "identifier": id_str, "type": "confirm_subscription" }));
    assert_eq!(next_non_ping(&mut ws2).await, json!({ "identifier": id_str, "type": "confirm_subscription" }));

    // Verify open_connections_statistics sees both live connections & subscriptions.
    let stats = srv.open_connections_statistics();
    assert_eq!(stats.len(), 2);
    assert!(stats.iter().any(|s| s.identifier == "alice" && s.subscriptions.contains(&id_str)));
    assert!(stats.iter().any(|s| s.identifier == "bob" && s.subscriptions.contains(&id_str)));

    // Client 1 speaks; BOTH clients receive the broadcast!
    let msg_cmd = json!({
        "command": "message",
        "identifier": id_str,
        "data": json!({ "action": "speak", "message": "Hi Bob!" }).to_string(),
    })
    .to_string();
    ws1.send(WsMsg::Text(msg_cmd.into())).await.unwrap();

    let expected_msg = json!({ "identifier": id_str, "message": { "text": "Hi Bob!", "user": "alice" } });
    assert_eq!(next_non_ping(&mut ws1).await, expected_msg);
    assert_eq!(next_non_ping(&mut ws2).await, expected_msg);

    // Verify heartbeat ping frame arrives on ws1.
    loop {
        let f = next_json(&mut ws1).await;
        if f.get("type").and_then(|v| v.as_str()) == Some("ping") {
            assert!(f.get("message").and_then(serde_json::Value::as_i64).unwrap_or(0) > 1_700_000_000);
            break;
        }
    }

    // 5. Subscribe to FastTickChannel and verify live periodic timer ticks arrive!
    let tick_id = json!({ "channel": "FastTickChannel" }).to_string();
    ws1.send(WsMsg::Text(json!({ "command": "subscribe", "identifier": tick_id }).to_string().into())).await.unwrap();
    loop {
        let f = next_json(&mut ws1).await;
        if f.get("message").and_then(|m| m.get("fast_tick")).is_some() {
            break;
        }
    }

    // 6. Remote disconnect targets ONLY alice (`ws1`) with `reconnect: false`.
    srv.remote_connections().where_id("current_user", "alice").disconnect(false).unwrap();
    loop {
        let f = next_json(&mut ws1).await;
        if f.get("type").and_then(|v| v.as_str()) == Some("disconnect") {
            assert_eq!(f, json!({ "type": "disconnect", "reason": "remote", "reconnect": false }));
            break;
        }
    }

    // 7. Server restart disconnects remaining client (`ws2`) with `reason: "server_restart", reconnect: true`.
    srv.restart();
    loop {
        let f = next_json(&mut ws2).await;
        if f.get("type").and_then(|v| v.as_str()) == Some("disconnect") {
            assert_eq!(f, json!({ "type": "disconnect", "reason": "server_restart", "reconnect": true }));
            break;
        }
    }
    srv.shutdown();
}

#[tokio::test]
async fn live_connection_before_command_halt_skips_action() {
    let mut cable = Cable::new();
    cable.connection::<CallbackOrderConnection>().channel::<ChatChannel>().adapter(Arc::new(InlineAdapter::new())).heartbeat_interval(Duration::ZERO);
    let srv = cable.build();
    let addr = spawn_ws_server(srv.clone()).await;
    let origin = format!("http://{addr}");

    let mut ws = connect_ws(addr, "/cable", &origin, &[]).await;
    assert_eq!(next_json(&mut ws).await, json!({ "type": "welcome" }));

    let id_str = json!({ "channel": "ChatChannel" }).to_string();
    ws.send(WsMsg::Text(json!({ "command": "subscribe", "identifier": id_str }).to_string().into())).await.unwrap();
    assert_eq!(next_json(&mut ws).await, json!({ "identifier": id_str, "type": "confirm_subscription" }));

    // Halted by before_command -> produces no transmission.
    ws.send(WsMsg::Text(
        json!({
            "command": "message",
            "identifier": id_str,
            "data": json!({ "action": "speak", "message": "halt_me" }).to_string()
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    // Next normal command succeeds immediately, proving halt did not break the connection.
    ws.send(WsMsg::Text(
        json!({
            "command": "message",
            "identifier": id_str,
            "data": json!({ "action": "ping" }).to_string()
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    assert_eq!(next_json(&mut ws).await, json!({ "identifier": id_str, "message": { "type": "pong" } }));

    srv.shutdown();
}

#[derive(Default)]
struct FailingSubscribeChannel;

impl Channel for FailingSubscribeChannel {
    fn subscribed(&mut self, ctx: &mut ChannelCtx) -> Result<()> {
        ctx.stream_from("leaked_room")?;
        if ctx.params().get("fail").and_then(serde_json::Value::as_bool).unwrap_or(false) {
            return Err(Error::Other("subscribed failed after stream_from".into()));
        }
        Ok(())
    }
}

#[tokio::test]
async fn live_failed_subscribed_cleans_up_streams() {
    let mut cable = Cable::new();
    cable.channel::<FailingSubscribeChannel>().adapter(Arc::new(InlineAdapter::new())).heartbeat_interval(Duration::ZERO);
    let srv = cable.build();
    let addr = spawn_ws_server(srv.clone()).await;
    let origin = format!("http://{addr}");

    let mut ws = connect_ws(addr, "/cable", &origin, &[]).await;
    assert_eq!(next_json(&mut ws).await, json!({ "type": "welcome" }));

    // 1. Failing subscribe registers a stream and then returns Err -> stream must be cleaned up.
    let fail_id = json!({ "channel": "FailingSubscribeChannel", "fail": true }).to_string();
    ws.send(WsMsg::Text(json!({ "command": "subscribe", "identifier": fail_id }).to_string().into())).await.unwrap();

    // 2. Now subscribe cleanly on the same connection; once confirmed, broadcast once and ensure
    //    only ONE message arrives (proving the failed subscription did not leak a stream).
    let ok_id = json!({ "channel": "FailingSubscribeChannel", "fail": false }).to_string();
    ws.send(WsMsg::Text(json!({ "command": "subscribe", "identifier": ok_id }).to_string().into())).await.unwrap();
    assert_eq!(next_json(&mut ws).await, json!({ "identifier": ok_id, "type": "confirm_subscription" }));

    srv.broadcast("leaked_room", &json!({ "n": 1 })).unwrap();
    assert_eq!(next_json(&mut ws).await, json!({ "identifier": ok_id, "message": { "n": 1 } }));

    // Ensure no duplicate second frame arrives for `fail_id`.
    let extra = tokio::time::timeout(Duration::from_millis(120), ws.next()).await;
    assert!(extra.is_err(), "leaked stream delivered an unexpected frame: {extra:?}");

    srv.shutdown();
}

static PANIC_DISCONNECTS: AtomicUsize = AtomicUsize::new(0);
static PANIC_UNSUBSCRIBES: AtomicUsize = AtomicUsize::new(0);

#[derive(Default)]
struct PanicTrackingConnection;

impl Connection for PanicTrackingConnection {
    fn disconnect(&mut self, _ctx: &mut ConnectionCtx) {
        PANIC_DISCONNECTS.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Default)]
struct PanicChannel;

impl Channel for PanicChannel {
    fn subscribed(&mut self, ctx: &mut ChannelCtx) -> Result<()> {
        ctx.stream_from("panic_room")?;
        Ok(())
    }

    fn unsubscribed(&mut self, _ctx: &mut ChannelCtx) {
        PANIC_UNSUBSCRIBES.fetch_add(1, Ordering::SeqCst);
    }

    fn perform(&mut self, action: &str, _data: ActionData, ctx: &mut ChannelCtx) -> Result<()> {
        match action {
            "explode" => panic!("deliberate channel panic"),
            "ping" => ctx.transmit(&json!({ "ok": true })),
            _ => Ok(()),
        }
    }
}

#[tokio::test]
async fn live_callback_panic_closes_connection_and_runs_cleanup() {
    PANIC_DISCONNECTS.store(0, Ordering::SeqCst);
    PANIC_UNSUBSCRIBES.store(0, Ordering::SeqCst);

    let mut cable = Cable::new();
    cable.connection::<PanicTrackingConnection>().channel::<PanicChannel>().adapter(Arc::new(InlineAdapter::new())).heartbeat_interval(Duration::ZERO);
    let srv = cable.build();
    let addr = spawn_ws_server(srv.clone()).await;
    let origin = format!("http://{addr}");

    let mut ws = connect_ws(addr, "/cable", &origin, &[]).await;
    assert_eq!(next_json(&mut ws).await, json!({ "type": "welcome" }));

    let id_str = json!({ "channel": "PanicChannel" }).to_string();
    ws.send(WsMsg::Text(json!({ "command": "subscribe", "identifier": id_str }).to_string().into())).await.unwrap();
    assert_eq!(next_json(&mut ws).await, json!({ "identifier": id_str, "type": "confirm_subscription" }));
    assert_eq!(srv.open_connections_statistics().len(), 1);

    // Trigger a panic inside the channel callback.
    ws.send(WsMsg::Text(json!({ "command": "message", "identifier": id_str, "data": json!({ "action": "explode" }).to_string() }).to_string().into()))
        .await
        .unwrap();

    // Wait for the server to close the panicked connection cleanly.
    let closed = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(frame) = ws.next().await {
            if matches!(frame, Ok(WsMsg::Close(_)) | Err(_)) {
                break;
            }
        }
    })
    .await;
    assert!(closed.is_ok(), "panicked connection must close cleanly");

    // Wait briefly for cleanup to finish and verify no zombie connection entry remains.
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while std::time::Instant::now() < deadline {
        if srv.open_connections_statistics().is_empty() && PANIC_UNSUBSCRIBES.load(Ordering::SeqCst) == 1 && PANIC_DISCONNECTS.load(Ordering::SeqCst) == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(srv.open_connections_statistics().is_empty(), "panicked connection must not remain in open_connections_statistics");
    assert_eq!(PANIC_UNSUBSCRIBES.load(Ordering::SeqCst), 1);
    assert_eq!(PANIC_DISCONNECTS.load(Ordering::SeqCst), 1);

    // A new client can still connect and perform actions normally.
    let mut ws2 = connect_ws(addr, "/cable", &origin, &[]).await;
    assert_eq!(next_json(&mut ws2).await, json!({ "type": "welcome" }));
    ws2.send(WsMsg::Text(json!({ "command": "subscribe", "identifier": id_str }).to_string().into())).await.unwrap();
    assert_eq!(next_json(&mut ws2).await, json!({ "identifier": id_str, "type": "confirm_subscription" }));
    ws2.send(WsMsg::Text(json!({ "command": "message", "identifier": id_str, "data": json!({ "action": "ping" }).to_string() }).to_string().into()))
        .await
        .unwrap();
    assert_eq!(next_json(&mut ws2).await, json!({ "identifier": id_str, "message": { "ok": true } }));

    srv.shutdown();
}

static SHUTDOWN_DISCONNECTS: AtomicUsize = AtomicUsize::new(0);
static SHUTDOWN_UNSUBSCRIBES: AtomicUsize = AtomicUsize::new(0);

#[derive(Default)]
struct SlowCleanupConnection;

impl Connection for SlowCleanupConnection {
    fn disconnect(&mut self, _ctx: &mut ConnectionCtx) {
        SHUTDOWN_DISCONNECTS.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Default)]
struct SlowCleanupChannel;

impl Channel for SlowCleanupChannel {
    fn subscribed(&mut self, ctx: &mut ChannelCtx) -> Result<()> {
        ctx.stream_from("restart_room")?;
        Ok(())
    }

    fn unsubscribed(&mut self, _ctx: &mut ChannelCtx) {
        std::thread::sleep(Duration::from_millis(40));
        SHUTDOWN_UNSUBSCRIBES.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_restart_recovers_async_adapter_and_shutdown_waits_for_cleanup() {
    SHUTDOWN_DISCONNECTS.store(0, Ordering::SeqCst);
    SHUTDOWN_UNSUBSCRIBES.store(0, Ordering::SeqCst);

    let mut cable = Cable::new();
    cable.connection::<SlowCleanupConnection>().channel::<SlowCleanupChannel>().adapter(Arc::new(AsyncAdapter::new())).heartbeat_interval(Duration::ZERO);
    let srv = cable.build();
    let addr = spawn_ws_server(srv.clone()).await;
    let origin = format!("http://{addr}");

    let id_str = json!({ "channel": "SlowCleanupChannel" }).to_string();
    let sub_cmd = json!({ "command": "subscribe", "identifier": id_str }).to_string();

    // 1. Client 1 connects, subscribes, then server restarts.
    let mut ws1 = connect_ws(addr, "/cable", &origin, &[]).await;
    assert_eq!(next_json(&mut ws1).await, json!({ "type": "welcome" }));
    ws1.send(WsMsg::Text(sub_cmd.clone().into())).await.unwrap();
    assert_eq!(next_json(&mut ws1).await, json!({ "identifier": id_str, "type": "confirm_subscription" }));

    srv.restart();
    assert_eq!(next_json(&mut ws1).await, json!({ "type": "disconnect", "reason": "server_restart", "reconnect": true }));

    // 2. Client 2 connects AFTER restart on the same AsyncAdapter and receives broadcasts.
    let mut ws2 = connect_ws(addr, "/cable", &origin, &[]).await;
    assert_eq!(next_json(&mut ws2).await, json!({ "type": "welcome" }));
    ws2.send(WsMsg::Text(sub_cmd.into())).await.unwrap();
    assert_eq!(next_json(&mut ws2).await, json!({ "identifier": id_str, "type": "confirm_subscription" }));

    srv.broadcast("restart_room", &json!({ "after_restart": true })).unwrap();
    assert_eq!(next_json(&mut ws2).await, json!({ "identifier": id_str, "message": { "after_restart": true } }));

    // 3. Shutdown must wait until ws2's slow unsubscribed + disconnect callbacks finish.
    let srv_for_shutdown = srv.clone();
    tokio::task::spawn_blocking(move || srv_for_shutdown.shutdown()).await.unwrap();
    assert!(SHUTDOWN_UNSUBSCRIBES.load(Ordering::SeqCst) >= 2, "shutdown returned before unsubscribed finished");
    assert!(SHUTDOWN_DISCONNECTS.load(Ordering::SeqCst) >= 2, "shutdown returned before disconnect finished");
}

#[derive(Default)]
struct StatefulStreamChannel {
    seen: usize,
}

impl Channel for StatefulStreamChannel {
    fn subscribed(&mut self, ctx: &mut ChannelCtx) -> Result<()> {
        ctx.stream_from_json_with::<Self>("counter", |ch, msg, ctx| {
            if msg.get("fail").and_then(serde_json::Value::as_bool).unwrap_or(false) {
                return Err(Error::Other("stream boom".into()));
            }
            ch.seen += 1;
            ctx.transmit(&json!({ "seen": ch.seen, "val": msg["v"] }))
        })
    }

    fn rescue_from(&mut self, _err: Error, ctx: &mut ChannelCtx) -> Result<()> {
        ctx.transmit(&json!({ "rescued_stream": true }))
    }
}

#[test]
fn stateful_custom_stream_mutates_channel_and_rescues_errors() {
    let mut ch = ChannelTest::<StatefulStreamChannel>::new();
    ch.subscribe_empty();
    ch.assert_confirmed();

    ch.deliver_broadcast("counter", &json!({ "v": "a" }));
    ch.deliver_broadcast("counter", &json!({ "v": "b" }));
    ch.deliver_broadcast("counter", &json!({ "fail": true }));

    assert_eq!(ch.channel().seen, 2);
    assert_eq!(ch.transmissions(), vec![json!({ "seen": 1, "val": "a" }), json!({ "seen": 2, "val": "b" }), json!({ "rescued_stream": true })]);
}

#[test]
fn dev_localhost_origin_default_and_dynamic_log_tags() {
    let dev = Cable::new().build_for_env(std::path::Path::new("."), "development", false).unwrap();
    let prod = Cable::new().build_for_env(std::path::Path::new("."), "production", false).unwrap();

    let mut req = Request::default();
    req.headers.push(("host".into(), "localhost:3000".into()));
    req.headers.push(("origin".into(), "http://localhost:5173".into()));
    assert!(dev.allow_request_origin(&req), "development should allow http://localhost:<port>");
    assert!(!prod.allow_request_origin(&req), "production must not auto-allow cross-port localhost");

    let mut bad = Request::default();
    bad.headers.push(("host".into(), "localhost:3000".into()));
    bad.headers.push(("origin".into(), "http://localhost:abc".into()));
    assert!(!dev.allow_request_origin(&bad));

    let mut tagged = Cable::new();
    tagged.log_tag("ActionCable").log_tag("ActionCable").log_tag_fn(|r| r.header("x-tenant").map(|t| format!("tenant:{t}")));
    let srv = tagged.build();
    let mut req_t = Request::default();
    req_t.headers.push(("x-tenant".into(), "acme".into()));
    assert_eq!(srv.resolve_log_tags(&req_t), vec!["ActionCable".to_string(), "tenant:acme".to_string()]);
}

#[derive(Default)]
struct ImperativeCloseConnection;

impl Connection for ImperativeCloseConnection {
    fn connect(&mut self, ctx: &mut ConnectionCtx) -> Result<()> {
        ctx.transmit(&json!({ "notice": "maintenance" }))?;
        ctx.close(Some("maintenance"), false);
        Ok(())
    }
}

#[test]
fn connection_test_records_transmissions_and_imperative_close() {
    let mut t = ConnectionTest::<ImperativeCloseConnection>::new();
    t.connect().unwrap();
    assert!(t.is_closed());
    assert_eq!(t.transmissions(), vec![json!({ "notice": "maintenance" }), json!({ "type": "disconnect", "reason": "maintenance", "reconnect": false })]);
}

#[tokio::test]
async fn live_custom_health_check_imperative_close_and_stateful_stream() {
    // 1. Custom health_check_handler + imperative ConnectionCtx::close
    let mut cable = Cable::new();
    cable
        .connection::<ImperativeCloseConnection>()
        .adapter(Arc::new(InlineAdapter::new()))
        .heartbeat_interval(Duration::ZERO)
        .health_check_path("/cable/health")
        .health_check_handler(|_| nails::Response::text(200, "cable-healthy"));
    let srv = cable.build();
    let addr = spawn_ws_server(srv.clone()).await;
    let origin = format!("http://{addr}");

    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        s.write_all(b"GET /cable/health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await.unwrap();
        let mut buf = String::new();
        s.read_to_string(&mut buf).await.unwrap();
        assert!(buf.starts_with("HTTP/1.1 200"));
        assert!(buf.contains("cable-healthy"));
    }

    {
        let mut ws = connect_ws(addr, "/cable", &origin, &[]).await;
        // Both the queued notice frame AND the disconnect frame must arrive in order (never welcome).
        assert_eq!(next_json(&mut ws).await, json!({ "notice": "maintenance" }));
        assert_eq!(next_json(&mut ws).await, json!({ "type": "disconnect", "reason": "maintenance", "reconnect": false }));
    }
    srv.shutdown();

    // 2. Stateful custom stream over live WebSocket
    let mut cable2 = Cable::new();
    cable2.channel::<StatefulStreamChannel>().adapter(Arc::new(InlineAdapter::new())).heartbeat_interval(Duration::ZERO);
    let srv2 = cable2.build();
    let addr2 = spawn_ws_server(srv2.clone()).await;
    let origin2 = format!("http://{addr2}");

    let mut ws = connect_ws(addr2, "/cable", &origin2, &[]).await;
    assert_eq!(next_json(&mut ws).await, json!({ "type": "welcome" }));
    let id = json!({ "channel": "StatefulStreamChannel" }).to_string();
    ws.send(WsMsg::Text(json!({ "command": "subscribe", "identifier": id }).to_string().into())).await.unwrap();
    assert_eq!(next_json(&mut ws).await, json!({ "identifier": id, "type": "confirm_subscription" }));

    srv2.broadcast("counter", &json!({ "v": "first" })).unwrap();
    srv2.broadcast("counter", &json!({ "v": "second" })).unwrap();
    assert_eq!(next_json(&mut ws).await, json!({ "identifier": id, "message": { "seen": 1, "val": "first" } }));
    assert_eq!(next_json(&mut ws).await, json!({ "identifier": id, "message": { "seen": 2, "val": "second" } }));

    srv2.shutdown();
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct DemoCurrent {
    user_name: String,
}

impl DemoCurrent {
    fn user<C: HasCurrent + ?Sized>(ctx: &C) -> Option<&str> {
        ctx.current::<DemoCurrent>().map(|c| c.user_name.as_str())
    }
}

#[derive(Default)]
struct CurrentSyncConnection;

impl Connection for CurrentSyncConnection {
    fn connect(&mut self, ctx: &mut ConnectionCtx) -> Result<()> {
        ctx.set_current(DemoCurrent { user_name: "alice".into() });
        assert_eq!(DemoCurrent::user(ctx), Some("alice"));
        Ok(())
    }

    fn before_command(&mut self, cmd: &ClientCommand, ctx: &mut ConnectionCtx) -> Result<Callback> {
        if cmd.data.as_deref().is_some_and(|d| d.contains("promote")) {
            ctx.set_current(DemoCurrent { user_name: "alice_admin".into() });
        }
        Ok(Callback::Continue)
    }
}

#[derive(Default)]
struct CurrentUserChannel;

impl Channel for CurrentUserChannel {
    fn perform(&mut self, action: &str, _data: ActionData, ctx: &mut ChannelCtx) -> Result<()> {
        if action == "whoami" || action == "promote" {
            let who = DemoCurrent::user(ctx).unwrap_or("none");
            ctx.transmit(&json!({ "user": who }))?;
        }
        Ok(())
    }
}

#[tokio::test]
async fn has_current_works_in_connections_channels_before_command_sync_and_tests() {
    // 1. Unit test with ChannelTest::stub_current
    let mut ch = ChannelTest::<CurrentUserChannel>::new();
    ch.stub_current(DemoCurrent { user_name: "stubbed_bob".into() });
    ch.subscribe_empty();
    ch.assert_confirmed();
    ch.perform("whoami", json!({}));
    assert_eq!(ch.transmissions(), vec![json!({ "user": "stubbed_bob" })]);

    // 2. Live WebSocket: Current set in connect(), then updated mid-connection in before_command()
    let mut cable = Cable::new();
    cable.connection::<CurrentSyncConnection>().channel::<CurrentUserChannel>().adapter(Arc::new(InlineAdapter::new())).heartbeat_interval(Duration::ZERO);
    let srv = cable.build();
    let addr = spawn_ws_server(srv.clone()).await;
    let origin = format!("http://{addr}");

    let mut ws = connect_ws(addr, "/cable", &origin, &[]).await;
    assert_eq!(next_json(&mut ws).await, json!({ "type": "welcome" }));

    let id = json!({ "channel": "CurrentUserChannel" }).to_string();
    ws.send(WsMsg::Text(json!({ "command": "subscribe", "identifier": id }).to_string().into())).await.unwrap();
    assert_eq!(next_json(&mut ws).await, json!({ "identifier": id, "type": "confirm_subscription" }));

    // Reads Current set during Connection::connect
    ws.send(WsMsg::Text(json!({ "command": "message", "identifier": id, "data": json!({ "action": "whoami" }).to_string() }).to_string().into()))
        .await
        .unwrap();
    assert_eq!(next_json(&mut ws).await, json!({ "identifier": id, "message": { "user": "alice" } }));

    // before_command updates Current -> already-subscribed channel immediately sees "alice_admin"
    ws.send(WsMsg::Text(json!({ "command": "message", "identifier": id, "data": json!({ "action": "promote" }).to_string() }).to_string().into()))
        .await
        .unwrap();
    assert_eq!(next_json(&mut ws).await, json!({ "identifier": id, "message": { "user": "alice_admin" } }));

    srv.shutdown();
}

#[tokio::test]
async fn max_message_size_rejects_oversized_websocket_frames() {
    let mut cable = Cable::new();
    cable.channel::<ChatChannel>().adapter(Arc::new(InlineAdapter::new())).heartbeat_interval(Duration::ZERO).max_message_size(256);
    let srv = cable.build();
    let addr = spawn_ws_server(srv.clone()).await;
    let origin = format!("http://{addr}");

    let mut ws = connect_ws(addr, "/cable", &origin, &[]).await;
    assert_eq!(next_json(&mut ws).await, json!({ "type": "welcome" }));

    let oversized = "x".repeat(1024);
    let _ = ws.send(WsMsg::Text(oversized.into())).await;

    // Server must close/reject the connection after receiving an oversized frame.
    let closed = tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(msg) = ws.next().await {
            match msg {
                Ok(WsMsg::Close(_)) | Err(_) => return true,
                Ok(_) => {}
            }
        }
        true
    })
    .await
    .unwrap_or(false);
    assert!(closed, "oversized WebSocket frame should terminate the connection");

    srv.shutdown();
}

#[tokio::test]
async fn shutdown_flushes_server_restart_disconnect_frame_before_returning() {
    let mut cable = Cable::new();
    cable.channel::<ChatChannel>().adapter(Arc::new(InlineAdapter::new())).heartbeat_interval(Duration::ZERO);
    let srv = cable.build();
    let addr = spawn_ws_server(srv.clone()).await;
    let origin = format!("http://{addr}");

    let mut ws = connect_ws(addr, "/cable", &origin, &[]).await;
    assert_eq!(next_json(&mut ws).await, json!({ "type": "welcome" }));

    let srv_shutdown = srv.clone();
    let shutdown_task = tokio::task::spawn_blocking(move || srv_shutdown.shutdown());

    let disconnect = next_json(&mut ws).await;
    assert_eq!(disconnect, json!({ "type": "disconnect", "reason": "server_restart", "reconnect": true }));
    shutdown_task.await.unwrap();
}

#[derive(serde::Deserialize)]
struct SpeakPayload {
    body: String,
    priority: i64,
}

#[derive(Default)]
struct MacroChatChannel {
    room_id: i64,
    rescued_errors: Vec<String>,
}

#[derive(serde::Deserialize)]
struct SubParams {
    room: SubRoom,
}

#[derive(serde::Deserialize)]
struct SubRoom {
    id: i64,
}

#[nails::channel(name = "Macro::ChatChannel")]
impl MacroChatChannel {
    fn subscribed(&mut self, ctx: &mut ChannelCtx) -> Result<()> {
        let parsed: SubParams = ctx.parse_params()?;
        let params = ctx.to_params();
        assert_eq!(params.get("room[id]").and_then(|s| s.parse::<i64>().ok()), Some(parsed.room.id));
        assert_eq!(ctx.param_bool("verbose"), Some(true));
        self.room_id = parsed.room.id;
        ctx.stream_from(format!("macro_room_{}", self.room_id))
    }

    pub fn ping(&mut self, ctx: &mut ChannelCtx) -> Result<()> {
        ctx.transmit(&json!({ "pong": self.room_id }))
    }

    pub fn speak(&mut self, input: SpeakPayload, ctx: &mut ChannelCtx) -> Result<()> {
        ctx.transmit(&json!({ "body": input.body, "priority": input.priority }))
    }

    pub fn inspect_data(&mut self, data: ActionData, ctx: &mut ChannelCtx) -> Result<()> {
        ctx.transmit(&json!({
            "text": data.str("text"),
            "count": data.i64("count"),
            "loud": data.bool("loud"),
            "score": data.f64("score"),
            "title": data.to_params().get("note[title]").map(str::to_string),
        }))
    }

    pub fn create_post(&mut self, params: nails::Params, ctx: &mut ChannelCtx) -> Result<()> {
        let nested = params.require("post")?;
        ctx.transmit(&json!({ "title": nested.get("title") }))
    }

    pub fn raw_json(&mut self, data: nails::Json, ctx: &mut ChannelCtx) -> Result<()> {
        ctx.transmit(&json!({ "keys": data.as_object().map_or(0, serde_json::Map::len) }))
    }

    #[cfg(any())]
    pub fn disabled_action(&mut self, _ctx: &mut ChannelCtx) -> Result<()> {
        Ok(())
    }

    /// Public non-action getter stays inherent and is not callable over WebSocket.
    pub fn current_room_id(&self) -> i64 {
        self.room_id
    }

    /// Private helper is never exposed as a client-callable action.
    fn secret_helper(&mut self, ctx: &mut ChannelCtx) -> Result<()> {
        ctx.transmit(&json!({ "leaked": true }))
    }

    fn rescue_from(&mut self, err: Error, _ctx: &mut ChannelCtx) -> Result<()> {
        self.rescued_errors.push(err.to_string());
        Ok(())
    }
}

#[test]
fn channel_macro_dispatches_typed_action_data_params_json_and_hides_private_helpers() {
    assert_eq!(MacroChatChannel::name(), "Macro::ChatChannel");
    assert_eq!(MacroChatChannel::channel_name(), "macro:chat");

    let mut ch = ChannelTest::<MacroChatChannel>::new();
    ch.subscribe(json!({ "room": { "id": 42 }, "verbose": true }));
    ch.assert_confirmed();
    assert_eq!(ch.channel().current_room_id(), 42);
    ch.assert_has_stream("macro_room_42");

    // 2-arg action (no payload)
    ch.perform_empty("ping");
    // Typed serde::Deserialize struct action
    ch.perform("speak", json!({ "body": "hello", "priority": 2 }));
    // ActionData helpers + to_params()
    ch.perform("inspect_data", json!({ "text": "yo", "count": "7", "loud": true, "score": 3.5, "note": { "title": "memo" } }));
    // Automatic Params flattening
    ch.perform("create_post", json!({ "post": { "title": "Rails parity" } }));
    // Raw Json value
    ch.perform("raw_json", json!({ "a": 1, "b": 2 }));

    // Private helper & non-action getter must NOT be callable by clients
    ch.perform_empty("secret_helper");
    ch.perform_empty("current_room_id");

    // Invalid payload for typed Deserialize struct routes to rescue_from as MalformedCommand
    ch.perform("speak", json!({ "body": "missing priority" }));
    assert_eq!(ch.channel().rescued_errors.len(), 1);
    assert!(ch.channel().rescued_errors[0].contains("priority"), "unexpected error: {:?}", ch.channel().rescued_errors);

    // Ensure secret_helper is still callable from Rust if needed, without compiler dead_code warning
    let _ = MacroChatChannel::secret_helper;

    assert_eq!(
        ch.transmissions(),
        vec![
            json!({ "pong": 42 }),
            json!({ "body": "hello", "priority": 2 }),
            json!({ "text": "yo", "count": 7, "loud": true, "score": 3.5, "title": "memo" }),
            json!({ "title": "Rails parity" }),
            // Note: raw_json receives the command object including `"action": "raw_json"`
            json!({ "keys": 3 }),
        ]
    );
}

#[derive(Default)]
struct GuardedPeriodicChannel {
    events: Vec<&'static str>,
    heartbeats: usize,
    fast_ticks: usize,
}

#[nails::channel]
impl GuardedPeriodicChannel {
    fn before_subscribe(&mut self, ctx: &mut ChannelCtx) -> Result<()> {
        if ctx.param_bool("deny_before") == Some(true) {
            return Err(ctx.reject_subscription());
        }
        self.events.push("before_subscribe");
        Ok(())
    }

    fn subscribed(&mut self, ctx: &mut ChannelCtx) -> Result<()> {
        ctx.stream_from("guarded_temp")?;
        let user = DemoCurrent::user(ctx).ok_or_else(|| ctx.reject_subscription())?;
        let room_id = ctx.param_i64("room_id").ok_or_else(|| ctx.reject_subscription())?;
        self.events.push("subscribed");
        ctx.stream_from(format!("guarded_{user}_{room_id}"))
    }

    fn after_subscribe(&mut self, ctx: &mut ChannelCtx) {
        self.events.push(if ctx.is_rejected() { "after_subscribe_rejected" } else { "after_subscribe_ok" });
    }

    #[periodically(every = "5s")]
    fn heartbeat(&mut self, ctx: &mut ChannelCtx) -> Result<()> {
        self.heartbeats += 1;
        ctx.transmit(&json!({ "heartbeat": self.heartbeats }))
    }

    #[periodically(every = Duration::from_millis(500))]
    fn fast_tick(&mut self, _ctx: &mut ChannelCtx) -> Result<()> {
        self.fast_ticks += 1;
        Ok(())
    }

    #[cfg(any())]
    #[periodically(every = "1s")]
    fn disabled_timer(&mut self, _ctx: &mut ChannelCtx) -> Result<()> {
        Ok(())
    }
}

#[test]
fn reject_subscription_supports_question_mark_and_periodically_attribute_fires_timers() {
    // 1. Rejection in before_subscribe via `?` skips subscribed, runs after_subscribe, and sends rejection.
    let mut ch = ChannelTest::<GuardedPeriodicChannel>::new();
    ch.subscribe(json!({ "deny_before": true }));
    ch.assert_rejected();
    assert_eq!(ch.channel().events, vec!["after_subscribe_rejected"]);

    // 2. Rejection in subscribed via `.ok_or_else(|| ctx.reject_subscription())?` cleans up streams started earlier.
    let mut ch = ChannelTest::<GuardedPeriodicChannel>::new();
    ch.subscribe(json!({ "room_id": 9 })); // missing DemoCurrent
    ch.assert_rejected();
    assert_eq!(ch.channel().events, vec!["before_subscribe", "after_subscribe_rejected"]);
    assert!(ch.ctx().stream_names().is_empty(), "streams started before rejection must be stopped");

    // 3. Valid subscription confirms and fires both `#[periodically(...)]` timers while keeping them private.
    let mut ch = ChannelTest::<GuardedPeriodicChannel>::new();
    ch.stub_current(DemoCurrent { user_name: "alice".into() });
    ch.subscribe(json!({ "room_id": 9 }));
    ch.assert_confirmed();
    ch.assert_has_stream("guarded_alice_9");
    assert_eq!(ch.channel().events, vec!["before_subscribe", "subscribed", "after_subscribe_ok"]);

    // Clients cannot directly invoke private `#[periodically]` methods as actions.
    ch.perform_empty("heartbeat");
    assert_eq!(ch.channel().heartbeats, 0);

    ch.advance_time(Duration::from_secs(5));
    assert_eq!(ch.channel().heartbeats, 1);
    assert_eq!(ch.channel().fast_ticks, 10);
    assert_eq!(ch.transmissions(), vec![json!({ "heartbeat": 1 })]);
}

#[derive(serde::Deserialize)]
struct PinPayload {
    #[allow(dead_code)]
    pin: u64,
}

#[test]
fn action_data_parse_redacts_input_values_on_type_mismatch() {
    let bad = ActionData(json!({ "pin": "secret_123456" }));
    let err = bad.parse::<PinPayload>().err().expect("expected parse error").to_string();
    assert!(!err.contains("secret_123456"), "parse error must not leak raw input values: {err}");

    let missing = ActionData(json!({}));
    let err_missing = missing.parse::<PinPayload>().err().expect("expected missing field error").to_string();
    assert!(err_missing.contains("pin"), "missing field name should still be reported: {err_missing}");
}

/// Deferred-ack adapter that holds `on_success` callbacks until manually flushed
/// (and drops canceled callbacks on `unsubscribe`, mirroring `CommandListener`).
struct DeferredAckAdapter {
    subs: SubscriberMap,
    pending: std::sync::Mutex<Vec<(String, nails::cable::SubscriptionId, nails::cable::SuccessCallback)>>,
}

impl DeferredAckAdapter {
    fn new() -> Self {
        Self { subs: SubscriberMap::new(), pending: std::sync::Mutex::new(Vec::new()) }
    }

    fn flush_acks(&self) {
        let ready: Vec<_> = std::mem::take(&mut *self.pending.lock().unwrap());
        for (_, _, cb) in ready {
            cb();
        }
    }
}

impl SubscriptionAdapter for DeferredAckAdapter {
    fn name(&self) -> &'static str {
        "deferred_ack"
    }

    fn broadcast(&self, channel: &str, payload: &str) -> Result<()> {
        self.subs.broadcast(channel, payload);
        Ok(())
    }

    fn subscribe(
        &self,
        channel: &str,
        callback: nails::cable::MessageCallback,
        on_success: Option<nails::cable::SuccessCallback>,
    ) -> nails::cable::SubscriptionId {
        let id = self.subs.add_subscriber(channel, callback, None);
        if let Some(cb) = on_success {
            self.pending.lock().unwrap().push((channel.to_string(), id, cb));
        }
        id
    }

    fn unsubscribe(&self, channel: &str, id: nails::cable::SubscriptionId) {
        let discarded: Vec<_> = {
            let mut guard = self.pending.lock().unwrap();
            let mut removed = Vec::new();
            let mut kept = Vec::new();
            for item in guard.drain(..) {
                if item.0 == channel && item.1 == id {
                    removed.push(item);
                } else {
                    kept.push(item);
                }
            }
            *guard = kept;
            removed
        };
        drop(discarded);
        self.subs.remove_subscriber(channel, id);
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[derive(Default)]
struct ReplacePendingStreamChannel;

#[nails::channel]
impl ReplacePendingStreamChannel {
    fn subscribed(&mut self, ctx: &mut ChannelCtx) -> Result<()> {
        // Subscribe twice to the same stream and also subscribe+stop another before acks arrive.
        ctx.stream_from("ephemeral")?;
        ctx.stop_stream_from("ephemeral");
        ctx.stream_from("replaced")?;
        ctx.stream_from("replaced")?;
        Ok(())
    }
}

#[tokio::test]
async fn replacing_or_stopping_pending_stream_before_ack_still_confirms_subscription() {
    let adapter = Arc::new(DeferredAckAdapter::new());
    let mut cable = Cable::new();
    cable.channel::<ReplacePendingStreamChannel>().adapter(adapter.clone()).heartbeat_interval(Duration::ZERO);
    let srv = cable.build();
    let addr = spawn_ws_server(srv.clone()).await;
    let origin = format!("http://{addr}");

    let mut ws = connect_ws(addr, "/cable", &origin, &[]).await;
    assert_eq!(next_json(&mut ws).await, json!({ "type": "welcome" }));

    let id = json!({ "channel": "ReplacePendingStreamChannel" }).to_string();
    ws.send(WsMsg::Text(json!({ "command": "subscribe", "identifier": id }).to_string().into())).await.unwrap();

    // Wait briefly until the surviving stream's pending ack is registered, confirming no premature confirmation.
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while std::time::Instant::now() < deadline {
        if !adapter.pending.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(adapter.pending.lock().unwrap().len(), 1, "only the surviving replacement stream should remain pending");
    assert!(tokio::time::timeout(Duration::from_millis(50), ws.next()).await.is_err(), "confirmation must wait for surviving stream ack");

    // Flushing the surviving stream's ack must now send `confirm_subscription`.
    adapter.flush_acks();
    assert_eq!(next_json(&mut ws).await, json!({ "identifier": id, "type": "confirm_subscription" }));

    srv.shutdown();
}

#[test]
fn test_transaction_drop_clears_thread_bucket_without_wiping_shared_bucket() {
    let _g = GLOBAL_CABLE_TEST_LOCK.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    nails::log_to_file(dir.path().join("test.log"));
    // Boot the test app once so its TestAdapter is installed before recording the shared broadcast.
    {
        let _boot = nails::testing::setup(|| nails::Application::new("tx_bucket_test"));
    }
    clear_broadcasts();

    // Record a broadcast in the shared (non-transactional) bucket.
    nails::cable::broadcast("shared_stream", &json!({ "shared": true })).unwrap();
    assert_broadcasts_count("shared_stream", 1);

    // Run a transactional test scope on this thread that records its own thread-bucket broadcast.
    {
        let _tx = nails::testing::setup(|| nails::Application::new("tx_bucket_test"));
        nails::cable::broadcast("thread_stream", &json!({ "scoped": 1 })).unwrap();
        assert_broadcasts_count("thread_stream", 1);
    }

    // Shared bucket must still contain its broadcast.
    assert_broadcasts_count("shared_stream", 1);

    // Next transactional scope on the SAME thread must start with a clean thread bucket.
    {
        let _tx = nails::testing::setup(|| nails::Application::new("tx_bucket_test"));
        assert_no_broadcasts_on("thread_stream");
    }

    clear_broadcasts();
}

#[derive(Default)]
struct TransientErrorConnection;

impl Connection for TransientErrorConnection {
    fn connect(&mut self, _ctx: &mut ConnectionCtx) -> Result<()> {
        Err(Error::Database("simulated transient DB blip".into()))
    }
}

#[tokio::test]
async fn transient_connect_error_closes_with_reconnect_true() {
    let mut cable = Cable::new();
    cable.connection::<TransientErrorConnection>().adapter(Arc::new(InlineAdapter::new())).heartbeat_interval(Duration::ZERO);
    let srv = cable.build();
    let addr = spawn_ws_server(srv.clone()).await;
    let origin = format!("http://{addr}");

    let mut ws = connect_ws(addr, "/cable", &origin, &[]).await;
    assert_eq!(next_json(&mut ws).await, json!({ "type": "disconnect", "reason": null, "reconnect": true }));
    srv.shutdown();
}
