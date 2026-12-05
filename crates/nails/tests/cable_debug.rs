//! Integration test for opt-in Action Cable debug logging (`Cable::debug(true)`).
//!
//! Kept in its own test binary so `nails::log_to_file` (process-global `OnceLock`)
//! captures only this test's logs without racing with other integration suites.

use std::any::Any;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use nails::cable::{InlineAdapter, MessageCallback, SubscriptionAdapter, SubscriptionId, SuccessCallback};
use nails::prelude::*;
use tokio_tungstenite::tungstenite::Message as WsMsg;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

#[derive(Default)]
struct DebugRoomChannel;

#[nails::channel]
impl DebugRoomChannel {
    fn subscribed(&mut self, ctx: &mut ChannelCtx) -> Result<()> {
        let Some(room) = ctx.param_str("room") else {
            return Err(ctx.reject_subscription());
        };
        if room == "forbidden" {
            return Err(ctx.reject_subscription());
        }
        ctx.stream_from(room)
    }

    pub fn echo(&mut self, data: ActionData, ctx: &mut ChannelCtx) -> Result<()> {
        ctx.transmit(&json!({ "echoed": data.str("secret").unwrap_or("") }))
    }
}

struct FailingAdapter;

impl SubscriptionAdapter for FailingAdapter {
    fn name(&self) -> &'static str {
        "failing"
    }

    fn broadcast(&self, _channel: &str, _payload: &str) -> Result<()> {
        Err(Error::Cable(CableError::Adapter("simulated adapter outage".into())))
    }

    fn subscribe(&self, _channel: &str, _callback: MessageCallback, on_success: Option<SuccessCallback>) -> SubscriptionId {
        if let Some(cb) = on_success {
            cb();
        }
        SubscriptionId::next()
    }

    fn unsubscribe(&self, _channel: &str, _id: SubscriptionId) {}

    fn as_any(&self) -> &dyn Any {
        self
    }
}

async fn next_json(ws: &mut tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>) -> Json {
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(5), ws.next()).await.expect("ws frame timeout").expect("ws stream open").expect("ws frame ok");
        if let WsMsg::Text(t) = msg {
            return serde_json::from_str(&t).expect("valid json frame");
        }
    }
}

async fn connect_ws(addr: std::net::SocketAddr, origin: &str) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let mut req = format!("ws://{addr}/cable").into_client_request().unwrap();
    req.headers_mut().insert("Origin", origin.parse().unwrap());
    req.headers_mut().insert("Sec-WebSocket-Protocol", "actioncable-v1-json".parse().unwrap());
    let (stream, _) = tokio_tungstenite::connect_async(req).await.expect("websocket handshake");
    stream
}

#[tokio::test]
async fn cable_debug_logs_subscriptions_adapter_outcomes_and_socket_counts_without_bodies() {
    let dir = tempfile::tempdir().unwrap();
    let log_path = dir.path().join("cable_debug.log");
    nails::log_to_file(&log_path);

    let mut cable = Cable::new();
    cable.channel::<DebugRoomChannel>().adapter(Arc::new(InlineAdapter::new())).heartbeat_interval(Duration::ZERO).debug(true);
    let srv = cable.build();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv_for_task = srv.clone();
    tokio::spawn(async move {
        let _ = nails::cable::serve_on(listener, srv_for_task).await;
    });
    let origin = format!("http://{addr}");

    let mut ws1 = connect_ws(addr, &origin).await;
    let mut ws2 = connect_ws(addr, &origin).await;
    assert_eq!(next_json(&mut ws1).await["type"], "welcome");
    assert_eq!(next_json(&mut ws2).await["type"], "welcome");

    // Subscribe both sockets to the same stream.
    let id = json!({ "channel": "DebugRoomChannel", "room": "debug_room_1" }).to_string();
    let sub_cmd = json!({ "command": "subscribe", "identifier": id }).to_string();
    ws1.send(WsMsg::Text(sub_cmd.clone().into())).await.unwrap();
    ws2.send(WsMsg::Text(sub_cmd.into())).await.unwrap();
    assert_eq!(next_json(&mut ws1).await["type"], "confirm_subscription");
    assert_eq!(next_json(&mut ws2).await["type"], "confirm_subscription");

    // Rejected subscription.
    let forbidden_id = json!({ "channel": "DebugRoomChannel", "room": "forbidden" }).to_string();
    ws1.send(WsMsg::Text(json!({ "command": "subscribe", "identifier": forbidden_id }).to_string().into())).await.unwrap();
    assert_eq!(next_json(&mut ws1).await["type"], "reject_subscription");

    // Successful broadcast with a secret body.
    let secret_broadcast = "TOP_SECRET_MESSAGE_BODY_XYZ";
    srv.broadcast("debug_room_1", &json!({ "body": secret_broadcast })).unwrap();
    assert_eq!(next_json(&mut ws1).await["message"]["body"], secret_broadcast);
    assert_eq!(next_json(&mut ws2).await["message"]["body"], secret_broadcast);

    // Client perform + direct transmit with a secret payload.
    let secret_action = "TOP_SECRET_ACTION_BODY_ABC";
    let msg_cmd = json!({
        "command": "message",
        "identifier": id,
        "data": json!({ "action": "echo", "secret": secret_action }).to_string(),
    })
    .to_string();
    ws1.send(WsMsg::Text(msg_cmd.into())).await.unwrap();
    assert_eq!(next_json(&mut ws1).await["message"]["echoed"], secret_action);

    // Unsubscribe socket 1 cleanly and close both sockets before server shutdown.
    ws1.send(WsMsg::Text(json!({ "command": "unsubscribe", "identifier": id }).to_string().into())).await.unwrap();
    let _ = ws1.close(None).await;
    let _ = ws2.close(None).await;
    drop(ws1);
    drop(ws2);

    // Wait until both connections finish closing so `unsubscribe` / `stream_stop` have flushed.
    for _ in 0..50 {
        if srv.connection_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Failing adapter broadcast with a secret body.
    let secret_fail = "TOP_SECRET_FAIL_BODY_999";
    let _old = srv.swap_pubsub(Arc::new(FailingAdapter));
    assert!(srv.broadcast("debug_room_1", &json!({ "body": secret_fail })).is_err());

    srv.shutdown();

    let log = std::fs::read_to_string(&log_path).expect("read debug log");

    assert!(log.contains("[ActionCable][debug] subscribe channel=DebugRoomChannel status=confirmed streams=1"), "missing confirmed subscribe log:\n{log}");
    assert!(log.contains("[ActionCable][debug] subscribe channel=DebugRoomChannel status=rejected streams=0"), "missing rejected subscribe log:\n{log}");
    assert!(log.contains("[ActionCable][debug] stream_start channel=DebugRoomChannel stream=debug_room_1 adapter=inline"), "missing stream_start log:\n{log}");
    assert!(
        log.contains("[ActionCable][debug] broadcast stream=debug_room_1 adapter=inline bytes=") && log.contains("local_subscribers=2 status=ok"),
        "missing ok broadcast log:\n{log}"
    );
    assert!(
        log.contains("[ActionCable][debug] delivered stream=debug_room_1 bytes=") && log.contains("local_sockets=2"),
        "missing delivered socket count log:\n{log}"
    );
    assert!(log.contains("[ActionCable][debug] perform channel=DebugRoomChannel action=echo"), "missing perform debug log:\n{log}");
    assert!(log.contains("[ActionCable][debug] transmit channel=DebugRoomChannel bytes="), "missing transmit debug log:\n{log}");
    assert!(log.contains("[ActionCable][debug] unsubscribe channel=DebugRoomChannel"), "missing unsubscribe debug log:\n{log}");
    assert!(log.contains("[ActionCable][debug] stream_stop channel=DebugRoomChannel stream=debug_room_1"), "missing stream_stop debug log:\n{log}");
    assert!(
        log.contains("[ActionCable][debug] broadcast stream=debug_room_1 adapter=failing bytes=")
            && log.contains("status=error error=ActionCable::SubscriptionAdapterError (simulated adapter outage)"),
        "missing failing broadcast log:\n{log}"
    );

    assert!(!log.contains(secret_broadcast), "secret broadcast body leaked into debug log:\n{log}");
    assert!(!log.contains(secret_action), "secret action body leaked into debug log:\n{log}");
    assert!(!log.contains(secret_fail), "secret failed broadcast body leaked into debug log:\n{log}");
}
