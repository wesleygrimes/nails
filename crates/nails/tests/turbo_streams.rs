use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use nails::cable::{InlineAdapter, TURBO_STREAMS_CHANNEL, serve_on, signed_stream_name, verified_stream_name};
use nails::prelude::*;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMsg;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

async fn next_json(ws: &mut tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>) -> Json {
    let msg = tokio::time::timeout(Duration::from_secs(3), ws.next()).await.expect("timed out waiting for WebSocket frame").expect("stream open").unwrap();
    match msg {
        WsMsg::Text(t) => serde_json::from_str(&t).unwrap(),
        other => panic!("expected text frame, got {other:?}"),
    }
}

#[tokio::test]
async fn turbo_streams_over_action_cable_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("config")).unwrap();
    std::fs::create_dir_all(dir.path().join("storage")).unwrap();
    std::fs::create_dir_all(dir.path().join("app/views/messages")).unwrap();
    std::fs::write(dir.path().join("config/database.yml"), "development:\n  adapter: sqlite3\n  database: storage/dev.sqlite3\n").unwrap();
    std::fs::write(dir.path().join("app/views/messages/_message.html.jinja"), "<div id=\"msg_{{ id }}\">{{ body }}</div>").unwrap();

    std::env::set_current_dir(dir.path()).unwrap();

    nails::Application::new("turbo_e2e")
        .cable(|c| {
            c.adapter(Arc::new(InlineAdapter::new())).heartbeat_interval(Duration::ZERO);
        })
        .boot();

    let srv = nails::cable::server();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let srv_bg = srv.clone();
    tokio::spawn(async move {
        let _ = serve_on(listener, srv_bg).await;
    });

    let mut req = format!("ws://{addr}/cable").into_client_request().unwrap();
    req.headers_mut().insert("Origin", format!("http://{addr}").parse().unwrap());
    req.headers_mut().insert("Sec-WebSocket-Protocol", "actioncable-v1-json".parse().unwrap());
    let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
    assert_eq!(next_json(&mut ws).await, json!({ "type": "welcome" }));

    // 1. Tampered signed_stream_name is rejected by the auto-registered Turbo::StreamsChannel.
    let bad_id = json!({ "channel": TURBO_STREAMS_CHANNEL, "signed_stream_name": "forged--token" }).to_string();
    ws.send(WsMsg::Text(json!({ "command": "subscribe", "identifier": bad_id }).to_string().into())).await.unwrap();
    assert_eq!(next_json(&mut ws).await, json!({ "identifier": bad_id, "type": "reject_subscription" }));

    // 2. Valid signed_stream_name is confirmed and receives rendered partial & action broadcasts.
    let signed = signed_stream_name(&"room:42").unwrap();
    assert_eq!(verified_stream_name(&signed).unwrap().as_deref(), Some("room:42"));

    let good_id = json!({ "channel": TURBO_STREAMS_CHANNEL, "signed_stream_name": signed }).to_string();
    ws.send(WsMsg::Text(json!({ "command": "subscribe", "identifier": good_id }).to_string().into())).await.unwrap();
    assert_eq!(next_json(&mut ws).await, json!({ "identifier": good_id, "type": "confirm_subscription" }));

    TurboStreams::broadcast_append_partial_to(&"room:42", "messages", "messages/message", context! { id => 7, body => "<script>ok</script>" }).unwrap();
    assert_eq!(
        next_json(&mut ws).await,
        json!({
            "identifier": good_id,
            "message": "<turbo-stream action=\"append\" target=\"messages\"><template><div id=\"msg_7\">&lt;script&gt;ok&lt;&#x2f;script&gt;</div></template></turbo-stream>"
        })
    );

    TurboStreams::broadcast_remove_to(&"room:42", "msg_7").unwrap();
    assert_eq!(
        next_json(&mut ws).await,
        json!({
            "identifier": good_id,
            "message": "<turbo-stream action=\"remove\" target=\"msg_7\"></turbo-stream>"
        })
    );

    TurboStreams::broadcast_refresh_to(&"room:42").unwrap();
    assert_eq!(
        next_json(&mut ws).await,
        json!({
            "identifier": good_id,
            "message": "<turbo-stream action=\"refresh\"></turbo-stream>"
        })
    );

    // 3. Acronym #[nails::model] (`APIKey`) serializes `__nails_model_name` so
    //    `turbo_stream_from(api_key)` matches `Broadcastable::to_broadcasting_param`,
    //    and Rust `dom_id`/`dom_id_with` match Jinja `{{ dom_id(...) }}`.
    #[allow(clippy::upper_case_acronyms)]
    #[nails::model]
    #[derive(Debug, Clone, Default)]
    struct APIKey {
        pub id: i64,
        pub label: String,
    }
    impl Validations for APIKey {}
    let unsaved_key = APIKey::default();
    let mut key = APIKey::default();
    key.set_id(7);
    key.label = "prod".into();
    assert_eq!(dom_id(&key), "api_key_7");
    assert_eq!(dom_id_with(&key, "edit"), "edit_api_key_7");
    assert_eq!(dom_id(&unsaved_key), "new_api_key");
    assert_eq!(dom_id_with(&unsaved_key, "edit"), "edit_api_key");

    std::fs::write(
        dir.path().join("app/views/messages/_acronym.html.jinja"),
        "{{ turbo_stream_from(key) }}|{{ dom_id(key) }}|{{ dom_id(key, 'edit') }}|{{ dom_id(unsaved) }}|{{ dom_id(unsaved, 'edit') }}",
    )
    .unwrap();
    let rendered = TurboStreams::render("messages/acronym", context! { key => &key, unsaved => &unsaved_key }).unwrap();
    let parts: Vec<&str> = rendered.split('|').collect();
    let tag_signed = parts[0].split("signed-stream-name=\"").nth(1).unwrap().split('"').next().unwrap();
    assert_eq!(verified_stream_name(tag_signed).unwrap().as_deref(), Some(key.to_broadcasting_param().as_str()));
    assert_eq!(key.to_broadcasting_param(), "APIKey:7");
    assert_eq!(parts[1], dom_id(&key));
    assert_eq!(parts[2], dom_id_with(&key, "edit"));
    assert_eq!(parts[3], dom_id(&unsaved_key));
    assert_eq!(parts[4], dom_id_with(&unsaved_key, "edit"));

    // 4. `TurboBroadcast` (`self.broadcast_append_to` / `broadcast_replace_to` / `broadcast_remove_to`)
    //    paired with `after_create_commit` / `after_update_commit` / `after_destroy_commit`:
    //    renders conventional `app/views/messages/_message.html.jinja` with `{ message => self }`,
    //    targets `messages` / `dom_id(self)`, and never fires on rolled-back transactions.
    std::fs::write(dir.path().join("app/views/messages/_message.html.jinja"), "<div id=\"{{ dom_id(message) }}\">{{ message.body }}</div>").unwrap();

    #[nails::model]
    #[nails(callbacks)]
    #[derive(Debug, Clone, Default)]
    struct Message {
        pub id: i64,
        pub body: String,
    }
    impl Validations for Message {}
    impl Callbacks for Message {
        fn after_create_commit(&self) -> Result<()> {
            self.broadcast_append_to(&"room:42")
        }
        fn after_update_commit(&self) -> Result<()> {
            self.broadcast_replace_to(&"room:42")
        }
        fn after_destroy_commit(&self) -> Result<()> {
            self.broadcast_remove_to(&"room:42")
        }
    }

    nails::record::with_connection(|conn| conn.execute_batch("CREATE TABLE messages (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL)")).unwrap();

    // Rolled-back transaction must NOT fire after_create_commit
    let rolled_back: Result<()> = transaction(|| {
        let mut temp = Message { body: "never committed".into(), ..Default::default() };
        temp.save()?;
        Err(Error::Other("abort".into()))
    });
    assert!(rolled_back.is_err());

    let mut msg = Message { body: "first".into(), ..Default::default() };
    msg.save().unwrap();
    let msg_dom = dom_id(&msg);
    assert_eq!(
        next_json(&mut ws).await,
        json!({
            "identifier": good_id,
            "message": format!("<turbo-stream action=\"append\" target=\"messages\"><template><div id=\"{msg_dom}\">first</div></template></turbo-stream>")
        })
    );

    msg.body = "edited".into();
    msg.save().unwrap();
    assert_eq!(
        next_json(&mut ws).await,
        json!({
            "identifier": good_id,
            "message": format!("<turbo-stream action=\"replace\" target=\"{msg_dom}\"><template><div id=\"{msg_dom}\">edited</div></template></turbo-stream>")
        })
    );

    assert_eq!(TurboStreams::stream_name(&"room:42"), "room:42");
    let rendered_rec = TurboStreams::render_record(&msg).unwrap();
    assert_eq!(rendered_rec, format!("<div id=\"{msg_dom}\">edited</div>"));
    let resp = Response::turbo_stream(TurboStreams::replace(&msg_dom, &rendered_rec));
    assert_eq!(resp.status, 200);
    assert!(resp.headers.iter().any(|(k, v)| k == "content-type" && v == "text/vnd.turbo-stream.html; charset=utf-8"));

    msg.destroy().unwrap();
    assert_eq!(
        next_json(&mut ws).await,
        json!({
            "identifier": good_id,
            "message": format!("<turbo-stream action=\"remove\" target=\"{msg_dom}\"></turbo-stream>")
        })
    );

    // 5. A failed `after_create_commit` must not skip `after_commit`.
    static GENERAL_COMMITS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    #[nails::model]
    #[nails(callbacks)]
    #[nails(table = "messages")]
    #[derive(Debug, Clone, Default)]
    struct FailingHookMessage {
        pub id: i64,
        pub body: String,
    }
    impl Validations for FailingHookMessage {}
    impl Callbacks for FailingHookMessage {
        fn after_create_commit(&self) -> Result<()> {
            Err(Error::Other("simulated broadcast failure".into()))
        }
        fn after_commit(&self) -> Result<()> {
            GENERAL_COMMITS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
    }
    let mut m2 = FailingHookMessage { body: "still runs after_commit".into(), ..Default::default() };
    m2.save().unwrap();
    assert_eq!(GENERAL_COMMITS.load(std::sync::atomic::Ordering::SeqCst), 1);

    nails::cable::shutdown();
}
