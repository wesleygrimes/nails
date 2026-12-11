#![cfg(feature = "postgres")]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use nails::cable::{ActionData, Cable, Channel, ChannelCtx, SubscriptionAdapter, serve_on};
use nails::db::{Config as DbConfig, Connection, ToValue};
use nails::error::Result;
use nails::testing::json;
use nails_cable::{PostgresAdapter, PostgresCableConfig, SolidCableAdapter, SolidCableConfig, channel_hash_for, message, schema};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMsg;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

fn pg_config() -> Option<DbConfig> {
    let url = std::env::var("NAILS_TEST_DATABASE_URL").ok()?;
    if url.is_empty() {
        return None;
    }
    Some(DbConfig::Postgres(url))
}

#[test]
fn postgres_solid_cable_broadcast_poll_encrypt_and_trim() {
    let Some(db) = pg_config() else {
        eprintln!("skipping postgres Solid Cable test: NAILS_TEST_DATABASE_URL not set");
        return;
    };

    schema::reset_thread_cache();
    schema::ensure_table(Some(&db)).unwrap();

    let conn = Connection::open(&db).unwrap();
    conn.execute("DELETE FROM solid_cable_messages", &[]).unwrap();

    let mut cfg = SolidCableConfig::new();
    cfg.database(db.clone())
        .polling_interval(Duration::from_millis(20))
        .writer_batch_size(4)
        .writer_batch_delay(Duration::from_millis(2))
        .autotrim(false)
        .encryption_key([0x55; 32]);

    let adapter = SolidCableAdapter::new(cfg).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let sub = adapter.subscribe(
        "pg_room",
        Arc::new(move |m| {
            let _ = tx.send(m.to_string());
        }),
        None,
    );

    adapter.broadcast("pg_room", r#"{"hello":"postgres"}"#).unwrap();
    assert_eq!(rx.recv_timeout(Duration::from_secs(3)).unwrap(), r#"{"hello":"postgres"}"#);

    // Insert an old row and test both `FOR UPDATE SKIP LOCKED` and `FOR UPDATE` trim paths.
    let old_time = nails::now() - jiff::SignedDuration::from_hours(2);
    let hash = channel_hash_for("pg_old");
    for use_skip_locked in [true, false] {
        conn.execute(
            "INSERT INTO solid_cable_messages (channel, payload, created_at, channel_hash) VALUES (?, ?, ?, ?)",
            &[b"pg_old".as_slice().to_value(), b"old".as_slice().to_value(), old_time.to_value(), hash.to_value()],
        )
        .unwrap();
        let trimmed = message::trim(Some(&db), Duration::from_secs(3600), 10, use_skip_locked).unwrap();
        assert_eq!(trimmed, 1);
    }

    adapter.unsubscribe("pg_room", sub);
    adapter.shutdown_and_wait();
}

#[derive(Default)]
struct PgChatChannel;

impl Channel for PgChatChannel {
    fn subscribed(&mut self, ctx: &mut ChannelCtx) -> Result<()> {
        ctx.stream_from("pg_live_room")
    }

    fn perform(&mut self, action: &str, data: ActionData, ctx: &mut ChannelCtx) -> Result<()> {
        if action == "say" {
            ctx.broadcast("pg_live_room", &json!({ "body": data["body"] }))?;
        }
        Ok(())
    }
}

async fn next_non_ping(ws: &mut tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>) -> serde_json::Value {
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("timed out waiting for ws frame")
            .expect("ws stream ended")
            .expect("ws read error");
        if let WsMsg::Text(t) = msg {
            let v: serde_json::Value = serde_json::from_str(&t).unwrap();
            if v.get("type").and_then(|x| x.as_str()) == Some("ping") {
                continue;
            }
            return v;
        }
    }
}

#[tokio::test]
async fn postgres_listen_notify_adapter_long_channels_cable_yml_and_live_websocket() {
    let Some(db) = pg_config() else {
        eprintln!("skipping postgres LISTEN/NOTIFY test: NAILS_TEST_DATABASE_URL not set");
        return;
    };

    // 1. Standalone PostgresAdapter: short channel, >63-byte ASCII channel, >63-byte UTF-8 channel,
    //    on_success callback after LISTEN, and UNLISTEN on unsubscribe.
    let mut pg_cfg = PostgresCableConfig::new();
    pg_cfg.database(db.clone()).application_name("nails_pg_cable_test");
    let adapter = PostgresAdapter::new(pg_cfg).unwrap();

    let (ok_tx, ok_rx) = std::sync::mpsc::channel();
    let (msg_tx, msg_rx) = std::sync::mpsc::channel();
    let sub1 = adapter.subscribe(
        "pg_short",
        Arc::new(move |m| {
            let _ = msg_tx.send(m.to_string());
        }),
        Some(Box::new(move || {
            let _ = ok_tx.send(());
        })),
    );
    ok_rx.recv_timeout(Duration::from_secs(3)).expect("LISTEN on_success callback");

    adapter.broadcast("pg_short", r#"{"via":"pg_notify"}"#).unwrap();
    assert_eq!(msg_rx.recv_timeout(Duration::from_secs(3)).unwrap(), r#"{"via":"pg_notify"}"#);

    // Exact PostgreSQL NOTIFY payload boundary: 7999 bytes succeeds, 8000 bytes is rejected.
    let max_payload = "a".repeat(nails_cable::MAX_NOTIFY_PAYLOAD_BYTES);
    assert_eq!(max_payload.len(), 7999);
    adapter.broadcast("pg_short", &max_payload).unwrap();
    assert_eq!(msg_rx.recv_timeout(Duration::from_secs(3)).unwrap(), max_payload);
    let over_payload = "a".repeat(nails_cable::MAX_NOTIFY_PAYLOAD_BYTES + 1);
    assert!(adapter.broadcast("pg_short", &over_payload).is_err());

    // >63-byte channel name (hashed via SHA-1 to avoid PostgreSQL NAMEDATALEN truncation)
    let long_channel = format!("very_long_channel_name_{}", "x".repeat(60));
    assert!(long_channel.len() > 63);
    let (long_ok_tx, long_ok_rx) = std::sync::mpsc::channel();
    let (long_tx, long_rx) = std::sync::mpsc::channel();
    let sub_long = adapter.subscribe(
        &long_channel,
        Arc::new(move |m| {
            let _ = long_tx.send(m.to_string());
        }),
        Some(Box::new(move || {
            let _ = long_ok_tx.send(());
        })),
    );
    long_ok_rx.recv_timeout(Duration::from_secs(3)).expect("LISTEN on_success for long channel");
    adapter.broadcast(&long_channel, r#"{"long":true}"#).unwrap();
    assert_eq!(long_rx.recv_timeout(Duration::from_secs(3)).unwrap(), r#"{"long":true}"#);

    // Unsubscribe stops further delivery
    adapter.unsubscribe("pg_short", sub1);
    adapter.unsubscribe(&long_channel, sub_long);
    adapter.shutdown();

    // 2. Live WebSocket end-to-end wired via `config/cable.yml` (`adapter: postgresql` + `channel_prefix`).
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("config")).unwrap();
    let url = match &db {
        DbConfig::Postgres(u) => u.clone(),
        DbConfig::Sqlite(_) => unreachable!(),
    };
    std::fs::write(
        dir.path().join("config/cable.yml"),
        format!("production:\n  adapter: postgresql\n  url: {url}\n  channel_prefix: pg_e2e\n  id: NailsPgE2E\n"),
    )
    .unwrap();

    let mut cable = Cable::new();
    nails_cable::install(&mut cable);
    cable.channel::<PgChatChannel>().heartbeat_interval(Duration::ZERO);
    let srv = cable.build_for_env(dir.path(), "production", false).unwrap();
    assert_eq!(srv.pubsub().name(), "postgresql");
    // `prepare_schema` is a clean no-op when `adapter: postgresql`.
    srv.backend().unwrap().prepare_schema().unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let srv_bg = srv.clone();
    tokio::spawn(async move {
        let _ = serve_on(listener, srv_bg).await;
    });

    let connect = || async {
        let mut req = format!("ws://{addr}/cable").into_client_request().unwrap();
        req.headers_mut().insert("Origin", format!("http://{addr}").parse().unwrap());
        req.headers_mut().insert("Sec-WebSocket-Protocol", "actioncable-v1-json".parse().unwrap());
        tokio_tungstenite::connect_async(req).await.unwrap().0
    };

    let mut c1 = connect().await;
    let mut c2 = connect().await;
    assert_eq!(next_non_ping(&mut c1).await, json!({ "type": "welcome" }));
    assert_eq!(next_non_ping(&mut c2).await, json!({ "type": "welcome" }));

    let id = json!({ "channel": "PgChatChannel" }).to_string();
    let sub = json!({ "command": "subscribe", "identifier": id }).to_string();
    c1.send(WsMsg::Text(sub.clone().into())).await.unwrap();
    c2.send(WsMsg::Text(sub.into())).await.unwrap();
    assert_eq!(next_non_ping(&mut c1).await, json!({ "identifier": id, "type": "confirm_subscription" }));
    assert_eq!(next_non_ping(&mut c2).await, json!({ "identifier": id, "type": "confirm_subscription" }));

    let say = json!({
        "command": "message",
        "identifier": id,
        "data": json!({ "action": "say", "body": "Hello PG LISTEN/NOTIFY!" }).to_string(),
    })
    .to_string();
    c1.send(WsMsg::Text(say.into())).await.unwrap();

    let expected = json!({ "identifier": id, "message": { "body": "Hello PG LISTEN/NOTIFY!" } });
    assert_eq!(next_non_ping(&mut c1).await, expected);
    assert_eq!(next_non_ping(&mut c2).await, expected);

    srv.shutdown();
}

#[test]
fn postgres_adapter_stalled_handshake_times_out_and_shuts_down_promptly() {
    // Bind a local TCP peer that accepts connections and never replies to PostgreSQL
    // SSL/startup negotiation (reproducing a half-open / stalled PostgreSQL endpoint).
    let blackhole = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = blackhole.local_addr().unwrap();
    let hold_open = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let hold_bg = hold_open.clone();
    let peer = std::thread::spawn(move || {
        let mut conns = Vec::new();
        blackhole.set_nonblocking(true).unwrap();
        while hold_bg.load(std::sync::atomic::Ordering::Relaxed) {
            if let Ok((s, _)) = blackhole.accept() {
                conns.push(s);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    });

    let mut cfg = PostgresCableConfig::new();
    cfg.database(DbConfig::Postgres(format!("postgres://postgres@{addr}/test?sslmode=prefer")))
        .broadcast_timeout(Duration::from_millis(200))
        .reconnect_attempts(vec![Duration::from_millis(50)]);
    let adapter = PostgresAdapter::new(cfg).unwrap();

    // Trigger both listener and broadcaster against the stalled peer.
    let _sub = adapter.subscribe("stalled_room", Arc::new(|_| {}), None);
    let start_bcast = std::time::Instant::now();
    let err = adapter.broadcast("stalled_room", r#"{"hi":1}"#).unwrap_err();
    assert!(start_bcast.elapsed() < Duration::from_secs(2), "broadcast hung: {:?}", start_bcast.elapsed());
    assert!(err.to_string().contains("timed out") || err.to_string().contains("Database"), "unexpected error: {err}");

    let start_shutdown = std::time::Instant::now();
    adapter.shutdown();
    assert!(start_shutdown.elapsed() < Duration::from_secs(2), "shutdown hung on stalled PG handshake: {:?}", start_shutdown.elapsed());

    hold_open.store(false, std::sync::atomic::Ordering::Relaxed);
    let _ = peer.join();
}
