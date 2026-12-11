use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use nails::cable::{ActionData, Cable, CableError, CableServer, Channel, ChannelCtx, SubscriptionAdapter, serve_on};
use nails::db::Config as DbConfig;
use nails::error::{Error, Result};
use nails::jobs::Job;
use nails::testing::{json, travel};
use nails_cable::{BatchedBroadcaster, CableEnvConfig, SolidCableAdapter, SolidCableConfig, TrimJob, channel_hash_for, message, schema};
use tempfile::NamedTempFile;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMsg;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

// ---------------------------------------------------------------------------
// BatchedBroadcaster unit tests (faithful port of SolidCable::BatchedBroadcasterTest)
// ---------------------------------------------------------------------------

#[test]
fn batched_broadcaster_batches_concurrent_broadcasts() {
    let batches = Arc::new(Mutex::new(Vec::<Vec<(String, String)>>::new()));
    let batches_ref = batches.clone();

    let broadcaster = Arc::new(BatchedBroadcaster::with_hooks(
        2,
        Duration::from_secs(1),
        false,
        100,
        Arc::new(move |batch| {
            batches_ref.lock().unwrap().push(batch.to_vec());
            Ok(())
        }),
        Arc::new(|| Ok(())),
        Arc::new(|_| {}),
    ));

    let b1 = broadcaster.clone();
    let b2 = broadcaster.clone();
    let t1 = thread::spawn(move || b1.broadcast("one", "first").unwrap());
    let t2 = thread::spawn(move || b2.broadcast("two", "second").unwrap());
    t1.join().unwrap();
    t2.join().unwrap();
    broadcaster.shutdown(true);

    let recorded = batches.lock().unwrap();
    assert_eq!(recorded.len(), 1, "expected 2 concurrent broadcasts to flush in a single batch");
    let mut channels: Vec<String> = recorded[0].iter().map(|(c, _)| c.clone()).collect();
    channels.sort();
    assert_eq!(channels, vec!["one", "two"]);
}

#[test]
fn batched_broadcaster_rejects_broadcasts_after_shutdown() {
    let broadcaster = BatchedBroadcaster::with_hooks(2, Duration::ZERO, false, 100, Arc::new(|_| Ok(())), Arc::new(|| Ok(())), Arc::new(|_| {}));
    broadcaster.shutdown(true);

    let err = broadcaster.broadcast("channel", "payload").unwrap_err();
    assert!(matches!(err, Error::Cable(CableError::Stopped(_))));
}

#[test]
fn batched_broadcaster_trims_in_proportion_to_writes_on_separate_thread() {
    let write_thread = Arc::new(Mutex::new(None));
    let trim_threads = Arc::new(Mutex::new(Vec::new()));
    let wt = write_thread.clone();
    let tt = trim_threads.clone();

    // trim_batch_size = 2, batch of 2 messages => 2 * (1/2 * 2) = 2 trim runs deterministically.
    let broadcaster = BatchedBroadcaster::with_hooks(
        2,
        Duration::from_secs(1),
        true,
        2,
        Arc::new(move |_| {
            *wt.lock().unwrap() = Some(thread::current().id());
            Ok(())
        }),
        Arc::new(move || {
            tt.lock().unwrap().push(thread::current().id());
            Ok(())
        }),
        Arc::new(|_| {}),
    );

    broadcaster.broadcast("one", "first").unwrap();
    broadcaster.broadcast("two", "second").unwrap();
    broadcaster.shutdown(true);

    let trims = trim_threads.lock().unwrap();
    assert_eq!(trims.len(), 2);
    let writer_id = write_thread.lock().unwrap().expect("writer ran");
    for trim_id in trims.iter() {
        assert_ne!(*trim_id, writer_id, "trimming must execute asynchronously off the writer thread");
    }
}

#[test]
fn batched_broadcaster_reports_write_errors() {
    let errors = Arc::new(Mutex::new(Vec::<String>::new()));
    let errs = errors.clone();

    let broadcaster = BatchedBroadcaster::with_hooks(
        1,
        Duration::ZERO,
        false,
        100,
        Arc::new(|_| Err(Error::Other("write failed".into()))),
        Arc::new(|| Ok(())),
        Arc::new(move |e| errs.lock().unwrap().push(e.to_string())),
    );

    broadcaster.broadcast("channel", "payload").unwrap();
    broadcaster.shutdown(true);

    assert_eq!(*errors.lock().unwrap(), vec!["write failed"]);
}

// ---------------------------------------------------------------------------
// SolidCableAdapter SQLite tests (batched, inline, prefix, encryption, trimming)
// ---------------------------------------------------------------------------

fn temp_sqlite_config() -> (NamedTempFile, DbConfig) {
    let file = NamedTempFile::new().expect("temp sqlite file");
    let cfg = DbConfig::Sqlite(file.path().to_path_buf());
    schema::reset_thread_cache();
    schema::ensure_table(Some(&cfg)).expect("create solid_cable_messages table");
    (file, cfg)
}

#[test]
fn solid_cable_batched_broadcast_and_polling_delivery_with_per_channel_watermark() {
    let (_tmp, db) = temp_sqlite_config();

    // Insert a pre-existing message BEFORE subscribing.
    message::broadcast(Some(&db), "chat", r#"{"seq":0}"#, None).unwrap();

    let mut cfg = SolidCableConfig::new();
    cfg.database(db.clone()).polling_interval(Duration::from_millis(15)).writer_batch_size(4).writer_batch_delay(Duration::from_millis(2)).autotrim(false);

    let adapter = SolidCableAdapter::new(cfg).unwrap();
    let (tx1, rx1) = std::sync::mpsc::channel();
    let (tx2, rx2) = std::sync::mpsc::channel();

    let sub1 = adapter.subscribe(
        "chat",
        Arc::new(move |m| {
            let _ = tx1.send(m.to_string());
        }),
        None,
    );
    let sub2 = adapter.subscribe(
        "chat",
        Arc::new(move |m| {
            let _ = tx2.send(m.to_string());
        }),
        None,
    );

    adapter.broadcast("chat", r#"{"seq":1}"#).unwrap();
    adapter.broadcast("chat", r#"{"seq":2}"#).unwrap();

    // Both subscribers receive seq 1 and seq 2 in order, and MUST NOT receive seq 0!
    assert_eq!(rx1.recv_timeout(Duration::from_secs(2)).unwrap(), r#"{"seq":1}"#);
    assert_eq!(rx1.recv_timeout(Duration::from_secs(2)).unwrap(), r#"{"seq":2}"#);
    assert_eq!(rx2.recv_timeout(Duration::from_secs(2)).unwrap(), r#"{"seq":1}"#);
    assert_eq!(rx2.recv_timeout(Duration::from_secs(2)).unwrap(), r#"{"seq":2}"#);

    // Unsubscribe sub1; only sub2 receives seq 3.
    adapter.unsubscribe("chat", sub1);
    adapter.broadcast("chat", r#"{"seq":3}"#).unwrap();
    assert_eq!(rx2.recv_timeout(Duration::from_secs(2)).unwrap(), r#"{"seq":3}"#);
    assert!(rx1.recv_timeout(Duration::from_millis(80)).is_err());

    adapter.unsubscribe("chat", sub2);
    adapter.shutdown_and_wait();
}

#[test]
fn solid_cable_inline_broadcasts_and_channel_prefix() {
    let (_tmp, db) = temp_sqlite_config();
    let mut cfg = SolidCableConfig::new();
    cfg.database(db.clone()).channel_prefix("prod").inline_broadcasts(true).polling_interval(Duration::from_millis(15)).autotrim(false);

    let adapter = SolidCableAdapter::new(cfg).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let sub = adapter.subscribe(
        "alerts",
        Arc::new(move |m| {
            let _ = tx.send(m.to_string());
        }),
        None,
    );

    // Inline broadcast writes synchronously before returning.
    adapter.broadcast("alerts", r#"{"ok":true}"#).unwrap();
    assert_eq!(message::count(Some(&db)).unwrap(), 1);
    let rows = message::broadcastable(Some(&db), &[channel_hash_for("prod:alerts")], 0, None).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].channel, "prod:alerts");

    assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), r#"{"ok":true}"#);

    adapter.unsubscribe("alerts", sub);
    adapter.shutdown_and_wait();
}

#[test]
fn solid_cable_encryption_and_unencrypted_backcompat() {
    let (_tmp, db) = temp_sqlite_config();
    let key = [0xAB; 32];

    let mut cfg = SolidCableConfig::new();
    cfg.database(db.clone()).inline_broadcasts(true).polling_interval(Duration::from_millis(15)).autotrim(false).encryption_key(key);

    let adapter = SolidCableAdapter::new(cfg).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let sub = adapter.subscribe(
        "secret_room",
        Arc::new(move |m| {
            let _ = tx.send(m.to_string());
        }),
        None,
    );

    // Broadcast encrypted message through adapter.
    adapter.broadcast("secret_room", r#"{"secret":"top_secret_value"}"#).unwrap();

    // Verify raw DB row does NOT contain plaintext.
    let raw_rows = message::broadcastable(Some(&db), &[channel_hash_for("secret_room")], 0, None).unwrap();
    assert_eq!(raw_rows.len(), 1);
    assert!(!raw_rows[0].payload.contains("top_secret_value"), "stored payload must be encrypted");

    // Listener decrypts transparently and delivers plaintext to subscriber.
    assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), r#"{"secret":"top_secret_value"}"#);

    // Insert a legacy unencrypted row directly into DB -> listener still delivers it cleanly!
    message::broadcast(Some(&db), "secret_room", r#"{"legacy":"plaintext"}"#, None).unwrap();
    assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), r#"{"legacy":"plaintext"}"#);

    adapter.unsubscribe("secret_room", sub);
    adapter.shutdown_and_wait();
}

#[test]
fn solid_cable_trimming_and_trim_job() {
    let (_tmp, db) = temp_sqlite_config();

    // Insert 5 old messages (2 hours ago) and 2 fresh messages.
    travel(Duration::from_secs(0), || {});
    let conn = nails::db::Connection::open(&db).unwrap();
    let old_time = nails::now() - jiff::SignedDuration::from_hours(2);
    let hash = channel_hash_for("logs");
    for i in 0..5 {
        conn.execute(
            "INSERT INTO solid_cable_messages (channel, payload, created_at, channel_hash) VALUES (?, ?, ?, ?)",
            &[
                nails::db::ToValue::to_value(b"logs".as_slice()),
                nails::db::ToValue::to_value(format!("old-{i}").as_bytes()),
                nails::db::ToValue::to_value(&old_time),
                nails::db::ToValue::to_value(&hash),
            ],
        )
        .unwrap();
    }
    message::broadcast(Some(&db), "logs", "fresh-1", None).unwrap();
    message::broadcast(Some(&db), "logs", "fresh-2", None).unwrap();
    assert_eq!(message::count(Some(&db)).unwrap(), 7);

    // Trim batch size 3 removes 3 of the 5 old rows, leaving 4.
    let deleted = message::trim(Some(&db), Duration::from_secs(3600), 3, true).unwrap();
    assert_eq!(deleted, 3);
    assert_eq!(message::count(Some(&db)).unwrap(), 4);

    // TrimJob installed via SolidCableBackend removes the remaining 2 old rows, keeping the 2 fresh rows.
    let mut cable = Cable::new();
    nails_cable::install_with(&mut cable, |cfg| {
        cfg.database(db.clone()).message_retention(Duration::from_secs(3600)).trim_batch_size(10);
        Ok(())
    })
    .unwrap();
    nails::cable::install(cable);

    TrimJob::default().perform_now().unwrap();
    assert_eq!(message::count(Some(&db)).unwrap(), 2);
}

#[test]
fn cable_yml_resolves_connects_to_multi_database() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("config")).unwrap();
    std::fs::write(
        dir.path().join("config/database.yml"),
        "production:\n  primary:\n    adapter: sqlite3\n    database: storage/prod.sqlite3\n  cable:\n    adapter: sqlite3\n    database: storage/prod_cable.sqlite3\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("config/cable.yml"),
        "production:\n  adapter: solid_cable\n  connects_to:\n    database:\n      writing: cable\n  polling_interval: 0.02.seconds\n",
    )
    .unwrap();

    let cfg = CableEnvConfig::load_file(dir.path(), "production").unwrap().unwrap();
    assert_eq!(cfg.adapter, "solid_cable");
    assert_eq!(cfg.solid_cable.polling_interval, Duration::from_millis(20));
    assert_eq!(cfg.solid_cable.database, Some(DbConfig::Sqlite(dir.path().join("storage/prod_cable.sqlite3"))));
}

// ---------------------------------------------------------------------------
// Live WebSocket Server backed by SolidCableAdapter (SQLite)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct LiveChatChannel;

impl Channel for LiveChatChannel {
    fn subscribed(&mut self, ctx: &mut ChannelCtx) -> Result<()> {
        ctx.stream_from("lobby")
    }

    fn perform(&mut self, action: &str, data: ActionData, ctx: &mut ChannelCtx) -> Result<()> {
        match action {
            "say" => ctx.broadcast("lobby", &json!({ "body": data["body"] })),
            other => Err(Error::Cable(CableError::UnknownAction(other.into()))),
        }
    }
}

async fn next_non_ping(ws: &mut tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>) -> serde_json::Value {
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(3), ws.next()).await.expect("ws timeout").expect("ws ended").expect("ws error");
        if let WsMsg::Text(t) = msg {
            let val: serde_json::Value = serde_json::from_str(&t).unwrap();
            if val.get("type").and_then(|v| v.as_str()) == Some("ping") {
                continue;
            }
            return val;
        }
    }
}

#[tokio::test]
async fn live_websocket_clients_communicate_through_solid_cable_sqlite() {
    let (_tmp, db) = temp_sqlite_config();
    let mut sc_cfg = SolidCableConfig::new();
    sc_cfg.database(db.clone()).polling_interval(Duration::from_millis(15)).writer_batch_size(2).writer_batch_delay(Duration::from_millis(2)).autotrim(false);
    let adapter = Arc::new(SolidCableAdapter::new(sc_cfg).unwrap());

    let mut cable = Cable::new();
    cable.channel::<LiveChatChannel>().adapter(adapter.clone()).heartbeat_interval(Duration::ZERO);
    let srv: Arc<CableServer> = cable.build();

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

    let id = json!({ "channel": "LiveChatChannel" }).to_string();
    let sub = json!({ "command": "subscribe", "identifier": id }).to_string();
    c1.send(WsMsg::Text(sub.clone().into())).await.unwrap();
    c2.send(WsMsg::Text(sub.into())).await.unwrap();
    assert_eq!(next_non_ping(&mut c1).await, json!({ "identifier": id, "type": "confirm_subscription" }));
    assert_eq!(next_non_ping(&mut c2).await, json!({ "identifier": id, "type": "confirm_subscription" }));

    // Client 1 sends message -> persisted to SQLite -> polled by Solid Cable -> delivered to BOTH clients!
    let say = json!({
        "command": "message",
        "identifier": id,
        "data": json!({ "action": "say", "body": "Hello Solid Cable!" }).to_string(),
    })
    .to_string();
    c1.send(WsMsg::Text(say.into())).await.unwrap();

    let expected = json!({ "identifier": id, "message": { "body": "Hello Solid Cable!" } });
    assert_eq!(next_non_ping(&mut c1).await, expected);
    assert_eq!(next_non_ping(&mut c2).await, expected);

    // Message persisted in SQLite solid_cable_messages table.
    let count = AtomicUsize::new(message::count(Some(&db)).unwrap() as usize);
    assert!(count.load(Ordering::SeqCst) >= 1);

    srv.shutdown();
    adapter.shutdown_and_wait();
}

#[test]
fn install_with_preserves_programmatic_settings_and_avoids_double_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let db_file = NamedTempFile::new().unwrap();
    let db = DbConfig::Sqlite(db_file.path().to_path_buf());
    schema::ensure_table(Some(&db)).unwrap();

    std::fs::create_dir_all(dir.path().join("config")).unwrap();
    std::fs::write(dir.path().join("config/cable.yml"), "production:\n  adapter: solid_cable\n  polling_interval: 0.05.seconds\n  channel_prefix: prod_pfx\n")
        .unwrap();

    let key = [0x55; 32];
    let mut cable = Cable::new();
    let db_clone = db.clone();
    nails_cable::install_with(&mut cable, move |cfg| {
        cfg.database(db_clone).encrypt(true).encryption_key(key).inline_broadcasts(true);
        Ok(())
    })
    .unwrap();

    let srv = cable.build_for_env(dir.path(), "production", false).unwrap();
    srv.broadcast("room", &json!({ "secret": "hello" })).unwrap();

    // Stored row must be in our programmatic DB, encrypted with our programmatic key,
    // and prefixed ONCE as `prod_pfx:room` (not `prod_pfx:prod_pfx:room`).
    let hash = channel_hash_for("prod_pfx:room");
    let enc = nails_cable::PayloadEncryptor::new(key);
    let rows = message::broadcastable(Some(&db), &[hash], 0, Some(&enc)).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].channel, "prod_pfx:room");
    assert_eq!(serde_json::from_str::<serde_json::Value>(&rows[0].payload).unwrap(), json!({ "secret": "hello" }));

    // Confirm raw payload on disk is actually encrypted (`SCENC1:`), not plaintext.
    let raw = message::broadcastable(Some(&db), &[hash], 0, None).unwrap();
    assert!(raw[0].payload.starts_with("SCENC1:"), "expected encrypted payload, got {:?}", raw[0].payload);

    srv.shutdown();
}

#[test]
fn encrypt_true_in_cable_yml_boots_lazily_and_uses_booted_app_secret() {
    let dir = tempfile::tempdir().unwrap();
    let db_file = NamedTempFile::new().unwrap();
    let db = DbConfig::Sqlite(db_file.path().to_path_buf());
    schema::ensure_table(Some(&db)).unwrap();

    std::fs::create_dir_all(dir.path().join("config")).unwrap();
    std::fs::write(dir.path().join("config/cable.yml"), "development:\n  adapter: solid_cable\n  encrypt: true\n  inline_broadcasts: true\n").unwrap();

    // Even before booting a Nails app, `build_for_env` must NOT panic when `encrypt: true`.
    let mut cable = Cable::new();
    let db_clone = db.clone();
    nails_cable::install_with(&mut cable, move |cfg| {
        cfg.database(db_clone);
        Ok(())
    })
    .unwrap();
    let srv = cable.build_for_env(dir.path(), "development", false).unwrap();

    // Redirect test logs into the temp dir so `boot_for_test` doesn't create `crates/nails-cable/log/test.log`.
    nails::log_to_file(dir.path().join("test.log"));
    // Boot a minimal Nails app so `secret_key_base` is available lazily, then broadcast.
    let _tx = nails::testing::setup(|| nails::Application::new("cable_enc_test"));
    srv.broadcast("enc_room", &json!({ "ok": true })).unwrap();

    let hash = channel_hash_for("enc_room");
    let raw = message::broadcastable(Some(&db), &[hash], 0, None).unwrap();
    assert_eq!(raw.len(), 1);
    assert!(raw[0].payload.starts_with("SCENC1:"), "expected encrypted payload from booted app secret_key_base");

    let resolved = nails_cable::PayloadEncryptor::resolve(None).unwrap();
    let dec = message::broadcastable(Some(&db), &[hash], 0, Some(&resolved)).unwrap();
    assert_eq!(serde_json::from_str::<serde_json::Value>(&dec[0].payload).unwrap(), json!({ "ok": true }));

    srv.shutdown();
}

#[test]
fn undecryptable_row_does_not_stall_listener_delivery() {
    let db_file = NamedTempFile::new().unwrap();
    let db = DbConfig::Sqlite(db_file.path().to_path_buf());
    schema::ensure_table(Some(&db)).unwrap();

    let right_key = [0x11; 32];
    let wrong_key = [0x99; 32];
    let wrong_enc = nails_cable::PayloadEncryptor::new(wrong_key);

    let mut cfg = SolidCableConfig::default();
    cfg.database(db.clone()).encrypt(true).encryption_key(right_key).polling_interval(Duration::from_millis(15)).inline_broadcasts(true).autotrim(false);
    let adapter = SolidCableAdapter::new(cfg).unwrap();

    let received = Arc::new(Mutex::new(Vec::<String>::new()));
    let received_ref = received.clone();
    adapter.subscribe(
        "mixed_enc",
        Arc::new(move |msg| {
            received_ref.lock().unwrap().push(msg.to_string());
        }),
        None,
    );

    // Write a poison row encrypted with a different key, followed by a valid row.
    message::broadcast(Some(&db), "mixed_enc", r#"{"poison":true}"#, Some(&wrong_enc)).unwrap();
    adapter.broadcast("mixed_enc", r#"{"good":1}"#).unwrap();

    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while std::time::Instant::now() < deadline {
        if !received.lock().unwrap().is_empty() {
            break;
        }
        thread::sleep(Duration::from_millis(15));
    }
    assert_eq!(*received.lock().unwrap(), vec![r#"{"good":1}"#.to_string()]);
    adapter.shutdown_and_wait();
}

#[test]
fn batched_broadcaster_shutdown_without_wait_returns_immediately() {
    let entered = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let release = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let entered_bg = entered.clone();
    let release_bg = release.clone();

    let broadcaster = BatchedBroadcaster::with_hooks(
        1,
        Duration::ZERO,
        false,
        100,
        Arc::new(move |_| {
            {
                let mut g = entered_bg.0.lock().unwrap();
                *g = true;
                entered_bg.1.notify_all();
            }
            let mut g = release_bg.0.lock().unwrap();
            while !*g {
                g = release_bg.1.wait(g).unwrap();
            }
            Ok(())
        }),
        Arc::new(|| Ok(())),
        Arc::new(|_| {}),
    );

    broadcaster.broadcast("slow", "payload").unwrap();

    // Wait until the writer thread is blocked inside the flush hook.
    let mut g = entered.0.lock().unwrap();
    while !*g {
        g = entered.1.wait(g).unwrap();
    }
    drop(g);

    // `shutdown(false)` must return immediately without joining the blocked writer thread.
    let start = std::time::Instant::now();
    broadcaster.shutdown(false);
    assert!(start.elapsed() < Duration::from_millis(250), "shutdown(false) blocked for {:?}", start.elapsed());

    // Release the detached thread so it exits cleanly.
    *release.0.lock().unwrap() = true;
    release.1.notify_all();
}

#[test]
fn broadcastable_chunks_large_channel_hash_sets() {
    let db_file = NamedTempFile::new().unwrap();
    let db = DbConfig::Sqlite(db_file.path().to_path_buf());
    schema::ensure_table(Some(&db)).unwrap();

    // 600 channels exceeds SELECT_HASH_CHUNK_SIZE (500) so multiple chunks execute.
    let mut hashes = Vec::with_capacity(600);
    for i in 0..600 {
        let ch = format!("bulk_channel_{i}");
        hashes.push(channel_hash_for(&ch));
    }
    // Write a message in chunk 1 (index 5) and chunk 2 (index 550) in order.
    message::broadcast(Some(&db), "bulk_channel_550", r#"{"seq":1}"#, None).unwrap();
    message::broadcast(Some(&db), "bulk_channel_5", r#"{"seq":2}"#, None).unwrap();

    let rows = message::broadcastable(Some(&db), &hashes, 0, None).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].channel, "bulk_channel_550");
    assert_eq!(rows[1].channel, "bulk_channel_5");
    assert!(rows[0].id < rows[1].id, "merged chunks must preserve ascending id order");
}

#[test]
fn solid_cable_listener_dispatches_callbacks_off_polling_thread_and_survives_panics() {
    let db_file = NamedTempFile::new().unwrap();
    let db = DbConfig::Sqlite(db_file.path().to_path_buf());
    schema::ensure_table(Some(&db)).unwrap();

    let mut cfg = SolidCableConfig::default();
    cfg.database(db).polling_interval(Duration::from_millis(15)).inline_broadcasts(true).autotrim(false);
    let adapter = SolidCableAdapter::new(cfg).unwrap();

    let dispatch_thread_name = Arc::new(Mutex::new(String::new()));
    let name_ref = dispatch_thread_name.clone();
    let (good_tx, good_rx) = std::sync::mpsc::channel();

    adapter.subscribe("panicky", Arc::new(|_| panic!("deliberate subscriber panic")), None);
    adapter.subscribe(
        "healthy",
        Arc::new(move |msg| {
            *name_ref.lock().unwrap() = thread::current().name().unwrap_or("").to_string();
            let _ = good_tx.send(msg.to_string());
        }),
        None,
    );

    adapter.broadcast("panicky", r#"{"boom":true}"#).unwrap();
    adapter.broadcast("healthy", r#"{"alive":true}"#).unwrap();

    assert_eq!(good_rx.recv_timeout(Duration::from_secs(2)).unwrap(), r#"{"alive":true}"#);
    assert_eq!(dispatch_thread_name.lock().unwrap().as_str(), "solid_cable_dispatch");
    adapter.shutdown_and_wait();
}

#[test]
fn cable_yml_parses_postgresql_adapter_and_application_id() {
    let dir = tempfile::tempdir().unwrap();
    let yaml = "
production:
  adapter: postgresql
  url: postgres://localhost/myapp_production
  channel_prefix: myapp_pg
  id: MyAppCable
  reconnect_attempts: [0, 0.2]
";
    let env_cfg = CableEnvConfig::from_yaml(dir.path(), yaml, "production").unwrap().unwrap();
    assert_eq!(env_cfg.adapter, "postgresql");
    assert_eq!(env_cfg.channel_prefix.as_deref(), Some("myapp_pg"));
    assert_eq!(env_cfg.id.as_deref(), Some("MyAppCable"));
    assert_eq!(env_cfg.solid_cable.reconnect_attempts, vec![Duration::ZERO, Duration::from_millis(200)]);
    assert_eq!(env_cfg.solid_cable.database, Some(DbConfig::Postgres("postgres://localhost/myapp_production".into())));
}

#[test]
fn cable_yml_parses_redis_adapter_url_host_and_sentinels() {
    let dir = tempfile::tempdir().unwrap();

    let yaml = "
production:
  adapter: redis
  url: rediss://:secret@redis.internal:6380/2
  channel_prefix: myapp_redis
  id: MyAppRedis
  reconnect_attempts: [0, 0.25]

staging:
  adapter: redis
  host: cache.internal
  port: 6380
  db: 3
  password: p@ss:w/rd#1
  ssl: true

ha:
  adapter: redis
  url: redis://mymaster
  sentinels:
    - host: 10.0.0.1
      port: 26379
    - redis://10.0.0.2:26379
";
    let prod = CableEnvConfig::from_yaml(dir.path(), yaml, "production").unwrap().unwrap();
    assert_eq!(prod.adapter, "redis");
    assert_eq!(prod.channel_prefix.as_deref(), Some("myapp_redis"));
    assert_eq!(prod.redis.url, "rediss://:secret@redis.internal:6380/2");
    assert_eq!(prod.redis.id.as_deref(), Some("MyAppRedis"));
    assert_eq!(prod.redis.reconnect_attempts, vec![Duration::ZERO, Duration::from_millis(250)]);

    let staging = CableEnvConfig::from_yaml(dir.path(), yaml, "staging").unwrap().unwrap();
    assert_eq!(staging.redis.url, "rediss://:p%40ss%3Aw%2Frd%231@cache.internal:6380/3");

    let ha = CableEnvConfig::from_yaml(dir.path(), yaml, "ha").unwrap().unwrap();
    assert_eq!(ha.redis.sentinels, vec!["redis://10.0.0.1:26379", "redis://10.0.0.2:26379"]);
    assert_eq!(ha.redis.effective_sentinel_service_name(), "mymaster");
}

#[test]
fn cable_server_shutdown_flushes_solid_cable_batched_writes() {
    let dir = tempfile::tempdir().unwrap();
    let db = DbConfig::Sqlite(dir.path().join("flush.sqlite3"));
    nails_cable::schema::ensure_table(Some(&db)).unwrap();

    let mut cfg = SolidCableConfig::new();
    cfg.database(db.clone()).writer_batch_size(64).writer_batch_delay(Duration::from_secs(5)).autotrim(false);
    let adapter = Arc::new(SolidCableAdapter::new(cfg).unwrap());

    let mut cable = Cable::new();
    cable.adapter(adapter);
    let srv = cable.build();

    srv.broadcast("runner_room", &json!({ "from": "runner" })).unwrap();
    // `CableServer::shutdown()` goes through `SubscriptionAdapter::shutdown()`, the exact path
    // `nails::cable::shutdown()` uses at CLI/runner/server exit.
    srv.shutdown();

    assert_eq!(nails_cable::message::count(Some(&db)).unwrap(), 1, "shutdown() must flush queued batched writes before returning");
}
