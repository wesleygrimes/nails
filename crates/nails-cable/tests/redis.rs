#![cfg(feature = "redis")]

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener as StdTcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use nails::cable::{ActionData, Cable, Channel, ChannelCtx, SubscriptionAdapter, serve_on};
use nails::error::Result;
use nails::testing::json;
use nails_cable::{RedisAdapter, RedisCableConfig};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMsg;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

// ---------------------------------------------------------------------------
// Minimal in-process RESP2 Redis pub/sub server for deterministic testing
// ---------------------------------------------------------------------------

struct MockRedisState {
    next_id: AtomicU64,
    clients: Mutex<HashMap<u64, Arc<Mutex<TcpStream>>>>,
    channels: Mutex<HashMap<String, HashSet<u64>>>,
    client_names: Mutex<Vec<String>>,
    subscribed_channels: Mutex<Vec<String>>,
    stopped: AtomicBool,
}

struct MockRedisServer {
    addr: SocketAddr,
    state: Arc<MockRedisState>,
}

impl MockRedisServer {
    fn start() -> Self {
        let listener = StdTcpListener::bind("127.0.0.1:0").expect("bind mock redis");
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(MockRedisState {
            next_id: AtomicU64::new(1),
            clients: Mutex::new(HashMap::new()),
            channels: Mutex::new(HashMap::new()),
            client_names: Mutex::new(Vec::new()),
            subscribed_channels: Mutex::new(Vec::new()),
            stopped: AtomicBool::new(false),
        });

        let st = state.clone();
        thread::spawn(move || {
            for stream in listener.incoming() {
                if st.stopped.load(Ordering::Acquire) {
                    break;
                }
                let Ok(stream) = stream else { break };
                let client_state = st.clone();
                thread::spawn(move || handle_mock_client(stream, client_state));
            }
        });

        Self { addr, state }
    }

    fn url(&self) -> String {
        format!("redis://{}/0", self.addr)
    }

    /// Force-closes all currently subscribed client sockets to simulate a Redis restart/drop.
    fn drop_all_subscribers(&self) {
        let sub_ids: HashSet<u64> = self.state.channels.lock().unwrap().values().flat_map(|s| s.iter().copied()).collect();
        let clients = self.state.clients.lock().unwrap();
        for id in sub_ids {
            if let Some(stream) = clients.get(&id) {
                let _ = stream.lock().unwrap().shutdown(Shutdown::Both);
            }
        }
    }
}

impl Drop for MockRedisServer {
    fn drop(&mut self) {
        self.state.stopped.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.addr);
        for stream in self.state.clients.lock().unwrap().values() {
            let _ = stream.lock().unwrap().shutdown(Shutdown::Both);
        }
    }
}

fn read_resp_command(reader: &mut BufReader<TcpStream>) -> std::io::Result<Option<Vec<String>>> {
    let mut line = String::new();
    let n = reader.read_line(&mut line)?;
    if n == 0 {
        return Ok(None);
    }
    let trimmed = line.trim_end_matches(['\r', '\n']);
    let Some(count_str) = trimmed.strip_prefix('*') else {
        return Ok(None);
    };
    let count: usize = count_str.parse().unwrap_or(0);
    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        let mut len_line = String::new();
        if reader.read_line(&mut len_line)? == 0 {
            return Ok(None);
        }
        let len: usize = len_line.trim_end_matches(['\r', '\n']).strip_prefix('$').and_then(|s| s.parse().ok()).unwrap_or(0);
        let mut buf = vec![0u8; len + 2];
        reader.read_exact(&mut buf)?;
        args.push(String::from_utf8_lossy(&buf[..len]).into_owned());
    }
    Ok(Some(args))
}

fn resp_bulk(s: &str) -> String {
    format!("${}\r\n{s}\r\n", s.len())
}

fn handle_mock_client(stream: TcpStream, state: Arc<MockRedisState>) {
    let id = state.next_id.fetch_add(1, Ordering::Relaxed);
    let writer = Arc::new(Mutex::new(stream.try_clone().expect("clone stream")));
    state.clients.lock().unwrap().insert(id, writer.clone());

    let mut reader = BufReader::new(stream);
    let mut my_channels: HashSet<String> = HashSet::new();

    while let Ok(Some(args)) = read_resp_command(&mut reader) {
        if args.is_empty() {
            continue;
        }
        let cmd = args[0].to_ascii_uppercase();
        match cmd.as_str() {
            "CLIENT" => {
                if args.len() >= 3 && args[1].eq_ignore_ascii_case("SETNAME") {
                    state.client_names.lock().unwrap().push(args[2].clone());
                }
                let _ = writer.lock().unwrap().write_all(b"+OK\r\n");
            }
            "PING" => {
                let _ = writer.lock().unwrap().write_all(b"+PONG\r\n");
            }
            "ROLE" => {
                let _ = writer.lock().unwrap().write_all(b"*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n");
            }
            "SELECT" | "AUTH" => {
                let _ = writer.lock().unwrap().write_all(b"+OK\r\n");
            }
            "SUBSCRIBE" => {
                for ch in &args[1..] {
                    if ch == "forbidden_acl" {
                        let _ = writer.lock().unwrap().write_all(b"-NOPERM this user has no permissions to access one of the channels\r\n");
                        continue;
                    }
                    my_channels.insert(ch.clone());
                    state.channels.lock().unwrap().entry(ch.clone()).or_default().insert(id);
                    state.subscribed_channels.lock().unwrap().push(ch.clone());
                    let frame = format!("*3\r\n{}subscribe\r\n{}:{}\r\n", "$9\r\n", resp_bulk(ch), my_channels.len());
                    let _ = writer.lock().unwrap().write_all(frame.as_bytes());
                }
            }
            "UNSUBSCRIBE" => {
                let targets: Vec<String> = if args.len() > 1 { args[1..].to_vec() } else { my_channels.iter().cloned().collect() };
                for ch in targets {
                    my_channels.remove(&ch);
                    if let Some(set) = state.channels.lock().unwrap().get_mut(&ch) {
                        set.remove(&id);
                    }
                    let frame = format!("*3\r\n$11\r\nunsubscribe\r\n{}:{}\r\n", resp_bulk(&ch), my_channels.len());
                    let _ = writer.lock().unwrap().write_all(frame.as_bytes());
                }
            }
            "PUBLISH" if args.len() >= 3 => {
                let ch = &args[1];
                let payload = &args[2];
                let targets: Vec<Arc<Mutex<TcpStream>>> = {
                    let chans = state.channels.lock().unwrap();
                    let clients = state.clients.lock().unwrap();
                    chans.get(ch).map_or_default(|ids| ids.iter().filter_map(|cid| clients.get(cid).cloned()).collect())
                };
                let msg_frame = format!("*3\r\n$7\r\nmessage\r\n{}{}", resp_bulk(ch), resp_bulk(payload));
                let mut delivered = 0usize;
                for target in targets {
                    if target.lock().unwrap().write_all(msg_frame.as_bytes()).is_ok() {
                        delivered += 1;
                    }
                }
                let reply = format!(":{delivered}\r\n");
                let _ = writer.lock().unwrap().write_all(reply.as_bytes());
            }
            _ => {
                let _ = writer.lock().unwrap().write_all(b"+OK\r\n");
            }
        }
    }

    // Cleanup on disconnect.
    state.clients.lock().unwrap().remove(&id);
    let mut chans = state.channels.lock().unwrap();
    for ch in my_channels {
        if let Some(set) = chans.get_mut(&ch) {
            set.remove(&id);
        }
    }
}

// ---------------------------------------------------------------------------
// RedisAdapter tests
// ---------------------------------------------------------------------------

#[test]
fn redis_adapter_subscribe_publish_unsubscribe_client_name_and_reconnect() {
    let mock = MockRedisServer::start();

    let mut cfg = RedisCableConfig::new();
    cfg.url(mock.url()).id("NailsRedisTest").reconnect_attempts(vec![Duration::from_millis(20), Duration::from_millis(20)]);
    let adapter = RedisAdapter::new(cfg).unwrap();

    let (ok_tx, ok_rx) = std::sync::mpsc::channel();
    let (msg_tx, msg_rx) = std::sync::mpsc::channel();
    let sub = adapter.subscribe(
        "chat_1",
        Arc::new(move |m| {
            let _ = msg_tx.send(m.to_string());
        }),
        Some(Box::new(move || {
            let _ = ok_tx.send(());
        })),
    );
    ok_rx.recv_timeout(Duration::from_secs(3)).expect("SUBSCRIBE on_success callback");

    // Verify CLIENT SETNAME and _action_cable_internal sentinel subscription.
    assert!(mock.state.client_names.lock().unwrap().iter().any(|n| n == "NailsRedisTest"));
    assert!(mock.state.subscribed_channels.lock().unwrap().iter().any(|c| c == "_action_cable_internal"));

    adapter.broadcast("chat_1", r#"{"hello":"redis"}"#).unwrap();
    assert_eq!(msg_rx.recv_timeout(Duration::from_secs(3)).unwrap(), r#"{"hello":"redis"}"#);

    // Simulate Redis dropping the subscriber connection: adapter must reconnect & resubscribe!
    mock.drop_all_subscribers();

    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    let mut recovered = false;
    while std::time::Instant::now() < deadline {
        let _ = adapter.broadcast("chat_1", r#"{"after_reconnect":true}"#);
        if let Ok(msg) = msg_rx.recv_timeout(Duration::from_millis(80))
            && msg == r#"{"after_reconnect":true}"#
        {
            recovered = true;
            break;
        }
    }
    assert!(recovered, "RedisAdapter did not reconnect and resubscribe after dropped socket");

    // Unsubscribe stops further delivery.
    adapter.unsubscribe("chat_1", sub);
    thread::sleep(Duration::from_millis(80));
    adapter.broadcast("chat_1", r#"{"ignored":true}"#).unwrap();
    assert!(msg_rx.recv_timeout(Duration::from_millis(120)).is_err());

    adapter.shutdown();
}

#[derive(Default)]
struct RedisChatChannel;

impl Channel for RedisChatChannel {
    fn subscribed(&mut self, ctx: &mut ChannelCtx) -> Result<()> {
        ctx.stream_from("redis_live_room")
    }

    fn perform(&mut self, action: &str, data: ActionData, ctx: &mut ChannelCtx) -> Result<()> {
        if action == "say" {
            ctx.broadcast("redis_live_room", &json!({ "body": data["body"] }))?;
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
async fn redis_adapter_cable_yml_channel_prefix_and_live_websocket() {
    let mock = MockRedisServer::start();

    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("config")).unwrap();
    std::fs::write(
        dir.path().join("config/cable.yml"),
        format!("production:\n  adapter: redis\n  url: {}\n  channel_prefix: redis_e2e\n  id: NailsRedisE2E\n", mock.url()),
    )
    .unwrap();

    let mut cable = Cable::new();
    nails_cable::install(&mut cable);
    cable.channel::<RedisChatChannel>().heartbeat_interval(Duration::ZERO);
    let srv = cable.build_for_env(dir.path(), "production", false).unwrap();
    assert_eq!(srv.pubsub().name(), "redis");
    // `prepare_schema` is a clean no-op when `adapter: redis`.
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

    let id = json!({ "channel": "RedisChatChannel" }).to_string();
    let sub = json!({ "command": "subscribe", "identifier": id }).to_string();
    c1.send(WsMsg::Text(sub.clone().into())).await.unwrap();
    c2.send(WsMsg::Text(sub.into())).await.unwrap();
    assert_eq!(next_non_ping(&mut c1).await, json!({ "identifier": id, "type": "confirm_subscription" }));
    assert_eq!(next_non_ping(&mut c2).await, json!({ "identifier": id, "type": "confirm_subscription" }));

    // Confirm Redis saw the single prefixed channel name `redis_e2e:redis_live_room`.
    assert!(mock.state.subscribed_channels.lock().unwrap().iter().any(|c| c == "redis_e2e:redis_live_room"));

    let say = json!({
        "command": "message",
        "identifier": id,
        "data": json!({ "action": "say", "body": "Hello Redis!" }).to_string(),
    })
    .to_string();
    c1.send(WsMsg::Text(say.into())).await.unwrap();

    let expected = json!({ "identifier": id, "message": { "body": "Hello Redis!" } });
    assert_eq!(next_non_ping(&mut c1).await, expected);
    assert_eq!(next_non_ping(&mut c2).await, expected);

    srv.shutdown();
}

#[test]
fn redis_live_server_when_env_set() {
    let Ok(url) = std::env::var("NAILS_TEST_REDIS_URL") else {
        eprintln!("skipping live Redis server test: NAILS_TEST_REDIS_URL not set");
        return;
    };
    if url.is_empty() {
        return;
    }

    let mut cfg = RedisCableConfig::new();
    cfg.url(url).id("nails_live_redis_test");
    let adapter = RedisAdapter::new(cfg).unwrap();

    let (ok_tx, ok_rx) = std::sync::mpsc::channel();
    let (msg_tx, msg_rx) = std::sync::mpsc::channel();
    let sub = adapter.subscribe(
        "nails_live_channel",
        Arc::new(move |m| {
            let _ = msg_tx.send(m.to_string());
        }),
        Some(Box::new(move || {
            let _ = ok_tx.send(());
        })),
    );
    ok_rx.recv_timeout(Duration::from_secs(3)).expect("SUBSCRIBE ack from live Redis");
    adapter.broadcast("nails_live_channel", r#"{"live":true}"#).unwrap();
    assert_eq!(msg_rx.recv_timeout(Duration::from_secs(3)).unwrap(), r#"{"live":true}"#);

    adapter.unsubscribe("nails_live_channel", sub);
    adapter.shutdown();
}

#[test]
fn redis_broadcaster_times_out_when_server_stalls() {
    // Bind a TCP socket that accepts connections and never replies, simulating a
    // half-open/blackholed Redis server.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let hold_open = Arc::new(AtomicBool::new(true));
    let hold_bg = hold_open.clone();
    let server = thread::spawn(move || {
        let mut conns = Vec::new();
        listener.set_nonblocking(true).unwrap();
        while hold_bg.load(Ordering::Relaxed) {
            if let Ok((stream, _)) = listener.accept() {
                conns.push(stream);
            }
            thread::sleep(Duration::from_millis(10));
        }
    });

    let mut cfg = RedisCableConfig::new();
    cfg.url(format!("redis://{addr}/0")).broadcast_timeout(Duration::from_millis(150));
    let adapter = RedisAdapter::new(cfg).unwrap();

    let started = std::time::Instant::now();
    let err = adapter.broadcast("room", r#"{"hi":1}"#).unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(2), "broadcast hung instead of timing out: {:?}", started.elapsed());
    let msg = err.to_string();
    assert!(msg.contains("timed out") || msg.contains("Redis error"), "unexpected error: {msg}");

    hold_open.store(false, Ordering::Relaxed);
    adapter.shutdown();
    let _ = server.join();
}

#[test]
fn redis_acl_refused_channel_does_not_poison_healthy_subscribers() {
    let mock = MockRedisServer::start();
    let mut cfg = RedisCableConfig::new();
    cfg.url(mock.url()).reconnect_attempts(vec![Duration::ZERO, Duration::from_millis(50)]);
    let adapter = RedisAdapter::new(cfg).unwrap();

    let (ok_tx, ok_rx) = std::sync::mpsc::channel();
    let (msg_tx, msg_rx) = std::sync::mpsc::channel();

    // Subscribe to a channel that Redis refuses with `-NOPERM`, followed by a healthy channel.
    let _bad = adapter.subscribe("forbidden_acl", Arc::new(|_| {}), None);
    let good = adapter.subscribe(
        "healthy_room",
        Arc::new(move |m| {
            let _ = msg_tx.send(m.to_string());
        }),
        Some(Box::new(move || {
            let _ = ok_tx.send(());
        })),
    );

    ok_rx.recv_timeout(Duration::from_secs(3)).expect("healthy channel must still be acknowledged despite refused channel");
    adapter.broadcast("healthy_room", r#"{"alive":1}"#).unwrap();
    assert_eq!(msg_rx.recv_timeout(Duration::from_secs(3)).unwrap(), r#"{"alive":1}"#);

    adapter.unsubscribe("healthy_room", good);
    adapter.shutdown();
}

#[test]
fn redis_sentinel_fails_over_past_stalled_sentinel_within_timeout_and_shuts_down() {
    let mock_master = MockRedisServer::start();
    let master_port = mock_master.addr.port();

    // Sentinel #1: blackhole TCP listener that accepts and never replies.
    let blackhole = StdTcpListener::bind("127.0.0.1:0").unwrap();
    let blackhole_addr = blackhole.local_addr().unwrap();
    let stop_sentinels = Arc::new(AtomicBool::new(false));
    let stop_bh = stop_sentinels.clone();
    let bh_thread = thread::spawn(move || {
        let mut conns = Vec::new();
        blackhole.set_nonblocking(true).unwrap();
        while !stop_bh.load(Ordering::Relaxed) {
            if let Ok((s, _)) = blackhole.accept() {
                conns.push(s);
            }
            thread::sleep(Duration::from_millis(10));
        }
    });

    // Sentinel #2: healthy mock Sentinel replying to `SENTINEL get-master-addr-by-name`.
    let good_sentinel = StdTcpListener::bind("127.0.0.1:0").unwrap();
    let good_sentinel_addr = good_sentinel.local_addr().unwrap();
    let stop_gs = stop_sentinels.clone();
    let gs_thread = thread::spawn(move || {
        good_sentinel.set_nonblocking(true).unwrap();
        while !stop_gs.load(Ordering::Relaxed) {
            if let Ok((stream, _)) = good_sentinel.accept() {
                stream.set_nonblocking(false).unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut writer = stream;
                while let Ok(Some(args)) = read_resp_command(&mut reader) {
                    if args.first().is_some_and(|c| c.eq_ignore_ascii_case("SENTINEL")) {
                        let port_str = master_port.to_string();
                        let reply = format!("*2\r\n{}{}", resp_bulk("127.0.0.1"), resp_bulk(&port_str));
                        let _ = writer.write_all(reply.as_bytes());
                    } else {
                        let _ = writer.write_all(b"+OK\r\n");
                    }
                }
            } else {
                thread::sleep(Duration::from_millis(10));
            }
        }
    });

    let mut cfg = RedisCableConfig::new();
    cfg.url("redis://mymaster")
        .sentinels(vec![format!("redis://{blackhole_addr}"), format!("redis://{good_sentinel_addr}")])
        .broadcast_timeout(Duration::from_millis(450));
    let adapter = RedisAdapter::new(cfg).unwrap();

    let (ok_tx, ok_rx) = std::sync::mpsc::channel();
    let (msg_tx, msg_rx) = std::sync::mpsc::channel();
    let sub = adapter.subscribe(
        "sentinel_room",
        Arc::new(move |m| {
            let _ = msg_tx.send(m.to_string());
        }),
        Some(Box::new(move || {
            let _ = ok_tx.send(());
        })),
    );
    ok_rx.recv_timeout(Duration::from_secs(3)).expect("listener must time out on blackhole sentinel #1 and connect via sentinel #2");
    adapter.broadcast("sentinel_room", r#"{"via":"sentinel"}"#).unwrap();
    assert_eq!(msg_rx.recv_timeout(Duration::from_secs(3)).unwrap(), r#"{"via":"sentinel"}"#);

    adapter.unsubscribe("sentinel_room", sub);
    let shutdown_start = std::time::Instant::now();
    adapter.shutdown();
    assert!(shutdown_start.elapsed() < Duration::from_secs(2), "shutdown hung: {:?}", shutdown_start.elapsed());

    stop_sentinels.store(true, Ordering::Relaxed);
    let _ = bh_thread.join();
    let _ = gs_thread.join();
}
