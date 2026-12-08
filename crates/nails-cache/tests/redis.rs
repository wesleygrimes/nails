#![cfg(feature = "redis")]

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use nails::cache::{CacheError, CacheOptions, Namespace, Store};
use nails::error::Error;
use nails::testing::{freeze_time, travel};
use nails_cache::{RedisCacheConfig, RedisCacheStore, raising_error_handler};

struct StoredValue {
    bytes: Vec<u8>,
    expires_at: Option<Instant>,
}

struct MockRedisState {
    entries: Mutex<HashMap<Vec<u8>, StoredValue>>,
    stopped: AtomicBool,
    clients: Mutex<Vec<TcpStream>>,
    flushdb_calls: Mutex<usize>,
    /// Optional `CLUSTER SLOTS` topology: `(start_slot, end_slot, host, port)` entries.
    cluster_slots: Mutex<Vec<(u16, u16, String, u16)>>,
}

struct MockRedisCacheServer {
    addr: SocketAddr,
    state: Arc<MockRedisState>,
}

impl MockRedisCacheServer {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock redis");
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(MockRedisState {
            entries: Mutex::new(HashMap::new()),
            stopped: AtomicBool::new(false),
            clients: Mutex::new(Vec::new()),
            flushdb_calls: Mutex::new(0),
            cluster_slots: Mutex::new(Vec::new()),
        });

        let st = state.clone();
        thread::spawn(move || {
            for stream in listener.incoming() {
                if st.stopped.load(Ordering::Acquire) {
                    break;
                }
                let Ok(stream) = stream else { break };
                if let Ok(cloned) = stream.try_clone() {
                    st.clients.lock().unwrap().push(cloned);
                }
                let client_state = st.clone();
                thread::spawn(move || handle_redis_client(stream, client_state));
            }
        });

        Self { addr, state }
    }

    fn url(&self) -> String {
        format!("redis://{}/0", self.addr)
    }

    fn entry_count(&self) -> usize {
        self.state.entries.lock().unwrap().len()
    }

    fn flushdb_calls(&self) -> usize {
        *self.state.flushdb_calls.lock().unwrap()
    }

    fn set_cluster_slots(&self, slots: Vec<(u16, u16, String, u16)>) {
        *self.state.cluster_slots.lock().unwrap() = slots;
    }
}

impl Drop for MockRedisCacheServer {
    fn drop(&mut self) {
        self.state.stopped.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.addr);
        for s in self.state.clients.lock().unwrap().drain(..) {
            let _ = s.shutdown(Shutdown::Both);
        }
    }
}

fn read_resp_command(reader: &mut BufReader<TcpStream>) -> std::io::Result<Option<Vec<Vec<u8>>>> {
    let mut line = String::new();
    if reader.read_line(&mut line)? == 0 {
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
        buf.truncate(len);
        args.push(buf);
    }
    Ok(Some(args))
}

fn write_bulk(writer: &mut TcpStream, data: &[u8]) -> std::io::Result<()> {
    write!(writer, "${}\r\n", data.len())?;
    writer.write_all(data)?;
    writer.write_all(b"\r\n")
}

fn get_live(map: &mut HashMap<Vec<u8>, StoredValue>, key: &[u8]) -> Option<Vec<u8>> {
    if let Some(entry) = map.get(key) {
        if entry.expires_at.is_some_and(|e| Instant::now() >= e) {
            map.remove(key);
            return None;
        }
        return Some(entry.bytes.clone());
    }
    None
}

fn glob_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0, 0);
    let (mut star_pi, mut star_ti) = (None, 0);
    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

fn handle_redis_client(stream: TcpStream, state: Arc<MockRedisState>) {
    let Ok(writer_stream) = stream.try_clone() else { return };
    let mut reader = BufReader::new(stream);
    let mut writer = writer_stream;

    while let Ok(Some(args)) = read_resp_command(&mut reader) {
        if args.is_empty() {
            continue;
        }
        let cmd = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
        let res: std::io::Result<()> = match cmd.as_str() {
            "PING" => writer.write_all(b"+PONG\r\n"),
            "SELECT" | "CLIENT" | "AUTH" => writer.write_all(b"+OK\r\n"),
            "ROLE" => writer.write_all(b"*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n"),
            "GET" => {
                let mut map = state.entries.lock().unwrap();
                match get_live(&mut map, &args[1]) {
                    Some(v) => write_bulk(&mut writer, &v),
                    None => writer.write_all(b"$-1\r\n"),
                }
            }
            "GETDEL" => {
                let mut map = state.entries.lock().unwrap();
                let val = get_live(&mut map, &args[1]);
                map.remove(&args[1]);
                match val {
                    Some(v) => write_bulk(&mut writer, &v),
                    None => writer.write_all(b"$-1\r\n"),
                }
            }
            "MGET" => {
                let mut map = state.entries.lock().unwrap();
                let keys = &args[1..];
                write!(writer, "*{}\r\n", keys.len()).and_then(|()| {
                    for k in keys {
                        match get_live(&mut map, k) {
                            Some(v) => write_bulk(&mut writer, &v)?,
                            None => writer.write_all(b"$-1\r\n")?,
                        }
                    }
                    Ok(())
                })
            }
            "SET" => {
                let key = &args[1];
                let val = &args[2];
                let mut nx = false;
                let mut expires_at = None;
                let mut i = 3;
                while i < args.len() {
                    let flag = String::from_utf8_lossy(&args[i]).to_ascii_uppercase();
                    match flag.as_str() {
                        "NX" => {
                            nx = true;
                            i += 1;
                        }
                        "PX" if i + 1 < args.len() => {
                            let ms: u64 = String::from_utf8_lossy(&args[i + 1]).parse().unwrap_or(0);
                            expires_at = Some(Instant::now() + Duration::from_millis(ms));
                            i += 2;
                        }
                        "EX" if i + 1 < args.len() => {
                            let secs: u64 = String::from_utf8_lossy(&args[i + 1]).parse().unwrap_or(0);
                            expires_at = Some(Instant::now() + Duration::from_secs(secs));
                            i += 2;
                        }
                        _ => i += 1,
                    }
                }
                let mut map = state.entries.lock().unwrap();
                if nx && get_live(&mut map, key).is_some() {
                    writer.write_all(b"$-1\r\n")
                } else {
                    map.insert(key.clone(), StoredValue { bytes: val.clone(), expires_at });
                    writer.write_all(b"+OK\r\n")
                }
            }
            "UNLINK" | "DEL" => {
                let mut map = state.entries.lock().unwrap();
                let mut count = 0usize;
                for k in &args[1..] {
                    if get_live(&mut map, k).is_some() && map.remove(k).is_some() {
                        count += 1;
                    }
                }
                write!(writer, ":{count}\r\n")
            }
            "SCAN" => {
                let mut pattern = "*".to_string();
                let mut i = 2;
                while i + 1 < args.len() {
                    if String::from_utf8_lossy(&args[i]).eq_ignore_ascii_case("MATCH") {
                        pattern = String::from_utf8_lossy(&args[i + 1]).into_owned();
                        break;
                    }
                    i += 2;
                }
                let mut map = state.entries.lock().unwrap();
                let all_keys: Vec<Vec<u8>> = map.keys().cloned().collect();
                let mut matched = Vec::new();
                for k in all_keys {
                    if get_live(&mut map, &k).is_some() && glob_match(&pattern, &String::from_utf8_lossy(&k)) {
                        matched.push(k);
                    }
                }
                write!(writer, "*2\r\n$1\r\n0\r\n*{}\r\n", matched.len()).and_then(|()| {
                    for k in matched {
                        write_bulk(&mut writer, &k)?;
                    }
                    Ok(())
                })
            }
            "INCRBY" | "DECRBY" => {
                let key = &args[1];
                let delta: i64 = String::from_utf8_lossy(&args[2]).parse().unwrap_or(0);
                let signed_delta = if cmd == "INCRBY" { delta } else { -delta };
                let mut map = state.entries.lock().unwrap();
                let current = match get_live(&mut map, key) {
                    Some(v) => String::from_utf8_lossy(&v).parse::<i64>().unwrap_or(0),
                    None => 0,
                };
                let next = current + signed_delta;
                let expires_at = map.get(key).and_then(|e| e.expires_at);
                map.insert(key.clone(), StoredValue { bytes: next.to_string().into_bytes(), expires_at });
                write!(writer, ":{next}\r\n")
            }
            "EXPIRE" | "PEXPIRE" => {
                let key = &args[1];
                let raw: u64 = String::from_utf8_lossy(&args[2]).parse().unwrap_or(0);
                let dur = if cmd == "PEXPIRE" { Duration::from_millis(raw) } else { Duration::from_secs(raw) };
                let nx = args.get(3).is_some_and(|a| String::from_utf8_lossy(a).eq_ignore_ascii_case("NX"));
                let mut map = state.entries.lock().unwrap();
                let applied = if let Some(entry) = map.get_mut(key) {
                    if nx && entry.expires_at.is_some() {
                        0
                    } else if raw == 0 {
                        map.remove(key);
                        1
                    } else {
                        entry.expires_at = Some(Instant::now() + dur);
                        1
                    }
                } else {
                    0
                };
                write!(writer, ":{applied}\r\n")
            }
            "TTL" | "PTTL" => {
                let map = state.entries.lock().unwrap();
                let ttl: i64 = match map.get(&args[1]) {
                    None => -2,
                    Some(entry) => match entry.expires_at {
                        None => -1,
                        Some(exp) => {
                            let rem = exp.saturating_duration_since(Instant::now());
                            if cmd == "PTTL" { rem.as_millis() as i64 } else { rem.as_secs() as i64 }
                        }
                    },
                };
                write!(writer, ":{ttl}\r\n")
            }
            "FLUSHDB" => {
                state.entries.lock().unwrap().clear();
                *state.flushdb_calls.lock().unwrap() += 1;
                writer.write_all(b"+OK\r\n")
            }
            "INFO" => {
                let info = b"# Server\r\nredis_version:7.2.mock\r\nrole:master\r\n";
                write_bulk(&mut writer, info)
            }
            "CLUSTER" => {
                let slots = state.cluster_slots.lock().unwrap().clone();
                write!(writer, "*{}\r\n", slots.len()).and_then(|()| {
                    for (start, end, host, port) in slots {
                        write!(writer, "*3\r\n:{start}\r\n:{end}\r\n*2\r\n${}\r\n{host}\r\n:{port}\r\n", host.len())?;
                    }
                    Ok(())
                })
            }
            _ => writer.write_all(b"-ERR unknown command\r\n"),
        };
        if res.is_err() || writer.flush().is_err() {
            break;
        }
    }
}

fn redis_store(urls: Vec<String>, customize: impl FnOnce(&mut RedisCacheConfig)) -> Store {
    let mut cfg = RedisCacheConfig::new();
    cfg.urls(urls);
    customize(&mut cfg);
    RedisCacheStore::new(cfg).unwrap().into_store()
}

#[test]
fn redis_crud_getdel_multi_glob_counters_ttl_and_local_cache() {
    let server = MockRedisCacheServer::start();
    let store = redis_store(vec![server.url()], |_| {});

    assert_eq!(store.read::<String>("missing").unwrap(), None);
    assert!(store.write("greeting", &"hello redis").unwrap());
    assert!(store.exist("greeting").unwrap());
    assert_eq!(store.read::<String>("greeting").unwrap().as_deref(), Some("hello redis"));

    // read_with(delete: true) uses atomic GETDEL and clears LocalCache
    store.with_local_cache(|| {
        assert_eq!(store.read::<String>("greeting").unwrap().as_deref(), Some("hello redis"));
        let consumed: Option<String> = store.read_with("greeting", &CacheOptions::new().delete(true)).unwrap();
        assert_eq!(consumed.as_deref(), Some("hello redis"));
        assert_eq!(store.read::<String>("greeting").unwrap(), None);
    });
    assert!(!store.exist("greeting").unwrap());

    // unless_exist uses SET ... NX
    assert!(store.write_with("once", &"first", &CacheOptions::new().unless_exist(true)).unwrap());
    assert!(!store.write_with("once", &"second", &CacheOptions::new().unless_exist(true)).unwrap());
    assert_eq!(store.read::<String>("once").unwrap().as_deref(), Some("first"));

    // Multi operations (MGET, pipelined SET, UNLINK)
    store.write_multi(&[("k1", 1_i64), ("k2", 2_i64), ("user:1", 10_i64), ("user:2", 20_i64)]).unwrap();
    let got = store.read_multi::<i64, _>(&["k1", "k2", "missing"]).unwrap();
    assert_eq!(got.len(), 2);
    assert_eq!(got["k1"], 1);
    assert_eq!(got["k2"], 2);

    let fetched = store.fetch_multi::<i64, _, _>(&["k1", "k3"], |_| Ok(3)).unwrap();
    assert_eq!(fetched["k1"], 1);
    assert_eq!(fetched["k3"], 3);

    // delete_matched_glob uses SCAN + UNLINK; regex delete_matched returns InvalidArgument
    store.delete_matched_glob("user:*").unwrap();
    assert!(!store.exist("user:1").unwrap());
    assert!(!store.exist("user:2").unwrap());
    assert!(store.exist("k1").unwrap());
    let re = nails::cache::backend::Regex::new("k.*").unwrap();
    assert!(matches!(store.delete_matched(&re), Err(Error::Cache(CacheError::InvalidArgument(_)))));

    assert_eq!(store.delete_multi(&["k1", "k2", "missing"]).unwrap(), 2);
    assert!(!store.exist("k1").unwrap());
    assert!(store.exist("k3").unwrap());

    // Counters (INCRBY + EXPIRE NX)
    assert_eq!(store.increment_with("hits", 2, &CacheOptions::new().expires_in(Duration::from_secs(60))).unwrap(), Some(2));
    assert_eq!(store.increment("hits", 3).unwrap(), Some(5));
    assert_eq!(store.decrement("hits", 1).unwrap(), Some(4));
    assert_eq!(store.read_counter("hits").unwrap(), Some(4));

    // race_condition_ttl keeps entry alive in Redis past expires_in (+5 min padding)
    freeze_time(|| {
        let opts = CacheOptions::new().expires_in(Duration::from_secs(5)).race_condition_ttl(Duration::from_secs(30));
        assert_eq!(store.fetch_with("racy", &opts, |_, _| Ok("v1".to_string())).unwrap(), "v1");
        travel(Duration::from_secs(10), || {
            let mut stale_seen = None;
            let regenerated: String = store
                .fetch_with("racy", &opts, |_, _| {
                    stale_seen = store.read::<String>("racy").unwrap();
                    Ok("v2".to_string())
                })
                .unwrap();
            assert_eq!(stale_seen.as_deref(), Some("v1"));
            assert_eq!(regenerated, "v2");
            assert_eq!(store.read::<String>("racy").unwrap().as_deref(), Some("v2"));
        });
    });

    // stats + FLUSHDB clear (no namespace)
    let rc = store.downcast_ref::<RedisCacheStore>().unwrap();
    let stats = rc.stats().unwrap();
    assert_eq!(stats[&server.url()].get("redis_version").map(String::as_str), Some("7.2.mock"));

    assert!(matches!(store.cleanup(), Err(Error::Cache(CacheError::NotSupported(_)))));

    store.clear().unwrap();
    assert_eq!(server.flushdb_calls(), 1);
    assert_eq!(store.read::<i64>("k3").unwrap(), None);
}

#[test]
fn redis_multi_node_maglev_sharding_and_namespaced_clear() {
    let n1 = MockRedisCacheServer::start();
    let n2 = MockRedisCacheServer::start();
    let n3 = MockRedisCacheServer::start();

    let store_a = redis_store(vec![n1.url(), n2.url(), n3.url()], |cfg| {
        cfg.store_options.namespace = Some(Namespace::Static("app_a".into()));
    });
    let store_b = redis_store(vec![n1.url(), n2.url(), n3.url()], |cfg| {
        cfg.store_options.namespace = Some(Namespace::Static("app_b".into()));
    });

    let items: Vec<(String, i64)> = (0..60).map(|i| (format!("item_{i}"), i)).collect();
    store_a.write_multi(&items).unwrap();
    store_b.write("keep_me", &"safe").unwrap();

    // Distributed across all three Redis shards via Maglev.
    assert!(n1.entry_count() > 0);
    assert!(n2.entry_count() > 0);
    assert!(n3.entry_count() > 0);

    // Namespaced clear uses SCAN+UNLINK (not FLUSHDB) and leaves other namespaces intact.
    store_a.clear().unwrap();
    assert_eq!(n1.flushdb_calls() + n2.flushdb_calls() + n3.flushdb_calls(), 0);
    assert_eq!(store_a.read::<i64>("item_0").unwrap(), None);
    assert_eq!(store_b.read::<String>("keep_me").unwrap().as_deref(), Some("safe"));
}

#[test]
fn redis_sentinel_master_discovery() {
    let master = MockRedisCacheServer::start();
    let master_port = master.addr.port();

    let sentinel = TcpListener::bind("127.0.0.1:0").unwrap();
    let sentinel_addr = sentinel.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_flag = stop.clone();

    let handle = thread::spawn(move || {
        sentinel.set_nonblocking(true).unwrap();
        while !stop_flag.load(Ordering::Relaxed) {
            if let Ok((stream, _)) = sentinel.accept() {
                stream.set_nonblocking(false).unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut writer = stream;
                while let Ok(Some(args)) = read_resp_command(&mut reader) {
                    if args.first().is_some_and(|c| String::from_utf8_lossy(c).eq_ignore_ascii_case("SENTINEL")) {
                        let port_str = master_port.to_string();
                        let reply = format!("*2\r\n$9\r\n127.0.0.1\r\n${}\r\n{port_str}\r\n", port_str.len());
                        let _ = writer.write_all(reply.as_bytes());
                    } else {
                        let _ = writer.write_all(b"+OK\r\n");
                    }
                    let _ = writer.flush();
                }
            } else {
                thread::sleep(Duration::from_millis(10));
            }
        }
    });

    let store = redis_store(vec!["redis://mymaster".to_string()], |cfg| {
        cfg.sentinels(vec![format!("redis://{sentinel_addr}")]);
    });
    assert!(store.write("via_sentinel", &"ok").unwrap());
    assert_eq!(store.read::<String>("via_sentinel").unwrap().as_deref(), Some("ok"));

    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();
}

#[test]
fn redis_failsafe_swallow_and_raising_handler() {
    let dead_addr = {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap()
    };
    let dead_url = format!("redis://{dead_addr}/0");

    // Default error handler swallows transient Redis failures.
    let tolerant = redis_store(vec![dead_url.clone()], |cfg| {
        cfg.pool_timeout(Duration::from_millis(200)).connect_timeout(Duration::from_millis(200));
    });
    assert_eq!(tolerant.read::<String>("k").unwrap(), None);
    assert!(!tolerant.write("k", &"v").unwrap());
    assert!(!tolerant.delete("k").unwrap());

    // Custom raising_error_handler re-raises Redis errors.
    let strict = redis_store(vec![dead_url], |cfg| {
        cfg.pool_timeout(Duration::from_millis(200)).connect_timeout(Duration::from_millis(200)).error_handler(Some(raising_error_handler()));
    });
    assert!(strict.read::<String>("k").is_err());
}

#[test]
fn redis_live_server_smoke() {
    let Ok(url) = std::env::var("NAILS_TEST_REDIS_URL") else {
        return;
    };
    let store = redis_store(vec![url], |cfg| {
        cfg.store_options.namespace = Some(Namespace::Static("nails_live_redis_cache_test".into()));
    });

    assert!(store.write("hello", &"live_redis").unwrap());
    assert_eq!(store.read::<String>("hello").unwrap().as_deref(), Some("live_redis"));
    let consumed: Option<String> = store.read_with("hello", &CacheOptions::new().delete(true)).unwrap();
    assert_eq!(consumed.as_deref(), Some("live_redis"));
    assert_eq!(store.read::<String>("hello").unwrap(), None);

    store.write_multi(&[("p:1", 1_i64), ("p:2", 2_i64)]).unwrap();
    store.delete_matched_glob("p:*").unwrap();
    assert!(!store.exist("p:1").unwrap());
    assert!(!store.exist("p:2").unwrap());

    assert_eq!(store.increment("live_cnt", 3).unwrap(), Some(3));
    assert_eq!(store.decrement("live_cnt", 1).unwrap(), Some(2));
    store.clear().unwrap();
}

#[test]
fn redis_single_connection_pool_counter_credential_redaction_and_cli_dispatch() {
    use nails::cache::backend::CacheBackend;

    let server = MockRedisCacheServer::start();

    // 1. pool_size: 1 with expiring counter must not deadlock on a nested pool checkout.
    let single_pool = redis_store(vec![server.url()], |cfg| {
        cfg.pool_size(1).pool_timeout(Duration::from_millis(300)).error_handler(Some(raising_error_handler()));
    });
    assert_eq!(single_pool.increment_with("pool1_cnt", 2, &CacheOptions::new().expires_in(Duration::from_secs(60))).unwrap(), Some(2));
    assert_eq!(single_pool.increment_with("pool1_cnt", 3, &CacheOptions::new().expires_in(Duration::from_secs(60))).unwrap(), Some(5));

    // 2. Credentials are redacted from Debug, invalid-URL errors, and stats() keys.
    let mut secret_cfg = RedisCacheConfig::new();
    secret_cfg.url(format!("redis://alice:s3cr3t@{}/0", server.addr)).sentinels(vec!["redis://:sentpass@127.0.0.1:26379".into()]);
    let dbg = format!("{secret_cfg:?}");
    assert!(!dbg.contains("s3cr3t"), "Debug leaked Redis password: {dbg}");
    assert!(!dbg.contains("sentpass"), "Debug leaked Sentinel password: {dbg}");

    let mut bad_cfg = RedisCacheConfig::new();
    bad_cfg.url("redis://alice:s3cr3t@bad host:notaport/0");
    let err = RedisCacheStore::new(bad_cfg).err().unwrap().to_string();
    assert!(!err.contains("s3cr3t"), "error message leaked Redis password: {err}");

    let authed_store = redis_store(vec![format!("redis://alice:s3cr3t@{}/0", server.addr)], |_| {});
    let stats = authed_store.downcast_ref::<RedisCacheStore>().unwrap().stats().unwrap();
    assert!(stats.contains_key(&server.url()));
    for k in stats.keys() {
        assert!(!k.contains("s3cr3t") && !k.contains("alice"), "stats key leaked credentials: {k}");
    }

    // 3. CLI cache:status and cache:clear dispatch to RedisCacheStore; cache:expire returns NotSupported.
    let dir = tempfile::TempDir::new().unwrap();
    std::fs::create_dir_all(dir.path().join("config")).unwrap();
    std::fs::write(dir.path().join("config/cache.yml"), format!("production:\n  adapter: redis\n  url: {}\n", server.url())).unwrap();
    let backend = nails_cache::SolidCacheBackend::new(nails_cache::SolidCacheConfig::default());
    let resolved = backend.resolve_store(dir.path(), "production", false).unwrap().unwrap();
    resolved.write("cli_k", &"v").unwrap();
    assert!(backend.run_command("cache:status", &["cache:status".into()], dir.path(), "production").unwrap().is_ok());
    assert!(backend.run_command("cache:clear", &["cache:clear".into()], dir.path(), "production").unwrap().is_ok());
    assert_eq!(resolved.read::<String>("cli_k").unwrap(), None);
    assert!(matches!(
        backend.run_command("cache:expire", &["cache:expire".into()], dir.path(), "production").unwrap(),
        Err(Error::Cache(CacheError::NotSupported(_)))
    ));
}

#[test]
fn redis_cluster_mode_slot_routing_multi_ops_counters_glob_stats_and_clear() {
    let n1 = MockRedisCacheServer::start();
    let n2 = MockRedisCacheServer::start();

    let topology = vec![(0_u16, 8191_u16, "127.0.0.1".to_string(), n1.addr.port()), (8192_u16, 16383_u16, "127.0.0.1".to_string(), n2.addr.port())];
    n1.set_cluster_slots(topology.clone());
    n2.set_cluster_slots(topology);

    // YAML `cluster: true` + `nodes:` parses into RedisCacheConfig::cluster = true.
    let yaml = format!("production:\n  adapter: redis\n  cluster: true\n  nodes:\n    - {}\n    - {}\n", n1.url(), n2.url());
    let parsed = nails_cache::CacheEnvConfig::from_yaml(std::path::Path::new("/tmp"), &yaml, "production").unwrap().unwrap();
    assert!(parsed.redis.cluster);
    assert_eq!(parsed.redis.urls.len(), 2);

    let store = redis_store(vec![n1.url(), n2.url()], |cfg| {
        cfg.cluster(true).error_handler(Some(raising_error_handler()));
    });

    // Multi-key writes and reads span both slot halves without CROSSSLOT errors.
    let items: Vec<(String, i64)> = (0..40).map(|i| (format!("cl_key_{i}"), i)).collect();
    assert!(store.write_multi(&items).unwrap());
    assert!(n1.entry_count() > 0, "expected keys routed to first slot range");
    assert!(n2.entry_count() > 0, "expected keys routed to second slot range");
    assert_eq!(n1.entry_count() + n2.entry_count(), 40);

    let keys: Vec<String> = items.iter().map(|(k, _)| k.clone()).collect();
    let read = store.read_multi::<i64, _>(&keys).unwrap();
    assert_eq!(read.len(), 40);
    for i in 0..40 {
        assert_eq!(read[&format!("cl_key_{i}")], i);
    }

    // Single-key CRUD, GETDEL, unless_exist, counters.
    assert!(store.write_with("cl_once", &"first", &CacheOptions::new().unless_exist(true)).unwrap());
    assert!(!store.write_with("cl_once", &"second", &CacheOptions::new().unless_exist(true)).unwrap());
    let taken: Option<String> = store.read_with("cl_once", &CacheOptions::new().delete(true)).unwrap();
    assert_eq!(taken.as_deref(), Some("first"));
    assert_eq!(store.read::<String>("cl_once").unwrap(), None);

    assert_eq!(store.increment_with("cl_cnt", 3, &CacheOptions::new().expires_in(Duration::from_secs(60))).unwrap(), Some(3));
    assert_eq!(store.decrement("cl_cnt", 1).unwrap(), Some(2));
    // Sub-second counter TTL must use millisecond expiration rather than truncating to 0 and deleting the key.
    assert_eq!(store.increment_with("cl_subsec", 1, &CacheOptions::new().expires_in(Duration::from_millis(500))).unwrap(), Some(1));
    assert_eq!(store.read_counter("cl_subsec").unwrap(), Some(1));

    // Nested `store_options: { cluster: true }` is honored, and `cluster: true` + `sentinels:` fails fast.
    let yaml_nested = r#"
production:
  adapter: redis
  nodes:
    - redis://127.0.0.1:7000
  store_options:
    cluster: true
"#;
    let parsed_nested =
        nails_cache::CacheEnvConfig::from_yaml_with_base(std::path::Path::new("."), yaml_nested, "production", nails_cache::SolidCacheConfig::default())
            .unwrap()
            .unwrap();
    assert!(parsed_nested.redis.cluster);
    let mut bad_cfg = RedisCacheConfig::new();
    bad_cfg.url(n1.url()).cluster(true).sentinels(vec![n2.url()]);
    assert!(RedisCacheStore::new(bad_cfg).is_err());

    // delete_multi across both cluster nodes.
    assert_eq!(store.delete_multi(&keys[..10]).unwrap(), 10);
    assert_eq!(store.read_multi::<i64, _>(&keys).unwrap().len(), 30);

    // delete_matched_glob scans and unlinks across both primaries.
    store.delete_matched_glob("cl_key_*").unwrap();
    assert_eq!(store.read_multi::<i64, _>(&keys).unwrap().len(), 0);

    // stats() collects INFO from both primaries.
    let stats = store.downcast_ref::<RedisCacheStore>().unwrap().stats().unwrap();
    assert_eq!(stats.len(), 2);

    // clear() runs FLUSHDB across all primaries.
    store.clear().unwrap();
    assert_eq!(n1.flushdb_calls(), 1);
    assert_eq!(n2.flushdb_calls(), 1);
}
