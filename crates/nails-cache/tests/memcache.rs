use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use nails::cache::{CacheError, CacheOptions, Store};
use nails::error::Error;
use nails::testing::{freeze_time, travel};
use nails_cache::{MemCacheConfig, MemCacheStore, raising_error_handler};

const REQ_MAGIC: u8 = 0x80;
const RES_MAGIC: u8 = 0x81;

const OP_GET: u8 = 0x00;
const OP_SET: u8 = 0x01;
const OP_ADD: u8 = 0x02;
const OP_DELETE: u8 = 0x04;
const OP_INCREMENT: u8 = 0x05;
const OP_DECREMENT: u8 = 0x06;
const OP_FLUSH: u8 = 0x08;
const OP_NOOP: u8 = 0x0a;
const OP_VERSION: u8 = 0x0b;
const OP_GETKQ: u8 = 0x0d;
const OP_STAT: u8 = 0x10;
const OP_SETQ: u8 = 0x11;
const OP_SASL_AUTH: u8 = 0x21;

const STATUS_OK: u16 = 0x0000;
const STATUS_KEY_NOT_FOUND: u16 = 0x0001;
const STATUS_KEY_EXISTS: u16 = 0x0002;
const STATUS_INCR_DECR_NON_NUMERIC: u16 = 0x0006;
const STATUS_AUTH_ERROR: u16 = 0x0020;

struct StoredItem {
    value: Vec<u8>,
    expires_at: Option<Instant>,
}

struct MockMemcachedState {
    entries: Mutex<HashMap<Vec<u8>, StoredItem>>,
    expected_auth: Option<(String, String)>,
    stopped: AtomicBool,
    clients: Mutex<Vec<TcpStream>>,
    evict_after_add_exists: AtomicBool,
}

struct MockMemcachedServer {
    addr: SocketAddr,
    state: Arc<MockMemcachedState>,
}

impl MockMemcachedServer {
    fn start(expected_auth: Option<(String, String)>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock memcached");
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(MockMemcachedState {
            entries: Mutex::new(HashMap::new()),
            expected_auth,
            stopped: AtomicBool::new(false),
            clients: Mutex::new(Vec::new()),
            evict_after_add_exists: AtomicBool::new(false),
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
                thread::spawn(move || handle_client(stream, client_state));
            }
        });

        Self { addr, state }
    }

    fn stop(&self) {
        self.state.stopped.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.addr);
        for s in self.state.clients.lock().unwrap().drain(..) {
            let _ = s.shutdown(Shutdown::Both);
        }
    }

    fn entry_count(&self) -> usize {
        self.state.entries.lock().unwrap().len()
    }
}

impl Drop for MockMemcachedServer {
    fn drop(&mut self) {
        self.stop();
    }
}

fn write_response(stream: &mut TcpStream, opcode: u8, status: u16, opaque: u32, extras: &[u8], key: &[u8], value: &[u8]) -> std::io::Result<()> {
    let total_body = (extras.len() + key.len() + value.len()) as u32;
    let mut header = [0u8; 24];
    header[0] = RES_MAGIC;
    header[1] = opcode;
    header[2..4].copy_from_slice(&(key.len() as u16).to_be_bytes());
    header[4] = extras.len() as u8;
    header[6..8].copy_from_slice(&status.to_be_bytes());
    header[8..12].copy_from_slice(&total_body.to_be_bytes());
    header[12..16].copy_from_slice(&opaque.to_be_bytes());

    stream.write_all(&header)?;
    if !extras.is_empty() {
        stream.write_all(extras)?;
    }
    if !key.is_empty() {
        stream.write_all(key)?;
    }
    if !value.is_empty() {
        stream.write_all(value)?;
    }
    stream.flush()
}

fn ttl_to_expiry(ttl: u32) -> Option<Instant> {
    if ttl == 0 {
        None
    } else if ttl <= 30 * 24 * 3600 {
        Some(Instant::now() + Duration::from_secs(u64::from(ttl)))
    } else {
        // Absolute Unix timestamp in Memcached protocol (> 30 days).
        let now_unix = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs();
        let remaining = u64::from(ttl).saturating_sub(now_unix);
        Some(Instant::now() + Duration::from_secs(remaining))
    }
}

fn get_live_entry(map: &mut HashMap<Vec<u8>, StoredItem>, key: &[u8]) -> Option<Vec<u8>> {
    if let Some(item) = map.get(key) {
        if item.expires_at.is_some_and(|exp| Instant::now() >= exp) {
            map.remove(key);
            return None;
        }
        return Some(item.value.clone());
    }
    None
}

fn handle_client(mut stream: TcpStream, state: Arc<MockMemcachedState>) {
    let mut authed = state.expected_auth.is_none();
    loop {
        if state.stopped.load(Ordering::Acquire) {
            break;
        }
        let mut header = [0u8; 24];
        if stream.read_exact(&mut header).is_err() {
            break;
        }
        if header[0] != REQ_MAGIC {
            break;
        }
        let opcode = header[1];
        let key_len = u16::from_be_bytes([header[2], header[3]]) as usize;
        let extras_len = header[4] as usize;
        let total_body = u32::from_be_bytes([header[8], header[9], header[10], header[11]]) as usize;
        let opaque = u32::from_be_bytes([header[12], header[13], header[14], header[15]]);

        let mut body = vec![0u8; total_body];
        if total_body > 0 && stream.read_exact(&mut body).is_err() {
            break;
        }
        let extras = &body[..extras_len];
        let key = &body[extras_len..extras_len + key_len];
        let value = &body[extras_len + key_len..];

        if opcode == OP_SASL_AUTH {
            let mut ok = false;
            if let Some((expected_user, expected_pass)) = &state.expected_auth {
                let mut expected = Vec::new();
                expected.push(0);
                expected.extend_from_slice(expected_user.as_bytes());
                expected.push(0);
                expected.extend_from_slice(expected_pass.as_bytes());
                ok = key == b"PLAIN" && value == expected.as_slice();
            }
            if ok {
                authed = true;
                let _ = write_response(&mut stream, opcode, STATUS_OK, opaque, &[], &[], &[]);
            } else {
                let _ = write_response(&mut stream, opcode, STATUS_AUTH_ERROR, opaque, &[], &[], b"Auth failure");
            }
            continue;
        }

        if !authed {
            let _ = write_response(&mut stream, opcode, STATUS_AUTH_ERROR, opaque, &[], &[], b"Auth required");
            continue;
        }

        let res = match opcode {
            OP_GET => {
                let mut map = state.entries.lock().unwrap();
                match get_live_entry(&mut map, key) {
                    Some(v) => write_response(&mut stream, opcode, STATUS_OK, opaque, &[0, 0, 0, 0], &[], &v),
                    None => write_response(&mut stream, opcode, STATUS_KEY_NOT_FOUND, opaque, &[], &[], &[]),
                }
            }
            OP_GETKQ => {
                let mut map = state.entries.lock().unwrap();
                if let Some(v) = get_live_entry(&mut map, key) {
                    write_response(&mut stream, opcode, STATUS_OK, opaque, &[0, 0, 0, 0], key, &v)
                } else {
                    Ok(())
                }
            }
            OP_SET | OP_SETQ => {
                let ttl = if extras.len() >= 8 { u32::from_be_bytes([extras[4], extras[5], extras[6], extras[7]]) } else { 0 };
                state.entries.lock().unwrap().insert(key.to_vec(), StoredItem { value: value.to_vec(), expires_at: ttl_to_expiry(ttl) });
                if opcode == OP_SET { write_response(&mut stream, opcode, STATUS_OK, opaque, &[], &[], &[]) } else { Ok(()) }
            }
            OP_ADD => {
                let ttl = if extras.len() >= 8 { u32::from_be_bytes([extras[4], extras[5], extras[6], extras[7]]) } else { 0 };
                let mut map = state.entries.lock().unwrap();
                if get_live_entry(&mut map, key).is_some() {
                    if state.evict_after_add_exists.swap(false, Ordering::AcqRel) {
                        map.remove(key);
                    }
                    write_response(&mut stream, opcode, STATUS_KEY_EXISTS, opaque, &[], &[], &[])
                } else {
                    map.insert(key.to_vec(), StoredItem { value: value.to_vec(), expires_at: ttl_to_expiry(ttl) });
                    write_response(&mut stream, opcode, STATUS_OK, opaque, &[], &[], &[])
                }
            }
            OP_DELETE => {
                let mut map = state.entries.lock().unwrap();
                let removed = get_live_entry(&mut map, key).is_some() && map.remove(key).is_some();
                let status = if removed { STATUS_OK } else { STATUS_KEY_NOT_FOUND };
                write_response(&mut stream, opcode, status, opaque, &[], &[], &[])
            }
            OP_INCREMENT | OP_DECREMENT => {
                let delta = u64::from_be_bytes(extras[0..8].try_into().unwrap());
                let initial = u64::from_be_bytes(extras[8..16].try_into().unwrap());
                let ttl = u32::from_be_bytes(extras[16..20].try_into().unwrap());
                let mut map = state.entries.lock().unwrap();
                if let Some(existing) = get_live_entry(&mut map, key) {
                    let parsed = std::str::from_utf8(&existing).ok().and_then(|s| s.trim().parse::<u64>().ok());
                    if let Some(current) = parsed {
                        let next = if opcode == OP_INCREMENT { current.saturating_add(delta) } else { current.saturating_sub(delta) };
                        let expires_at = map.get(key).and_then(|it| it.expires_at);
                        map.insert(key.to_vec(), StoredItem { value: next.to_string().into_bytes(), expires_at });
                        write_response(&mut stream, opcode, STATUS_OK, opaque, &[], &[], &next.to_be_bytes())
                    } else {
                        write_response(&mut stream, opcode, STATUS_INCR_DECR_NON_NUMERIC, opaque, &[], &[], &[])
                    }
                } else if ttl == 0xffff_ffff {
                    write_response(&mut stream, opcode, STATUS_KEY_NOT_FOUND, opaque, &[], &[], &[])
                } else {
                    map.insert(key.to_vec(), StoredItem { value: initial.to_string().into_bytes(), expires_at: ttl_to_expiry(ttl) });
                    write_response(&mut stream, opcode, STATUS_OK, opaque, &[], &[], &initial.to_be_bytes())
                }
            }
            OP_FLUSH => {
                state.entries.lock().unwrap().clear();
                write_response(&mut stream, opcode, STATUS_OK, opaque, &[], &[], &[])
            }
            OP_NOOP => write_response(&mut stream, opcode, STATUS_OK, opaque, &[], &[], &[]),
            OP_VERSION => write_response(&mut stream, opcode, STATUS_OK, opaque, &[], &[], b"1.6.mock"),
            OP_STAT => {
                let count = state.entries.lock().unwrap().len().to_string();
                write_response(&mut stream, opcode, STATUS_OK, opaque, &[], b"curr_items", count.as_bytes())
                    .and_then(|()| write_response(&mut stream, opcode, STATUS_OK, opaque, &[], b"version", b"1.6.mock"))
                    .and_then(|()| write_response(&mut stream, opcode, STATUS_OK, opaque, &[], &[], &[]))
            }
            _ => write_response(&mut stream, opcode, STATUS_KEY_NOT_FOUND, opaque, &[], &[], &[]),
        };
        if res.is_err() {
            break;
        }
    }
}

fn memcache_store(servers: Vec<String>, customize: impl FnOnce(&mut MemCacheConfig)) -> Store {
    let mut cfg = MemCacheConfig::new();
    cfg.servers(servers);
    customize(&mut cfg);
    MemCacheStore::new(cfg).unwrap().into_store()
}

#[test]
fn memcache_crud_multi_counters_ttl_escaping_and_local_cache() {
    let server = MockMemcachedServer::start(None);
    let store = memcache_store(vec![server.addr.to_string()], |_| {});

    assert_eq!(store.read::<String>("missing").unwrap(), None);
    assert!(store.write("greeting", &"hello memcached").unwrap());
    assert!(store.exist("greeting").unwrap());
    assert_eq!(store.read::<String>("greeting").unwrap().as_deref(), Some("hello memcached"));

    // Key escaping for spaces/control chars and long key truncation
    let weird_key = "user profile/100% ready\nkey";
    assert!(store.write(weird_key, &"escaped-ok").unwrap());
    assert_eq!(store.read::<String>(weird_key).unwrap().as_deref(), Some("escaped-ok"));
    let long_key = "m".repeat(400);
    assert!(store.write(&long_key, &"long-ok").unwrap());
    assert_eq!(store.read::<String>(&long_key).unwrap().as_deref(), Some("long-ok"));

    // unless_exist uses Memcached ADD
    assert!(!store.write_with("greeting", &"overwrite", &CacheOptions::new().unless_exist(true)).unwrap());
    assert_eq!(store.read::<String>("greeting").unwrap().as_deref(), Some("hello memcached"));
    assert!(store.write_with("brand_new", &"created", &CacheOptions::new().unless_exist(true)).unwrap());
    assert_eq!(store.read::<String>("brand_new").unwrap().as_deref(), Some("created"));

    // Multi operations (GETKQ+NOOP, SETQ+NOOP, pipelined DELETE)
    store.write_multi(&[("k1", 10_i64), ("k2", 20_i64), ("k3", 30_i64)]).unwrap();
    let read = store.read_multi::<i64, _>(&["k1", "k2", "missing"]).unwrap();
    assert_eq!(read.len(), 2);
    assert_eq!(read["k1"], 10);
    assert_eq!(read["k2"], 20);

    let fetched = store.fetch_multi::<i64, _, _>(&["k1", "k4"], |_| Ok(40)).unwrap();
    assert_eq!(fetched["k1"], 10);
    assert_eq!(fetched["k4"], 40);

    assert_eq!(store.delete_multi(&["k1", "k2", "missing"]).unwrap(), 2);
    assert!(!store.exist("k1").unwrap());
    assert!(store.exist("k3").unwrap());

    // Counters (binary INCREMENT / DECREMENT, raw mode)
    assert_eq!(store.increment("hits", 1).unwrap(), Some(1));
    assert_eq!(store.increment("hits", 4).unwrap(), Some(5));
    assert_eq!(store.decrement("hits", 2).unwrap(), Some(3));
    assert_eq!(store.read_counter("hits").unwrap(), Some(3));

    // race_condition_ttl keeps entry alive in Memcached past expires_in (+5 min padding)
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

    // LocalCache caches reads inside block and clears on delete
    store.with_local_cache(|| {
        assert_eq!(store.read::<String>("greeting").unwrap().as_deref(), Some("hello memcached"));
        assert!(store.delete("greeting").unwrap());
        assert_eq!(store.read::<String>("greeting").unwrap(), None);
    });

    // stats + clear
    let mc = store.downcast_ref::<MemCacheStore>().unwrap();
    let stats = mc.stats().unwrap();
    assert_eq!(stats.len(), 1);
    let server_stats = &stats[&server.addr.to_string()];
    assert_eq!(server_stats.get("version").map(String::as_str), Some("1.6.mock"));

    // cleanup / delete_matched are unsupported
    assert!(matches!(store.cleanup(), Err(Error::Cache(CacheError::NotSupported(_)))));

    store.clear().unwrap();
    assert_eq!(store.read::<i64>("k3").unwrap(), None);
}

#[test]
fn memcache_maglev_clustering_and_dead_server_failover() {
    let s1 = MockMemcachedServer::start(None);
    let s2 = MockMemcachedServer::start(None);
    let s3 = MockMemcachedServer::start(None);

    let store = memcache_store(vec![s1.addr.to_string(), s2.addr.to_string(), s3.addr.to_string()], |cfg| {
        cfg.pool_timeout(Duration::from_millis(200)).down_retry_delay(Duration::from_secs(30));
    });

    let items: Vec<(String, i64)> = (0..60).map(|i| (format!("cluster_key_{i}"), i)).collect();
    store.write_multi(&items).unwrap();

    // All three servers receive a slice of keys via Maglev consistent hashing.
    assert!(s1.entry_count() > 0);
    assert!(s2.entry_count() > 0);
    assert!(s3.entry_count() > 0);
    assert_eq!(s1.entry_count() + s2.entry_count() + s3.entry_count(), 60);

    let keys: Vec<String> = items.iter().map(|(k, _)| k.clone()).collect();
    let got = store.read_multi::<i64, _>(&keys).unwrap();
    assert_eq!(got.len(), 60);

    // Batched multi-server write_multi_with(unless_exist) and delete_multi.
    let nx_ok = store.write_multi_with(&[("cluster_key_0", 999_i64), ("cluster_brand_new", 777_i64)], &CacheOptions::new().unless_exist(true)).unwrap();
    assert!(!nx_ok);
    assert_eq!(store.read::<i64>("cluster_key_0").unwrap(), Some(0));
    assert_eq!(store.read::<i64>("cluster_brand_new").unwrap(), Some(777));
    assert_eq!(store.delete_multi(&["cluster_key_0", "cluster_brand_new", "cluster_missing"]).unwrap(), 2);
    assert_eq!(store.read::<i64>("cluster_brand_new").unwrap(), None);

    // Stop server 2; subsequent writes fail over to live servers instead of dying.
    s2.stop();
    let _ = store.write("after_failover", &"ok").unwrap();
    // At least reads/writes to surviving ring members succeed cleanly.
    let mut written_after = 0;
    for i in 0..10 {
        let key = format!("post_fail_{i}");
        if store.write(&key, &i).unwrap() && store.read::<i64>(&key).unwrap() == Some(i) {
            written_after += 1;
        }
    }
    assert!(written_after >= 6, "expected surviving cluster nodes to serve traffic, got {written_after}/10");
}

#[test]
fn memcache_sasl_plain_authentication() {
    let server = MockMemcachedServer::start(Some(("alice".to_string(), "s3cr3t".to_string())));

    // Valid credentials succeed.
    let good = memcache_store(vec![server.addr.to_string()], |cfg| {
        cfg.credentials("alice", "s3cr3t").error_handler(Some(raising_error_handler()));
    });
    assert!(good.write("auth_key", &"allowed").unwrap());
    assert_eq!(good.read::<String>("auth_key").unwrap().as_deref(), Some("allowed"));

    // Bad credentials raise when raising_error_handler is installed.
    let bad = memcache_store(vec![server.addr.to_string()], |cfg| {
        cfg.credentials("alice", "wrong").pool_timeout(Duration::from_millis(200)).error_handler(Some(raising_error_handler()));
    });
    assert!(bad.read::<String>("auth_key").is_err());
}

#[test]
fn memcache_failsafe_swallow_and_raising_handler() {
    // Bind and immediately drop a port so connections are guaranteed refused.
    let dead_addr = {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap()
    };

    // Default error handler swallows transient store failures.
    let tolerant = memcache_store(vec![dead_addr.to_string()], |cfg| {
        cfg.pool_timeout(Duration::from_millis(200)).connect_timeout(Duration::from_millis(200));
    });
    assert_eq!(tolerant.read::<String>("k").unwrap(), None);
    assert!(!tolerant.write("k", &"v").unwrap());
    assert!(!tolerant.delete("k").unwrap());

    // Custom raising_error_handler re-raises store errors.
    let strict = memcache_store(vec![dead_addr.to_string()], |cfg| {
        cfg.pool_timeout(Duration::from_millis(200)).connect_timeout(Duration::from_millis(200)).error_handler(Some(raising_error_handler()));
    });
    assert!(strict.read::<String>("k").is_err());
}

#[test]
fn memcache_live_server_smoke() {
    let Ok(servers) = std::env::var("NAILS_TEST_MEMCACHE_SERVERS") else {
        return;
    };
    let list: Vec<String> = servers.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect();
    if list.is_empty() {
        return;
    }

    let store = memcache_store(list, |cfg| {
        cfg.store_options.namespace = Some(nails::cache::Namespace::Static("nails_live_mc_test".into()));
    });
    assert!(store.write("live_key", &"hello_live_mc").unwrap());
    assert_eq!(store.read::<String>("live_key").unwrap().as_deref(), Some("hello_live_mc"));
    assert_eq!(store.increment("live_counter", 2).unwrap(), Some(2));
    assert_eq!(store.increment("live_counter", 3).unwrap(), Some(5));
    assert!(store.delete("live_key").unwrap());
    assert!(store.delete("live_counter").unwrap());
}

#[test]
fn memcache_increment_repairs_vanished_key_race_redacts_credentials_and_dispatches_cli() {
    use nails::cache::backend::CacheBackend;

    let server = MockMemcachedServer::start(None);
    let store = memcache_store(vec![server.addr.to_string()], |_| {});

    // 1. Simulate key expiring/evicting right after `add` returns KeyExists and before `increment`.
    //    `memcache` crate returns Ok(0) with TTL 0; our repair sets value = delta and restores TTL.
    assert_eq!(store.increment_with("racy_cnt", 1, &CacheOptions::new().expires_in(Duration::from_secs(60))).unwrap(), Some(1));
    server.state.evict_after_add_exists.store(true, Ordering::Release);
    assert_eq!(store.increment_with("racy_cnt", 5, &CacheOptions::new().expires_in(Duration::from_secs(60))).unwrap(), Some(5));
    assert_eq!(store.read_counter("racy_cnt").unwrap(), Some(5));
    {
        let entries = server.state.entries.lock().unwrap();
        let stored = entries.get(b"racy_cnt".as_slice()).expect("repaired counter stored");
        assert!(stored.expires_at.is_some(), "repaired counter must restore non-zero TTL");
    }

    // 2. Credentials are redacted from Debug, invalid-server errors, and stats() keys.
    let mut cfg = MemCacheConfig::new();
    cfg.server(format!("memcache://alice:s3cr3t@{}", server.addr)).credentials("alice", "s3cr3t");
    let dbg = format!("{cfg:?}");
    assert!(!dbg.contains("s3cr3t"), "Debug leaked Memcached password: {dbg}");

    let mut bad_cfg = MemCacheConfig::new();
    bad_cfg.server("memcache://alice:s3cr3t@bad host:notaport");
    let err = MemCacheStore::new(bad_cfg).err().unwrap().to_string();
    assert!(!err.contains("s3cr3t"), "error leaked Memcached password: {err}");

    let auth_server = MockMemcachedServer::start(Some(("alice".into(), "s3cr3t".into())));
    let authed = memcache_store(vec![format!("memcache://alice:s3cr3t@{}", auth_server.addr)], |_| {});
    let stats = authed.downcast_ref::<MemCacheStore>().unwrap().stats().unwrap();
    for k in stats.keys() {
        assert!(!k.contains("s3cr3t") && !k.contains("alice"), "stats key leaked credentials: {k}");
    }

    // 3. CLI cache:status and cache:clear dispatch to MemCacheStore; cache:expire returns NotSupported.
    let dir = tempfile::TempDir::new().unwrap();
    std::fs::create_dir_all(dir.path().join("config")).unwrap();
    std::fs::write(dir.path().join("config/cache.yml"), format!("production:\n  adapter: memcache\n  servers:\n    - {}\n", server.addr)).unwrap();
    let backend = nails_cache::SolidCacheBackend::new(nails_cache::SolidCacheConfig::default());
    let resolved = backend.resolve_store(dir.path(), "production", false).unwrap().unwrap();
    resolved.write("mc_cli_k", &"v").unwrap();
    assert!(backend.run_command("cache:status", &["cache:status".into()], dir.path(), "production").unwrap().is_ok());
    assert!(backend.run_command("cache:clear", &["cache:clear".into()], dir.path(), "production").unwrap().is_ok());
    assert_eq!(resolved.read::<String>("mc_cli_k").unwrap(), None);
    assert!(matches!(
        backend.run_command("cache:expire", &["cache:expire".into()], dir.path(), "production").unwrap(),
        Err(Error::Cache(CacheError::NotSupported(_)))
    ));
}
