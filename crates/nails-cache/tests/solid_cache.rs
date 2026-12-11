use std::time::Duration;

use nails::cache::{CacheError, CacheOptions, Store};
use nails::db::{Config as DbConfig, ToValue};
use nails::jobs::Jobs;
use nails::prelude::*;
use nails::testing::{assert_enqueued_jobs, freeze_time, perform_enqueued_jobs, travel};
use nails_cache::{ClearWith, ExpiryJob, ExpiryMethod, SolidCacheConfig, SolidCacheStore, entry, schema, size};
use tempfile::TempDir;

fn sqlite_store(dir: &TempDir, name: &str, customize: impl FnOnce(&mut SolidCacheConfig)) -> Store {
    let mut cfg = SolidCacheConfig::new();
    cfg.database(DbConfig::Sqlite(dir.path().join(name)));
    customize(&mut cfg);
    let solid = SolidCacheStore::new(cfg).unwrap();
    solid.setup().unwrap();
    solid.into_store()
}

#[test]
fn solid_cache_core_crud_multi_counters_and_local_cache() {
    let dir = TempDir::new().unwrap();
    schema::reset_thread_cache();
    let store = sqlite_store(&dir, "cache.sqlite3", |_| {});

    assert_eq!(store.read::<String>("missing").unwrap(), None);
    assert!(store.write("greeting", &"hello solid cache").unwrap());
    assert!(store.exist("greeting").unwrap());
    assert_eq!(store.read::<String>("greeting").unwrap().as_deref(), Some("hello solid cache"));

    // unless_exist respects live entries and overwrites expired entries
    freeze_time(|| {
        store.write_with("once", &"first", &CacheOptions::new().expires_in(Duration::from_secs(5))).unwrap();
        assert!(!store.write_with("once", &"second", &CacheOptions::new().unless_exist(true)).unwrap());
        assert_eq!(store.read::<String>("once").unwrap().as_deref(), Some("first"));

        travel(Duration::from_secs(10), || {
            assert!(store.write_with("once", &"second", &CacheOptions::new().unless_exist(true)).unwrap());
            assert_eq!(store.read::<String>("once").unwrap().as_deref(), Some("second"));
        });
    });

    // Multi operations
    store.write_multi(&[("k1", 1_i64), ("k2", 2_i64), ("k3", 3_i64)]).unwrap();
    let read = store.read_multi::<i64, _>(&["k1", "k2", "k99"]).unwrap();
    assert_eq!(read.len(), 2);
    assert_eq!(read["k1"], 1);
    assert_eq!(read["k2"], 2);

    let fetched = store.fetch_multi::<i64, _, _>(&["k1", "k4"], |_| Ok(4)).unwrap();
    assert_eq!(fetched["k1"], 1);
    assert_eq!(fetched["k4"], 4);

    assert_eq!(store.delete_multi(&["k1", "k2", "missing"]).unwrap(), 2);
    assert!(!store.exist("k1").unwrap());
    assert!(store.exist("k3").unwrap());

    // Counters preserve expires_at and handle legacy raw ASCII integers
    freeze_time(|| {
        assert_eq!(store.increment_with("hits", 1, &CacheOptions::new().expires_in(Duration::from_secs(10))).unwrap(), Some(1));
        assert_eq!(store.increment("hits", 4).unwrap(), Some(5));
        assert_eq!(store.decrement("hits", 2).unwrap(), Some(3));
        assert_eq!(store.read_counter("hits").unwrap(), Some(3));

        travel(Duration::from_secs(15), || {
            assert_eq!(store.read_counter("hits").unwrap(), None);
            assert_eq!(store.increment("hits", 1).unwrap(), Some(1));
        });
    });

    // Legacy raw numeric value directly in DB (`/\A\d+\z/` compatibility)
    let solid = store.downcast_ref::<SolidCacheStore>().unwrap();
    let enc = nails_cache::LazyEncryptor::new(false, None);
    solid.connections().with("cache", |conn| entry::write(conn, b"legacy_counter", b"41", &enc)).unwrap();
    assert_eq!(store.increment("legacy_counter", 1).unwrap(), Some(42));

    // cleanup is unsupported in Solid Cache (matches SolidCache::Store::Api#cleanup)
    assert!(matches!(store.cleanup(), Err(Error::Cache(CacheError::NotSupported(_)))));

    // LocalCache caches inside block and clears on delete
    store.with_local_cache(|| {
        assert_eq!(store.read::<String>("greeting").unwrap().as_deref(), Some("hello solid cache"));
        assert!(store.delete("greeting").unwrap());
        assert_eq!(store.read::<String>("greeting").unwrap(), None);
    });

    // clear with Delete & Truncate
    store.clear().unwrap();
    assert_eq!(store.read::<i64>("k3").unwrap(), None);
    store.shutdown();
}

#[test]
fn solid_cache_maglev_sharding_across_four_databases() {
    let dir = TempDir::new().unwrap();
    schema::reset_thread_cache();

    let shards = [
        ("shard_one", DbConfig::Sqlite(dir.path().join("s1.sqlite3"))),
        ("shard_two", DbConfig::Sqlite(dir.path().join("s2.sqlite3"))),
        ("shard_three", DbConfig::Sqlite(dir.path().join("s3.sqlite3"))),
        ("shard_four", DbConfig::Sqlite(dir.path().join("s4.sqlite3"))),
    ];

    let mut cfg = SolidCacheConfig::new();
    cfg.databases(shards.clone()).clear_with(ClearWith::Delete);
    let solid = SolidCacheStore::new(cfg).unwrap();
    solid.setup().unwrap();
    let store = solid.into_store();

    let items: Vec<(String, i64)> = (0..60).map(|i| (format!("key_{i}"), i)).collect();
    store.write_multi(&items).unwrap();

    let keys: Vec<String> = items.iter().map(|(k, _)| k.clone()).collect();
    let all = store.read_multi::<i64, _>(&keys).unwrap();
    assert_eq!(all.len(), 60);
    for i in 0..60 {
        assert_eq!(all[&format!("key_{i}")], i);
    }

    // Every shard should have received a subset of keys and report stats.
    let stats = store.downcast_ref::<SolidCacheStore>().unwrap().stats().unwrap();
    assert_eq!(stats.connections, 4);
    assert_eq!(stats.connection_stats.len(), 4);
    let total_entries: i64 = stats.connection_stats.values().map(|s| s.entries).sum();
    assert_eq!(total_entries, 60);
    for (name, shard_stat) in &stats.connection_stats {
        assert!(shard_stat.entries > 0, "expected shard {name} to hold some keys");
    }

    // delete_multi deletes across all shards.
    let deleted = store.delete_multi(&keys[..20]).unwrap();
    assert_eq!(deleted, 20);
    assert_eq!(store.read_multi::<i64, _>(&keys).unwrap().len(), 40);

    // clear empties every shard.
    store.clear().unwrap();
    assert_eq!(store.read_multi::<i64, _>(&keys).unwrap().len(), 0);
    store.shutdown();
}

#[test]
fn solid_cache_encryption_and_unencrypted_fallback() {
    let dir = TempDir::new().unwrap();
    schema::reset_thread_cache();
    let db_path = dir.path().join("enc.sqlite3");

    // Write an unencrypted legacy entry first.
    let plain_store = sqlite_store(&dir, "enc.sqlite3", |_| {});
    plain_store.write("legacy", &"plain-secret").unwrap();
    plain_store.shutdown();

    // Open encrypted store on the same DB.
    let enc_store = sqlite_store(&dir, "enc.sqlite3", |cfg| {
        cfg.encryption_key([0xAB; 32]);
    });
    assert_eq!(enc_store.read::<String>("legacy").unwrap().as_deref(), Some("plain-secret"));

    enc_store.write("secret", &"top-secret-payload").unwrap();
    assert_eq!(enc_store.read::<String>("secret").unwrap().as_deref(), Some("top-secret-payload"));

    // Verify raw DB blob does not contain the plaintext.
    let raw_conn = nails::db::Connection::open(&DbConfig::Sqlite(db_path)).unwrap();
    let rows = raw_conn.query("SELECT value FROM solid_cache_entries WHERE key = ?", &[b"secret".as_slice().to_value()]).unwrap();
    let raw_blob: Vec<u8> = rows[0].get_index(0).unwrap();
    assert!(raw_blob.starts_with(b"SCACHE1:"));
    assert!(!String::from_utf8_lossy(&raw_blob).contains("top-secret-payload"));
    enc_store.shutdown();
}

#[test]
fn solid_cache_size_estimation_matches_solid_cache_vectors() {
    let dir = TempDir::new().unwrap();
    schema::reset_thread_cache();
    let db = DbConfig::Sqlite(dir.path().join("size.sqlite3"));
    schema::ensure_table(Some(&db)).unwrap();

    let conn = nails::db::Connection::open(&db).unwrap();
    let enc = nails_cache::LazyEncryptor::new(false, None);

    // Empty table -> 0
    assert_eq!(size::estimated_size(&conn, 10_000, &enc).unwrap(), 0);

    // Exact match for SolidCache::EntrySizeTest "gets exact estimate when samples sizes are big enough"
    let payloads: Vec<(Vec<u8>, Vec<u8>)> = (1..=10).enumerate().map(|(i, len)| (format!("key{i:05}").into_bytes(), vec![b'a'; len])).collect();
    entry::clear_truncate(&conn).unwrap();
    entry::write_multi(&conn, &payloads, &enc).unwrap();

    // Note: each call persists ESTIMATES_KEY, matching SolidCache's MovingAverageEstimate.
    assert_eq!(size::estimated_size(&conn, 12, &enc).unwrap(), 1535);
    assert_eq!(size::estimated_size(&conn, 10, &enc).unwrap(), 1878);
    assert_eq!(size::estimated_size(&conn, 6, &enc).unwrap(), 1882);
}

#[test]
fn solid_cache_fifo_expiry_by_max_age_max_entries_max_size_and_job() {
    let dir = TempDir::new().unwrap();
    schema::reset_thread_cache();

    // 1. max_age expiry via manual expire_now and background thread
    let store = sqlite_store(&dir, "expiry_age.sqlite3", |cfg| {
        cfg.max_age(Some(Duration::from_secs(60))).expiry_batch_size(2);
    });
    freeze_time(|| {
        store.write("old_1", &1_i64).unwrap();
        store.write("old_2", &2_i64).unwrap();

        travel(Duration::from_secs(120), || {
            store.write("fresh_1", &3_i64).unwrap();
            let solid = store.downcast_ref::<SolidCacheStore>().unwrap();
            solid.wait_for_background_tasks();
            let _ = solid.expire_now(Some(10)).unwrap();

            assert_eq!(store.read::<i64>("old_1").unwrap(), None);
            assert_eq!(store.read::<i64>("old_2").unwrap(), None);
            assert_eq!(store.read::<i64>("fresh_1").unwrap(), Some(3));
        });
    });
    store.shutdown();

    // 2. max_entries expiry
    let entries_store = sqlite_store(&dir, "expiry_entries.sqlite3", |cfg| {
        cfg.max_age(None).max_entries(Some(2)).expiry_batch_size(2);
    });
    for i in 0..5 {
        entries_store.write(&format!("e{i}"), &i).unwrap();
    }
    let solid = entries_store.downcast_ref::<SolidCacheStore>().unwrap();
    solid.wait_for_background_tasks();
    let _ = solid.expire_now(Some(3)).unwrap();
    let remaining = solid.connections().with("cache", entry::count).unwrap();
    assert!(remaining < 5, "expected max_entries expiry to prune rows, remaining={remaining}");
    entries_store.shutdown();

    // 3. max_size expiry
    let size_store = sqlite_store(&dir, "expiry_size.sqlite3", |cfg| {
        cfg.max_age(None).max_size(Some(1000)).expiry_batch_size(3);
    });
    for i in 0..4 {
        size_store.write(&format!("s{i}"), &"a".repeat(350)).unwrap();
    }
    let solid = size_store.downcast_ref::<SolidCacheStore>().unwrap();
    solid.wait_for_background_tasks();
    let _ = solid.expire_now(Some(3)).unwrap();
    let remaining = solid.connections().with("cache", entry::count).unwrap();
    assert!(remaining < 4, "expected max_size expiry to prune rows, remaining={remaining}");
    size_store.shutdown();

    // 4. ExpiryMethod::Job enqueues SolidCache::ExpiryJob on custom queue
    let mut jobs = Jobs::default();
    jobs.register::<ExpiryJob>();
    jobs.adapter(std::sync::Arc::new(nails::jobs::TestAdapter::new()));
    nails::jobs::install(jobs);

    let db_job = DbConfig::Sqlite(dir.path().join("expiry_job.sqlite3"));
    let mut cache_cfg = nails::Cache::new();
    nails_cache::install_with(&mut cache_cfg, |cfg| {
        cfg.database(db_job.clone()).max_age(None).max_entries(Some(1)).expiry_batch_size(1).expiry_method(ExpiryMethod::Job).expiry_queue("cache_expiry");
        Ok(())
    })
    .unwrap();
    nails::cache::install(cache_cfg, dir.path(), "production", false).unwrap();
    schema::ensure_table(Some(&db_job)).unwrap();

    // With expiry_batch_size = 1, EXPIRY_MULTIPLIER = 2 -> every write schedules 2 ExpiryJobs.
    assert_enqueued_jobs(2, || {
        nails::cache::write("j1", &1_i64).unwrap();
    });
    nails::cache::write("j2", &2_i64).unwrap();
    let performed = perform_enqueued_jobs();
    assert!(performed >= 2);
    nails::cache::shutdown();
}

#[test]
fn solid_cache_long_keys_write_multi_local_cache_raising_handler_and_yaml() {
    let dir = TempDir::new().unwrap();
    schema::reset_thread_cache();

    // 1. Keys between 251 and 1024 bytes are NOT truncated at base Store::MAX_KEY_SIZE (250).
    let store = sqlite_store(&dir, "long_keys.sqlite3", |_| {});
    let long_a = format!("{}a", "x".repeat(400));
    let long_b = format!("{}b", "x".repeat(400));
    assert!(store.write(&long_a, &"val_a").unwrap());
    assert!(store.write(&long_b, &"val_b").unwrap());
    assert_eq!(store.read::<String>(&long_a).unwrap().as_deref(), Some("val_a"));
    assert_eq!(store.read::<String>(&long_b).unwrap().as_deref(), Some("val_b"));

    // Verify full 401-byte key is stored untruncated in `solid_cache_entries`.
    let raw_conn = nails::db::Connection::open(&DbConfig::Sqlite(dir.path().join("long_keys.sqlite3"))).unwrap();
    let rows = raw_conn.query("SELECT key FROM solid_cache_entries WHERE key = ?", &[long_a.as_bytes().to_value()]).unwrap();
    assert_eq!(rows.len(), 1, "expected 401-byte key to be stored verbatim without 250-byte truncation");

    // 2. write_multi populates LocalCache inside with_local_cache.
    store.with_local_cache(|| {
        store.write_multi(&[("lm1", "one"), ("lm2", "two")]).unwrap();
        // Delete directly from SQLite bypassing Store so only LocalCache holds the values.
        raw_conn.execute("DELETE FROM solid_cache_entries WHERE key IN (?, ?)", &[b"lm1".as_slice().to_value(), b"lm2".as_slice().to_value()]).unwrap();
        assert_eq!(store.read::<String>("lm1").unwrap().as_deref(), Some("one"));
        assert_eq!(store.read::<String>("lm2").unwrap().as_deref(), Some("two"));
    });
    store.shutdown();

    // 3. raising_error_handler re-raises database errors instead of swallowing them.
    let bad_db = DbConfig::Sqlite(dir.path().join("missing_schema.sqlite3"));
    let mut cfg = SolidCacheConfig::new();
    cfg.database(bad_db).error_handler(Some(nails_cache::raising_error_handler()));
    let strict = SolidCacheStore::new(cfg).unwrap().into_store();
    // Table does not exist -> SQLite error should be propagated by raising_error_handler.
    assert!(strict.read::<String>("boom").is_err());
    strict.shutdown();

    // 4. YAML parsing supports scalar `databases`, `expire_in`, `cache_nils`, `memory_store` sizing,
    //    `memcache`, and `redis` store configurations.
    std::fs::create_dir_all(dir.path().join("config")).unwrap();
    std::fs::write(dir.path().join("config/database.yml"), "staging:\n  cache:\n    adapter: sqlite3\n    database: tmp/staging_cache.sqlite3\n").unwrap();
    let yaml = r#"
development:
  store: memory_store
  size: 16777216
  max_prune_time: 1.5
  expire_in: 300
  cache_nils: true
staging:
  store: solid_cache
  databases: cache
  expired_in: 600
test_mc:
  store: memcache
  servers:
    - 127.0.0.1:11211
  pool_size: 4
test_redis:
  store: redis
  url: redis://127.0.0.1:6379/0
  pool_size: 4
"#;

    let dev = nails_cache::CacheEnvConfig::from_yaml(dir.path(), yaml, "development").unwrap().unwrap();
    assert_eq!(dev.adapter, "memory_store");
    assert_eq!(dev.memory_size, Some(16_777_216));
    assert_eq!(dev.max_prune_time, Some(Duration::from_millis(1500)));
    assert_eq!(dev.solid_cache.store_options.expires_in, Some(Duration::from_secs(300)));
    assert!(!dev.solid_cache.store_options.skip_nil);

    let staging = nails_cache::CacheEnvConfig::from_yaml(dir.path(), yaml, "staging").unwrap().unwrap();
    assert_eq!(staging.adapter, "solid_cache");
    assert_eq!(staging.solid_cache.store_options.expires_in, Some(Duration::from_secs(600)));

    let mc = nails_cache::CacheEnvConfig::from_yaml(dir.path(), yaml, "test_mc").unwrap().unwrap();
    assert_eq!(mc.adapter, "memcache");
    assert_eq!(mc.memcache.servers, vec!["127.0.0.1:11211".to_string()]);
    assert_eq!(mc.memcache.pool_size, 4);

    let rd = nails_cache::CacheEnvConfig::from_yaml(dir.path(), yaml, "test_redis").unwrap().unwrap();
    assert_eq!(rd.adapter, "redis");
    assert_eq!(rd.redis.urls, vec!["redis://127.0.0.1:6379/0".to_string()]);
    assert_eq!(rd.redis.pool_size, 4);
}

#[test]
fn solid_cache_yaml_fails_fast_on_invalid_limits_and_unknown_database() {
    let dir = TempDir::new().unwrap();

    for bad_yaml in [
        "production:\n  store_options:\n    max_age: 1.month\n",
        "production:\n  store_options:\n    max_entries: lots\n",
        "production:\n  store_options:\n    max_size: 256.widgets\n",
        "production:\n  store_options:\n    expires_in: forever\n",
        "production:\n  adapter: memcache\n  pool_size: nope\n",
        "production:\n  adapter: memcache\n  down_retry_delay: soon\n",
        "production:\n  database: typo_cache\n",
    ] {
        assert!(nails_cache::CacheEnvConfig::from_yaml(dir.path(), bad_yaml, "production").is_err(), "expected YAML parse error for:\n{bad_yaml}");
    }

    // Explicit `null` still clears default limits.
    let explicit_null = "production:\n  store_options:\n    max_age: null\n    max_entries: null\n    max_size: null\n";
    let parsed = nails_cache::CacheEnvConfig::from_yaml(dir.path(), explicit_null, "production").unwrap().unwrap();
    assert_eq!(parsed.solid_cache.max_age, None);
    assert_eq!(parsed.solid_cache.max_entries, None);
    assert_eq!(parsed.solid_cache.max_size, None);
}

#[test]
fn solid_cache_key_rotation_treats_undecryptable_rows_as_misses_and_self_heals() {
    let dir = TempDir::new().unwrap();
    schema::reset_thread_cache();
    let db = DbConfig::Sqlite(dir.path().join("rotate.sqlite3"));

    let old_store = sqlite_store(&dir, "rotate.sqlite3", |cfg| {
        cfg.encryption_key([0x11; 32]);
    });
    old_store.write("k_read", &"old-secret").unwrap();
    old_store.write("k_fetch", &"old-fetch").unwrap();
    old_store.write("k_once", &"old-once").unwrap();
    old_store.increment("k_cnt", 5).unwrap();
    // Persist encrypted moving-average size estimate under old key.
    let conn = nails::db::Connection::open(&db).unwrap();
    let old_enc = nails_cache::LazyEncryptor::new(true, Some([0x11; 32]));
    assert!(size::estimated_size(&conn, 10, &old_enc).unwrap() > 0);
    old_store.shutdown();

    // Reopen with a rotated key.
    let new_store = sqlite_store(&dir, "rotate.sqlite3", |cfg| {
        cfg.encryption_key([0x22; 32]);
    });
    new_store.write("k_fresh", &"fresh").unwrap();

    assert_eq!(new_store.read::<String>("k_read").unwrap(), None);
    let multi = new_store.read_multi::<String, _>(&["k_read", "k_fresh"]).unwrap();
    assert_eq!(multi.len(), 1);
    assert_eq!(multi["k_fresh"], "fresh");

    // fetch, unless_exist, increment, and estimated_size all self-heal.
    let fetched = new_store.fetch("k_fetch", || Ok("regenerated".to_string())).unwrap();
    assert_eq!(fetched, "regenerated");
    assert_eq!(new_store.read::<String>("k_fetch").unwrap().as_deref(), Some("regenerated"));

    assert!(new_store.write_with("k_once", &"replaced", &CacheOptions::new().unless_exist(true)).unwrap());
    assert_eq!(new_store.read::<String>("k_once").unwrap().as_deref(), Some("replaced"));

    assert_eq!(new_store.increment("k_cnt", 3).unwrap(), Some(3));
    assert_eq!(new_store.read_counter("k_cnt").unwrap(), Some(3));

    let new_enc = nails_cache::LazyEncryptor::new(true, Some([0x22; 32]));
    assert!(size::estimated_size(&conn, 10, &new_enc).unwrap() > 0);
    new_store.shutdown();
}

#[test]
fn solid_cache_write_multi_honors_unless_exist_and_mutate_counter_preserves_ttl_in_local_cache() {
    let dir = TempDir::new().unwrap();
    schema::reset_thread_cache();
    let store = sqlite_store(&dir, "multi_nx.sqlite3", |_| {});

    store.write("keep", &"original").unwrap();
    let ok = store.write_multi_with(&[("keep", "clobber"), ("fresh", "created")], &CacheOptions::new().unless_exist(true)).unwrap();
    assert!(!ok);
    assert_eq!(store.read::<String>("keep").unwrap().as_deref(), Some("original"));
    assert_eq!(store.read::<String>("fresh").unwrap().as_deref(), Some("created"));

    // Incrementing inside with_local_cache with a shorter call-site expires_in must not
    // overwrite the backend counter's preserved TTL in LocalCache.
    freeze_time(|| {
        assert_eq!(store.increment_with("ttl_cnt", 1, &CacheOptions::new().expires_in(Duration::from_secs(60))).unwrap(), Some(1));
        store.with_local_cache(|| {
            assert_eq!(store.increment_with("ttl_cnt", 2, &CacheOptions::new().expires_in(Duration::from_secs(1))).unwrap(), Some(3));
            travel(Duration::from_secs(5), || {
                assert_eq!(store.read_counter("ttl_cnt").unwrap(), Some(3));
            });
        });
    });
    store.shutdown();
}

#[test]
fn solid_cache_primary_connection_and_background_thread_expiry_without_manual_expire() {
    let dir = TempDir::new().unwrap();
    schema::reset_thread_cache();

    // 1. ConnectionConfig::Primary (`Unmanaged`) using Nails' primary DB connection.
    let primary_db = dir.path().join("primary.sqlite3");
    nails::record::establish_connection(&primary_db);
    let primary_solid = SolidCacheStore::new(SolidCacheConfig::new()).unwrap();
    primary_solid.setup().unwrap();
    let primary_store = primary_solid.into_store();
    assert!(primary_store.write("primary_k", &"hello-primary").unwrap());
    assert_eq!(primary_store.read::<String>("primary_k").unwrap().as_deref(), Some("hello-primary"));
    assert!(primary_store.delete("primary_k").unwrap());
    assert_eq!(primary_store.read::<String>("primary_k").unwrap(), None);
    primary_store.shutdown();

    // 2. Deterministic background thread expiry (no manual expire_now call).
    //    With expiry_batch_size = 1 and EXPIRY_MULTIPLIER = 2, every write queues 2 tasks.
    let bg_store = sqlite_store(&dir, "bg_expiry.sqlite3", |cfg| {
        cfg.max_age(None).max_entries(Some(2)).expiry_batch_size(1).expiry_method(ExpiryMethod::Thread);
    });
    for i in 0..6 {
        bg_store.write(&format!("bg_{i}"), &i).unwrap();
    }
    let solid = bg_store.downcast_ref::<SolidCacheStore>().unwrap();
    solid.wait_for_background_tasks();
    assert!(solid.scheduled_background_tasks() >= 6);
    let remaining = solid.connections().with("cache", entry::count).unwrap();
    assert!(remaining < 6, "expected background thread expiry to prune rows without expire_now, remaining={remaining}");
    bg_store.shutdown();
}

#[test]
fn backend_cli_dispatch_test_null_store_and_auto_registered_expiry_job() {
    use nails::cache::backend::CacheBackend;

    let dir = TempDir::new().unwrap();
    schema::reset_thread_cache();

    // 1. Without config/cache.yml, for_test resolves NullStore so tests do not share cache state.
    let test_backend = nails_cache::SolidCacheBackend::new(SolidCacheConfig::default());
    let test_store = test_backend.resolve_store(dir.path(), "test", true).unwrap().unwrap();
    assert_eq!(test_backend.active_adapter(), "null_store");
    test_store.write("leak", &"should_not_persist").unwrap();
    assert_eq!(test_store.read::<String>("leak").unwrap(), None);

    // 2. CLI dispatch respects active adapter (file_store / memory_store / solid_cache).
    let file_dir = dir.path().join("file_cache");
    std::fs::create_dir_all(dir.path().join("config")).unwrap();
    std::fs::write(
        dir.path().join("config/cache.yml"),
        format!("file_env:\n  adapter: file_store\n  path: {}\nmem_env:\n  adapter: memory_store\n", file_dir.display()),
    )
    .unwrap();

    let file_backend = nails_cache::SolidCacheBackend::new(SolidCacheConfig::default());
    let file_store = file_backend.resolve_store(dir.path(), "file_env", false).unwrap().unwrap();
    file_store.write("disk_key", &"on-disk").unwrap();
    assert!(file_backend.run_command("cache:clear", &["cache:clear".into()], dir.path(), "file_env").unwrap().is_ok());
    assert_eq!(file_store.read::<String>("disk_key").unwrap(), None);
    assert!(matches!(
        file_backend.run_command("cache:status", &["cache:status".into()], dir.path(), "file_env").unwrap(),
        Err(Error::Cache(CacheError::NotSupported(_)))
    ));
    assert!(matches!(
        file_backend.run_command("cache:expire", &["cache:expire".into()], dir.path(), "file_env").unwrap(),
        Err(Error::Cache(CacheError::NotSupported(_)))
    ));

    let mem_backend = nails_cache::SolidCacheBackend::new(SolidCacheConfig::default());
    let _ = mem_backend.resolve_store(dir.path(), "mem_env", false).unwrap().unwrap();
    assert!(matches!(
        mem_backend.run_command("cache:clear", &["cache:clear".into()], dir.path(), "mem_env").unwrap(),
        Err(Error::Cache(CacheError::NotSupported(_)))
    ));

    // 3. SolidCacheBackend::register_jobs auto-registers SolidCache::ExpiryJob without manual registration.
    let db_job = DbConfig::Sqlite(dir.path().join("auto_job.sqlite3"));
    let mut cfg = SolidCacheConfig::new();
    cfg.database(db_job.clone()).max_age(None).max_entries(Some(1)).expiry_batch_size(1).expiry_method(ExpiryMethod::Job);
    let backend = nails_cache::SolidCacheBackend::new(cfg);

    let mut jobs = Jobs::default();
    jobs.adapter(std::sync::Arc::new(nails::jobs::TestAdapter::new()));
    backend.register_jobs(&mut jobs);
    nails::jobs::install(jobs);

    let empty = TempDir::new().unwrap();
    let mut cache_cfg = nails::Cache::new();
    cache_cfg.backend(std::sync::Arc::new(backend));
    nails::cache::install(cache_cfg, empty.path(), "production", false).unwrap();
    schema::ensure_table(Some(&db_job)).unwrap();

    nails::cache::write("auto_j1", &1_i64).unwrap();
    nails::cache::write("auto_j2", &2_i64).unwrap();
    let performed = perform_enqueued_jobs();
    assert!(performed >= 2, "expected auto-registered ExpiryJob to perform, got {performed}");
    nails::cache::shutdown();

    // 4. `dev_cache: true` toggles development store via `tmp/caching-dev.txt` (`nails dev:cache`).
    let dev_dir = TempDir::new().unwrap();
    std::fs::create_dir_all(dev_dir.path().join("config")).unwrap();
    std::fs::write(dev_dir.path().join("config/cache.yml"), "development:\n  adapter: memory_store\n  dev_cache: true\n").unwrap();

    let dev_backend_off = nails_cache::SolidCacheBackend::new(SolidCacheConfig::default());
    let dev_store_off = dev_backend_off.resolve_store(dev_dir.path(), "development", false).unwrap().unwrap();
    assert_eq!(dev_backend_off.active_adapter(), "null_store");
    dev_store_off.write("dev_k", &"v").unwrap();
    assert_eq!(dev_store_off.read::<String>("dev_k").unwrap(), None);

    std::fs::create_dir_all(dev_dir.path().join("tmp")).unwrap();
    std::fs::write(dev_dir.path().join("tmp/caching-dev.txt"), "").unwrap();
    let dev_backend_on = nails_cache::SolidCacheBackend::new(SolidCacheConfig::default());
    let dev_store_on = dev_backend_on.resolve_store(dev_dir.path(), "development", false).unwrap().unwrap();
    assert_eq!(dev_backend_on.active_adapter(), "memory_store");
    dev_store_on.write("dev_k", &"v").unwrap();
    assert_eq!(dev_store_on.read::<String>("dev_k").unwrap().as_deref(), Some("v"));
}
