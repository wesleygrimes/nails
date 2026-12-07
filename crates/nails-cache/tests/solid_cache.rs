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
