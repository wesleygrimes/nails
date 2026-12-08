#![cfg(feature = "postgres")]

use std::time::Duration;

use nails::cache::CacheOptions;
use nails::db::{Config as DbConfig, Connection, ToValue};
use nails::testing::{freeze_time, travel};
use nails_cache::{ClearWith, SolidCacheConfig, SolidCacheStore, entry, schema};

fn pg_config() -> Option<DbConfig> {
    let url = std::env::var("NAILS_TEST_DATABASE_URL").ok()?;
    if url.is_empty() {
        return None;
    }
    Some(DbConfig::Postgres(url))
}

#[test]
fn postgres_solid_cache_crud_locking_encryption_expiry_and_clear() {
    let Some(db) = pg_config() else {
        eprintln!("skipping postgres Solid Cache test: NAILS_TEST_DATABASE_URL not set");
        return;
    };

    schema::reset_thread_cache();
    schema::ensure_table(Some(&db)).unwrap();

    let conn = Connection::open(&db).unwrap();
    entry::clear_truncate(&conn).unwrap();

    let mut cfg = SolidCacheConfig::new();
    cfg.database(db.clone()).max_age(Some(Duration::from_secs(60))).expiry_batch_size(10).encryption_key([0x5A; 32]).clear_with(ClearWith::Truncate);

    let solid = SolidCacheStore::new(cfg).unwrap();
    let store = solid.into_store();

    // CRUD + duplicate keys in a single write_multi batch (Postgres ON CONFLICT deduplication)
    store.write("pg_key", &"hello postgres").unwrap();
    assert_eq!(store.read::<String>("pg_key").unwrap().as_deref(), Some("hello postgres"));

    store.write_multi(&[("dup", 1_i64), ("dup", 2_i64), ("other", 3_i64)]).unwrap();
    assert_eq!(store.read::<i64>("dup").unwrap(), Some(2));
    assert_eq!(store.read::<i64>("other").unwrap(), Some(3));

    // FOR UPDATE lock_and_write paths: unless_exist, increment, decrement
    assert!(!store.write_with("pg_key", &"overwrite", &CacheOptions::new().unless_exist(true)).unwrap());
    assert_eq!(store.read::<String>("pg_key").unwrap().as_deref(), Some("hello postgres"));

    assert_eq!(store.increment("pg_counter", 1).unwrap(), Some(1));
    assert_eq!(store.increment("pg_counter", 9).unwrap(), Some(10));
    assert_eq!(store.decrement("pg_counter", 4).unwrap(), Some(6));
    assert_eq!(store.read_counter("pg_counter").unwrap(), Some(6));

    // Verify encrypted payload on Postgres
    let rows = conn.query("SELECT value FROM solid_cache_entries WHERE key = ?", &[b"pg_key".as_slice().to_value()]).unwrap();
    let blob: Vec<u8> = rows[0].get_index(0).unwrap();
    assert!(blob.starts_with(b"SCACHE1:"));

    // Stats & expiry
    let solid_ref = store.downcast_ref::<SolidCacheStore>().unwrap();
    let stats = solid_ref.stats().unwrap();
    assert_eq!(stats.connections, 1);
    assert!(stats.connection_stats["cache"].entries >= 4);

    freeze_time(|| {
        travel(Duration::from_secs(120), || {
            let deleted = solid_ref.expire_now(Some(10)).unwrap();
            assert!(deleted >= 1);
        });
    });

    // TRUNCATE and batched DELETE clear paths
    store.write("after_expire", &"ok").unwrap();
    store.clear().unwrap();
    assert_eq!(entry::count(&conn).unwrap(), 0);

    store.write("for_delete_clear", &"ok").unwrap();
    entry::clear_delete(&conn).unwrap();
    assert_eq!(entry::count(&conn).unwrap(), 0);

    // Concurrent missing-key lock_and_write serialization via pg_advisory_xact_lock.
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(6));
    let mut handles = Vec::new();
    for _ in 0..6 {
        let s = store.clone();
        let b = barrier.clone();
        handles.push(std::thread::spawn(move || {
            b.wait();
            for _ in 0..10 {
                s.increment("pg_concurrent_missing", 1).unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(store.read_counter("pg_concurrent_missing").unwrap(), Some(60));

    let nx_barrier = std::sync::Arc::new(std::sync::Barrier::new(6));
    let mut nx_handles = Vec::new();
    for idx in 0..6_i64 {
        let s = store.clone();
        let b = nx_barrier.clone();
        nx_handles.push(std::thread::spawn(move || {
            b.wait();
            s.write_with("pg_once_missing", &idx, &CacheOptions::new().unless_exist(true)).unwrap()
        }));
    }
    let winners: usize = nx_handles.into_iter().map(|h| h.join().unwrap()).filter(|&won| won).count();
    assert_eq!(winners, 1, "exactly one writer should win unless_exist on a missing Postgres key");

    // Savepoint guard: a swallowed transient error inside an open app transaction on
    // ConnectionConfig::Primary must not leave the enclosing Postgres transaction aborted (25P02).
    nails::record::establish(db.clone());
    let primary_store = SolidCacheStore::new(SolidCacheConfig::new()).unwrap().into_store();
    primary_store.write("lock_target", &"initial").unwrap();

    // Hold a row lock on `lock_target` in a separate connection so the primary tx hits lock_timeout.
    let blocker = Connection::open(&db).unwrap();
    blocker.begin().unwrap();
    let _ = blocker.query("SELECT id FROM solid_cache_entries WHERE key_hash = ? FOR UPDATE", &[entry::key_hash_for(b"lock_target").to_value()]).unwrap();

    let survived: i64 = nails::record::with_connection(|c| {
        c.begin()?;
        let res = (|| -> nails::Result<i64> {
            c.execute("SET LOCAL lock_timeout = '50ms'", &[])?;
            // Failsafe swallows the lock_timeout error and rolls back only its inner savepoint.
            let wrote = primary_store.write("lock_target", &"blocked")?;
            assert!(!wrote);
            // Enclosing transaction must still accept queries (no 25P02 aborted state).
            c.query_row("SELECT 1", &[])
        })();
        let _ = c.rollback();
        res
    })
    .unwrap();
    assert_eq!(survived, 1);
    blocker.rollback().unwrap();

    primary_store.shutdown();
    store.shutdown();
}
