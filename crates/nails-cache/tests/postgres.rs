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

    store.shutdown();
}
