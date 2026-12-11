use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use nails::cache::{
    CacheError, CacheEvent, CacheKey, CacheOptions, Compressor, FileStore, MemoryStore, NullStore, Store, StoreOptions, expand_cache_key, subscribe_events,
};
use nails::prelude::*;
use nails::testing::{freeze_time, travel, travel_to};
use regex::Regex;
use tempfile::TempDir;

#[nails::model]
#[derive(Debug, Clone, Default)]
struct CachedPost {
    pub id: i64,
    pub title: String,
    pub updated_at: DateTime,
}

impl Validations for CachedPost {}

#[nails::model]
#[derive(Debug, Clone, Default)]
struct CachedComment {
    pub id: i64,
    pub cached_post_id: i64,
    pub body: String,
    pub updated_at: DateTime,
}

impl Validations for CachedComment {}

fn run_shared_store_suite(store: &Store) {
    // Basic read / write / exist / delete
    assert_eq!(store.read::<String>("missing").unwrap(), None);
    assert!(!store.exist("missing").unwrap());

    assert!(store.write("city", &"Duckburgh").unwrap());
    assert!(store.exist("city").unwrap());
    assert_eq!(store.read::<String>("city").unwrap().as_deref(), Some("Duckburgh"));

    assert!(store.delete("city").unwrap());
    assert!(!store.delete("city").unwrap());
    assert_eq!(store.read::<String>("city").unwrap(), None);

    // Caching None (nil) vs skip_nil: true
    let calls = AtomicUsize::new(0);
    let first: Option<String> = store
        .fetch("nil_cached", || {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(None)
        })
        .unwrap();
    assert_eq!(first, None);
    assert!(store.exist("nil_cached").unwrap());
    let second: Option<String> = store
        .fetch("nil_cached", || {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(Some("should not run".into()))
        })
        .unwrap();
    assert_eq!(second, None);
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let skipped: Option<String> = store.fetch_with("nil_skipped", &CacheOptions::new().skip_nil(true), |_k, _opts| Ok(None)).unwrap();
    assert_eq!(skipped, None);
    assert!(!store.exist("nil_skipped").unwrap());

    // force: true
    store.write("today", &"Monday").unwrap();
    let forced: String = store.fetch_with("today", &CacheOptions::new().force(true), |_k, _opts| Ok("Tuesday".into())).unwrap();
    assert_eq!(forced, "Tuesday");
    assert_eq!(store.read::<String>("today").unwrap().as_deref(), Some("Tuesday"));
    assert!(store.fetch_or_read::<String>("today", &CacheOptions::new().force(true)).is_err());

    // unless_exist
    assert!(!store.write_with("today", &"Wednesday", &CacheOptions::new().unless_exist(true)).unwrap());
    assert_eq!(store.read::<String>("today").unwrap().as_deref(), Some("Tuesday"));
    assert!(store.write_with("brand_new", &"Fresh", &CacheOptions::new().unless_exist(true)).unwrap());
    assert_eq!(store.read::<String>("brand_new").unwrap().as_deref(), Some("Fresh"));

    // Dynamic WriteOptions inside fetch_with
    freeze_time(|| {
        let val: String = store
            .fetch_with("dynamic_ttl", &CacheOptions::new(), |_key, opts| {
                opts.set_expires_in(Duration::from_secs(5));
                opts.set_version("v1");
                Ok("token-123".into())
            })
            .unwrap();
        assert_eq!(val, "token-123");
        assert_eq!(store.read_with::<String>("dynamic_ttl", &CacheOptions::new().version("v1")).unwrap().as_deref(), Some("token-123"));
        assert_eq!(store.read_with::<String>("dynamic_ttl", &CacheOptions::new().version("v2")).unwrap(), None);

        travel(Duration::from_secs(6), || {
            assert_eq!(store.read::<String>("dynamic_ttl").unwrap(), None);
        });
    });

    // expires_in + expires_at conflict
    let conflict = CacheOptions::new().expires_in(Duration::from_secs(5)).expires_at(nails::now());
    assert!(matches!(store.write_with("bad", &"x", &conflict), Err(Error::Cache(CacheError::InvalidArgument(_)))));

    // Blank key rejection
    assert!(matches!(store.write("", &"x"), Err(Error::Cache(CacheError::InvalidArgument(_)))));

    // race_condition_ttl dog-pile prevention
    freeze_time(|| {
        store.write_with("dogpile", &"v1", &CacheOptions::new().expires_in(Duration::from_secs(10))).unwrap();
        travel(Duration::from_secs(12), || {
            let mut inner_seen: Option<String> = None;
            let regenerated: String = store
                .fetch_with("dogpile", &CacheOptions::new().race_condition_ttl(Duration::from_secs(5)), |_k, _opts| {
                    // While regenerating, another reader should still see the stale "v1" entry.
                    inner_seen = store.read::<String>("dogpile").unwrap();
                    Ok("v2".into())
                })
                .unwrap();
            assert_eq!(inner_seen.as_deref(), Some("v1"));
            assert_eq!(regenerated, "v2");
            assert_eq!(store.read::<String>("dogpile").unwrap().as_deref(), Some("v2"));
        });
    });

    // Multi operations: write_multi / read_multi / fetch_multi / delete_multi
    store.write_multi(&[("m1", 10_i64), ("m2", 20_i64)]).unwrap();
    let found = store.read_multi::<i64, _>(&["m1", "m2", "m3"]).unwrap();
    assert_eq!(found.len(), 2);
    assert_eq!(found["m1"], 10);
    assert_eq!(found["m2"], 20);

    let fetched = store.fetch_multi::<i64, _, _>(&["m1", "m3", "m4"], |key| Ok(if *key == "m3" { 30 } else { 40 })).unwrap();
    assert_eq!(fetched["m1"], 10);
    assert_eq!(fetched["m3"], 30);
    assert_eq!(fetched["m4"], 40);
    assert_eq!(store.read::<i64>("m3").unwrap(), Some(30));

    let deleted = store.delete_multi(&["m1", "m3", "nonexistent"]).unwrap();
    assert_eq!(deleted, 2);
    assert!(!store.exist("m1").unwrap());
    assert!(store.exist("m2").unwrap());

    // Counters: increment / decrement / read_counter / write_counter
    assert_eq!(store.increment("views", 1).unwrap(), Some(1));
    assert_eq!(store.increment("views", 5).unwrap(), Some(6));
    assert_eq!(store.decrement("views", 2).unwrap(), Some(4));
    assert_eq!(store.read_counter("views").unwrap(), Some(4));
    store.write_counter("views", 100).unwrap();
    assert_eq!(store.increment("views", 1).unwrap(), Some(101));

    // delete_matched
    store.write("user_1", &"a").unwrap();
    store.write("user_2", &"b").unwrap();
    store.write("post_1", &"c").unwrap();
    store.delete_matched(&Regex::new("^user_").unwrap()).unwrap();
    assert!(!store.exist("user_1").unwrap());
    assert!(!store.exist("user_2").unwrap());
    assert!(store.exist("post_1").unwrap());

    // Recyclable cache keys with #[nails::model]
    let mut post = CachedPost { id: 42, title: "Hello".into(), updated_at: jiff::civil::date(2026, 12, 7).at(12, 0, 0, 123_456_000), ..Default::default() };
    assert_eq!(post.cache_key(), "cached_posts/42");
    assert_eq!(post.cache_version().as_deref(), Some("20261207120000123456"));
    assert_eq!(post.cache_key_with_version(), "cached_posts/42-20261207120000123456");

    store.write(&post, &"rendered v1").unwrap();
    assert_eq!(store.read::<String>(&post).unwrap().as_deref(), Some("rendered v1"));
    post.updated_at = jiff::civil::date(2026, 12, 7).at(12, 5, 0, 0);
    assert_eq!(store.read::<String>(&post).unwrap(), None);
}

#[test]
fn memory_store_full_behavior() {
    let store = MemoryStore::new().into_store();
    run_shared_store_suite(&store);

    // cleanup removes expired entries
    freeze_time(|| {
        store.write_with("short", &"bye", &CacheOptions::new().expires_in(Duration::from_secs(2))).unwrap();
        store.write("keep", &"stay").unwrap();
        travel(Duration::from_secs(5), || {
            store.cleanup().unwrap();
            assert!(!store.exist("short").unwrap());
            assert!(store.exist("keep").unwrap());
        });
    });

    store.clear().unwrap();
    assert_eq!(store.downcast_ref::<MemoryStore>().unwrap().len(), 0);
}

#[test]
fn memory_store_lru_pruning_respects_max_size() {
    let mem = MemoryStore::with_options(StoreOptions::new().compress(false), 1200, Duration::from_secs(2));
    let store = mem.into_store();

    store.write("a", &"x".repeat(200)).unwrap();
    store.write("b", &"y".repeat(200)).unwrap();
    // Touch "a" so "b" becomes LRU.
    assert!(store.read::<String>("a").unwrap().is_some());
    store.write("c", &"z".repeat(200)).unwrap();

    // After exceeding 1200 bytes (3 * ~450 > 1200), "b" (oldest unused) should be evicted first.
    let inner = store.downcast_ref::<MemoryStore>().unwrap();
    assert!(inner.cache_size() <= 1200);
    assert!(!store.exist("b").unwrap());
    assert!(store.exist("c").unwrap());
}

#[test]
fn file_store_full_behavior_and_preserves_gitkeep() {
    let dir = TempDir::new().unwrap();
    std::fs::write(dir.path().join(".keep"), "").unwrap();
    let store = FileStore::new(dir.path()).into_store();
    run_shared_store_suite(&store);

    // Long keys > 250 bytes truncate cleanly and round-trip
    let long_key = "segment/".repeat(50);
    store.write(&long_key, &"long-value").unwrap();
    assert_eq!(store.read::<String>(&long_key).unwrap().as_deref(), Some("long-value"));

    // clear deletes cache files but keeps `.keep`
    store.clear().unwrap();
    assert!(dir.path().join(".keep").exists());
    assert!(!store.exist(&long_key).unwrap());
}

#[test]
fn null_store_discards_outside_local_cache_and_caches_inside() {
    let store = NullStore::new().into_store();
    assert!(store.write("k", &"v").unwrap());
    assert_eq!(store.read::<String>("k").unwrap(), None);
    assert!(!store.exist("k").unwrap());
    assert!(!store.delete("k").unwrap());
    assert_eq!(store.increment("c", 1).unwrap(), None);
    store.clear().unwrap();
    store.cleanup().unwrap();

    // Inside LocalCache, NullStore caches reads & writes for the duration of the block.
    store.with_local_cache(|| {
        assert!(store.write("k", &"cached-locally").unwrap());
        assert_eq!(store.read::<String>("k").unwrap().as_deref(), Some("cached-locally"));
        assert!(store.exist("k").unwrap());
    });
    assert_eq!(store.read::<String>("k").unwrap(), None);
}

#[test]
fn local_cache_records_hits_misses_and_invalidates_on_mutations() {
    let store = MemoryStore::new().into_store();
    store.write("k1", &"v1").unwrap();

    let events = Arc::new(std::sync::Mutex::new(Vec::<CacheEvent>::new()));
    let events_c = events.clone();
    let _sub = subscribe_events(move |ev| {
        events_c.lock().unwrap().push(ev.clone());
    });

    store.with_local_cache(|| {
        // First read populates LocalStore.
        assert_eq!(store.read::<String>("k1").unwrap().as_deref(), Some("v1"));
        // Second read hits LocalStore.
        assert_eq!(store.read::<String>("k1").unwrap().as_deref(), Some("v1"));

        // Recorded miss prevents hitting backing store twice.
        assert_eq!(store.read::<String>("absent").unwrap(), None);
        assert_eq!(store.read::<String>("absent").unwrap(), None);

        // Mutation updates local cache immediately.
        store.write("k1", &"v2").unwrap();
        assert_eq!(store.read::<String>("k1").unwrap().as_deref(), Some("v2"));

        store.delete("k1").unwrap();
        assert_eq!(store.read::<String>("k1").unwrap(), None);
    });

    let recorded = events.lock().unwrap();
    let local_reads = recorded.iter().filter(|e| e.name == "cache_read.active_support" && e.store.contains("LocalStore")).count();
    assert!(local_reads >= 2, "expected at least 2 LocalStore reads, got {local_reads}");
}

// Rails: ActiveSupport::Cache::Strategy::LocalCache#read_entry
// https://api.rubyonrails.org/v8.1.0/classes/ActiveSupport/Cache/Strategy/LocalCache.html
#[test]
fn local_cache_rechecks_backing_store_when_local_entry_expires() {
    let store = MemoryStore::new().into_store();

    freeze_time(|| {
        let short = CacheOptions::new().expires_in(Duration::from_secs(5));
        store.write_with("k", &"stale", &short).unwrap();
        store.write_with("k_fetch", &"stale_fetch", &short).unwrap();
        store.write_with("k_exist", &"stale_exist", &short).unwrap();

        store.with_local_cache(|| {
            // Request A populates its thread-local cache before expiry.
            assert_eq!(store.read::<String>("k").unwrap().as_deref(), Some("stale"));
            assert_eq!(store.read::<String>("k_fetch").unwrap().as_deref(), Some("stale_fetch"));
            assert!(store.exist("k_exist").unwrap());

            travel(Duration::from_secs(10), || {
                let now_b = nails::now();
                let store_b = store.clone();
                std::thread::spawn(move || {
                    travel_to(now_b, || {
                        store_b.with_local_cache(|| {
                            let long = CacheOptions::new().expires_in(Duration::from_secs(60));
                            store_b.write_with("k", &"fresh", &long).unwrap();
                            store_b.write_with("k_fetch", &"fresh_fetch", &long).unwrap();
                            store_b.write_with("k_exist", &"fresh_exist", &long).unwrap();
                        });
                    });
                })
                .join()
                .unwrap();

                // Request A's expired local copies must be dropped rather than deleting B's fresh entries.
                assert_eq!(store.read::<String>("k").unwrap().as_deref(), Some("fresh"));
                let fetched = store
                    .fetch_with::<String, _>("k_fetch", &CacheOptions::new().race_condition_ttl(Duration::from_secs(30)), |_, _| Ok("regenerated".into()))
                    .unwrap();
                assert_eq!(fetched, "fresh_fetch");
                assert!(store.exist("k_exist").unwrap());
            });
        });

        // Verify the shared backing store still holds request B's fresh values after request A ends.
        travel(Duration::from_secs(10), || {
            assert_eq!(store.read::<String>("k").unwrap().as_deref(), Some("fresh"));
            assert_eq!(store.read::<String>("k_fetch").unwrap().as_deref(), Some("fresh_fetch"));
            assert_eq!(store.read::<String>("k_exist").unwrap().as_deref(), Some("fresh_exist"));
        });
    });
}

#[test]
fn compression_namespaces_and_option_validation() {
    // Custom compressor invoked above compress_threshold
    struct CountingCompressor(Arc<AtomicUsize>);
    impl Compressor for CountingCompressor {
        fn deflate(&self, input: &[u8]) -> Result<Vec<u8>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            nails::cache::ZlibCompressor.deflate(input)
        }
        fn inflate(&self, input: &[u8]) -> Result<Vec<u8>> {
            nails::cache::ZlibCompressor.inflate(input)
        }
    }

    let count = Arc::new(AtomicUsize::new(0));
    let opts = StoreOptions::new()
        .namespace("v1")
        .compress(true)
        .compress_threshold(64)
        .compressor(Some(Arc::new(CountingCompressor(count.clone()))))
        .raise_on_invalid_cache_expiration_time(true);

    let store = MemoryStore::with_options(opts, 1024 * 1024, Duration::from_secs(2)).into_store();
    store.write("small", &"tiny").unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 0);

    let big = "compressible ".repeat(30);
    store.write("big", &big).unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 1);
    assert_eq!(store.read::<String>("big").unwrap().as_deref(), Some(big.as_str()));

    // Negative expiration raises when raise_on_invalid_cache_expiration_time is true
    let past = nails::now() - jiff::SignedDuration::from_secs(5);
    assert!(store.write_with("neg", &"v", &CacheOptions::new().expires_at(past)).is_err());

    // Namespace isolation & runtime set_namespace
    store.write("shared", &"in-v1").unwrap();
    store.set_namespace(Some("v2"));
    assert_eq!(store.read::<String>("shared").unwrap(), None);
    assert_eq!(store.read_with::<String>("shared", &CacheOptions::new().namespace("v1")).unwrap().as_deref(), Some("in-v1"));

    // expand_cache_key
    assert_eq!(expand_cache_key(&["foo", "bar"], Some("views")), "views/foo/bar");
}

#[test]
fn fetch_multi_preserves_hits_and_avoids_duplicate_generation_for_duplicate_keys() {
    let store = MemoryStore::new().into_store();
    store.write("dup_hit", &"original").unwrap();

    let calls = Arc::new(AtomicUsize::new(0));
    let calls_c = calls.clone();
    let fetched = store
        .fetch_multi::<String, _, _>(&["dup_hit", "dup_hit", "dup_miss", "dup_miss"], move |k| {
            calls_c.fetch_add(1, Ordering::SeqCst);
            Ok(format!("generated:{k}"))
        })
        .unwrap();

    assert_eq!(fetched.len(), 2);
    assert_eq!(fetched["dup_hit"], "original");
    assert_eq!(fetched["dup_miss"], "generated:dup_miss");
    assert_eq!(calls.load(Ordering::SeqCst), 1, "generate must only run once per distinct missed key");
    assert_eq!(store.read::<String>("dup_hit").unwrap().as_deref(), Some("original"));
    assert_eq!(store.read::<String>("dup_miss").unwrap().as_deref(), Some("generated:dup_miss"));
}

#[test]
fn file_store_sidecar_lock_serializes_across_independent_instances_and_handles_lock_named_keys() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    std::fs::write(root.join(".gitkeep"), "").unwrap();

    // Two independent FileStore instances share no in-process Mutex stripes, so
    // concurrent increments on a brand-new key rely solely on the OS sidecar file lock.
    let barrier = Arc::new(std::sync::Barrier::new(4));
    let mut handles = Vec::new();
    for _ in 0..4 {
        let path = root.clone();
        let b = barrier.clone();
        handles.push(std::thread::spawn(move || {
            let store = FileStore::new(path).into_store();
            b.wait();
            for _ in 0..25 {
                store.increment("cross_instance_counter", 1).unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let store = FileStore::new(&root).into_store();
    assert_eq!(store.read_counter("cross_instance_counter").unwrap(), Some(100));

    // A real cache key ending in `.lock` does not collide with sidecar lock files.
    store.write("foo.lock", &"real-entry").unwrap();
    store.increment("foo", 1).unwrap();
    assert_eq!(store.read::<String>("foo.lock").unwrap().as_deref(), Some("real-entry"));
    assert_eq!(store.read_counter("foo").unwrap(), Some(1));

    let re = regex::Regex::new("^foo\\.lock$").unwrap();
    store.delete_matched(&re).unwrap();
    assert_eq!(store.read::<String>("foo.lock").unwrap(), None);
    assert_eq!(store.read_counter("foo").unwrap(), Some(1));

    store.cleanup().unwrap();
    assert_eq!(store.read_counter("foo").unwrap(), Some(1));

    store.clear().unwrap();
    assert!(root.join(".gitkeep").exists());
    assert_eq!(store.read_counter("foo").unwrap(), None);
}

#[test]
fn relation_collection_cache_keys_sql_query_cache_and_top_level_shortcuts() {
    nails::record::establish_connection(":memory:");
    nails::record::with_connection(|c| {
        c.execute_batch(
            "CREATE TABLE IF NOT EXISTS cached_posts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                title TEXT NOT NULL,
                updated_at datetime(6) NOT NULL
            );
            CREATE TABLE IF NOT EXISTS cached_comments (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                cached_post_id INTEGER NOT NULL,
                body TEXT NOT NULL,
                updated_at datetime(6) NOT NULL
            );",
        )
    })
    .unwrap();

    // 1. Relation::cache_key / cache_version / cache_key_with_version / to_cache_key
    let empty_rel = CachedPost::query();
    assert_eq!(empty_rel.cache_version().unwrap().as_deref(), Some("0"));

    let mut p1 = CachedPost { title: "Alpha".into(), ..CachedPost::default() };
    p1.save().unwrap();
    let mut p2 = CachedPost { title: "Beta".into(), ..CachedPost::default() };
    p2.save().unwrap();

    let all_key_1 = CachedPost::query().to_cache_key().unwrap();
    assert!(all_key_1.cache_key().starts_with("cached_posts/query-"));
    assert!(all_key_1.cache_version().unwrap().starts_with("2-"));
    assert_eq!(CachedPost::query().cache_key_with_version().unwrap(), format!("{}-{}", all_key_1.cache_key(), all_key_1.cache_version().unwrap()));

    // Different filter produces a different query cache key.
    let filtered_key = CachedPost::where_eq("title", "Alpha").cache_key().unwrap();
    assert_ne!(filtered_key, all_key_1.cache_key());

    // Long strings sharing a 50-byte prefix and equal-length blobs must not collide.
    let prefix = "x".repeat(60);
    let long_a = CachedPost::where_eq("title", format!("{prefix}-a")).cache_key().unwrap();
    let long_b = CachedPost::where_eq("title", format!("{prefix}-b")).cache_key().unwrap();
    assert_ne!(long_a, long_b);
    let blob_a = CachedPost::query().where_("\"cached_posts\".\"title\" = ?", &[&vec![1_u8; 16]]).cache_key().unwrap();
    let blob_b = CachedPost::query().where_("\"cached_posts\".\"title\" = ?", &[&vec![2_u8; 16]]).cache_key().unwrap();
    assert_ne!(blob_a, blob_b);

    // `distinct().cache_version()` counts distinct records even when timestamps tie.
    nails::testing::freeze_time(|| {
        let mut d1 = CachedPost { title: "Tie1".into(), ..CachedPost::default() };
        d1.save().unwrap();
        let mut d2 = CachedPost { title: "Tie2".into(), ..CachedPost::default() };
        d2.save().unwrap();
        let tied_v1 = CachedPost::query().where_("title LIKE 'Tie%'", &[]).distinct().cache_version().unwrap().unwrap();
        assert!(tied_v1.starts_with("2-"), "expected 2 distinct records, got {tied_v1}");
        d2.destroy().unwrap();
        let tied_v2 = CachedPost::query().where_("title LIKE 'Tie%'", &[]).distinct().cache_version().unwrap().unwrap();
        assert!(tied_v2.starts_with("1-"), "expected 1 distinct record after delete, got {tied_v2}");
        d1.destroy().unwrap();
    });

    // Limit subquery reflects the sliced count.
    let limited_ver = CachedPost::query().limit(1).cache_version().unwrap().unwrap();
    assert!(limited_ver.starts_with("1-"), "expected limited version to start with 1-, got {limited_ver}");

    // Recyclable cache key invalidation via Relation::to_cache_key().
    let store = MemoryStore::new().into_store();
    let v1: String = store.fetch(&all_key_1, || Ok("snapshot-1".to_string())).unwrap();
    assert_eq!(v1, "snapshot-1");

    travel(Duration::from_secs(5), || {
        p1.title = "Alpha-edited".into();
        p1.save().unwrap();
        let all_key_2 = CachedPost::query().to_cache_key().unwrap();
        assert_eq!(all_key_2.cache_key(), all_key_1.cache_key());
        assert_ne!(all_key_2.cache_version(), all_key_1.cache_version());
        let v2: String = store.fetch(&all_key_2, || Ok("snapshot-2".to_string())).unwrap();
        assert_eq!(v2, "snapshot-2");
    });

    // 2. Active Record SQL query cache (`nails::record::cache` / `uncached` / write invalidation)
    let before = nails::record::query_count();
    nails::record::cache(|| {
        let first = CachedPost::query().load().unwrap();
        let second = CachedPost::query().load().unwrap();
        let third = CachedPost::query().load().unwrap();
        assert_eq!(first.len(), 2);
        assert_eq!(second.len(), 2);
        assert_eq!(third.len(), 2);
        // Only the first SELECT hit SQLite; the next two were served from the query cache.
        assert_eq!(nails::record::query_count() - before, 1);

        // `uncached` bypasses the query cache without clearing the outer cache.
        let uncached_rows = nails::record::uncached(|| CachedPost::query().load().unwrap());
        assert_eq!(uncached_rows.len(), 2);
        assert_eq!(nails::record::query_count() - before, 2);

        // Still cached after leaving `uncached`.
        let fourth = CachedPost::query().load().unwrap();
        assert_eq!(fourth.len(), 2);
        assert_eq!(nails::record::query_count() - before, 2);

        // A write automatically clears the query cache so subsequent SELECT sees new data.
        let mut p3 = CachedPost { title: "Gamma".into(), ..CachedPost::default() };
        p3.save().unwrap();
        let after_write = CachedPost::query().load().unwrap();
        assert_eq!(after_write.len(), 3);

        // An unlogged cached SELECT must not mislabel or skip counting a subsequent write.
        let _ = nails::record::with_connection(|c| c.query("SELECT COUNT(*) FROM \"cached_posts\"", &[])).unwrap();
        let _ = nails::record::with_connection(|c| c.query("SELECT COUNT(*) FROM \"cached_posts\"", &[])).unwrap();
        let before_update = nails::record::query_count();
        CachedPost::where_eq("id", p3.id).update_all(&[("title", &"Gamma-updated")]).unwrap();
        assert_eq!(nails::record::query_count() - before_update, 1);
    });

    // Secondary Connection instances must not leak cached rows across `record::cache` scopes.
    let dir = tempfile::tempdir().unwrap();
    let secondary_cfg = nails::db::Config::Sqlite(dir.path().join("secondary.sqlite3"));
    let secondary_reader = nails::db::Connection::open(&secondary_cfg).unwrap();
    let secondary_writer = nails::db::Connection::open(&secondary_cfg).unwrap();
    secondary_writer.execute("CREATE TABLE items (val TEXT NOT NULL)", &[]).unwrap();
    secondary_writer.execute("INSERT INTO items (val) VALUES ('v1')", &[]).unwrap();

    nails::record::cache(|| {
        let first: String = secondary_reader.query_row("SELECT val FROM items LIMIT 1", &[]).unwrap();
        assert_eq!(first, "v1");
    });
    secondary_writer.execute("UPDATE items SET val = 'v2'", &[]).unwrap();
    nails::record::cache(|| {
        let second: String = secondary_reader.query_row("SELECT val FROM items LIMIT 1", &[]).unwrap();
        assert_eq!(second, "v2");

        // `BEGIN IMMEDIATE` clears pre-lock cached rows so write transactions observe concurrent updates.
        secondary_writer.execute("UPDATE items SET val = 'v3'", &[]).unwrap();
        secondary_reader.begin_immediate().unwrap();
        let third: String = secondary_reader.query_row("SELECT val FROM items LIMIT 1", &[]).unwrap();
        secondary_reader.commit().unwrap();
        assert_eq!(third, "v3");
    });

    // `reload()` and `.lock()` bypass the query cache inside `record::cache`.
    nails::record::cache(|| {
        let fetched = CachedPost::find(p1.id).unwrap();
        let before_reload = nails::record::query_count();
        let _cached_again = CachedPost::find(p1.id).unwrap();
        assert_eq!(nails::record::query_count(), before_reload);
        let _reloaded = fetched.reload().unwrap();
        assert_eq!(nails::record::query_count(), before_reload + 1);
        let _locked = CachedPost::query().where_eq("id", p1.id).lock().first().unwrap();
        assert_eq!(nails::record::query_count(), before_reload + 2);

        // `uncached_with_dirties(false, ..)` lets internal writes (e.g. Solid Cache on primary DB)
        // run without wiping cached application queries.
        let _prime = CachedPost::find(p1.id).unwrap();
        let before_internal_write = nails::record::query_count();
        nails::record::uncached_with_dirties(false, || {
            nails::record::with_connection(|c| c.execute("CREATE TABLE IF NOT EXISTS _internal_scratch (x INTEGER)", &[])).unwrap();
        });
        let _still_cached = CachedPost::find(p1.id).unwrap();
        assert_eq!(nails::record::query_count(), before_internal_write);
    });

    // Unsaved records and partial `select()` records omitting `updated_at` must not emit a bogus cache_version.
    assert_eq!(CachedPost::default().cache_version(), None);
    let partial = CachedPost::where_eq("id", p1.id).select(&["id", "title"]).first().unwrap().unwrap();
    assert_eq!(partial.cache_version(), None);

    // Preloaded associations (`Loaded<M>`) serialize lazily so children retain `__nails_cache_key` / `__nails_cache_version`.
    let mut cm = CachedComment { cached_post_id: p1.id, body: "First!".into(), ..CachedComment::default() };
    cm.save().unwrap();
    let comments_assoc =
        Association::<CachedPost, CachedComment>::new("cached_comments", nails::assoc::AssociationKind::HasMany { foreign_key: "cached_post_id" });
    let loaded = CachedPost::where_eq("id", p1.id).includes(comments_assoc).load_included().unwrap();
    let view_val = minijinja::Value::from_serialize(&loaded[0]);
    let child_val = view_val.get_attr("cached_comments").unwrap().get_item_by_index(0).unwrap();
    assert_eq!(child_val.get_attr("__nails_cache_key").unwrap().as_str(), Some(cm.cache_key().as_str()));
    assert_eq!(child_val.get_attr("__nails_cache_version").unwrap().as_str(), cm.cache_version().as_deref());

    // 3. Top-level `nails::cache::*_with`, `with_local_cache`, and `mute` shortcuts.
    nails::cache::install_store(MemoryStore::new());
    let opts = CacheOptions::new().namespace("top_shortcuts");
    assert!(nails::cache::write_multi_with(&[("a", 1_i64), ("b", 2_i64)], &opts).unwrap());
    let got = nails::cache::read_multi_with::<i64, _>(&["a", "b"], &opts).unwrap();
    assert_eq!(got["a"], 1);
    assert_eq!(got["b"], 2);
    let fetched = nails::cache::fetch_multi_with::<i64, _, _>(&["a", "c"], &opts, |_| Ok(3)).unwrap();
    assert_eq!(fetched["a"], 1);
    assert_eq!(fetched["c"], 3);
    assert!(nails::cache::exist_with("c", &opts).unwrap());
    assert_eq!(nails::cache::increment_with("cnt", 4, &opts).unwrap(), Some(4));
    assert_eq!(nails::cache::decrement_with("cnt", 1, &opts).unwrap(), Some(3));
    assert_eq!(nails::cache::read_counter_with("cnt", &opts).unwrap(), Some(3));
    assert!(nails::cache::write_counter_with("cnt", 9, &opts).unwrap());
    assert_eq!(nails::cache::read_counter_with("cnt", &opts).unwrap(), Some(9));
    assert!(nails::cache::delete_with("c", &opts).unwrap());
    assert_eq!(nails::cache::delete_multi_with(&["a", "b"], &opts).unwrap(), 2);
    nails::cache::with_local_cache(|| {
        nails::cache::mute(|| {
            assert!(nails::cache::store().is_silenced());
        });
    });
    nails::cache::cleanup().unwrap();
}
