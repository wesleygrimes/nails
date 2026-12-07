//! `ActiveSupport::Cache::Store`: low-level [`CacheStore`] backend trait and
//! ergonomic typed [`Store`] handle with instrumentation, `LocalCache`,
//! `race_condition_ttl`, versioning, compression, and multi-key operations.

use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

use regex::Regex;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::cache::CacheError;
use crate::cache::entry::{Entry, now_timestamp};
use crate::cache::key::{CacheKey, expand_and_namespace_key, key_matcher, normalize_version, truncate_key};
use crate::cache::local_cache::{self, LocalSlot};
use crate::cache::options::{CacheOptions, MergedOptions, Namespace, StoreOptions, WriteOptions};
use crate::error::{Error, Result};

/// Low-level cache storage backend SPI implemented by [`crate::cache::MemoryStore`],
/// [`crate::cache::FileStore`], [`crate::cache::NullStore`], and `nails_cache::SolidCacheStore`.
///
/// Mirrors the subclass methods of Rails' `ActiveSupport::Cache::Store`.
pub trait CacheStore: Send + Sync {
    /// Human-readable store class name (e.g. `"ActiveSupport::Cache::MemoryStore"`).
    fn store_name(&self) -> &'static str;

    /// Store-level default options.
    fn store_options(&self) -> &StoreOptions;

    /// Optional unique ID opting this store into [`local_cache`] (`Strategy::LocalCache`).
    fn local_cache_id(&self) -> Option<u64> {
        None
    }

    /// Whether this store advertises cache versioning support (default `true`).
    fn supports_cache_versioning(&self) -> bool {
        true
    }

    /// Store-specific key normalization hook run after expanding & namespacing.
    ///
    /// By default truncates to `store_options().max_key_size`. Stores with custom
    /// key rules override this (`FileStore` maps to paths, `MemCacheStore` escapes
    /// control/whitespace bytes before truncating, `SolidCacheStore` truncates at
    /// `max_key_bytesize`).
    fn normalize_key_for_store(&self, key: String, _options: &MergedOptions) -> String {
        truncate_key(key, self.store_options().max_key_size)
    }

    /// Whether `write_multi` should populate an active [`local_cache`] with written
    /// entries (matching `SolidCache::Store::Api#write_multi_entries`) rather than
    /// merely invalidating them.
    fn populate_local_cache_on_write_multi(&self) -> bool {
        false
    }

    /// Reads an entry from the underlying storage (`read_entry`).
    fn read_entry(&self, key: &str, options: &MergedOptions) -> Result<Option<Entry>>;

    /// Writes an entry to the underlying storage (`write_entry`).
    fn write_entry(&self, key: &str, entry: Entry, options: &MergedOptions) -> Result<bool>;

    /// Deletes an entry from the underlying storage (`delete_entry`).
    fn delete_entry(&self, key: &str, options: &MergedOptions) -> Result<bool>;

    /// Reads multiple entries at once (`read_multi_entries`). Default loops [`Self::read_entry`].
    fn read_multi_entries(&self, keys: &[String], options: &MergedOptions) -> Result<HashMap<String, Entry>> {
        let mut results = HashMap::with_capacity(keys.len());
        for key in keys {
            if let Some(entry) = self.read_entry(key, options)? {
                results.insert(key.clone(), entry);
            }
        }
        Ok(results)
    }

    /// Writes multiple entries at once (`write_multi_entries`). Default loops [`Self::write_entry`].
    fn write_multi_entries(&self, entries: Vec<(String, Entry)>, options: &MergedOptions) -> Result<bool> {
        let mut all_ok = true;
        for (key, entry) in entries {
            if !self.write_entry(&key, entry, options)? {
                all_ok = false;
            }
        }
        Ok(all_ok)
    }

    /// Deletes multiple entries at once (`delete_multi_entries`). Default loops [`Self::delete_entry`].
    fn delete_multi_entries(&self, keys: &[String], options: &MergedOptions) -> Result<usize> {
        let mut deleted = 0;
        for key in keys {
            if self.delete_entry(key, options)? {
                deleted += 1;
            }
        }
        Ok(deleted)
    }

    /// Increments an integer counter (`increment`).
    fn increment_entry(&self, _key: &str, _amount: i64, _version: Option<&str>, _options: &MergedOptions) -> Result<Option<i64>> {
        Err(Error::Cache(CacheError::NotSupported(format!("{} does not support increment", self.store_name()))))
    }

    /// Decrements an integer counter (`decrement`).
    fn decrement_entry(&self, _key: &str, _amount: i64, _version: Option<&str>, _options: &MergedOptions) -> Result<Option<i64>> {
        Err(Error::Cache(CacheError::NotSupported(format!("{} does not support decrement", self.store_name()))))
    }

    /// Deletes all entries whose normalized key matches `matcher` (`delete_matched`).
    fn delete_matched_entries(&self, _matcher: &Regex, _options: &MergedOptions) -> Result<()> {
        Err(Error::Cache(CacheError::NotSupported(format!("{} does not support delete_matched", self.store_name()))))
    }

    /// Deletes all entries matching a glob pattern (used by `RedisCacheStore` `SCAN MATCH`).
    fn delete_matched_glob_entries(&self, _pattern: &str, _options: &MergedOptions) -> Result<()> {
        Err(Error::Cache(CacheError::NotSupported(format!("{} does not support glob delete_matched", self.store_name()))))
    }

    /// Removes expired entries (`cleanup`).
    fn cleanup_entries(&self, _options: &MergedOptions) -> Result<()> {
        Err(Error::Cache(CacheError::NotSupported(format!("{} does not support cleanup", self.store_name()))))
    }

    /// Clears the entire cache (`clear`).
    fn clear_entries(&self, _options: &MergedOptions) -> Result<()> {
        Err(Error::Cache(CacheError::NotSupported(format!("{} does not support clear", self.store_name()))))
    }

    /// Hook called during application shutdown to flush/drain background tasks.
    fn shutdown(&self) {}

    fn as_any(&self) -> &dyn Any;
}

/// Instrumentation event emitted for every cache operation (`cache_<op>.active_support`).
#[derive(Clone, Debug)]
pub struct CacheEvent {
    pub name: String,
    pub store: String,
    pub key: Option<String>,
    pub keys: Vec<String>,
    pub hit: Option<bool>,
    pub hits: Vec<String>,
    pub super_operation: Option<&'static str>,
}

type EventSubscriber = Arc<dyn Fn(&CacheEvent) + Send + Sync>;

static EVENT_SUBSCRIBERS: RwLock<Vec<(u64, EventSubscriber)>> = RwLock::new(Vec::new());
static NEXT_SUBSCRIBER_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// Subscription guard returned by [`subscribe_events`]; unsubscribes on drop.
pub struct EventSubscription {
    id: u64,
}

impl Drop for EventSubscription {
    fn drop(&mut self) {
        if let Ok(mut subs) = EVENT_SUBSCRIBERS.write() {
            subs.retain(|(id, _)| *id != self.id);
        }
    }
}

/// Subscribes to `cache_*.active_support` instrumentation events (for tests & metrics).
pub fn subscribe_events(callback: impl Fn(&CacheEvent) + Send + Sync + 'static) -> EventSubscription {
    let id = NEXT_SUBSCRIBER_ID.fetch_add(1, Ordering::Relaxed);
    if let Ok(mut subs) = EVENT_SUBSCRIBERS.write() {
        subs.push((id, Arc::new(callback)));
    }
    EventSubscription { id }
}

fn emit_event(event: &CacheEvent) {
    let subs: Vec<EventSubscriber> = EVENT_SUBSCRIBERS.read().map_or_default(|s| s.iter().map(|(_, cb)| cb.clone()).collect());
    for cb in subs {
        cb(event);
    }
}

/// Shared, thread-safe handle to an `ActiveSupport::Cache::Store`.
///
/// Cloning is cheap (`Arc` bump) and preserves runtime namespace / silence settings.
#[derive(Clone)]
pub struct Store {
    inner: Arc<dyn CacheStore>,
    namespace: Arc<RwLock<Option<Namespace>>>,
    silenced: Arc<AtomicBool>,
    debug_logging: Arc<AtomicBool>,
}

impl fmt::Debug for Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Store")
            .field("store", &self.inner.store_name())
            .field("namespace", &self.namespace())
            .field("silenced", &self.is_silenced())
            .field("debug_logging", &self.debug_logging.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl Store {
    /// Wraps a concrete [`CacheStore`] implementation.
    pub fn new(inner: Arc<dyn CacheStore>) -> Self {
        let initial_ns = inner.store_options().namespace.clone();
        let debug_logging = std::env::var("NAILS_CACHE_DEBUG").is_ok_and(|v| v == "1");
        Self {
            inner,
            namespace: Arc::new(RwLock::new(initial_ns)),
            silenced: Arc::new(AtomicBool::new(false)),
            debug_logging: Arc::new(AtomicBool::new(debug_logging)),
        }
    }

    pub fn store_name(&self) -> &'static str {
        self.inner.store_name()
    }

    pub fn options(&self) -> &StoreOptions {
        self.inner.store_options()
    }

    pub fn supports_cache_versioning(&self) -> bool {
        self.inner.supports_cache_versioning()
    }

    pub fn backend_ref(&self) -> &dyn CacheStore {
        self.inner.as_ref()
    }

    /// Downcasts the inner [`CacheStore`] to a concrete type (e.g. `MemoryStore` or `SolidCacheStore`).
    pub fn downcast_ref<S: CacheStore + 'static>(&self) -> Option<&S> {
        self.inner.as_any().downcast_ref::<S>()
    }

    /// Gets the current resolved store namespace (`Store#namespace`).
    pub fn namespace(&self) -> Option<String> {
        self.namespace.read().unwrap_or_else(std::sync::PoisonError::into_inner).as_ref().and_then(Namespace::resolve)
    }

    /// Updates the store's default namespace (`Store#namespace=`).
    pub fn set_namespace(&self, namespace: Option<impl Into<Namespace>>) {
        *self.namespace.write().unwrap_or_else(std::sync::PoisonError::into_inner) = namespace.map(Into::into);
    }

    /// Silences cache debug logging (`Store#silence!`).
    pub fn silence(&self) -> &Self {
        self.silenced.store(true, Ordering::Relaxed);
        self
    }

    pub fn is_silenced(&self) -> bool {
        self.silenced.load(Ordering::Relaxed)
    }

    /// Enables or disables cache operation debug logs (`Cache read: ...`).
    pub fn set_debug_logging(&self, enabled: bool) -> &Self {
        self.debug_logging.store(enabled, Ordering::Relaxed);
        self
    }

    /// Silences logging for the duration of `block` (`Store#mute`).
    pub fn mute<R>(&self, block: impl FnOnce() -> R) -> R {
        let prev = self.silenced.swap(true, Ordering::Relaxed);
        struct Restore<'a>(&'a AtomicBool, bool);
        impl Drop for Restore<'_> {
            fn drop(&mut self) {
                self.0.store(self.1, Ordering::Relaxed);
            }
        }
        let _guard = Restore(&self.silenced, prev);
        block()
    }

    // -----------------------------------------------------------------------
    // LocalCache strategy (`Strategy::LocalCache`)
    // -----------------------------------------------------------------------

    /// Enables a thread-local in-memory cache for the duration of `block`.
    pub fn with_local_cache<R>(&self, block: impl FnOnce() -> R) -> R {
        match self.inner.local_cache_id() {
            Some(id) => local_cache::with_local_cache(id, block),
            None => block(),
        }
    }

    /// Starts a new thread-local cache on this thread (`new_local_cache`).
    pub fn new_local_cache(&self) {
        if let Some(id) = self.inner.local_cache_id() {
            local_cache::new_local_cache(id);
        }
    }

    /// Tears down the current thread's local cache (`unset_local_cache`).
    pub fn unset_local_cache(&self) {
        if let Some(id) = self.inner.local_cache_id() {
            local_cache::unset_local_cache(id);
        }
    }

    pub fn has_local_cache(&self) -> bool {
        self.inner.local_cache_id().is_some_and(local_cache::is_active)
    }

    /// Shuts down any background threads owned by the underlying store.
    pub fn shutdown(&self) {
        self.inner.shutdown();
    }

    // -----------------------------------------------------------------------
    // Serialization helpers (matching `serialize_entry` / `deserialize_entry`)
    // -----------------------------------------------------------------------

    pub fn serialize_entry(&self, entry: &Entry, options: &MergedOptions) -> Result<Vec<u8>> {
        let coder = &self.inner.store_options().coder;
        if coder.supports_compression() && options.compress { coder.dump_compressed(entry, options.compress_threshold) } else { coder.dump(entry) }
    }

    pub fn deserialize_entry(&self, payload: &[u8]) -> Option<Entry> {
        self.inner.store_options().coder.load(payload).unwrap_or_default()
    }

    // -----------------------------------------------------------------------
    // Core read / write / fetch / delete / exist API
    // -----------------------------------------------------------------------

    /// Reads a typed value from the cache (`Rails.cache.read(name)`).
    pub fn read<T: DeserializeOwned>(&self, name: &(impl CacheKey + ?Sized)) -> Result<Option<T>> {
        self.read_with(name, &CacheOptions::default())
    }

    /// Reads a typed value from the cache with options (`Rails.cache.read(name, **options)`).
    pub fn read_with<T: DeserializeOwned>(&self, name: &(impl CacheKey + ?Sized), options: &CacheOptions) -> Result<Option<T>> {
        let merged = self.merged_options(options)?;
        let logical_key = Self::normalize_logical_key(name, &merged)?;
        let store_key = self.inner.normalize_key_for_store(logical_key.clone(), &merged);
        let version = normalize_version(name, merged.version.as_deref());

        let mut event = self.new_event("read", Some(logical_key), vec![]);
        let (entry_opt, from_local) = self.read_entry_with_local(&store_key, &merged)?;
        if from_local {
            event.store = "ActiveSupport::Cache::Strategy::LocalCache::LocalStore".into();
        }

        let result = if let Some(entry) = entry_opt {
            if entry.is_expired() {
                let _ = self.delete_entry_with_local(&store_key, &merged);
                event.hit = Some(false);
                None
            } else if entry.mismatched(version.as_deref()) {
                event.hit = Some(false);
                None
            } else if let Ok(val) = decode_entry_value::<T>(&entry) {
                event.hit = Some(true);
                Some(val)
            } else {
                event.hit = Some(false);
                None
            }
        } else {
            event.hit = Some(false);
            None
        };

        self.finish_event("read", &event);
        Ok(result)
    }

    /// Reads raw bytes from the cache (`read(name, raw: true)`).
    pub fn read_raw(&self, name: &(impl CacheKey + ?Sized)) -> Result<Option<Vec<u8>>> {
        self.read_raw_with(name, &CacheOptions::new().raw(true))
    }

    /// Reads raw bytes from the cache with options.
    pub fn read_raw_with(&self, name: &(impl CacheKey + ?Sized), options: &CacheOptions) -> Result<Option<Vec<u8>>> {
        let mut opts = options.clone();
        opts.raw = Some(true);
        let merged = self.merged_options(&opts)?;
        let logical_key = Self::normalize_logical_key(name, &merged)?;
        let store_key = self.inner.normalize_key_for_store(logical_key.clone(), &merged);
        let version = normalize_version(name, merged.version.as_deref());

        let mut event = self.new_event("read", Some(logical_key), vec![]);
        let (entry_opt, from_local) = self.read_entry_with_local(&store_key, &merged)?;
        if from_local {
            event.store = "ActiveSupport::Cache::Strategy::LocalCache::LocalStore".into();
        }

        let result = if let Some(entry) = entry_opt {
            if entry.is_expired() {
                let _ = self.delete_entry_with_local(&store_key, &merged);
                event.hit = Some(false);
                None
            } else if entry.mismatched(version.as_deref()) {
                event.hit = Some(false);
                None
            } else if let Ok(bytes) = entry.value_bytes() {
                event.hit = Some(true);
                Some(bytes)
            } else {
                event.hit = Some(false);
                None
            }
        } else {
            event.hit = Some(false);
            None
        };

        self.finish_event("read", &event);
        Ok(result)
    }

    /// Writes a typed value to the cache (`Rails.cache.write(name, value)`).
    pub fn write<T: Serialize + ?Sized>(&self, name: &(impl CacheKey + ?Sized), value: &T) -> Result<bool> {
        self.write_with(name, value, &CacheOptions::default())
    }

    /// Writes a typed value to the cache with options (`Rails.cache.write(name, value, **options)`).
    pub fn write_with<T: Serialize + ?Sized>(&self, name: &(impl CacheKey + ?Sized), value: &T, options: &CacheOptions) -> Result<bool> {
        let merged = self.merged_options(options)?;
        let logical_key = Self::normalize_logical_key(name, &merged)?;
        let store_key = self.inner.normalize_key_for_store(logical_key.clone(), &merged);
        let version = normalize_version(name, merged.version.as_deref());

        let entry = encode_value_to_entry(value, merged.expires_in, version, merged.raw)?;
        let event = self.new_event("write", Some(logical_key), vec![]);
        let written = self.write_entry_with_local(&store_key, entry, &merged)?;
        self.finish_event("write", &event);
        Ok(written)
    }

    /// Writes raw bytes to the cache (`write(name, bytes, raw: true)`).
    pub fn write_raw(&self, name: &(impl CacheKey + ?Sized), value: &[u8]) -> Result<bool> {
        self.write_raw_with(name, value, &CacheOptions::new().raw(true))
    }

    /// Writes raw bytes to the cache with options.
    pub fn write_raw_with(&self, name: &(impl CacheKey + ?Sized), value: &[u8], options: &CacheOptions) -> Result<bool> {
        let mut opts = options.clone();
        opts.raw = Some(true);
        let merged = self.merged_options(&opts)?;
        let logical_key = Self::normalize_logical_key(name, &merged)?;
        let store_key = self.inner.normalize_key_for_store(logical_key.clone(), &merged);
        let version = normalize_version(name, merged.version.as_deref());

        let entry = Entry::from_raw_bytes(value.to_vec(), merged.expires_in, version);
        let event = self.new_event("write", Some(logical_key), vec![]);
        let written = self.write_entry_with_local(&store_key, entry, &merged)?;
        self.finish_event("write", &event);
        Ok(written)
    }

    /// Fetches a value from the cache, computing and writing it on miss (`Rails.cache.fetch(name) { ... }`).
    pub fn fetch<T, F>(&self, name: &(impl CacheKey + ?Sized), generate: F) -> Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce() -> Result<T>,
    {
        self.fetch_with(name, &CacheOptions::default(), |_key, _opts| generate())
    }

    /// Fetches a value from the cache with options and dynamic [`WriteOptions`]
    /// (`Rails.cache.fetch(name, **options) { |key, write_options| ... }`).
    pub fn fetch_with<T, F>(&self, name: &(impl CacheKey + ?Sized), options: &CacheOptions, generate: F) -> Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce(&str, &mut WriteOptions) -> Result<T>,
    {
        let merged = self.merged_options(options)?;
        let logical_key = Self::normalize_logical_key(name, &merged)?;
        let store_key = self.inner.normalize_key_for_store(logical_key.clone(), &merged);
        let version = normalize_version(name, merged.version.as_deref());

        let mut hit_value: Option<T> = None;
        if !merged.force {
            let mut read_event = self.new_event("read", Some(logical_key.clone()), vec![]);
            read_event.super_operation = Some("fetch");
            let (cached_entry, from_local) = self.read_entry_with_local(&store_key, &merged)?;
            if from_local {
                read_event.store = "ActiveSupport::Cache::Strategy::LocalCache::LocalStore".into();
            }
            let live_entry = self.handle_expired_entry(cached_entry, &store_key, &merged)?;
            if let Some(entry) = live_entry
                && !entry.mismatched(version.as_deref())
                && let Ok(val) = decode_entry_value::<T>(&entry)
            {
                hit_value = Some(val);
            }
            read_event.hit = Some(hit_value.is_some());
            self.finish_event("read", &read_event);
        }

        if let Some(value) = hit_value {
            let hit_event = self.new_event("fetch_hit", Some(logical_key), vec![]);
            self.finish_event("fetch_hit", &hit_event);
            return Ok(value);
        }

        let mut write_opts = WriteOptions::from_call(options);
        let gen_event = self.new_event("generate", Some(logical_key.clone()), vec![]);
        let generated = generate(&logical_key, &mut write_opts)?;
        self.finish_event("generate", &gen_event);

        let should_skip = merged.skip_nil && is_json_null(&generated);
        if !should_skip {
            let mut final_call = options.clone();
            write_opts.apply_to(&mut final_call);
            self.write_with(name, &generated, &final_call)?;
        }

        Ok(generated)
    }

    /// Blockless `fetch` (`Rails.cache.fetch(name, **options)` without a block).
    /// Errors if `force: true` is passed without a block, matching Rails.
    pub fn fetch_or_read<T: DeserializeOwned>(&self, name: &(impl CacheKey + ?Sized), options: &CacheOptions) -> Result<Option<T>> {
        if options.force {
            return Err(Error::Cache(CacheError::InvalidArgument("Missing block: Calling `Cache#fetch` with `force: true` requires a block.".into())));
        }
        self.read_with(name, options)
    }

    /// Reads multiple values at once (`Rails.cache.read_multi(*names)`).
    pub fn read_multi<T: DeserializeOwned, K: CacheKey>(&self, names: &[K]) -> Result<HashMap<String, T>> {
        self.read_multi_with(names, &CacheOptions::default())
    }

    /// Reads multiple values at once with options (`Rails.cache.read_multi(*names, **options)`).
    pub fn read_multi_with<T: DeserializeOwned, K: CacheKey>(&self, names: &[K], options: &CacheOptions) -> Result<HashMap<String, T>> {
        if names.is_empty() {
            return Ok(HashMap::new());
        }
        let merged = self.merged_options(options)?;
        let key_records = self.prepare_multi_keys(names, &merged)?;
        let logical_keys: Vec<String> = key_records.iter().map(|r| r.logical_key.clone()).collect();
        let mut event = self.new_event("read_multi", None, logical_keys);

        let entries = self.read_multi_entries_with_local(&key_records, &merged)?;
        let mut results = HashMap::with_capacity(entries.len());
        let mut hits = Vec::with_capacity(entries.len());
        for rec in &key_records {
            if let Some(entry) = entries.get(&rec.store_key) {
                if entry.is_expired() {
                    let _ = self.delete_entry_with_local(&rec.store_key, &merged);
                } else if !entry.mismatched(rec.version.as_deref())
                    && let Ok(val) = decode_entry_value::<T>(entry)
                {
                    results.insert(rec.raw_name.clone(), val);
                    hits.push(rec.logical_key.clone());
                }
            }
        }
        event.hits = hits;
        self.finish_event("read_multi", &event);
        Ok(results)
    }

    /// Writes multiple key-value pairs at once (`Rails.cache.write_multi(hash)`).
    pub fn write_multi<K: CacheKey, T: Serialize>(&self, items: &[(K, T)]) -> Result<bool> {
        self.write_multi_with(items, &CacheOptions::default())
    }

    /// Writes multiple key-value pairs at once with options (`Rails.cache.write_multi(hash, **options)`).
    pub fn write_multi_with<K: CacheKey, T: Serialize>(&self, items: &[(K, T)], options: &CacheOptions) -> Result<bool> {
        if items.is_empty() {
            return Ok(true);
        }
        let merged = self.merged_options(options)?;
        let mut logical_keys = Vec::with_capacity(items.len());
        let mut entries = Vec::with_capacity(items.len());
        for (name, value) in items {
            let logical_key = Self::normalize_logical_key(name, &merged)?;
            let store_key = self.inner.normalize_key_for_store(logical_key.clone(), &merged);
            let version = normalize_version(name, merged.version.as_deref());
            let entry = encode_value_to_entry(value, merged.expires_in, version, merged.raw)?;
            logical_keys.push(logical_key);
            entries.push((store_key, entry));
        }

        let event = self.new_event("write_multi", None, logical_keys);
        let populate_local = self.inner.populate_local_cache_on_write_multi();
        let local_copy = if populate_local && self.has_local_cache() { Some(entries.clone()) } else { None };
        if let Some(id) = self.inner.local_cache_id() {
            local_cache::with_store_mut(id, |local| {
                for (k, _) in &entries {
                    local.delete_entry(k);
                }
            });
        }
        let ok = self.inner.write_multi_entries(entries, &merged)?;
        if ok
            && let Some(id) = self.inner.local_cache_id()
            && let Some(written_entries) = local_copy
        {
            local_cache::with_store_mut(id, |local| {
                for (k, entry) in written_entries {
                    local.write_entry(k, LocalSlot::Hit(entry));
                }
            });
        }
        self.finish_event("write_multi", &event);
        Ok(ok)
    }

    /// Fetches multiple keys, invoking `generate` for each miss and writing misses
    /// in a single `write_multi` (`Rails.cache.fetch_multi(*names) { |key| ... }`).
    pub fn fetch_multi<T, K, F>(&self, names: &[K], generate: F) -> Result<HashMap<String, T>>
    where
        T: Serialize + DeserializeOwned,
        K: CacheKey,
        F: FnMut(&K) -> Result<T>,
    {
        self.fetch_multi_with(names, &CacheOptions::default(), generate)
    }

    /// Like [`Self::fetch_multi`], with [`CacheOptions`].
    pub fn fetch_multi_with<T, K, F>(&self, names: &[K], options: &CacheOptions, mut generate: F) -> Result<HashMap<String, T>>
    where
        T: Serialize + DeserializeOwned,
        K: CacheKey,
        F: FnMut(&K) -> Result<T>,
    {
        if names.is_empty() {
            return Ok(HashMap::new());
        }
        let merged = self.merged_options(options)?;
        let key_records = self.prepare_multi_keys(names, &merged)?;
        let logical_keys: Vec<String> = key_records.iter().map(|r| r.logical_key.clone()).collect();
        let mut event = self.new_event("read_multi", None, logical_keys);
        event.super_operation = Some("fetch_multi");

        let mut reads: HashMap<String, T> = HashMap::new();
        if !merged.force {
            let entries = self.read_multi_entries_with_local(&key_records, &merged)?;
            for rec in &key_records {
                if let Some(entry) = entries.get(&rec.store_key) {
                    if entry.is_expired() {
                        let _ = self.delete_entry_with_local(&rec.store_key, &merged);
                    } else if !entry.mismatched(rec.version.as_deref())
                        && let Ok(val) = decode_entry_value::<T>(entry)
                    {
                        reads.insert(rec.raw_name.clone(), val);
                        event.hits.push(rec.logical_key.clone());
                    }
                }
            }
        }

        let mut results: HashMap<String, T> = HashMap::with_capacity(names.len());
        let mut writes: Vec<(String, Entry)> = Vec::new();
        for (name, rec) in names.iter().zip(&key_records) {
            if let Some(hit) = reads.remove(&rec.raw_name) {
                results.insert(rec.raw_name.clone(), hit);
            } else {
                let value = generate(name)?;
                let skip = merged.skip_nil && is_json_null(&value);
                if !skip {
                    let entry = encode_value_to_entry(&value, merged.expires_in, rec.version.clone(), merged.raw)?;
                    writes.push((rec.store_key.clone(), entry));
                }
                results.insert(rec.raw_name.clone(), value);
            }
        }
        self.finish_event("read_multi", &event);

        if !writes.is_empty() {
            let write_keys: Vec<String> = writes.iter().map(|(k, _)| k.clone()).collect();
            let write_event = self.new_event("write_multi", None, write_keys);
            if let Some(id) = self.inner.local_cache_id() {
                local_cache::with_store_mut(id, |local| {
                    for (k, _) in &writes {
                        local.delete_entry(k);
                    }
                });
            }
            self.inner.write_multi_entries(writes, &merged)?;
            self.finish_event("write_multi", &write_event);
        }

        Ok(results)
    }

    /// Deletes a single entry (`Rails.cache.delete(name)`).
    pub fn delete(&self, name: &(impl CacheKey + ?Sized)) -> Result<bool> {
        self.delete_with(name, &CacheOptions::default())
    }

    /// Deletes a single entry with options.
    pub fn delete_with(&self, name: &(impl CacheKey + ?Sized), options: &CacheOptions) -> Result<bool> {
        let merged = self.merged_options(options)?;
        let logical_key = Self::normalize_logical_key(name, &merged)?;
        let store_key = self.inner.normalize_key_for_store(logical_key.clone(), &merged);
        let event = self.new_event("delete", Some(logical_key), vec![]);
        let deleted = self.delete_entry_with_local(&store_key, &merged)?;
        self.finish_event("delete", &event);
        Ok(deleted)
    }

    /// Deletes multiple entries (`Rails.cache.delete_multi(names)`), returning the deleted count.
    pub fn delete_multi<K: CacheKey>(&self, names: &[K]) -> Result<usize> {
        self.delete_multi_with(names, &CacheOptions::default())
    }

    /// Deletes multiple entries with options.
    pub fn delete_multi_with<K: CacheKey>(&self, names: &[K], options: &CacheOptions) -> Result<usize> {
        if names.is_empty() {
            return Ok(0);
        }
        let merged = self.merged_options(options)?;
        let mut logical_keys = Vec::with_capacity(names.len());
        let mut store_keys = Vec::with_capacity(names.len());
        for name in names {
            let logical_key = Self::normalize_logical_key(name, &merged)?;
            let store_key = self.inner.normalize_key_for_store(logical_key.clone(), &merged);
            logical_keys.push(logical_key);
            store_keys.push(store_key);
        }
        let event = self.new_event("delete_multi", None, logical_keys);
        if let Some(id) = self.inner.local_cache_id() {
            local_cache::with_store_mut(id, |local| {
                for k in &store_keys {
                    local.delete_entry(k);
                }
            });
        }
        let count = self.inner.delete_multi_entries(&store_keys, &merged)?;
        self.finish_event("delete_multi", &event);
        Ok(count)
    }

    /// Returns `true` if a non-expired, version-matching entry exists (`Rails.cache.exist?(name)`).
    pub fn exist(&self, name: &(impl CacheKey + ?Sized)) -> Result<bool> {
        self.exist_with(name, &CacheOptions::default())
    }

    /// Checks entry existence with options.
    pub fn exist_with(&self, name: &(impl CacheKey + ?Sized), options: &CacheOptions) -> Result<bool> {
        let merged = self.merged_options(options)?;
        let logical_key = Self::normalize_logical_key(name, &merged)?;
        let store_key = self.inner.normalize_key_for_store(logical_key.clone(), &merged);
        let version = normalize_version(name, merged.version.as_deref());

        let event = self.new_event("exist?", Some(logical_key), vec![]);
        let (entry_opt, _) = self.read_entry_with_local(&store_key, &merged)?;
        let exists = entry_opt.is_some_and(|entry| !entry.is_expired() && !entry.mismatched(version.as_deref()));
        self.finish_event("exist?", &event);
        Ok(exists)
    }

    /// Deletes all entries whose key matches `matcher` (`Rails.cache.delete_matched(pattern)`).
    pub fn delete_matched(&self, matcher: &Regex) -> Result<()> {
        self.delete_matched_with(matcher, &CacheOptions::default())
    }

    /// Deletes all entries matching `matcher` with options.
    pub fn delete_matched_with(&self, matcher: &Regex, options: &CacheOptions) -> Result<()> {
        let merged = self.merged_options(options)?;
        let scoped = key_matcher(matcher, merged.namespace.as_deref())?;
        let event = self.new_event("delete_matched", Some(scoped.as_str().to_string()), vec![]);
        if let Some(id) = self.inner.local_cache_id() {
            local_cache::with_store_mut(id, local_cache::LocalStore::clear);
        }
        let res = self.inner.delete_matched_entries(&scoped, &merged);
        self.finish_event("delete_matched", &event);
        res
    }

    /// Deletes all entries matching a glob pattern (`RedisCacheStore#delete_matched("user_*")`).
    pub fn delete_matched_glob(&self, pattern: &str) -> Result<()> {
        self.delete_matched_glob_with(pattern, &CacheOptions::default())
    }

    /// Deletes all entries matching a glob pattern with options.
    pub fn delete_matched_glob_with(&self, pattern: &str, options: &CacheOptions) -> Result<()> {
        let merged = self.merged_options(options)?;
        let namespaced = match merged.namespace.as_deref() {
            Some(ns) if !ns.is_empty() => format!("{ns}:{pattern}"),
            _ => pattern.to_string(),
        };
        let event = self.new_event("delete_matched", Some(namespaced.clone()), vec![]);
        if let Some(id) = self.inner.local_cache_id() {
            local_cache::with_store_mut(id, local_cache::LocalStore::clear);
        }
        let res = self.inner.delete_matched_glob_entries(&namespaced, &merged);
        self.finish_event("delete_matched", &event);
        res
    }

    /// Increments an integer counter in the cache (`Rails.cache.increment(name, amount)`).
    pub fn increment(&self, name: &(impl CacheKey + ?Sized), amount: i64) -> Result<Option<i64>> {
        self.increment_with(name, amount, &CacheOptions::default())
    }

    /// Increments an integer counter with options.
    pub fn increment_with(&self, name: &(impl CacheKey + ?Sized), amount: i64, options: &CacheOptions) -> Result<Option<i64>> {
        let merged = self.merged_options(options)?;
        let logical_key = Self::normalize_logical_key(name, &merged)?;
        let store_key = self.inner.normalize_key_for_store(logical_key.clone(), &merged);
        let version = normalize_version(name, merged.version.as_deref());
        let event = self.new_event("increment", Some(logical_key), vec![]);
        let value = self.inner.increment_entry(&store_key, amount, version.as_deref(), &merged)?;
        if let Some(id) = self.inner.local_cache_id() {
            local_cache::with_store_mut(id, |local| match value {
                Some(v) => local.write_entry(store_key, LocalSlot::Hit(Entry::from_raw_bytes(v.to_string().into_bytes(), merged.expires_in, version))),
                None => {
                    local.delete_entry(&store_key);
                }
            });
        }
        self.finish_event("increment", &event);
        Ok(value)
    }

    /// Decrements an integer counter in the cache (`Rails.cache.decrement(name, amount)`).
    pub fn decrement(&self, name: &(impl CacheKey + ?Sized), amount: i64) -> Result<Option<i64>> {
        self.decrement_with(name, amount, &CacheOptions::default())
    }

    /// Decrements an integer counter with options.
    pub fn decrement_with(&self, name: &(impl CacheKey + ?Sized), amount: i64, options: &CacheOptions) -> Result<Option<i64>> {
        let merged = self.merged_options(options)?;
        let logical_key = Self::normalize_logical_key(name, &merged)?;
        let store_key = self.inner.normalize_key_for_store(logical_key.clone(), &merged);
        let version = normalize_version(name, merged.version.as_deref());
        let event = self.new_event("decrement", Some(logical_key), vec![]);
        let value = self.inner.decrement_entry(&store_key, amount, version.as_deref(), &merged)?;
        if let Some(id) = self.inner.local_cache_id() {
            local_cache::with_store_mut(id, |local| match value {
                Some(v) => local.write_entry(store_key, LocalSlot::Hit(Entry::from_raw_bytes(v.to_string().into_bytes(), merged.expires_in, version))),
                None => {
                    local.delete_entry(&store_key);
                }
            });
        }
        self.finish_event("decrement", &event);
        Ok(value)
    }

    /// Reads a counter written by `write_counter` / `increment` / `decrement`
    /// (`Rails.cache.read_counter(name)`).
    pub fn read_counter(&self, name: &(impl CacheKey + ?Sized)) -> Result<Option<i64>> {
        self.read_counter_with(name, &CacheOptions::default())
    }

    /// Reads a counter with options.
    pub fn read_counter_with(&self, name: &(impl CacheKey + ?Sized), options: &CacheOptions) -> Result<Option<i64>> {
        let Some(bytes) = self.read_raw_with(name, options)? else {
            return Ok(None);
        };
        let s = std::str::from_utf8(&bytes).unwrap_or("");
        Ok(Some(s.trim().parse::<i64>().unwrap_or(0)))
    }

    /// Writes a counter that can be modified by `increment` / `decrement`
    /// (`Rails.cache.write_counter(name, value)`).
    pub fn write_counter(&self, name: &(impl CacheKey + ?Sized), value: i64) -> Result<bool> {
        self.write_counter_with(name, value, &CacheOptions::default())
    }

    /// Writes a counter with options.
    pub fn write_counter_with(&self, name: &(impl CacheKey + ?Sized), value: i64, options: &CacheOptions) -> Result<bool> {
        self.write_raw_with(name, value.to_string().as_bytes(), options)
    }

    /// Removes expired entries (`Rails.cache.cleanup`).
    pub fn cleanup(&self) -> Result<()> {
        self.cleanup_with(&CacheOptions::default())
    }

    /// Removes expired entries with options.
    pub fn cleanup_with(&self, options: &CacheOptions) -> Result<()> {
        let merged = self.merged_options(options)?;
        if let Some(id) = self.inner.local_cache_id() {
            local_cache::with_store_mut(id, local_cache::LocalStore::clear);
        }
        let event = self.new_event("cleanup", None, vec![]);
        let res = self.inner.cleanup_entries(&merged);
        self.finish_event("cleanup", &event);
        res
    }

    /// Clears the entire cache (`Rails.cache.clear`).
    pub fn clear(&self) -> Result<()> {
        self.clear_with(&CacheOptions::default())
    }

    /// Clears the entire cache with options.
    pub fn clear_with(&self, options: &CacheOptions) -> Result<()> {
        let merged = self.merged_options(options)?;
        if let Some(id) = self.inner.local_cache_id() {
            local_cache::with_store_mut(id, local_cache::LocalStore::clear);
        }
        self.inner.clear_entries(&merged)
    }

    // -----------------------------------------------------------------------
    // Internals
    // -----------------------------------------------------------------------

    fn merged_options(&self, call: &CacheOptions) -> Result<MergedOptions> {
        let current_ns = self.namespace.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
        MergedOptions::resolve(self.inner.store_options(), current_ns.as_ref(), call)
    }

    fn normalize_logical_key(name: &(impl CacheKey + ?Sized), merged: &MergedOptions) -> Result<String> {
        expand_and_namespace_key(name, merged.namespace.as_deref())
    }

    fn prepare_multi_keys<K: CacheKey>(&self, names: &[K], merged: &MergedOptions) -> Result<Vec<MultiKeyRecord>> {
        let mut records = Vec::with_capacity(names.len());
        for name in names {
            let raw_name = name.cache_key();
            let logical_key = Self::normalize_logical_key(name, merged)?;
            let store_key = self.inner.normalize_key_for_store(logical_key.clone(), merged);
            let version = normalize_version(name, merged.version.as_deref());
            records.push(MultiKeyRecord { raw_name, logical_key, store_key, version });
        }
        Ok(records)
    }

    fn read_entry_with_local(&self, store_key: &str, merged: &MergedOptions) -> Result<(Option<Entry>, bool)> {
        if merged.delete {
            let entry = self.inner.read_entry(store_key, merged)?;
            if let Some(id) = self.inner.local_cache_id() {
                local_cache::with_store_mut(id, |local| {
                    local.delete_entry(store_key);
                });
            }
            return Ok((entry, false));
        }

        if let Some(id) = self.inner.local_cache_id()
            && let Some(cached) = local_cache::with_store(id, |local| local.read_entry(store_key).cloned())
            && let Some(slot) = cached
        {
            return match slot {
                LocalSlot::Hit(entry) => Ok((Some(entry), true)),
                LocalSlot::Miss => Ok((None, true)),
            };
        }

        let entry = self.inner.read_entry(store_key, merged)?;
        if let Some(id) = self.inner.local_cache_id() {
            local_cache::with_store_mut(id, |local| {
                let slot = match &entry {
                    Some(e) => LocalSlot::Hit(e.clone()),
                    None => LocalSlot::Miss,
                };
                local.write_entry(store_key.to_string(), slot);
            });
        }
        Ok((entry, false))
    }

    fn read_multi_entries_with_local(&self, records: &[MultiKeyRecord], merged: &MergedOptions) -> Result<HashMap<String, Entry>> {
        let mut results: HashMap<String, Entry> = HashMap::new();
        let mut missing_keys: Vec<String> = Vec::new();

        if let Some(id) = self.inner.local_cache_id()
            && local_cache::is_active(id)
        {
            let all_store_keys: Vec<String> = records.iter().map(|r| r.store_key.clone()).collect();
            let local_hits = local_cache::with_store(id, |local| local.read_multi_entries(&all_store_keys)).unwrap_or_default();

            for rec in records {
                match local_hits.get(&rec.store_key) {
                    Some(LocalSlot::Hit(entry)) => {
                        if entry.is_expired() || entry.mismatched(rec.version.as_deref()) {
                            local_cache::with_store_mut(id, |local| {
                                local.delete_entry(&rec.store_key);
                            });
                            missing_keys.push(rec.store_key.clone());
                        } else {
                            results.insert(rec.store_key.clone(), entry.clone());
                        }
                    }
                    // Misses recorded in local cache still forward to the real store in read_multi,
                    // matching `ActiveSupport::Cache::Strategy::LocalCache#read_multi_entries_from_local_cache`.
                    Some(LocalSlot::Miss) | None => {
                        missing_keys.push(rec.store_key.clone());
                    }
                }
            }
        } else {
            missing_keys = records.iter().map(|r| r.store_key.clone()).collect();
        }

        if !missing_keys.is_empty() {
            let fetched = self.inner.read_multi_entries(&missing_keys, merged)?;
            results.extend(fetched);
        }

        Ok(results)
    }

    fn write_entry_with_local(&self, store_key: &str, entry: Entry, merged: &MergedOptions) -> Result<bool> {
        let written = self.inner.write_entry(store_key, entry.clone(), merged)?;
        if let Some(id) = self.inner.local_cache_id() {
            local_cache::with_store_mut(id, |local| {
                if written {
                    local.write_entry(store_key.to_string(), LocalSlot::Hit(entry));
                } else {
                    local.delete_entry(store_key);
                }
            });
        }
        Ok(written)
    }

    fn delete_entry_with_local(&self, store_key: &str, merged: &MergedOptions) -> Result<bool> {
        if let Some(id) = self.inner.local_cache_id() {
            local_cache::with_store_mut(id, |local| {
                local.delete_entry(store_key);
            });
        }
        self.inner.delete_entry(store_key, merged)
    }

    /// Implements `Store#handle_expired_entry` for `race_condition_ttl` dog-pile prevention.
    fn handle_expired_entry(&self, entry: Option<Entry>, store_key: &str, merged: &MergedOptions) -> Result<Option<Entry>> {
        let Some(mut entry) = entry else {
            return Ok(None);
        };
        if !entry.is_expired() {
            return Ok(Some(entry));
        }

        let race_ttl = merged.race_condition_ttl.map_or(0.0, |d| d.as_secs_f64());
        let now = now_timestamp();
        if race_ttl > 0.0
            && let Some(exp) = entry.expires_at()
            && (now - exp) <= race_ttl
        {
            entry.set_expires_at(Some(now + race_ttl));
            let mut extended = merged.clone();
            extended.expires_in = Some(race_ttl * 2.0);
            extended.unless_exist = false;
            let _ = self.write_entry_with_local(store_key, entry, &extended);
        } else {
            let _ = self.delete_entry_with_local(store_key, merged);
        }
        Ok(None)
    }

    fn new_event(&self, operation: &str, key: Option<String>, keys: Vec<String>) -> CacheEvent {
        CacheEvent {
            name: format!("cache_{operation}.active_support"),
            store: self.inner.store_name().to_string(),
            key,
            keys,
            hit: None,
            hits: Vec::new(),
            super_operation: None,
        }
    }

    fn finish_event(&self, operation: &str, event: &CacheEvent) {
        if !self.is_silenced() && self.debug_logging.load(Ordering::Relaxed) {
            if let Some(key) = &event.key {
                crate::log(format!("Cache {operation}: {key}"));
            } else if !event.keys.is_empty() {
                crate::log(format!("Cache {operation}: {} key(s) specified", event.keys.len()));
            } else {
                crate::log(format!("Cache {operation}"));
            }
        }
        emit_event(event);
    }
}

struct MultiKeyRecord {
    raw_name: String,
    logical_key: String,
    store_key: String,
    version: Option<String>,
}

fn encode_value_to_entry<T: Serialize + ?Sized>(value: &T, expires_in: Option<f64>, version: Option<String>, raw: bool) -> Result<Entry> {
    if raw {
        let json_val = serde_json::to_value(value).map_err(|e| Error::Cache(CacheError::Serialization(e.to_string())))?;
        let bytes = match json_val {
            serde_json::Value::String(s) => s.into_bytes(),
            serde_json::Value::Number(n) => n.to_string().into_bytes(),
            other => serde_json::to_vec(&other).map_err(|e| Error::Cache(CacheError::Serialization(e.to_string())))?,
        };
        return Ok(Entry::from_raw_bytes(bytes, expires_in, version));
    }
    let bytes = serde_json::to_vec(value).map_err(|e| Error::Cache(CacheError::Serialization(e.to_string())))?;
    Ok(Entry::from_serialized(bytes, expires_in, version))
}

fn decode_entry_value<T: DeserializeOwned>(entry: &Entry) -> Result<T> {
    let bytes = entry.value_bytes()?;
    if let Ok(val) = serde_json::from_slice::<T>(&bytes) {
        return Ok(val);
    }
    // Raw UTF-8 entries (e.g. written with `raw: true`) can still be deserialized as `String`.
    if let Ok(s) = std::str::from_utf8(&bytes)
        && let Ok(val) = serde_json::from_value::<T>(serde_json::Value::String(s.to_string()))
    {
        return Ok(val);
    }
    Err(Error::Cache(CacheError::Deserialization("failed to deserialize cached value".into())))
}

fn is_json_null<T: Serialize>(value: &T) -> bool {
    serde_json::to_value(value).is_ok_and(|v| v.is_null())
}
