//! `ActiveSupport::Cache::Store`: low-level [`CacheStore`] backend trait and
//! ergonomic typed [`Store`] handle with instrumentation, `LocalCache`,
//! `race_condition_ttl`, versioning, compression, and multi-key operations.

use std::any::Any;
use std::cell::Cell;
use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

use regex::Regex;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::cache::CacheError;
use crate::cache::backend;
use crate::cache::entry::{Entry, now_timestamp};
use crate::cache::key::{CacheKey, expand_and_namespace_key, key_matcher, normalize_version, truncate_key};
use crate::cache::local_cache::{self, LocalSlot};
use crate::cache::options::{CacheOptions, MergedOptions, Namespace, StoreOptions, WriteOptions};
use crate::error::{Error, Result};

const LOCAL_STORE_NAME: &str = "ActiveSupport::Cache::Strategy::LocalCache::LocalStore";

/// Low-level cache storage backend SPI implemented by [`crate::cache::MemoryStore`],
/// [`crate::cache::FileStore`], [`crate::cache::NullStore`], and `nails-cache` stores.
pub trait CacheStore: Send + Sync {
    fn store_name(&self) -> &'static str;
    fn store_options(&self) -> &StoreOptions;

    fn local_cache_id(&self) -> Option<u64> {
        None
    }

    fn supports_cache_versioning(&self) -> bool {
        true
    }

    /// Store-specific key normalization run after expanding and namespacing.
    ///
    /// Defaults to truncating at `store_options().max_key_size`.
    fn normalize_key_for_store(&self, key: String, _options: &MergedOptions) -> String {
        truncate_key(key, self.store_options().max_key_size)
    }

    /// Whether `write_multi` populates an active [`local_cache`] with written
    /// entries rather than merely invalidating them (enabled on Solid Cache).
    fn populate_local_cache_on_write_multi(&self) -> bool {
        false
    }

    fn read_entry(&self, key: &str, options: &MergedOptions) -> Result<Option<Entry>>;
    fn write_entry(&self, key: &str, entry: Entry, options: &MergedOptions) -> Result<bool>;
    fn delete_entry(&self, key: &str, options: &MergedOptions) -> Result<bool>;

    fn read_multi_entries(&self, keys: &[String], options: &MergedOptions) -> Result<HashMap<String, Entry>> {
        let mut results = HashMap::with_capacity(keys.len());
        for key in keys {
            if let Some(entry) = self.read_entry(key, options)? {
                results.insert(key.clone(), entry);
            }
        }
        Ok(results)
    }

    fn write_multi_entries(&self, entries: Vec<(String, Entry)>, options: &MergedOptions) -> Result<bool> {
        let mut all_ok = true;
        for (key, entry) in entries {
            if !self.write_entry(&key, entry, options)? {
                all_ok = false;
            }
        }
        Ok(all_ok)
    }

    fn delete_multi_entries(&self, keys: &[String], options: &MergedOptions) -> Result<usize> {
        let mut deleted = 0;
        for key in keys {
            if self.delete_entry(key, options)? {
                deleted += 1;
            }
        }
        Ok(deleted)
    }

    fn increment_entry(&self, _key: &str, _amount: i64, _version: Option<&str>, _options: &MergedOptions) -> Result<Option<i64>> {
        Err(Error::Cache(CacheError::NotSupported(format!("{} does not support increment", self.store_name()))))
    }

    fn decrement_entry(&self, _key: &str, _amount: i64, _version: Option<&str>, _options: &MergedOptions) -> Result<Option<i64>> {
        Err(Error::Cache(CacheError::NotSupported(format!("{} does not support decrement", self.store_name()))))
    }

    fn delete_matched_entries(&self, _matcher: &Regex, _options: &MergedOptions) -> Result<()> {
        Err(Error::Cache(CacheError::NotSupported(format!("{} does not support delete_matched", self.store_name()))))
    }

    fn delete_matched_glob_entries(&self, _pattern: &str, _options: &MergedOptions) -> Result<()> {
        Err(Error::Cache(CacheError::NotSupported(format!("{} does not support glob delete_matched", self.store_name()))))
    }

    fn cleanup_entries(&self, _options: &MergedOptions) -> Result<()> {
        Err(Error::Cache(CacheError::NotSupported(format!("{} does not support cleanup", self.store_name()))))
    }

    fn clear_entries(&self, _options: &MergedOptions) -> Result<()> {
        Err(Error::Cache(CacheError::NotSupported(format!("{} does not support clear", self.store_name()))))
    }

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

thread_local! {
    static LOCAL_MUTE_DEPTH: Cell<usize> = const { Cell::new(0) };
}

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

    pub fn downcast_ref<S: CacheStore + 'static>(&self) -> Option<&S> {
        self.inner.as_any().downcast_ref::<S>()
    }

    pub fn namespace(&self) -> Option<String> {
        self.namespace.read().unwrap_or_else(std::sync::PoisonError::into_inner).as_ref().and_then(Namespace::resolve)
    }

    pub fn set_namespace(&self, namespace: Option<impl Into<Namespace>>) {
        *self.namespace.write().unwrap_or_else(std::sync::PoisonError::into_inner) = namespace.map(Into::into);
    }

    pub fn silence(&self) -> &Self {
        self.silenced.store(true, Ordering::Relaxed);
        self
    }

    pub fn is_silenced(&self) -> bool {
        self.silenced.load(Ordering::Relaxed) || LOCAL_MUTE_DEPTH.get() > 0
    }

    pub fn set_debug_logging(&self, enabled: bool) -> &Self {
        self.debug_logging.store(enabled, Ordering::Relaxed);
        self
    }

    pub fn mute<R>(&self, block: impl FnOnce() -> R) -> R {
        LOCAL_MUTE_DEPTH.set(LOCAL_MUTE_DEPTH.get() + 1);
        struct Guard;
        impl Drop for Guard {
            fn drop(&mut self) {
                LOCAL_MUTE_DEPTH.set(LOCAL_MUTE_DEPTH.get().saturating_sub(1));
            }
        }
        let _guard = Guard;
        block()
    }

    // -----------------------------------------------------------------------
    // LocalCache strategy (`Strategy::LocalCache`)
    // -----------------------------------------------------------------------

    pub fn with_local_cache<R>(&self, block: impl FnOnce() -> R) -> R {
        match self.inner.local_cache_id() {
            Some(id) => local_cache::with_local_cache(id, block),
            None => block(),
        }
    }

    pub fn new_local_cache(&self) {
        if let Some(id) = self.inner.local_cache_id() {
            local_cache::new_local_cache(id);
        }
    }

    pub fn unset_local_cache(&self) {
        if let Some(id) = self.inner.local_cache_id() {
            local_cache::unset_local_cache(id);
        }
    }

    pub fn has_local_cache(&self) -> bool {
        self.inner.local_cache_id().is_some_and(local_cache::is_active)
    }

    pub fn shutdown(&self) {
        self.inner.shutdown();
    }

    pub fn serialize_entry(&self, entry: &Entry, options: &MergedOptions) -> Result<Vec<u8>> {
        backend::serialize_entry(self.inner.store_options(), entry, options)
    }

    pub fn deserialize_entry(&self, payload: &[u8]) -> Option<Entry> {
        backend::deserialize_entry(self.inner.store_options(), payload, false)
    }

    // -----------------------------------------------------------------------
    // Core read / write / fetch / delete / exist API
    // -----------------------------------------------------------------------

    pub fn read<T: DeserializeOwned>(&self, name: &(impl CacheKey + ?Sized)) -> Result<Option<T>> {
        self.read_with(name, &CacheOptions::default())
    }

    pub fn read_with<T: DeserializeOwned>(&self, name: &(impl CacheKey + ?Sized), options: &CacheOptions) -> Result<Option<T>> {
        self.read_decoded(name, options, decode_entry_value::<T>)
    }

    pub fn read_raw(&self, name: &(impl CacheKey + ?Sized)) -> Result<Option<Vec<u8>>> {
        self.read_raw_with(name, &CacheOptions::new().raw(true))
    }

    pub fn read_raw_with(&self, name: &(impl CacheKey + ?Sized), options: &CacheOptions) -> Result<Option<Vec<u8>>> {
        let mut opts = options.clone();
        opts.raw = Some(true);
        self.read_decoded(name, &opts, |entry| Ok(entry.raw_bytes().to_vec()))
    }

    pub fn write<T: Serialize + ?Sized>(&self, name: &(impl CacheKey + ?Sized), value: &T) -> Result<bool> {
        self.write_with(name, value, &CacheOptions::default())
    }

    pub fn write_with<T: Serialize + ?Sized>(&self, name: &(impl CacheKey + ?Sized), value: &T, options: &CacheOptions) -> Result<bool> {
        let merged = self.merged_options(options)?;
        let (logical_key, store_key, version) = self.resolve_key(name, &merged)?;
        let entry = encode_value_to_entry(value, merged.expires_in, version, merged.raw)?;
        self.write_prepared(&logical_key, &store_key, entry, &merged)
    }

    pub fn write_raw(&self, name: &(impl CacheKey + ?Sized), value: &[u8]) -> Result<bool> {
        self.write_raw_with(name, value, &CacheOptions::new().raw(true))
    }

    pub fn write_raw_with(&self, name: &(impl CacheKey + ?Sized), value: &[u8], options: &CacheOptions) -> Result<bool> {
        let mut opts = options.clone();
        opts.raw = Some(true);
        let merged = self.merged_options(&opts)?;
        let (logical_key, store_key, version) = self.resolve_key(name, &merged)?;
        let entry = Entry::from_raw_bytes(value.to_vec(), merged.expires_in, version);
        self.write_prepared(&logical_key, &store_key, entry, &merged)
    }

    pub fn fetch<T, F>(&self, name: &(impl CacheKey + ?Sized), generate: F) -> Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce() -> Result<T>,
    {
        self.fetch_with(name, &CacheOptions::default(), |_key, _opts| generate())
    }

    pub fn fetch_with<T, F>(&self, name: &(impl CacheKey + ?Sized), options: &CacheOptions, generate: F) -> Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce(&str, &mut WriteOptions) -> Result<T>,
    {
        let merged = self.merged_options(options)?;
        let (logical_key, store_key, version) = self.resolve_key(name, &merged)?;

        let mut hit_value: Option<T> = None;
        if !merged.force {
            let mut event = self.new_event("read", Some(logical_key.clone()), vec![]);
            event.super_operation = Some("fetch");
            let (cached_entry, from_local) = self.read_entry_with_local(&store_key, &merged)?;
            if from_local {
                event.store = LOCAL_STORE_NAME.into();
            }
            if let Some(entry) = self.handle_expired_entry(cached_entry, &store_key, &merged)?
                && !entry.mismatched(version.as_deref())
                && let Ok(val) = decode_entry_value::<T>(&entry)
            {
                hit_value = Some(val);
            }
            event.hit = Some(hit_value.is_some());
            self.finish_event("read", &event);
        }

        if let Some(value) = hit_value {
            self.finish_event("fetch_hit", &self.new_event("fetch_hit", Some(logical_key), vec![]));
            return Ok(value);
        }

        let mut write_opts = WriteOptions::from_call(options);
        let gen_event = self.new_event("generate", Some(logical_key.clone()), vec![]);
        let generated = generate(&logical_key, &mut write_opts)?;
        self.finish_event("generate", &gen_event);

        if !(merged.skip_nil && is_json_null(&generated)) {
            let mut final_call = options.clone();
            write_opts.apply_to(&mut final_call);
            self.write_with(name, &generated, &final_call)?;
        }
        Ok(generated)
    }

    pub fn fetch_or_read<T: DeserializeOwned>(&self, name: &(impl CacheKey + ?Sized), options: &CacheOptions) -> Result<Option<T>> {
        if options.force {
            return Err(Error::Cache(CacheError::InvalidArgument("Missing block: Calling `Cache#fetch` with `force: true` requires a block.".into())));
        }
        self.read_with(name, options)
    }

    // -----------------------------------------------------------------------
    // Multi-key operations
    // -----------------------------------------------------------------------

    pub fn read_multi<T: DeserializeOwned, K: CacheKey>(&self, names: &[K]) -> Result<HashMap<String, T>> {
        self.read_multi_with(names, &CacheOptions::default())
    }

    pub fn read_multi_with<T: DeserializeOwned, K: CacheKey>(&self, names: &[K], options: &CacheOptions) -> Result<HashMap<String, T>> {
        if names.is_empty() {
            return Ok(HashMap::new());
        }
        let merged = self.merged_options(options)?;
        let records = self.prepare_multi_keys(names, &merged)?;
        let mut event = self.new_event("read_multi", None, records.iter().map(|r| r.logical_key.clone()).collect());
        let (results, hits) = self.read_multi_decoded::<T>(&records, &merged)?;
        event.hits = hits;
        self.finish_event("read_multi", &event);
        Ok(results)
    }

    pub fn write_multi<K: CacheKey, T: Serialize>(&self, items: &[(K, T)]) -> Result<bool> {
        self.write_multi_with(items, &CacheOptions::default())
    }

    pub fn write_multi_with<K: CacheKey, T: Serialize>(&self, items: &[(K, T)], options: &CacheOptions) -> Result<bool> {
        if items.is_empty() {
            return Ok(true);
        }
        let merged = self.merged_options(options)?;
        let mut logical_keys = Vec::with_capacity(items.len());
        let mut entries = Vec::with_capacity(items.len());
        for (name, value) in items {
            let (logical_key, store_key, version) = self.resolve_key(name, &merged)?;
            entries.push((store_key, encode_value_to_entry(value, merged.expires_in, version, merged.raw)?));
            logical_keys.push(logical_key);
        }
        self.write_multi_with_local(entries, logical_keys, &merged)
    }

    pub fn fetch_multi<T, K, F>(&self, names: &[K], generate: F) -> Result<HashMap<String, T>>
    where
        T: Serialize + DeserializeOwned,
        K: CacheKey,
        F: FnMut(&K) -> Result<T>,
    {
        self.fetch_multi_with(names, &CacheOptions::default(), generate)
    }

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
        let records = self.prepare_multi_keys(names, &merged)?;
        let mut event = self.new_event("read_multi", None, records.iter().map(|r| r.logical_key.clone()).collect());
        event.super_operation = Some("fetch_multi");

        let mut reads = if merged.force {
            HashMap::new()
        } else {
            let (found, hits) = self.read_multi_decoded::<T>(&records, &merged)?;
            event.hits = hits;
            found
        };

        let mut results = HashMap::with_capacity(names.len());
        let mut writes = Vec::new();
        let mut write_keys = Vec::new();
        for (name, rec) in names.iter().zip(&records) {
            if results.contains_key(&rec.raw_name) {
                continue;
            }
            if let Some(hit) = reads.remove(&rec.raw_name) {
                results.insert(rec.raw_name.clone(), hit);
            } else {
                let value = generate(name)?;
                if !(merged.skip_nil && is_json_null(&value)) {
                    writes.push((rec.store_key.clone(), encode_value_to_entry(&value, merged.expires_in, rec.version.clone(), merged.raw)?));
                    write_keys.push(rec.logical_key.clone());
                }
                results.insert(rec.raw_name.clone(), value);
            }
        }
        self.finish_event("read_multi", &event);

        if !writes.is_empty() {
            self.write_multi_with_local(writes, write_keys, &merged)?;
        }
        Ok(results)
    }

    // -----------------------------------------------------------------------
    // Delete / exist / pattern match / counters / maintenance
    // -----------------------------------------------------------------------

    pub fn delete(&self, name: &(impl CacheKey + ?Sized)) -> Result<bool> {
        self.delete_with(name, &CacheOptions::default())
    }

    pub fn delete_with(&self, name: &(impl CacheKey + ?Sized), options: &CacheOptions) -> Result<bool> {
        let merged = self.merged_options(options)?;
        let (logical_key, store_key, _) = self.resolve_key(name, &merged)?;
        let event = self.new_event("delete", Some(logical_key), vec![]);
        let deleted = self.delete_entry_with_local(&store_key, &merged)?;
        self.finish_event("delete", &event);
        Ok(deleted)
    }

    pub fn delete_multi<K: CacheKey>(&self, names: &[K]) -> Result<usize> {
        self.delete_multi_with(names, &CacheOptions::default())
    }

    pub fn delete_multi_with<K: CacheKey>(&self, names: &[K], options: &CacheOptions) -> Result<usize> {
        if names.is_empty() {
            return Ok(0);
        }
        let merged = self.merged_options(options)?;
        let records = self.prepare_multi_keys(names, &merged)?;
        let logical_keys = records.iter().map(|r| r.logical_key.clone()).collect();
        let store_keys: Vec<String> = records.into_iter().map(|r| r.store_key).collect();

        let event = self.new_event("delete_multi", None, logical_keys);
        self.with_local_mut(|local| {
            for k in &store_keys {
                local.delete_entry(k);
            }
        });
        let count = self.inner.delete_multi_entries(&store_keys, &merged)?;
        self.finish_event("delete_multi", &event);
        Ok(count)
    }

    pub fn exist(&self, name: &(impl CacheKey + ?Sized)) -> Result<bool> {
        self.exist_with(name, &CacheOptions::default())
    }

    pub fn exist_with(&self, name: &(impl CacheKey + ?Sized), options: &CacheOptions) -> Result<bool> {
        let merged = self.merged_options(options)?;
        let (logical_key, store_key, version) = self.resolve_key(name, &merged)?;
        let event = self.new_event("exist?", Some(logical_key), vec![]);
        let (entry_opt, _) = self.read_entry_with_local(&store_key, &merged)?;
        let exists = entry_opt.is_some_and(|entry| !entry.is_expired() && !entry.mismatched(version.as_deref()));
        self.finish_event("exist?", &event);
        Ok(exists)
    }

    pub fn delete_matched(&self, matcher: &Regex) -> Result<()> {
        self.delete_matched_with(matcher, &CacheOptions::default())
    }

    pub fn delete_matched_with(&self, matcher: &Regex, options: &CacheOptions) -> Result<()> {
        let merged = self.merged_options(options)?;
        let scoped = key_matcher(matcher, merged.namespace.as_deref())?;
        let event = self.new_event("delete_matched", Some(scoped.as_str().to_string()), vec![]);
        self.clear_local_cache();
        let res = self.inner.delete_matched_entries(&scoped, &merged);
        self.finish_event("delete_matched", &event);
        res
    }

    pub fn delete_matched_glob(&self, pattern: &str) -> Result<()> {
        self.delete_matched_glob_with(pattern, &CacheOptions::default())
    }

    pub fn delete_matched_glob_with(&self, pattern: &str, options: &CacheOptions) -> Result<()> {
        let merged = self.merged_options(options)?;
        let namespaced = match merged.namespace.as_deref() {
            Some(ns) if !ns.is_empty() => format!("{ns}:{pattern}"),
            _ => pattern.to_string(),
        };
        let event = self.new_event("delete_matched", Some(namespaced.clone()), vec![]);
        self.clear_local_cache();
        let res = self.inner.delete_matched_glob_entries(&namespaced, &merged);
        self.finish_event("delete_matched", &event);
        res
    }

    pub fn increment(&self, name: &(impl CacheKey + ?Sized), amount: i64) -> Result<Option<i64>> {
        self.increment_with(name, amount, &CacheOptions::default())
    }

    pub fn increment_with(&self, name: &(impl CacheKey + ?Sized), amount: i64, options: &CacheOptions) -> Result<Option<i64>> {
        self.mutate_counter(true, name, amount, options)
    }

    pub fn decrement(&self, name: &(impl CacheKey + ?Sized), amount: i64) -> Result<Option<i64>> {
        self.decrement_with(name, amount, &CacheOptions::default())
    }

    pub fn decrement_with(&self, name: &(impl CacheKey + ?Sized), amount: i64, options: &CacheOptions) -> Result<Option<i64>> {
        self.mutate_counter(false, name, amount, options)
    }

    pub fn read_counter(&self, name: &(impl CacheKey + ?Sized)) -> Result<Option<i64>> {
        self.read_counter_with(name, &CacheOptions::default())
    }

    pub fn read_counter_with(&self, name: &(impl CacheKey + ?Sized), options: &CacheOptions) -> Result<Option<i64>> {
        let Some(bytes) = self.read_raw_with(name, options)? else {
            return Ok(None);
        };
        Ok(Some(std::str::from_utf8(&bytes).unwrap_or("").trim().parse::<i64>().unwrap_or(0)))
    }

    pub fn write_counter(&self, name: &(impl CacheKey + ?Sized), value: i64) -> Result<bool> {
        self.write_counter_with(name, value, &CacheOptions::default())
    }

    pub fn write_counter_with(&self, name: &(impl CacheKey + ?Sized), value: i64, options: &CacheOptions) -> Result<bool> {
        self.write_raw_with(name, value.to_string().as_bytes(), options)
    }

    pub fn cleanup(&self) -> Result<()> {
        self.cleanup_with(&CacheOptions::default())
    }

    pub fn cleanup_with(&self, options: &CacheOptions) -> Result<()> {
        let merged = self.merged_options(options)?;
        self.clear_local_cache();
        let event = self.new_event("cleanup", None, vec![]);
        let res = self.inner.cleanup_entries(&merged);
        self.finish_event("cleanup", &event);
        res
    }

    pub fn clear(&self) -> Result<()> {
        self.clear_with(&CacheOptions::default())
    }

    pub fn clear_with(&self, options: &CacheOptions) -> Result<()> {
        let merged = self.merged_options(options)?;
        self.clear_local_cache();
        self.inner.clear_entries(&merged)
    }

    // -----------------------------------------------------------------------
    // Internals
    // -----------------------------------------------------------------------

    fn merged_options(&self, call: &CacheOptions) -> Result<MergedOptions> {
        let current_ns = self.namespace.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
        MergedOptions::resolve(self.inner.store_options(), current_ns.as_ref(), call)
    }

    fn resolve_key(&self, name: &(impl CacheKey + ?Sized), merged: &MergedOptions) -> Result<(String, String, Option<String>)> {
        let logical_key = expand_and_namespace_key(name, merged.namespace.as_deref())?;
        let store_key = self.inner.normalize_key_for_store(logical_key.clone(), merged);
        let version = normalize_version(name, merged.version.as_deref());
        Ok((logical_key, store_key, version))
    }

    fn prepare_multi_keys<K: CacheKey>(&self, names: &[K], merged: &MergedOptions) -> Result<Vec<MultiKeyRecord>> {
        names
            .iter()
            .map(|name| {
                let (logical_key, store_key, version) = self.resolve_key(name, merged)?;
                Ok(MultiKeyRecord { raw_name: name.cache_key(), logical_key, store_key, version })
            })
            .collect()
    }

    fn read_decoded<T>(&self, name: &(impl CacheKey + ?Sized), options: &CacheOptions, decode: impl FnOnce(&Entry) -> Result<T>) -> Result<Option<T>> {
        let merged = self.merged_options(options)?;
        let (logical_key, store_key, version) = self.resolve_key(name, &merged)?;

        let mut event = self.new_event("read", Some(logical_key), vec![]);
        let (entry_opt, from_local) = self.read_entry_with_local(&store_key, &merged)?;
        if from_local {
            event.store = LOCAL_STORE_NAME.into();
        }

        let result = match entry_opt {
            Some(entry) if entry.is_expired() => {
                let _ = self.delete_entry_with_local(&store_key, &merged);
                None
            }
            Some(entry) if !entry.mismatched(version.as_deref()) => decode(&entry).ok(),
            _ => None,
        };
        event.hit = Some(result.is_some());
        self.finish_event("read", &event);
        Ok(result)
    }

    fn write_prepared(&self, logical_key: &str, store_key: &str, entry: Entry, merged: &MergedOptions) -> Result<bool> {
        let event = self.new_event("write", Some(logical_key.to_string()), vec![]);
        let written = self.write_entry_with_local(store_key, entry, merged)?;
        self.finish_event("write", &event);
        Ok(written)
    }

    fn read_multi_decoded<T: DeserializeOwned>(&self, records: &[MultiKeyRecord], merged: &MergedOptions) -> Result<(HashMap<String, T>, Vec<String>)> {
        let entries = self.read_multi_entries_with_local(records, merged)?;
        let mut results = HashMap::with_capacity(entries.len());
        let mut hits = Vec::with_capacity(entries.len());
        for rec in records {
            if results.contains_key(&rec.raw_name) {
                continue;
            }
            if let Some(entry) = entries.get(&rec.store_key) {
                if entry.is_expired() {
                    let _ = self.delete_entry_with_local(&rec.store_key, merged);
                } else if !entry.mismatched(rec.version.as_deref())
                    && let Ok(val) = decode_entry_value::<T>(entry)
                {
                    results.insert(rec.raw_name.clone(), val);
                    hits.push(rec.logical_key.clone());
                }
            }
        }
        Ok((results, hits))
    }

    fn write_multi_with_local(&self, entries: Vec<(String, Entry)>, logical_keys: Vec<String>, merged: &MergedOptions) -> Result<bool> {
        let event = self.new_event("write_multi", None, logical_keys);
        let local_copy = (self.inner.populate_local_cache_on_write_multi() && self.has_local_cache()).then(|| entries.clone());
        self.with_local_mut(|local| {
            for (k, _) in &entries {
                local.delete_entry(k);
            }
        });
        let ok = self.inner.write_multi_entries(entries, merged)?;
        if ok && let Some(written) = local_copy {
            self.with_local_mut(|local| {
                for (k, entry) in written {
                    local.write_entry(k, LocalSlot::Hit(entry));
                }
            });
        }
        self.finish_event("write_multi", &event);
        Ok(ok)
    }

    fn mutate_counter(&self, increment: bool, name: &(impl CacheKey + ?Sized), amount: i64, options: &CacheOptions) -> Result<Option<i64>> {
        let op = if increment { "increment" } else { "decrement" };
        let merged = self.merged_options(options)?;
        let (logical_key, store_key, version) = self.resolve_key(name, &merged)?;
        let event = self.new_event(op, Some(logical_key), vec![]);
        let value = if increment {
            self.inner.increment_entry(&store_key, amount, version.as_deref(), &merged)?
        } else {
            self.inner.decrement_entry(&store_key, amount, version.as_deref(), &merged)?
        };
        // Invalidate rather than synthesizing a local entry because backend counters
        // preserve their existing expiration, which is not known here.
        self.with_local_mut(|local| {
            local.delete_entry(&store_key);
        });
        self.finish_event(op, &event);
        Ok(value)
    }

    fn with_local_mut(&self, f: impl FnOnce(&mut local_cache::LocalStore)) {
        if let Some(id) = self.inner.local_cache_id() {
            local_cache::with_store_mut(id, f);
        }
    }

    fn clear_local_cache(&self) {
        self.with_local_mut(local_cache::LocalStore::clear);
    }

    fn read_entry_with_local(&self, store_key: &str, merged: &MergedOptions) -> Result<(Option<Entry>, bool)> {
        if merged.delete {
            let entry = self.inner.read_entry(store_key, merged)?;
            self.with_local_mut(|local| {
                local.delete_entry(store_key);
            });
            return Ok((entry, false));
        }
        if let Some(id) = self.inner.local_cache_id()
            && let Some(slot) = local_cache::with_store(id, |local| local.read_entry(store_key).cloned()).flatten()
        {
            match slot {
                LocalSlot::Hit(entry) if !entry.is_expired() => return Ok((Some(entry), true)),
                // Drop expired local copies so a fresher write from another request is read instead of deleted.
                LocalSlot::Hit(_) => {
                    self.with_local_mut(|local| {
                        local.delete_entry(store_key);
                    });
                }
                LocalSlot::Miss => return Ok((None, true)),
            }
        }

        let entry = self.inner.read_entry(store_key, merged)?;
        if entry.as_ref().is_none_or(|e| !e.is_expired()) {
            self.with_local_mut(|local| {
                let slot = entry.as_ref().map_or(LocalSlot::Miss, |e| LocalSlot::Hit(e.clone()));
                local.write_entry(store_key.to_string(), slot);
            });
        }
        Ok((entry, false))
    }

    fn read_multi_entries_with_local(&self, records: &[MultiKeyRecord], merged: &MergedOptions) -> Result<HashMap<String, Entry>> {
        let mut results = HashMap::new();
        let mut missing_keys = Vec::new();

        if let Some(id) = self.inner.local_cache_id()
            && local_cache::is_active(id)
        {
            let all_keys: Vec<String> = records.iter().map(|r| r.store_key.clone()).collect();
            let local_hits = local_cache::with_store(id, |local| local.read_multi_entries(&all_keys)).unwrap_or_default();
            for rec in records {
                match local_hits.get(&rec.store_key) {
                    Some(LocalSlot::Hit(entry)) if !entry.is_expired() && !entry.mismatched(rec.version.as_deref()) => {
                        results.insert(rec.store_key.clone(), entry.clone());
                    }
                    Some(LocalSlot::Hit(_)) => {
                        self.with_local_mut(|local| {
                            local.delete_entry(&rec.store_key);
                        });
                        missing_keys.push(rec.store_key.clone());
                    }
                    // Recorded misses still forward to the real store in read_multi (matching Rails).
                    Some(LocalSlot::Miss) | None => missing_keys.push(rec.store_key.clone()),
                }
            }
        } else {
            missing_keys = records.iter().map(|r| r.store_key.clone()).collect();
        }

        if !missing_keys.is_empty() {
            results.extend(self.inner.read_multi_entries(&missing_keys, merged)?);
        }
        Ok(results)
    }

    fn write_entry_with_local(&self, store_key: &str, entry: Entry, merged: &MergedOptions) -> Result<bool> {
        let written = self.inner.write_entry(store_key, entry.clone(), merged)?;
        self.with_local_mut(|local| {
            if written {
                local.write_entry(store_key.to_string(), LocalSlot::Hit(entry));
            } else {
                local.delete_entry(store_key);
            }
        });
        Ok(written)
    }

    fn delete_entry_with_local(&self, store_key: &str, merged: &MergedOptions) -> Result<bool> {
        self.with_local_mut(|local| {
            local.delete_entry(store_key);
        });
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
    let bytes = entry.raw_bytes();
    if let Ok(val) = serde_json::from_slice::<T>(bytes) {
        return Ok(val);
    }
    if let Ok(s) = std::str::from_utf8(bytes)
        && let Ok(val) = serde_json::from_value::<T>(serde_json::Value::String(s.to_string()))
    {
        return Ok(val);
    }
    Err(Error::Cache(CacheError::Deserialization("failed to deserialize cached value".into())))
}

fn is_json_null<T: Serialize>(value: &T) -> bool {
    serde_json::to_value(value).is_ok_and(|v| v.is_null())
}
