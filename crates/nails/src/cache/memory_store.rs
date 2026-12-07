//! In-memory LRU cache store (`ActiveSupport::Cache::MemoryStore`).
//!
//! Bounded by `:size` (default 32 MiB). When the cache exceeds `max_size`,
//! `prune` first removes expired entries and then evicts least-recently-used
//! entries down to 75% of `max_size` (bounded by `max_prune_time`, default 2s).
//! Compression is disabled by default (`compress: false`), matching Rails.

use std::any::Any;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use hashlink::LinkedHashMap;
use regex::Regex;

use crate::cache::entry::Entry;
use crate::cache::local_cache::next_local_cache_id;
use crate::cache::options::{MergedOptions, StoreOptions};
use crate::cache::store::{CacheStore, Store};
use crate::error::Result;

/// Default maximum memory size (`32.megabytes`).
pub const DEFAULT_MEMORY_STORE_SIZE: usize = 32 * 1024 * 1024;
/// Default maximum prune duration (`2.seconds`).
pub const DEFAULT_MAX_PRUNE_TIME: Duration = Duration::from_secs(2);
/// Estimated per-entry memory overhead in bytes (`MemoryStore::PER_ENTRY_OVERHEAD`).
pub const PER_ENTRY_OVERHEAD: usize = 240;

struct MemoryData {
    entries: LinkedHashMap<String, Vec<u8>>,
    cache_size: usize,
}

/// Thread-safe, LRU-evicting in-memory cache (`ActiveSupport::Cache::MemoryStore`).
pub struct MemoryStore {
    options: StoreOptions,
    max_size: usize,
    max_prune_time: Duration,
    data: Mutex<MemoryData>,
    pruning: AtomicBool,
    local_cache_id: u64,
}

impl MemoryStore {
    /// Creates a `MemoryStore` with Rails defaults (`size = 32 MiB`, `compress = false`).
    pub fn new() -> Self {
        let opts = StoreOptions::default().compress(false);
        Self::with_options(opts, DEFAULT_MEMORY_STORE_SIZE, DEFAULT_MAX_PRUNE_TIME)
    }

    /// Creates a `MemoryStore` with custom [`StoreOptions`], max byte `size`, and `max_prune_time`.
    pub fn with_options(options: StoreOptions, max_size: usize, max_prune_time: Duration) -> Self {
        Self {
            options,
            max_size,
            max_prune_time,
            data: Mutex::new(MemoryData { entries: LinkedHashMap::new(), cache_size: 0 }),
            pruning: AtomicBool::new(false),
            local_cache_id: next_local_cache_id(),
        }
    }

    /// Wraps this `MemoryStore` in a [`Store`] handle.
    pub fn into_store(self) -> Store {
        Store::new(Arc::new(self))
    }

    /// Returns the number of entries currently stored.
    pub fn len(&self) -> usize {
        self.data.lock().unwrap_or_else(std::sync::PoisonError::into_inner).entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the tracked approximate memory size in bytes.
    pub fn cache_size(&self) -> usize {
        self.data.lock().unwrap_or_else(std::sync::PoisonError::into_inner).cache_size
    }

    /// Returns `true` if the store is currently pruning (`MemoryStore#pruning?`).
    pub fn is_pruning(&self) -> bool {
        self.pruning.load(Ordering::Relaxed)
    }

    /// Removes expired entries, then evicts LRU entries until `cache_size <= target_size`
    /// or `max_time` elapses (`MemoryStore#prune`).
    pub fn prune(&self, target_size: usize, max_time: Option<Duration>) {
        if self.pruning.swap(true, Ordering::AcqRel) {
            return;
        }
        struct ResetPruning<'a>(&'a AtomicBool);
        impl Drop for ResetPruning<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _guard = ResetPruning(&self.pruning);

        let start = Instant::now();
        let _ = self.cleanup_inner();

        let mut data = self.data.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        while data.cache_size > target_size {
            if let Some(limit) = max_time
                && start.elapsed() > limit
            {
                break;
            }
            let Some((key, payload)) = data.entries.pop_front() else {
                break;
            };
            data.cache_size = data.cache_size.saturating_sub(cached_size(&key, &payload));
        }
    }

    fn cleanup_inner(&self) -> Result<()> {
        let mut data = self.data.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let expired_keys: Vec<String> = data
            .entries
            .iter()
            .filter_map(|(k, payload)| {
                let entry = self.deserialize(payload)?;
                entry.is_expired().then(|| k.clone())
            })
            .collect();
        for key in expired_keys {
            if let Some(payload) = data.entries.remove(&key) {
                data.cache_size = data.cache_size.saturating_sub(cached_size(&key, &payload));
            }
        }
        Ok(())
    }

    fn serialize(&self, entry: &Entry, options: &MergedOptions) -> Result<Vec<u8>> {
        let coder = &self.options.coder;
        if coder.supports_compression() && options.compress { coder.dump_compressed(entry, options.compress_threshold) } else { coder.dump(entry) }
    }

    fn deserialize(&self, payload: &[u8]) -> Option<Entry> {
        self.options.coder.load(payload).ok().flatten()
    }

    fn modify_value(&self, key: &str, amount: i64, version: Option<&str>, options: &MergedOptions) -> Result<Option<i64>> {
        let mut data = self.data.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let existing = data.entries.remove(key).and_then(|payload| {
            let entry = self.deserialize(&payload);
            data.entries.insert(key.to_string(), payload);
            entry
        });

        let (num, new_entry) = match existing {
            Some(entry) if !entry.is_expired() && !entry.mismatched(version) => {
                let updated = entry.value_as_i64()?.saturating_add(amount);
                let next = Entry::new(
                    crate::cache::entry::EntryPayload::Binary(updated.to_string().into_bytes()),
                    None,
                    entry.expires_at(),
                    entry.version().map(str::to_string),
                );
                (updated, next)
            }
            _ => {
                let next = Entry::from_raw_bytes(amount.to_string().into_bytes(), options.expires_in, version.map(str::to_string));
                (amount, next)
            }
        };

        let payload = self.serialize(&new_entry, options)?;
        let should_prune = insert_locked(&mut data, key, payload, self.max_size);
        drop(data);
        if should_prune {
            self.prune(self.max_size * 3 / 4, Some(self.max_prune_time));
        }
        Ok(Some(num))
    }
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

fn cached_size(key: &str, payload: &[u8]) -> usize {
    key.len() + payload.len() + PER_ENTRY_OVERHEAD
}

fn insert_locked(data: &mut MemoryData, key: &str, payload: Vec<u8>, max_size: usize) -> bool {
    let new_len = payload.len();
    if let Some(old) = data.entries.remove(key) {
        data.cache_size = data.cache_size.saturating_sub(old.len()).saturating_add(new_len);
    } else {
        data.cache_size = data.cache_size.saturating_add(cached_size(key, &payload));
    }
    data.entries.insert(key.to_string(), payload);
    data.cache_size > max_size
}

impl CacheStore for MemoryStore {
    fn store_name(&self) -> &'static str {
        "ActiveSupport::Cache::MemoryStore"
    }

    fn store_options(&self) -> &StoreOptions {
        &self.options
    }

    fn local_cache_id(&self) -> Option<u64> {
        Some(self.local_cache_id)
    }

    fn read_entry(&self, key: &str, _options: &MergedOptions) -> Result<Option<Entry>> {
        let mut data = self.data.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(payload) = data.entries.remove(key) else {
            return Ok(None);
        };
        let entry = self.deserialize(&payload);
        // Move to MRU tail, matching Ruby Hash delete + re-insert.
        data.entries.insert(key.to_string(), payload);
        Ok(entry)
    }

    fn write_entry(&self, key: &str, entry: Entry, options: &MergedOptions) -> Result<bool> {
        let payload = self.serialize(&entry, options)?;
        let mut data = self.data.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if options.unless_exist
            && let Some(existing_payload) = data.entries.get(key)
            && let Some(existing) = self.deserialize(existing_payload)
            && !existing.is_expired()
        {
            return Ok(false);
        }
        let should_prune = insert_locked(&mut data, key, payload, self.max_size);
        drop(data);
        if should_prune {
            self.prune(self.max_size * 3 / 4, Some(self.max_prune_time));
        }
        Ok(true)
    }

    fn delete_entry(&self, key: &str, _options: &MergedOptions) -> Result<bool> {
        let mut data = self.data.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(payload) = data.entries.remove(key) {
            data.cache_size = data.cache_size.saturating_sub(cached_size(key, &payload));
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn increment_entry(&self, key: &str, amount: i64, version: Option<&str>, options: &MergedOptions) -> Result<Option<i64>> {
        self.modify_value(key, amount, version, options)
    }

    fn decrement_entry(&self, key: &str, amount: i64, version: Option<&str>, options: &MergedOptions) -> Result<Option<i64>> {
        self.modify_value(key, -amount, version, options)
    }

    fn delete_matched_entries(&self, matcher: &Regex, _options: &MergedOptions) -> Result<()> {
        let mut data = self.data.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let keys: Vec<String> = data.entries.keys().filter(|k| matcher.is_match(k)).cloned().collect();
        for key in keys {
            if let Some(payload) = data.entries.remove(&key) {
                data.cache_size = data.cache_size.saturating_sub(cached_size(&key, &payload));
            }
        }
        Ok(())
    }

    fn cleanup_entries(&self, _options: &MergedOptions) -> Result<()> {
        self.cleanup_inner()
    }

    fn clear_entries(&self, _options: &MergedOptions) -> Result<()> {
        let mut data = self.data.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        data.entries.clear();
        data.cache_size = 0;
        Ok(())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl From<MemoryStore> for Store {
    fn from(store: MemoryStore) -> Self {
        store.into_store()
    }
}
