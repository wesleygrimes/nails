//! Database-backed `ActiveSupport::Cache::Store` (`SolidCache::Store`).
//!
//! Combines `Api`, `Connections`, `Entries`, `Execution`, `Expiry`, `Failsafe`,
//! `Stats`, and `ActiveSupport::Cache::Strategy::LocalCache`.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use nails::cache::backend::{CacheStore, next_local_cache_id};
use nails::cache::{CacheError, Entry, MergedOptions, Store, StoreOptions, truncate_key_bytes};
use nails::error::{Error, Result};
use nails::jobs::Job;

use crate::configuration::{ClearWith, ExpiryMethod, SolidCacheConfig};
use crate::connections::Connections;
use crate::encryption::LazyEncryptor;
use crate::entry;
use crate::execution::BackgroundExecutor;
use crate::expiration::{self, ExpiryJob, ExpiryLimits};
use crate::failsafe::{ErrorHandler, failsafe};
use crate::stats::{SolidCacheStats, collect_stats};

/// Database-backed FIFO cache store matching Rails 8's `SolidCache::Store`.
pub struct SolidCacheStore {
    config: SolidCacheConfig,
    connections: Arc<Connections>,
    encryptor: LazyEncryptor,
    background: BackgroundExecutor,
    local_cache_id: u64,
}

impl SolidCacheStore {
    /// Constructs a new [`SolidCacheStore`] from [`SolidCacheConfig`].
    pub fn new(config: SolidCacheConfig) -> Result<Self> {
        let config = config.normalized();
        let connections = Arc::new(Connections::from_config(&config.connections, config.shards.as_deref())?);
        let encryptor = LazyEncryptor::new(config.encrypt, config.encryption_key);
        let background = BackgroundExecutor::new(config.error_handler.clone());
        Ok(Self { config, connections, encryptor, background, local_cache_id: next_local_cache_id() })
    }

    /// Wraps this store in a [`nails::cache::Store`] handle.
    pub fn into_store(self) -> Store {
        Store::new(Arc::new(self))
    }

    /// Ensures tables exist across all configured shards (`SolidCache::Store#setup!`).
    pub fn setup(&self) -> Result<()> {
        self.connections.ensure_tables()
    }

    pub fn config(&self) -> &SolidCacheConfig {
        &self.config
    }

    pub fn connections(&self) -> &Connections {
        &self.connections
    }

    /// Returns per-shard cache statistics (`SolidCache::Store#stats`).
    pub fn stats(&self) -> Result<SolidCacheStats> {
        collect_stats(&self.connections, self.config.max_age, self.config.max_entries)
    }

    /// Manually runs one expiry batch on every shard, returning total rows deleted.
    pub fn expire_now(&self, batch_size: Option<usize>) -> Result<usize> {
        let count = batch_size.unwrap_or(self.config.expiry_batch_size);
        let limits = self.expiry_limits();
        let mut total = 0;
        for (_, deleted) in self.connections.with_each(|_shard, conn| expiration::expire(conn, count, limits, &self.encryptor))? {
            total += deleted;
        }
        Ok(total)
    }

    /// Waits for all queued background expiry tasks to finish (useful in tests).
    pub fn wait_for_background_tasks(&self) {
        self.background.wait_for_idle();
    }

    /// Number of background expiry tasks scheduled so far.
    pub fn scheduled_background_tasks(&self) -> usize {
        self.background.scheduled_task_count()
    }

    fn error_handler(&self) -> Option<&ErrorHandler> {
        self.config.error_handler.as_ref()
    }

    fn expiry_limits(&self) -> ExpiryLimits {
        ExpiryLimits {
            max_age: self.config.max_age,
            max_entries: self.config.max_entries,
            max_size: self.config.max_size,
            size_estimate_samples: self.config.size_estimate_samples,
        }
    }

    fn serialize(&self, entry: &Entry, options: &MergedOptions) -> Result<Vec<u8>> {
        let coder = &self.config.store_options.coder;
        if coder.supports_compression() && options.compress { coder.dump_compressed(entry, options.compress_threshold) } else { coder.dump(entry) }
    }

    fn deserialize(&self, payload: &[u8]) -> Option<Entry> {
        self.config.store_options.coder.load(payload).ok().flatten()
    }

    fn track_writes(&self, shard: &str, count: usize) {
        let batches = expiration::expiry_batches(count, self.config.expiry_batch_size);
        for _ in 0..batches {
            self.expire_later(shard);
        }
    }

    fn expire_later(&self, shard: &str) {
        let count = self.config.expiry_batch_size;
        let limits = self.expiry_limits();
        match self.config.expiry_method {
            ExpiryMethod::Job => {
                let job = ExpiryJob {
                    count,
                    shard: (shard != "default").then(|| shard.to_string()),
                    max_age_secs: limits.max_age.map(|d| d.as_secs()),
                    max_entries: limits.max_entries,
                    max_size: limits.max_size,
                };
                let _ = job.set().queue(self.config.expiry_queue.clone()).perform_later();
            }
            ExpiryMethod::Thread => {
                // Skip background threads when running against an in-memory SQLite database
                // whose state is private to the calling thread's connection.
                if self.is_in_memory_sqlite(shard) {
                    return;
                }
                let connections = self.connections.clone();
                let shard_name = shard.to_string();
                let encryptor = self.encryptor.clone();
                self.background.execute(move || {
                    connections.with(&shard_name, |conn| {
                        let _ = expiration::expire(conn, count, limits, &encryptor)?;
                        Ok(())
                    })
                });
            }
        }
    }

    fn is_in_memory_sqlite(&self, shard: &str) -> bool {
        let db = self.connections.db_for(shard).or(nails::record::database_config());
        matches!(db, Some(nails::db::Config::Sqlite(p)) if p.as_os_str() == ":memory:")
    }

    fn adjust(&self, key: &str, amount: i64, options: &MergedOptions) -> Result<Option<i64>> {
        let key_bytes = key.as_bytes();
        let new_payload = failsafe("increment", "None", None, self.error_handler(), || {
            self.connections.with_connection_for(key_bytes, |shard, conn| {
                let mut wrote = false;
                let res = entry::lock_and_write(conn, key_bytes, &self.encryptor, |existing| {
                    let adjusted = self.adjusted_entry(existing.as_deref(), amount, options)?;
                    let payload = self.serialize(&adjusted, options)?;
                    wrote = true;
                    Ok(Some(payload))
                })?;
                if wrote {
                    self.track_writes(shard, 1);
                }
                Ok(res)
            })
        })?;

        match new_payload {
            Some(bytes) => match self.deserialize(&bytes) {
                Some(entry) => Ok(Some(entry.value_as_i64()?)),
                None => Ok(None),
            },
            None => Ok(None),
        }
    }

    /// Port of `SolidCache::Store::Api#adjusted_entry`, including legacy raw integer fallback (`/\A\d+\z/`).
    fn adjusted_entry(&self, value: Option<&[u8]>, amount: i64, options: &MergedOptions) -> Result<Entry> {
        if let Some(raw) = value {
            if let Some(entry) = self.deserialize(raw)
                && !entry.is_expired()
            {
                let current = entry.value_as_i64()?;
                let next = current.saturating_add(amount);
                return Ok(Entry::new(
                    nails::cache::EntryPayload::Binary(next.to_string().into_bytes()),
                    None,
                    entry.expires_at(),
                    entry.version().map(str::to_string),
                ));
            }
            // Legacy raw integer bytes matching `/\A\d+\z/`.
            if !raw.is_empty()
                && raw.iter().all(u8::is_ascii_digit)
                && let Ok(s) = std::str::from_utf8(raw)
                && let Ok(n) = s.parse::<i64>()
            {
                let next = n.saturating_add(amount);
                return Ok(Entry::from_raw_bytes(next.to_string().into_bytes(), options.expires_in, None));
            }
        }
        Ok(Entry::from_raw_bytes(amount.to_string().into_bytes(), options.expires_in, None))
    }
}

impl CacheStore for SolidCacheStore {
    fn store_name(&self) -> &'static str {
        "SolidCache::Store"
    }

    fn store_options(&self) -> &StoreOptions {
        &self.config.store_options
    }

    fn local_cache_id(&self) -> Option<u64> {
        Some(self.local_cache_id)
    }

    fn populate_local_cache_on_write_multi(&self) -> bool {
        true
    }

    fn normalize_key_for_store(&self, key: String, _options: &MergedOptions) -> String {
        let truncated = truncate_key_bytes(key.as_bytes(), self.config.max_key_bytesize);
        String::from_utf8_lossy(&truncated).into_owned()
    }

    fn read_entry(&self, key: &str, _options: &MergedOptions) -> Result<Option<Entry>> {
        let key_bytes = key.as_bytes();
        let raw = failsafe("read_entry", "None", None, self.error_handler(), || {
            self.connections.with_connection_for(key_bytes, |_shard, conn| entry::read(conn, key_bytes, &self.encryptor))
        })?;
        Ok(raw.and_then(|bytes| self.deserialize(&bytes)))
    }

    fn write_entry(&self, key: &str, entry_val: Entry, options: &MergedOptions) -> Result<bool> {
        let key_bytes = key.as_bytes();
        let payload = self.serialize(&entry_val, options)?;

        if options.unless_exist {
            let written = failsafe("increment", "false", false, self.error_handler(), || {
                self.connections.with_connection_for(key_bytes, |shard, conn| {
                    let mut did_write = false;
                    let _ = entry::lock_and_write(conn, key_bytes, &self.encryptor, |existing| {
                        let expired_or_missing = match existing {
                            None => true,
                            Some(ref bytes) => self.deserialize(bytes).is_none_or(|e| e.is_expired()),
                        };
                        if expired_or_missing {
                            did_write = true;
                            Ok(Some(payload.clone()))
                        } else {
                            Ok(None)
                        }
                    })?;
                    if did_write {
                        self.track_writes(shard, 1);
                    }
                    Ok(did_write)
                })
            })?;
            return Ok(written);
        }

        failsafe("write_entry", "false", false, self.error_handler(), || {
            self.connections.with_connection_for(key_bytes, |shard, conn| {
                entry::write(conn, key_bytes, &payload, &self.encryptor)?;
                self.track_writes(shard, 1);
                Ok(true)
            })
        })
    }

    fn delete_entry(&self, key: &str, _options: &MergedOptions) -> Result<bool> {
        let key_bytes = key.as_bytes();
        failsafe("delete_entry", "false", false, self.error_handler(), || {
            self.connections.with_connection_for(key_bytes, |_shard, conn| Ok(entry::delete_by_key(conn, &[key_bytes.to_vec()])? > 0))
        })
    }

    fn read_multi_entries(&self, keys: &[String], _options: &MergedOptions) -> Result<HashMap<String, Entry>> {
        let key_vecs: Vec<Vec<u8>> = keys.iter().map(|k| k.as_bytes().to_vec()).collect();
        let grouped = self.connections.assign(key_vecs, Vec::as_slice);
        let mut results = HashMap::with_capacity(keys.len());

        for (shard, shard_keys) in grouped {
            let shard_map = failsafe("read_multi_mget", "{}", HashMap::new(), self.error_handler(), || {
                self.connections.with(&shard, |conn| entry::read_multi(conn, &shard_keys, &self.encryptor))
            })?;
            for (k_bytes, raw_val) in shard_map {
                if let Some(entry_val) = self.deserialize(&raw_val) {
                    results.insert(String::from_utf8_lossy(&k_bytes).into_owned(), entry_val);
                }
            }
        }

        Ok(results)
    }

    fn write_multi_entries(&self, entries: Vec<(String, Entry)>, options: &MergedOptions) -> Result<bool> {
        if entries.is_empty() {
            return Ok(true);
        }
        let mut serialized: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(entries.len());
        for (k, e) in entries {
            let v = self.serialize(&e, options)?;
            serialized.push((k.into_bytes(), v));
        }

        let grouped = self.connections.assign(serialized, |(k, _)| k.as_slice());
        let mut all_ok = true;
        for (shard, shard_entries) in grouped {
            let count = shard_entries.len();
            let ok = failsafe("write_multi_entries", "false", false, self.error_handler(), || {
                self.connections.with(&shard, |conn| {
                    entry::write_multi(conn, &shard_entries, &self.encryptor)?;
                    self.track_writes(&shard, count);
                    Ok(true)
                })
            })?;
            if !ok {
                all_ok = false;
            }
        }
        Ok(all_ok)
    }

    fn delete_multi_entries(&self, keys: &[String], _options: &MergedOptions) -> Result<usize> {
        if keys.is_empty() {
            return Ok(0);
        }
        let key_vecs: Vec<Vec<u8>> = keys.iter().map(|k| k.as_bytes().to_vec()).collect();
        let grouped = self.connections.assign(key_vecs, Vec::as_slice);
        let mut total = 0;
        for (shard, shard_keys) in grouped {
            let deleted = failsafe("delete_multi_entries", "0", 0, self.error_handler(), || {
                self.connections.with(&shard, |conn| entry::delete_by_key(conn, &shard_keys))
            })?;
            total += deleted;
        }
        Ok(total)
    }

    fn increment_entry(&self, key: &str, amount: i64, _version: Option<&str>, options: &MergedOptions) -> Result<Option<i64>> {
        self.adjust(key, amount, options)
    }

    fn decrement_entry(&self, key: &str, amount: i64, _version: Option<&str>, options: &MergedOptions) -> Result<Option<i64>> {
        self.adjust(key, -amount, options)
    }

    fn cleanup_entries(&self, _options: &MergedOptions) -> Result<()> {
        Err(Error::Cache(CacheError::NotSupported(format!("{} does not support cleanup", self.store_name()))))
    }

    fn clear_entries(&self, _options: &MergedOptions) -> Result<()> {
        for shard in self.connections.names() {
            failsafe("clear", "()", (), self.error_handler(), || {
                self.connections.with(&shard, |conn| match self.config.clear_with {
                    ClearWith::Truncate => entry::clear_truncate(conn),
                    ClearWith::Delete => entry::clear_delete(conn),
                })
            })?;
        }
        Ok(())
    }

    fn shutdown(&self) {
        self.background.shutdown();
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl From<SolidCacheStore> for Store {
    fn from(store: SolidCacheStore) -> Self {
        store.into_store()
    }
}
