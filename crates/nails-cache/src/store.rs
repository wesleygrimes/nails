//! Database-backed `ActiveSupport::Cache::Store` (`SolidCache::Store`).
//!
//! Combines `Api`, `Connections`, `Entries`, `Execution`, `Expiry`, `Failsafe`,
//! `Stats`, and `ActiveSupport::Cache::Strategy::LocalCache`.

use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use nails::cache::backend::{CacheStore, clear_local_cache, delete_local_entry, next_local_cache_id};
use nails::cache::{CacheError, Entry, MergedOptions, Store, StoreOptions, truncate_key_bytes};
use nails::error::{Error, Result};
use nails::jobs::Job;

use crate::configuration::{ClearWith, ExpiryMethod, SolidCacheConfig};
use crate::connections::Connections;
use crate::entry::{self, LazyEncryptor};
use crate::expiration::{self, ExpiryJob, ExpiryLimits};
use crate::pool::{ErrorHandler, failsafe};

/// Maximum queued background expiry tasks (`max_queue: 100`).
pub const MAX_BACKGROUND_QUEUE: usize = 100;

/// Per-shard statistics returned inside [`SolidCacheStats`].
#[derive(Clone, Debug, PartialEq)]
pub struct ShardStats {
    pub max_age: Option<Duration>,
    pub oldest_age: Option<Duration>,
    pub max_entries: Option<i64>,
    pub entries: i64,
}

/// Top-level statistics returned by [`SolidCacheStore::stats`].
#[derive(Clone, Debug, PartialEq)]
pub struct SolidCacheStats {
    pub connections: usize,
    pub connection_stats: BTreeMap<String, ShardStats>,
}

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
        let per_shard = self.connections.with_each(|_shard, conn| {
            let oldest_age = entry::oldest_created_at(conn)?.map(|dt| Duration::try_from(nails::now().duration_since(dt)).unwrap_or(Duration::ZERO));
            Ok(ShardStats { max_age: self.config.max_age, oldest_age, max_entries: self.config.max_entries, entries: entry::id_range(conn)? })
        })?;
        Ok(SolidCacheStats { connections: self.connections.count(), connection_stats: per_shard.into_iter().collect() })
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
                if let Err(err) = job.set().queue(self.config.expiry_queue.clone()).perform_later() {
                    if let Some(handler) = self.error_handler() {
                        let _ = handler("expire_later", &err, "()");
                    } else {
                        nails::log(format!("SolidCacheStore: failed to enqueue ExpiryJob: {err}"));
                    }
                }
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

    fn invalidate_local_on_rollback(&self, conn: &nails::db::Connection, key: &str) {
        if conn.transaction_depth() == 0 {
            return;
        }
        let local_id = self.local_cache_id;
        let owned_key = key.to_string();
        conn.after_rollback(move || {
            delete_local_entry(local_id, &owned_key);
        });
    }

    fn invalidate_local_keys_on_rollback(&self, conn: &nails::db::Connection, keys: Vec<String>) {
        if conn.transaction_depth() == 0 || keys.is_empty() {
            return;
        }
        let local_id = self.local_cache_id;
        conn.after_rollback(move || {
            for key in &keys {
                delete_local_entry(local_id, key);
            }
        });
    }

    fn clear_local_on_rollback(&self, conn: &nails::db::Connection) {
        if conn.transaction_depth() == 0 {
            return;
        }
        let local_id = self.local_cache_id;
        conn.after_rollback(move || {
            clear_local_cache(local_id);
        });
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
                    self.invalidate_local_on_rollback(conn, key);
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

    /// Port of `SolidCache::Store::Api#adjusted_entry`.
    fn adjusted_entry(&self, value: Option<&[u8]>, amount: i64, options: &MergedOptions) -> Result<Entry> {
        if let Some(raw) = value
            && let Some(entry) = self.deserialize(raw)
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
        Ok(Entry::from_raw_bytes(amount.to_string().into_bytes(), options.expires_in, None))
    }
}

/// Wraps a failsafe DB operation in a savepoint when running on PostgreSQL inside
/// an already-open transaction, so a swallowed SQL error (lock/statement timeout
/// or deadlock) does not leave the enclosing transaction aborted (`25P02`).
fn with_postgres_savepoint<T>(conn: &nails::db::Connection, op: impl FnOnce(&nails::db::Connection) -> Result<T>) -> Result<T> {
    if conn.dialect() == nails::db::Dialect::Postgres && conn.transaction_depth() > 0 {
        conn.begin()?;
        match op(conn) {
            Ok(v) => {
                conn.commit()?;
                Ok(v)
            }
            Err(err) => {
                let _ = conn.rollback();
                Err(err)
            }
        }
    } else {
        op(conn)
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
            self.connections.with_connection_for(key_bytes, |_shard, conn| with_postgres_savepoint(conn, |c| entry::read(c, key_bytes, &self.encryptor)))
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
                        self.invalidate_local_on_rollback(conn, key);
                        self.track_writes(shard, 1);
                    }
                    Ok(did_write)
                })
            })?;
            return Ok(written);
        }

        failsafe("write_entry", "false", false, self.error_handler(), || {
            self.connections.with_connection_for(key_bytes, |shard, conn| {
                with_postgres_savepoint(conn, |c| entry::write(c, key_bytes, &payload, &self.encryptor))?;
                self.invalidate_local_on_rollback(conn, key);
                self.track_writes(shard, 1);
                Ok(true)
            })
        })
    }

    fn delete_entry(&self, key: &str, _options: &MergedOptions) -> Result<bool> {
        let key_bytes = key.as_bytes();
        failsafe("delete_entry", "false", false, self.error_handler(), || {
            self.connections.with_connection_for(key_bytes, |_shard, conn| {
                let deleted = with_postgres_savepoint(conn, |c| Ok(entry::delete_by_key(c, &[key_bytes.to_vec()])? > 0))?;
                if deleted {
                    self.invalidate_local_on_rollback(conn, key);
                }
                Ok(deleted)
            })
        })
    }

    fn read_multi_entries(&self, keys: &[String], _options: &MergedOptions) -> Result<HashMap<String, Entry>> {
        let key_vecs: Vec<Vec<u8>> = keys.iter().map(|k| k.as_bytes().to_vec()).collect();
        let grouped = self.connections.assign(key_vecs, Vec::as_slice);
        let mut results = HashMap::with_capacity(keys.len());

        for (shard, shard_keys) in grouped {
            let shard_map = failsafe("read_multi_mget", "{}", HashMap::new(), self.error_handler(), || {
                self.connections.with(&shard, |conn| with_postgres_savepoint(conn, |c| entry::read_multi(c, &shard_keys, &self.encryptor)))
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
        if options.unless_exist {
            let mut all_ok = true;
            for (k, e) in entries {
                if !self.write_entry(&k, e, options)? {
                    all_ok = false;
                }
            }
            return Ok(all_ok);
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
                    with_postgres_savepoint(conn, |c| entry::write_multi(c, &shard_entries, &self.encryptor))?;
                    if conn.transaction_depth() > 0 {
                        let keys = shard_entries.iter().map(|(k, _)| String::from_utf8_lossy(k).into_owned()).collect();
                        self.invalidate_local_keys_on_rollback(conn, keys);
                    }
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
                self.connections.with(&shard, |conn| {
                    let count = with_postgres_savepoint(conn, |c| entry::delete_by_key(c, &shard_keys))?;
                    if count > 0 && conn.transaction_depth() > 0 {
                        let keys = shard_keys.iter().map(|k| String::from_utf8_lossy(k).into_owned()).collect();
                        self.invalidate_local_keys_on_rollback(conn, keys);
                    }
                    Ok(count)
                })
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
                self.connections.with(&shard, |conn| {
                    with_postgres_savepoint(conn, |c| match self.config.clear_with {
                        ClearWith::Truncate => entry::clear_truncate(c),
                        ClearWith::Delete => entry::clear_delete(c),
                    })?;
                    self.clear_local_on_rollback(conn);
                    Ok(())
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

// ---------------------------------------------------------------------------
// Bounded single-thread background executor (`SolidCache::Store::Execution`)
// ---------------------------------------------------------------------------

type BgTask = Box<dyn FnOnce() -> Result<()> + Send + 'static>;

struct DrainState {
    in_flight: Mutex<usize>,
    idle: Condvar,
}

enum WorkerState {
    Running { tx: mpsc::SyncSender<BgTask>, thread: JoinHandle<()> },
    Stopped,
}

struct BackgroundExecutor {
    worker: Mutex<WorkerState>,
    drain: Arc<DrainState>,
    scheduled_count: AtomicUsize,
}

impl BackgroundExecutor {
    fn new(error_handler: Option<ErrorHandler>) -> Self {
        let (tx, rx) = mpsc::sync_channel::<BgTask>(MAX_BACKGROUND_QUEUE);
        let drain = Arc::new(DrainState { in_flight: Mutex::new(0), idle: Condvar::new() });
        let drain_bg = drain.clone();

        let thread = thread::Builder::new()
            .name("solid_cache_bg".into())
            .spawn(move || {
                while let Ok(task) = rx.recv() {
                    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(task)) {
                        Ok(Ok(())) => {}
                        Ok(Err(err)) => {
                            if let Some(ref handler) = error_handler {
                                let _ = handler("async", &err, "None");
                            }
                        }
                        Err(_) => {
                            if let Some(ref handler) = error_handler {
                                let err = Error::Other("Solid Cache background task panicked".into());
                                let _ = handler("async", &err, "None");
                            }
                        }
                    }
                    let mut count = drain_bg.in_flight.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    *count = count.saturating_sub(1);
                    if *count == 0 {
                        drain_bg.idle.notify_all();
                    }
                }
            })
            .expect("spawn solid_cache_bg thread");

        Self { worker: Mutex::new(WorkerState::Running { tx, thread }), drain, scheduled_count: AtomicUsize::new(0) }
    }

    fn execute(&self, task: impl FnOnce() -> Result<()> + Send + 'static) -> bool {
        let guard = self.worker.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let WorkerState::Running { tx, .. } = &*guard else {
            return false;
        };
        let mut in_flight = self.drain.in_flight.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if tx.try_send(Box::new(task)).is_ok() {
            *in_flight += 1;
            self.scheduled_count.fetch_add(1, Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    fn scheduled_task_count(&self) -> usize {
        self.scheduled_count.load(Ordering::Relaxed)
    }

    fn wait_for_idle(&self) {
        let mut count = self.drain.in_flight.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        while *count > 0 {
            count = self.drain.idle.wait(count).unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    fn shutdown(&self) {
        let prev = std::mem::replace(&mut *self.worker.lock().unwrap_or_else(std::sync::PoisonError::into_inner), WorkerState::Stopped);
        if let WorkerState::Running { tx, thread } = prev {
            drop(tx);
            let _ = thread.join();
        }
    }
}

impl Drop for BackgroundExecutor {
    fn drop(&mut self) {
        self.shutdown();
    }
}
