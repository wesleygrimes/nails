//! Active Support Cache (`ActiveSupport::Cache`): pluggable [`CacheStore`]
//! interface, typed [`Store`] handle, [`MemoryStore`], [`FileStore`],
//! [`NullStore`], Rails-format [`Coder`] with Zlib compression, recyclable
//! [`CacheKey`] versioning, `race_condition_ttl`, and per-request `LocalCache`.
//!
//! For a persistent SQLite/PostgreSQL database-backed cache store matching
//! Rails 8's Solid Cache (with Maglev sharding, FIFO expiration, size
//! estimation, and optional encryption), install the companion `nails-cache`
//! crate (`nails_cache::install(cache)`).
//!
//! Cache backend crate authors should import SPI traits and helpers from [`backend`].

pub mod coder;
pub mod entry;
pub mod file_store;
pub mod key;
pub mod local_cache;
pub mod memory_store;
pub mod null_store;
pub mod options;
mod registry;
pub mod store;

use std::collections::HashMap;
use std::fmt;

use regex::Regex;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::Result;

/// Default compression threshold (`1.kilobyte` = 1024 bytes).
pub const DEFAULT_COMPRESS_LIMIT: usize = 1024;
/// Default maximum normalized key length in bytes (`Store::MAX_KEY_SIZE`).
pub const MAX_KEY_SIZE: usize = 250;

pub use coder::{Coder, Compressor, DefaultCoder, PassthroughCoder, ZlibCompressor};
pub use entry::{Entry, EntryPayload};
pub use file_store::FileStore;
pub use key::{
    CacheKey, digest_hexdigest, expand_and_namespace_key, expand_cache_key, key_matcher, normalize_key, normalize_version, truncate_key, truncate_key_bytes,
};
pub use memory_store::{DEFAULT_MAX_PRUNE_TIME, DEFAULT_MEMORY_STORE_SIZE, MemoryStore, PER_ENTRY_OVERHEAD};
pub use null_store::NullStore;
pub use options::{CacheOptions, MergedOptions, Namespace, StoreOptions, WriteOptions};
pub use registry::{Cache, install, install_store, lookup_store, shutdown, store};
pub use store::{CacheEvent, CacheStore, EventSubscription, Store, subscribe_events};

pub(crate) use registry::{prepare_schema, shutdown_global};

/// Cache failures (`ActiveSupport::Cache::*`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CacheError {
    /// Invalid option or argument (`ArgumentError`).
    InvalidArgument(String),
    /// Entry could not be deserialized (`ActiveSupport::Cache::DeserializationError`).
    Deserialization(String),
    /// Value could not be serialized (`TypeError`).
    Serialization(String),
    /// Operation unsupported by this store (`NotImplementedError`).
    NotSupported(String),
    /// Invalid store or YAML configuration.
    Configuration(String),
    /// Underlying store backend failure.
    Store(String),
}

impl CacheError {
    pub fn class_name(&self) -> &'static str {
        match self {
            CacheError::InvalidArgument(_) => "ArgumentError",
            CacheError::Deserialization(_) => "ActiveSupport::Cache::DeserializationError",
            CacheError::Serialization(_) => "TypeError",
            CacheError::NotSupported(_) => "NotImplementedError",
            CacheError::Configuration(_) => "ActiveSupport::Cache::ConfigurationError",
            CacheError::Store(_) => "ActiveSupport::Cache::StoreError",
        }
    }
}

impl fmt::Display for CacheError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CacheError::InvalidArgument(m)
            | CacheError::Deserialization(m)
            | CacheError::Serialization(m)
            | CacheError::NotSupported(m)
            | CacheError::Configuration(m)
            | CacheError::Store(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for CacheError {}

/// Service Provider Interface (SPI) for cache backend crates (such as `nails-cache`).
///
/// Application code should import from `nails::prelude::*` or `nails::cache::*`
/// rather than this module.
pub mod backend {
    pub use regex::Regex;

    pub use super::local_cache::{clear_local_cache, delete_local_entry, next_local_cache_id};
    pub use super::registry::{CacheBackend, active_backend};
    pub use super::store::CacheStore;

    use super::{Entry, MergedOptions, StoreOptions};
    use crate::error::Result;

    /// Extra TTL added to backend expirations when `race_condition_ttl` is set (5 minutes).
    pub const RACE_CONDITION_TTL_PAD_SECS: f64 = 300.0;

    /// Serializes an [`Entry`] according to `store_options` and per-call `options`.
    pub fn serialize_entry(store_options: &StoreOptions, entry: &Entry, options: &MergedOptions) -> Result<Vec<u8>> {
        if options.raw {
            return Ok(entry.raw_bytes().to_vec());
        }
        let coder = &store_options.coder;
        if coder.supports_compression() && options.compress { coder.dump_compressed(entry, options.compress_threshold) } else { coder.dump(entry) }
    }

    /// Deserializes wire bytes into an [`Entry`], honoring `raw` mode.
    pub fn deserialize_entry(store_options: &StoreOptions, bytes: &[u8], raw: bool) -> Option<Entry> {
        if raw {
            return Some(Entry::from_raw_bytes(bytes.to_vec(), None, None));
        }
        store_options.coder.load(bytes).unwrap_or_default()
    }

    /// Returns the backend TTL in seconds, adding 5 minutes when `race_condition_ttl` is set.
    pub fn padded_ttl_secs(options: &MergedOptions) -> Option<f64> {
        let mut secs = options.expires_in?;
        if options.race_condition_ttl.is_some() && secs > 0.0 && !options.raw {
            secs += RACE_CONDITION_TTL_PAD_SECS;
        }
        (secs > 0.0).then_some(secs)
    }

    /// Derives a 32-byte encryption key from `secret` and `salt` using Rails'
    /// PBKDF2-HMAC-SHA256 (1000 iterations), for encrypted cache payloads.
    pub fn derive_encryption_key(secret: &[u8], salt: &str) -> [u8; 32] {
        crate::credentials::derive_key(secret, salt)
    }

    /// Encrypts `plaintext` with AES-256-GCM under a 32-byte key and AAD.
    pub fn encrypt_256(plaintext: &[u8], key: &[u8; 32], aad: &[u8]) -> String {
        crate::credentials::encrypt_256(plaintext, key, aad)
    }

    /// Decrypts a payload produced by [`encrypt_256`].
    pub fn decrypt_256(message: &str, key: &[u8; 32], aad: &[u8]) -> Option<Vec<u8>> {
        crate::credentials::decrypt_256(message, key, aad)
    }

    /// Returns a 32-byte encryption key derived from `SECRET_KEY_BASE` or the
    /// booted application's real `secret_key_base`.
    pub fn app_encryption_key(salt: &str) -> Option<[u8; 32]> {
        if let Ok(secret) = std::env::var("SECRET_KEY_BASE")
            && !secret.is_empty()
        {
            return Some(derive_encryption_key(secret.as_bytes(), salt));
        }
        crate::app::current().map(|app| derive_encryption_key(app.secret_base(), salt))
    }
}

// ---------------------------------------------------------------------------
// Top-level convenience shortcuts mirroring `Rails.cache.<method>`
// ---------------------------------------------------------------------------

pub fn read<T: DeserializeOwned>(name: &(impl CacheKey + ?Sized)) -> Result<Option<T>> {
    store().read(name)
}

pub fn read_with<T: DeserializeOwned>(name: &(impl CacheKey + ?Sized), options: &CacheOptions) -> Result<Option<T>> {
    store().read_with(name, options)
}

pub fn write<T: Serialize + ?Sized>(name: &(impl CacheKey + ?Sized), value: &T) -> Result<bool> {
    store().write(name, value)
}

pub fn write_with<T: Serialize + ?Sized>(name: &(impl CacheKey + ?Sized), value: &T, options: &CacheOptions) -> Result<bool> {
    store().write_with(name, value, options)
}

pub fn fetch<T, F>(name: &(impl CacheKey + ?Sized), generate: F) -> Result<T>
where
    T: Serialize + DeserializeOwned,
    F: FnOnce() -> Result<T>,
{
    store().fetch(name, generate)
}

pub fn fetch_with<T, F>(name: &(impl CacheKey + ?Sized), options: &CacheOptions, generate: F) -> Result<T>
where
    T: Serialize + DeserializeOwned,
    F: FnOnce(&str, &mut WriteOptions) -> Result<T>,
{
    store().fetch_with(name, options, generate)
}

pub fn read_multi<T: DeserializeOwned, K: CacheKey>(names: &[K]) -> Result<HashMap<String, T>> {
    store().read_multi(names)
}

pub fn read_multi_with<T: DeserializeOwned, K: CacheKey>(names: &[K], options: &CacheOptions) -> Result<HashMap<String, T>> {
    store().read_multi_with(names, options)
}

pub fn write_multi<K: CacheKey, T: Serialize>(items: &[(K, T)]) -> Result<bool> {
    store().write_multi(items)
}

pub fn write_multi_with<K: CacheKey, T: Serialize>(items: &[(K, T)], options: &CacheOptions) -> Result<bool> {
    store().write_multi_with(items, options)
}

pub fn fetch_multi<T, K, F>(names: &[K], generate: F) -> Result<HashMap<String, T>>
where
    T: Serialize + DeserializeOwned,
    K: CacheKey,
    F: FnMut(&K) -> Result<T>,
{
    store().fetch_multi(names, generate)
}

pub fn fetch_multi_with<T, K, F>(names: &[K], options: &CacheOptions, generate: F) -> Result<HashMap<String, T>>
where
    T: Serialize + DeserializeOwned,
    K: CacheKey,
    F: FnMut(&K) -> Result<T>,
{
    store().fetch_multi_with(names, options, generate)
}

pub fn delete(name: &(impl CacheKey + ?Sized)) -> Result<bool> {
    store().delete(name)
}

pub fn delete_with(name: &(impl CacheKey + ?Sized), options: &CacheOptions) -> Result<bool> {
    store().delete_with(name, options)
}

pub fn delete_multi<K: CacheKey>(names: &[K]) -> Result<usize> {
    store().delete_multi(names)
}

pub fn delete_multi_with<K: CacheKey>(names: &[K], options: &CacheOptions) -> Result<usize> {
    store().delete_multi_with(names, options)
}

pub fn delete_matched(matcher: &Regex) -> Result<()> {
    store().delete_matched(matcher)
}

pub fn delete_matched_glob(pattern: &str) -> Result<()> {
    store().delete_matched_glob(pattern)
}

pub fn exist(name: &(impl CacheKey + ?Sized)) -> Result<bool> {
    store().exist(name)
}

pub fn exist_with(name: &(impl CacheKey + ?Sized), options: &CacheOptions) -> Result<bool> {
    store().exist_with(name, options)
}

pub fn increment(name: &(impl CacheKey + ?Sized), amount: i64) -> Result<Option<i64>> {
    store().increment(name, amount)
}

pub fn increment_with(name: &(impl CacheKey + ?Sized), amount: i64, options: &CacheOptions) -> Result<Option<i64>> {
    store().increment_with(name, amount, options)
}

pub fn decrement(name: &(impl CacheKey + ?Sized), amount: i64) -> Result<Option<i64>> {
    store().decrement(name, amount)
}

pub fn decrement_with(name: &(impl CacheKey + ?Sized), amount: i64, options: &CacheOptions) -> Result<Option<i64>> {
    store().decrement_with(name, amount, options)
}

pub fn read_counter(name: &(impl CacheKey + ?Sized)) -> Result<Option<i64>> {
    store().read_counter(name)
}

pub fn read_counter_with(name: &(impl CacheKey + ?Sized), options: &CacheOptions) -> Result<Option<i64>> {
    store().read_counter_with(name, options)
}

pub fn write_counter(name: &(impl CacheKey + ?Sized), value: i64) -> Result<bool> {
    store().write_counter(name, value)
}

pub fn write_counter_with(name: &(impl CacheKey + ?Sized), value: i64, options: &CacheOptions) -> Result<bool> {
    store().write_counter_with(name, value, options)
}

pub fn with_local_cache<R>(block: impl FnOnce() -> R) -> R {
    store().with_local_cache(block)
}

pub fn mute<R>(block: impl FnOnce() -> R) -> R {
    store().mute(block)
}

pub fn cleanup() -> Result<()> {
    store().cleanup()
}

pub fn clear() -> Result<()> {
    store().clear()
}
