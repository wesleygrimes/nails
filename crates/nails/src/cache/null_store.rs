//! No-op cache store (`ActiveSupport::Cache::NullStore`).
//!
//! Never persists entries on its own, but implements [`crate::cache::local_cache`]
//! so values ARE cached for the duration of a `with_local_cache` block or HTTP
//! request, matching Rails' `ActiveSupport::Cache::NullStore`.

use std::any::Any;
use std::sync::Arc;

use regex::Regex;

use crate::cache::entry::Entry;
use crate::cache::local_cache::next_local_cache_id;
use crate::cache::options::{MergedOptions, StoreOptions};
use crate::cache::store::{CacheStore, Store};
use crate::error::Result;

/// No-op cache store (`ActiveSupport::Cache::NullStore`).
pub struct NullStore {
    options: StoreOptions,
    local_cache_id: u64,
}

impl NullStore {
    pub fn new() -> Self {
        Self::with_options(StoreOptions::default())
    }

    pub fn with_options(options: StoreOptions) -> Self {
        Self { options, local_cache_id: next_local_cache_id() }
    }

    pub fn into_store(self) -> Store {
        Store::new(Arc::new(self))
    }
}

impl Default for NullStore {
    fn default() -> Self {
        Self::new()
    }
}

impl CacheStore for NullStore {
    fn store_name(&self) -> &'static str {
        "ActiveSupport::Cache::NullStore"
    }

    fn store_options(&self) -> &StoreOptions {
        &self.options
    }

    fn local_cache_id(&self) -> Option<u64> {
        Some(self.local_cache_id)
    }

    fn read_entry(&self, _key: &str, _options: &MergedOptions) -> Result<Option<Entry>> {
        Ok(None)
    }

    fn write_entry(&self, _key: &str, entry: Entry, options: &MergedOptions) -> Result<bool> {
        // Still runs the coder so serialization errors surface just like Rails' NullStore.
        let coder = &self.options.coder;
        if coder.supports_compression() && options.compress {
            let _ = coder.dump_compressed(&entry, options.compress_threshold)?;
        } else {
            let _ = coder.dump(&entry)?;
        }
        Ok(true)
    }

    fn delete_entry(&self, _key: &str, _options: &MergedOptions) -> Result<bool> {
        Ok(false)
    }

    fn increment_entry(&self, _key: &str, _amount: i64, _version: Option<&str>, _options: &MergedOptions) -> Result<Option<i64>> {
        Ok(None)
    }

    fn decrement_entry(&self, _key: &str, _amount: i64, _version: Option<&str>, _options: &MergedOptions) -> Result<Option<i64>> {
        Ok(None)
    }

    fn delete_matched_entries(&self, _matcher: &Regex, _options: &MergedOptions) -> Result<()> {
        Ok(())
    }

    fn cleanup_entries(&self, _options: &MergedOptions) -> Result<()> {
        Ok(())
    }

    fn clear_entries(&self, _options: &MergedOptions) -> Result<()> {
        Ok(())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl From<NullStore> for Store {
    fn from(store: NullStore) -> Self {
        store.into_store()
    }
}
