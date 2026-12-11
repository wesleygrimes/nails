//! Thread-local request-scoped cache strategy (`ActiveSupport::Cache::Strategy::LocalCache`).
//!
//! Stores that enable `LocalCache` back repeated reads within a `with_local_cache`
//! block (or HTTP request) with a fast, thread-local in-memory map.

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::cache::entry::Entry;

static NEXT_LOCAL_CACHE_ID: AtomicU64 = AtomicU64::new(1);

/// Allocates a unique local cache key for a store instance (analogous to Ruby's
/// `:"local_cache_#{object_id}"`).
pub fn next_local_cache_id() -> u64 {
    NEXT_LOCAL_CACHE_ID.fetch_add(1, Ordering::Relaxed)
}

/// Entry stored inside a thread's [`LocalStore`]: either a cached [`Entry`] or
/// a recorded miss sentinel (`Miss`).
#[derive(Clone, Debug)]
pub enum LocalSlot {
    Hit(Entry),
    Miss,
}

/// Non-thread-safe single-thread temporary cache (`LocalCache::LocalStore`).
#[derive(Clone, Debug, Default)]
pub struct LocalStore {
    data: HashMap<String, LocalSlot>,
}

impl LocalStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn clear(&mut self) {
        self.data.clear();
    }

    pub fn read_entry(&self, key: &str) -> Option<&LocalSlot> {
        self.data.get(key)
    }

    pub fn read_multi_entries(&self, keys: &[String]) -> HashMap<String, LocalSlot> {
        let mut out = HashMap::new();
        for key in keys {
            if let Some(slot) = self.data.get(key) {
                out.insert(key.clone(), slot.clone());
            }
        }
        out
    }

    pub fn write_entry(&mut self, key: String, slot: LocalSlot) {
        self.data.insert(key, slot);
    }

    pub fn delete_entry(&mut self, key: &str) -> bool {
        self.data.remove(key).is_some()
    }
}

thread_local! {
    static LOCAL_CACHE_REGISTRY: RefCell<HashMap<u64, LocalStore>> = RefCell::new(HashMap::new());
}

/// Returns `true` if a local cache is currently active on this thread for `id`.
pub fn is_active(id: u64) -> bool {
    LOCAL_CACHE_REGISTRY.with(|r| r.borrow().contains_key(&id))
}

/// Sets a fresh empty [`LocalStore`] for `id` on the current thread (`new_local_cache`).
pub fn new_local_cache(id: u64) {
    LOCAL_CACHE_REGISTRY.with(|r| {
        r.borrow_mut().insert(id, LocalStore::new());
    });
}

/// Unsets the [`LocalStore`] for `id` on the current thread (`unset_local_cache`).
pub fn unset_local_cache(id: u64) {
    LOCAL_CACHE_REGISTRY.with(|r| {
        r.borrow_mut().remove(&id);
    });
}

/// Runs `f` with a fresh temporary [`LocalStore`] for `id`, restoring any prior
/// local cache on return or panic (`with_local_cache`).
pub fn with_local_cache<R>(id: u64, f: impl FnOnce() -> R) -> R {
    let previous = LOCAL_CACHE_REGISTRY.with(|r| r.borrow_mut().insert(id, LocalStore::new()));
    struct RestoreGuard {
        id: u64,
        previous: Option<LocalStore>,
    }
    impl Drop for RestoreGuard {
        fn drop(&mut self) {
            LOCAL_CACHE_REGISTRY.with(|r| {
                let mut reg = r.borrow_mut();
                match self.previous.take() {
                    Some(prev) => {
                        reg.insert(self.id, prev);
                    }
                    None => {
                        reg.remove(&self.id);
                    }
                }
            });
        }
    }
    let _guard = RestoreGuard { id, previous };
    f()
}

/// Accesses the active [`LocalStore`] for `id` mutably, returning `None` if inactive.
pub fn with_store_mut<R>(id: u64, f: impl FnOnce(&mut LocalStore) -> R) -> Option<R> {
    LOCAL_CACHE_REGISTRY.with(|r| r.borrow_mut().get_mut(&id).map(f))
}

/// Accesses the active [`LocalStore`] for `id` immutably, returning `None` if inactive.
pub fn with_store<R>(id: u64, f: impl FnOnce(&LocalStore) -> R) -> Option<R> {
    LOCAL_CACHE_REGISTRY.with(|r| r.borrow().get(&id).map(f))
}

/// Removes `key` from the active [`LocalStore`] for `id`, if one is active on this thread.
pub fn delete_local_entry(id: u64, key: &str) {
    with_store_mut(id, |store| {
        store.delete_entry(key);
    });
}

/// Clears all entries from the active [`LocalStore`] for `id`, if one is active on this thread.
pub fn clear_local_cache(id: u64) {
    with_store_mut(id, LocalStore::clear);
}

/// Clears all local caches on the current thread (used during test cleanup).
pub fn clear_all_for_thread() {
    LOCAL_CACHE_REGISTRY.with(|r| r.borrow_mut().clear());
}
