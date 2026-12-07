//! Filesystem-backed cache store (`ActiveSupport::Cache::FileStore`).
//!
//! Stores entries atomically under a two-level Adler-32 hex directory tree
//! (`<cache_path>/<dir1>/<dir2>/<url_encoded_key>`), preserving `.keep` and
//! `.gitkeep` on `clear`.

use std::any::Any;
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use percent_encoding::{NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use regex::Regex;

use crate::cache::entry::{Entry, EntryPayload};
use crate::cache::key::{digest_hexdigest, truncate_key};
use crate::cache::options::{MergedOptions, StoreOptions};
use crate::cache::store::{CacheStore, Store};
use crate::error::{Error, Result};

const FILENAME_MAX_SIZE: usize = 226;
const FILEPATH_MAX_SIZE: usize = 900;
const GITKEEP_FILES: &[&str] = &[".gitkeep", ".keep"];

/// Filesystem cache store (`ActiveSupport::Cache::FileStore`).
pub struct FileStore {
    cache_path: PathBuf,
    options: StoreOptions,
    /// Per-path synchronization for atomic `increment` / `decrement` read-modify-write.
    locks: Mutex<HashMap<PathBuf, Arc<Mutex<()>>>>,
}

impl FileStore {
    pub fn new(cache_path: impl Into<PathBuf>) -> Self {
        Self::with_options(cache_path, StoreOptions::default())
    }

    pub fn with_options(cache_path: impl Into<PathBuf>, options: StoreOptions) -> Self {
        Self { cache_path: cache_path.into(), options, locks: Mutex::new(HashMap::new()) }
    }

    pub fn cache_path(&self) -> &Path {
        &self.cache_path
    }

    pub fn into_store(self) -> Store {
        Store::new(Arc::new(self))
    }

    fn path_lock(&self, path: &Path) -> Arc<Mutex<()>> {
        let mut map = self.locks.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        map.entry(path.to_path_buf()).or_insert_with(|| Arc::new(Mutex::new(()))).clone()
    }

    fn serialize(&self, entry: &Entry, options: &MergedOptions) -> Result<Vec<u8>> {
        let coder = &self.options.coder;
        if coder.supports_compression() && options.compress { coder.dump_compressed(entry, options.compress_threshold) } else { coder.dump(entry) }
    }

    fn deserialize(&self, payload: &[u8]) -> Option<Entry> {
        self.options.coder.load(payload).ok().flatten()
    }

    /// Maps a normalized cache key to a filesystem path using Adler-32 directory
    /// sharding and 226-byte path segment chunking (`FileStore#normalize_key`).
    fn key_to_path(&self, key: &str) -> PathBuf {
        let mut fname = encode_www_form_component(key);
        if fname.len() > FILEPATH_MAX_SIZE {
            fname = digest_hexdigest(key.as_bytes());
        }

        let hash = adler32(fname.as_bytes());
        let dir_1 = hash % 0x1000;
        let dir_2 = (hash / 0x1000) % 0x1000;

        let mut path = self.cache_path.join(format!("{dir_1:03X}")).join(format!("{dir_2:03X}"));
        if fname.len() < FILENAME_MAX_SIZE {
            path.push(fname);
        } else {
            let mut rest = fname.as_str();
            while !rest.is_empty() {
                let take = rest.len().min(FILENAME_MAX_SIZE);
                path.push(&rest[..take]);
                rest = &rest[take..];
            }
        }
        path
    }

    /// Reverses [`Self::key_to_path`] back into the normalized cache key (`FileStore#file_path_key`).
    fn file_path_key(&self, path: &Path) -> Option<String> {
        let rel = path.strip_prefix(&self.cache_path).ok()?;
        let mut parts = rel.components();
        // Skip dir_1 and dir_2.
        parts.next()?;
        parts.next()?;
        let mut encoded = String::new();
        for comp in parts {
            encoded.push_str(&comp.as_os_str().to_string_lossy());
        }
        let with_spaces = encoded.replace('+', " ");
        Some(percent_decode_str(&with_spaces).decode_utf8_lossy().into_owned())
    }

    fn read_path(&self, path: &Path) -> Option<Entry> {
        let bytes = fs::read(path).ok()?;
        self.deserialize(&bytes)
    }

    fn write_path(&self, path: &Path, payload: &[u8], unless_exist: bool) -> Result<bool> {
        if unless_exist
            && path.exists()
            && let Some(existing) = self.read_path(path)
            && !existing.is_expired()
        {
            return Ok(false);
        }
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        atomic_write(&self.cache_path, path, payload)?;
        Ok(true)
    }

    fn delete_path(&self, path: &Path) -> Result<bool> {
        if !path.exists() {
            return Ok(false);
        }
        match fs::remove_file(path) {
            Ok(()) => {
                if let Some(parent) = path.parent() {
                    self.delete_empty_directories(parent);
                }
                Ok(true)
            }
            Err(e) => {
                if path.exists() {
                    Err(Error::from(e))
                } else {
                    Ok(false)
                }
            }
        }
    }

    fn delete_empty_directories(&self, dir: &Path) {
        let Ok(real_dir) = fs::canonicalize(dir) else {
            return;
        };
        let Ok(real_root) = fs::canonicalize(&self.cache_path) else {
            return;
        };
        if real_dir == real_root {
            return;
        }
        let is_empty = fs::read_dir(dir).is_ok_and(|mut it| it.next().is_none());
        if is_empty {
            let _ = fs::remove_dir(dir);
            if let Some(parent) = dir.parent() {
                self.delete_empty_directories(parent);
            }
        }
    }

    fn modify_value(&self, path_str: &str, amount: i64, version: Option<&str>, options: &MergedOptions) -> Result<Option<i64>> {
        let path = Path::new(path_str);
        let lock = self.path_lock(path);
        let _guard = lock.lock().unwrap_or_else(std::sync::PoisonError::into_inner);

        let locked_file = if path.exists() {
            let f = fs::OpenOptions::new().read(true).write(true).open(path).ok();
            if let Some(ref file) = f {
                let _ = file.lock();
            }
            f
        } else {
            None
        };

        let result = (|| -> Result<Option<i64>> {
            let existing = self.read_path(path);
            let (num, entry) = match existing {
                Some(entry) if !entry.is_expired() && !entry.mismatched(version) => {
                    let updated = entry.value_as_i64()?.saturating_add(amount);
                    let next =
                        Entry::new(EntryPayload::Binary(updated.to_string().into_bytes()), None, entry.expires_at(), entry.version().map(str::to_string));
                    (updated, next)
                }
                _ => {
                    let next = Entry::from_raw_bytes(amount.to_string().into_bytes(), options.expires_in, version.map(str::to_string));
                    (amount, next)
                }
            };

            let payload = self.serialize(&entry, options)?;
            self.write_path(path, &payload, false)?;
            Ok(Some(num))
        })();

        if let Some(file) = locked_file {
            let _ = file.unlock();
        }
        result
    }
}

impl CacheStore for FileStore {
    fn store_name(&self) -> &'static str {
        "ActiveSupport::Cache::FileStore"
    }

    fn store_options(&self) -> &StoreOptions {
        &self.options
    }

    fn normalize_key_for_store(&self, key: String, _options: &MergedOptions) -> String {
        let truncated = truncate_key(key, self.options.max_key_size);
        self.key_to_path(&truncated).to_string_lossy().into_owned()
    }

    fn read_entry(&self, key: &str, _options: &MergedOptions) -> Result<Option<Entry>> {
        Ok(self.read_path(Path::new(key)))
    }

    fn write_entry(&self, key: &str, entry: Entry, options: &MergedOptions) -> Result<bool> {
        let payload = self.serialize(&entry, options)?;
        self.write_path(Path::new(key), &payload, options.unless_exist)
    }

    fn delete_entry(&self, key: &str, _options: &MergedOptions) -> Result<bool> {
        self.delete_path(Path::new(key))
    }

    fn increment_entry(&self, key: &str, amount: i64, version: Option<&str>, options: &MergedOptions) -> Result<Option<i64>> {
        self.modify_value(key, amount, version, options)
    }

    fn decrement_entry(&self, key: &str, amount: i64, version: Option<&str>, options: &MergedOptions) -> Result<Option<i64>> {
        self.modify_value(key, -amount, version, options)
    }

    fn delete_matched_entries(&self, matcher: &Regex, _options: &MergedOptions) -> Result<()> {
        let mut files = Vec::new();
        collect_files(&self.cache_path, &mut files);
        for path in files {
            if let Some(key) = self.file_path_key(&path)
                && matcher.is_match(&key)
            {
                let _ = self.delete_path(&path);
            }
        }
        Ok(())
    }

    fn cleanup_entries(&self, _options: &MergedOptions) -> Result<()> {
        let mut files = Vec::new();
        collect_files(&self.cache_path, &mut files);
        for path in files {
            if let Some(entry) = self.read_path(&path)
                && entry.is_expired()
            {
                let _ = self.delete_path(&path);
            }
        }
        Ok(())
    }

    fn clear_entries(&self, _options: &MergedOptions) -> Result<()> {
        let Ok(entries) = fs::read_dir(&self.cache_path) else {
            return Ok(());
        };
        for item in entries.flatten() {
            let name = item.file_name();
            let name_str = name.to_string_lossy();
            if GITKEEP_FILES.contains(&name_str.as_ref()) {
                continue;
            }
            let path = item.path();
            if path.is_dir() {
                let _ = fs::remove_dir_all(&path);
            } else {
                let _ = fs::remove_file(&path);
            }
        }
        Ok(())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl From<FileStore> for Store {
    fn from(store: FileStore) -> Self {
        store.into_store()
    }
}

fn collect_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for item in entries.flatten() {
        let path = item.path();
        if path.is_dir() {
            collect_files(&path, out);
        } else {
            let name = item.file_name();
            let name_str = name.to_string_lossy();
            if !GITKEEP_FILES.contains(&name_str.as_ref()) {
                out.push(path);
            }
        }
    }
}

fn atomic_write(root: &Path, target: &Path, bytes: &[u8]) -> Result<()> {
    let parent = target.parent().unwrap_or(root);
    let mut nonce = [0u8; 8];
    rand::fill(&mut nonce);
    let tmp_name = format!(".nails_cache_tmp_{}_{:016x}", std::process::id(), u64::from_ne_bytes(nonce));
    let tmp_path = parent.join(tmp_name);
    fs::write(&tmp_path, bytes)?;
    if let Err(err) = fs::rename(&tmp_path, target) {
        let _ = fs::remove_file(&tmp_path);
        return Err(Error::from(err));
    }
    Ok(())
}

/// `URI.encode_www_form_component`: leaves `[A-Za-z0-9*_.-]` unescaped, turns space into `+`.
fn encode_www_form_component(s: &str) -> String {
    const SAFE: &percent_encoding::AsciiSet = &NON_ALPHANUMERIC.remove(b'*').remove(b'-').remove(b'.').remove(b'_').remove(b' ');
    utf8_percent_encode(s, SAFE).to_string().replace(' ', "+")
}

/// Standard Adler-32 checksum (matching Ruby's `Zlib.adler32`).
fn adler32(bytes: &[u8]) -> u32 {
    const MOD_ADLER: u32 = 65_521;
    let mut a: u32 = 1;
    let mut b: u32 = 0;
    for &byte in bytes {
        a = (a + u32::from(byte)) % MOD_ADLER;
        b = (b + a) % MOD_ADLER;
    }
    (b << 16) | a
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adler32_matches_standard_test_vector() {
        // RFC 1950 / Zlib.adler32("Wikipedia") == 0x11E60398
        assert_eq!(adler32(b"Wikipedia"), 0x11E6_0398);
    }
}
