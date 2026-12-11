//! Database operations on `solid_cache_entries` (`SolidCache::Entry`).
//!
//! Direct port of `app/models/solid_cache/entry.rb`.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use nails::DateTime;
use nails::cache::CacheError;
use nails::cache::backend::{app_encryption_key, decrypt_256, encrypt_256};
use nails::db::{Connection, Dialect, ToValue, Value};
use nails::error::{Error, Result};
use sha2::{Digest, Sha256};

const ENCRYPTED_PREFIX: &[u8] = b"SCACHE1:";
const KEY_SALT: &str = "solid_cache encrypted value";
const VALUE_AAD: &[u8] = b"solid_cache_entries.value";
/// First argument for PostgreSQL two-argument `pg_advisory_xact_lock`, isolating
/// Solid Cache locks from 1-argument application advisory locks ("SCAC").
const PG_ADVISORY_LOCK_NS: i32 = 0x5343_4143;

/// Lazy, thread-safe resolver for [`ValueEncryptor`] (`SolidCache::Entry::Encryption`).
#[derive(Clone, Debug)]
pub enum LazyEncryptor {
    Disabled,
    Ready(ValueEncryptor),
    Deferred(Arc<OnceLock<ValueEncryptor>>),
}

impl LazyEncryptor {
    pub fn new(enabled: bool, explicit: Option<[u8; 32]>) -> Self {
        match explicit {
            Some(key) => Self::Ready(ValueEncryptor::new(key)),
            None if enabled => Self::Deferred(Arc::new(OnceLock::new())),
            None => Self::Disabled,
        }
    }

    pub fn is_enabled(&self) -> bool {
        !matches!(self, Self::Disabled)
    }

    pub fn get(&self) -> Result<Option<&ValueEncryptor>> {
        match self {
            Self::Disabled => Ok(None),
            Self::Ready(enc) => Ok(Some(enc)),
            Self::Deferred(cell) => {
                if let Some(enc) = cell.get() {
                    return Ok(Some(enc));
                }
                let enc = ValueEncryptor::resolve(None)?;
                let _ = cell.set(enc);
                Ok(cell.get())
            }
        }
    }
}

/// AES-256-GCM encryptor for `solid_cache_entries.value` with `support_unencrypted_data: true`.
#[derive(Clone, Debug)]
pub struct ValueEncryptor {
    key: [u8; 32],
}

impl ValueEncryptor {
    pub fn new(key: [u8; 32]) -> Self {
        Self { key }
    }

    pub fn resolve(explicit: Option<[u8; 32]>) -> Result<Self> {
        let key = explicit.or_else(|| app_encryption_key(KEY_SALT)).ok_or_else(|| {
            Error::Cache(CacheError::Configuration(
                "Solid Cache encryption requires an explicit encryption_key, SECRET_KEY_BASE, or a booted Nails application".into(),
            ))
        })?;
        Ok(Self { key })
    }

    pub fn encrypt(&self, plaintext: &[u8]) -> Vec<u8> {
        let sealed = encrypt_256(plaintext, &self.key, VALUE_AAD);
        let mut out = Vec::with_capacity(ENCRYPTED_PREFIX.len() + sealed.len());
        out.extend_from_slice(ENCRYPTED_PREFIX);
        out.extend_from_slice(sealed.as_bytes());
        out
    }

    pub fn decrypt(&self, stored: &[u8]) -> Result<Vec<u8>> {
        let Some(rest) = stored.strip_prefix(ENCRYPTED_PREFIX) else {
            return Ok(stored.to_vec());
        };
        let encoded = std::str::from_utf8(rest).map_err(|_| Error::Cache(CacheError::Deserialization("corrupted encrypted Solid Cache value".into())))?;
        decrypt_256(encoded, &self.key, VALUE_AAD)
            .ok_or_else(|| Error::Cache(CacheError::Deserialization("failed to decrypt Solid Cache value (wrong key or tampered data)".into())))
    }
}

/// Estimated cost of a database row in bytes (fixed columns, overhead, indexes, free space).
pub const ESTIMATED_ROW_OVERHEAD: usize = 140;
/// Additional estimated overhead per row when payload encryption is enabled.
pub const ESTIMATED_ENCRYPTION_OVERHEAD: usize = 170;
/// Maximum number of rows written or queried in a single multi-key SQL statement.
pub const MULTI_BATCH_SIZE: usize = 1000;

/// Minimum signed 64-bit `key_hash`.
pub const KEY_HASH_MIN: i64 = i64::MIN;
/// Maximum signed 64-bit `key_hash`.
pub const KEY_HASH_MAX: i64 = i64::MAX;

/// Computes the signed 64-bit `key_hash` matching Rails'
/// `Digest::SHA256.digest(key).unpack("q>").first`.
pub fn key_hash_for(key: &[u8]) -> i64 {
    let digest = Sha256::digest(key);
    i64::from_be_bytes([digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7]])
}

/// Computes `byte_size` matching `SolidCache::Entry.byte_size_for`.
pub fn byte_size_for(key: &[u8], value: &[u8], encrypted: bool) -> i32 {
    let overhead = if encrypted { ESTIMATED_ROW_OVERHEAD + ESTIMATED_ENCRYPTION_OVERHEAD } else { ESTIMATED_ROW_OVERHEAD };
    (key.len() + value.len() + overhead) as i32
}

/// Writes a single `(key, value)` entry via upsert (`Entry.write`).
pub fn write(conn: &Connection, key: &[u8], value: &[u8], encryptor: &LazyEncryptor) -> Result<()> {
    write_multi(conn, &[(key.to_vec(), value.to_vec())], encryptor)
}

/// Writes multiple `(key, value)` entries in batches of [`MULTI_BATCH_SIZE`]
/// (`Entry.write_multi`).
pub fn write_multi(conn: &Connection, payloads: &[(Vec<u8>, Vec<u8>)], encryptor: &LazyEncryptor) -> Result<()> {
    write_multi_batched(conn, payloads, encryptor, MULTI_BATCH_SIZE)
}

pub(crate) fn write_multi_batched(conn: &Connection, payloads: &[(Vec<u8>, Vec<u8>)], encryptor: &LazyEncryptor, batch_size: usize) -> Result<()> {
    if payloads.is_empty() {
        return Ok(());
    }
    let enc = encryptor.get()?;
    let encrypted = encryptor.is_enabled();
    let now = nails::now();
    let batch_size = batch_size.max(1);

    for chunk in payloads.chunks(batch_size) {
        // Deduplicate duplicate key_hashes within the same INSERT batch (keeping the last value)
        // so PostgreSQL's `ON CONFLICT DO UPDATE` never rejects duplicate conflict keys.
        let mut deduped: Vec<(&[u8], &[u8], i64)> = Vec::with_capacity(chunk.len());
        let mut seen_pos: HashMap<i64, usize> = HashMap::with_capacity(chunk.len());
        for (k, v) in chunk {
            let hash = key_hash_for(k);
            if let Some(&idx) = seen_pos.get(&hash) {
                deduped[idx] = (k.as_slice(), v.as_slice(), hash);
            } else {
                seen_pos.insert(hash, deduped.len());
                deduped.push((k.as_slice(), v.as_slice(), hash));
            }
        }

        let mut placeholders = String::new();
        let mut binds: Vec<Value> = Vec::with_capacity(deduped.len() * 5);
        for (i, (k, v, hash)) in deduped.iter().enumerate() {
            if i > 0 {
                placeholders.push_str(", ");
            }
            placeholders.push_str("(?, ?, ?, ?, ?)");
            let byte_size = byte_size_for(k, v, encrypted);
            let stored_value = match enc {
                Some(e) => e.encrypt(v),
                None => v.to_vec(),
            };
            binds.push(k.to_value());
            binds.push(stored_value.to_value());
            binds.push(now.to_value());
            binds.push(hash.to_value());
            binds.push(byte_size.to_value());
        }

        let sql = format!(
            "INSERT INTO solid_cache_entries (key, value, created_at, key_hash, byte_size) \
             VALUES {placeholders} \
             ON CONFLICT (key_hash) DO UPDATE SET \
             key = excluded.key, value = excluded.value, byte_size = excluded.byte_size"
        );
        conn.execute(&sql, &binds)?;
    }

    Ok(())
}

/// Reads a single entry's value by key (`Entry.read`).
pub fn read(conn: &Connection, key: &[u8], encryptor: &LazyEncryptor) -> Result<Option<Vec<u8>>> {
    let mut map = read_multi(conn, &[key.to_vec()], encryptor)?;
    Ok(map.remove(key))
}

/// Reads multiple entries by key in batches of [`MULTI_BATCH_SIZE`] (`Entry.read_multi`).
pub fn read_multi(conn: &Connection, keys: &[Vec<u8>], encryptor: &LazyEncryptor) -> Result<HashMap<Vec<u8>, Vec<u8>>> {
    read_multi_batched(conn, keys, encryptor, MULTI_BATCH_SIZE)
}

pub(crate) fn read_multi_batched(conn: &Connection, keys: &[Vec<u8>], encryptor: &LazyEncryptor, batch_size: usize) -> Result<HashMap<Vec<u8>, Vec<u8>>> {
    if keys.is_empty() {
        return Ok(HashMap::new());
    }
    let enc = encryptor.get()?;
    let batch_size = batch_size.max(1);
    let mut results = HashMap::with_capacity(keys.len());

    for chunk in keys.chunks(batch_size) {
        let placeholders = vec!["?"; chunk.len()].join(", ");
        let sql = format!("SELECT key, value FROM solid_cache_entries WHERE key_hash IN ({placeholders})");
        let binds: Vec<Value> = chunk.iter().map(|k| key_hash_for(k).to_value()).collect();
        let rows = conn.query(&sql, &binds)?;
        for row in rows {
            let stored_key: Vec<u8> = row.get_index(0)?;
            let raw_val: Vec<u8> = row.get_index(1)?;
            let value = match enc {
                Some(e) => match e.decrypt(&raw_val) {
                    Ok(plain) => plain,
                    Err(err) => {
                        nails::log(format!("SolidCacheStore: treating undecryptable entry as cache miss: {err}"));
                        continue;
                    }
                },
                None => raw_val,
            };
            results.insert(stored_key, value);
        }
    }

    Ok(results)
}

/// Deletes entries matching `keys` by `key_hash`, returning the deleted row count
/// (`Entry.delete_by_key`).
pub fn delete_by_key(conn: &Connection, keys: &[Vec<u8>]) -> Result<usize> {
    if keys.is_empty() {
        return Ok(0);
    }
    let mut total = 0;
    for chunk in keys.chunks(MULTI_BATCH_SIZE) {
        let placeholders = vec!["?"; chunk.len()].join(", ");
        let sql = format!("DELETE FROM solid_cache_entries WHERE key_hash IN ({placeholders})");
        let binds: Vec<Value> = chunk.iter().map(|k| key_hash_for(k).to_value()).collect();
        total += conn.execute(&sql, &binds)?;
    }
    Ok(total)
}

/// Clears all entries via `TRUNCATE` on Postgres or `DELETE` on SQLite (`Entry.clear_truncate`).
pub fn clear_truncate(conn: &Connection) -> Result<()> {
    match conn.dialect() {
        Dialect::Postgres => {
            conn.execute("TRUNCATE TABLE solid_cache_entries", &[])?;
        }
        Dialect::Sqlite => {
            conn.execute("DELETE FROM solid_cache_entries", &[])?;
        }
    }
    Ok(())
}

/// Clears all entries in batches of 1000 by `id` (`Entry.clear_delete`).
pub fn clear_delete(conn: &Connection) -> Result<()> {
    loop {
        let rows = conn.query("SELECT id FROM solid_cache_entries ORDER BY id ASC LIMIT 1000", &[])?;
        if rows.is_empty() {
            break;
        }
        let ids: Vec<Value> = rows.iter().map(|r| r.get_index::<i64>(0).map(|id| id.to_value())).collect::<Result<_>>()?;
        let placeholders = vec!["?"; ids.len()].join(", ");
        let sql = format!("DELETE FROM solid_cache_entries WHERE id IN ({placeholders})");
        conn.execute(&sql, &ids)?;
    }
    Ok(())
}

/// Atomically locks the row for `key` inside a transaction, invokes `f` with the
/// current value (if the exact `key` matches), and writes any returned `Some(new_value)`
/// (`Entry.lock_and_write`).
pub fn lock_and_write<F>(conn: &Connection, key: &[u8], encryptor: &LazyEncryptor, f: F) -> Result<Option<Vec<u8>>>
where
    F: FnOnce(Option<Vec<u8>>) -> Result<Option<Vec<u8>>>,
{
    let enc = encryptor.get()?;
    conn.begin_immediate()?;

    let outcome = (|| -> Result<Option<Vec<u8>>> {
        let hash = key_hash_for(key);
        let sql = match conn.dialect() {
            Dialect::Postgres => {
                // `SELECT ... FOR UPDATE` locks nothing when the row does not exist yet;
                // serialize concurrent increments and `unless_exist` writes per key_hash.
                let lock_key = ((hash as u64) ^ ((hash as u64) >> 32)) as i32;
                let _ =
                    conn.query("SELECT pg_advisory_xact_lock(CAST(? AS INTEGER), CAST(? AS INTEGER))", &[PG_ADVISORY_LOCK_NS.to_value(), lock_key.to_value()])?;
                "SELECT key, value FROM solid_cache_entries WHERE key_hash = ? FOR UPDATE"
            }
            Dialect::Sqlite => "SELECT key, value FROM solid_cache_entries WHERE key_hash = ?",
        };
        let rows = conn.query(sql, &[hash.to_value()])?;
        let current = if let Some(row) = rows.first() {
            let stored_key: Vec<u8> = row.get_index(0)?;
            if stored_key == key {
                let raw: Vec<u8> = row.get_index(1)?;
                match enc {
                    Some(e) => match e.decrypt(&raw) {
                        Ok(plain) => Some(plain),
                        Err(err) => {
                            nails::log(format!("SolidCacheStore: treating undecryptable entry as cache miss during lock_and_write: {err}"));
                            None
                        }
                    },
                    None => Some(raw),
                }
            } else {
                None
            }
        } else {
            None
        };

        let next = f(current)?;
        if let Some(ref new_val) = next {
            write(conn, key, new_val, encryptor)?;
        }
        Ok(next)
    })();

    match outcome {
        Ok(val) => {
            conn.commit()?;
            Ok(val)
        }
        Err(err) => {
            let _ = conn.rollback();
            Err(err)
        }
    }
}

/// Estimates total row span as `MAX(id) - MIN(id) + 1`, or `0` if empty (`Entry.id_range`).
pub fn id_range(conn: &Connection) -> Result<i64> {
    let range: Option<i64> = conn.query_row("SELECT MAX(id) - MIN(id) + 1 FROM solid_cache_entries", &[])?;
    Ok(range.unwrap_or(0))
}

/// Exact row count (`SolidCache::Entry.count`).
pub fn count(conn: &Connection) -> Result<i64> {
    conn.query_row("SELECT COUNT(*) FROM solid_cache_entries", &[])
}

/// Oldest row's `created_at` ordered by `id ASC` (`Entry.order(:id).pick(:created_at)`).
pub fn oldest_created_at(conn: &Connection) -> Result<Option<DateTime>> {
    let rows = conn.query("SELECT created_at FROM solid_cache_entries ORDER BY id ASC LIMIT 1", &[])?;
    match rows.first() {
        Some(row) => Ok(Some(row.get_index(0)?)),
        None => Ok(None),
    }
}

/// Deletes entries by primary key `ids` (`Entry.delete(ids)`).
pub fn delete_ids(conn: &Connection, ids: &[i64]) -> Result<usize> {
    if ids.is_empty() {
        return Ok(0);
    }
    let mut deleted = 0;
    for chunk in ids.chunks(MULTI_BATCH_SIZE) {
        let placeholders = vec!["?"; chunk.len()].join(", ");
        let sql = format!("DELETE FROM solid_cache_entries WHERE id IN ({placeholders})");
        let binds: Vec<Value> = chunk.iter().map(ToValue::to_value).collect();
        deleted += conn.execute(&sql, &binds)?;
    }
    Ok(deleted)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_size_matches_solid_cache_ruby_values() {
        assert_eq!(byte_size_for(b"hello", b"test", false), 149);
        assert_eq!(byte_size_for(b"hello", b"12345", false), 150);
        assert_eq!(byte_size_for(b"hi", b"12345", false), 147);

        assert_eq!(byte_size_for(b"hello", b"test", true), 319);
        assert_eq!(byte_size_for(b"hello", b"12345", true), 320);
        assert_eq!(byte_size_for(b"hi", b"12345", true), 317);
    }

    #[test]
    fn encrypts_decrypts_and_reads_unencrypted_rows() {
        let enc = ValueEncryptor::new([0x33; 32]);
        let sealed = enc.encrypt(b"secret cache payload");
        assert!(sealed.starts_with(ENCRYPTED_PREFIX));
        assert!(!String::from_utf8_lossy(&sealed).contains("secret"));
        assert_eq!(enc.decrypt(&sealed).unwrap(), b"secret cache payload");
        assert_eq!(enc.decrypt(b"plain value").unwrap(), b"plain value");
        assert!(ValueEncryptor::new([0x77; 32]).decrypt(&sealed).is_err());
    }
}
