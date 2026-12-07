//! Optional AES-256-GCM encryption for `solid_cache_entries.value`
//! (`SolidCache::Entry::Encryption`, with `support_unencrypted_data: true`).

use std::sync::{Arc, OnceLock};

use nails::cache::CacheError;
use nails::cache::backend::{app_encryption_key, decrypt_256, encrypt_256};
use nails::error::{Error, Result};

const ENCRYPTED_PREFIX: &[u8] = b"SCACHE1:";
const KEY_SALT: &str = "solid_cache encrypted value";
const VALUE_AAD: &[u8] = b"solid_cache_entries.value";

/// Lazy, thread-safe resolver for [`ValueEncryptor`] so `encrypt: true` in
/// `config/cache.yml` works regardless of whether `secret_key_base` comes from
/// `SECRET_KEY_BASE`, encrypted credentials, or `tmp/local_secret.txt`.
#[derive(Clone, Debug)]
pub struct LazyEncryptor {
    enabled: bool,
    explicit: Option<[u8; 32]>,
    cached: Arc<OnceLock<ValueEncryptor>>,
}

impl LazyEncryptor {
    pub fn new(enabled: bool, explicit: Option<[u8; 32]>) -> Self {
        let cached = Arc::new(OnceLock::new());
        if let Some(key) = explicit {
            let _ = cached.set(ValueEncryptor::new(key));
        }
        Self { enabled: enabled || explicit.is_some(), explicit, cached }
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    pub fn get(&self) -> Result<Option<&ValueEncryptor>> {
        if !self.enabled {
            return Ok(None);
        }
        if let Some(enc) = self.cached.get() {
            return Ok(Some(enc));
        }
        let enc = ValueEncryptor::resolve(self.explicit)?;
        let _ = self.cached.set(enc);
        Ok(self.cached.get())
    }
}

/// Encrypts and decrypts Solid Cache entry values when `encrypt: true`.
///
/// Mirrors Rails' `support_unencrypted_data: true`: rows without the `SCACHE1:`
/// prefix pass through verbatim on read, enabling zero-downtime rollouts.
#[derive(Clone, Debug)]
pub struct ValueEncryptor {
    key: [u8; 32],
}

impl ValueEncryptor {
    pub fn new(key: [u8; 32]) -> Self {
        Self { key }
    }

    /// Resolves an encryptor from an explicit key or the booted Nails app's `secret_key_base`.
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encrypts_decrypts_and_reads_unencrypted_rows() {
        let enc = ValueEncryptor::new([0x33; 32]);
        let sealed = enc.encrypt(b"secret cache payload");
        assert!(sealed.starts_with(ENCRYPTED_PREFIX));
        assert!(!String::from_utf8_lossy(&sealed).contains("secret"));

        assert_eq!(enc.decrypt(&sealed).unwrap(), b"secret cache payload");

        let legacy = b"plain value";
        assert_eq!(enc.decrypt(legacy).unwrap(), legacy);

        let wrong = ValueEncryptor::new([0x77; 32]);
        assert!(wrong.decrypt(&sealed).is_err());
    }
}
