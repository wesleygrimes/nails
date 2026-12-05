//! Optional AES-256-GCM encryption for `solid_cable_messages.payload`
//! (`SolidCable::Message::Encryption`, with `support_unencrypted_data: true`).

use std::sync::{Arc, OnceLock};

use nails::cable::CableError;
use nails::cable::backend::{app_encryption_key, decrypt_256, encrypt_256};
use nails::error::{Error, Result};

const ENCRYPTED_PREFIX: &[u8] = b"SCENC1:";
const KEY_SALT: &str = "solid_cable encrypted payload";
const PAYLOAD_AAD: &[u8] = b"solid_cable_messages.payload";

/// Lazy, thread-safe resolver for [`PayloadEncryptor`] so `encrypt: true` in
/// `config/cable.yml` works regardless of whether `secret_key_base` comes from
/// `SECRET_KEY_BASE`, encrypted credentials, or `tmp/local_secret.txt`, and
/// never blocks non-serving commands like `db:migrate`.
#[derive(Clone, Debug)]
pub(crate) struct LazyEncryptor {
    enabled: bool,
    explicit: Option<[u8; 32]>,
    cached: Arc<OnceLock<PayloadEncryptor>>,
}

impl LazyEncryptor {
    pub(crate) fn new(enabled: bool, explicit: Option<[u8; 32]>) -> Self {
        let cached = Arc::new(OnceLock::new());
        if let Some(key) = explicit {
            let _ = cached.set(PayloadEncryptor::new(key));
        }
        Self { enabled: enabled || explicit.is_some(), explicit, cached }
    }

    pub(crate) fn get(&self) -> Result<Option<&PayloadEncryptor>> {
        if !self.enabled {
            return Ok(None);
        }
        if let Some(enc) = self.cached.get() {
            return Ok(Some(enc));
        }
        let enc = PayloadEncryptor::resolve(self.explicit)?;
        let _ = self.cached.set(enc);
        Ok(self.cached.get())
    }
}

/// Encrypts and decrypts Solid Cable message payloads when `encrypt: true`.
///
/// Mirrors Rails' `support_unencrypted_data: true`: rows without the `SCENC1:`
/// prefix pass through verbatim on read, enabling zero-downtime encryption
/// rollouts on an existing `solid_cable_messages` table.
#[derive(Clone, Debug)]
pub struct PayloadEncryptor {
    key: [u8; 32],
}

impl PayloadEncryptor {
    pub fn new(key: [u8; 32]) -> Self {
        Self { key }
    }

    /// Resolves an encryptor from an explicit key or the booted Nails app's
    /// `secret_key_base`.
    pub fn resolve(explicit: Option<[u8; 32]>) -> Result<Self> {
        let key = explicit.or_else(|| app_encryption_key(KEY_SALT)).ok_or_else(|| {
            Error::Cable(CableError::Configuration(
                "Solid Cable encryption requires an explicit encryption_key, SECRET_KEY_BASE, or a booted Nails application".into(),
            ))
        })?;
        Ok(Self { key })
    }

    pub fn encrypt(&self, plaintext: &[u8]) -> Vec<u8> {
        let sealed = encrypt_256(plaintext, &self.key, PAYLOAD_AAD);
        let mut out = Vec::with_capacity(ENCRYPTED_PREFIX.len() + sealed.len());
        out.extend_from_slice(ENCRYPTED_PREFIX);
        out.extend_from_slice(sealed.as_bytes());
        out
    }

    pub fn decrypt(&self, stored: &[u8]) -> Result<Vec<u8>> {
        let Some(rest) = stored.strip_prefix(ENCRYPTED_PREFIX) else {
            // `support_unencrypted_data: true`
            return Ok(stored.to_vec());
        };
        let encoded = std::str::from_utf8(rest).map_err(|_| Error::Cable(CableError::Adapter("corrupted encrypted Solid Cable payload".into())))?;
        decrypt_256(encoded, &self.key, PAYLOAD_AAD)
            .ok_or_else(|| Error::Cable(CableError::Adapter("failed to decrypt Solid Cable payload (wrong key or tampered data)".into())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encrypts_decrypts_and_reads_unencrypted_rows() {
        let enc = PayloadEncryptor::new([0x42; 32]);
        let sealed = enc.encrypt(br#"{"hello":"world"}"#);
        assert!(sealed.starts_with(ENCRYPTED_PREFIX));
        assert!(!String::from_utf8_lossy(&sealed).contains("world"));

        let plain = enc.decrypt(&sealed).unwrap();
        assert_eq!(plain, br#"{"hello":"world"}"#);

        // Unencrypted legacy payload passes straight through.
        let legacy = br#"{"legacy":true}"#;
        assert_eq!(enc.decrypt(legacy).unwrap(), legacy);

        // Wrong key fails loudly on encrypted rows.
        let wrong = PayloadEncryptor::new([0x99; 32]);
        assert!(wrong.decrypt(&sealed).is_err());
    }
}
