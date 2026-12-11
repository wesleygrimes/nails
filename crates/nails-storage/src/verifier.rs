//! `ActiveStorage.verifier` (`ActiveSupport::MessageVerifier` compatible):
//! HMAC-SHA256 signed URL-safe Base64 messages with purpose binding and
//! optional expiration (`expires_in` / `expires_at`).

use std::sync::RwLock;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, KeyInit, Mac};
use nails::DateTime;
use nails::error::{Error, Result};
use nails::storage::StorageError;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

const VERIFIER_SALT: &str = "ActiveStorage";

#[derive(Debug, Serialize, Deserialize)]
struct Envelope<T> {
    data: T,
    #[serde(skip_serializing_if = "Option::is_none")]
    exp: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pur: Option<String>,
}

/// Signed message verifier mirroring `ActiveSupport::MessageVerifier`.
#[derive(Clone, Debug)]
pub struct MessageVerifier {
    secret: [u8; 32],
}

impl MessageVerifier {
    pub fn new(secret: [u8; 32]) -> Self {
        Self { secret }
    }

    /// Generates a signed token for `data` with optional `purpose`, `expires_in`,
    /// or `expires_at`.
    pub fn generate<T: Serialize>(&self, data: &T, purpose: Option<&str>, expires_in: Option<Duration>, expires_at: Option<DateTime>) -> Result<String> {
        let exp = match (expires_at, expires_in) {
            (Some(at), _) => Some(to_unix_secs(at)),
            (None, Some(dur)) => Some(now_unix_secs().saturating_add(i64::try_from(dur.as_secs()).unwrap_or(i64::MAX))),
            (None, None) => None,
        };
        let envelope = Envelope { data, exp, pur: purpose.map(str::to_string) };
        let json = serde_json::to_vec(&envelope).map_err(|e| Error::Storage(StorageError::Error(format!("serializing signed message: {e}"))))?;
        let encoded = URL_SAFE_NO_PAD.encode(json);
        let sig = self.sign(&encoded);
        Ok(format!("{encoded}--{sig}"))
    }

    /// Verifies `message` and deserializes its payload, returning `None` when
    /// tampered, expired, or bound to a different purpose.
    pub fn verified<T: DeserializeOwned>(&self, message: &str, purpose: Option<&str>) -> Option<T> {
        self.verify(message, purpose).ok()
    }

    /// Verifies `message` and deserializes its payload, returning
    /// [`StorageError::InvalidSignature`] on failure.
    pub fn verify<T: DeserializeOwned>(&self, message: &str, purpose: Option<&str>) -> Result<T> {
        let invalid = || Error::Storage(StorageError::InvalidSignature("ActiveSupport::MessageVerifier::InvalidSignature".into()));
        let (encoded, sig) = message.split_once("--").ok_or_else(invalid)?;
        if encoded.is_empty() || sig.is_empty() {
            return Err(invalid());
        }
        let expected = self.sign(encoded);
        if !constant_time_eq(sig.as_bytes(), expected.as_bytes()) {
            return Err(invalid());
        }
        let raw = URL_SAFE_NO_PAD.decode(encoded).map_err(|_| invalid())?;
        let envelope: Envelope<T> = serde_json::from_slice(&raw).map_err(|_| invalid())?;
        if envelope.pur.as_deref() != purpose {
            return Err(invalid());
        }
        if let Some(exp) = envelope.exp
            && now_unix_secs() >= exp
        {
            return Err(invalid());
        }
        Ok(envelope.data)
    }

    fn sign(&self, payload: &str) -> String {
        let mut mac = HmacSha256::new_from_slice(&self.secret).expect("HMAC accepts any key size");
        mac.update(payload.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }
}

static CUSTOM_VERIFIER: RwLock<Option<MessageVerifier>> = RwLock::new(None);
static FALLBACK_KEY: std::sync::OnceLock<[u8; 32]> = std::sync::OnceLock::new();

/// Sets a custom global verifier (e.g., in standalone tests without a booted app).
pub fn set_verifier(verifier: Option<MessageVerifier>) {
    *CUSTOM_VERIFIER.write().unwrap_or_else(std::sync::PoisonError::into_inner) = verifier;
}

/// Returns the active [`MessageVerifier`] (`ActiveStorage.verifier`), derived
/// from `Rails.application.secret_key_base` when booted.
pub fn verifier() -> MessageVerifier {
    if let Some(v) = CUSTOM_VERIFIER.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone() {
        return v;
    }
    if let Some(app) = nails::app::current() {
        return MessageVerifier::new(app.derive_key(VERIFIER_SALT));
    }
    let key = *FALLBACK_KEY.get_or_init(|| {
        let mut k = [0u8; 32];
        rand::fill(&mut k);
        k
    });
    MessageVerifier::new(key)
}

fn now_unix_secs() -> i64 {
    to_unix_secs(nails::now())
}

fn to_unix_secs(dt: DateTime) -> i64 {
    jiff::tz::Offset::UTC.to_timestamp(dt).expect("UTC datetime").as_second()
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    // Rails: ActiveStorage.verifier (ActiveSupport::MessageVerifier with purpose and expiry)
    // https://api.rubyonrails.org/v8.1.0/classes/ActiveSupport/MessageVerifier.html
    #[test]
    fn generates_verifies_and_rejects_tampered_wrong_purpose_and_expired_messages() {
        let v = MessageVerifier::new([42u8; 32]);
        let token = v.generate(&123_i64, Some("blob_id"), Some(Duration::from_secs(60)), None).unwrap();
        assert_eq!(v.verify::<i64>(&token, Some("blob_id")).unwrap(), 123);
        assert!(v.verified::<i64>(&token, Some("variation")).is_none());
        assert!(v.verified::<i64>(&format!("{token}x"), Some("blob_id")).is_none());
        assert!(v.verified::<i64>("garbage", Some("blob_id")).is_none());

        let expired = v.generate(&123_i64, Some("blob_id"), Some(Duration::from_secs(0)), None).unwrap();
        assert!(matches!(v.verify::<i64>(&expired, Some("blob_id")), Err(Error::Storage(StorageError::InvalidSignature(_)))));
    }
}
