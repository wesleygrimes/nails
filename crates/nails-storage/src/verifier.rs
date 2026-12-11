//! Signed message verification (`ActiveStorage.verifier`), thread-local request
//! URL options (`ActiveStorage::Current`), and instrumentation logging.

use std::cell::RefCell;
use std::time::{Duration, Instant};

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

/// HMAC-SHA256 signed message verifier matching `ActiveSupport::MessageVerifier`.
#[derive(Clone)]
pub struct MessageVerifier {
    secret: Vec<u8>,
}

impl std::fmt::Debug for MessageVerifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MessageVerifier").field("secret", &"[REDACTED]").finish()
    }
}

fn hmac_sha256(key: &[u8]) -> HmacSha256 {
    // HMAC-SHA256 accepts keys of any length; `new_from_slice` cannot fail for this algorithm.
    HmacSha256::new_from_slice(key).expect("HMAC-SHA256 accepts keys of any length")
}

impl MessageVerifier {
    pub fn new(secret: impl Into<Vec<u8>>) -> Self {
        Self { secret: secret.into() }
    }

    pub fn from_secret_key_base(secret_key_base: &[u8]) -> Self {
        let mut mac = hmac_sha256(secret_key_base);
        mac.update(VERIFIER_SALT.as_bytes());
        Self::new(mac.finalize().into_bytes().to_vec())
    }

    pub fn generate<T: Serialize>(&self, data: &T, purpose: Option<&str>, expires_in: Option<Duration>, expires_at: Option<DateTime>) -> Result<String> {
        let exp = if let Some(at) = expires_at {
            Some(jiff::tz::Offset::UTC.to_timestamp(at).map_err(|e| Error::Storage(StorageError::Error(e.to_string())))?.as_second())
        } else if let Some(dur) = expires_in {
            let now = jiff::tz::Offset::UTC.to_timestamp(nails::now()).map_err(|e| Error::Storage(StorageError::Error(e.to_string())))?.as_second();
            Some(now.saturating_add(i64::try_from(dur.as_secs()).unwrap_or(i64::MAX)))
        } else {
            None
        };
        let env = Envelope { data, exp, pur: purpose.map(str::to_string) };
        let json = serde_json::to_vec(&env).map_err(|e| Error::Storage(StorageError::Error(format!("serializing signed message: {e}"))))?;
        let encoded = URL_SAFE_NO_PAD.encode(json);
        let sig = self.sign(&encoded);
        Ok(format!("{encoded}--{sig}"))
    }

    pub fn verified<T: DeserializeOwned>(&self, message: &str, purpose: Option<&str>) -> Option<T> {
        let (encoded, sig) = message.rsplit_once("--")?;
        if encoded.is_empty() || sig.is_empty() {
            return None;
        }
        let sig_bytes = hex::decode(sig).ok()?;
        let mut mac = hmac_sha256(&self.secret);
        mac.update(encoded.as_bytes());
        mac.verify_slice(&sig_bytes).ok()?;

        let raw = URL_SAFE_NO_PAD.decode(encoded).ok()?;
        let env: Envelope<T> = serde_json::from_slice(&raw).ok()?;
        if env.pur.as_deref() != purpose {
            return None;
        }
        if let Some(exp) = env.exp {
            let now = jiff::tz::Offset::UTC.to_timestamp(nails::now()).ok()?.as_second();
            if now >= exp {
                return None;
            }
        }
        Some(env.data)
    }

    pub fn verify<T: DeserializeOwned>(&self, message: &str, purpose: Option<&str>) -> Result<T> {
        self.verified(message, purpose).ok_or_else(|| Error::Storage(StorageError::InvalidSignature("Invalid or expired Active Storage signature".into())))
    }

    fn sign(&self, payload: &str) -> String {
        let mut mac = hmac_sha256(&self.secret);
        mac.update(payload.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }
}

pub fn set_verifier(v: MessageVerifier) {
    crate::with_runtime_mut(|rt| rt.verifier = Some(v));
}

pub fn verifier() -> Result<MessageVerifier> {
    if let Some(v) = crate::with_runtime(|rt| rt.verifier.clone()) {
        return Ok(v);
    }
    let app = nails::app::current().ok_or_else(|| {
        Error::Storage(StorageError::Configuration("Active Storage verifier requires a booted Nails application (or explicit set_verifier)".into()))
    })?;
    let derived = MessageVerifier::new(app.derive_key(VERIFIER_SALT));
    set_verifier(derived.clone());
    Ok(derived)
}

// -- Current request URL options (`ActiveStorage::Current`) ----------------

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UrlHostOptions {
    pub protocol: String,
    pub host: String,
    pub port: Option<u16>,
}

impl UrlHostOptions {
    pub fn base_url(&self) -> String {
        let proto = if self.protocol.is_empty() { "http" } else { &self.protocol };
        let host = if self.host.is_empty() { "localhost" } else { &self.host };
        match (proto, self.port) {
            ("http", Some(80)) | ("https", Some(443)) | (_, None) => format!("{proto}://{host}"),
            (_, Some(p)) => format!("{proto}://{host}:{p}"),
        }
    }
}

thread_local! {
    static CURRENT_URL_OPTIONS: RefCell<Option<UrlHostOptions>> = const { RefCell::new(None) };
}

pub fn set_current_url_options(opts: Option<UrlHostOptions>) {
    CURRENT_URL_OPTIONS.with(|cell| *cell.borrow_mut() = opts);
}

pub fn current_url_options() -> Option<UrlHostOptions> {
    CURRENT_URL_OPTIONS.with(|cell| cell.borrow().clone())
}

pub fn current_base_url() -> String {
    if let Some(opts) = current_url_options() {
        return opts.base_url();
    }
    if let Some(app) = nails::app::current() {
        return format!("{}://{}", app.default_protocol, app.default_host);
    }
    "http://localhost:3000".into()
}

pub fn with_url_options<T>(opts: UrlHostOptions, f: impl FnOnce() -> T) -> T {
    struct Guard(Option<UrlHostOptions>);
    impl Drop for Guard {
        fn drop(&mut self) {
            set_current_url_options(self.0.take());
        }
    }
    let _guard = Guard(current_url_options());
    set_current_url_options(Some(opts));
    f()
}

// -- Instrumentation logging -----------------------------------------------

pub(crate) fn instrument<T>(service_type: &str, message: &str, f: impl FnOnce() -> Result<T>) -> Result<T> {
    let start = Instant::now();
    let res = f();
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    nails::log(format!("  {service_type} Storage ({ms:.1}ms) {message}"));
    res
}

pub(crate) fn instrument_upload<T>(svc: &str, key: &str, checksum: Option<&str>, f: impl FnOnce() -> Result<T>) -> Result<T> {
    let suffix = checksum.map_or(String::new(), |c| format!(" (checksum: {c})"));
    instrument(svc, &format!("Uploaded file to key: {key}{suffix}"), f)
}

pub(crate) fn instrument_download<T>(svc: &str, key: &str, f: impl FnOnce() -> Result<T>) -> Result<T> {
    instrument(svc, &format!("Downloaded file from key: {key}"), f)
}

pub(crate) fn instrument_delete<T>(svc: &str, key: &str, f: impl FnOnce() -> Result<T>) -> Result<T> {
    instrument(svc, &format!("Deleted file from key: {key}"), f)
}

pub(crate) fn instrument_delete_prefixed<T>(svc: &str, prefix: &str, f: impl FnOnce() -> Result<T>) -> Result<T> {
    instrument(svc, &format!("Deleted files by key prefix: {prefix}"), f)
}

pub(crate) fn instrument_exist<T>(svc: &str, key: &str, f: impl FnOnce() -> Result<T>) -> Result<T> {
    instrument(svc, &format!("Checked if file exists at key: {key}"), f)
}

pub(crate) fn instrument_url<T>(svc: &str, key: &str, f: impl FnOnce() -> Result<T>) -> Result<T> {
    instrument(svc, &format!("Generated URL for file at key: {key}"), f)
}

pub(crate) fn instrument_mirror<T>(svc: &str, key: &str, checksum: Option<&str>, f: impl FnOnce() -> Result<T>) -> Result<T> {
    let suffix = checksum.map_or(String::new(), |c| format!(" (checksum: {c})"));
    instrument(svc, &format!("Mirrored file at key: {key}{suffix}"), f)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Rails: ActiveSupport::MessageVerifier#generate and #verified
    // https://api.rubyonrails.org/v8.1.0/classes/ActiveSupport/MessageVerifier.html
    #[test]
    fn generates_verifies_and_rejects_tampered_wrong_purpose_and_expired_messages() {
        let v = MessageVerifier::new(b"secret-test-key-32-bytes-long!!!");
        let tok = v.generate(&42_i64, Some("blob_id"), Some(Duration::from_mins(5)), None).unwrap();
        assert_eq!(v.verified::<i64>(&tok, Some("blob_id")), Some(42));
        assert_eq!(v.verified::<i64>(&tok, Some("other")), None);
        assert_eq!(v.verified::<i64>(&format!("{tok}x"), Some("blob_id")), None);

        let past = nails::now() - jiff::SignedDuration::from_secs(10);
        let expired = v.generate(&42_i64, Some("blob_id"), None, Some(past)).unwrap();
        assert!(v.verified::<i64>(&expired, Some("blob_id")).is_none());

        // URL-safe base64 can contain `--` in the payload (e.g. non-ASCII custom key `Ͼ`);
        // splitting from the right must verify the generated token cleanly.
        let payload = serde_json::json!({ "key": "Ͼ" });
        let tok_with_dashes = v.generate(&payload, Some("blob_key"), None, None).unwrap();
        assert!(tok_with_dashes.matches("--").count() >= 2, "expected payload containing `--`: {tok_with_dashes}");
        assert_eq!(v.verified::<serde_json::Value>(&tok_with_dashes, Some("blob_key")), Some(payload));

        let dbg = format!("{v:?}");
        assert!(dbg.contains("[REDACTED]"));
        assert!(!dbg.contains("115, 101, 99"));
    }
}
