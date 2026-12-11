//! Cookie store sessions, encrypted and authenticated with AES-256-GCM under
//! a key derived from `secret_key_base` (Rails' "authenticated encrypted
//! cookie" scheme), so clients can neither read nor forge them.

use std::collections::BTreeMap;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

#[derive(Clone, Debug, Default)]
pub struct Session {
    data: BTreeMap<String, String>,
    changed: bool,
}

impl Session {
    pub fn get(&self, key: &str) -> Option<&str> {
        self.data.get(key).map(String::as_str)
    }

    pub fn insert(&mut self, key: &str, value: impl Into<String>) {
        self.data.insert(key.to_string(), value.into());
        self.changed = true;
    }

    pub fn remove(&mut self, key: &str) -> Option<String> {
        let v = self.data.remove(key);
        self.changed |= v.is_some();
        v
    }

    /// `reset_session`
    pub fn reset(&mut self) {
        self.data.clear();
        self.changed = true;
    }

    pub(crate) fn changed(&self) -> bool {
        self.changed
    }

    pub(crate) fn generate_csrf_token() -> String {
        let mut bytes = [0u8; 32];
        rand::fill(&mut bytes);
        B64.encode(bytes)
    }

    #[cfg(test)]
    pub(crate) fn csrf_token(&mut self) -> String {
        if let Some(t) = self.get("_csrf_token") {
            return t.to_string();
        }
        let token = Self::generate_csrf_token();
        self.insert("_csrf_token", token.clone());
        token
    }

    pub(crate) fn verify_csrf(&self, submitted: Option<&str>) -> bool {
        match (self.get("_csrf_token"), submitted) {
            (Some(expected), Some(given)) => constant_time_eq(expected.as_bytes(), given.as_bytes()),
            _ => false,
        }
    }

    pub(crate) fn load_from_cookies(cookies: &crate::cookies::Cookies, name: &str, key: &[u8; 32]) -> Self {
        let data = cookies
            .get(name)
            .and_then(|raw| crate::credentials::decrypt_256(raw, key, crate::cookies::purpose(name).as_bytes()))
            .and_then(|plain| serde_json::from_slice(&plain).ok())
            .unwrap_or_default();
        Self { data, changed: false }
    }

    #[cfg(test)]
    pub(crate) fn load(cookie_header: Option<&str>, name: &str, key: &[u8; 32]) -> Self {
        let cookies = crate::cookies::Cookies::new(cookie_header, [0u8; 32], *key);
        Self::load_from_cookies(&cookies, name, key)
    }

    pub(crate) fn to_cookie(&self, name: &str, key: &[u8; 32]) -> String {
        let plain = serde_json::to_vec(&self.data).unwrap_or_default();
        let sealed = crate::credentials::encrypt_256(&plain, key, crate::cookies::purpose(name).as_bytes());
        format!("{name}={}; path=/; httponly; samesite=lax", crate::cookies::escape(&sealed))
    }
}

pub(crate) fn sign(payload: &str, secret: &[u8]) -> String {
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC accepts any key length");
    mac.update(payload.as_bytes());
    B64.encode(mac.finalize().into_bytes())
}

pub(crate) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_and_tamper() {
        let mut s = Session::default();
        s.insert("user_id", "4");
        let key = [1u8; 32];
        let cookie = s.to_cookie("_app_session", &key);
        let value = cookie.split(';').next().unwrap();
        assert!(!value.contains("user_id"), "session contents are encrypted");
        let loaded = Session::load(Some(value), "_app_session", &key);
        assert_eq!(loaded.get("user_id"), Some("4"));
        let wrong_key = Session::load(Some(value), "_app_session", &[2u8; 32]);
        assert_eq!(wrong_key.get("user_id"), None);
    }
}
