//! `cookies`, `cookies.signed` and `cookies.encrypted`.

use std::collections::BTreeMap;

use crate::session::{constant_time_eq, sign};

/// Parses a `Cookie:` header into name -> raw (still escaped) value.
///
/// The first of two same-named cookies wins, like Rack: browsers send the
/// most specific path first, and a sibling subdomain's planted cookie later.
pub(crate) fn parse(header: Option<&str>) -> BTreeMap<String, String> {
    let mut cookies = BTreeMap::new();
    for pair in header.into_iter().flat_map(|h| h.split(';')) {
        if let Some((k, v)) = pair.trim().split_once('=') {
            cookies.entry(k.to_string()).or_insert_with(|| unescape(v));
        }
    }
    cookies
}

pub(crate) fn escape(value: &str) -> String {
    form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

fn unescape(value: &str) -> String {
    form_urlencoded::parse(format!("v={value}").as_bytes()).next().map_or_default(|(_, v)| v.into_owned())
}

/// Rails' purpose for a cookie's value, so it only verifies under the name it
/// was issued for.
pub(crate) fn purpose(name: &str) -> String {
    format!("cookie.{name}")
}

/// The request's cookies plus the ones to set on the response.
pub struct Cookies {
    incoming: BTreeMap<String, String>,
    pub(crate) outgoing: Vec<String>,
    signing_key: [u8; 32],
    encryption_key: [u8; 32],
}

impl Cookies {
    pub(crate) fn new(header: Option<&str>, signing_key: [u8; 32], encryption_key: [u8; 32]) -> Self {
        Self { incoming: parse(header), outgoing: vec![], signing_key, encryption_key }
    }

    /// `cookies[:name]`
    pub fn get(&self, name: &str) -> Option<&str> {
        self.incoming.get(name).map(String::as_str)
    }

    fn write(&mut self, name: &str, raw: &str, extra: &str) {
        self.incoming.insert(name.to_string(), raw.to_string());
        self.outgoing.push(format!("{name}={}; path=/; samesite=lax{extra}", escape(raw)));
    }

    /// `cookies[:name] = value` (lasts for the browser session)
    pub fn set(&mut self, name: &str, value: &str) {
        self.write(name, value, "");
    }

    /// `cookies.permanent[:name] = value` (20 years)
    pub fn permanent(&mut self, name: &str, value: &str) {
        self.write(name, value, "; max-age=630720000");
    }

    /// `cookies.delete(:name)`
    pub fn delete(&mut self, name: &str) {
        self.incoming.remove(name);
        self.outgoing.push(format!("{name}=; path=/; max-age=0; expires=Thu, 01 Jan 1970 00:00:00 GMT"));
    }

    /// `cookies.signed[:name]`: readable by the client, but tamper-proof.
    pub fn signed(&self, name: &str) -> Option<String> {
        let raw = self.get(name)?;
        let (value, sig) = raw.rsplit_once("--")?;
        constant_time_eq(self.signature(name, value).as_bytes(), sig.as_bytes()).then(|| unescape(value))
    }

    pub fn set_signed(&mut self, name: &str, value: &str) {
        self.write_signed(name, value, "; httponly");
    }

    /// `cookies.signed.permanent[:name] = value` (20 years)
    pub fn set_signed_permanent(&mut self, name: &str, value: &str) {
        self.write_signed(name, value, "; httponly; max-age=630720000");
    }

    fn write_signed(&mut self, name: &str, value: &str, extra: &str) {
        let escaped = escape(value);
        let raw = format!("{escaped}--{}", self.signature(name, &escaped));
        self.write(name, &raw, extra);
    }

    /// An escaped value never contains `=`, so purpose and value can't run together.
    fn signature(&self, name: &str, escaped: &str) -> String {
        sign(&format!("{}={escaped}", purpose(name)), &self.signing_key)
    }

    /// `cookies.encrypted[:name]`: unreadable and tamper-proof.
    pub fn encrypted(&self, name: &str) -> Option<String> {
        let plain = crate::credentials::decrypt_256(self.get(name)?, &self.encryption_key, purpose(name).as_bytes())?;
        String::from_utf8(plain).ok()
    }

    pub fn set_encrypted(&mut self, name: &str, value: &str) {
        let raw = crate::credentials::encrypt_256(value.as_bytes(), &self.encryption_key, purpose(name).as_bytes());
        self.write(name, &raw, "; httponly");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_of_duplicate_cookies_wins() {
        assert_eq!(parse(Some("_app_session=mine; theme=dark; _app_session=planted")).get("_app_session").map(String::as_str), Some("mine"));
    }

    #[test]
    fn signed_and_encrypted_round_trip() {
        let mut jar = Cookies::new(None, [1; 32], [2; 32]);
        jar.set_signed("user_id", "42");
        jar.set_encrypted("token", "s3cret value");
        let header: Vec<String> = jar.outgoing.iter().map(|c| c.split(';').next().unwrap().to_string()).collect();
        let header = header.join("; ");
        assert!(!header.contains("s3cret"));

        let next = Cookies::new(Some(&header), [1; 32], [2; 32]);
        assert_eq!(next.signed("user_id").as_deref(), Some("42"));
        assert_eq!(next.encrypted("token").as_deref(), Some("s3cret value"));

        let forged = header.replace("user_id=42", "user_id=1");
        assert_eq!(Cookies::new(Some(&forged), [1; 32], [2; 32]).signed("user_id"), None);
        assert_eq!(Cookies::new(Some(&header), [1; 32], [9; 32]).encrypted("token"), None);

        let moved = header.replace("user_id=", "admin_id=").replace("token=", "api_key=");
        let moved = Cookies::new(Some(&moved), [1; 32], [2; 32]);
        assert_eq!(moved.signed("admin_id"), None);
        assert_eq!(moved.encrypted("api_key"), None);
    }
}
