//! Cache key expansion, versioning, namespacing, truncation, and regex pattern
//! matching (`ActiveSupport::Cache.expand_cache_key`, `Store#normalize_key`,
//! `Store#normalize_version`, `Store#key_matcher`).

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt::Display;

use regex::Regex;
use sha2::{Digest, Sha256};

use crate::cache::CacheError;
use crate::error::{Error, Result};

/// Anything that can be used as a cache key (`String`, `&str`, integers,
/// slices/tuples of keys, `BTreeMap`, or any `#[nails::model]`).
///
/// Matches Rails' `cache_key`, `cache_version`, and `cache_key_with_version`.
pub trait CacheKey {
    fn cache_key(&self) -> String;

    fn cache_version(&self) -> Option<String> {
        None
    }

    fn cache_key_with_version(&self) -> String {
        match self.cache_version() {
            Some(ver) if !ver.is_empty() => format!("{}-{ver}", self.cache_key()),
            _ => self.cache_key(),
        }
    }
}

impl<T: CacheKey + ?Sized> CacheKey for &T {
    fn cache_key(&self) -> String {
        (**self).cache_key()
    }

    fn cache_version(&self) -> Option<String> {
        (**self).cache_version()
    }

    fn cache_key_with_version(&self) -> String {
        (**self).cache_key_with_version()
    }
}

impl CacheKey for str {
    fn cache_key(&self) -> String {
        self.to_string()
    }
}

impl CacheKey for String {
    fn cache_key(&self) -> String {
        self.clone()
    }
}

impl CacheKey for Cow<'_, str> {
    fn cache_key(&self) -> String {
        self.as_ref().to_string()
    }
}

macro_rules! impl_cache_key_display {
    ($($t:ty),*) => {$(
        impl CacheKey for $t {
            fn cache_key(&self) -> String {
                self.to_string()
            }
        }
    )*};
}
impl_cache_key_display!(i8, i16, i32, i64, isize, u8, u16, u32, u64, usize, bool);

impl<T: CacheKey> CacheKey for [T] {
    fn cache_key(&self) -> String {
        if self.len() == 1 { self[0].cache_key() } else { self.iter().map(CacheKey::cache_key).collect::<Vec<_>>().join("/") }
    }

    fn cache_version(&self) -> Option<String> {
        let versions: Vec<String> = self.iter().filter_map(CacheKey::cache_version).filter(|v| !v.is_empty()).collect();
        (!versions.is_empty()).then(|| versions.join("/"))
    }
}

impl<T: CacheKey, const N: usize> CacheKey for [T; N] {
    fn cache_key(&self) -> String {
        self.as_slice().cache_key()
    }

    fn cache_version(&self) -> Option<String> {
        self.as_slice().cache_version()
    }
}

impl<T: CacheKey> CacheKey for Vec<T> {
    fn cache_key(&self) -> String {
        self.as_slice().cache_key()
    }

    fn cache_version(&self) -> Option<String> {
        self.as_slice().cache_version()
    }
}

impl<A: CacheKey, B: CacheKey> CacheKey for (A, B) {
    fn cache_key(&self) -> String {
        format!("{}/{}", self.0.cache_key(), self.1.cache_key())
    }

    fn cache_version(&self) -> Option<String> {
        join_versions(&[self.0.cache_version(), self.1.cache_version()])
    }
}

impl<A: CacheKey, B: CacheKey, C: CacheKey> CacheKey for (A, B, C) {
    fn cache_key(&self) -> String {
        format!("{}/{}/{}", self.0.cache_key(), self.1.cache_key(), self.2.cache_key())
    }

    fn cache_version(&self) -> Option<String> {
        join_versions(&[self.0.cache_version(), self.1.cache_version(), self.2.cache_version()])
    }
}

impl<A: CacheKey, B: CacheKey, C: CacheKey, D: CacheKey> CacheKey for (A, B, C, D) {
    fn cache_key(&self) -> String {
        format!("{}/{}/{}/{}", self.0.cache_key(), self.1.cache_key(), self.2.cache_key(), self.3.cache_key())
    }

    fn cache_version(&self) -> Option<String> {
        join_versions(&[self.0.cache_version(), self.1.cache_version(), self.2.cache_version(), self.3.cache_version()])
    }
}

impl<K: Display, V: Display> CacheKey for BTreeMap<K, V> {
    fn cache_key(&self) -> String {
        let mut pairs: Vec<String> = self.iter().map(|(k, v)| format!("{k}={v}")).collect();
        pairs.sort();
        pairs.join("/")
    }
}

fn join_versions(parts: &[Option<String>]) -> Option<String> {
    let versions: Vec<&str> = parts.iter().filter_map(|v| v.as_deref()).filter(|v| !v.is_empty()).collect();
    (!versions.is_empty()).then(|| versions.join("/"))
}

pub(crate) fn join_cache_versions<S: AsRef<str>>(parts: &[S]) -> Option<String> {
    let versions: Vec<&str> = parts.iter().map(AsRef::as_ref).filter(|v| !v.is_empty()).collect();
    (!versions.is_empty()).then(|| versions.join("/"))
}

pub(crate) fn cache_id_from_env() -> Option<String> {
    std::env::var("NAILS_CACHE_ID")
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| std::env::var("RAILS_CACHE_ID").ok().filter(|s| !s.is_empty()))
        .or_else(|| std::env::var("RAILS_APP_VERSION").ok().filter(|s| !s.is_empty()))
}

/// `ActiveSupport::Cache.expand_cache_key(key, namespace = nil)`.
///
/// Prefixes optional `namespace` and `NAILS_CACHE_ID` / `RAILS_CACHE_ID` /
/// `RAILS_APP_VERSION` environment variables, then appends `key.cache_key_with_version()`.
pub fn expand_cache_key<K: CacheKey + ?Sized>(key: &K, namespace: Option<&str>) -> String {
    let mut expanded = match namespace {
        Some(ns) if !ns.is_empty() => format!("{ns}/"),
        _ => String::new(),
    };

    if let Some(prefix) = cache_id_from_env() {
        expanded.push_str(&prefix);
        expanded.push('/');
    }

    expanded.push_str(&key.cache_key_with_version());
    expanded
}

/// `ActiveSupport::Digest.hexdigest` (Rails 7+/8 default: first 32 hex chars of SHA-256).
pub fn digest_hexdigest(bytes: &[u8]) -> String {
    hex::encode(&Sha256::digest(bytes)[..16])
}

/// Expands, validates non-blank, and namespaces a cache key without truncating
/// (`ActiveSupport::Cache::Store#expand_and_namespace_key`).
pub fn expand_and_namespace_key<K: CacheKey + ?Sized>(key: &K, namespace: Option<&str>) -> Result<String> {
    let expanded = key.cache_key();
    if expanded.is_empty() {
        return Err(Error::Cache(CacheError::InvalidArgument("key cannot be blank".into())));
    }
    Ok(match namespace {
        Some(ns) if !ns.is_empty() => format!("{ns}:{expanded}"),
        _ => expanded,
    })
}

/// Expands, validates non-blank, namespaces, and truncates a cache key
/// (`ActiveSupport::Cache::Store#normalize_key`).
pub fn normalize_key<K: CacheKey + ?Sized>(key: &K, namespace: Option<&str>, max_key_size: Option<usize>) -> Result<String> {
    let namespaced = expand_and_namespace_key(key, namespace)?;
    Ok(truncate_key(namespaced, max_key_size))
}

/// Truncates `key` to at most `max_key_size` bytes by replacing the tail with
/// `:hash:<32-hex-char-digest>`, preserving valid UTF-8 boundaries.
pub fn truncate_key(key: String, max_key_size: Option<usize>) -> String {
    let Some(limit) = max_key_size else {
        return key;
    };
    if key.len() <= limit {
        return key;
    }
    let suffix = format!(":hash:{}", digest_hexdigest(key.as_bytes()));
    let end = key.floor_char_boundary(limit.saturating_sub(suffix.len()).min(key.len()));
    format!("{}{suffix}", &key[..end])
}

/// Truncates raw byte keys to at most `max_bytes` bytes (used by Solid Cache's
/// `max_key_bytesize = 1024`).
pub fn truncate_key_bytes(key: &[u8], max_bytes: usize) -> Vec<u8> {
    if key.len() <= max_bytes {
        return key.to_vec();
    }
    let suffix = format!(":hash:{}", digest_hexdigest(key));
    let truncate_at = max_bytes.saturating_sub(suffix.len());
    let mut out = Vec::with_capacity(truncate_at + suffix.len());
    out.extend_from_slice(&key[..truncate_at]);
    out.extend_from_slice(suffix.as_bytes());
    out
}

/// Resolves the version for a key (`options.version` overrides `key.cache_version()`).
pub fn normalize_version<K: CacheKey + ?Sized>(key: &K, override_version: Option<&str>) -> Option<String> {
    if let Some(v) = override_version { Some(v.to_string()) } else { key.cache_version() }
}

/// Splits `source` on unescaped top-level `|` alternations (ignoring `|` inside
/// `(...)` groups or `[...]` character classes).
fn split_top_level_alternation(source: &str) -> Vec<&str> {
    let bytes = source.as_bytes();
    let mut parts = Vec::new();
    let mut start = 0;
    let mut depth = 0usize;
    let mut in_class = false;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i += 1,
            b'[' if !in_class => in_class = true,
            b']' if in_class => in_class = false,
            b'(' if !in_class => depth += 1,
            b')' if !in_class => depth = depth.saturating_sub(1),
            b'|' if !in_class && depth == 0 => {
                parts.push(&source[start..i]);
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    parts.push(&source[start..]);
    parts
}

/// Adds the active namespace prefix to a regex pattern for `delete_matched`
/// (`ActiveSupport::Cache::Store#key_matcher`).
pub fn key_matcher(pattern: &Regex, namespace: Option<&str>) -> Result<Regex> {
    let Some(prefix) = namespace.filter(|s| !s.is_empty()) else {
        return Ok(pattern.clone());
    };
    let escaped = regex::escape(prefix);
    let branches: Vec<String> = split_top_level_alternation(pattern.as_str())
        .into_iter()
        .map(|branch| if let Some(stripped) = branch.strip_prefix('^') { format!("(?:{stripped})") } else { format!(".*(?:{branch})") })
        .collect();
    let combined = if branches.len() == 1 { format!("^{escaped}:{}", branches[0]) } else { format!("^{escaped}:(?:{})", branches.join("|")) };
    Regex::new(&combined).map_err(|e| Error::Cache(CacheError::InvalidArgument(format!("invalid cache key matcher regex: {e}"))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expands_slices_tuples_and_maps() {
        assert_eq!(["foo", "bar"].cache_key(), "foo/bar");
        assert_eq!(("posts", 42_i64, "comments").cache_key(), "posts/42/comments");
        let mut map = BTreeMap::new();
        map.insert("b", "2");
        map.insert("a", "1");
        assert_eq!(map.cache_key(), "a=1/b=2");
    }

    #[test]
    fn rejects_blank_key_and_truncates_long_keys() {
        assert!(normalize_key("", None, Some(250)).is_err());

        let long = "a".repeat(300);
        let truncated = normalize_key(&long, Some("ns"), Some(250)).unwrap();
        assert_eq!(truncated.len(), 250);
        assert!(truncated.starts_with("ns:aaa"));
        assert!(truncated.contains(":hash:"));
    }

    #[test]
    fn key_matcher_scopes_with_namespace() {
        let pat = Regex::new("^user_\\d+").unwrap();
        let scoped = key_matcher(&pat, Some("app")).unwrap();
        assert!(scoped.is_match("app:user_42"));
        assert!(!scoped.is_match("other:user_42"));

        let unanchored = Regex::new("foo").unwrap();
        let scoped2 = key_matcher(&unanchored, Some("ns")).unwrap();
        assert!(scoped2.is_match("ns:bar_foo_baz"));
        assert!(!scoped2.is_match("other:bar_foo_baz"));

        // Top-level alternation must not escape namespace scoping.
        let alt = Regex::new("posts|comments").unwrap();
        let scoped_alt = key_matcher(&alt, Some("app_a")).unwrap();
        assert!(scoped_alt.is_match("app_a:views/posts/1"));
        assert!(scoped_alt.is_match("app_a:views/comments/1"));
        assert!(!scoped_alt.is_match("app_b:views/comments/1"));

        let anchored_alt = Regex::new("^posts|comments").unwrap();
        let scoped_aalt = key_matcher(&anchored_alt, Some("app_a")).unwrap();
        assert!(scoped_aalt.is_match("app_a:posts/1"));
        assert!(scoped_aalt.is_match("app_a:views/comments/1"));
        assert!(!scoped_aalt.is_match("app_b:views/comments/1"));
    }
}
