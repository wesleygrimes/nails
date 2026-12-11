//! Cache entries (`ActiveSupport::Cache::Entry`): value, optional expiration,
//! and optional version.

use crate::DateTime;

/// Payload stored inside an [`Entry`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EntryPayload {
    /// JSON-serialized typed value.
    Serialized(Vec<u8>),
    /// Raw UTF-8 string stored without extra serializer quoting.
    Utf8(String),
    /// Raw binary bytes (`raw: true` / binary values).
    Binary(Vec<u8>),
}

impl EntryPayload {
    pub fn bytesize(&self) -> usize {
        self.as_bytes().len()
    }

    pub fn as_bytes(&self) -> &[u8] {
        match self {
            EntryPayload::Serialized(b) | EntryPayload::Binary(b) => b.as_slice(),
            EntryPayload::Utf8(s) => s.as_bytes(),
        }
    }
}

/// A single cache entry (`ActiveSupport::Cache::Entry`).
#[derive(Clone, Debug, PartialEq)]
pub struct Entry {
    pub(crate) payload: EntryPayload,
    pub(crate) version: Option<String>,
    pub(crate) expires_at: Option<f64>,
}

impl Entry {
    pub fn new(payload: EntryPayload, expires_in_secs: Option<f64>, expires_at: Option<f64>, version: Option<String>) -> Self {
        let computed_expires_at = expires_at.or_else(|| expires_in_secs.map(|ttl| now_timestamp() + ttl));
        Self { payload, version, expires_at: computed_expires_at }
    }

    pub fn from_serialized(bytes: Vec<u8>, expires_in_secs: Option<f64>, version: Option<String>) -> Self {
        Self::new(EntryPayload::Serialized(bytes), expires_in_secs, None, version)
    }

    pub fn from_raw_bytes(bytes: Vec<u8>, expires_in_secs: Option<f64>, version: Option<String>) -> Self {
        Self::new(EntryPayload::Binary(bytes), expires_in_secs, None, version)
    }

    pub fn from_utf8(text: String, expires_in_secs: Option<f64>, version: Option<String>) -> Self {
        Self::new(EntryPayload::Utf8(text), expires_in_secs, None, version)
    }

    pub fn payload(&self) -> &EntryPayload {
        &self.payload
    }

    pub fn into_payload(self) -> EntryPayload {
        self.payload
    }

    pub fn version(&self) -> Option<&str> {
        self.version.as_deref()
    }

    /// Returns `true` if both the entry and requested version are present and differ.
    pub fn mismatched(&self, version: Option<&str>) -> bool {
        matches!((self.version.as_deref(), version), (Some(a), Some(b)) if a != b)
    }

    /// Returns `true` if the entry has an expiration timestamp at or before `nails::now()`.
    pub fn is_expired(&self) -> bool {
        self.expires_at.is_some_and(|exp| exp <= now_timestamp())
    }

    pub fn expires_at(&self) -> Option<f64> {
        self.expires_at
    }

    pub fn set_expires_at(&mut self, value: Option<f64>) {
        self.expires_at = value;
    }

    pub fn bytesize(&self) -> usize {
        self.payload.bytesize()
    }

    pub fn raw_bytes(&self) -> &[u8] {
        self.payload.as_bytes()
    }

    /// Parses the entry payload as a base-10 integer (for `increment`/`decrement`).
    pub fn value_as_i64(&self) -> crate::error::Result<i64> {
        let s = std::str::from_utf8(self.payload.as_bytes())
            .map_err(|e| crate::error::Error::Cache(crate::cache::CacheError::Deserialization(format!("invalid counter UTF-8: {e}"))))?;
        s.trim()
            .trim_matches('"')
            .parse::<i64>()
            .map_err(|e| crate::error::Error::Cache(crate::cache::CacheError::Deserialization(format!("counter value is not an integer: {e}"))))
    }
}

/// Current clock time as fractional Unix seconds, honoring `nails::testing::travel*`.
pub fn now_timestamp() -> f64 {
    datetime_to_timestamp(crate::now())
}

pub fn datetime_to_timestamp(dt: DateTime) -> f64 {
    let ts = jiff::tz::Offset::UTC.to_timestamp(dt).unwrap_or(jiff::Timestamp::UNIX_EPOCH);
    ts.as_second() as f64 + f64::from(ts.subsec_nanosecond()) / 1_000_000_000.0
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn expires_and_mismatches_versions() {
        crate::testing::freeze_time(|| {
            let entry = Entry::from_utf8("hello".into(), Some(10.0), Some("v1".into()));
            assert!(!entry.is_expired());
            assert!(!entry.mismatched(None));
            assert!(!entry.mismatched(Some("v1")));
            assert!(entry.mismatched(Some("v2")));

            crate::testing::travel(Duration::from_secs(11), || {
                assert!(entry.is_expired());
            });
        });
    }
}
