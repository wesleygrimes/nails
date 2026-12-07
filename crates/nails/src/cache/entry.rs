//! Cache entries (`ActiveSupport::Cache::Entry`): value, optional expiration,
//! optional version, and compression support.

use std::io::{Read, Write};

use flate2::Compression;
use flate2::read::ZlibDecoder;
use flate2::write::ZlibEncoder;

use crate::DateTime;
use crate::cache::CacheError;
use crate::error::{Error, Result};

/// The underlying payload stored inside an [`Entry`].
#[derive(Clone, Debug, PartialEq)]
pub enum EntryPayload {
    /// Serialized object payload (JSON by default, or custom serializer output).
    Serialized(Vec<u8>),
    /// Raw UTF-8 string stored without extra serializer quoting.
    Utf8(String),
    /// Raw binary bytes (`raw: true` / binary values).
    Binary(Vec<u8>),
    /// Compressed bytes (with original payload kind retained for decompression).
    Compressed { original_kind: PayloadKind, data: Vec<u8> },
}

/// Discriminator for uncompressed payload representation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PayloadKind {
    Serialized,
    Utf8,
    Binary,
}

impl EntryPayload {
    pub fn kind(&self) -> PayloadKind {
        match self {
            EntryPayload::Serialized(_) => PayloadKind::Serialized,
            EntryPayload::Utf8(_) => PayloadKind::Utf8,
            EntryPayload::Binary(_) => PayloadKind::Binary,
            EntryPayload::Compressed { original_kind, .. } => *original_kind,
        }
    }

    pub fn is_compressed(&self) -> bool {
        matches!(self, EntryPayload::Compressed { .. })
    }

    pub fn bytesize(&self) -> usize {
        match self {
            EntryPayload::Serialized(b) | EntryPayload::Binary(b) | EntryPayload::Compressed { data: b, .. } => b.len(),
            EntryPayload::Utf8(s) => s.len(),
        }
    }

    pub fn as_bytes(&self) -> &[u8] {
        match self {
            EntryPayload::Serialized(b) | EntryPayload::Binary(b) | EntryPayload::Compressed { data: b, .. } => b.as_slice(),
            EntryPayload::Utf8(s) => s.as_bytes(),
        }
    }

    pub fn into_uncompressed(self) -> Result<EntryPayload> {
        match self {
            EntryPayload::Compressed { original_kind, data } => {
                let mut decoder = ZlibDecoder::new(data.as_slice());
                let mut out = Vec::new();
                decoder.read_to_end(&mut out).map_err(|e| Error::Cache(CacheError::Deserialization(format!("Zlib::Error: {e}"))))?;
                match original_kind {
                    PayloadKind::Serialized => Ok(EntryPayload::Serialized(out)),
                    PayloadKind::Binary => Ok(EntryPayload::Binary(out)),
                    PayloadKind::Utf8 => {
                        let s = String::from_utf8(out).map_err(|e| Error::Cache(CacheError::Deserialization(format!("invalid UTF-8: {e}"))))?;
                        Ok(EntryPayload::Utf8(s))
                    }
                }
            }
            other => Ok(other),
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

    /// Returns `true` if both the entry and requested version are present and differ
    /// (`ActiveSupport::Cache::Entry#mismatched?`).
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

    pub fn is_compressed(&self) -> bool {
        self.payload.is_compressed()
    }

    /// Returns a compressed copy if uncompressed bytes exceed `compress_threshold`
    /// and Zlib compression actually shrinks the payload (`Entry#compressed`).
    pub fn compressed(self, compress_threshold: usize) -> Self {
        if self.is_compressed() {
            return self;
        }
        let kind = self.payload.kind();
        let raw = self.payload.as_bytes();
        if raw.len() < compress_threshold {
            return self;
        }
        let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
        if encoder.write_all(raw).is_err() {
            return self;
        }
        let Ok(compressed) = encoder.finish() else {
            return self;
        };
        if compressed.len() < raw.len() {
            Self { payload: EntryPayload::Compressed { original_kind: kind, data: compressed }, version: self.version, expires_at: self.expires_at }
        } else {
            self
        }
    }

    /// Decompresses the payload if needed and returns the raw value bytes.
    pub fn value_bytes(&self) -> Result<Vec<u8>> {
        match &self.payload {
            EntryPayload::Serialized(b) | EntryPayload::Binary(b) => Ok(b.clone()),
            EntryPayload::Utf8(s) => Ok(s.as_bytes().to_vec()),
            EntryPayload::Compressed { .. } => Ok(self.payload.clone().into_uncompressed()?.as_bytes().to_vec()),
        }
    }

    /// Interprets the entry's value as an integer counter (used by `increment` / `decrement`
    /// / `read_counter`).
    pub fn value_as_i64(&self) -> Result<i64> {
        let bytes = self.value_bytes()?;
        let s = std::str::from_utf8(&bytes).map_err(|e| Error::Cache(CacheError::Deserialization(format!("counter value is not UTF-8: {e}"))))?;
        let trimmed = s.trim();
        if let Ok(n) = trimmed.parse::<i64>() {
            return Ok(n);
        }
        // JSON-serialized integer or quoted numeric string (e.g. `"42"`).
        if let Ok(val) = serde_json::from_str::<serde_json::Value>(trimmed) {
            if let Some(n) = val.as_i64() {
                return Ok(n);
            }
            if let Some(s) = val.as_str()
                && let Ok(n) = s.trim().parse::<i64>()
            {
                return Ok(n);
            }
        }
        Ok(0)
    }
}

/// Current UTC timestamp in fractional seconds, honouring `nails::testing::travel_to`.
pub fn now_timestamp() -> f64 {
    datetime_to_timestamp(crate::now())
}

pub fn datetime_to_timestamp(dt: DateTime) -> f64 {
    let utc = dt.and_utc();
    utc.timestamp() as f64 + f64::from(utc.timestamp_subsec_micros()) / 1_000_000.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expires_and_mismatches_correctly() {
        let mut entry = Entry::from_utf8("hello".into(), Some(10.0), Some("v1".into()));
        assert!(!entry.is_expired());
        assert!(!entry.mismatched(None));
        assert!(!entry.mismatched(Some("v1")));
        assert!(entry.mismatched(Some("v2")));

        entry.set_expires_at(Some(now_timestamp() - 1.0));
        assert!(entry.is_expired());
    }

    #[test]
    fn compresses_above_threshold_when_smaller() {
        let big = "a".repeat(2048);
        let entry = Entry::from_utf8(big.clone(), None, None).compressed(1024);
        assert!(entry.is_compressed());
        assert!(entry.bytesize() < 2048);
        assert_eq!(entry.value_bytes().unwrap(), big.as_bytes());
    }
}
