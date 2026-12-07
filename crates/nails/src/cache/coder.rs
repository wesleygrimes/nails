//! Cache entry coder and compressor (`ActiveSupport::Cache::Coder`).
//!
//! Uses Rails 7.1+'s binary header layout:
//! `SIGNATURE ("\x00\x11")` + `type (u8)` + `expires_at (f64 LE)` +
//! `version_length (i32 LE)` + `version` + `payload`.

use std::io::{Read, Write};
use std::sync::Arc;

use flate2::Compression;
use flate2::read::ZlibDecoder;
use flate2::write::ZlibEncoder;

use crate::cache::CacheError;
use crate::cache::entry::{Entry, EntryPayload};
use crate::error::{Error, Result};

const SIGNATURE: &[u8; 2] = b"\x00\x11";
const OBJECT_DUMP_TYPE: u8 = 0x01;
const UTF8_STRING_TYPE: u8 = 0x02;
const BINARY_STRING_TYPE: u8 = 0x03;
const COMPRESSED_FLAG: u8 = 0x80;

/// Header bytes after `SIGNATURE`: 1 (`type`) + 8 (`expires_at`) + 4 (`version_length`) = 13.
const HEADER_LEN: usize = 1 + 8 + 4;
const PACKED_VERSION_INDEX: usize = SIGNATURE.len() + HEADER_LEN;

/// Pluggable payload compressor (`compressor:` option on `ActiveSupport::Cache::Store`).
pub trait Compressor: Send + Sync {
    fn deflate(&self, input: &[u8]) -> Result<Vec<u8>>;
    fn inflate(&self, input: &[u8]) -> Result<Vec<u8>>;
}

/// Default Zlib compressor (matches Ruby's `Zlib.deflate` / `Zlib.inflate`).
#[derive(Clone, Copy, Debug, Default)]
pub struct ZlibCompressor;

impl Compressor for ZlibCompressor {
    fn deflate(&self, input: &[u8]) -> Result<Vec<u8>> {
        let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(input).map_err(|e| Error::Cache(CacheError::Serialization(format!("Zlib deflate error: {e}"))))?;
        encoder.finish().map_err(|e| Error::Cache(CacheError::Serialization(format!("Zlib deflate finish error: {e}"))))
    }

    fn inflate(&self, input: &[u8]) -> Result<Vec<u8>> {
        let mut decoder = ZlibDecoder::new(input);
        let mut out = Vec::new();
        decoder.read_to_end(&mut out).map_err(|e| Error::Cache(CacheError::Deserialization(format!("Zlib::Error: {e}"))))?;
        Ok(out)
    }
}

/// Encodes and decodes [`Entry`] instances to/from wire bytes (`ActiveSupport::Cache::Coder`).
pub trait Coder: Send + Sync {
    fn dump(&self, entry: &Entry) -> Result<Vec<u8>>;
    fn dump_compressed(&self, entry: &Entry, threshold: usize) -> Result<Vec<u8>> {
        let _ = threshold;
        self.dump(entry)
    }
    fn load(&self, dumped: &[u8]) -> Result<Option<Entry>>;
    fn supports_compression(&self) -> bool {
        true
    }
}

/// Default Rails-format coder with optional [`Compressor`].
pub struct DefaultCoder {
    compressor: Option<Arc<dyn Compressor>>,
}

impl Default for DefaultCoder {
    fn default() -> Self {
        Self { compressor: Some(Arc::new(ZlibCompressor)) }
    }
}

impl DefaultCoder {
    pub fn new(compressor: Option<Arc<dyn Compressor>>) -> Self {
        Self { compressor }
    }

    fn try_compress(&self, bytes: &[u8], threshold: usize) -> Option<Vec<u8>> {
        let compressor = self.compressor.as_ref()?;
        if bytes.len() < threshold {
            return None;
        }
        let compressed = compressor.deflate(bytes).ok()?;
        (compressed.len() < bytes.len()).then_some(compressed)
    }
}

impl Coder for DefaultCoder {
    fn dump(&self, entry: &Entry) -> Result<Vec<u8>> {
        self.dump_compressed(entry, usize::MAX)
    }

    fn dump_compressed(&self, entry: &Entry, threshold: usize) -> Result<Vec<u8>> {
        let (mut type_byte, raw_bytes) = match entry.payload() {
            EntryPayload::Utf8(s) => (UTF8_STRING_TYPE, s.as_bytes()),
            EntryPayload::Binary(b) => (BINARY_STRING_TYPE, b.as_slice()),
            EntryPayload::Serialized(b) => (OBJECT_DUMP_TYPE, b.as_slice()),
        };

        let compressed_buf = self.try_compress(raw_bytes, threshold);
        let payload = if let Some(ref c) = compressed_buf {
            type_byte |= COMPRESSED_FLAG;
            c.as_slice()
        } else {
            raw_bytes
        };

        let expires_at = entry.expires_at().unwrap_or(-1.0);
        let (version_bytes, version_len): (&[u8], i32) = match entry.version() {
            Some(v) => (v.as_bytes(), i32::try_from(v.len()).map_err(|_| Error::Cache(CacheError::Serialization("cache version too long".into())))?),
            None => (&[], -1),
        };

        let mut out = Vec::with_capacity(PACKED_VERSION_INDEX + version_bytes.len() + payload.len());
        out.extend_from_slice(SIGNATURE);
        out.push(type_byte);
        out.extend_from_slice(&expires_at.to_le_bytes());
        out.extend_from_slice(&version_len.to_le_bytes());
        out.extend_from_slice(version_bytes);
        out.extend_from_slice(payload);
        Ok(out)
    }

    fn load(&self, dumped: &[u8]) -> Result<Option<Entry>> {
        if dumped.len() < PACKED_VERSION_INDEX || &dumped[..2] != SIGNATURE {
            return Ok(Some(Entry::from_raw_bytes(dumped.to_vec(), None, None)));
        }

        let raw_type = dumped[2];
        let expires_at = f64::from_le_bytes(dumped[3..11].try_into().expect("8 bytes"));
        let version_len = i32::from_le_bytes(dumped[11..15].try_into().expect("4 bytes"));

        let (version, payload_start) = if version_len < 0 {
            (None, PACKED_VERSION_INDEX)
        } else {
            let vlen = usize::try_from(version_len).unwrap_or(0);
            let end = PACKED_VERSION_INDEX + vlen;
            if end > dumped.len() {
                return Err(Error::Cache(CacheError::Deserialization("truncated cache entry version".into())));
            }
            let ver = std::str::from_utf8(&dumped[PACKED_VERSION_INDEX..end])
                .map_err(|e| Error::Cache(CacheError::Deserialization(format!("invalid UTF-8 version: {e}"))))?
                .to_string();
            (Some(ver), end)
        };

        let compressed = (raw_type & COMPRESSED_FLAG) != 0;
        let base_type = raw_type & !COMPRESSED_FLAG;
        let raw_payload = &dumped[payload_start..];

        let inflated = if compressed {
            let compressor = self.compressor.as_deref().unwrap_or(&ZlibCompressor);
            compressor.inflate(raw_payload)?
        } else {
            raw_payload.to_vec()
        };

        let payload = match base_type {
            OBJECT_DUMP_TYPE => EntryPayload::Serialized(inflated),
            UTF8_STRING_TYPE => {
                let text = String::from_utf8(inflated).map_err(|e| Error::Cache(CacheError::Deserialization(format!("invalid UTF-8 string entry: {e}"))))?;
                EntryPayload::Utf8(text)
            }
            BINARY_STRING_TYPE => EntryPayload::Binary(inflated),
            other => {
                return Err(Error::Cache(CacheError::Deserialization(format!("unknown cache entry type byte: 0x{other:02x}"))));
            }
        };

        Ok(Some(Entry::new(payload, None, (expires_at >= 0.0).then_some(expires_at), version)))
    }
}

/// Passthrough coder (`coder: nil` in Rails) that writes raw payload bytes without headers.
#[derive(Clone, Copy, Debug, Default)]
pub struct PassthroughCoder;

impl Coder for PassthroughCoder {
    fn dump(&self, entry: &Entry) -> Result<Vec<u8>> {
        Ok(entry.raw_bytes().to_vec())
    }

    fn load(&self, dumped: &[u8]) -> Result<Option<Entry>> {
        Ok(Some(Entry::from_raw_bytes(dumped.to_vec(), None, None)))
    }

    fn supports_compression(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_serialized_utf8_binary_and_compressed_entries() {
        let coder = DefaultCoder::default();

        let utf8 = Entry::new(EntryPayload::Utf8("hello".into()), None, Some(1_700_000_000.5), Some("v1".into()));
        let bytes = coder.dump(&utf8).unwrap();
        assert_eq!(&bytes[..2], SIGNATURE);
        assert_eq!(coder.load(&bytes).unwrap().unwrap(), utf8);

        let big = Entry::from_serialized(b"abcdef0123456789".repeat(200), None, Some("v2".into()));
        let compressed = coder.dump_compressed(&big, 1024).unwrap();
        assert_ne!(compressed[2] & COMPRESSED_FLAG, 0);
        assert!(compressed.len() < big.bytesize());
        assert_eq!(coder.load(&compressed).unwrap().unwrap(), big);

        // Unrecognized payloads decode as raw entries (matching Rails fallback).
        let raw = coder.load(b"plain-counter-42").unwrap().unwrap();
        assert_eq!(raw.payload(), &EntryPayload::Binary(b"plain-counter-42".to_vec()));
    }
}
