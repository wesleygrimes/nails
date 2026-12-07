//! Cache entry coder, serializer, and compressor (`ActiveSupport::Cache::Coder`).
//!
//! Uses Rails 7.1+'s exact binary header layout:
//! `SIGNATURE ("\x00\x11")` + `type (u8)` + `expires_at (f64 LE)` +
//! `version_length (i32 LE)` + `version` + `payload`.

use std::io::{Read, Write};
use std::sync::Arc;

use flate2::Compression;
use flate2::read::ZlibDecoder;
use flate2::write::ZlibEncoder;

use crate::cache::CacheError;
use crate::cache::entry::{Entry, EntryPayload, PayloadKind};
use crate::error::{Error, Result};

const SIGNATURE: &[u8; 2] = b"\x00\x11";
const OBJECT_DUMP_TYPE: u8 = 0x01;
const UTF8_STRING_TYPE: u8 = 0x02;
const BINARY_STRING_TYPE: u8 = 0x03;
const COMPRESSED_FLAG: u8 = 0x80;

/// Header bytes after `SIGNATURE`: 1 (`type`) + 8 (`expires_at`) + 4 (`version_length`) = 13.
const HEADER_LEN: usize = 1 + 8 + 4;
const PACKED_VERSION_INDEX: usize = SIGNATURE.len() + HEADER_LEN;

/// Pluggable value serializer (`serializer:` option on `ActiveSupport::Cache::Store`).
pub trait Serializer: Send + Sync {
    fn dump(&self, payload: &[u8]) -> Result<Vec<u8>>;
    fn load(&self, dumped: &[u8]) -> Result<Vec<u8>>;
}

/// Default pass-through JSON serializer (values are already JSON-encoded bytes).
#[derive(Clone, Copy, Debug, Default)]
pub struct JsonSerializer;

impl Serializer for JsonSerializer {
    fn dump(&self, payload: &[u8]) -> Result<Vec<u8>> {
        Ok(payload.to_vec())
    }

    fn load(&self, dumped: &[u8]) -> Result<Vec<u8>> {
        Ok(dumped.to_vec())
    }
}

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

/// Default Rails-format coder combining a [`Serializer`] and optional [`Compressor`].
pub struct DefaultCoder {
    serializer: Arc<dyn Serializer>,
    compressor: Option<Arc<dyn Compressor>>,
}

impl DefaultCoder {
    pub fn new(serializer: Arc<dyn Serializer>, compressor: Option<Arc<dyn Compressor>>) -> Self {
        Self { serializer, compressor }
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
        let uncompressed_payload = match entry.payload() {
            EntryPayload::Compressed { .. } => entry.payload().clone().into_uncompressed()?,
            other => other.clone(),
        };

        let (mut type_byte, mut payload) = match uncompressed_payload {
            EntryPayload::Utf8(s) => (UTF8_STRING_TYPE, s.into_bytes()),
            EntryPayload::Binary(b) => (BINARY_STRING_TYPE, b),
            EntryPayload::Serialized(b) => (OBJECT_DUMP_TYPE, self.serializer.dump(&b)?),
            EntryPayload::Compressed { .. } => unreachable!("already decompressed"),
        };

        if let Some(compressed) = self.try_compress(&payload, threshold) {
            payload = compressed;
            type_byte |= COMPRESSED_FLAG;
        }

        let expires_at = entry.expires_at().unwrap_or(-1.0);
        let version_bytes = entry.version().map(str::as_bytes);
        let version_len: i32 = match version_bytes {
            Some(v) => i32::try_from(v.len()).map_err(|_| Error::Cache(CacheError::Serialization("cache version exceeds i32::MAX bytes".into())))?,
            None => -1,
        };

        let mut out = Vec::with_capacity(PACKED_VERSION_INDEX + version_bytes.map_or(0, <[u8]>::len) + payload.len());
        out.extend_from_slice(SIGNATURE);
        out.push(type_byte);
        out.extend_from_slice(&expires_at.to_le_bytes());
        out.extend_from_slice(&version_len.to_le_bytes());
        if let Some(v) = version_bytes {
            out.extend_from_slice(v);
        }
        out.extend_from_slice(&payload);
        Ok(out)
    }

    fn load(&self, dumped: &[u8]) -> Result<Option<Entry>> {
        if dumped.len() < PACKED_VERSION_INDEX || &dumped[..SIGNATURE.len()] != SIGNATURE {
            return Ok(None);
        }

        let type_byte = dumped[SIGNATURE.len()];
        let expires_at_raw = f64::from_le_bytes(dumped[SIGNATURE.len() + 1..SIGNATURE.len() + 9].try_into().expect("8 bytes"));
        let version_len = i32::from_le_bytes(dumped[SIGNATURE.len() + 9..PACKED_VERSION_INDEX].try_into().expect("4 bytes"));

        let expires_at = (expires_at_raw >= 0.0).then_some(expires_at_raw);

        let (version, payload_start) = if version_len >= 0 {
            let vlen = version_len as usize;
            let end = PACKED_VERSION_INDEX.saturating_add(vlen);
            if end > dumped.len() {
                return Err(Error::Cache(CacheError::Deserialization("truncated cache entry version".into())));
            }
            let version_str = std::str::from_utf8(&dumped[PACKED_VERSION_INDEX..end])
                .map_err(|e| Error::Cache(CacheError::Deserialization(format!("invalid cache version UTF-8: {e}"))))?
                .to_string();
            (Some(version_str), end)
        } else {
            (None, PACKED_VERSION_INDEX)
        };

        let raw_payload = &dumped[payload_start..];
        let is_compressed = (type_byte & COMPRESSED_FLAG) != 0;
        let base_type = type_byte & !COMPRESSED_FLAG;

        let decompressed = if is_compressed {
            let compressor = self
                .compressor
                .as_ref()
                .ok_or_else(|| Error::Cache(CacheError::Deserialization("compressed cache entry cannot be inflated without a compressor".into())))?;
            compressor.inflate(raw_payload)?
        } else {
            raw_payload.to_vec()
        };

        let payload = match base_type {
            OBJECT_DUMP_TYPE => EntryPayload::Serialized(self.serializer.load(&decompressed)?),
            UTF8_STRING_TYPE => {
                let s = String::from_utf8(decompressed).map_err(|e| Error::Cache(CacheError::Deserialization(format!("invalid UTF-8 cache value: {e}"))))?;
                EntryPayload::Utf8(s)
            }
            BINARY_STRING_TYPE => EntryPayload::Binary(decompressed),
            other => {
                return Err(Error::Cache(CacheError::Deserialization(format!("unrecognized cache entry type byte 0x{other:02x}"))));
            }
        };

        Ok(Some(Entry::new(payload, None, expires_at, version)))
    }
}

/// Minimal framing coder (`coder: nil` / `SerializerWithFallback[:passthrough]`)
/// that skips serializer & compressor overhead while keeping expiration and version.
#[derive(Clone, Copy, Debug, Default)]
pub struct PassthroughCoder;

impl Coder for PassthroughCoder {
    fn dump(&self, entry: &Entry) -> Result<Vec<u8>> {
        DefaultCoder::new(Arc::new(JsonSerializer), None).dump(entry)
    }

    fn dump_compressed(&self, entry: &Entry, threshold: usize) -> Result<Vec<u8>> {
        let compressed = entry.clone().compressed(threshold);
        let type_byte = match compressed.payload() {
            EntryPayload::Serialized(_) => OBJECT_DUMP_TYPE,
            EntryPayload::Utf8(_) => UTF8_STRING_TYPE,
            EntryPayload::Binary(_) => BINARY_STRING_TYPE,
            EntryPayload::Compressed { original_kind, .. } => {
                let base = match original_kind {
                    PayloadKind::Serialized => OBJECT_DUMP_TYPE,
                    PayloadKind::Utf8 => UTF8_STRING_TYPE,
                    PayloadKind::Binary => BINARY_STRING_TYPE,
                };
                base | COMPRESSED_FLAG
            }
        };
        let expires_at = compressed.expires_at().unwrap_or(-1.0);
        let version_bytes = compressed.version().map(str::as_bytes);
        let version_len: i32 = match version_bytes {
            Some(v) => i32::try_from(v.len()).map_err(|_| Error::Cache(CacheError::Serialization("cache version exceeds i32::MAX bytes".into())))?,
            None => -1,
        };
        let payload = compressed.payload().as_bytes();
        let mut out = Vec::with_capacity(PACKED_VERSION_INDEX + version_bytes.map_or(0, <[u8]>::len) + payload.len());
        out.extend_from_slice(SIGNATURE);
        out.push(type_byte);
        out.extend_from_slice(&expires_at.to_le_bytes());
        out.extend_from_slice(&version_len.to_le_bytes());
        if let Some(v) = version_bytes {
            out.extend_from_slice(v);
        }
        out.extend_from_slice(payload);
        Ok(out)
    }

    fn load(&self, dumped: &[u8]) -> Result<Option<Entry>> {
        DefaultCoder::new(Arc::new(JsonSerializer), Some(Arc::new(ZlibCompressor))).load(dumped)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_uncompressed_and_compressed_entries() {
        let coder = DefaultCoder::new(Arc::new(JsonSerializer), Some(Arc::new(ZlibCompressor)));

        let entry = Entry::from_serialized(br#"{"id":1}"#.to_vec(), Some(60.0), Some("v2".into()));
        let bytes = coder.dump_compressed(&entry, 1024).unwrap();
        assert_eq!(&bytes[..2], SIGNATURE);
        assert_eq!(bytes[2] & COMPRESSED_FLAG, 0);
        let loaded = coder.load(&bytes).unwrap().unwrap();
        assert_eq!(loaded.version(), Some("v2"));
        assert_eq!(loaded.value_bytes().unwrap(), br#"{"id":1}"#);
        assert!(loaded.expires_at().is_some());

        let big = Entry::from_utf8("x".repeat(4096), None, None);
        let compressed = coder.dump_compressed(&big, 1024).unwrap();
        assert_ne!(compressed[2] & COMPRESSED_FLAG, 0);
        assert!(compressed.len() < 200);
        let loaded_big = coder.load(&compressed).unwrap().unwrap();
        assert_eq!(loaded_big.value_bytes().unwrap(), "x".repeat(4096).as_bytes());
    }

    #[test]
    fn returns_none_on_missing_signature_and_err_on_corrupt_compressed_payload() {
        let coder = DefaultCoder::new(Arc::new(JsonSerializer), Some(Arc::new(ZlibCompressor)));
        assert!(coder.load(b"not a cache entry").unwrap().is_none());

        let mut bad = Vec::new();
        bad.extend_from_slice(SIGNATURE);
        bad.push(OBJECT_DUMP_TYPE | COMPRESSED_FLAG);
        bad.extend_from_slice(&(-1.0_f64).to_le_bytes());
        bad.extend_from_slice(&(-1_i32).to_le_bytes());
        bad.extend_from_slice(b"corrupt zlib data");
        assert!(coder.load(&bad).is_err());
    }
}
