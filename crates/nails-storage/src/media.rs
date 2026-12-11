//! Filenames (`ActiveStorage::Filename`), checksums (MD5 / SHA-256), and MIME
//! sniffing (magic bytes with `mime_guess` fallback).

use std::cmp::Ordering;
use std::fmt;
use std::path::Path;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use md5::{Digest as Md5Digest, Md5};
use nails::error::{Error, Result};
use nails::storage::StorageError;
use serde::{Deserialize, Serialize};
use sha2::Sha256;

/// Default streaming chunk size (5 MiB), matching Rails' `Service#default_chunk_size`.
pub const DEFAULT_CHUNK_SIZE: usize = 5 * 1024 * 1024;
pub const BINARY: &str = "application/octet-stream";

// -- Filename --------------------------------------------------------------

/// `ActiveStorage::Filename`: sanitized filename with extension helpers.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Filename(String);

impl Filename {
    pub fn new(filename: impl Into<String>) -> Self {
        Self(filename.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn base(&self) -> String {
        let ext = self.extension_with_delimiter();
        self.0.strip_suffix(&ext).unwrap_or(&self.0).to_string()
    }

    pub fn extension_with_delimiter(&self) -> String {
        Path::new(&self.0).extension().and_then(|e| e.to_str()).map_or_else(String::new, |e| format!(".{e}"))
    }

    pub fn extension_without_delimiter(&self) -> String {
        self.extension_with_delimiter().trim_start_matches('.').to_string()
    }

    /// Strips control/invalid characters and normalizes path separators (`ActiveStorage::Filename#sanitized`).
    pub fn sanitized(&self) -> String {
        let mut out = String::with_capacity(self.0.len());
        for ch in self.0.chars() {
            match ch {
                '\u{0000}'..='\u{001F}' | '\u{007F}'..='\u{009F}' | '\u{202E}' | '\u{202D}' => {}
                '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => out.push('-'),
                c => out.push(c),
            }
        }
        let trimmed = out.trim_matches('.');
        if trimmed.is_empty() { "file".into() } else { out }
    }
}

impl fmt::Display for Filename {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.sanitized())
    }
}

impl PartialEq for Filename {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}
impl Eq for Filename {}
impl PartialOrd for Filename {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Filename {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.to_lowercase().cmp(&other.0.to_lowercase())
    }
}
impl From<&str> for Filename {
    fn from(s: &str) -> Self {
        Self::new(s)
    }
}
impl From<String> for Filename {
    fn from(s: String) -> Self {
        Self::new(s)
    }
}

// -- Checksums -------------------------------------------------------------

/// Digest algorithm used for blob integrity verification.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DigestType {
    #[default]
    Md5,
    Sha256,
}

impl DigestType {
    pub fn parse(name: &str) -> Result<Self> {
        match name.to_ascii_lowercase().as_str() {
            "md5" => Ok(Self::Md5),
            "sha256" => Ok(Self::Sha256),
            other => Err(Error::Storage(StorageError::Integrity(format!("Digest type {other} is not supported")))),
        }
    }
}

pub fn md5_base64(bytes: &[u8]) -> String {
    STANDARD.encode(Md5::digest(bytes))
}

pub fn sha256_base64(bytes: &[u8]) -> String {
    STANDARD.encode(Sha256::digest(bytes))
}

pub fn compute_checksum(bytes: &[u8], kind: DigestType) -> String {
    match kind {
        DigestType::Md5 => md5_base64(bytes),
        DigestType::Sha256 => format!("sha256:{}", sha256_base64(bytes)),
    }
}

pub fn parse_checksum(checksum: &str) -> (DigestType, &str) {
    checksum.strip_prefix("sha256:").map_or((DigestType::Md5, checksum), |d| (DigestType::Sha256, d))
}

pub fn verify_checksum(bytes: &[u8], expected: &str) -> Result<()> {
    let mut hasher = ChecksumHasher::for_expected(expected);
    hasher.update(bytes);
    hasher.verify(expected)
}

/// Incremental checksum hasher (MD5 or SHA-256) so streaming downloads can verify
/// integrity without buffering the entire file in memory.
pub enum ChecksumHasher {
    Md5(Md5),
    Sha256(Sha256),
}

impl std::fmt::Debug for ChecksumHasher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Md5(_) => f.write_str("ChecksumHasher::Md5(..)"),
            Self::Sha256(_) => f.write_str("ChecksumHasher::Sha256(..)"),
        }
    }
}

impl ChecksumHasher {
    pub fn for_expected(expected: &str) -> Self {
        match parse_checksum(expected).0 {
            DigestType::Md5 => Self::Md5(Md5::new()),
            DigestType::Sha256 => Self::Sha256(Sha256::new()),
        }
    }

    pub fn update(&mut self, bytes: &[u8]) {
        match self {
            Self::Md5(h) => h.update(bytes),
            Self::Sha256(h) => h.update(bytes),
        }
    }

    pub fn verify(self, expected: &str) -> Result<()> {
        let (_, expected_digest) = parse_checksum(expected);
        let actual = match self {
            Self::Md5(h) => STANDARD.encode(h.finalize()),
            Self::Sha256(h) => STANDARD.encode(h.finalize()),
        };
        if actual != expected_digest {
            return Err(Error::Storage(StorageError::Integrity("Checksum verification failed".into())));
        }
        Ok(())
    }
}

/// Validates a client-supplied checksum string so it cannot inject HTTP/canonical headers.
pub fn is_valid_checksum(checksum: &str) -> bool {
    if checksum.is_empty() || checksum.len() > 128 {
        return false;
    }
    let digest = if let Some((algo, rest)) = checksum.split_once(':') {
        if !matches!(algo.to_ascii_lowercase().as_str(), "sha256" | "sha1" | "crc32" | "crc32c") {
            return false;
        }
        rest
    } else {
        checksum
    };
    !digest.is_empty() && digest.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/' | b'=' | b'-' | b'_'))
}

/// Validates a MIME content-type header value (no control characters, valid `type/subtype`).
pub fn is_valid_media_type(ct: &str) -> bool {
    if ct.is_empty() || ct.len() > 255 || ct.bytes().any(|b| b < 0x20 || b == 0x7F) {
        return false;
    }
    let essence = ct.split(';').next().unwrap_or("").trim();
    let Some((major, minor)) = essence.split_once('/') else {
        return false;
    };
    let token = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'+' | b'.' | b'_'));
    token(major) && token(minor)
}

/// Validates a custom metadata key so it is safe to interpolate into `x-amz-meta-*` / `x-goog-meta-*`.
pub fn is_valid_header_token(key: &str) -> bool {
    !key.is_empty() && key.len() <= 128 && key.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

/// Validates a header value against CR/LF/NUL/control injection.
pub fn is_safe_header_value(val: &str) -> bool {
    val.len() <= 4096 && !val.bytes().any(|b| b < 0x20 || b == 0x7F)
}

// -- MIME sniffing ---------------------------------------------------------

pub fn canonical_media_type(ct: &str) -> String {
    ct.split(';').next().unwrap_or(ct).trim().to_ascii_lowercase()
}

pub(crate) fn forcibly_serve_as_binary(content_type: Option<&str>, cfg: &crate::config::StorageConfig) -> bool {
    content_type.is_some_and(|ct| {
        let norm = canonical_media_type(ct);
        cfg.content_types_to_serve_as_binary.iter().any(|b| b == &norm)
    })
}

pub(crate) fn is_allowed_inline(content_type: Option<&str>, cfg: &crate::config::StorageConfig) -> bool {
    content_type.is_some_and(|ct| {
        let norm = canonical_media_type(ct);
        cfg.content_types_allowed_inline.iter().any(|a| a == &norm)
    })
}

pub(crate) fn content_type_for_serving(content_type: Option<&str>, cfg: &crate::config::StorageConfig) -> String {
    if forcibly_serve_as_binary(content_type, cfg) {
        cfg.binary_content_type.clone()
    } else {
        content_type.map(canonical_media_type).filter(|c| !c.is_empty()).unwrap_or_else(|| cfg.binary_content_type.clone())
    }
}

pub(crate) fn forced_disposition_for_serving(content_type: Option<&str>, cfg: &crate::config::StorageConfig) -> Option<nails::Disposition> {
    (forcibly_serve_as_binary(content_type, cfg) || !is_allowed_inline(content_type, cfg)).then_some(nails::Disposition::Attachment)
}

pub fn mime_for_extension(ext: &str) -> Option<String> {
    let clean = ext.trim_start_matches('.').to_ascii_lowercase();
    match clean.as_str() {
        "jpg" | "jpeg" => Some("image/jpeg".into()),
        "png" => Some("image/png".into()),
        "gif" => Some("image/gif".into()),
        "webp" => Some("image/webp".into()),
        "avif" => Some("image/avif".into()),
        "svg" => Some("image/svg+xml".into()),
        "ico" => Some("image/vnd.microsoft.icon".into()),
        "bmp" => Some("image/bmp".into()),
        "tif" | "tiff" => Some("image/tiff".into()),
        "pdf" => Some("application/pdf".into()),
        _ => mime_guess::from_ext(&clean).first().map(|m| m.essence_str().to_string()),
    }
}

pub fn mime_for_filename(filename: &str) -> Option<String> {
    Path::new(filename).extension().and_then(|e| e.to_str()).and_then(mime_for_extension)
}

pub fn extension_for_mime(ct: &str) -> Option<&'static str> {
    match canonical_media_type(ct).as_str() {
        "image/png" => Some("png"),
        "image/jpeg" => Some("jpg"),
        "image/gif" => Some("gif"),
        "image/webp" => Some("webp"),
        "image/bmp" => Some("bmp"),
        "image/tiff" => Some("tiff"),
        "image/avif" => Some("avif"),
        "image/svg+xml" => Some("svg"),
        "image/vnd.microsoft.icon" | "image/x-icon" => Some("ico"),
        "application/pdf" => Some("pdf"),
        "text/plain" => Some("txt"),
        "text/html" => Some("html"),
        "application/json" => Some("json"),
        _ => None,
    }
}

/// Identifies a blob's content type from magic bytes, falling back to declared
/// type or filename extension (matching Rails' `Marcel::MimeType.for`).
pub fn identify(bytes: &[u8], name: Option<&str>, declared_type: Option<&str>) -> String {
    if let Some(magic) = sniff_magic(bytes) {
        // Refine generic ZIP/XML containers using filename when available.
        if (magic == "application/zip" || magic == "application/xml")
            && let Some(from_name) = name.and_then(mime_for_filename)
        {
            return from_name;
        }
        return magic.to_string();
    }
    if let Some(decl) = declared_type.map(canonical_media_type).filter(|d| !d.is_empty() && d != BINARY) {
        return decl;
    }
    if let Some(from_name) = name.and_then(mime_for_filename) {
        return from_name;
    }
    if !bytes.is_empty() && is_likely_text(bytes) {
        return "text/plain".into();
    }
    BINARY.into()
}

fn sniff_magic(b: &[u8]) -> Option<&'static str> {
    if b.len() >= 8 && &b[..8] == b"\x89PNG\r\n\x1a\n" {
        return Some("image/png");
    }
    if b.len() >= 3 && b[..3] == [0xFF, 0xD8, 0xFF] {
        return Some("image/jpeg");
    }
    if b.len() >= 6 && (&b[..6] == b"GIF87a" || &b[..6] == b"GIF89a") {
        return Some("image/gif");
    }
    if b.len() >= 12 && &b[..4] == b"RIFF" && &b[8..12] == b"WEBP" {
        return Some("image/webp");
    }
    if b.len() >= 18
        && &b[..2] == b"BM"
        && b[6..10] == [0, 0, 0, 0]
        && matches!(u32::from_le_bytes([b[14], b[15], b[16], b[17]]), 12 | 40 | 52 | 56 | 108 | 124)
    {
        return Some("image/bmp");
    }
    if b.len() >= 4 && (&b[..4] == b"II*\0" || &b[..4] == b"MM\0*") {
        return Some("image/tiff");
    }
    if b.len() >= 4 && b[..4] == [0x00, 0x00, 0x01, 0x00] {
        return Some("image/vnd.microsoft.icon");
    }
    if b.len() >= 5 && &b[..5] == b"%PDF-" {
        return Some("application/pdf");
    }
    if b.len() >= 4 && &b[..4] == b"PK\x03\x04" {
        return Some("application/zip");
    }
    if b.len() >= 2 && b[..2] == [0x1F, 0x8B] {
        return Some("application/gzip");
    }
    if b.len() >= 12 && &b[4..8] == b"ftyp" {
        return match &b[8..12] {
            b"avif" | b"avis" => Some("image/avif"),
            b"heic" | b"heix" | b"hevc" | b"hevx" | b"mif1" | b"msf1" => Some("image/heic"),
            b"qt  " => Some("video/quicktime"),
            b"M4A " => Some("audio/mp4"),
            b"isom" | b"iso2" | b"mp41" | b"mp42" | b"avc1" | b"M4V " | b"dash" => Some("video/mp4"),
            _ => None,
        };
    }
    if b.len() >= 4 && b[..4] == [0x1A, 0x45, 0xDF, 0xA3] {
        return Some("video/webm");
    }
    if b.len() >= 12 && &b[..4] == b"RIFF" && &b[8..12] == b"WAVE" {
        return Some("audio/wav");
    }
    if b.len() >= 3 && &b[..3] == b"ID3" {
        return Some("audio/mpeg");
    }
    if b.len() >= 4 && &b[..4] == b"OggS" {
        return Some("audio/ogg");
    }
    if b.len() >= 4 && &b[..4] == b"fLaC" {
        return Some("audio/flac");
    }
    let slice = &b[..b.len().min(4096)];
    let head = match std::str::from_utf8(slice) {
        Ok(s) => s,
        Err(e) if e.error_len().is_none() => std::str::from_utf8(&slice[..e.valid_up_to()]).ok()?,
        Err(_) => return None,
    }
    .trim_start();
    let lower = head.to_ascii_lowercase();
    if lower.starts_with("<svg") || (lower.starts_with("<?xml") && lower.contains("<svg")) {
        return Some("image/svg+xml");
    }
    if lower.starts_with("<!doctype html") || lower.starts_with("<html") || lower.starts_with("<script") {
        return Some("text/html");
    }
    if lower.starts_with("<?xml") {
        return Some("application/xml");
    }
    None
}

fn is_likely_text(bytes: &[u8]) -> bool {
    let sample = &bytes[..bytes.len().min(512)];
    !sample.contains(&0) && std::str::from_utf8(sample).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    // Rails: ActiveStorage::Filename#base, #extension_with_delimiter, #sanitized, #<=>
    // https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Filename.html
    #[test]
    fn filename_parts_sanitization_and_ordering() {
        let f = Filename::new("racecar.jpg");
        assert_eq!(f.base(), "racecar");
        assert_eq!(f.extension_with_delimiter(), ".jpg");
        assert_eq!(f.extension_without_delimiter(), "jpg");

        let dirty = Filename::new("foo:bar/baz\\qux\0.txt");
        assert_eq!(dirty.sanitized(), "foo-bar-baz-qux.txt");
        assert!(Filename::new("alpha.txt") < Filename::new("Beta.txt"));
    }

    // Rails: ActiveStorage::Service#compute_checksum
    // https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Service.html
    #[test]
    fn computes_and_verifies_md5_and_sha256_checksums() {
        let md5 = compute_checksum(b"hello", DigestType::Md5);
        assert_eq!(md5, md5_base64(b"hello"));
        verify_checksum(b"hello", &md5).unwrap();
        assert!(verify_checksum(b"other", &md5).is_err());

        let sha = compute_checksum(b"hello", DigestType::Sha256);
        assert!(sha.starts_with("sha256:"));
        verify_checksum(b"hello", &sha).unwrap();
    }

    // Rails: ActiveStorage::Blob::Identifiable#identify_content_type
    // https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Blob/Identifiable.html
    #[test]
    fn identifies_magic_bytes_and_falls_back_to_extension_or_declared_type() {
        assert_eq!(identify(b"\x89PNG\r\n\x1a\nrest", Some("fake.txt"), Some("text/plain")), "image/png");
        assert_eq!(identify(b"%PDF-1.7", Some("doc.bin"), None), "application/pdf");
        assert_eq!(identify(b"<svg xmlns='http://www.w3.org/2000/svg'/>", None, None), "image/svg+xml");
        assert_eq!(identify(b"hello world", Some("readme.txt"), None), "text/plain");
        assert_eq!(identify(&[0x00, 0x01, 0x02], Some("unknown.notarealext"), None), BINARY);
        assert_eq!(identify(b"BM notes for release", Some("notes.txt"), None), "text/plain");
        assert_eq!(identify(b"\x00\x00\x00\x18ftypheic\x00\x00\x00\x00", Some("photo.heic"), None), "image/heic");
        assert_eq!(identify(b"\x00\x00\x00\x18ftypavif\x00\x00\x00\x00", Some("photo.avif"), None), "image/avif");
        assert_eq!(identify(b"\x00\x00\x00\x18ftypqt  \x00\x00\x00\x00", Some("clip.mov"), None), "video/quicktime");
        assert_eq!(identify(b"\x00\x00\x00\x18ftypM4A \x00\x00\x00\x00", Some("voice.m4a"), None), "audio/mp4");
        assert_eq!(identify(b"\x00\x00\x00\x18ftypisom\x00\x00\x00\x00", Some("clip.mp4"), None), "video/mp4");
    }

    #[test]
    fn sniffs_whitespace_padded_html_and_svg_and_validates_header_inputs() {
        let mut padded_html = vec![b' '; 600];
        padded_html.extend_from_slice(b"<html><body><script>alert(1)</script></body></html>");
        assert_eq!(identify(&padded_html, Some("innocent.txt"), Some("text/plain")), "text/html");

        let mut padded_script = vec![b'\n'; 512];
        padded_script.extend_from_slice(b"<script>alert(1)</script>");
        assert_eq!(identify(&padded_script, Some("note.txt"), Some("text/plain")), "text/html");

        let mut padded_svg = vec![b' '; 512];
        padded_svg.extend_from_slice(b"<svg xmlns='http://www.w3.org/2000/svg'/>");
        assert_eq!(identify(&padded_svg, Some("icon.txt"), Some("text/plain")), "image/svg+xml");

        assert!(is_valid_checksum("1B2M2Y8AsgTpgAmY7PhCfg=="));
        assert!(is_valid_checksum("sha256:47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU="));
        assert!(!is_valid_checksum("1B2M2Y8=\r\nx-amz-acl: public-read"));
        assert!(!is_valid_checksum(""));

        assert!(is_valid_media_type("image/png"));
        assert!(is_valid_media_type("text/plain; charset=utf-8"));
        assert!(!is_valid_media_type("text/plain\r\nX-Injected: 1"));
        assert!(!is_valid_media_type("not-a-media-type"));

        assert!(is_valid_header_token("author-id_1"));
        assert!(!is_valid_header_token("bad header"));
        assert!(!is_valid_header_token("bad\r\nheader"));
        assert!(is_safe_header_value("normal value 123"));
        assert!(!is_safe_header_value("bad\r\nvalue"));
        assert!(!is_safe_header_value("bad\0value"));

        let expected_sha = compute_checksum(b"streamed payload", DigestType::Sha256);
        let mut hasher = ChecksumHasher::for_expected(&expected_sha);
        hasher.update(b"streamed ");
        hasher.update(b"payload");
        hasher.verify(&expected_sha).unwrap();

        let cfg = crate::config::StorageConfig::default();
        assert_eq!(content_type_for_serving(Some("TEXT/HTML; charset=utf-8"), &cfg), "application/octet-stream");
        assert_eq!(forced_disposition_for_serving(Some("TEXT/HTML; charset=utf-8"), &cfg), Some(nails::Disposition::Attachment));
        assert_eq!(content_type_for_serving(Some("IMAGE/PNG"), &cfg), "image/png");
        assert_eq!(forced_disposition_for_serving(Some("IMAGE/PNG"), &cfg), None);
    }
}
