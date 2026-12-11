//! Checksum computation matching `ActiveStorage::Service#compute_checksum`
//! (Base64-encoded MD5 by default, or SHA-256 for S3 `default_digest_type: :sha256`).

use std::io::Read;
use std::path::Path;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use md5::{Digest as Md5Digest, Md5};
use nails::error::{Error, Result};
use nails::storage::StorageError;
use sha2::Sha256;

/// Default streaming chunk size (5 MiB), matching Rails' `Service#default_chunk_size`.
pub const DEFAULT_CHUNK_SIZE: usize = 5 * 1024 * 1024;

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

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Md5 => "md5",
            Self::Sha256 => "sha256",
        }
    }
}

/// Computes a Base64-encoded MD5 checksum of `bytes`.
pub fn md5_base64(bytes: &[u8]) -> String {
    let digest = Md5::digest(bytes);
    STANDARD.encode(digest)
}

/// Computes a Base64-encoded SHA-256 checksum of `bytes`.
pub fn sha256_base64(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    STANDARD.encode(digest)
}

/// Computes the Base64 checksum for `digest_type` over `bytes`.
pub fn compute_bytes(bytes: &[u8], digest_type: DigestType) -> String {
    match digest_type {
        DigestType::Md5 => md5_base64(bytes),
        DigestType::Sha256 => sha256_base64(bytes),
    }
}

/// Computes the checksum for `digest_type` from a reader in 5 MiB chunks.
pub fn compute_reader(reader: &mut dyn Read, digest_type: DigestType) -> Result<String> {
    let mut buf = vec![0u8; DEFAULT_CHUNK_SIZE.min(64 * 1024)];
    match digest_type {
        DigestType::Md5 => {
            let mut hasher = Md5::new();
            loop {
                let n = reader.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                hasher.update(&buf[..n]);
            }
            Ok(STANDARD.encode(hasher.finalize()))
        }
        DigestType::Sha256 => {
            let mut hasher = Sha256::new();
            loop {
                let n = reader.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                hasher.update(&buf[..n]);
            }
            Ok(STANDARD.encode(hasher.finalize()))
        }
    }
}

/// Computes the checksum of a file on disk.
pub fn compute_file(path: &Path, digest_type: DigestType) -> Result<String> {
    let mut file = std::fs::File::open(path)?;
    compute_reader(&mut file, digest_type)
}

/// Parses an optional `"algorithm:base64"` prefixed checksum (used by S3 SHA-256).
/// Unprefixed checksums default to [`DigestType::Md5`].
pub fn split_checksum(checksum: &str) -> Result<(DigestType, &str)> {
    if let Some((algo, digest)) = checksum.split_once(':') { Ok((DigestType::parse(algo)?, digest)) } else { Ok((DigestType::Md5, checksum)) }
}

/// Formats a checksum for a service's `default_digest_type`: bare Base64 for MD5,
/// `"sha256:<base64>"` for SHA-256 (matching `S3Service#compute_checksum`).
pub fn format_s3_checksum(bytes: &[u8], digest_type: DigestType) -> String {
    match digest_type {
        DigestType::Md5 => md5_base64(bytes),
        DigestType::Sha256 => format!("sha256:{}", sha256_base64(bytes)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Rails: ActiveStorage::Service#compute_checksum (MD5 and S3 SHA-256)
    // https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Service.html
    #[test]
    fn computes_md5_and_sha256_base64_checksums() {
        assert_eq!(md5_base64(b"hello"), "XUFAKrxLKna5cZ2REBfFkg==");
        assert_eq!(sha256_base64(b"hello"), "LPJNul+wow4m6DsqxbninhsWHlwfp0JecwQzYpOLmCQ=");
        assert_eq!(format_s3_checksum(b"hello", DigestType::Md5), "XUFAKrxLKna5cZ2REBfFkg==");
        assert_eq!(format_s3_checksum(b"hello", DigestType::Sha256), "sha256:LPJNul+wow4m6DsqxbninhsWHlwfp0JecwQzYpOLmCQ=");
        assert_eq!(split_checksum("XUFAKrxLKna5cZ2REBfFkg==").unwrap(), (DigestType::Md5, "XUFAKrxLKna5cZ2REBfFkg=="));
        assert_eq!(
            split_checksum("sha256:LPJNul+wow4m6DsqxbninhsWHlwfp0JecwQzYpOLmCQ=").unwrap(),
            (DigestType::Sha256, "LPJNul+wow4m6DsqxbninhsWHlwfp0JecwQzYpOLmCQ=")
        );
    }
}
