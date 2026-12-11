//! `ActiveStorage::Service::DiskService`: local filesystem storage with
//! 2-level directory sharding, path-traversal protection, checksum verification,
//! and signed `DiskController` URLs.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Component, Path, PathBuf};

use nails::error::{Error, Result};
use nails::storage::StorageError;
use serde::{Deserialize, Serialize};

use crate::media::DEFAULT_CHUNK_SIZE;
use crate::service::{DirectUploadOptions, Service, ServiceMetadata, UploadOptions, UrlOptions, content_disposition_with};
use crate::verifier::{self as log, current_url_options, verifier};

/// Signed payload embedded in `/rails/active_storage/disk/:encoded_key/*filename`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DiskKeyPayload {
    pub key: String,
    pub disposition: String,
    pub content_type: Option<String>,
    pub service_name: String,
}

/// Signed payload embedded in `PUT /rails/active_storage/disk/:encoded_token`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DiskTokenPayload {
    pub key: String,
    pub content_type: Option<String>,
    pub content_length: u64,
    pub checksum: String,
    pub service_name: String,
}

/// `ActiveStorage::Service::DiskService`
#[derive(Clone, Debug)]
pub struct DiskService {
    name: String,
    root: PathBuf,
    public: bool,
}

impl DiskService {
    pub fn new(name: impl Into<String>, root: impl Into<PathBuf>, public: bool) -> Self {
        Self { name: name.into(), root: root.into(), public }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Resolves a storage `key` to an absolute path under `self.root`, enforcing
    /// every path-traversal defense from `disk_service.rb#path_for`.
    pub fn path_for_key(&self, key: &str) -> Result<PathBuf> {
        if key.trim().is_empty() {
            return Err(Error::Storage(StorageError::InvalidKey("key is blank".into())));
        }
        if key.contains('\0') {
            return Err(Error::Storage(StorageError::InvalidKey("key is an invalid string".into())));
        }
        if key.split(['/', '\\']).any(|seg| seg == "." || seg == "..") {
            return Err(Error::Storage(StorageError::InvalidKey("key has path traversal segments".into())));
        }
        if key.starts_with('/') || key.starts_with('\\') {
            return Err(Error::Storage(StorageError::InvalidKey("key is outside of disk service root".into())));
        }
        let abs_root = lexical_abs(&self.root)?;
        let folder = folder_for(key);
        if folder.split('/').any(|seg| seg == "." || seg == "..") {
            return Err(Error::Storage(StorageError::InvalidKey("key has path traversal segments".into())));
        }
        let joined = if folder.is_empty() { abs_root.join(key) } else { abs_root.join(folder).join(key) };
        let resolved = lexical_normalize(&joined);
        if !resolved.starts_with(&abs_root) || resolved == abs_root {
            return Err(Error::Storage(StorageError::InvalidKey("key is outside of disk service root".into())));
        }
        // Reject symlinks that point outside `self.root` (or symlink targets directly).
        if abs_root.exists() {
            let canon_root = fs::canonicalize(&abs_root)?;
            let mut ancestor = resolved.as_path();
            while !ancestor.exists() {
                let Some(parent) = ancestor.parent() else { break };
                ancestor = parent;
            }
            if ancestor.exists() {
                let canon_anc = fs::canonicalize(ancestor)?;
                if !canon_anc.starts_with(&canon_root) {
                    return Err(Error::Storage(StorageError::InvalidKey("key resolves outside of disk service root".into())));
                }
            }
            if let Ok(meta) = fs::symlink_metadata(&resolved)
                && meta.file_type().is_symlink()
            {
                return Err(Error::Storage(StorageError::InvalidKey("key resolves to a symlink".into())));
            }
        }
        Ok(resolved)
    }

    fn make_path_for(&self, key: &str) -> Result<PathBuf> {
        let path = self.path_for_key(key)?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        // Re-check after creating directories in case an intermediate component was a symlink.
        self.path_for_key(key)
    }

    fn generate_signed_url(&self, key: &str, expires_in: Option<std::time::Duration>, opts: &UrlOptions) -> Result<String> {
        let content_disposition = content_disposition_with(opts.disposition, &opts.filename);
        let payload =
            DiskKeyPayload { key: key.to_string(), disposition: content_disposition, content_type: opts.content_type.clone(), service_name: self.name.clone() };
        let encoded_key = verifier()?.generate(&payload, Some("blob_key"), expires_in, None)?;
        let url_opts = current_url_options().ok_or_else(|| {
            Error::Storage(StorageError::Configuration(format!(
                "Cannot generate URL for {} using Disk service, please set ActiveStorage::Current.url_options.",
                opts.filename
            )))
        })?;
        let prefix = crate::config::config().routes_prefix;
        let prefix = prefix.trim_end_matches('/');
        let encoded_filename = crate::routes::escape_filename(&opts.filename.sanitized());
        Ok(format!("{}{prefix}/disk/{encoded_key}/{encoded_filename}", url_opts.base_url()))
    }
}

impl Service for DiskService {
    fn name(&self) -> &str {
        &self.name
    }

    fn service_type(&self) -> &'static str {
        "Disk"
    }

    fn is_public(&self) -> bool {
        self.public
    }

    fn upload(&self, key: &str, bytes: &[u8], opts: &UploadOptions) -> Result<()> {
        log::instrument_upload("Disk", key, opts.checksum.as_deref(), || {
            // Verify integrity in memory before touching disk so an invalid upload never
            // overwrites or deletes an existing committed object.
            if let Some(checksum) = opts.checksum.as_deref() {
                crate::media::verify_checksum(bytes, checksum)?;
            }
            let path = self.make_path_for(key)?;
            let parent = path.parent().unwrap_or(&self.root);
            let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
            tmp.write_all(bytes)?;
            tmp.flush()?;
            tmp.persist(&path).map_err(|e| Error::from(e.error))?;
            Ok(())
        })
    }

    fn download(&self, key: &str) -> Result<Vec<u8>> {
        log::instrument_download("Disk", key, || {
            let path = self.path_for_key(key)?;
            fs::read(&path).map_err(|e| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    Error::Storage(StorageError::FileNotFound(format!("File not found for key '{key}'")))
                } else {
                    Error::from(e)
                }
            })
        })
    }

    fn download_stream(&self, key: &str, on_chunk: &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<()> {
        log::instrument_download("Disk", key, || {
            let path = self.path_for_key(key)?;
            let mut file = File::open(&path).map_err(|e| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    Error::Storage(StorageError::FileNotFound(format!("File not found for key '{key}'")))
                } else {
                    Error::from(e)
                }
            })?;
            let mut buf = vec![0u8; DEFAULT_CHUNK_SIZE];
            loop {
                let n = file.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                on_chunk(&buf[..n])?;
            }
            Ok(())
        })
    }

    fn download_chunk(&self, key: &str, range: Range<u64>) -> Result<Vec<u8>> {
        let path = self.path_for_key(key)?;
        let mut file = File::open(&path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                Error::Storage(StorageError::FileNotFound(format!("File not found for key '{key}'")))
            } else {
                Error::from(e)
            }
        })?;
        let file_len = file.metadata()?.len();
        if range.start >= file_len || range.start >= range.end {
            return Ok(Vec::new());
        }
        let clamped_end = range.end.min(file_len);
        let len = usize::try_from(clamped_end.saturating_sub(range.start))
            .map_err(|_| Error::Storage(StorageError::Error("requested chunk size exceeds memory limits".into())))?;
        file.seek(SeekFrom::Start(range.start))?;
        let mut buf = vec![0u8; len];
        let mut read_total = 0;
        while read_total < len {
            let n = file.read(&mut buf[read_total..])?;
            if n == 0 {
                break;
            }
            read_total += n;
        }
        buf.truncate(read_total);
        Ok(buf)
    }

    fn compose(&self, source_keys: &[String], destination_key: &str, _metadata: &ServiceMetadata) -> Result<()> {
        let dest_path = self.make_path_for(destination_key)?;
        let mut dest = File::create(&dest_path)?;
        for src_key in source_keys {
            let src_path = self.path_for_key(src_key)?;
            let mut src = File::open(&src_path).map_err(|e| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    Error::Storage(StorageError::FileNotFound(format!("File not found for key '{src_key}'")))
                } else {
                    Error::from(e)
                }
            })?;
            std::io::copy(&mut src, &mut dest)?;
        }
        dest.flush()?;
        Ok(())
    }

    fn delete(&self, key: &str) -> Result<()> {
        log::instrument_delete("Disk", key, || {
            let path = self.path_for_key(key)?;
            match fs::remove_file(&path) {
                Ok(()) => Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(Error::from(e)),
            }
        })
    }

    fn delete_prefixed(&self, prefix: &str) -> Result<()> {
        log::instrument_delete_prefixed("Disk", prefix, || {
            let target = self.path_for_key(prefix)?;
            if prefix.ends_with('/') {
                if target.is_dir() {
                    fs::remove_dir_all(&target)?;
                }
                return Ok(());
            }
            let Some(parent) = target.parent() else {
                return Ok(());
            };
            let Some(file_prefix) = target.file_name().and_then(|n| n.to_str()) else {
                return Ok(());
            };
            if !parent.exists() {
                return Ok(());
            }
            for entry in fs::read_dir(parent)?.flatten() {
                let name = entry.file_name();
                if name.to_str().is_some_and(|n| n.starts_with(file_prefix)) {
                    let p = entry.path();
                    if p.is_dir() {
                        fs::remove_dir_all(&p)?;
                    } else {
                        let _ = fs::remove_file(&p);
                    }
                }
            }
            Ok(())
        })
    }

    fn exists(&self, key: &str) -> Result<bool> {
        log::instrument_exist("Disk", key, || Ok(self.path_for_key(key)?.exists()))
    }

    fn url(&self, key: &str, opts: &UrlOptions) -> Result<String> {
        log::instrument_url("Disk", key, || {
            let expires = if self.public { None } else { Some(opts.expires_in) };
            self.generate_signed_url(key, expires, opts)
        })
    }

    fn url_for_direct_upload(&self, key: &str, opts: &DirectUploadOptions) -> Result<String> {
        log::instrument_url("Disk", key, || {
            let payload = DiskTokenPayload {
                key: key.to_string(),
                content_type: opts.content_type.clone(),
                content_length: opts.content_length,
                checksum: opts.checksum.clone(),
                service_name: self.name.clone(),
            };
            let token = verifier()?.generate(&payload, Some("blob_token"), Some(opts.expires_in), None)?;
            let url_opts = current_url_options().ok_or_else(|| {
                Error::Storage(StorageError::Configuration(
                    "Cannot generate direct upload URL using Disk service, please set ActiveStorage::Current.url_options.".into(),
                ))
            })?;
            let prefix = crate::config::config().routes_prefix;
            let prefix = prefix.trim_end_matches('/');
            Ok(format!("{}{prefix}/disk/{token}", url_opts.base_url()))
        })
    }

    fn headers_for_direct_upload(&self, _key: &str, opts: &DirectUploadOptions) -> BTreeMap<String, String> {
        let mut headers = BTreeMap::new();
        if let Some(ct) = &opts.content_type {
            headers.insert("Content-Type".into(), ct.clone());
        }
        headers
    }

    fn path_for(&self, key: &str) -> Result<PathBuf> {
        self.path_for_key(key)
    }
}

/// `[ key[0..2], key[2..4] ].join("/")` (matching `DiskService#folder_for`).
fn folder_for(key: &str) -> String {
    let chars: Vec<char> = key.chars().take(4).collect();
    let first: String = chars.iter().take(2).collect();
    let second: String = chars.iter().skip(2).take(2).collect();
    if second.is_empty() { first } else { format!("{first}/{second}") }
}

fn lexical_abs(path: &Path) -> Result<PathBuf> {
    let base = if path.is_absolute() { path.to_path_buf() } else { std::env::current_dir()?.join(path) };
    Ok(lexical_normalize(&base))
}

fn lexical_normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::RootDir => out.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(s) => out.push(s),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::media::md5_base64;

    // Rails: ActiveStorage::Service::DiskService#path_for traversal protection
    // https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Service/DiskService.html
    #[test]
    fn disk_service_rejects_path_traversal_and_verifies_checksum() {
        let dir = tempfile::tempdir().unwrap();
        let svc = DiskService::new("local", dir.path(), false);

        for bad in ["", "   ", "../etc/passwd", "ab/../../secret", "/etc/passwd", "foo\0bar", "./key"] {
            let err = svc.path_for_key(bad).unwrap_err();
            assert!(matches!(err, Error::Storage(StorageError::InvalidKey(_))), "expected InvalidKey for {bad:?}, got {err:?}");
        }

        let key = "abcd1234567890";
        let path = svc.path_for_key(key).unwrap();
        assert!(path.ends_with("ab/cd/abcd1234567890"));

        let data = b"hello active storage";
        let opts = UploadOptions { checksum: Some(md5_base64(data)), metadata: ServiceMetadata::default() };
        svc.upload(key, data, &opts).unwrap();
        assert!(svc.exists(key).unwrap());
        assert_eq!(svc.download(key).unwrap(), data);
        assert_eq!(svc.download_chunk(key, 6..12).unwrap(), b"active");

        let bad_opts = UploadOptions { checksum: Some("wrong==".into()), metadata: ServiceMetadata::default() };
        let err = svc.upload("efgh9999", data, &bad_opts).unwrap_err();
        assert!(matches!(err, Error::Storage(StorageError::Integrity(_))));
        assert!(!svc.exists("efgh9999").unwrap(), "corrupt upload must be deleted");

        svc.upload("variants/abcd1234567890/v1", b"1", &UploadOptions::default()).unwrap();
        svc.upload("variants/abcd1234567890/v2", b"2", &UploadOptions::default()).unwrap();
        svc.upload("variants/abcd1234567890_sibling/v3", b"3", &UploadOptions::default()).unwrap();
        svc.delete_prefixed("variants/abcd1234567890/").unwrap();
        assert!(!svc.exists("variants/abcd1234567890/v1").unwrap());
        assert!(svc.exists("variants/abcd1234567890_sibling/v3").unwrap(), "trailing slash must not match siblings");
    }

    #[test]
    fn disk_service_rejects_dot_folder_segments_symlinks_and_preserves_existing_file_on_bad_checksum() {
        let dir = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let svc = DiskService::new("local", dir.path(), false);

        // Keys whose 2-char folder prefixes collapse to "." or ".." must be rejected
        for bad in ["..ab", "ab..", "ab.", "."] {
            assert!(matches!(svc.path_for_key(bad), Err(Error::Storage(StorageError::InvalidKey(_)))), "expected InvalidKey for {bad:?}");
        }

        // Symlink inside root pointing outside root must be rejected
        #[cfg(unix)]
        {
            let link_path = dir.path().join("sy");
            std::os::unix::fs::symlink(outside.path(), &link_path).unwrap();
            let err = svc.path_for_key("sy123456").unwrap_err();
            assert!(matches!(err, Error::Storage(StorageError::InvalidKey(_))), "symlink escape must be rejected, got {err:?}");
        }

        // Failed checksum upload must not clobber or delete an existing valid object
        let key = "wxyz1234";
        let good_data = b"original good data";
        let good_opts = UploadOptions { checksum: Some(md5_base64(good_data)), metadata: ServiceMetadata::default() };
        svc.upload(key, good_data, &good_opts).unwrap();

        let bad_opts = UploadOptions { checksum: Some("wrong==".into()), metadata: ServiceMetadata::default() };
        let err = svc.upload(key, b"corrupt replacement", &bad_opts).unwrap_err();
        assert!(matches!(err, Error::Storage(StorageError::Integrity(_))));
        assert_eq!(svc.download(key).unwrap(), good_data, "failed upload must not overwrite or delete existing object");

        // Unclamped huge range must clamp to actual file length without OOM
        assert_eq!(svc.download_chunk(key, 0..u64::MAX).unwrap(), good_data);
        assert!(svc.download_chunk(key, 10_000..u64::MAX).unwrap().is_empty());
    }
}
