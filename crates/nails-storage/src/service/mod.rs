//! `ActiveStorage::Service`: abstract storage service trait plus Disk, Mirror,
//! S3 (`features = ["s3"]`), and GCS (`features = ["gcs"]`) adapters.

pub mod configurator;
pub mod disk;
#[cfg(feature = "gcs")]
pub mod gcs;
#[cfg(any(feature = "s3", feature = "gcs"))]
pub(crate) mod http_client;
pub mod mirror;
pub mod registry;
#[cfg(feature = "s3")]
pub mod s3;

use std::collections::BTreeMap;
use std::io::Write;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::time::Duration;

use nails::controller::{Disposition, content_disposition_header};
use nails::error::{Error, Result};
use nails::storage::StorageError;

use crate::checksum::{self, DigestType};
use crate::filename::Filename;

pub use configurator::ServiceConfigurator;
pub use disk::DiskService;
#[cfg(feature = "gcs")]
pub use gcs::{GcsConfig, GcsService};
pub use mirror::MirrorService;
pub use registry::{ServiceRegistry, default_service, fetch_service, install_registry, registry, set_default_service};
#[cfg(feature = "s3")]
pub use s3::{S3Config, S3Service};

/// Metadata sent when uploading or updating an object on a storage service.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ServiceMetadata {
    pub content_type: Option<String>,
    pub disposition: Option<Disposition>,
    pub filename: Option<Filename>,
    pub custom_metadata: BTreeMap<String, String>,
}

impl ServiceMetadata {
    pub fn is_empty(&self) -> bool {
        self.content_type.is_none() && self.disposition.is_none() && self.filename.is_none() && self.custom_metadata.is_empty()
    }
}

/// Options for [`Service::upload`].
#[derive(Clone, Debug, Default)]
pub struct UploadOptions {
    pub checksum: Option<String>,
    pub metadata: ServiceMetadata,
}

/// Options for [`Service::url`].
#[derive(Clone, Debug)]
pub struct UrlOptions {
    pub expires_in: Duration,
    pub filename: Filename,
    pub content_type: Option<String>,
    pub disposition: Disposition,
}

impl UrlOptions {
    pub fn new(filename: impl Into<Filename>) -> Self {
        Self { expires_in: crate::config::config().service_urls_expire_in, filename: filename.into(), content_type: None, disposition: Disposition::Inline }
    }

    pub fn expires_in(mut self, duration: Duration) -> Self {
        self.expires_in = duration;
        self
    }

    pub fn content_type(mut self, ct: Option<String>) -> Self {
        self.content_type = ct;
        self
    }

    pub fn disposition(mut self, disposition: Disposition) -> Self {
        self.disposition = disposition;
        self
    }
}

/// Options for [`Service::url_for_direct_upload`] and [`Service::headers_for_direct_upload`].
#[derive(Clone, Debug)]
pub struct DirectUploadOptions {
    pub expires_in: Duration,
    pub filename: Option<Filename>,
    pub content_type: Option<String>,
    pub content_length: u64,
    pub checksum: String,
    pub disposition: Option<Disposition>,
    pub custom_metadata: BTreeMap<String, String>,
}

/// Options for [`Service::open`].
#[derive(Clone, Debug)]
pub struct OpenOptions {
    pub checksum: Option<String>,
    pub verify: bool,
    pub prefix: String,
    pub suffix: String,
    pub tmpdir: Option<PathBuf>,
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self { checksum: None, verify: true, prefix: "ActiveStorage-".into(), suffix: String::new(), tmpdir: None }
    }
}

/// Formats `Content-Disposition` header matching `Service#content_disposition_with`.
pub fn content_disposition_with(disposition: Disposition, filename: &Filename) -> String {
    content_disposition_header(disposition, Some(&filename.sanitized()))
}

/// Parses `"inline"` / `"attachment"` (defaulting to `Inline`, matching Rails).
pub fn parse_disposition(raw: Option<&str>) -> Disposition {
    match raw.map(str::to_ascii_lowercase).as_deref() {
        Some("attachment") => Disposition::Attachment,
        _ => Disposition::Inline,
    }
}

/// `ActiveStorage::Service`
pub trait Service: Send + Sync + 'static {
    /// Configured service name in `config/storage.yml` (e.g. `"local"`, `"amazon"`).
    fn name(&self) -> &str;

    /// Short adapter label for logs (`"Disk"`, `"Mirror"`, `"S3"`, `"GCS"`).
    fn service_type(&self) -> &'static str;

    /// Whether objects on this service are publicly readable (`public: true`).
    fn is_public(&self) -> bool {
        false
    }

    /// Uploads `bytes` to `key`, verifying `opts.checksum` when supplied.
    fn upload(&self, key: &str, bytes: &[u8], opts: &UploadOptions) -> Result<()>;

    /// Updates stored metadata on services that persist object metadata (e.g. GCS).
    fn update_metadata(&self, _key: &str, _metadata: &ServiceMetadata) -> Result<()> {
        Ok(())
    }

    /// Downloads the entire file at `key` into memory.
    fn download(&self, key: &str) -> Result<Vec<u8>>;

    /// Streams the file at `key` in chunks (default: 5 MiB) to `on_chunk`.
    fn download_stream(&self, key: &str, on_chunk: &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<()> {
        let data = self.download(key)?;
        on_chunk(&data)
    }

    /// Downloads the half-open byte range `range` (`start..end`) of `key`.
    fn download_chunk(&self, key: &str, range: Range<u64>) -> Result<Vec<u8>>;

    /// Downloads `key` to a temporary file, optionally verifying its checksum,
    /// invokes `f(path)`, and removes the temporary file afterwards.
    fn open(&self, key: &str, opts: &OpenOptions, f: &mut dyn FnMut(&Path) -> Result<()>) -> Result<()> {
        let mut builder = tempfile::Builder::new();
        builder.prefix(&opts.prefix).suffix(&opts.suffix);
        let mut tempfile = match &opts.tmpdir {
            Some(dir) => builder.tempfile_in(dir)?,
            None => builder.tempfile()?,
        };
        self.download_stream(key, &mut |chunk| {
            tempfile.as_file_mut().write_all(chunk)?;
            Ok(())
        })?;
        tempfile.as_file_mut().flush()?;
        if opts.verify
            && let Some(expected) = opts.checksum.as_deref()
        {
            self.verify_integrity_of_file(tempfile.path(), expected)?;
        }
        f(tempfile.path())
    }

    /// Concatenates `source_keys` into a new file at `destination_key`.
    fn compose(&self, source_keys: &[String], destination_key: &str, metadata: &ServiceMetadata) -> Result<()>;

    /// Deletes the file at `key` (idempotent: missing files are ignored).
    fn delete(&self, key: &str) -> Result<()>;

    /// Deletes all files whose keys start with `prefix`.
    fn delete_prefixed(&self, prefix: &str) -> Result<()>;

    /// Returns `true` if a file exists at `key`.
    fn exists(&self, key: &str) -> Result<bool>;

    /// Returns a URL for the file at `key` (permanent if `is_public()`, else signed/expiring).
    fn url(&self, key: &str, opts: &UrlOptions) -> Result<String>;

    /// Returns a signed temporary URL to `PUT` a direct upload for `key`.
    fn url_for_direct_upload(&self, key: &str, opts: &DirectUploadOptions) -> Result<String>;

    /// Returns HTTP headers the client must send when `PUT`ting to [`Self::url_for_direct_upload`].
    fn headers_for_direct_upload(&self, _key: &str, _opts: &DirectUploadOptions) -> BTreeMap<String, String> {
        BTreeMap::new()
    }

    /// Computes a checksum string for `bytes` using this service's digest algorithm.
    fn compute_checksum(&self, bytes: &[u8]) -> String {
        checksum::compute_bytes(bytes, DigestType::Md5)
    }

    /// Computes a checksum string for a file on disk using this service's digest algorithm.
    fn compute_file_checksum(&self, path: &Path) -> Result<String> {
        checksum::compute_file(path, DigestType::Md5)
    }

    /// Verifies that the file at `path` matches `expected_checksum`.
    fn verify_integrity_of_file(&self, path: &Path, expected_checksum: &str) -> Result<()> {
        let (algo, expected_digest) = checksum::split_checksum(expected_checksum)?;
        let actual_digest = checksum::compute_file(path, algo)?;
        let expected_full = expected_checksum;
        if actual_digest != expected_digest && actual_digest != expected_full {
            return Err(Error::Storage(StorageError::Integrity(format!(
                "Checksum verification failed expecting {expected_checksum}, but downloaded file having {actual_digest}"
            ))));
        }
        Ok(())
    }

    /// Resolves a local disk path for `key` (`DiskService` / `MirrorService` delegating to primary).
    fn path_for(&self, _key: &str) -> Result<PathBuf> {
        Err(Error::Storage(StorageError::Error(format!("{} service does not have local filesystem paths", self.service_type()))))
    }

    /// Enqueues mirroring of `key` to secondary services (no-op except on [`MirrorService`]).
    fn mirror_later(&self, _key: &str, _checksum: Option<&str>) -> Result<()> {
        Ok(())
    }

    /// Mirrors `key` synchronously from primary to mirrors (no-op except on [`MirrorService`]).
    fn mirror(&self, _key: &str, _checksum: Option<&str>) -> Result<()> {
        Ok(())
    }
}
