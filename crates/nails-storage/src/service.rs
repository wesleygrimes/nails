//! Storage service trait (`ActiveStorage::Service`), configurator, and registry.

use std::collections::BTreeMap;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use nails::controller::{Disposition, content_disposition_header};
use nails::error::{Error, Result};
use nails::storage::StorageError;
use serde_json::Value as Json;
use tempfile::Builder as TempFileBuilder;

use crate::config::ServiceEntry;
use crate::disk::DiskService;
use crate::media::{self, DigestType, Filename};
use crate::mirror::MirrorService;

/// Metadata synchronized to a storage service on upload or `update_metadata`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ServiceMetadata {
    pub content_type: Option<String>,
    pub disposition: Option<Disposition>,
    pub filename: Option<Filename>,
    pub custom_metadata: BTreeMap<String, String>,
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
    pub disposition: Disposition,
    pub filename: Filename,
    pub content_type: Option<String>,
}

impl Default for UrlOptions {
    fn default() -> Self {
        Self {
            expires_in: crate::config::config().service_urls_expire_in,
            disposition: Disposition::Inline,
            filename: Filename::new("file"),
            content_type: None,
        }
    }
}

/// Options for [`Service::url_for_direct_upload`] and [`Service::headers_for_direct_upload`].
#[derive(Clone, Debug)]
pub struct DirectUploadOptions {
    pub expires_in: Duration,
    pub content_type: Option<String>,
    pub content_length: u64,
    pub checksum: String,
    pub custom_metadata: BTreeMap<String, String>,
    pub disposition: Option<Disposition>,
    pub filename: Option<Filename>,
}

/// Options for [`Service::open`].
#[derive(Clone, Debug, Default)]
pub struct OpenOptions {
    pub checksum: Option<String>,
    pub verify: bool,
    pub prefix: String,
    pub suffix: String,
    pub tmpdir: Option<PathBuf>,
}

/// Backend contract implemented by Disk, Mirror, S3, and GCS services.
pub trait Service: Send + Sync {
    fn name(&self) -> &str;
    fn service_type(&self) -> &'static str;
    fn is_public(&self) -> bool {
        false
    }

    fn upload(&self, key: &str, bytes: &[u8], opts: &UploadOptions) -> Result<()>;

    fn update_metadata(&self, _key: &str, _metadata: &ServiceMetadata) -> Result<()> {
        Ok(())
    }

    fn download(&self, key: &str) -> Result<Vec<u8>>;

    fn download_stream(&self, key: &str, on_chunk: &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<()> {
        let bytes = self.download(key)?;
        for chunk in bytes.chunks(media::DEFAULT_CHUNK_SIZE) {
            on_chunk(chunk)?;
        }
        Ok(())
    }

    fn download_chunk(&self, key: &str, range: Range<u64>) -> Result<Vec<u8>>;

    fn compose(&self, source_keys: &[String], destination_key: &str, metadata: &ServiceMetadata) -> Result<()> {
        let mut combined = Vec::new();
        for key in source_keys {
            self.download_stream(key, &mut |chunk| {
                combined.extend_from_slice(chunk);
                Ok(())
            })?;
        }
        self.upload(destination_key, &combined, &UploadOptions { checksum: None, metadata: metadata.clone() })
    }

    fn delete(&self, key: &str) -> Result<()>;
    fn delete_prefixed(&self, prefix: &str) -> Result<()>;
    fn exists(&self, key: &str) -> Result<bool>;
    fn url(&self, key: &str, opts: &UrlOptions) -> Result<String>;
    fn url_for_direct_upload(&self, key: &str, opts: &DirectUploadOptions) -> Result<String>;

    fn headers_for_direct_upload(&self, _key: &str, opts: &DirectUploadOptions) -> BTreeMap<String, String> {
        let mut h = BTreeMap::new();
        if let Some(ct) = &opts.content_type {
            h.insert("Content-Type".into(), ct.clone());
        }
        h
    }

    fn compute_checksum(&self, bytes: &[u8]) -> String {
        media::compute_checksum(bytes, DigestType::Md5)
    }

    fn open(&self, key: &str, opts: &OpenOptions, on_file: &mut dyn FnMut(&Path) -> Result<()>) -> Result<()> {
        use std::io::Write;
        let prefix = if opts.prefix.is_empty() { "ActiveStorage-" } else { &opts.prefix };
        let mut builder = TempFileBuilder::new();
        builder.prefix(prefix);
        if !opts.suffix.is_empty() {
            builder.suffix(&opts.suffix);
        }
        let mut file = match &opts.tmpdir {
            Some(dir) => builder.tempfile_in(dir)?,
            None => builder.tempfile()?,
        };
        let mut all_bytes = if opts.verify { Some(Vec::new()) } else { None };
        self.download_stream(key, &mut |chunk| {
            file.write_all(chunk)?;
            if let Some(buf) = &mut all_bytes {
                buf.extend_from_slice(chunk);
            }
            Ok(())
        })?;
        file.flush()?;
        if opts.verify
            && let (Some(expected), Some(bytes)) = (opts.checksum.as_deref(), all_bytes.as_deref())
        {
            media::verify_checksum(bytes, expected)?;
        }
        on_file(file.path())
    }

    fn path_for(&self, _key: &str) -> Result<PathBuf> {
        Err(Error::Storage(StorageError::Error(format!("{} service does not support local filesystem paths", self.service_type()))))
    }

    fn mirror_later(&self, _key: &str, _checksum: Option<&str>) -> Result<()> {
        Ok(())
    }

    fn mirror(&self, _key: &str, _checksum: Option<&str>) -> Result<()> {
        Ok(())
    }
}

pub fn content_disposition_with(disposition: Disposition, filename: &Filename) -> String {
    content_disposition_header(disposition, Some(&filename.sanitized()))
}

pub fn parse_disposition(s: Option<&str>) -> Disposition {
    match s.map(str::to_ascii_lowercase).as_deref() {
        Some("attachment") => Disposition::Attachment,
        _ => Disposition::Inline,
    }
}

// -- Configurator & Registry -----------------------------------------------

/// Instantiates [`Service`] backends from `config/storage.yml` entries.
pub struct ServiceConfigurator {
    configurations: BTreeMap<String, ServiceEntry>,
}

impl ServiceConfigurator {
    pub fn new(configurations: BTreeMap<String, ServiceEntry>) -> Self {
        Self { configurations }
    }

    pub fn build(&self, name: &str) -> Result<Arc<dyn Service>> {
        let entry = self
            .configurations
            .get(name)
            .ok_or_else(|| Error::Storage(StorageError::Configuration(format!("Storage service '{name}' is not configured in config/storage.yml"))))?;
        match entry.service.as_str() {
            "Disk" => {
                let root = entry
                    .options
                    .get("root")
                    .and_then(Json::as_str)
                    .ok_or_else(|| Error::Storage(StorageError::Configuration(format!("Disk service '{name}' requires `root`"))))?;
                let public = entry.options.get("public").and_then(Json::as_bool).unwrap_or(false);
                Ok(Arc::new(DiskService::new(name, root, public)))
            }
            "Mirror" => {
                let primary_name = entry
                    .options
                    .get("primary")
                    .and_then(Json::as_str)
                    .ok_or_else(|| Error::Storage(StorageError::Configuration(format!("Mirror service '{name}' requires `primary`"))))?;
                let mirror_names: Vec<String> = entry
                    .options
                    .get("mirrors")
                    .and_then(Json::as_array)
                    .map_or_default(|arr| arr.iter().filter_map(Json::as_str).map(str::to_string).collect());
                let primary = self.build(primary_name)?;
                let mut mirrors = Vec::with_capacity(mirror_names.len());
                for m in &mirror_names {
                    mirrors.push(self.build(m)?);
                }
                Ok(Arc::new(MirrorService::new(name, primary, mirrors)))
            }
            "S3" => {
                #[cfg(feature = "s3")]
                {
                    let cfg = crate::s3::S3Config::from_options(&entry.options)?;
                    Ok(Arc::new(crate::s3::S3Service::new(name, cfg)?))
                }
                #[cfg(not(feature = "s3"))]
                Err(Error::Storage(StorageError::Configuration("S3 service requires `nails-storage` with `features = [\"s3\"]`".into())))
            }
            "GCS" => {
                #[cfg(feature = "gcs")]
                {
                    let cfg = crate::gcs::GcsConfig::from_options(&entry.options)?;
                    Ok(Arc::new(crate::gcs::GcsService::new(name, cfg)?))
                }
                #[cfg(not(feature = "gcs"))]
                Err(Error::Storage(StorageError::Configuration("GCS service requires `nails-storage` with `features = [\"gcs\"]`".into())))
            }
            other => Err(Error::Storage(StorageError::Configuration(format!(
                "Unsupported Active Storage service '{other}' for '{name}' (supported: Disk, Mirror, S3, GCS)"
            )))),
        }
    }
}

/// Lazily caches named [`Service`] instances.
pub struct ServiceRegistry {
    configurator: ServiceConfigurator,
    services: RwLock<BTreeMap<String, Arc<dyn Service>>>,
}

impl ServiceRegistry {
    pub fn new(configurations: BTreeMap<String, ServiceEntry>) -> Self {
        Self { configurator: ServiceConfigurator::new(configurations), services: RwLock::new(BTreeMap::new()) }
    }

    pub fn register(&self, name: impl Into<String>, service: Arc<dyn Service>) {
        self.services.write().unwrap_or_else(std::sync::PoisonError::into_inner).insert(name.into(), service);
    }

    pub fn fetch(&self, name: &str) -> Result<Arc<dyn Service>> {
        if let Some(svc) = self.services.read().unwrap_or_else(std::sync::PoisonError::into_inner).get(name) {
            return Ok(Arc::clone(svc));
        }
        let built = self.configurator.build(name)?;
        self.services.write().unwrap_or_else(std::sync::PoisonError::into_inner).insert(name.to_string(), Arc::clone(&built));
        Ok(built)
    }

    pub fn contains(&self, name: &str) -> bool {
        self.services.read().unwrap_or_else(std::sync::PoisonError::into_inner).contains_key(name) || self.configurator.configurations.contains_key(name)
    }

    pub fn names(&self) -> Vec<String> {
        let mut set: std::collections::BTreeSet<String> = self.configurator.configurations.keys().cloned().collect();
        set.extend(self.services.read().unwrap_or_else(std::sync::PoisonError::into_inner).keys().cloned());
        set.into_iter().collect()
    }
}

static REGISTRY: RwLock<Option<Arc<ServiceRegistry>>> = RwLock::new(None);
static DEFAULT_SERVICE: RwLock<Option<Arc<dyn Service>>> = RwLock::new(None);

pub fn install_registry(registry: Arc<ServiceRegistry>, default_service: Option<Arc<dyn Service>>) {
    *REGISTRY.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(registry);
    *DEFAULT_SERVICE.write().unwrap_or_else(std::sync::PoisonError::into_inner) = default_service;
}

pub fn set_default_service(service: Arc<dyn Service>) {
    let name = service.name().to_string();
    let reg = registry();
    reg.register(name, Arc::clone(&service));
    *DEFAULT_SERVICE.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(service);
}

pub fn registry() -> Arc<ServiceRegistry> {
    if let Some(r) = REGISTRY.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone() {
        return r;
    }
    let fresh = Arc::new(ServiceRegistry::new(BTreeMap::new()));
    *REGISTRY.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::clone(&fresh));
    fresh
}

pub fn default_service() -> Result<Arc<dyn Service>> {
    if let Some(svc) = DEFAULT_SERVICE.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone() {
        return Ok(svc);
    }
    Err(Error::Storage(StorageError::Configuration("No Active Storage service configured. Call `.storage(nails_storage::install)`.".into())))
}

pub fn fetch_service(name: Option<&str>) -> Result<Arc<dyn Service>> {
    match name {
        Some(n) if !n.is_empty() => registry().fetch(n),
        _ => default_service(),
    }
}
