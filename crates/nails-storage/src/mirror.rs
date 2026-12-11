//! `ActiveStorage::Service::MirrorService`: writes to a primary service and
//! asynchronously mirrors to secondary services (using `MirrorJob` and parallel
//! worker threads across mirrors).

use std::collections::BTreeMap;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;

use nails::Job;
use nails::error::Result;

use crate::blob::Blob;
use crate::jobs::MirrorJob;
use crate::service::{DirectUploadOptions, OpenOptions, Service, ServiceMetadata, UploadOptions, UrlOptions};
use crate::verifier as log;

/// `ActiveStorage::Service::MirrorService`
pub struct MirrorService {
    name: String,
    primary: Arc<dyn Service>,
    mirrors: Vec<Arc<dyn Service>>,
}

impl std::fmt::Debug for MirrorService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mirror_names: Vec<&str> = self.mirrors.iter().map(|m| m.name()).collect();
        f.debug_struct("MirrorService").field("name", &self.name).field("primary", &self.primary.name()).field("mirrors", &mirror_names).finish()
    }
}

impl MirrorService {
    pub fn new(name: impl Into<String>, primary: Arc<dyn Service>, mirrors: Vec<Arc<dyn Service>>) -> Self {
        Self { name: name.into(), primary, mirrors }
    }

    pub fn primary(&self) -> &Arc<dyn Service> {
        &self.primary
    }

    pub fn mirrors(&self) -> &[Arc<dyn Service>] {
        &self.mirrors
    }

    fn mirrors_needing_mirroring(&self, key: &str) -> Result<Vec<Arc<dyn Service>>> {
        std::thread::scope(|s| {
            let handles: Vec<_> = self
                .mirrors
                .iter()
                .map(|svc| {
                    let svc = Arc::clone(svc);
                    s.spawn(move || svc.exists(key).map(|exists| (!exists).then_some(svc)))
                })
                .collect();
            let mut missing = Vec::new();
            for handle in handles {
                let res = handle.join().map_err(|_| nails::Error::Other("mirror existence thread panicked".into()))??;
                if let Some(svc) = res {
                    missing.push(svc);
                }
            }
            Ok(missing)
        })
    }

    fn perform_across_services(&self, f: impl Fn(&dyn Service) -> Result<()> + Sync) -> Result<()> {
        let all: Vec<&Arc<dyn Service>> = std::iter::once(&self.primary).chain(self.mirrors.iter()).collect();
        std::thread::scope(|s| {
            let f_ref = &f;
            let handles: Vec<_> = all.into_iter().map(|svc| s.spawn(move || f_ref(svc.as_ref()))).collect();
            for handle in handles {
                handle.join().map_err(|_| nails::Error::Other("mirror operation thread panicked".into()))??;
            }
            Ok(())
        })
    }
}

impl Service for MirrorService {
    fn name(&self) -> &str {
        &self.name
    }

    fn service_type(&self) -> &'static str {
        "Mirror"
    }

    fn is_public(&self) -> bool {
        self.primary.is_public()
    }

    fn upload(&self, key: &str, bytes: &[u8], opts: &UploadOptions) -> Result<()> {
        self.primary.upload(key, bytes, opts)?;
        self.mirror_later(key, opts.checksum.as_deref())
    }

    fn update_metadata(&self, key: &str, metadata: &ServiceMetadata) -> Result<()> {
        self.perform_across_services(|svc| svc.update_metadata(key, metadata))
    }

    fn download(&self, key: &str) -> Result<Vec<u8>> {
        self.primary.download(key)
    }

    fn download_stream(&self, key: &str, on_chunk: &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<()> {
        self.primary.download_stream(key, on_chunk)
    }

    fn download_chunk(&self, key: &str, range: Range<u64>) -> Result<Vec<u8>> {
        self.primary.download_chunk(key, range)
    }

    fn compose(&self, source_keys: &[String], destination_key: &str, metadata: &ServiceMetadata) -> Result<()> {
        self.primary.compose(source_keys, destination_key, metadata)
    }

    fn delete(&self, key: &str) -> Result<()> {
        self.perform_across_services(|svc| svc.delete(key))
    }

    fn delete_prefixed(&self, prefix: &str) -> Result<()> {
        self.perform_across_services(|svc| svc.delete_prefixed(prefix))
    }

    fn exists(&self, key: &str) -> Result<bool> {
        self.primary.exists(key)
    }

    fn url(&self, key: &str, opts: &UrlOptions) -> Result<String> {
        self.primary.url(key, opts)
    }

    fn url_for_direct_upload(&self, key: &str, opts: &DirectUploadOptions) -> Result<String> {
        self.primary.url_for_direct_upload(key, opts)
    }

    fn headers_for_direct_upload(&self, key: &str, opts: &DirectUploadOptions) -> BTreeMap<String, String> {
        self.primary.headers_for_direct_upload(key, opts)
    }

    fn compute_checksum(&self, bytes: &[u8]) -> String {
        self.primary.compute_checksum(bytes)
    }

    fn path_for(&self, key: &str) -> Result<PathBuf> {
        self.primary.path_for(key)
    }

    fn mirror_later(&self, key: &str, checksum: Option<&str>) -> Result<()> {
        let job = MirrorJob { key: key.to_string(), checksum: checksum.map(str::to_string), service_name: Some(self.name.clone()) };
        job.perform_later()?;
        Ok(())
    }

    fn mirror(&self, key: &str, checksum: Option<&str>) -> Result<()> {
        log::instrument_mirror("Mirror", key, checksum, || {
            let needed = self.mirrors_needing_mirroring(key)?;
            if needed.is_empty() {
                return Ok(());
            }
            let metadata = Blob::find_by_key(key).ok().flatten().map_or_default(|b| b.service_metadata());
            let mut content = Vec::new();
            let open_opts = OpenOptions { checksum: checksum.map(str::to_string), verify: checksum.is_some(), ..OpenOptions::default() };
            self.primary.open(key, &open_opts, &mut |path| {
                content = std::fs::read(path)?;
                Ok(())
            })?;
            let upload_opts = UploadOptions { checksum: checksum.map(str::to_string), metadata };
            std::thread::scope(|s| {
                let bytes_ref = &content;
                let opts_ref = &upload_opts;
                let handles: Vec<_> = needed.iter().map(|svc| s.spawn(move || svc.upload(key, bytes_ref, opts_ref))).collect();
                for handle in handles {
                    handle.join().map_err(|_| nails::Error::Other("mirror upload thread panicked".into()))??;
                }
                Ok(())
            })
        })
    }
}
