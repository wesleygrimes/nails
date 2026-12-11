//! `ActiveStorage::Blob` model and `FixtureSet` test helper.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use nails::Disposition;
use nails::prelude::*;
use nails::storage::StorageError;
use serde_json::Value as Json;
use tempfile::Builder as TempFileBuilder;

use crate::attachment::{Attachment, VariantRecord};
use crate::config::config;
use crate::jobs::{AnalyzeJob, PurgeJob, SyncMetadataJob};
use crate::media::{self, Filename};
use crate::processing::{Analyzer, NullAnalyzer};
use crate::service::{DirectUploadOptions, OpenOptions, Service, ServiceMetadata, UploadOptions, UrlOptions, default_service, fetch_service, registry};
use crate::variant::{Preview, Representation, Transformations, Variant, Variation};
use crate::verifier::verifier;

const MINIMUM_TOKEN_LENGTH: usize = 28;
const BLOB_SIGNED_ID_PURPOSE: &str = "blob_id";
const BLOB_ATTACHABLE_PURPOSE: &str = "attachable";
const ATTACHABLE_EXPIRES_IN: Duration = Duration::from_hours(1);
const PROTECTED_METADATA_KEYS: &[&str] = &["identified", "analyzed", "composed"];

thread_local! {
    static STAGED_BYTES: RefCell<Vec<(String, Arc<[u8]>)>> = const { RefCell::new(Vec::new()) };
}

/// Temporarily serves in-memory bytes for `key` on the current thread so immediate analyzers
/// and variants can inspect a blob before its post-commit storage upload completes.
pub(crate) fn with_staged_bytes<T>(key: &str, bytes: Arc<[u8]>, f: impl FnOnce() -> T) -> T {
    struct Guard;
    impl Drop for Guard {
        fn drop(&mut self) {
            STAGED_BYTES.with(|stack| {
                let _ = stack.borrow_mut().pop();
            });
        }
    }
    STAGED_BYTES.with(|stack| stack.borrow_mut().push((key.to_string(), bytes)));
    let _guard = Guard;
    f()
}

fn staged_bytes_for(key: &str) -> Option<Arc<[u8]>> {
    STAGED_BYTES.with(|stack| stack.borrow().iter().rev().find(|(k, _)| k == key).map(|(_, b)| Arc::clone(b)))
}

/// Options for [`Blob::create_and_upload`] and [`Blob::build_after_unfurling`].
#[derive(Clone, Debug)]
pub struct CreateBlobOptions {
    pub filename: String,
    pub key: Option<String>,
    pub content_type: Option<String>,
    pub metadata: Option<BTreeMap<String, Json>>,
    pub service_name: Option<String>,
    pub identify: bool,
}

impl CreateBlobOptions {
    pub fn new(filename: impl Into<String>) -> Self {
        Self { filename: filename.into(), key: None, content_type: None, metadata: None, service_name: None, identify: true }
    }

    pub fn key(mut self, key: impl Into<String>) -> Self {
        self.key = Some(key.into());
        self
    }

    pub fn content_type(mut self, ct: impl Into<String>) -> Self {
        self.content_type = Some(ct.into());
        self
    }

    pub fn metadata(mut self, metadata: BTreeMap<String, Json>) -> Self {
        self.metadata = Some(metadata);
        self
    }

    pub fn service_name(mut self, name: impl Into<String>) -> Self {
        self.service_name = Some(name.into());
        self
    }

    pub fn identify(mut self, identify: bool) -> Self {
        self.identify = identify;
        self
    }
}

/// Options for [`Blob::create_before_direct_upload`].
#[derive(Clone, Debug)]
pub struct DirectUploadBlobOptions {
    pub filename: String,
    pub byte_size: i64,
    pub checksum: String,
    pub key: Option<String>,
    pub content_type: Option<String>,
    pub metadata: Option<BTreeMap<String, Json>>,
    pub service_name: Option<String>,
}

impl DirectUploadBlobOptions {
    pub fn new(filename: impl Into<String>, byte_size: i64, checksum: impl Into<String>) -> Self {
        Self { filename: filename.into(), byte_size, checksum: checksum.into(), key: None, content_type: None, metadata: None, service_name: None }
    }

    pub fn content_type(mut self, ct: impl Into<String>) -> Self {
        self.content_type = Some(ct.into());
        self
    }

    pub fn metadata(mut self, metadata: BTreeMap<String, Json>) -> Self {
        self.metadata = Some(metadata);
        self
    }

    pub fn service_name(mut self, name: impl Into<String>) -> Self {
        self.service_name = Some(name.into());
        self
    }
}

/// `ActiveStorage::Blob`
#[nails::model]
#[nails(table = "active_storage_blobs")]
#[nails(callbacks)]
#[has_one_attached(preview_image)]
#[derive(Debug, Clone, Default)]
pub struct Blob {
    pub id: i64,
    pub key: String,
    pub filename: String,
    pub content_type: Option<String>,
    pub metadata: Option<String>,
    pub service_name: String,
    pub byte_size: i64,
    pub checksum: Option<String>,
    pub created_at: DateTime,
}

impl Validations for Blob {
    fn validate(&self, errors: &mut Errors) {
        let cfg = config();
        errors.validates_presence_of("service_name", &self.service_name);
        if self.filename.len() > cfg.max_filename_bytes {
            errors.add("filename", format!("is too long (maximum is {} bytes)", cfg.max_filename_bytes));
        }
        if self.byte_size < 0 {
            errors.add("byte_size", "must be greater than or equal to 0");
        }
        if !self.is_composed() && self.checksum.as_deref().is_none_or(|c| c.trim().is_empty()) {
            errors.add("checksum", "can't be blank");
        }
        if let Some(chk) = self.checksum.as_deref().filter(|c| !c.is_empty())
            && !media::is_valid_checksum(chk)
        {
            errors.add("checksum", "is invalid");
        }
        if let Some(ct) = self.content_type.as_deref().filter(|c| !c.is_empty())
            && !media::is_valid_media_type(ct)
        {
            errors.add("content_type", "is invalid");
        }
        if self.metadata.as_deref().map_or(0, str::len) > cfg.max_metadata_bytes {
            errors.add("metadata", format!("is too large (maximum is {} bytes)", cfg.max_metadata_bytes));
        }
        for (k, v) in self.custom_metadata() {
            if !media::is_valid_header_token(&k) || !media::is_safe_header_value(&v) {
                errors.add("metadata", "contains invalid custom metadata headers");
                break;
            }
        }
        if !self.service_name.is_empty() && self.will_save_change_to("service_name") && !registry().contains(&self.service_name) {
            errors.add("service_name", "is invalid");
        }
    }
}

impl Callbacks for Blob {
    fn before_validation(&mut self) -> Result<()> {
        if self.key.is_empty() {
            self.key = Self::generate_unique_secure_token(MINIMUM_TOKEN_LENGTH);
        }
        if self.service_name.is_empty()
            && let Ok(svc) = default_service()
        {
            self.service_name = svc.name().to_string();
        }
        if self.metadata.is_none() {
            self.metadata = Some("{}".into());
        }
        Ok(())
    }

    fn before_destroy(&self) -> Result<()> {
        if Attachment::where_eq("blob_id", self.id).exists()? {
            return Err(Error::InvalidForeignKey(format!("Cannot delete blob {} while attachments still reference it", self.id)));
        }
        Ok(())
    }

    fn after_update_commit(&self) -> Result<()> {
        if self.saved_change_to("content_type") || self.saved_change_to("metadata") {
            let _ = SyncMetadataJob { blob: RecordRef::of(self)? }.perform_later();
        }
        Ok(())
    }
}

impl Blob {
    pub fn generate_unique_secure_token(length: usize) -> String {
        const ALPHABET: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
        let mut bytes = vec![0u8; length];
        rand::fill(bytes.as_mut_slice());
        bytes.into_iter().map(|b| char::from(ALPHABET[usize::from(b) % ALPHABET.len()])).collect()
    }

    pub fn unattached() -> Relation<Self> {
        Self::query()
            .joins(r#"LEFT OUTER JOIN "active_storage_attachments" ON "active_storage_attachments"."blob_id" = "active_storage_blobs"."id""#)
            .where_(r#""active_storage_attachments"."id" IS NULL"#, &[])
    }

    pub fn find_by_key(key: &str) -> Result<Option<Self>> {
        Self::find_by("key", key)
    }

    pub fn build_after_unfurling(bytes: &[u8], opts: CreateBlobOptions) -> Result<Self> {
        let svc = fetch_service(opts.service_name.as_deref())?;
        let mut blob = Self {
            key: opts.key.unwrap_or_else(|| Self::generate_unique_secure_token(MINIMUM_TOKEN_LENGTH)),
            filename: opts.filename,
            content_type: opts.content_type,
            metadata: Some(serde_json::to_string(&opts.metadata.unwrap_or_default()).unwrap_or_else(|_| "{}".into())),
            service_name: svc.name().to_string(),
            ..Self::default()
        };
        blob.unfurl(bytes, opts.identify)?;
        Ok(blob)
    }

    pub fn create_and_upload(bytes: &[u8], opts: CreateBlobOptions) -> Result<Self> {
        let mut blob = Self::build_after_unfurling(bytes, opts)?;
        // Reserve the unique key in the database before touching storage so a duplicate custom key cannot clobber an existing object.
        blob.save()?;
        if let Err(err) = blob.upload_without_unfurling(bytes) {
            let _ = blob.destroy();
            return Err(err);
        }
        Ok(blob)
    }

    pub fn create_before_direct_upload(opts: DirectUploadBlobOptions) -> Result<Self> {
        let cfg = config();
        let max_size = cfg.max_direct_upload_size;
        if opts.byte_size < 0 || opts.byte_size > max_size {
            let mut errors = Errors::default();
            errors.add("byte_size", format!("must be between 0 and {max_size}"));
            return Err(Error::RecordInvalid(errors));
        }
        if let Some(ref ct) = opts.content_type
            && !media::is_valid_media_type(ct)
        {
            let mut errors = Errors::default();
            errors.add("content_type", "is invalid");
            return Err(Error::RecordInvalid(errors));
        }
        let content_type = opts.content_type.map(|ct| media::canonical_media_type(&ct));
        let svc = fetch_service(opts.service_name.as_deref())?;
        let mut meta = opts.metadata.unwrap_or_default();
        for key in PROTECTED_METADATA_KEYS {
            meta.remove(*key);
        }
        let mut blob = Self {
            key: opts.key.unwrap_or_else(|| Self::generate_unique_secure_token(MINIMUM_TOKEN_LENGTH)),
            filename: opts.filename,
            byte_size: opts.byte_size,
            checksum: Some(opts.checksum),
            content_type,
            metadata: Some(serde_json::to_string(&meta).unwrap_or_else(|_| "{}".into())),
            service_name: svc.name().to_string(),
            ..Self::default()
        };
        blob.save()?;
        Ok(blob)
    }

    pub fn compose(
        blobs: &[Blob],
        filename: impl Into<String>,
        key: Option<String>,
        content_type: Option<String>,
        metadata: Option<BTreeMap<String, Json>>,
    ) -> Result<Self> {
        if blobs.iter().any(Model::is_new_record) {
            return Err(Error::Storage(StorageError::Error("All blobs must be persisted.".into())));
        }
        let service_name = blobs.first().map_or_else(|| default_service().map_or_default(|s| s.name().to_string()), |b| b.service_name.clone());
        let mut combined = Self {
            key: key.unwrap_or_else(|| Self::generate_unique_secure_token(MINIMUM_TOKEN_LENGTH)),
            filename: filename.into(),
            content_type: content_type.or_else(|| blobs.iter().find_map(|b| b.content_type.clone())),
            metadata: Some(serde_json::to_string(&metadata.unwrap_or_default()).unwrap_or_else(|_| "{}".into())),
            service_name,
            byte_size: blobs.iter().map(|b| b.byte_size).sum(),
            checksum: None,
            ..Self::default()
        };
        let keys: Vec<String> = blobs.iter().map(|b| b.key.clone()).collect();
        combined.set_metadata_value("composed", Json::Bool(true));
        combined.service()?.compose(&keys, &combined.key, &combined.service_metadata())?;
        combined.save()?;
        Ok(combined)
    }

    // -- Signed IDs --------------------------------------------------------

    pub(crate) fn signed_id_for_id(id: i64, purpose: Option<&str>, expires_in: Option<Duration>, expires_at: Option<DateTime>) -> Result<String> {
        let effective_exp = expires_in.or_else(|| config().urls_expire_in);
        verifier()?.generate(&id, Some(purpose.unwrap_or(BLOB_SIGNED_ID_PURPOSE)), effective_exp, expires_at)
    }

    pub fn signed_id(&self, purpose: Option<&str>, expires_in: Option<Duration>, expires_at: Option<DateTime>) -> Result<String> {
        Self::signed_id_for_id(self.id, purpose, expires_in, expires_at)
    }

    /// Purpose-separated, short-lived signed ID for direct-upload attachment forms (`attachable_sgid`).
    pub fn attachable_sgid(&self, expires_in: Option<Duration>) -> Result<String> {
        verifier()?.generate(&self.id, Some(BLOB_ATTACHABLE_PURPOSE), Some(expires_in.unwrap_or(ATTACHABLE_EXPIRES_IN)), None)
    }

    pub fn find_signed(id: &str, purpose: Option<&str>) -> Result<Option<Self>> {
        let Some(blob_id) = verifier()?.verified::<i64>(id, Some(purpose.unwrap_or(BLOB_SIGNED_ID_PURPOSE))) else {
            return Ok(None);
        };
        Self::find_by("id", blob_id)
    }

    pub fn find_signed_bang(id: &str, purpose: Option<&str>) -> Result<Self> {
        let blob_id: i64 = verifier()?.verify(id, Some(purpose.unwrap_or(BLOB_SIGNED_ID_PURPOSE)))?;
        Self::find(blob_id)
    }

    /// Resolves a signed ID submitted when attaching a blob to a model: accepts dedicated
    /// `attachable` tokens first, and falls back to general `blob_id` tokens when configured.
    pub fn find_signed_for_attach(token: &str) -> Result<Self> {
        let v = verifier()?;
        if let Some(blob_id) = v.verified::<i64>(token, Some(BLOB_ATTACHABLE_PURPOSE)) {
            return Self::find(blob_id);
        }
        if config().allow_attaching_blob_signed_ids {
            let blob_id: i64 = v.verify(token, Some(BLOB_SIGNED_ID_PURPOSE))?;
            return Self::find(blob_id);
        }
        Err(Error::Storage(StorageError::InvalidSignature("Invalid or expired attachable blob signature".into())))
    }

    // -- Metadata & classification -----------------------------------------

    pub fn filename(&self) -> Filename {
        Filename::new(&self.filename)
    }

    pub fn metadata_map(&self) -> BTreeMap<String, Json> {
        self.metadata.as_deref().and_then(|s| serde_json::from_str(s).ok()).unwrap_or_default()
    }

    pub fn set_metadata_map(&mut self, map: &BTreeMap<String, Json>) {
        self.metadata = Some(serde_json::to_string(map).unwrap_or_else(|_| "{}".into()));
    }

    pub fn set_metadata_value(&mut self, key: impl Into<String>, value: Json) {
        let mut map = self.metadata_map();
        map.insert(key.into(), value);
        self.set_metadata_map(&map);
    }

    pub fn custom_metadata(&self) -> BTreeMap<String, String> {
        self.metadata_map()
            .get("custom")
            .and_then(Json::as_object)
            .map_or_default(|obj| obj.iter().map(|(k, v)| (k.clone(), v.as_str().map_or_else(|| v.to_string(), str::to_string))).collect())
    }

    pub fn is_composed(&self) -> bool {
        self.metadata_map().get("composed").and_then(Json::as_bool).unwrap_or(false)
    }

    pub fn is_identified(&self) -> bool {
        self.metadata_map().get("identified").and_then(Json::as_bool).unwrap_or(false)
    }

    pub fn is_analyzed(&self) -> bool {
        self.metadata_map().get("analyzed").and_then(Json::as_bool).unwrap_or(false)
    }

    pub fn is_image(&self) -> bool {
        self.content_type.as_deref().is_some_and(|ct| media::canonical_media_type(ct).starts_with("image/"))
    }

    pub fn is_audio(&self) -> bool {
        self.content_type.as_deref().is_some_and(|ct| media::canonical_media_type(ct).starts_with("audio/"))
    }

    pub fn is_video(&self) -> bool {
        self.content_type.as_deref().is_some_and(|ct| media::canonical_media_type(ct).starts_with("video/"))
    }

    pub fn is_text(&self) -> bool {
        self.content_type.as_deref().is_some_and(|ct| media::canonical_media_type(ct).starts_with("text/"))
    }

    pub fn is_variable(&self) -> bool {
        self.content_type.as_deref().is_some_and(|ct| {
            let norm = media::canonical_media_type(ct);
            config().variable_content_types.iter().any(|v| v == &norm)
        })
    }

    pub fn is_previewable(&self) -> bool {
        config().previewers.iter().any(|p| p.accept(self))
    }

    pub fn is_representable(&self) -> bool {
        self.is_variable() || self.is_previewable()
    }

    pub fn is_web_image(&self) -> bool {
        self.content_type.as_deref().is_some_and(|ct| {
            let norm = media::canonical_media_type(ct);
            config().web_image_content_types.iter().any(|w| w == &norm)
        })
    }

    // -- Servable ----------------------------------------------------------

    pub fn content_type_for_serving(&self) -> String {
        media::content_type_for_serving(self.content_type.as_deref(), &config())
    }

    pub fn forced_disposition_for_serving(&self) -> Option<Disposition> {
        media::forced_disposition_for_serving(self.content_type.as_deref(), &config())
    }

    pub fn forcibly_serve_as_binary(&self) -> bool {
        media::forcibly_serve_as_binary(self.content_type.as_deref(), &config())
    }

    pub fn is_allowed_inline(&self) -> bool {
        media::is_allowed_inline(self.content_type.as_deref(), &config())
    }

    pub fn service_metadata(&self) -> ServiceMetadata {
        let custom_metadata = self.custom_metadata();
        if self.forcibly_serve_as_binary() {
            ServiceMetadata {
                content_type: Some(config().binary_content_type),
                disposition: Some(Disposition::Attachment),
                filename: Some(self.filename()),
                custom_metadata,
            }
        } else if !self.is_allowed_inline() {
            ServiceMetadata {
                content_type: self.content_type.clone(),
                disposition: Some(Disposition::Attachment),
                filename: Some(self.filename()),
                custom_metadata,
            }
        } else {
            ServiceMetadata { content_type: self.content_type.clone(), disposition: None, filename: None, custom_metadata }
        }
    }

    // -- Service I/O -------------------------------------------------------

    pub fn service(&self) -> Result<Arc<dyn Service>> {
        if self.service_name.is_empty() { default_service() } else { fetch_service(Some(&self.service_name)) }
    }

    pub fn unfurl(&mut self, bytes: &[u8], identify: bool) -> Result<()> {
        let svc = self.service()?;
        self.checksum = Some(svc.compute_checksum(bytes));
        self.byte_size = i64::try_from(bytes.len()).unwrap_or(i64::MAX);
        if identify {
            let ct = media::identify(bytes, Some(&self.filename), self.content_type.as_deref());
            self.content_type = Some(ct);
            self.set_metadata_value("identified", Json::Bool(true));
        }
        Ok(())
    }

    pub fn upload_without_unfurling(&self, bytes: &[u8]) -> Result<()> {
        self.service()?.upload(&self.key, bytes, &UploadOptions { checksum: self.checksum.clone(), metadata: self.service_metadata() })
    }

    pub fn download(&self) -> Result<Vec<u8>> {
        if let Some(local) = staged_bytes_for(&self.key) {
            return Ok(local.to_vec());
        }
        self.service()?.download(&self.key)
    }

    pub fn download_stream(&self, on_chunk: &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<()> {
        if let Some(local) = staged_bytes_for(&self.key) {
            for chunk in local.chunks(media::DEFAULT_CHUNK_SIZE) {
                on_chunk(chunk)?;
            }
            return Ok(());
        }
        self.service()?.download_stream(&self.key, on_chunk)
    }

    pub fn download_chunk(&self, range: std::ops::Range<u64>) -> Result<Vec<u8>> {
        if let Some(local) = staged_bytes_for(&self.key) {
            let start = usize::try_from(range.start).unwrap_or(usize::MAX).min(local.len());
            let end = usize::try_from(range.end).unwrap_or(usize::MAX).min(local.len());
            return Ok(local[start..end].to_vec());
        }
        self.service()?.download_chunk(&self.key, range)
    }

    pub fn open<T>(&self, tmpdir: Option<&Path>, mut f: impl FnMut(&Path) -> Result<T>) -> Result<T> {
        let suffix = self.tempfile_extension();
        if let Some(local) = staged_bytes_for(&self.key) {
            let mut builder = TempFileBuilder::new();
            builder.prefix("ActiveStorage-");
            if !suffix.is_empty() {
                builder.suffix(&suffix);
            }
            let mut file = match tmpdir {
                Some(dir) => builder.tempfile_in(dir)?,
                None => builder.tempfile()?,
            };
            file.write_all(&local)?;
            file.flush()?;
            return f(file.path());
        }
        let opts = OpenOptions {
            checksum: self.checksum.clone(),
            verify: self.checksum.is_some(),
            prefix: format!("ActiveStorage-{}-", self.id),
            suffix,
            tmpdir: tmpdir.map(Path::to_path_buf),
        };
        let mut out = None;
        self.service()?.open(&self.key, &opts, &mut |path| {
            out = Some(f(path));
            Ok(())
        })?;
        out.unwrap_or_else(|| Err(Error::Storage(StorageError::Error("open callback did not execute".into()))))
    }

    /// Keeps the uploaded extension only when it matches the blob's actual media type.
    fn tempfile_extension(&self) -> String {
        let ext = self.filename().extension_with_delimiter();
        if ext.is_empty() {
            return String::new();
        }
        let Some(for_ext) = media::mime_for_filename(&self.filename().sanitized()) else {
            return String::new();
        };
        let media_type = self.content_type.as_deref().map_or_default(media::canonical_media_type);
        if for_ext == media::BINARY || for_ext != media_type { String::new() } else { ext }
    }

    pub fn url(&self, expires_in: Option<Duration>, disposition: Disposition, filename: Option<Filename>) -> Result<String> {
        let eff_disp = self.forced_disposition_for_serving().unwrap_or(disposition);
        let opts = UrlOptions {
            expires_in: expires_in.unwrap_or_else(|| config().service_urls_expire_in),
            disposition: eff_disp,
            filename: filename.unwrap_or_else(|| self.filename()),
            content_type: Some(self.content_type_for_serving()),
        };
        self.service()?.url(&self.key, &opts)
    }

    pub fn service_url_for_direct_upload(&self, expires_in: Option<Duration>) -> Result<String> {
        self.service()?.url_for_direct_upload(&self.key, &self.direct_upload_options(expires_in))
    }

    pub fn service_headers_for_direct_upload(&self) -> Result<BTreeMap<String, String>> {
        Ok(self.service()?.headers_for_direct_upload(&self.key, &self.direct_upload_options(None)))
    }

    fn direct_upload_options(&self, expires_in: Option<Duration>) -> DirectUploadOptions {
        DirectUploadOptions {
            expires_in: expires_in.unwrap_or_else(|| config().service_urls_expire_in),
            content_type: self.content_type.clone(),
            content_length: u64::try_from(self.byte_size.max(0)).unwrap_or(0),
            checksum: self.checksum.clone().unwrap_or_default(),
            custom_metadata: self.custom_metadata(),
            disposition: self.forced_disposition_for_serving(),
            filename: Some(self.filename()),
        }
    }

    // -- Identifiable & Analyzable -----------------------------------------

    pub fn identify(&mut self) -> Result<()> {
        if self.is_identified() {
            return Ok(());
        }
        self.identify_without_saving()?;
        self.save()
    }

    pub fn identify_without_saving(&mut self) -> Result<()> {
        if self.is_identified() {
            return Ok(());
        }
        let head = self.download_chunk(0..4096).unwrap_or_default();
        let ct = media::identify(&head, Some(&self.filename), self.content_type.as_deref());
        self.content_type = Some(ct);
        self.set_metadata_value("identified", Json::Bool(true));
        Ok(())
    }

    pub fn analyze(&mut self) -> Result<()> {
        self.analyze_without_saving()?;
        self.save()
    }

    pub fn analyze_without_saving(&mut self) -> Result<()> {
        if !self.is_identified() {
            self.identify_without_saving()?;
        }
        let analyzers = config().analyzers;
        let extracted = match analyzers.iter().find(|a| a.accept(self)) {
            Some(a) => a.metadata(self)?,
            None => NullAnalyzer.metadata(self)?,
        };
        let mut map = self.metadata_map();
        for (k, v) in extracted {
            map.insert(k, v);
        }
        map.insert("analyzed".into(), Json::Bool(true));
        self.set_metadata_map(&map);
        Ok(())
    }

    pub fn analyze_later(&mut self) -> Result<()> {
        let should_enqueue = config().analyzers.iter().find(|a| a.accept(self)).is_some_and(|a| a.analyze_later());
        if should_enqueue {
            AnalyzeJob { blob: RecordRef::of(self)? }.perform_later()?;
            Ok(())
        } else {
            self.analyze()
        }
    }

    pub fn mirror_later(&self) -> Result<()> {
        self.service()?.mirror_later(&self.key, self.checksum.as_deref())
    }

    pub fn sync_metadata(&self) -> Result<()> {
        self.service()?.update_metadata(&self.key, &self.service_metadata())
    }

    // -- Representable -----------------------------------------------------

    fn default_variant_format(&self) -> &'static str {
        if self.is_web_image() { self.content_type.as_deref().and_then(media::extension_for_mime).unwrap_or("png") } else { "png" }
    }

    pub fn variant(&self, variation: impl Into<Variation>) -> Result<Variant> {
        if !self.is_variable() {
            return Err(Error::Storage(StorageError::Invariable(format!("Blob {} ({:?}) is not variable", self.id, self.content_type))));
        }
        let input: Variation = variation.into();
        let defaults = Transformations::new().format(self.default_variant_format());
        let merged = Variation::new(input.transformations().reverse_merge(&defaults));
        Ok(Variant::new(self.clone(), merged))
    }

    pub fn preview(&self, variation: impl Into<Variation>) -> Result<Preview> {
        if !self.is_previewable() {
            return Err(Error::Storage(StorageError::Unpreviewable(format!("Blob {} ({:?}) is not previewable", self.id, self.content_type))));
        }
        Ok(Preview::new(self.clone(), variation.into()))
    }

    pub fn representation(&self, variation: impl Into<Variation>) -> Result<Representation> {
        let v = variation.into();
        if self.is_variable() {
            Ok(Representation::Variant(self.variant(v)?))
        } else if self.is_previewable() {
            Ok(Representation::Preview(self.preview(v)?))
        } else {
            Err(Error::Storage(StorageError::Unrepresentable(format!("Blob {} ({:?}) is neither variable nor previewable", self.id, self.content_type))))
        }
    }

    // -- Purge & delete ----------------------------------------------------

    pub fn delete_from_service(&self) -> Result<()> {
        let svc = self.service()?;
        svc.delete(&self.key)
    }

    pub fn purge(&self) -> Result<()> {
        if Attachment::where_eq("blob_id", self.id).exists()? {
            return Ok(());
        }
        let mut purged = false;
        let tx = nails::transaction(|| {
            if Attachment::where_eq("blob_id", self.id).exists()? {
                return Ok(());
            }
            for rec in VariantRecord::where_eq("blob_id", self.id).load()? {
                rec.destroy()?;
            }
            if let Some(preview_att) = self.preview_image_attachment()? {
                preview_att.purge()?;
            }
            self.destroy()?;
            purged = true;
            Ok(())
        });
        match tx {
            Ok(()) if purged => {
                let blob = self.clone();
                nails::record::after_commit_fallible(move || blob.delete_from_service())
            }
            Ok(()) | Err(Error::InvalidForeignKey(_)) => Ok(()),
            Err(e) => Err(e),
        }
    }

    pub fn purge_later(&self) -> Result<()> {
        PurgeJob { blob: RecordRef::of(self)? }.perform_later()?;
        Ok(())
    }
}

/// `ActiveStorage::FixtureSet`: helper for creating test fixture blobs.
#[derive(Debug)]
pub struct FixtureSet;

impl FixtureSet {
    pub fn blob(path: impl AsRef<Path>, content_type: Option<&str>, service_name: Option<&str>) -> Result<Blob> {
        let path = path.as_ref();
        let bytes = std::fs::read(path)?;
        let filename = path.file_name().and_then(|n| n.to_str()).unwrap_or("fixture").to_string();
        let mut opts = CreateBlobOptions::new(filename);
        if let Some(ct) = content_type {
            opts = opts.content_type(ct);
        }
        if let Some(svc) = service_name {
            opts = opts.service_name(svc);
        }
        Blob::create_and_upload(&bytes, opts)
    }
}
