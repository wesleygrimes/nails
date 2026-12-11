//! `ActiveStorage::Blob` (including `Analyzable`, `Identifiable`,
//! `Representable`, and `Servable`).

use std::collections::BTreeMap;
use std::io::Write;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use nails::prelude::*;
use nails::storage::StorageError;
use serde_json::{Map, Value as Json};

use super::attachment::Attachment;
use super::preview::Preview;
use super::variant::{BlobVariant, Representation};
use super::variant_record::VariantRecord;
use super::variation::{Transformations, Variation, VariationInput};
use crate::analyzer::{Analyzer, NullAnalyzer};
use crate::config::config;
use crate::filename::Filename;
use crate::jobs::{AnalyzeJob, PurgeJob, SyncMetadataJob};
use crate::mime;
use crate::service::{DirectUploadOptions, OpenOptions, Service, ServiceMetadata, UploadOptions, UrlOptions, default_service, fetch_service, registry};
use crate::verifier::verifier;

/// Minimum token length for base36 keys (`ActiveStorage::Blob::MINIMUM_TOKEN_LENGTH`).
pub const MINIMUM_TOKEN_LENGTH: usize = 28;

const PROTECTED_METADATA: &[&str] = &["analyzed", "identified", "composed"];
const BASE36_ALPHABET: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";

/// Options for [`Blob::build_after_unfurling`], [`Blob::create_after_unfurling`],
/// and [`Blob::create_and_upload`].
#[derive(Clone, Debug)]
pub struct CreateBlobOptions {
    pub key: Option<String>,
    pub filename: String,
    pub content_type: Option<String>,
    pub metadata: Option<BTreeMap<String, Json>>,
    pub service_name: Option<String>,
    pub identify: bool,
}

impl CreateBlobOptions {
    pub fn new(filename: impl Into<String>) -> Self {
        Self { key: None, filename: filename.into(), content_type: None, metadata: None, service_name: None, identify: true }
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
    pub key: Option<String>,
    pub filename: String,
    pub byte_size: i64,
    pub checksum: String,
    pub content_type: Option<String>,
    pub metadata: Option<BTreeMap<String, Json>>,
    pub service_name: Option<String>,
}

impl DirectUploadBlobOptions {
    pub fn new(filename: impl Into<String>, byte_size: i64, checksum: impl Into<String>) -> Self {
        Self { key: None, filename: filename.into(), byte_size, checksum: checksum.into(), content_type: None, metadata: None, service_name: None }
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
    /// Temporary local bytes during upload/immediate analysis to avoid a round-trip download.
    #[nails(transient)]
    #[doc(hidden)]
    pub local_bytes: Option<Arc<[u8]>>,
}

impl Validations for Blob {
    fn validate(&self, errors: &mut Errors) {
        errors.validates_presence_of("service_name", &self.service_name);
        if !self.is_composed() && self.checksum.as_deref().is_none_or(|c| c.trim().is_empty()) {
            errors.add("checksum", "can't be blank");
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
            return Err(Error::InvalidForeignKey(format!("Cannot destroy ActiveStorage::Blob {} because attachments still reference it", self.id)));
        }
        if config().track_variants {
            for vr in VariantRecord::for_blob(self.id).load()? {
                vr.destroy()?;
            }
        }
        Ok(())
    }

    fn after_update(&self) -> Result<()> {
        self.touch_attachments()
    }

    fn after_update_commit(&self) -> Result<()> {
        if self.saved_change_to("content_type") || self.saved_change_to("metadata") {
            self.sync_metadata_later()?;
        }
        Ok(())
    }
}

impl Blob {
    /// Generates a lowercase base36 random key (`SecureRandom.base36(28)`).
    pub fn generate_unique_secure_token(length: usize) -> String {
        let mut bytes = vec![0u8; length];
        rand::fill(bytes.as_mut_slice());
        bytes.into_iter().map(|b| BASE36_ALPHABET[usize::from(b) % 36] as char).collect()
    }

    /// `ActiveStorage::Blob.unattached`: blobs with no `active_storage_attachments` rows.
    pub fn unattached() -> Relation<Self> {
        Self::query()
            .joins(r#"LEFT OUTER JOIN "active_storage_attachments" ON "active_storage_attachments"."blob_id" = "active_storage_blobs"."id""#)
            .where_(r#""active_storage_attachments"."id" IS NULL"#, &[])
    }

    pub fn find_by_key(key: &str) -> Result<Option<Self>> {
        Self::find_by("key", key)
    }

    /// `ActiveStorage::Blob.find_signed(id, purpose: :blob_id)`: returns `Ok(None)`
    /// on invalid/expired signature or missing record.
    pub fn find_signed(signed_id: &str, purpose: Option<&str>) -> Result<Option<Self>> {
        let Some(id) = verifier().verified::<i64>(signed_id, Some(purpose.unwrap_or("blob_id"))) else {
            return Ok(None);
        };
        Self::find_by("id", id)
    }

    /// `ActiveStorage::Blob.find_signed!(id, purpose: :blob_id)`: returns
    /// `StorageError::InvalidSignature` on invalid signature or `RecordNotFound`
    /// if the record was deleted.
    pub fn find_signed_bang(signed_id: &str, purpose: Option<&str>) -> Result<Self> {
        let id: i64 = verifier().verify(signed_id, Some(purpose.unwrap_or("blob_id")))?;
        Self::find(id)
    }

    /// `ActiveStorage::Blob.build_after_unfurling`
    pub fn build_after_unfurling(bytes: &[u8], opts: CreateBlobOptions) -> Result<Self> {
        let service_name = match opts.service_name {
            Some(name) => name,
            None => default_service()?.name().to_string(),
        };
        let mut blob = Self {
            key: opts.key.unwrap_or_else(|| Self::generate_unique_secure_token(MINIMUM_TOKEN_LENGTH)),
            filename: opts.filename,
            content_type: opts.content_type,
            metadata: Some(serde_json::to_string(&opts.metadata.unwrap_or_default()).unwrap_or_else(|_| "{}".into())),
            service_name,
            ..Self::default()
        };
        blob.unfurl(bytes, opts.identify)?;
        Ok(blob)
    }

    /// `ActiveStorage::Blob.create_after_unfurling!`
    pub fn create_after_unfurling(bytes: &[u8], opts: CreateBlobOptions) -> Result<Self> {
        let mut blob = Self::build_after_unfurling(bytes, opts)?;
        blob.save()?;
        Ok(blob)
    }

    /// `ActiveStorage::Blob.create_and_upload!`: saves the blob row before
    /// uploading bytes so key uniqueness is enforced prior to storage writes.
    pub fn create_and_upload(bytes: &[u8], opts: CreateBlobOptions) -> Result<Self> {
        let blob = Self::create_after_unfurling(bytes, opts)?;
        blob.upload_without_unfurling(bytes)?;
        Ok(blob)
    }

    /// `ActiveStorage::Blob.create_before_direct_upload!`: saves metadata without
    /// uploading bytes; strips protected metadata flags (`analyzed`, `identified`, `composed`).
    pub fn create_before_direct_upload(opts: DirectUploadBlobOptions) -> Result<Self> {
        let service_name = match opts.service_name {
            Some(name) => name,
            None => default_service()?.name().to_string(),
        };
        let mut filtered = opts.metadata.unwrap_or_default();
        for key in PROTECTED_METADATA {
            filtered.remove(*key);
        }
        let mut blob = Self {
            key: opts.key.unwrap_or_else(|| Self::generate_unique_secure_token(MINIMUM_TOKEN_LENGTH)),
            filename: opts.filename,
            content_type: opts.content_type,
            metadata: Some(serde_json::to_string(&filtered).unwrap_or_else(|_| "{}".into())),
            service_name,
            byte_size: opts.byte_size,
            checksum: Some(opts.checksum),
            ..Self::default()
        };
        blob.save()?;
        Ok(blob)
    }

    /// `ActiveStorage::Blob.compose(blobs, filename:, ...)`: concatenates
    /// persisted blobs into one composed blob.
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
        let ct = content_type.or_else(|| blobs.iter().find_map(|b| b.content_type.clone()));
        let total_size: i64 = blobs.iter().map(|b| b.byte_size).sum();
        let service_name = blobs.first().map_or_else(|| default_service().map_or_default(|s| s.name().to_string()), |b| b.service_name.clone());
        let mut combined = Self {
            key: key.unwrap_or_else(|| Self::generate_unique_secure_token(MINIMUM_TOKEN_LENGTH)),
            filename: filename.into(),
            content_type: ct,
            metadata: Some(serde_json::to_string(&metadata.unwrap_or_default()).unwrap_or_else(|_| "{}".into())),
            service_name,
            byte_size: total_size,
            checksum: None,
            ..Self::default()
        };
        let keys: Vec<String> = blobs.iter().map(|b| b.key.clone()).collect();
        combined.compose_keys(&keys)?;
        combined.save()?;
        Ok(combined)
    }

    pub fn compose_keys(&mut self, keys: &[String]) -> Result<()> {
        self.set_metadata_value("composed", Json::Bool(true));
        self.service()?.compose(keys, &self.key, &self.service_metadata())
    }

    // -- Signed IDs --------------------------------------------------------

    /// `blob.signed_id(purpose: :blob_id, expires_in: nil, expires_at: nil)`
    pub fn signed_id(&self, purpose: Option<&str>, expires_in: Option<Duration>, expires_at: Option<DateTime>) -> Result<String> {
        verifier().generate(&self.id, Some(purpose.unwrap_or("blob_id")), expires_in, expires_at)
    }

    // -- Filename & Metadata -----------------------------------------------

    pub fn filename(&self) -> Filename {
        Filename::new(&self.filename)
    }

    pub fn metadata_map(&self) -> BTreeMap<String, Json> {
        self.metadata.as_deref().and_then(|raw| serde_json::from_str::<BTreeMap<String, Json>>(raw).ok()).unwrap_or_default()
    }

    pub fn set_metadata_map(&mut self, map: &BTreeMap<String, Json>) {
        self.metadata = Some(serde_json::to_string(map).unwrap_or_else(|_| "{}".into()));
    }

    pub fn set_metadata_value(&mut self, key: impl Into<String>, value: Json) {
        let mut map = self.metadata_map();
        map.insert(key.into(), value);
        self.set_metadata_map(&map);
    }

    pub fn merge_metadata(&mut self, extra: BTreeMap<String, Json>) {
        let mut map = self.metadata_map();
        map.extend(extra);
        self.set_metadata_map(&map);
    }

    pub fn is_analyzed(&self) -> bool {
        self.metadata_map().get("analyzed").and_then(Json::as_bool).unwrap_or(false)
    }

    pub fn is_identified(&self) -> bool {
        self.metadata_map().get("identified").and_then(Json::as_bool).unwrap_or(false)
    }

    pub fn is_composed(&self) -> bool {
        self.metadata_map().get("composed").and_then(Json::as_bool).unwrap_or(false)
    }

    pub fn custom_metadata(&self) -> BTreeMap<String, String> {
        self.metadata_map()
            .get("custom")
            .and_then(Json::as_object)
            .map_or_default(|obj| obj.iter().map(|(k, v)| (k.clone(), v.as_str().map_or_else(|| v.to_string(), str::to_string))).collect())
    }

    pub fn set_custom_metadata(&mut self, custom: BTreeMap<String, String>) {
        let obj: Map<String, Json> = custom.into_iter().map(|(k, v)| (k, Json::String(v))).collect();
        self.set_metadata_value("custom", Json::Object(obj));
    }

    // -- Content-type predicates -------------------------------------------

    pub fn is_image(&self) -> bool {
        self.content_type.as_deref().is_some_and(|ct| ct.starts_with("image"))
    }

    pub fn is_audio(&self) -> bool {
        self.content_type.as_deref().is_some_and(|ct| ct.starts_with("audio"))
    }

    pub fn is_video(&self) -> bool {
        self.content_type.as_deref().is_some_and(|ct| ct.starts_with("video"))
    }

    pub fn is_text(&self) -> bool {
        self.content_type.as_deref().is_some_and(|ct| ct.starts_with("text"))
    }

    pub fn is_pdf(&self) -> bool {
        mime::is_child_of(self.content_type.as_deref(), "application/pdf")
    }

    pub fn is_web_image(&self) -> bool {
        self.content_type.as_deref().is_some_and(|ct| config().web_image_content_types.iter().any(|w| w == ct))
    }

    // -- Servable ----------------------------------------------------------

    pub fn content_type_for_serving(&self) -> String {
        if self.forcibly_serve_as_binary() { config().binary_content_type } else { self.content_type.clone().unwrap_or_else(|| config().binary_content_type) }
    }

    pub fn forced_disposition_for_serving(&self) -> Option<Disposition> {
        if self.forcibly_serve_as_binary() || !self.is_allowed_inline() { Some(Disposition::Attachment) } else { None }
    }

    pub fn forcibly_serve_as_binary(&self) -> bool {
        self.content_type.as_deref().is_some_and(|ct| config().content_types_to_serve_as_binary.iter().any(|b| b == ct))
    }

    pub fn is_allowed_inline(&self) -> bool {
        self.content_type.as_deref().is_some_and(|ct| config().content_types_allowed_inline.iter().any(|a| a == ct))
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

    // -- Service access & IO -----------------------------------------------

    pub fn service(&self) -> Result<Arc<dyn Service>> {
        if self.service_name.is_empty() { default_service() } else { fetch_service(Some(&self.service_name)) }
    }

    pub fn unfurl(&mut self, bytes: &[u8], identify: bool) -> Result<()> {
        let svc = self.service()?;
        self.checksum = Some(svc.compute_checksum(bytes));
        if self.content_type.is_none() || identify {
            self.content_type = Some(mime::identify(bytes, Some(&self.filename().sanitized()), self.content_type.as_deref()));
        }
        self.byte_size = i64::try_from(bytes.len()).unwrap_or(i64::MAX);
        self.set_metadata_value("identified", Json::Bool(true));
        Ok(())
    }

    pub fn upload(&mut self, bytes: &[u8], identify: bool) -> Result<()> {
        self.unfurl(bytes, identify)?;
        self.upload_without_unfurling(bytes)
    }

    pub fn upload_without_unfurling(&self, bytes: &[u8]) -> Result<()> {
        let opts = UploadOptions { checksum: self.checksum.clone(), metadata: self.service_metadata() };
        self.service()?.upload(&self.key, bytes, &opts)
    }

    pub fn url(&self, expires_in: Option<Duration>, disposition: Disposition, filename: Option<Filename>) -> Result<String> {
        let opts = UrlOptions {
            expires_in: expires_in.unwrap_or_else(|| config().service_urls_expire_in),
            filename: filename.unwrap_or_else(|| self.filename()),
            content_type: Some(self.content_type_for_serving()),
            disposition: self.forced_disposition_for_serving().unwrap_or(disposition),
        };
        self.service()?.url(&self.key, &opts)
    }

    pub fn service_url_for_direct_upload(&self, expires_in: Option<Duration>) -> Result<String> {
        let opts = self.direct_upload_options(expires_in);
        self.service()?.url_for_direct_upload(&self.key, &opts)
    }

    pub fn service_headers_for_direct_upload(&self) -> Result<BTreeMap<String, String>> {
        let opts = self.direct_upload_options(None);
        Ok(self.service()?.headers_for_direct_upload(&self.key, &opts))
    }

    fn direct_upload_options(&self, expires_in: Option<Duration>) -> DirectUploadOptions {
        DirectUploadOptions {
            expires_in: expires_in.unwrap_or_else(|| config().service_urls_expire_in),
            filename: Some(self.filename()),
            content_type: self.content_type.clone(),
            content_length: u64::try_from(self.byte_size.max(0)).unwrap_or(0),
            checksum: self.checksum.clone().unwrap_or_default(),
            disposition: self.forced_disposition_for_serving(),
            custom_metadata: self.custom_metadata(),
        }
    }

    pub fn download(&self) -> Result<Vec<u8>> {
        self.service()?.download(&self.key)
    }

    pub fn download_stream(&self, on_chunk: &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<()> {
        self.service()?.download_stream(&self.key, on_chunk)
    }

    pub fn download_chunk(&self, range: Range<u64>) -> Result<Vec<u8>> {
        self.service()?.download_chunk(&self.key, range)
    }

    /// `blob.open(tmpdir:) { |file| ... }`: downloads to a verified temporary
    /// file (or writes `local_bytes` without downloading during fresh upload)
    /// and cleans up the tempfile afterward.
    pub fn open<T>(&self, tmpdir: Option<&Path>, mut f: impl FnMut(&Path) -> Result<T>) -> Result<T> {
        let suffix = self.tempfile_extension();
        let prefix = format!("ActiveStorage-{}-", self.id);
        if let Some(local) = &self.local_bytes {
            let mut builder = tempfile::Builder::new();
            builder.prefix(&prefix).suffix(&suffix);
            let mut tmp = match tmpdir {
                Some(dir) => builder.tempfile_in(dir)?,
                None => builder.tempfile()?,
            };
            tmp.as_file_mut().write_all(local)?;
            tmp.as_file_mut().flush()?;
            return f(tmp.path());
        }
        let opts = OpenOptions { checksum: self.checksum.clone(), verify: !self.is_composed(), prefix, suffix, tmpdir: tmpdir.map(PathBuf::from) };
        let mut result: Option<Result<T>> = None;
        self.service()?.open(&self.key, &opts, &mut |path| {
            result = Some(f(path));
            Ok(())
        })?;
        result.unwrap_or_else(|| Err(Error::Storage(StorageError::Error("open callback did not execute".into()))))
    }

    /// Keeps the uploaded extension only when it denotes the blob's media type
    /// (preventing tools like `FFmpeg` from treating a `.avs` file as `AviSynth`).
    pub(crate) fn tempfile_extension(&self) -> String {
        let ext = self.filename().extension_with_delimiter();
        if ext.is_empty() {
            return String::new();
        }
        let Some(type_for_ext) = mime::mime_for_filename(&self.filename().sanitized()) else {
            return String::new();
        };
        let media = self.content_type.as_deref().map_or_default(mime::canonical_media_type);
        if type_for_ext == mime::BINARY || type_for_ext != media {
            return String::new();
        }
        ext
    }

    // -- Identifiable ------------------------------------------------------

    pub fn identify(&mut self) -> Result<()> {
        self.identify_without_saving()?;
        self.save()
    }

    pub fn identify_without_saving(&mut self) -> Result<()> {
        if !self.is_identified() {
            let chunk = if self.byte_size > 0 { self.service()?.download_chunk(&self.key, 0..4096)? } else { Vec::new() };
            self.content_type = Some(mime::identify(&chunk, Some(&self.filename().sanitized()), self.content_type.as_deref()));
            self.set_metadata_value("identified", Json::Bool(true));
        }
        Ok(())
    }

    // -- Analyzable --------------------------------------------------------

    pub fn analyze(&mut self) -> Result<()> {
        self.analyze_without_saving()?;
        self.save()
    }

    pub fn analyze_without_saving(&mut self) -> Result<()> {
        let mut extracted = self.select_analyzer().metadata(self)?;
        extracted.insert("analyzed".into(), Json::Bool(true));
        self.merge_metadata(extracted);
        Ok(())
    }

    pub fn analyze_later(&mut self) -> Result<()> {
        if self.select_analyzer().analyze_later() {
            AnalyzeJob { blob: RecordRef::of(self)? }.perform_later()?;
            Ok(())
        } else {
            self.analyze()
        }
    }

    fn select_analyzer(&self) -> Arc<dyn Analyzer> {
        config().analyzers.into_iter().find(|a| a.accept(self)).unwrap_or_else(|| Arc::new(NullAnalyzer))
    }

    // -- Representable -----------------------------------------------------

    pub fn is_variable(&self) -> bool {
        self.content_type.as_deref().is_some_and(|ct| config().variable_content_types.iter().any(|v| v == ct))
    }

    pub fn is_previewable(&self) -> bool {
        config().previewers.iter().any(|p| p.accept(self))
    }

    pub fn is_representable(&self) -> bool {
        self.is_variable() || self.is_previewable()
    }

    pub fn variant(&self, input: impl Into<VariationInput>) -> Result<BlobVariant> {
        if !self.is_variable() {
            return Err(Error::Storage(StorageError::Invariable(format!("Can't transform blob with ID={} and content_type={:?}", self.id, self.content_type))));
        }
        let defaults = Transformations::new().format(self.default_variant_format());
        let variation = Variation::wrap(input.into())?.default_to(&defaults);
        Ok(BlobVariant::new(self.clone(), variation))
    }

    pub fn preview(&self, input: impl Into<VariationInput>) -> Result<Preview> {
        if !self.is_previewable() {
            return Err(Error::Storage(StorageError::Unpreviewable(format!(
                "No previewer found for blob with ID={} and content_type={:?}",
                self.id, self.content_type
            ))));
        }
        let variation = Variation::wrap(input.into())?;
        Ok(Preview::new(self.clone(), variation))
    }

    pub fn representation(&self, input: impl Into<VariationInput>) -> Result<Representation> {
        if self.is_previewable() {
            Ok(Representation::Preview(self.preview(input)?))
        } else if self.is_variable() {
            Ok(Representation::Variant(self.variant(input)?))
        } else {
            Err(Error::Storage(StorageError::Unrepresentable(format!(
                "No previewer found and can't transform blob with ID={} and content_type={:?}",
                self.id, self.content_type
            ))))
        }
    }

    fn default_variant_format(&self) -> String {
        if self.is_web_image() {
            let ext = self.filename().extension();
            if !ext.is_empty() && mime::mime_for_extension(&ext).as_deref() == self.content_type.as_deref() {
                return ext;
            }
            if let Some(ct) = self.content_type.as_deref()
                && let Some(ext) = mime::extension_for_mime(ct)
            {
                return ext.to_string();
            }
        }
        "png".into()
    }

    // -- Lifecycle / Maintenance -------------------------------------------

    pub fn mirror_later(&self) -> Result<()> {
        self.service()?.mirror_later(&self.key, self.checksum.as_deref())
    }

    pub fn delete_from_service(&self) -> Result<()> {
        let svc = self.service()?;
        svc.delete(&self.key)?;
        if self.is_image() {
            svc.delete_prefixed(&format!("variants/{}/", self.key))?;
        }
        Ok(())
    }

    /// `blob.purge`: destroys the DB record and deletes the backing file(s).
    /// Silently no-ops if another attachment still references this blob (`InvalidForeignKey`).
    pub fn purge(&self) -> Result<()> {
        match self.destroy() {
            Ok(()) => {
                if self.is_persisted() {
                    self.delete_from_service()?;
                }
                Ok(())
            }
            Err(Error::InvalidForeignKey(_)) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// `blob.purge_later`: enqueues [`PurgeJob`].
    pub fn purge_later(&self) -> Result<()> {
        PurgeJob { blob: RecordRef::of(self)? }.perform_later()?;
        Ok(())
    }

    pub fn sync_metadata(&self) -> Result<()> {
        let meta = self.service_metadata();
        if !meta.is_empty() {
            self.service()?.update_metadata(&self.key, &meta)?;
        }
        Ok(())
    }

    fn sync_metadata_later(&self) -> Result<()> {
        SyncMetadataJob { blob: RecordRef::of(self)? }.perform_later()?;
        Ok(())
    }

    pub fn attachments(&self) -> Relation<Attachment> {
        Attachment::where_eq("blob_id", self.id)
    }

    fn touch_attachments(&self) -> Result<()> {
        if !config().touch_attachment_records {
            return Ok(());
        }
        for att in self.attachments().load()? {
            att.touch_record_preserving_lock_version()?;
        }
        Ok(())
    }
}
