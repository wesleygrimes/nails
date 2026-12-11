//! `ActiveStorage::Variant`, `ActiveStorage::VariantWithRecord`, and unified
//! [`BlobVariant`] / [`Representation`] types.

use std::time::Duration;

use nails::Disposition;
use nails::error::{Error, Result};
use nails::record::Model;
use serde::Serialize;
use sha2::{Digest, Sha256};

use super::blob::Blob;
use super::preview::Preview;
use super::variant_record::VariantRecord;
use super::variation::Variation;
use crate::attached::{Attachable, AttachableInput};
use crate::config::config;
use crate::filename::Filename;
use crate::service::{ServiceMetadata, UploadOptions, UrlOptions};

/// `ActiveStorage::Variant` (untracked: stored directly at `"variants/<blob.key>/<sha256>"`).
#[derive(Clone, Debug)]
pub struct Variant {
    blob: Blob,
    variation: Variation,
}

impl Variant {
    pub fn new(blob: Blob, variation: Variation) -> Self {
        Self { blob, variation }
    }

    pub fn blob(&self) -> &Blob {
        &self.blob
    }

    pub fn variation(&self) -> &Variation {
        &self.variation
    }

    pub fn key(&self) -> Result<String> {
        let vkey = self.variation.key()?;
        let digest = hex::encode(Sha256::digest(vkey.as_bytes()));
        Ok(format!("variants/{}/{digest}", self.blob.key))
    }

    pub fn filename(&self) -> Result<Filename> {
        let ext = self.variation.format()?.to_ascii_lowercase();
        Ok(Filename::new(format!("{}.{ext}", self.blob.filename().base())))
    }

    pub fn content_type(&self) -> Result<String> {
        self.variation.content_type()
    }

    pub fn content_type_for_serving(&self) -> Result<String> {
        let ct = self.content_type()?;
        let cfg = config();
        if cfg.content_types_to_serve_as_binary.iter().any(|c| c == &ct) { Ok(cfg.binary_content_type) } else { Ok(ct) }
    }

    pub fn forced_disposition_for_serving(&self) -> Result<Option<Disposition>> {
        let ct = self.content_type()?;
        let cfg = config();
        if cfg.content_types_to_serve_as_binary.iter().any(|c| c == &ct) || !cfg.content_types_allowed_inline.iter().any(|c| c == &ct) {
            Ok(Some(Disposition::Attachment))
        } else {
            Ok(None)
        }
    }

    pub fn is_processed(&self) -> Result<bool> {
        let svc = self.blob.service()?;
        svc.exists(&self.key()?)
    }

    pub fn processed(self) -> Result<Self> {
        if !self.is_processed()? {
            self.process()?;
        }
        Ok(self)
    }

    fn process(&self) -> Result<()> {
        let key = self.key()?;
        let ct = self.content_type()?;
        let svc = self.blob.service()?;
        self.blob.open(None, |input| {
            self.variation.transform(input, |output| {
                let bytes = std::fs::read(output)?;
                let opts = UploadOptions { checksum: None, metadata: ServiceMetadata { content_type: Some(ct.clone()), ..ServiceMetadata::default() } };
                svc.upload(&key, &bytes, &opts)
            })
        })
    }

    pub fn url(&self, expires_in: Option<Duration>, disposition: Disposition) -> Result<String> {
        let svc = self.blob.service()?;
        let opts = UrlOptions {
            expires_in: expires_in.unwrap_or_else(|| config().service_urls_expire_in),
            filename: self.filename()?,
            content_type: Some(self.content_type_for_serving()?),
            disposition: self.forced_disposition_for_serving()?.unwrap_or(disposition),
        };
        svc.url(&self.key()?, &opts)
    }

    pub fn download(&self) -> Result<Vec<u8>> {
        self.blob.service()?.download(&self.key()?)
    }

    pub fn download_stream(&self, on_chunk: &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<()> {
        self.blob.service()?.download_stream(&self.key()?, on_chunk)
    }

    pub fn destroy(&self) -> Result<()> {
        self.blob.service()?.delete(&self.key()?)
    }
}

/// `ActiveStorage::VariantWithRecord` (tracked in `active_storage_variant_records`).
#[derive(Clone, Debug)]
pub struct VariantWithRecord {
    blob: Blob,
    variation: Variation,
    record: Option<VariantRecord>,
}

impl VariantWithRecord {
    pub fn new(blob: Blob, variation: Variation) -> Self {
        Self { blob, variation, record: None }
    }

    pub fn blob(&self) -> &Blob {
        &self.blob
    }

    pub fn variation(&self) -> &Variation {
        &self.variation
    }

    pub fn filename(&self) -> Result<Filename> {
        let ext = self.variation.format()?.to_ascii_lowercase();
        Ok(Filename::new(format!("{}.{ext}", self.blob.filename().base())))
    }

    pub fn content_type(&self) -> Result<String> {
        self.variation.content_type()
    }

    pub fn content_type_for_serving(&self) -> Result<String> {
        let ct = self.content_type()?;
        let cfg = config();
        if cfg.content_types_to_serve_as_binary.iter().any(|c| c == &ct) { Ok(cfg.binary_content_type) } else { Ok(ct) }
    }

    pub fn forced_disposition_for_serving(&self) -> Result<Option<Disposition>> {
        let ct = self.content_type()?;
        let cfg = config();
        if cfg.content_types_to_serve_as_binary.iter().any(|c| c == &ct) || !cfg.content_types_allowed_inline.iter().any(|c| c == &ct) {
            Ok(Some(Disposition::Attachment))
        } else {
            Ok(None)
        }
    }

    fn find_record(&self) -> Result<Option<VariantRecord>> {
        if let Some(ref r) = self.record {
            return Ok(Some(r.clone()));
        }
        VariantRecord::find_for_blob(self.blob.id, &self.variation.digest())
    }

    pub fn is_processed(&self) -> Result<bool> {
        Ok(self.find_record()?.is_some())
    }

    pub fn image_blob(&self) -> Result<Option<Blob>> {
        let Some(rec) = self.find_record()? else {
            return Ok(None);
        };
        rec.image_blob()
    }

    pub fn processed(mut self) -> Result<Self> {
        if let Some(existing) = self.find_record()? {
            self.record = Some(existing);
            return Ok(self);
        }
        let digest = self.variation.digest();
        let filename = self.filename()?.sanitized();
        let ct = self.variation.content_type()?;
        let service_name = self.blob.service_name.clone();

        let mut output_bytes = Vec::new();
        self.blob.open(None, |input| {
            self.variation.transform(input, |output| {
                output_bytes = std::fs::read(output)?;
                Ok(())
            })
        })?;

        let mut rec = VariantRecord { blob_id: self.blob.id, variation_digest: digest.clone(), ..VariantRecord::default() };
        let attachable = Attachable::new(output_bytes, filename).content_type(ct).service_name(service_name);
        rec.set_image(AttachableInput::Attachable(attachable));
        match rec.save() {
            Ok(()) => {
                self.record = Some(rec);
                Ok(self)
            }
            Err(Error::RecordNotUnique(_)) => {
                // Concurrent worker inserted the same variant record first (create_or_find_by!).
                self.record = VariantRecord::find_for_blob(self.blob.id, &digest)?;
                Ok(self)
            }
            Err(e) => Err(e),
        }
    }

    pub fn key(&self) -> Result<Option<String>> {
        Ok(self.image_blob()?.map(|b| b.key))
    }

    pub fn url(&self, expires_in: Option<Duration>, disposition: Disposition) -> Result<Option<String>> {
        match self.image_blob()? {
            Some(blob) => Ok(Some(blob.url(expires_in, disposition, None)?)),
            None => Ok(None),
        }
    }

    pub fn download(&self) -> Result<Option<Vec<u8>>> {
        match self.image_blob()? {
            Some(blob) => Ok(Some(blob.download()?)),
            None => Ok(None),
        }
    }

    pub fn download_stream(&self, on_chunk: &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<()> {
        if let Some(blob) = self.image_blob()? {
            blob.download_stream(on_chunk)?;
        }
        Ok(())
    }

    pub fn destroy(&mut self) -> Result<()> {
        if let Some(rec) = self.find_record()? {
            rec.destroy()?;
            self.record = None;
        }
        Ok(())
    }
}

/// Either an untracked [`Variant`] or database-backed [`VariantWithRecord`]
/// depending on `config().track_variants`.
#[derive(Clone, Debug)]
pub enum BlobVariant {
    Untracked(Variant),
    Tracked(VariantWithRecord),
}

impl BlobVariant {
    pub fn new(blob: Blob, variation: Variation) -> Self {
        if config().track_variants { Self::Tracked(VariantWithRecord::new(blob, variation)) } else { Self::Untracked(Variant::new(blob, variation)) }
    }

    pub fn blob(&self) -> &Blob {
        match self {
            Self::Untracked(v) => v.blob(),
            Self::Tracked(v) => v.blob(),
        }
    }

    pub fn variation(&self) -> &Variation {
        match self {
            Self::Untracked(v) => v.variation(),
            Self::Tracked(v) => v.variation(),
        }
    }

    pub fn is_processed(&self) -> Result<bool> {
        match self {
            Self::Untracked(v) => v.is_processed(),
            Self::Tracked(v) => v.is_processed(),
        }
    }

    pub fn processed(self) -> Result<Self> {
        match self {
            Self::Untracked(v) => Ok(Self::Untracked(v.processed()?)),
            Self::Tracked(v) => Ok(Self::Tracked(v.processed()?)),
        }
    }

    pub fn filename(&self) -> Result<Filename> {
        match self {
            Self::Untracked(v) => v.filename(),
            Self::Tracked(v) => v.filename(),
        }
    }

    pub fn content_type(&self) -> Result<String> {
        match self {
            Self::Untracked(v) => v.content_type(),
            Self::Tracked(v) => v.content_type(),
        }
    }

    pub fn content_type_for_serving(&self) -> Result<String> {
        match self {
            Self::Untracked(v) => v.content_type_for_serving(),
            Self::Tracked(v) => v.content_type_for_serving(),
        }
    }

    pub fn forced_disposition_for_serving(&self) -> Result<Option<Disposition>> {
        match self {
            Self::Untracked(v) => v.forced_disposition_for_serving(),
            Self::Tracked(v) => v.forced_disposition_for_serving(),
        }
    }

    pub fn key(&self) -> Result<Option<String>> {
        match self {
            Self::Untracked(v) => Ok(Some(v.key()?)),
            Self::Tracked(v) => v.key(),
        }
    }

    pub fn url(&self, expires_in: Option<Duration>, disposition: Disposition) -> Result<String> {
        match self {
            Self::Untracked(v) => v.url(expires_in, disposition),
            Self::Tracked(v) => v
                .url(expires_in, disposition)?
                .ok_or_else(|| Error::Storage(nails::storage::StorageError::Unprocessed("Variant has not been processed".into()))),
        }
    }

    pub fn download(&self) -> Result<Vec<u8>> {
        match self {
            Self::Untracked(v) => v.download(),
            Self::Tracked(v) => v.download()?.ok_or_else(|| Error::Storage(nails::storage::StorageError::Unprocessed("Variant has not been processed".into()))),
        }
    }

    pub fn download_stream(&self, on_chunk: &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<()> {
        match self {
            Self::Untracked(v) => v.download_stream(on_chunk),
            Self::Tracked(v) => v.download_stream(on_chunk),
        }
    }

    pub fn destroy(&mut self) -> Result<()> {
        match self {
            Self::Untracked(v) => v.destroy(),
            Self::Tracked(v) => v.destroy(),
        }
    }
}

impl Serialize for BlobVariant {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serialize_representation(self.blob(), self.variation(), serializer)
    }
}

/// Either a [`BlobVariant`] (for variable images) or a [`Preview`] (for videos/PDFs).
#[derive(Clone, Debug)]
pub enum Representation {
    Variant(BlobVariant),
    Preview(Preview),
}

impl Representation {
    pub fn blob(&self) -> &Blob {
        match self {
            Self::Variant(v) => v.blob(),
            Self::Preview(p) => p.blob(),
        }
    }

    pub fn variation(&self) -> &Variation {
        match self {
            Self::Variant(v) => v.variation(),
            Self::Preview(p) => p.variation(),
        }
    }

    pub fn is_processed(&self) -> Result<bool> {
        match self {
            Self::Variant(v) => v.is_processed(),
            Self::Preview(p) => p.is_processed(),
        }
    }

    pub fn processed(self) -> Result<Self> {
        match self {
            Self::Variant(v) => Ok(Self::Variant(v.processed()?)),
            Self::Preview(p) => Ok(Self::Preview(p.processed()?)),
        }
    }

    pub fn filename(&self) -> Result<Filename> {
        match self {
            Self::Variant(v) => v.filename(),
            Self::Preview(p) => p.filename(),
        }
    }

    pub fn content_type_for_serving(&self) -> Result<String> {
        match self {
            Self::Variant(v) => v.content_type_for_serving(),
            Self::Preview(p) => p.content_type_for_serving(),
        }
    }

    pub fn forced_disposition_for_serving(&self) -> Result<Option<Disposition>> {
        match self {
            Self::Variant(v) => v.forced_disposition_for_serving(),
            Self::Preview(p) => p.forced_disposition_for_serving(),
        }
    }

    pub fn url(&self, expires_in: Option<Duration>, disposition: Disposition) -> Result<String> {
        match self {
            Self::Variant(v) => v.url(expires_in, disposition),
            Self::Preview(p) => p.url(expires_in, disposition),
        }
    }

    pub fn download(&self) -> Result<Vec<u8>> {
        match self {
            Self::Variant(v) => v.download(),
            Self::Preview(p) => p.download(),
        }
    }

    pub fn download_stream(&self, on_chunk: &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<()> {
        match self {
            Self::Variant(v) => v.download_stream(on_chunk),
            Self::Preview(p) => p.download_stream(on_chunk),
        }
    }
}

impl Serialize for Representation {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serialize_representation(self.blob(), self.variation(), serializer)
    }
}

pub(crate) fn serialize_representation<S: serde::Serializer>(blob: &Blob, variation: &Variation, serializer: S) -> std::result::Result<S::Ok, S::Error> {
    use serde::ser::SerializeMap;
    let mut map = serializer.serialize_map(Some(4))?;
    map.serialize_entry("__nails_storage_kind", "representation")?;
    map.serialize_entry("blob_id", &blob.id)?;
    map.serialize_entry("variation_key", &variation.key().unwrap_or_default())?;
    map.serialize_entry("filename", &blob.filename().sanitized())?;
    map.end()
}
