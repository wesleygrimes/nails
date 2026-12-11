//! `ActiveStorage::Preview`: extracts a preview image from a non-image blob
//! (PDF or video) via a registered [`crate::previewer::Previewer`] and optionally
//! applies a [`Variation`] to the preview image.

use std::time::Duration;

use nails::Disposition;
use nails::error::{Error, Result};
use nails::storage::StorageError;
use serde::Serialize;

use super::blob::Blob;
use super::variant::{BlobVariant, serialize_representation};
use super::variation::Variation;
use crate::config::config;
use crate::filename::Filename;

/// `ActiveStorage::Preview`
#[derive(Clone, Debug)]
pub struct Preview {
    blob: Blob,
    variation: Variation,
}

impl Preview {
    pub fn new(blob: Blob, variation: Variation) -> Self {
        Self { blob, variation }
    }

    pub fn blob(&self) -> &Blob {
        &self.blob
    }

    pub fn variation(&self) -> &Variation {
        &self.variation
    }

    fn has_variant(&self) -> bool {
        !self.variation.transformations().is_empty()
    }

    /// Returns the attached preview image blob (`blob.preview_image_blob`).
    pub fn image_blob(&self) -> Result<Option<Blob>> {
        self.blob.preview_image_blob()
    }

    pub fn is_processed(&self) -> Result<bool> {
        Ok(self.image_blob()?.is_some())
    }

    /// Generates and attaches the preview image if not already processed, and
    /// processes its variant when transformations are present.
    pub fn processed(mut self) -> Result<Self> {
        if !self.is_processed()? {
            self.process()?;
        }
        if self.has_variant()
            && let Some(img) = self.image_blob()?
        {
            let _ = img.variant(self.variation.clone())?.processed()?;
        }
        Ok(self)
    }

    fn process(&mut self) -> Result<()> {
        let previewers = config().previewers;
        let previewer = previewers
            .iter()
            .find(|p| p.accept(&self.blob))
            .ok_or_else(|| Error::Storage(StorageError::Unpreviewable(format!("No previewer found for blob with ID={}", self.blob.id))))?;
        let attachable = previewer.preview(&self.blob, Some(&self.blob.service_name))?;
        self.blob.preview_image().attach(attachable)?;
        Ok(())
    }

    fn require_processed_image(&self) -> Result<Blob> {
        self.image_blob()?.ok_or_else(|| Error::Storage(StorageError::Unprocessed(format!("Preview for blob ID={} has not been processed", self.blob.id))))
    }

    fn presentation_variant(&self) -> Result<Option<BlobVariant>> {
        let img = self.require_processed_image()?;
        if self.has_variant() { Ok(Some(img.variant(self.variation.clone())?.processed()?)) } else { Ok(None) }
    }

    pub fn filename(&self) -> Result<Filename> {
        if let Some(var) = self.presentation_variant()? { var.filename() } else { Ok(self.require_processed_image()?.filename()) }
    }

    pub fn content_type(&self) -> Result<Option<String>> {
        if let Some(var) = self.presentation_variant()? { Ok(Some(var.content_type()?)) } else { Ok(self.require_processed_image()?.content_type) }
    }

    pub fn content_type_for_serving(&self) -> Result<String> {
        if let Some(var) = self.presentation_variant()? {
            var.content_type_for_serving()
        } else {
            Ok(self.require_processed_image()?.content_type_for_serving())
        }
    }

    pub fn forced_disposition_for_serving(&self) -> Result<Option<Disposition>> {
        if let Some(var) = self.presentation_variant()? {
            var.forced_disposition_for_serving()
        } else {
            Ok(self.require_processed_image()?.forced_disposition_for_serving())
        }
    }

    pub fn key(&self) -> Result<String> {
        if let Some(var) = self.presentation_variant()? {
            var.key()?.ok_or_else(|| Error::Storage(StorageError::Unprocessed("Preview variant not processed".into())))
        } else {
            Ok(self.require_processed_image()?.key)
        }
    }

    pub fn url(&self, expires_in: Option<Duration>, disposition: Disposition) -> Result<String> {
        if let Some(var) = self.presentation_variant()? {
            var.url(expires_in, disposition)
        } else {
            self.require_processed_image()?.url(expires_in, disposition, None)
        }
    }

    pub fn download(&self) -> Result<Vec<u8>> {
        if let Some(var) = self.presentation_variant()? { var.download() } else { self.require_processed_image()?.download() }
    }

    pub fn download_stream(&self, on_chunk: &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<()> {
        if let Some(var) = self.presentation_variant()? { var.download_stream(on_chunk) } else { self.require_processed_image()?.download_stream(on_chunk) }
    }
}

impl Serialize for Preview {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serialize_representation(&self.blob, &self.variation, serializer)
    }
}
