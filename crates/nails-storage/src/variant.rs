//! Variants, variations, previews, and representations:
//! [`Transformations`], [`Variation`], [`NamedVariant`], [`Variant`], [`Preview`], and [`Representation`].

use std::path::Path;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use nails::Disposition;
use nails::Model;
use nails::error::{Error, Result};
use nails::storage::StorageError;
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use sha1::{Digest, Sha1};

use crate::attachment::VariantRecord;
use crate::blob::Blob;
use crate::config::config;
use crate::media::{self, Filename};
use crate::processing::build_transformer;
use crate::verifier::verifier;

const VARIATION_PURPOSE: &str = "variation";

// -- Transformations & Variation -------------------------------------------

/// Ordered list of image transformation operations (`resize_to_limit`, `crop`, `format`, etc.).
///
/// Operations execute and digest in declaration order (matching Rails' insertion-ordered Hash).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Transformations {
    entries: Vec<(String, Json)>,
}

impl Transformations {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set(&mut self, key: impl Into<String>, value: Json) -> &mut Self {
        let key = key.into();
        if let Some((_, existing)) = self.entries.iter_mut().find(|(k, _)| k == &key) {
            *existing = value;
        } else {
            self.entries.push((key, value));
        }
        self
    }

    pub fn with(mut self, key: impl Into<String>, value: Json) -> Self {
        self.set(key, value);
        self
    }

    pub fn format(self, ext: impl Into<String>) -> Self {
        self.with("format", json!(ext.into()))
    }

    pub fn resize_to_limit(self, width: u32, height: u32) -> Self {
        self.with("resize_to_limit", json!([width, height]))
    }

    pub fn resize_to_fit(self, width: u32, height: u32) -> Self {
        self.with("resize_to_fit", json!([width, height]))
    }

    pub fn resize_to_fill(self, width: u32, height: u32) -> Self {
        self.with("resize_to_fill", json!([width, height]))
    }

    pub fn resize_and_pad(self, width: u32, height: u32) -> Self {
        self.with("resize_and_pad", json!([width, height]))
    }

    pub fn crop(self, x: u32, y: u32, w: u32, h: u32) -> Self {
        self.with("crop", json!([x, y, w, h]))
    }

    pub fn rotate(self, degrees: i32) -> Self {
        self.with("rotate", json!(degrees))
    }

    pub fn grayscale(self) -> Self {
        self.with("grayscale", json!(true))
    }

    pub fn flip(self) -> Self {
        self.with("flip", json!(true))
    }

    pub fn flop(self) -> Self {
        self.with("flop", json!(true))
    }

    pub fn negate(self) -> Self {
        self.with("negate", json!(true))
    }

    pub fn blur(self, sigma: f32) -> Self {
        self.with("blur", json!(sigma))
    }

    pub fn get(&self, key: &str) -> Option<&Json> {
        self.entries.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&String, &Json)> {
        self.entries.iter().map(|(k, v)| (k, v))
    }

    pub fn without_format(&self) -> Self {
        let entries = self.entries.iter().filter(|(k, _)| k.as_str() != "format").cloned().collect();
        Self { entries }
    }

    pub fn reverse_merge(&self, defaults: &Transformations) -> Self {
        let mut merged = defaults.clone();
        for (k, v) in &self.entries {
            merged.set(k.clone(), v.clone());
        }
        merged
    }
}

/// `ActiveStorage::Variation`: signed, digestable transformation specification.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Variation {
    transformations: Transformations,
}

impl Variation {
    pub fn new(transformations: Transformations) -> Self {
        Self { transformations }
    }

    pub fn encode(transformations: &Transformations) -> Result<String> {
        verifier()?.generate(transformations, Some(VARIATION_PURPOSE), None, None)
    }

    pub fn decode(key: &str) -> Result<Self> {
        let transformations: Transformations = verifier()?.verify(key, Some(VARIATION_PURPOSE))?;
        Ok(Self { transformations })
    }

    pub fn transformations(&self) -> &Transformations {
        &self.transformations
    }

    pub fn format(&self) -> Result<String> {
        let fmt = self.transformations.get("format").and_then(Json::as_str).unwrap_or("png").to_ascii_lowercase();
        if media::mime_for_extension(&fmt).is_none() {
            return Err(Error::Storage(StorageError::Error(format!("Unknown variation format '{fmt}'"))));
        }
        Ok(fmt)
    }

    pub fn content_type(&self) -> Result<String> {
        let fmt = self.format()?;
        Ok(media::mime_for_extension(&fmt).unwrap_or_else(|| media::BINARY.to_string()))
    }

    pub fn key(&self) -> Result<String> {
        Self::encode(&self.transformations)
    }

    pub fn digest(&self) -> String {
        let canonical = serde_json::to_vec(&self.transformations).unwrap_or_default();
        STANDARD.encode(Sha1::digest(&canonical))
    }

    pub fn transform<T>(&self, input: &Path, f: impl FnOnce(&Path) -> Result<T>) -> Result<T> {
        let format = self.format()?;
        let transformer = build_transformer(&self.transformations);
        transformer.transform(input, &format, f)
    }
}

impl From<Transformations> for Variation {
    fn from(t: Transformations) -> Self {
        Self::new(t)
    }
}

/// Input accepted by `blob.variant(...)` and `attached.variant(...)`.
#[derive(Clone, Debug)]
pub enum VariationInput {
    Named(String),
    Transformations(Transformations),
    Variation(Variation),
}

impl From<&str> for VariationInput {
    fn from(s: &str) -> Self {
        Self::Named(s.to_string())
    }
}
impl From<String> for VariationInput {
    fn from(s: String) -> Self {
        Self::Named(s)
    }
}
impl From<Transformations> for VariationInput {
    fn from(t: Transformations) -> Self {
        Self::Transformations(t)
    }
}
impl From<Variation> for VariationInput {
    fn from(v: Variation) -> Self {
        Self::Variation(v)
    }
}

// -- Named variants --------------------------------------------------------

/// When a declared named variant is generated (`process = lazily | later | immediately`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ProcessMode {
    #[default]
    Lazily,
    Later,
    Immediately,
}

#[derive(Clone, Debug)]
pub struct NamedVariant {
    pub transformations: Transformations,
    pub process: ProcessMode,
}

impl NamedVariant {
    pub fn new(transformations: Transformations, process: ProcessMode) -> Self {
        Self { transformations, process }
    }
}

// -- Tracked Variant (`ActiveStorage::VariantWithRecord`) ------------------

/// A transformed version of a variable [`Blob`], tracked in `active_storage_variant_records`.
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

    pub fn filename(&self) -> Result<Filename> {
        let base = self.blob.filename().base();
        let ext = self.variation.format()?;
        Ok(Filename::new(format!("{base}.{ext}")))
    }

    pub fn content_type(&self) -> Result<String> {
        self.variation.content_type()
    }

    pub fn content_type_for_serving(&self) -> Result<String> {
        let ct = self.content_type()?;
        if config().content_types_to_serve_as_binary.iter().any(|b| b == &ct) { Ok(config().binary_content_type) } else { Ok(ct) }
    }

    pub fn forced_disposition_for_serving(&self) -> Result<Option<Disposition>> {
        let ct = self.content_type()?;
        let binary = config().content_types_to_serve_as_binary.iter().any(|b| b == &ct);
        let inline = config().content_types_allowed_inline.iter().any(|a| a == &ct);
        Ok((binary || !inline).then_some(Disposition::Attachment))
    }

    pub fn record(&self) -> Result<Option<VariantRecord>> {
        VariantRecord::where_eq("blob_id", self.blob.id).where_eq("variation_digest", self.variation.digest()).first()
    }

    pub fn image_blob(&self) -> Result<Option<Blob>> {
        let Some(rec) = self.record()? else { return Ok(None) };
        rec.image_blob()
    }

    pub fn is_processed(&self) -> Result<bool> {
        Ok(self.image_blob()?.is_some())
    }

    /// Generates and persists the variant if it does not yet exist.
    pub fn processed(self) -> Result<Self> {
        if !self.is_processed()? {
            self.process()?;
        }
        Ok(self)
    }

    fn process(&self) -> Result<()> {
        let ct = self.variation.content_type()?;
        let fname = self.filename()?.sanitized();
        let (bytes, service_name) =
            self.blob.open(None, |input| self.variation.transform(input, |output| Ok((std::fs::read(output)?, self.blob.service_name.clone()))))?;
        let attachable = crate::attached::Attachable::new(bytes, fname).content_type(ct).service_name(service_name);
        let mut rec = match self.record()? {
            Some(r) => r,
            None => VariantRecord { blob_id: self.blob.id, variation_digest: self.variation.digest(), ..VariantRecord::default() },
        };
        rec.set_image(attachable);
        if let Err(err) = rec.save() {
            // If the DB row persisted but the post-commit storage upload failed, delete the
            // record so `is_processed()` does not stay permanently true for a missing object.
            if rec.is_persisted() && !rec.image_blob()?.is_some_and(|b| b.service().and_then(|s| s.exists(&b.key)).unwrap_or(false)) {
                let _ = rec.destroy();
                return Err(err);
            }
            // Concurrent process() may have inserted the unique (blob_id, variation_digest) row.
            if self.record()?.is_none() {
                return Err(err);
            }
        }
        Ok(())
    }

    pub fn key(&self) -> Result<String> {
        Ok(self.require_image_blob()?.key)
    }

    pub fn url(&self, expires_in: Option<Duration>, disposition: Disposition) -> Result<String> {
        self.require_image_blob()?.url(expires_in, disposition, Some(self.filename()?))
    }

    pub fn download(&self) -> Result<Vec<u8>> {
        self.require_image_blob()?.download()
    }

    pub fn download_stream(&self, on_chunk: &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<()> {
        self.require_image_blob()?.download_stream(on_chunk)
    }

    pub fn destroy(&self) -> Result<()> {
        if let Some(rec) = self.record()? {
            rec.destroy()?;
        }
        Ok(())
    }

    fn require_image_blob(&self) -> Result<Blob> {
        self.image_blob()?.ok_or_else(|| Error::Storage(StorageError::Error(format!("Variant for blob ID={} has not been processed", self.blob.id))))
    }
}

impl Serialize for Variant {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serialize_representation(&self.blob, &self.variation, serializer)
    }
}

// -- Preview (`ActiveStorage::Preview`) ------------------------------------

/// Renders a preview image from a non-image [`Blob`] via a registered [`crate::processing::Previewer`]
/// and optionally applies a [`Variation`].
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

    pub fn image_blob(&self) -> Result<Option<Blob>> {
        self.blob.preview_image_blob()
    }

    pub fn is_processed(&self) -> Result<bool> {
        Ok(self.image_blob()?.is_some())
    }

    pub fn processed(mut self) -> Result<Self> {
        if !self.is_processed()? {
            let previewers = config().previewers;
            let previewer = previewers
                .iter()
                .find(|p| p.accept(&self.blob))
                .ok_or_else(|| Error::Storage(StorageError::Unpreviewable(format!("No previewer found for blob ID={}", self.blob.id))))?;
            let attachable = previewer.preview(&self.blob, Some(&self.blob.service_name))?;
            self.blob.preview_image().attach(attachable)?;
        }
        if self.has_variant()
            && let Some(img) = self.image_blob()?
        {
            let _ = img.variant(self.variation.clone())?.processed()?;
        }
        Ok(self)
    }

    fn require_image(&self) -> Result<Blob> {
        self.image_blob()?.ok_or_else(|| Error::Storage(StorageError::Unprocessed(format!("Preview for blob ID={} has not been processed", self.blob.id))))
    }

    fn target_variant(&self) -> Result<Option<Variant>> {
        let img = self.require_image()?;
        if self.has_variant() { Ok(Some(img.variant(self.variation.clone())?.processed()?)) } else { Ok(None) }
    }

    pub fn filename(&self) -> Result<Filename> {
        match self.target_variant()? {
            Some(v) => v.filename(),
            None => Ok(self.require_image()?.filename()),
        }
    }

    pub fn content_type_for_serving(&self) -> Result<String> {
        match self.target_variant()? {
            Some(v) => v.content_type_for_serving(),
            None => Ok(self.require_image()?.content_type_for_serving()),
        }
    }

    pub fn forced_disposition_for_serving(&self) -> Result<Option<Disposition>> {
        match self.target_variant()? {
            Some(v) => v.forced_disposition_for_serving(),
            None => Ok(self.require_image()?.forced_disposition_for_serving()),
        }
    }

    pub fn key(&self) -> Result<String> {
        match self.target_variant()? {
            Some(v) => v.key(),
            None => Ok(self.require_image()?.key),
        }
    }

    pub fn url(&self, expires_in: Option<Duration>, disposition: Disposition) -> Result<String> {
        match self.target_variant()? {
            Some(v) => v.url(expires_in, disposition),
            None => self.require_image()?.url(expires_in, disposition, None),
        }
    }

    pub fn download(&self) -> Result<Vec<u8>> {
        match self.target_variant()? {
            Some(v) => v.download(),
            None => self.require_image()?.download(),
        }
    }

    pub fn download_stream(&self, on_chunk: &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<()> {
        match self.target_variant()? {
            Some(v) => v.download_stream(on_chunk),
            None => self.require_image()?.download_stream(on_chunk),
        }
    }
}

impl Serialize for Preview {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serialize_representation(&self.blob, &self.variation, serializer)
    }
}

// -- Representation --------------------------------------------------------

/// Either a [`Variant`] (for variable images) or a [`Preview`] (for previewable blobs).
#[derive(Clone, Debug)]
pub enum Representation {
    Variant(Variant),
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

    pub fn image_blob(&self) -> Result<Option<Blob>> {
        match self {
            Self::Variant(v) => v.image_blob(),
            Self::Preview(p) => p.image_blob(),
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
    let key = variation.key().map_err(serde::ser::Error::custom)?;
    let mut map = serializer.serialize_map(Some(4))?;
    map.serialize_entry("__nails_storage_kind", "representation")?;
    map.serialize_entry("blob_id", &blob.id)?;
    map.serialize_entry("filename", &blob.filename)?;
    map.serialize_entry("variation_key", &key)?;
    map.end()
}

#[cfg(test)]
mod tests {
    use super::*;

    // Rails: ActiveStorage::Variation#encode, #decode, #digest, #format, #content_type
    // https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Variation.html
    #[test]
    fn encodes_decodes_digests_and_validates_format() {
        crate::verifier::set_verifier(crate::verifier::MessageVerifier::new(b"test-variation-verifier-key-32b!"));
        let t = Transformations::new().resize_to_limit(100, 100).format("webp");
        let v = Variation::new(t);
        assert_eq!(v.format().unwrap(), "webp");
        assert_eq!(v.content_type().unwrap(), "image/webp");

        let key = v.key().unwrap();
        let decoded = Variation::decode(&key).unwrap();
        assert_eq!(decoded, v);
        assert_eq!(decoded.digest(), v.digest());

        let bad = Variation::new(Transformations::new().format("not_a_real_extension_xyz"));
        assert!(bad.format().is_err());

        // Declaration order is preserved in both iteration and digest.
        let a = Variation::new(Transformations::new().resize_to_fit(100, 100).crop(0, 0, 40, 30));
        let b = Variation::new(Transformations::new().crop(0, 0, 40, 30).resize_to_fit(100, 100));
        assert_ne!(a.digest(), b.digest());
        let ops_a: Vec<&str> = a.transformations().iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(ops_a, vec!["resize_to_fit", "crop"]);
    }
}
