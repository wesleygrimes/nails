//! `ActiveStorage::Variation`: signed, digestable image transformation set.

use std::collections::BTreeMap;
use std::path::Path;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use nails::error::{Error, Result};
use nails::storage::StorageError;
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use sha1::{Digest, Sha1};

use crate::mime;
use crate::transformers::build_transformer;
use crate::verifier::verifier;

/// Key/value transformation options matching Rails' `image_processing` hashes
/// (e.g., `Transformations::new().resize_to_limit(100, 100).format("webp")`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Transformations {
    map: BTreeMap<String, Json>,
}

impl Transformations {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_map(map: BTreeMap<String, Json>) -> Self {
        Self { map }
    }

    pub fn set(&mut self, key: impl Into<String>, value: Json) -> &mut Self {
        self.map.insert(key.into(), value);
        self
    }

    pub fn with(mut self, key: impl Into<String>, value: Json) -> Self {
        self.map.insert(key.into(), value);
        self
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

    pub fn crop(self, x: u32, y: u32, width: u32, height: u32) -> Self {
        self.with("crop", json!([x, y, width, height]))
    }

    pub fn rotate(self, degrees: i32) -> Self {
        self.with("rotate", json!(degrees))
    }

    pub fn format(self, format: impl Into<String>) -> Self {
        self.with("format", Json::String(format.into()))
    }

    pub fn quality(self, quality: u8) -> Self {
        self.with("quality", json!(quality))
    }

    pub fn strip(self) -> Self {
        self.with("strip", json!(true))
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

    pub fn sharpen(self, sigma: f32) -> Self {
        self.with("sharpen", json!(sigma))
    }

    pub fn get(&self, key: &str) -> Option<&Json> {
        self.map.get(key)
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&String, &Json)> {
        self.map.iter()
    }

    pub fn without_format(&self) -> Self {
        let map = self.map.iter().filter(|(k, _)| k.as_str() != "format").map(|(k, v)| (k.clone(), v.clone())).collect();
        Self { map }
    }

    pub fn reverse_merge(&self, defaults: &Transformations) -> Self {
        let mut map = defaults.map.clone();
        for (k, v) in &self.map {
            map.insert(k.clone(), v.clone());
        }
        Self { map }
    }

    pub fn as_map(&self) -> &BTreeMap<String, Json> {
        &self.map
    }
}

/// Anything accepted by `Blob::variant`, `Blob::preview`, `Blob::representation`,
/// or `Attachment::variant` (a `Variation`, `Transformations`, an encoded key,
/// or a named variant name on `Attachment`).
#[derive(Clone, Debug)]
pub enum VariationInput {
    Variation(Variation),
    Transformations(Transformations),
    Key(String),
    Named(String),
}

impl From<Variation> for VariationInput {
    fn from(v: Variation) -> Self {
        Self::Variation(v)
    }
}

impl From<Transformations> for VariationInput {
    fn from(t: Transformations) -> Self {
        Self::Transformations(t)
    }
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

/// `ActiveStorage::Variation`
#[derive(Clone, Debug, PartialEq)]
pub struct Variation {
    transformations: Transformations,
}

impl Variation {
    pub fn new(transformations: Transformations) -> Self {
        Self { transformations }
    }

    /// Wraps a [`Variation`], [`Transformations`], or signed variation key.
    pub fn wrap(input: VariationInput) -> Result<Self> {
        match input {
            VariationInput::Variation(v) => Ok(v),
            VariationInput::Transformations(t) => Ok(Self::new(t)),
            VariationInput::Key(k) | VariationInput::Named(k) => Self::decode(&k),
        }
    }

    /// Decodes and verifies a signed variation key (`purpose: :variation`).
    pub fn decode(key: &str) -> Result<Self> {
        let transformations: Transformations = verifier().verify(key, Some("variation"))?;
        Ok(Self::new(transformations))
    }

    /// Generates a signed variation key (`purpose: :variation`).
    pub fn encode(transformations: &Transformations) -> Result<String> {
        verifier().generate(transformations, Some("variation"), None, None)
    }

    pub fn transformations(&self) -> &Transformations {
        &self.transformations
    }

    pub fn default_to(&self, defaults: &Transformations) -> Self {
        Self::new(self.transformations.reverse_merge(defaults))
    }

    /// Target format extension (default `"png"`), validated against known MIME types.
    pub fn format(&self) -> Result<String> {
        let fmt = self.transformations.get("format").and_then(Json::as_str).unwrap_or("png").to_string();
        if mime::mime_for_extension(&fmt).is_none() {
            return Err(Error::Storage(StorageError::Error(format!("Invalid variant format ({fmt:?})"))));
        }
        Ok(fmt)
    }

    /// MIME type corresponding to [`Variation::format`].
    pub fn content_type(&self) -> Result<String> {
        let fmt = self.format()?;
        Ok(mime::mime_for_extension(&fmt).unwrap_or_else(|| mime::BINARY.to_string()))
    }

    /// Signed key representing this variation for URLs.
    pub fn key(&self) -> Result<String> {
        Self::encode(&self.transformations)
    }

    /// Deterministic SHA-1 Base64 digest for `active_storage_variant_records.variation_digest`.
    pub fn digest(&self) -> String {
        // BTreeMap guarantees canonical key order in JSON serialization.
        let canonical = serde_json::to_vec(&self.transformations).unwrap_or_default();
        STANDARD.encode(Sha1::digest(&canonical))
    }

    /// Runs the configured [`crate::transformers::Transformer`] on `input` and
    /// passes the transformed temporary file path to `f`.
    pub fn transform<T>(&self, input: &Path, f: impl FnOnce(&Path) -> Result<T>) -> Result<T> {
        let format = self.format()?;
        let transformer = build_transformer(&self.transformations);
        transformer.transform(input, &format, f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Rails: ActiveStorage::Variation#encode, #decode, #digest, #format, #content_type
    // https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Variation.html
    #[test]
    fn encodes_decodes_digests_and_validates_format() {
        let t = Transformations::new().resize_to_limit(100, 100).format("webp");
        let v = Variation::new(t.clone());
        assert_eq!(v.format().unwrap(), "webp");
        assert_eq!(v.content_type().unwrap(), "image/webp");

        let key = v.key().unwrap();
        let decoded = Variation::decode(&key).unwrap();
        assert_eq!(decoded, v);
        assert_eq!(decoded.digest(), v.digest());

        let bad = Variation::new(Transformations::new().format("not_a_real_extension_xyz"));
        assert!(bad.format().is_err());
    }
}
