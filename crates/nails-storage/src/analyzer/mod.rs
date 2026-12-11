//! `ActiveStorage::Analyzer`: extracts metadata (dimensions, duration, angle,
//! bitrate, tags, etc.) from blobs.

pub mod audio;
pub mod image;
pub mod null;
pub mod video;

use std::collections::BTreeMap;
use std::sync::Arc;

use nails::error::Result;
use serde_json::Value as Json;

use crate::models::blob::Blob;

pub use audio::AudioAnalyzer;
pub use image::{ImageAnalyzer, ImageMagickAnalyzer, VipsAnalyzer};
pub use null::NullAnalyzer;
pub use video::VideoAnalyzer;

/// `ActiveStorage::Analyzer`
pub trait Analyzer: Send + Sync {
    /// Returns `true` if this analyzer can extract metadata from `blob`.
    fn accept(&self, blob: &Blob) -> bool;

    /// Returns `true` if analysis should run asynchronously in `AnalyzeJob`
    /// rather than inline (default `true`, matching Rails).
    fn analyze_later(&self) -> bool {
        true
    }

    /// Extracts metadata key/value pairs from `blob`.
    fn metadata(&self, blob: &Blob) -> Result<BTreeMap<String, Json>>;
}

/// Default analyzer chain matching Rails (with pure-Rust [`ImageAnalyzer`]
/// enabled when `variant_processor == VariantProcessor::Image`).
pub fn default_analyzers() -> Vec<Arc<dyn Analyzer>> {
    vec![Arc::new(ImageAnalyzer), Arc::new(VipsAnalyzer), Arc::new(ImageMagickAnalyzer), Arc::new(VideoAnalyzer), Arc::new(AudioAnalyzer)]
}
