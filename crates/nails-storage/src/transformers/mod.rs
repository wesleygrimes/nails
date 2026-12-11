//! `ActiveStorage::Transformers`: image transformation pipeline for variants.
//!
//! Ships four built-in transformers:
//! - [`ImageTransformer`] (default): pure-Rust `image` crate (zero external binaries)
//! - [`ImageMagickTransformer`]: `ImageMagick` CLI with Rails' method allowlist & argument denylist
//! - [`VipsTransformer`]: libvips CLI (`vipsthumbnail` / `vips`)
//! - [`NullTransformer`]: pass-through when `variant_processor == VariantProcessor::Disabled`

pub mod image;
pub mod image_magick;
pub mod null;
pub mod vips;

use std::path::Path;

use nails::error::Result;
use tempfile::NamedTempFile;

use crate::config::{VariantProcessor, config};
use crate::models::variation::Transformations;

pub use self::image::ImageTransformer;
pub use self::image_magick::ImageMagickTransformer;
pub use self::null::NullTransformer;
pub use self::vips::VipsTransformer;

/// `ActiveStorage::Transformers::Transformer`
pub trait Transformer: Send + Sync {
    /// Applies transformations to `input` and writes the result in `format` to a
    /// temporary file, returning it so the caller can read/upload it before drop.
    fn process(&self, input: &Path, format: &str) -> Result<NamedTempFile>;
}

impl dyn Transformer + '_ {
    /// Convenience wrapper matching Rails' `Transformer#transform(file, format:) { |output| ... }`.
    pub fn transform<T>(&self, input: &Path, format: &str, f: impl FnOnce(&Path) -> Result<T>) -> Result<T> {
        let output = self.process(input, format)?;
        f(output.path())
    }
}

/// Factory for custom `variant_processor` implementations.
pub trait TransformerFactory: Send + Sync {
    fn build(&self, transformations: &Transformations) -> Box<dyn Transformer>;
}

/// Builds the active transformer configured in [`crate::config::StorageConfig::variant_processor`].
pub fn build_transformer(transformations: &Transformations) -> Box<dyn Transformer> {
    let without_format = transformations.without_format();
    match config().variant_processor {
        VariantProcessor::Image => Box::new(ImageTransformer::new(without_format)),
        VariantProcessor::ImageMagick => Box::new(ImageMagickTransformer::new(without_format)),
        VariantProcessor::Vips => Box::new(VipsTransformer::new(without_format)),
        VariantProcessor::Disabled => Box::new(NullTransformer),
        VariantProcessor::Custom(factory) => factory.build(&without_format),
    }
}
