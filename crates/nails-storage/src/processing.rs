//! Image analysis, previews, and transformations:
//! - [`Analyzer`] + pure-Rust [`ImageAnalyzer`] (dimensions & EXIF orientation) and [`NullAnalyzer`]
//! - [`Previewer`] trait for pluggable PDF/video previewers
//! - [`Transformer`] / [`TransformerFactory`] + pure-Rust [`ImageTransformer`] and [`NullTransformer`]

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use image::imageops::FilterType;
use image::metadata::Orientation;
use image::{DynamicImage, GenericImage, GenericImageView, ImageDecoder, ImageFormat, ImageReader, Rgba, RgbaImage};
use nails::error::{Error, Result};
use nails::storage::StorageError;
use serde_json::{Value as Json, json};
use tempfile::{Builder as TempFileBuilder, NamedTempFile};

use crate::attached::AttachableInput;
use crate::blob::Blob;
use crate::config::{VariantProcessor, config};
use crate::variant::Transformations;

// -- Analyzers -------------------------------------------------------------

/// `ActiveStorage::Analyzer`: extracts metadata (dimensions, duration, etc.) from a [`Blob`].
pub trait Analyzer: Send + Sync {
    fn accept(&self, blob: &Blob) -> bool;

    fn analyze_later(&self) -> bool {
        true
    }

    fn metadata(&self, blob: &Blob) -> Result<BTreeMap<String, Json>>;
}

pub fn default_analyzers() -> Vec<Arc<dyn Analyzer>> {
    vec![Arc::new(ImageAnalyzer)]
}

/// Fallback analyzer returning empty metadata (`ActiveStorage::Analyzer::NullAnalyzer`).
#[derive(Debug)]
pub struct NullAnalyzer;

impl Analyzer for NullAnalyzer {
    fn accept(&self, _blob: &Blob) -> bool {
        true
    }

    fn analyze_later(&self) -> bool {
        false
    }

    fn metadata(&self, _blob: &Blob) -> Result<BTreeMap<String, Json>> {
        Ok(BTreeMap::new())
    }
}

/// Pure-Rust image analyzer extracting `width` and `height`, swapping them for
/// EXIF orientations 5–8 (matching Rails' `ActiveStorage::Analyzer::ImageAnalyzer`).
#[derive(Debug)]
pub struct ImageAnalyzer;

impl Analyzer for ImageAnalyzer {
    fn accept(&self, blob: &Blob) -> bool {
        blob.is_image()
    }

    fn metadata(&self, blob: &Blob) -> Result<BTreeMap<String, Json>> {
        let mut meta = BTreeMap::new();
        // Read only a bounded 64 KiB header prefix first so analyzing large blobs does not buffer full files.
        let head = blob.download_chunk(0..65_536).unwrap_or_default();
        let dims = if let Ok(d) = image_dimensions(&head) {
            Some((d, jpeg_exif_orientation(&head)))
        } else {
            let mut found = None;
            let _ = blob.open(None, |path| {
                let mut reader = ImageReader::open(path).map_err(|e| Error::Storage(StorageError::Error(e.to_string())))?;
                reader.limits(image_limits());
                let reader = reader.with_guessed_format().map_err(|e| Error::Storage(StorageError::Error(e.to_string())))?;
                if let Ok(d) = reader.into_dimensions() {
                    found = Some((d, jpeg_exif_orientation(&head)));
                }
                Ok(())
            });
            found
        };
        if let Some(((w, h), orient)) = dims {
            let rotated = matches!(orient, Some(5..=8));
            let (width, height) = if rotated { (h, w) } else { (w, h) };
            meta.insert("width".into(), json!(width));
            meta.insert("height".into(), json!(height));
        }
        Ok(meta)
    }
}

fn image_limits() -> image::Limits {
    let cfg = config();
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(cfg.max_image_dimension);
    limits.max_image_height = Some(cfg.max_image_dimension);
    limits.max_alloc = Some(cfg.max_image_decode_bytes);
    limits
}

fn image_dimensions(bytes: &[u8]) -> std::result::Result<(u32, u32), image::ImageError> {
    let mut reader = image::ImageReader::new(std::io::Cursor::new(bytes));
    reader.limits(image_limits());
    reader.with_guessed_format()?.into_dimensions()
}

/// Reads EXIF Orientation tag (0x0112) from a JPEG APP1 segment without external tools.
pub(crate) fn jpeg_exif_orientation(bytes: &[u8]) -> Option<u16> {
    if bytes.len() < 4 || bytes[0] != 0xFF || bytes[1] != 0xD8 {
        return None;
    }
    let mut i = 2usize;
    while i + 4 <= bytes.len() {
        if bytes[i] != 0xFF {
            return None;
        }
        let marker = bytes[i + 1];
        if marker == 0xDA || marker == 0xD9 {
            return None;
        }
        let seg_len = usize::from(u16::from_be_bytes([bytes[i + 2], bytes[i + 3]]));
        if seg_len < 2 || i + 2 + seg_len > bytes.len() {
            return None;
        }
        if marker == 0xE1 {
            let seg = &bytes[i + 4..i + 2 + seg_len];
            if let Some(tiff) = seg.strip_prefix(b"Exif\0\0") {
                return parse_tiff_orientation(tiff);
            }
        }
        i += 2 + seg_len;
    }
    None
}

fn parse_tiff_orientation(tiff: &[u8]) -> Option<u16> {
    if tiff.len() < 8 {
        return None;
    }
    let le = match &tiff[..2] {
        b"II" => true,
        b"MM" => false,
        _ => return None,
    };
    let u16_at = |off: usize| -> Option<u16> {
        let b: [u8; 2] = tiff.get(off..off + 2)?.try_into().ok()?;
        Some(if le { u16::from_le_bytes(b) } else { u16::from_be_bytes(b) })
    };
    let u32_at = |off: usize| -> Option<u32> {
        let b: [u8; 4] = tiff.get(off..off + 4)?.try_into().ok()?;
        Some(if le { u32::from_le_bytes(b) } else { u32::from_be_bytes(b) })
    };
    if u16_at(2)? != 42 {
        return None;
    }
    let ifd = usize::try_from(u32_at(4)?).ok()?;
    let entries = usize::from(u16_at(ifd)?);
    for idx in 0..entries {
        let off = ifd.checked_add(2)?.checked_add(idx.checked_mul(12)?)?;
        if u16_at(off)? == 0x0112 {
            return u16_at(off.checked_add(8)?);
        }
    }
    None
}

// -- Previewers ------------------------------------------------------------

/// `ActiveStorage::Previewer`: renders a preview image for non-image blobs (e.g. PDFs or videos).
pub trait Previewer: Send + Sync {
    fn accept(&self, blob: &Blob) -> bool;
    fn preview(&self, blob: &Blob, service_name: Option<&str>) -> Result<AttachableInput>;
}

// -- Transformers ----------------------------------------------------------

/// `ActiveStorage::Transformers::Transformer`: applies variant transformations to an image file.
pub trait Transformer: Send + Sync {
    fn process(&self, input: &Path, format: &str) -> Result<NamedTempFile>;
}

impl dyn Transformer + '_ {
    pub fn transform<T>(&self, input: &Path, format: &str, f: impl FnOnce(&Path) -> Result<T>) -> Result<T> {
        let output = self.process(input, format)?;
        f(output.path())
    }
}

/// Factory for custom [`VariantProcessor::Custom`] transformers.
pub trait TransformerFactory: Send + Sync {
    fn build(&self, transformations: &Transformations) -> Box<dyn Transformer>;
}

pub fn build_transformer(transformations: &Transformations) -> Box<dyn Transformer> {
    let without_format = transformations.without_format();
    match config().variant_processor {
        VariantProcessor::Image => Box::new(ImageTransformer::new(without_format)),
        VariantProcessor::Disabled => Box::new(NullTransformer),
        VariantProcessor::Custom(factory) => factory.build(&without_format),
    }
}

/// Pass-through transformer used when `variant_processor == VariantProcessor::Disabled`.
#[derive(Debug)]
pub struct NullTransformer;

impl Transformer for NullTransformer {
    fn process(&self, input: &Path, format: &str) -> Result<NamedTempFile> {
        let out = TempFileBuilder::new().prefix("ActiveStorage-").suffix(&format!(".{format}")).tempfile()?;
        std::fs::copy(input, out.path())?;
        Ok(out)
    }
}

/// Pure-Rust variant transformer backed by the `image` crate.
#[derive(Debug)]
pub struct ImageTransformer {
    transformations: Transformations,
}

impl ImageTransformer {
    pub fn new(transformations: Transformations) -> Self {
        Self { transformations }
    }
}

impl Transformer for ImageTransformer {
    fn process(&self, input: &Path, format: &str) -> Result<NamedTempFile> {
        let mut reader = ImageReader::open(input).map_err(|e| Error::Storage(StorageError::Error(format!("opening image: {e}"))))?;
        reader.limits(image_limits());
        let reader = reader.with_guessed_format().map_err(|e| Error::Storage(StorageError::Error(format!("detecting image format: {e}"))))?;
        let mut decoder = reader.into_decoder().map_err(|e| Error::Storage(StorageError::Error(format!("opening image: {e}"))))?;
        let orientation = decoder.orientation().unwrap_or(Orientation::NoTransforms);
        let mut img = DynamicImage::from_decoder(decoder).map_err(|e| Error::Storage(StorageError::Error(format!("decoding image: {e}"))))?;
        img.apply_orientation(orientation);
        let max_dim = config().max_image_dimension.max(1);
        for (op, val) in self.transformations.iter() {
            img = apply_op(img, op, val, max_dim);
        }
        let target_format = parse_image_format(format)?;
        let mut out = TempFileBuilder::new().prefix("ActiveStorage-").suffix(&format!(".{format}")).tempfile()?;
        // JPEG does not support alpha channels.
        let to_write = if target_format == ImageFormat::Jpeg { DynamicImage::ImageRgb8(img.to_rgb8()) } else { img };
        to_write.write_to(&mut out, target_format).map_err(|e| Error::Storage(StorageError::Error(format!("encoding {format} variant: {e}"))))?;
        Ok(out)
    }
}

fn apply_op(img: DynamicImage, op: &str, val: &Json, max_dim: u32) -> DynamicImage {
    let clamp_dim = |d: u32| d.clamp(1, max_dim);
    match op {
        "resize_to_limit" => {
            let (w, h) = two_u32(val);
            let (cw, ch) = img.dimensions();
            let mw = clamp_dim(w.unwrap_or(cw));
            let mh = clamp_dim(h.unwrap_or(ch));
            if cw <= mw && ch <= mh { img } else { img.resize(mw, mh, FilterType::Lanczos3) }
        }
        "resize_to_fit" => {
            let (w, h) = two_u32(val);
            let (cw, ch) = img.dimensions();
            img.resize(clamp_dim(w.unwrap_or(cw)), clamp_dim(h.unwrap_or(ch)), FilterType::Lanczos3)
        }
        "resize_to_fill" => {
            let (Some(w), Some(h)) = two_u32(val) else { return img };
            img.resize_to_fill(clamp_dim(w), clamp_dim(h), FilterType::Lanczos3)
        }
        "resize_and_pad" => {
            let (Some(w), Some(h)) = two_u32(val) else { return img };
            let (w, h) = (clamp_dim(w), clamp_dim(h));
            let resized = img.resize(w, h, FilterType::Lanczos3);
            let mut canvas = RgbaImage::from_pixel(w, h, Rgba([0, 0, 0, 0]));
            let x = (w.saturating_sub(resized.width())) / 2;
            let y = (h.saturating_sub(resized.height())) / 2;
            let _ = canvas.copy_from(&resized.to_rgba8(), x, y);
            DynamicImage::ImageRgba8(canvas)
        }
        "crop" => {
            let Some(arr) = val.as_array() else { return img };
            let nums: Vec<u32> = arr.iter().filter_map(|v| v.as_u64().and_then(|n| u32::try_from(n).ok())).collect();
            if nums.len() >= 4 { img.crop_imm(nums[0], nums[1], clamp_dim(nums[2]), clamp_dim(nums[3])) } else { img }
        }
        "rotate" => match val.as_i64().map(|d| d.rem_euclid(360)) {
            Some(90) => img.rotate90(),
            Some(180) => img.rotate180(),
            Some(270) => img.rotate270(),
            _ => img,
        },
        "grayscale" | "greyscale" if val.as_bool().unwrap_or(true) => img.grayscale(),
        "flip" if val.as_bool().unwrap_or(true) => img.flipv(),
        "flop" if val.as_bool().unwrap_or(true) => img.fliph(),
        "negate" if val.as_bool().unwrap_or(true) => {
            let mut inverted = img;
            inverted.invert();
            inverted
        }
        "blur" => val.as_f64().filter(|s| s.is_finite()).map_or(img.clone(), |s| img.blur((s as f32).clamp(0.0, 100.0))),
        _ => img,
    }
}

fn two_u32(val: &Json) -> (Option<u32>, Option<u32>) {
    let Some(arr) = val.as_array() else { return (None, None) };
    let at = |i: usize| arr.get(i).and_then(Json::as_u64).and_then(|n| u32::try_from(n).ok());
    (at(0), at(1))
}

fn parse_image_format(format: &str) -> Result<ImageFormat> {
    match format.to_ascii_lowercase().as_str() {
        "png" => Ok(ImageFormat::Png),
        "jpg" | "jpeg" => Ok(ImageFormat::Jpeg),
        "gif" => Ok(ImageFormat::Gif),
        "webp" => Ok(ImageFormat::WebP),
        "bmp" => Ok(ImageFormat::Bmp),
        "tif" | "tiff" => Ok(ImageFormat::Tiff),
        "ico" => Ok(ImageFormat::Ico),
        other => Err(Error::Storage(StorageError::Error(format!("Unsupported image format '{other}'")))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Rails: ActiveStorage::Analyzer::ImageAnalyzer EXIF orientation parsing
    // https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Analyzer/ImageAnalyzer.html
    #[test]
    fn parses_jpeg_exif_orientation_tag() {
        let mut jpeg = vec![0xFF, 0xD8, 0xFF, 0xE1, 0x00, 32];
        jpeg.extend_from_slice(b"Exif\0\0MM");
        jpeg.extend_from_slice(&42u16.to_be_bytes());
        jpeg.extend_from_slice(&8u32.to_be_bytes());
        jpeg.extend_from_slice(&1u16.to_be_bytes());
        jpeg.extend_from_slice(&0x0112u16.to_be_bytes());
        jpeg.extend_from_slice(&3u16.to_be_bytes());
        jpeg.extend_from_slice(&1u32.to_be_bytes());
        jpeg.extend_from_slice(&6u16.to_be_bytes());
        jpeg.extend_from_slice(&0u16.to_be_bytes());
        jpeg.extend_from_slice(&0u32.to_be_bytes());
        assert_eq!(jpeg_exif_orientation(&jpeg), Some(6));
    }
}
