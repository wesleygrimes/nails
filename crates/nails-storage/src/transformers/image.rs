//! Pure-Rust default variant processor backed by the `image` crate.
//!
//! Supports all core Rails / `ImageProcessing` operations:
//! `resize_to_limit`, `resize_to_fit`, `resize_to_fill`, `resize_and_pad`,
//! `crop`, `rotate`, `flip`, `flop`, `grayscale` / `colourspace` / `colorspace`,
//! `blur`, `sharpen`, `negate`, `quality`, and format conversion
//! (`png`, `jpg`/`jpeg`, `gif`, `webp`, `bmp`, `tiff`, `ico`).

use std::io::BufWriter;
use std::path::Path;

use ::image::imageops::FilterType;
use ::image::{DynamicImage, GenericImageView, ImageFormat, Rgba, RgbaImage};
use nails::error::{Error, Result};
use nails::storage::StorageError;
use serde_json::Value as Json;
use tempfile::NamedTempFile;

use super::Transformer;
use crate::models::variation::Transformations;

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
        let mut img = ::image::open(input).map_err(|e| Error::Storage(StorageError::Error(format!("opening image for variant: {e}"))))?;

        // Respect EXIF orientation before applying user transformations (matching vips autorot / ImageMagick auto-orient).
        if let Ok(raw) = std::fs::read(input)
            && let Some(orientation) = crate::analyzer::image::exif_orientation(&raw)
        {
            img = apply_exif_orientation(img, orientation);
        }

        let mut quality: Option<u8> = None;

        for (key, val) in self.transformations.iter() {
            if val.is_null() || val == &Json::Bool(false) {
                continue;
            }
            match key.as_str() {
                "combine_options" => {
                    return Err(Error::Storage(StorageError::Error(
                        "Active Storage's transformer doesn't support :combine_options, as it always generates a single pipeline.".into(),
                    )));
                }
                "resize_to_limit" => {
                    let (w, h) = parse_dim_pair(val, "resize_to_limit")?;
                    let (cw, ch) = img.dimensions();
                    let target_w = w.unwrap_or(u32::MAX);
                    let target_h = h.unwrap_or(u32::MAX);
                    if cw > target_w || ch > target_h {
                        img = img.resize(target_w, target_h, FilterType::Lanczos3);
                    }
                }
                "resize_to_fit" => {
                    let (w, h) = parse_dim_pair(val, "resize_to_fit")?;
                    let (cw, ch) = img.dimensions();
                    let (nw, nh) = fit_dimensions(cw, ch, w, h);
                    img = img.resize_exact(nw.max(1), nh.max(1), FilterType::Lanczos3);
                }
                "resize_to_fill" => {
                    let (w, h) = parse_dim_pair(val, "resize_to_fill")?;
                    let (cw, ch) = img.dimensions();
                    let tw = w.unwrap_or(cw);
                    let th = h.unwrap_or(ch);
                    img = img.resize_to_fill(tw.max(1), th.max(1), FilterType::Lanczos3);
                }
                "resize_and_pad" => {
                    let (w, h) = parse_dim_pair(val, "resize_and_pad")?;
                    let (cw, ch) = img.dimensions();
                    let tw = w.unwrap_or(cw).max(1);
                    let th = h.unwrap_or(ch).max(1);
                    let (nw, nh) = fit_dimensions(cw, ch, Some(tw), Some(th));
                    let resized = img.resize_exact(nw.max(1), nh.max(1), FilterType::Lanczos3).to_rgba8();
                    let bg = if img.color().has_alpha() { Rgba([0, 0, 0, 0]) } else { Rgba([0, 0, 0, 255]) };
                    let mut canvas = RgbaImage::from_pixel(tw, th, bg);
                    let ox = i64::from(tw.saturating_sub(nw) / 2);
                    let oy = i64::from(th.saturating_sub(nh) / 2);
                    ::image::imageops::overlay(&mut canvas, &resized, ox, oy);
                    img = DynamicImage::ImageRgba8(canvas);
                }
                "crop" => {
                    let arr = val.as_array().ok_or_else(|| Error::Storage(StorageError::Error("crop expects [x, y, width, height]".into())))?;
                    if arr.len() < 4 {
                        return Err(Error::Storage(StorageError::Error("crop expects [x, y, width, height]".into())));
                    }
                    let x = as_u32(&arr[0], "crop.x")?;
                    let y = as_u32(&arr[1], "crop.y")?;
                    let w = as_u32(&arr[2], "crop.width")?;
                    let h = as_u32(&arr[3], "crop.height")?;
                    img = img.crop_imm(x, y, w, h);
                }
                "rotate" => {
                    let deg = val
                        .as_i64()
                        .or_else(|| val.as_str().and_then(|s| s.parse::<i64>().ok()))
                        .ok_or_else(|| Error::Storage(StorageError::Error("rotate expects degrees (90, 180, 270, -90)".into())))?;
                    img = match deg.rem_euclid(360) {
                        90 => img.rotate90(),
                        180 => img.rotate180(),
                        270 => img.rotate270(),
                        _ => img,
                    };
                }
                "flip" => {
                    if val.as_bool() != Some(false) {
                        img = img.flipv();
                    }
                }
                "flop" => {
                    if val.as_bool() != Some(false) {
                        img = img.fliph();
                    }
                }
                "grayscale" | "monochrome" => {
                    if val.as_bool() != Some(false) {
                        img = img.grayscale();
                    }
                }
                "colourspace" | "colorspace" => {
                    if let Some(s) = val.as_str()
                        && matches!(s.to_ascii_lowercase().as_str(), "b-w" | "gray" | "grey" | "grayscale")
                    {
                        img = img.grayscale();
                    }
                }
                "negate" => {
                    if val.as_bool() != Some(false) {
                        img.invert();
                    }
                }
                "blur" | "gaussian_blur" => {
                    let sigma = val.as_f64().unwrap_or(1.0) as f32;
                    if sigma > 0.0 {
                        img = img.blur(sigma);
                    }
                }
                "sharpen" | "unsharp" => {
                    let sigma = val.as_f64().unwrap_or(1.0) as f32;
                    img = img.unsharpen(sigma.max(0.1), 1);
                }
                "quality" => {
                    if let Some(q) = val.as_u64() {
                        quality = Some(q.clamp(1, 100) as u8);
                    }
                }
                "saver" => {
                    if let Some(obj) = val.as_object()
                        && let Some(q) = obj.get("quality").and_then(Json::as_u64)
                    {
                        quality = Some(q.clamp(1, 100) as u8);
                    }
                }
                "strip" | "auto_orient" | "interlace" | "sampling_factor" | "loader" => {
                    // Metadata stripping / auto-orientation are already handled by decoding & re-encoding.
                }
                _ => {
                    // Ignore unknown processor-specific tuning keys gently in pure-Rust mode.
                }
            }
        }

        let target_format = parse_image_format(format)?;
        let out = tempfile::Builder::new().prefix("ActiveStorage-").suffix(&format!(".{}", format.to_ascii_lowercase())).tempfile()?;
        let mut writer = BufWriter::new(out.as_file());
        match target_format {
            ImageFormat::Jpeg => {
                let rgb = img.to_rgb8();
                let mut enc = ::image::codecs::jpeg::JpegEncoder::new_with_quality(&mut writer, quality.unwrap_or(85));
                enc.encode_image(&rgb).map_err(|e| Error::Storage(StorageError::Error(format!("encoding jpeg variant: {e}"))))?;
            }
            fmt => {
                img.write_to(&mut writer, fmt).map_err(|e| Error::Storage(StorageError::Error(format!("encoding {format} variant: {e}"))))?;
            }
        }
        drop(writer);
        Ok(out)
    }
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
        other => Err(Error::Storage(StorageError::Error(format!("Unsupported variant format '{other}' for pure-Rust image processor")))),
    }
}

fn parse_dim_pair(val: &Json, op: &str) -> Result<(Option<u32>, Option<u32>)> {
    let arr = val.as_array().ok_or_else(|| Error::Storage(StorageError::Error(format!("{op} expects [width, height]"))))?;
    if arr.len() < 2 {
        return Err(Error::Storage(StorageError::Error(format!("{op} expects [width, height]"))));
    }
    let w = if arr[0].is_null() { None } else { Some(as_u32(&arr[0], op)?) };
    let h = if arr[1].is_null() { None } else { Some(as_u32(&arr[1], op)?) };
    Ok((w, h))
}

fn as_u32(val: &Json, op: &str) -> Result<u32> {
    val.as_u64().and_then(|n| u32::try_from(n).ok()).ok_or_else(|| Error::Storage(StorageError::Error(format!("{op} expects non-negative integer dimensions"))))
}

fn fit_dimensions(cw: u32, ch: u32, tw: Option<u32>, th: Option<u32>) -> (u32, u32) {
    if cw == 0 || ch == 0 {
        return (tw.unwrap_or(1), th.unwrap_or(1));
    }
    let (cw_f, ch_f) = (f64::from(cw), f64::from(ch));
    let scale = match (tw, th) {
        (Some(w), Some(h)) => (f64::from(w) / cw_f).min(f64::from(h) / ch_f),
        (Some(w), None) => f64::from(w) / cw_f,
        (None, Some(h)) => f64::from(h) / ch_f,
        (None, None) => 1.0,
    };
    (((cw_f * scale).round() as u32).max(1), ((ch_f * scale).round() as u32).max(1))
}

fn apply_exif_orientation(img: DynamicImage, orientation: u16) -> DynamicImage {
    match orientation {
        2 => img.fliph(),
        3 => img.rotate180(),
        4 => img.flipv(),
        5 => img.rotate90().fliph(),
        6 => img.rotate90(),
        7 => img.rotate270().fliph(),
        8 => img.rotate270(),
        _ => img,
    }
}
