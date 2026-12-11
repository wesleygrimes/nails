//! `ActiveStorage::Analyzer::ImageAnalyzer` (pure-Rust `image` + EXIF, plus
//! `ImageMagick` and `Vips` analyzers).

use std::collections::BTreeMap;
use std::process::Command;

use nails::error::Result;
use serde_json::{Value as Json, json};

use super::Analyzer;
use crate::config::{VariantProcessor, config};
use crate::models::blob::Blob;

/// Pure-Rust default image analyzer using the `image` crate and built-in EXIF
/// orientation parsing (swaps width/height for EXIF orientations 5..=8).
pub struct ImageAnalyzer;

impl Analyzer for ImageAnalyzer {
    fn accept(&self, blob: &Blob) -> bool {
        blob.is_image() && matches!(config().variant_processor, VariantProcessor::Image)
    }

    fn metadata(&self, blob: &Blob) -> Result<BTreeMap<String, Json>> {
        let mut out = BTreeMap::new();
        let _ = blob.open(None, |path| {
            let Ok((w, h)) = ::image::image_dimensions(path) else {
                nails::log("Skipping image analysis because the image decoder doesn't support the file");
                return Ok(());
            };
            let rotated = std::fs::read(path).ok().and_then(|bytes| exif_orientation(&bytes)).is_some_and(|o| (5..=8).contains(&o));
            let (width, height) = if rotated { (h, w) } else { (w, h) };
            out.insert("width".into(), json!(width));
            out.insert("height".into(), json!(height));
            Ok(())
        });
        Ok(out)
    }
}

/// `ActiveStorage::Analyzer::ImageAnalyzer::ImageMagick`
pub struct ImageMagickAnalyzer;

impl Analyzer for ImageMagickAnalyzer {
    fn accept(&self, blob: &Blob) -> bool {
        blob.is_image() && matches!(config().variant_processor, VariantProcessor::ImageMagick)
    }

    fn metadata(&self, blob: &Blob) -> Result<BTreeMap<String, Json>> {
        let mut out = BTreeMap::new();
        let cfg = config();
        let bin = cfg.paths.get("identify").map_or("identify", String::as_str).to_string();
        let _ = blob.open(None, |path| {
            let Ok(output) = Command::new(&bin).args(["-format", "%w %h %[orientation]", &format!("{}[0]", path.display())]).output() else {
                nails::log("Skipping image analysis because ImageMagick isn't installed");
                return Ok(());
            };
            if !output.status.success() {
                nails::log("Skipping image analysis because ImageMagick doesn't support the file");
                return Ok(());
            }
            let text = String::from_utf8_lossy(&output.stdout);
            let parts: Vec<&str> = text.split_whitespace().collect();
            if parts.len() >= 2
                && let (Ok(w), Ok(h)) = (parts[0].parse::<u32>(), parts[1].parse::<u32>())
            {
                let rotated = parts.get(2).is_some_and(|o| matches!(*o, "LeftTop" | "RightTop" | "RightBottom" | "LeftBottom"));
                let (width, height) = if rotated { (h, w) } else { (w, h) };
                out.insert("width".into(), json!(width));
                out.insert("height".into(), json!(height));
            }
            Ok(())
        });
        Ok(out)
    }
}

/// `ActiveStorage::Analyzer::ImageAnalyzer::Vips`
pub struct VipsAnalyzer;

impl Analyzer for VipsAnalyzer {
    fn accept(&self, blob: &Blob) -> bool {
        blob.is_image() && matches!(config().variant_processor, VariantProcessor::Vips)
    }

    fn metadata(&self, blob: &Blob) -> Result<BTreeMap<String, Json>> {
        let mut out = BTreeMap::new();
        let cfg = config();
        let bin = cfg.paths.get("vipsheader").map_or("vipsheader", String::as_str).to_string();
        let _ = blob.open(None, |path| {
            let Ok(output) = Command::new(&bin).args(["-a", &path.display().to_string()]).output() else {
                nails::log("Skipping image analysis because vipsheader isn't installed");
                return Ok(());
            };
            if !output.status.success() {
                nails::log("Skipping image analysis because Vips doesn't support the file");
                return Ok(());
            }
            let text = String::from_utf8_lossy(&output.stdout);
            let mut w: Option<u32> = None;
            let mut h: Option<u32> = None;
            let mut orientation: Option<u16> = None;
            for line in text.lines() {
                if let Some((k, v)) = line.split_once(':') {
                    match k.trim() {
                        "width" => w = v.trim().parse().ok(),
                        "height" => h = v.trim().parse().ok(),
                        "orientation" => orientation = v.trim().parse().ok(),
                        _ => {}
                    }
                }
            }
            if let (Some(w), Some(h)) = (w, h) {
                let rotated = orientation.is_some_and(|o| (5..=8).contains(&o));
                let (width, height) = if rotated { (h, w) } else { (w, h) };
                out.insert("width".into(), json!(width));
                out.insert("height".into(), json!(height));
            }
            Ok(())
        });
        Ok(out)
    }
}

/// Extracts the TIFF/JPEG EXIF Orientation tag (0x0112), returning `1..=8` if present.
pub fn exif_orientation(bytes: &[u8]) -> Option<u16> {
    if bytes.starts_with(b"II*\0") || bytes.starts_with(b"MM\0*") {
        return parse_tiff_orientation(bytes);
    }
    if bytes.len() < 4 || bytes[0] != 0xFF || bytes[1] != 0xD8 {
        return None;
    }
    let mut i = 2;
    while i + 4 <= bytes.len() {
        if bytes[i] != 0xFF {
            break;
        }
        let marker = bytes[i + 1];
        if marker == 0xD9 || marker == 0xDA {
            break;
        }
        let len = usize::from(u16::from_be_bytes([bytes[i + 2], bytes[i + 3]]));
        if len < 2 || i + 2 + len > bytes.len() {
            break;
        }
        if marker == 0xE1 {
            let segment = &bytes[i + 4..i + 2 + len];
            if let Some(tiff) = segment.strip_prefix(b"Exif\0\0") {
                return parse_tiff_orientation(tiff);
            }
        }
        i += 2 + len;
    }
    None
}

fn parse_tiff_orientation(tiff: &[u8]) -> Option<u16> {
    if tiff.len() < 8 {
        return None;
    }
    let little = match &tiff[0..2] {
        b"II" => true,
        b"MM" => false,
        _ => return None,
    };
    let read_u16 = |off: usize| -> Option<u16> {
        let b = tiff.get(off..off + 2)?;
        Some(if little { u16::from_le_bytes([b[0], b[1]]) } else { u16::from_be_bytes([b[0], b[1]]) })
    };
    let read_u32 = |off: usize| -> Option<u32> {
        let b = tiff.get(off..off + 4)?;
        Some(if little { u32::from_le_bytes([b[0], b[1], b[2], b[3]]) } else { u32::from_be_bytes([b[0], b[1], b[2], b[3]]) })
    };
    if read_u16(2)? != 42 {
        return None;
    }
    let ifd_offset = read_u32(4)? as usize;
    let count = usize::from(read_u16(ifd_offset)?);
    for entry in 0..count {
        let off = ifd_offset + 2 + entry * 12;
        if off + 12 > tiff.len() {
            break;
        }
        let tag = read_u16(off)?;
        if tag == 0x0112 {
            let val = read_u16(off + 8)?;
            if (1..=8).contains(&val) {
                return Some(val);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    // Rails: ActiveStorage::Analyzer::ImageAnalyzer EXIF rotated orientation (5..8)
    // https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Analyzer/ImageAnalyzer.html
    #[test]
    fn parses_jpeg_exif_orientation_tag() {
        // Minimal JPEG SOI + APP1 Exif (little-endian TIFF with Orientation = 6) + EOI.
        let mut jpeg = vec![0xFF, 0xD8, 0xFF, 0xE1, 0x00, 0x22];
        jpeg.extend_from_slice(b"Exif\0\0");
        jpeg.extend_from_slice(b"II");
        jpeg.extend_from_slice(&42u16.to_le_bytes());
        jpeg.extend_from_slice(&8u32.to_le_bytes());
        jpeg.extend_from_slice(&1u16.to_le_bytes());
        jpeg.extend_from_slice(&0x0112u16.to_le_bytes()); // Orientation tag
        jpeg.extend_from_slice(&3u16.to_le_bytes()); // SHORT
        jpeg.extend_from_slice(&1u32.to_le_bytes()); // count = 1
        jpeg.extend_from_slice(&6u16.to_le_bytes()); // Rotate 90 CW
        jpeg.extend_from_slice(&0u16.to_le_bytes());
        jpeg.extend_from_slice(&0u32.to_le_bytes());
        jpeg.extend_from_slice(&[0xFF, 0xD9]);
        assert_eq!(exif_orientation(&jpeg), Some(6));
    }
}
