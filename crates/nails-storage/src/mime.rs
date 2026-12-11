//! Marcel-compatible MIME type identification from magic bytes, filename
//! extension, and declared content type.

/// Fallback binary MIME type (`Marcel::MimeType::BINARY`).
pub const BINARY: &str = "application/octet-stream";

/// Identifies a blob's content type using magic bytes first, then filename
/// extension and declared type (mirroring `Marcel::MimeType.for`).
pub fn identify(bytes: &[u8], filename: Option<&str>, declared_type: Option<&str>) -> String {
    let declared = declared_type.map(canonical_media_type).filter(|s| !s.is_empty());
    let from_magic = detect_magic(bytes);
    let from_name = filename.and_then(mime_for_filename);

    if let Some(magic) = from_magic {
        // Refine container types (e.g. XML -> SVG/XHTML, ZIP -> DOCX/EPUB, RIFF -> WebP/WAV/AVI)
        if magic == "application/xml" || magic == "text/xml" {
            if let Some(ref name_mime) = from_name
                && matches!(name_mime.as_str(), "image/svg+xml" | "application/xhtml+xml" | "application/mathml+xml")
            {
                return name_mime.clone();
            }
            if let Some(ref decl) = declared
                && matches!(decl.as_str(), "image/svg+xml" | "application/xhtml+xml" | "application/mathml+xml")
            {
                return decl.clone();
            }
        }
        if magic == "application/zip" {
            if let Some(ref name_mime) = from_name
                && is_zip_subclass(name_mime)
            {
                return name_mime.clone();
            }
            if let Some(ref decl) = declared
                && is_zip_subclass(decl)
            {
                return decl.clone();
            }
        }
        if magic == "application/pdf"
            && let Some(ref name_mime) = from_name
            && name_mime == "application/illustrator"
        {
            return name_mime.clone();
        }
        return magic.to_string();
    }

    if let Some(name_mime) = from_name
        && name_mime != BINARY
    {
        return name_mime;
    }

    if let Some(decl) = declared
        && decl != BINARY
    {
        return decl;
    }

    if !bytes.is_empty() && looks_like_text(bytes) {
        return "text/plain".to_string();
    }

    BINARY.to_string()
}

/// Canonicalizes a `Content-Type` header by dropping parameters and lowercasing.
pub fn canonical_media_type(ct: &str) -> String {
    ct.split(';').next().unwrap_or("").trim().to_ascii_lowercase()
}

/// Returns the MIME type for a filename's extension, or `None`.
pub fn mime_for_filename(filename: &str) -> Option<String> {
    let ext = filename.rsplit_once('.').map(|(_, e)| e)?;
    mime_for_extension(ext)
}

/// Returns the MIME type for a bare extension (e.g. `"jpg"`, `"webp"`, `"pdf"`).
pub fn mime_for_extension(ext: &str) -> Option<String> {
    let ext = ext.trim_start_matches('.').to_ascii_lowercase();
    let known = match ext.as_str() {
        "png" => Some("image/png"),
        "jpg" | "jpeg" | "jpe" => Some("image/jpeg"),
        "gif" => Some("image/gif"),
        "webp" => Some("image/webp"),
        "avif" => Some("image/avif"),
        "heic" => Some("image/heic"),
        "heif" => Some("image/heif"),
        "bmp" => Some("image/bmp"),
        "tif" | "tiff" => Some("image/tiff"),
        "ico" => Some("image/vnd.microsoft.icon"),
        "psd" => Some("image/vnd.adobe.photoshop"),
        "svg" | "svgz" => Some("image/svg+xml"),
        "pdf" => Some("application/pdf"),
        "ai" => Some("application/illustrator"),
        "eps" | "ps" => Some("application/postscript"),
        "mp4" | "m4v" => Some("video/mp4"),
        "mov" | "qt" => Some("video/quicktime"),
        "webm" => Some("video/webm"),
        "mkv" => Some("video/x-matroska"),
        "avi" => Some("video/x-msvideo"),
        "mpg" | "mpeg" => Some("video/mpeg"),
        "flv" => Some("video/x-flv"),
        "mp3" => Some("audio/mpeg"),
        "wav" => Some("audio/wav"),
        "ogg" | "oga" => Some("audio/ogg"),
        "flac" => Some("audio/flac"),
        "aac" | "m4a" => Some("audio/mp4"),
        "aif" | "aiff" => Some("audio/aiff"),
        "caf" => Some("audio/x-caf"),
        "txt" => Some("text/plain"),
        "html" | "htm" => Some("text/html"),
        "xhtml" => Some("application/xhtml+xml"),
        "xml" => Some("application/xml"),
        "css" => Some("text/css"),
        "js" | "mjs" => Some("text/javascript"),
        "json" => Some("application/json"),
        "csv" => Some("text/csv"),
        "zip" => Some("application/zip"),
        "gz" => Some("application/gzip"),
        "swf" => Some("application/x-shockwave-flash"),
        "appcache" => Some("text/cache-manifest"),
        "docx" => Some("application/vnd.openxmlformats-officedocument.wordprocessingml.document"),
        "xlsx" => Some("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
        "pptx" => Some("application/vnd.openxmlformats-officedocument.presentationml.presentation"),
        "epub" => Some("application/epub+zip"),
        _ => None,
    };
    known.map(str::to_string).or_else(|| mime_guess::from_ext(&ext).first_raw().map(str::to_string))
}

/// Returns the primary file extension (without dot) for a MIME type.
pub fn extension_for_mime(mime: &str) -> Option<&'static str> {
    match canonical_media_type(mime).as_str() {
        "image/png" => Some("png"),
        "image/jpeg" => Some("jpg"),
        "image/gif" => Some("gif"),
        "image/webp" => Some("webp"),
        "image/avif" => Some("avif"),
        "image/heic" => Some("heic"),
        "image/heif" => Some("heif"),
        "image/bmp" => Some("bmp"),
        "image/tiff" => Some("tiff"),
        "image/vnd.microsoft.icon" | "image/x-icon" => Some("ico"),
        "image/vnd.adobe.photoshop" => Some("psd"),
        "image/svg+xml" => Some("svg"),
        "application/pdf" => Some("pdf"),
        "video/mp4" => Some("mp4"),
        "video/quicktime" => Some("mov"),
        "video/webm" => Some("webm"),
        "audio/mpeg" => Some("mp3"),
        "audio/wav" => Some("wav"),
        "audio/ogg" => Some("ogg"),
        "audio/flac" => Some("flac"),
        "text/plain" => Some("txt"),
        "text/html" => Some("html"),
        "application/json" => Some("json"),
        "text/csv" => Some("csv"),
        _ => None,
    }
}

/// Mirrors `Marcel::Magic.child?(content_type, parent)` (used by `Blob#pdf?`).
pub fn is_child_of(content_type: Option<&str>, parent: &str) -> bool {
    let Some(ct) = content_type.map(canonical_media_type) else {
        return false;
    };
    if ct == parent {
        return true;
    }
    match parent {
        "application/pdf" => matches!(ct.as_str(), "application/illustrator" | "application/vnd.adobe.illustrator"),
        "application/xml" => ct.ends_with("+xml") || ct == "text/xml",
        "application/zip" => is_zip_subclass(&ct),
        _ => false,
    }
}

fn is_zip_subclass(mime: &str) -> bool {
    mime.ends_with("+zip")
        || matches!(
            mime,
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
                | "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                | "application/vnd.openxmlformats-officedocument.presentationml.presentation"
                | "application/java-archive"
        )
}

fn detect_magic(bytes: &[u8]) -> Option<&'static str> {
    if bytes.is_empty() {
        return None;
    }
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return Some("image/png");
    }
    if bytes.len() >= 3 && bytes[0..3] == [0xFF, 0xD8, 0xFF] {
        return Some("image/jpeg");
    }
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return Some("image/gif");
    }
    if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" {
        if &bytes[8..12] == b"WEBP" {
            return Some("image/webp");
        }
        if &bytes[8..12] == b"WAVE" {
            return Some("audio/wav");
        }
        if &bytes[8..12] == b"AVI " {
            return Some("video/x-msvideo");
        }
    }
    if bytes.starts_with(b"BM") && bytes.len() >= 14 {
        return Some("image/bmp");
    }
    if bytes.starts_with(b"II*\0") || bytes.starts_with(b"MM\0*") {
        return Some("image/tiff");
    }
    if bytes.starts_with(b"8BPS") {
        return Some("image/vnd.adobe.photoshop");
    }
    if bytes.len() >= 4 && bytes[0..4] == [0x00, 0x00, 0x01, 0x00] {
        return Some("image/vnd.microsoft.icon");
    }
    if bytes.starts_with(b"%PDF-") {
        return Some("application/pdf");
    }
    if bytes.starts_with(b"%!PS-Adobe-") {
        return Some("application/postscript");
    }
    if bytes.len() >= 12 && &bytes[4..8] == b"ftyp" {
        let brand = &bytes[8..12];
        if brand == b"avif" || brand == b"avis" {
            return Some("image/avif");
        }
        if matches!(brand, b"heic" | b"heix" | b"hevc" | b"hevx") {
            return Some("image/heic");
        }
        if matches!(brand, b"mif1" | b"msf1" | b"heif") {
            return Some("image/heif");
        }
        if brand == b"qt  " {
            return Some("video/quicktime");
        }
        if brand == b"M4A " {
            return Some("audio/mp4");
        }
        return Some("video/mp4");
    }
    if bytes.starts_with(b"\x1A\x45\xDF\xA3") {
        let window = &bytes[..bytes.len().min(64)];
        if window.windows(4).any(|w| w == b"webm") {
            return Some("video/webm");
        }
        return Some("video/x-matroska");
    }
    if bytes.starts_with(b"FLV\x01") {
        return Some("video/x-flv");
    }
    if bytes.starts_with(b"OggS") {
        return Some("audio/ogg");
    }
    if bytes.starts_with(b"fLaC") {
        return Some("audio/flac");
    }
    if bytes.starts_with(b"ID3") || (bytes.len() >= 2 && bytes[0] == 0xFF && (bytes[1] & 0xE0) == 0xE0) {
        return Some("audio/mpeg");
    }
    if bytes.len() >= 12 && &bytes[0..4] == b"FORM" && (&bytes[8..12] == b"AIFF" || &bytes[8..12] == b"AIFC") {
        return Some("audio/aiff");
    }
    if bytes.starts_with(b"caff") {
        return Some("audio/x-caf");
    }
    if bytes.starts_with(b"PK\x03\x04") || bytes.starts_with(b"PK\x05\x06") {
        return Some("application/zip");
    }
    if bytes.starts_with(b"\x1F\x8B") {
        return Some("application/gzip");
    }
    let trimmed = trim_leading_ascii_ws(bytes);
    if starts_with_ignore_ascii_case(trimmed, b"<svg")
        || (starts_with_ignore_ascii_case(trimmed, b"<?xml") && contains_ignore_ascii_case(&trimmed[..trimmed.len().min(512)], b"<svg"))
    {
        return Some("image/svg+xml");
    }
    if starts_with_ignore_ascii_case(trimmed, b"<!doctype html") || starts_with_ignore_ascii_case(trimmed, b"<html") {
        return Some("text/html");
    }
    if starts_with_ignore_ascii_case(trimmed, b"<?xml") {
        return Some("application/xml");
    }
    None
}

fn trim_leading_ascii_ws(mut bytes: &[u8]) -> &[u8] {
    if let Some(rest) = bytes.strip_prefix(&[0xEF, 0xBB, 0xBF]) {
        bytes = rest;
    }
    while let Some((&first, rest)) = bytes.split_first() {
        if first.is_ascii_whitespace() {
            bytes = rest;
        } else {
            break;
        }
    }
    bytes
}

fn starts_with_ignore_ascii_case(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.len() >= needle.len() && haystack[..needle.len()].eq_ignore_ascii_case(needle)
}

fn contains_ignore_ascii_case(haystack: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() || needle.len() > haystack.len() {
        return false;
    }
    haystack.windows(needle.len()).any(|w| w.eq_ignore_ascii_case(needle))
}

fn looks_like_text(bytes: &[u8]) -> bool {
    let sample = &bytes[..bytes.len().min(512)];
    !sample.contains(&0) && std::str::from_utf8(sample).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    // Rails: Marcel::MimeType identification used by ActiveStorage::Blob::Identifiable
    // https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Blob/Identifiable.html
    #[test]
    fn identifies_magic_bytes_and_falls_back_to_extension_or_declared_type() {
        assert_eq!(identify(b"\x89PNG\r\n\x1a\nrest", Some("photo.bin"), None), "image/png");
        assert_eq!(identify(b"\xFF\xD8\xFF\xE0data", Some("x.txt"), Some("text/plain")), "image/jpeg");
        assert_eq!(identify(b"%PDF-1.7\n", Some("doc.pdf"), None), "application/pdf");
        assert_eq!(identify(b"<svg xmlns='http://www.w3.org/2000/svg'></svg>", Some("logo.svg"), None), "image/svg+xml");
        assert_eq!(identify(b"<html><body>hi</body></html>", Some("evil.png"), Some("image/png")), "text/html");
        assert_eq!(identify(b"hello world", Some("note.txt"), None), "text/plain");
        assert_eq!(identify(b"\x00\x01\x02\x03", None, None), BINARY);
        assert!(is_child_of(Some("application/pdf"), "application/pdf"));
        assert!(is_child_of(Some("application/illustrator"), "application/pdf"));
        assert!(!is_child_of(Some("image/png"), "application/pdf"));
    }
}
