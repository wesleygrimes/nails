//! `ActiveStorage::Streaming`: byte-range streaming (single and multipart/byteranges)
//! and full blob/representation streaming with safe content-type & disposition enforcement.

use nails::controller::{Ctx, Disposition, Response, content_disposition_header};
use nails::error::{Error, Result};
use nails::storage::StorageError;

use crate::config::config;
use crate::models::blob::Blob;
use crate::models::variant::Representation;
use crate::service::parse_disposition;

/// `ActiveStorage::Streaming#send_blob_byte_range_data`
pub fn send_blob_byte_range_data(c: &mut Ctx, blob: &Blob, range_header: &str, disposition: Option<&str>) -> Result<Response> {
    let total = u64::try_from(blob.byte_size.max(0)).unwrap_or(0);
    let range_not_satisfiable = |c: &Ctx| -> Result<Response> { Ok(c.head(416)?.header("content-range", &format!("bytes */{total}"))) };
    if total == 0 {
        return range_not_satisfiable(c);
    }
    let Ok(parsed) = http_range_header::parse_range_header(range_header) else {
        return range_not_satisfiable(c);
    };
    let Ok(ranges) = parsed.validate(total) else {
        return range_not_satisfiable(c);
    };
    let cfg = config();
    if ranges.is_empty() || ranges.len() > cfg.streaming_max_ranges {
        return range_not_satisfiable(c);
    }
    let total_requested: u64 = ranges.iter().map(|r| r.end().saturating_sub(*r.start())).sum();
    if total_requested >= cfg.streaming_chunk_max_size as u64 {
        return range_not_satisfiable(c);
    }

    let forced_disp = blob.forced_disposition_for_serving();
    let effective_disp = forced_disp.unwrap_or_else(|| parse_disposition(disposition));
    let disp_header = content_disposition_header(effective_disp, Some(&blob.filename().sanitized()));
    let serving_ct = blob.content_type_for_serving();

    if ranges.len() == 1 {
        let range = &ranges[0];
        let start = *range.start();
        let end_inclusive = *range.end();
        let data = match blob.download_chunk(start..end_inclusive + 1) {
            Ok(d) => d,
            Err(Error::Storage(StorageError::FileNotFound(_))) => {
                c.expires_now();
                return c.head(404);
            }
            Err(e) => return Err(e),
        };
        let len = data.len().to_string();
        Ok(Response::new(206, &serving_ct, data)
            .header("content-range", &format!("bytes {start}-{end_inclusive}/{total}"))
            .header("accept-ranges", "bytes")
            .header("content-length", &len)
            .header("content-disposition", &disp_header))
    } else {
        let mut rnd = [0u8; 16];
        rand::fill(&mut rnd);
        let boundary = hex::encode(rnd);
        let content_type = format!("multipart/byteranges; boundary={boundary}");
        let mut body = Vec::new();
        for range in &ranges {
            let start = *range.start();
            let end_inclusive = *range.end();
            let chunk = match blob.download_chunk(start..end_inclusive + 1) {
                Ok(d) => d,
                Err(Error::Storage(StorageError::FileNotFound(_))) => {
                    c.expires_now();
                    return c.head(404);
                }
                Err(e) => return Err(e),
            };
            body.extend_from_slice(format!("\r\n--{boundary}\r\n").as_bytes());
            body.extend_from_slice(format!("Content-Type: {serving_ct}\r\n").as_bytes());
            body.extend_from_slice(format!("Content-Range: bytes {start}-{end_inclusive}/{total}\r\n\r\n").as_bytes());
            body.extend_from_slice(&chunk);
        }
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        let len = body.len().to_string();
        Ok(Response::new(206, &content_type, body).header("accept-ranges", "bytes").header("content-length", &len).header("content-disposition", &disp_header))
    }
}

/// `ActiveStorage::Streaming#send_blob_stream`
pub fn send_blob_stream(c: &mut Ctx, blob: &Blob, disposition: Option<&str>) -> Result<Response> {
    let mut data = Vec::with_capacity(usize::try_from(blob.byte_size.max(0)).unwrap_or(0));
    match blob.download_stream(&mut |chunk| {
        data.extend_from_slice(chunk);
        Ok(())
    }) {
        Ok(()) => {}
        Err(Error::Storage(StorageError::FileNotFound(_))) => {
            c.expires_now();
            return c.head(404);
        }
        Err(e) => {
            c.expires_now();
            return Err(e);
        }
    }
    let disp = blob.forced_disposition_for_serving().unwrap_or_else(|| parse_disposition(disposition));
    let disp_header = content_disposition_header(disp, Some(&blob.filename().sanitized()));
    let ct = blob.content_type_for_serving();
    let len = data.len().to_string();
    Ok(Response::new(200, &ct, data).header("accept-ranges", "bytes").header("content-length", &len).header("content-disposition", &disp_header))
}

/// Streams a processed [`Representation`] (variant or preview).
pub fn send_representation_stream(c: &mut Ctx, rep: &Representation, disposition: Option<&str>) -> Result<Response> {
    let mut data = Vec::new();
    match rep.download_stream(&mut |chunk| {
        data.extend_from_slice(chunk);
        Ok(())
    }) {
        Ok(()) => {}
        Err(Error::Storage(StorageError::FileNotFound(_))) => {
            c.expires_now();
            return c.head(404);
        }
        Err(e) => {
            c.expires_now();
            return Err(e);
        }
    }
    let disp = rep.forced_disposition_for_serving()?.unwrap_or_else(|| parse_disposition(disposition));
    let filename = rep.filename()?;
    let disp_header = content_disposition_header(disp, Some(&filename.sanitized()));
    let ct = rep.content_type_for_serving()?;
    let len = data.len().to_string();
    Ok(Response::new(200, &ct, data).header("content-length", &len).header("content-disposition", &disp_header))
}

/// Serves a local file from disk with optional byte-range support (`ActiveStorage::FileServer`).
pub fn serve_disk_file(c: &mut Ctx, path: &std::path::Path, content_type: Option<&str>, disposition: Option<&str>) -> Result<Response> {
    let bytes = match std::fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return c.head(404),
        Err(e) => return Err(Error::from(e)),
    };
    let ct = content_type.unwrap_or("application/octet-stream");
    let disp = disposition.unwrap_or("attachment");
    let total = bytes.len() as u64;

    if let Some(range_header) = c.request.header("range").map(str::to_string) {
        if total == 0 {
            return c.head(416);
        }
        let Ok(parsed) = http_range_header::parse_range_header(&range_header) else {
            return c.head(416);
        };
        let Ok(ranges) = parsed.validate(total) else {
            return c.head(416);
        };
        if let Some(first) = ranges.first() {
            let start = *first.start() as usize;
            let end_inclusive = *first.end() as usize;
            let slice = bytes[start..=end_inclusive].to_vec();
            let len = slice.len().to_string();
            return Ok(Response::new(206, ct, slice)
                .header("content-range", &format!("bytes {start}-{end_inclusive}/{total}"))
                .header("accept-ranges", "bytes")
                .header("content-length", &len)
                .header("content-disposition", disp));
        }
        return c.head(416);
    }

    let len = bytes.len().to_string();
    Ok(Response::new(200, ct, bytes).header("accept-ranges", "bytes").header("content-length", &len).header("content-disposition", disp))
}

#[allow(dead_code)]
fn _disposition_used(_: Disposition) {}
