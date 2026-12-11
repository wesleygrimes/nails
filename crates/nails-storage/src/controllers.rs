//! Active Storage HTTP controllers and RFC 9110 byte-range streaming:
//! - [`BlobsRedirectController`] & [`BlobsProxyController`]
//! - [`RepresentationsRedirectController`] & [`RepresentationsProxyController`]
//! - [`DiskController`] (`GET` signed download & `PUT` direct upload)
//! - [`DirectUploadsController`] (`POST` direct upload blob creation)

use std::collections::BTreeMap;

use nails::controller::{Ctx, Response, content_disposition_header};
use nails::error::{Error, Result};
use nails::storage::StorageError;
use serde_json::{Value as Json, json};

use crate::blob::{Blob, DirectUploadBlobOptions};
use crate::config::config;
use crate::disk::{DiskKeyPayload, DiskTokenPayload};
use crate::service::{fetch_service, parse_disposition};
use crate::variant::{Representation, Variation};
use crate::verifier::verifier;

// -- Streaming helpers (`ActiveStorage::Streaming`) ------------------------

fn send_blob_byte_range_data(c: &mut Ctx, blob: &Blob, range_header: &str, disposition: Option<&str>) -> Result<Response> {
    let total = u64::try_from(blob.byte_size.max(0)).unwrap_or(0);
    let not_satisfiable = |c: &Ctx| -> Result<Response> { Ok(c.head(416)?.header("content-range", &format!("bytes */{total}"))) };
    if total == 0 {
        return not_satisfiable(c);
    }
    let Ok(parsed) = http_range_header::parse_range_header(range_header) else {
        return not_satisfiable(c);
    };
    let Ok(ranges) = parsed.validate(total) else {
        return not_satisfiable(c);
    };
    let cfg = config();
    if ranges.is_empty() || ranges.len() > cfg.streaming_max_ranges {
        return not_satisfiable(c);
    }
    let requested: u64 = ranges.iter().map(|r| r.end().saturating_sub(*r.start())).sum();
    if requested >= cfg.streaming_chunk_max_size as u64 {
        return not_satisfiable(c);
    }

    let disp = blob.forced_disposition_for_serving().unwrap_or_else(|| parse_disposition(disposition));
    let disp_header = content_disposition_header(disp, Some(&blob.filename().sanitized()));
    let ct = blob.content_type_for_serving();

    if ranges.len() == 1 {
        let (start, end) = (*ranges[0].start(), *ranges[0].end());
        let data = match blob.download_chunk(start..end + 1) {
            Ok(d) => d,
            Err(Error::Storage(StorageError::FileNotFound(_))) => {
                c.expires_now();
                return c.head(404);
            }
            Err(e) => return Err(e),
        };
        let len = data.len().to_string();
        return Ok(Response::new(206, &ct, data)
            .header("content-range", &format!("bytes {start}-{end}/{total}"))
            .header("accept-ranges", "bytes")
            .header("content-length", &len)
            .header("content-disposition", &disp_header));
    }

    let mut rnd = [0u8; 16];
    rand::fill(&mut rnd);
    let boundary = hex::encode(rnd);
    let mut body = Vec::new();
    for range in &ranges {
        let (start, end) = (*range.start(), *range.end());
        let chunk = match blob.download_chunk(start..end + 1) {
            Ok(d) => d,
            Err(Error::Storage(StorageError::FileNotFound(_))) => {
                c.expires_now();
                return c.head(404);
            }
            Err(e) => return Err(e),
        };
        body.extend_from_slice(format!("\r\n--{boundary}\r\nContent-Type: {ct}\r\nContent-Range: bytes {start}-{end}/{total}\r\n\r\n").as_bytes());
        body.extend_from_slice(&chunk);
    }
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    let len = body.len().to_string();
    Ok(Response::new(206, &format!("multipart/byteranges; boundary={boundary}"), body)
        .header("accept-ranges", "bytes")
        .header("content-length", &len)
        .header("content-disposition", &disp_header))
}

fn send_blob_stream(c: &mut Ctx, blob: &Blob, disposition: Option<&str>) -> Result<Response> {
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

fn send_representation_stream(c: &mut Ctx, rep: &Representation, disposition: Option<&str>) -> Result<Response> {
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
    let disp_header = content_disposition_header(disp, Some(&rep.filename()?.sanitized()));
    let ct = rep.content_type_for_serving()?;
    let len = data.len().to_string();
    Ok(Response::new(200, &ct, data).header("accept-ranges", "bytes").header("content-length", &len).header("content-disposition", &disp_header))
}

// -- Controllers -----------------------------------------------------------

fn find_blob_param(c: &Ctx, key: &str) -> Result<Option<Blob>> {
    let Some(signed) = c.params().get(key) else { return Ok(None) };
    Blob::find_signed(signed, None)
}

fn resolve_representation(c: &Ctx) -> Result<Option<Representation>> {
    let Some(blob) = find_blob_param(c, "signed_blob_id")? else { return Ok(None) };
    let Some(vkey) = c.params().get("variation_key") else { return Ok(None) };
    let Ok(variation) = Variation::decode(vkey) else { return Ok(None) };
    Ok(Some(blob.representation(variation)?.processed()?))
}

/// `ActiveStorage::Blobs::RedirectController`
pub struct BlobsRedirectController;

impl BlobsRedirectController {
    pub fn show(c: &mut Ctx) -> Result<Response> {
        let Some(blob) = find_blob_param(c, "signed_id")? else { return c.head(404) };
        c.expires_in(config().service_urls_expire_in, false);
        let disp = parse_disposition(c.params().get("disposition"));
        let url = blob.url(None, disp, None)?;
        c.redirect_to_external(&url)
    }
}

/// `ActiveStorage::Blobs::ProxyController`
pub struct BlobsProxyController;

impl BlobsProxyController {
    pub fn show(c: &mut Ctx) -> Result<Response> {
        c.skip_session();
        let Some(blob) = find_blob_param(c, "signed_id")? else { return c.head(404) };
        if let Some(not_modified) = c.fresh_when(None, Some(blob.created_at)) {
            return Ok(not_modified);
        }
        c.http_cache_forever(true, Some(blob.created_at));
        let disp = c.params().get("disposition").map(str::to_string);
        if let Some(range) = c.request.header("range").map(str::to_string) {
            send_blob_byte_range_data(c, &blob, &range, disp.as_deref())
        } else {
            send_blob_stream(c, &blob, disp.as_deref())
        }
    }
}

/// `ActiveStorage::Representations::RedirectController`
pub struct RepresentationsRedirectController;

impl RepresentationsRedirectController {
    pub fn show(c: &mut Ctx) -> Result<Response> {
        let Some(rep) = resolve_representation(c)? else { return c.head(404) };
        c.expires_in(config().service_urls_expire_in, false);
        let disp = parse_disposition(c.params().get("disposition"));
        let url = rep.url(None, disp)?;
        c.redirect_to_external(&url)
    }
}

/// `ActiveStorage::Representations::ProxyController`
pub struct RepresentationsProxyController;

impl RepresentationsProxyController {
    pub fn show(c: &mut Ctx) -> Result<Response> {
        c.skip_session();
        let Some(rep) = resolve_representation(c)? else { return c.head(404) };
        if let Some(not_modified) = c.fresh_when(None, Some(rep.blob().created_at)) {
            return Ok(not_modified);
        }
        c.http_cache_forever(true, Some(rep.blob().created_at));
        let disp = c.params().get("disposition").map(str::to_string);
        send_representation_stream(c, &rep, disp.as_deref())
    }
}

/// `ActiveStorage::DiskController`
pub struct DiskController;

impl DiskController {
    pub fn show(c: &mut Ctx) -> Result<Response> {
        let Some(encoded) = c.params().get("encoded_key") else { return c.head(404) };
        let Some(payload) = verifier().verified::<DiskKeyPayload>(encoded, Some("blob_key")) else {
            return c.head(404);
        };
        let svc = fetch_service(Some(&payload.service_name))?;
        let data = match svc.download(&payload.key) {
            Ok(d) => d,
            Err(Error::Storage(StorageError::FileNotFound(_))) => return c.head(404),
            Err(e) => return Err(e),
        };
        let ct = payload.content_type.as_deref().unwrap_or("application/octet-stream");
        let len = data.len().to_string();
        Ok(Response::new(200, ct, data).header("content-disposition", &payload.disposition).header("content-length", &len).header("accept-ranges", "bytes"))
    }

    pub fn update(c: &mut Ctx) -> Result<Response> {
        let Some(encoded) = c.params().get("encoded_token") else { return c.head(404) };
        let Some(token) = verifier().verified::<DiskTokenPayload>(encoded, Some("blob_token")) else {
            return c.head(404);
        };
        let acceptable_ct = match (&token.content_type, c.request.content_mime_type()) {
            (Some(expected), Some(actual)) => expected.eq_ignore_ascii_case(actual),
            (None, _) => true,
            (Some(_), None) => false,
        };
        let actual_len = c.request.content_length() as u64;
        if !acceptable_ct || actual_len != token.content_length {
            return c.head(422);
        }
        let svc = fetch_service(Some(&token.service_name))?;
        let opts = crate::service::UploadOptions {
            checksum: Some(token.checksum),
            metadata: crate::service::ServiceMetadata { content_type: token.content_type, ..Default::default() },
        };
        match svc.upload(&token.key, &c.request.body, &opts) {
            Ok(()) => c.head(204),
            Err(Error::Storage(StorageError::Integrity(_))) => c.head(422),
            Err(e) => Err(e),
        }
    }
}

/// `ActiveStorage::DirectUploadsController`
pub struct DirectUploadsController;

impl DirectUploadsController {
    pub fn create(c: &mut Ctx) -> Result<Response> {
        let body: Json = serde_json::from_slice(&c.request.body).map_err(|_| Error::ParameterMissing("param is missing or the value is empty: blob".into()))?;
        let blob_obj =
            body.get("blob").and_then(Json::as_object).ok_or_else(|| Error::ParameterMissing("param is missing or the value is empty: blob".into()))?;
        let filename = blob_obj
            .get("filename")
            .and_then(Json::as_str)
            .ok_or_else(|| Error::ParameterMissing("param is missing or the value is empty: filename".into()))?;
        let byte_size = blob_obj
            .get("byte_size")
            .and_then(Json::as_i64)
            .ok_or_else(|| Error::ParameterMissing("param is missing or the value is empty: byte_size".into()))?;
        let checksum = blob_obj
            .get("checksum")
            .and_then(Json::as_str)
            .ok_or_else(|| Error::ParameterMissing("param is missing or the value is empty: checksum".into()))?;

        let mut opts = DirectUploadBlobOptions::new(filename, byte_size, checksum);
        if let Some(ct) = blob_obj.get("content_type").and_then(Json::as_str) {
            opts = opts.content_type(ct);
        }
        if let Some(meta) = blob_obj.get("metadata").and_then(Json::as_object) {
            opts = opts.metadata(meta.iter().map(|(k, v)| (k.clone(), v.clone())).collect::<BTreeMap<_, _>>());
        }
        if let Some(svc) = blob_obj.get("service_name").and_then(Json::as_str) {
            opts = opts.service_name(svc);
        }

        let blob = Blob::create_before_direct_upload(opts)?;
        let signed_id = blob.signed_id(None, None, None)?;
        let upload_url = blob.service_url_for_direct_upload(None)?;
        let upload_headers = blob.service_headers_for_direct_upload()?;
        let payload = json!({
            "id": blob.id,
            "key": blob.key,
            "filename": blob.filename,
            "content_type": blob.content_type,
            "metadata": blob.metadata_map(),
            "service_name": blob.service_name,
            "byte_size": blob.byte_size,
            "checksum": blob.checksum,
            "signed_id": signed_id,
            "attachable_sgid": signed_id,
            "direct_upload": {
                "url": upload_url,
                "headers": upload_headers,
            }
        });
        c.render_json(200, &payload)
    }
}
