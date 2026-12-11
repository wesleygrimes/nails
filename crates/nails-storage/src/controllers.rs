//! Active Storage HTTP controllers (`app/controllers/active_storage/*`):
//! - [`BlobsRedirectController`]
//! - [`BlobsProxyController`]
//! - [`RepresentationsRedirectController`]
//! - [`RepresentationsProxyController`]
//! - [`DiskController`]
//! - [`DirectUploadsController`]

use std::collections::BTreeMap;

use nails::prelude::*;
use nails::storage::StorageError;
use serde_json::{Value as Json, json};

use crate::config::config;
use crate::models::blob::{Blob, DirectUploadBlobOptions};
use crate::models::variant::Representation;
use crate::models::variation::VariationInput;
use crate::service::disk::{DiskKeyPayload, DiskTokenPayload};
use crate::service::{UploadOptions, default_service, fetch_service, parse_disposition};
use crate::streaming::{send_blob_byte_range_data, send_blob_stream, send_representation_stream, serve_disk_file};
use crate::verifier::verifier;

fn find_signed_blob_or_404(c: &Ctx) -> Result<Option<Blob>> {
    let signed_id = c.params().get("signed_blob_id").or_else(|| c.params().get("signed_id")).unwrap_or("");
    match Blob::find_signed_bang(signed_id, None) {
        Ok(blob) => Ok(Some(blob)),
        Err(Error::Storage(StorageError::InvalidSignature(_)) | Error::RecordNotFound(_)) => Ok(None),
        Err(e) => Err(e),
    }
}

fn resolve_representation_or_404(c: &Ctx, blob: &Blob) -> Result<Option<Representation>> {
    let Some(variation_key) = c.params().get("variation_key") else {
        return Ok(None);
    };
    match blob.representation(VariationInput::Key(variation_key.to_string())) {
        Ok(rep) => Ok(Some(rep.processed()?)),
        Err(Error::Storage(StorageError::InvalidSignature(_))) => Ok(None),
        Err(e) => Err(e),
    }
}

/// `ActiveStorage::Blobs::RedirectController`
pub struct BlobsRedirectController;

impl BlobsRedirectController {
    pub fn show(c: &mut Ctx) -> Result<Response> {
        let Some(blob) = find_signed_blob_or_404(c)? else {
            return c.head(404);
        };
        let ttl = config().service_urls_expire_in;
        c.expires_in(ttl, false);
        let disp = parse_disposition(c.params().get("disposition"));
        let url = blob.url(Some(ttl), disp, None)?;
        c.redirect_to_external(url)
    }
}

/// `ActiveStorage::Blobs::ProxyController`
pub struct BlobsProxyController;

impl BlobsProxyController {
    pub fn show(c: &mut Ctx) -> Result<Response> {
        c.skip_session();
        let Some(blob) = find_signed_blob_or_404(c)? else {
            return c.head(404);
        };
        let disposition = c.params().get("disposition").map(str::to_string);
        if let Some(range) = c.request.header("range").map(str::to_string) {
            return send_blob_byte_range_data(c, &blob, &range, disposition.as_deref());
        }
        if let Some(not_modified) = c.http_cache_forever(true, Some(blob.created_at)) {
            return Ok(not_modified);
        }
        send_blob_stream(c, &blob, disposition.as_deref())
    }
}

/// `ActiveStorage::Representations::RedirectController`
pub struct RepresentationsRedirectController;

impl RepresentationsRedirectController {
    pub fn show(c: &mut Ctx) -> Result<Response> {
        let Some(blob) = find_signed_blob_or_404(c)? else {
            return c.head(404);
        };
        let Some(rep) = resolve_representation_or_404(c, &blob)? else {
            return c.head(404);
        };
        let ttl = config().service_urls_expire_in;
        c.expires_in(ttl, false);
        let disp = parse_disposition(c.params().get("disposition"));
        let url = rep.url(Some(ttl), disp)?;
        c.redirect_to_external(url)
    }
}

/// `ActiveStorage::Representations::ProxyController`
pub struct RepresentationsProxyController;

impl RepresentationsProxyController {
    pub fn show(c: &mut Ctx) -> Result<Response> {
        c.skip_session();
        let Some(blob) = find_signed_blob_or_404(c)? else {
            return c.head(404);
        };
        let Some(rep) = resolve_representation_or_404(c, &blob)? else {
            return c.head(404);
        };
        let disposition = c.params().get("disposition").map(str::to_string);
        if let Some(not_modified) = c.http_cache_forever(true, None) {
            return Ok(not_modified);
        }
        send_representation_stream(c, &rep, disposition.as_deref())
    }
}

/// `ActiveStorage::DiskController`
pub struct DiskController;

impl DiskController {
    pub fn show(c: &mut Ctx) -> Result<Response> {
        let encoded_key = c.params().get("encoded_key").unwrap_or("");
        let Some(payload) = verifier().verified::<DiskKeyPayload>(encoded_key, Some("blob_key")) else {
            return c.head(404);
        };
        let service = fetch_service(Some(&payload.service_name)).or_else(|_| default_service())?;
        let path = match service.path_for(&payload.key) {
            Ok(p) => p,
            Err(Error::Storage(StorageError::InvalidKey(_))) => return c.head(404),
            Err(e) => return Err(e),
        };
        serve_disk_file(c, &path, payload.content_type.as_deref(), Some(&payload.disposition))
    }

    pub fn update(c: &mut Ctx) -> Result<Response> {
        let encoded_token = c.params().get("encoded_token").unwrap_or("");
        let Some(token) = verifier().verified::<DiskTokenPayload>(encoded_token, Some("blob_token")) else {
            return c.head(404);
        };
        let req_ct = c.request.content_mime_type();
        let req_len = c.request.content_length() as u64;
        if token.content_type.as_deref() != req_ct || token.content_length != req_len {
            return c.head(422);
        }
        let service = fetch_service(Some(&token.service_name)).or_else(|_| default_service())?;
        let opts = UploadOptions { checksum: Some(token.checksum), ..UploadOptions::default() };
        match service.upload(&token.key, &c.request.body, &opts) {
            Ok(()) => c.head(204),
            Err(Error::Storage(StorageError::Integrity(_) | StorageError::InvalidKey(_))) => c.head(422),
            Err(e) => Err(e),
        }
    }
}

/// `ActiveStorage::DirectUploadsController`
pub struct DirectUploadsController;

impl DirectUploadsController {
    pub fn create(c: &mut Ctx) -> Result<Response> {
        let raw_json: Option<Json> = (!c.request.body.is_empty()).then(|| serde_json::from_slice(&c.request.body).ok()).flatten();
        let blob_params = c.params().require("blob")?;
        let filename =
            blob_params.get("filename").ok_or_else(|| Error::ParameterMissing("param is missing or the value is empty: filename".into()))?.to_string();
        let byte_size: i64 = blob_params
            .get("byte_size")
            .ok_or_else(|| Error::ParameterMissing("param is missing or the value is empty: byte_size".into()))?
            .parse()
            .map_err(|_| Error::ParameterMissing("invalid byte_size".into()))?;
        let checksum =
            blob_params.get("checksum").ok_or_else(|| Error::ParameterMissing("param is missing or the value is empty: checksum".into()))?.to_string();
        let content_type = blob_params.get("content_type").filter(|s| !s.is_empty()).map(str::to_string);

        let metadata: Option<BTreeMap<String, Json>> = raw_json
            .as_ref()
            .and_then(|v| v.get("blob").and_then(|b| b.get("metadata")).or_else(|| v.get("metadata")))
            .and_then(Json::as_object)
            .map(|obj| obj.iter().map(|(k, v)| (k.clone(), v.clone())).collect());

        let mut opts = DirectUploadBlobOptions::new(filename, byte_size, checksum);
        if let Some(ct) = content_type {
            opts = opts.content_type(ct);
        }
        if let Some(meta) = metadata {
            opts = opts.metadata(meta);
        }
        let blob = Blob::create_before_direct_upload(opts)?;
        let signed_id = blob.signed_id(None, None, None)?;
        let direct_url = blob.service_url_for_direct_upload(None)?;
        let direct_headers = blob.service_headers_for_direct_upload()?;

        let body = json!({
            "id": blob.id,
            "key": blob.key,
            "filename": blob.filename().sanitized(),
            "content_type": blob.content_type,
            "metadata": blob.metadata_map(),
            "service_name": blob.service_name,
            "byte_size": blob.byte_size,
            "checksum": blob.checksum,
            "created_at": blob.created_at,
            "signed_id": signed_id,
            "attachable_sgid": signed_id,
            "direct_upload": {
                "url": direct_url,
                "headers": direct_headers,
            }
        });
        c.render_json(200, &body)
    }
}
