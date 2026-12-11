//! Active Storage routes (`/rails/active_storage/...`), Rust URL helpers,
//! and `MiniJinja` view helper resolution.

use std::time::Duration;

use nails::error::Result;
use nails::storage::StorageRouteMode;
use nails::{Disposition, Model, Routes};
use percent_encoding::{AsciiSet, CONTROLS, utf8_percent_encode};

use crate::blob::Blob;
use crate::config::{RouteResolution, config};
use crate::controllers::{
    BlobsProxyController, BlobsRedirectController, DirectUploadsController, DiskController, RepresentationsProxyController, RepresentationsRedirectController,
};
use crate::variant::{Preview, Representation, Variant};
use crate::verifier::current_base_url;

const FILENAME_ESCAPE: &AsciiSet = &CONTROLS.add(b' ').add(b'"').add(b'#').add(b'%').add(b'/').add(b'?').add(b'\\').add(b'<').add(b'>');

pub fn escape_filename(filename: &str) -> String {
    utf8_percent_encode(filename, FILENAME_ESCAPE).to_string()
}

/// Mounts Active Storage routes onto `routes` (respecting `draw_routes`, `draw_direct_upload_route`, `routes_prefix`).
pub fn draw_routes(routes: &mut Routes) {
    let cfg = config();
    if !cfg.draw_routes {
        return;
    }
    let p = cfg.routes_prefix.trim_end_matches('/');
    routes.get(&format!("{p}/blobs/redirect/:signed_id/*filename"), BlobsRedirectController::show).as_("rails_service_blob");
    routes.get(&format!("{p}/blobs/proxy/:signed_id/*filename"), BlobsProxyController::show).as_("rails_service_blob_proxy");
    routes.get(&format!("{p}/blobs/:signed_id/*filename"), BlobsRedirectController::show).as_("rails_blob_legacy");
    routes
        .get(&format!("{p}/representations/redirect/:signed_blob_id/:variation_key/*filename"), RepresentationsRedirectController::show)
        .as_("rails_blob_representation");
    routes
        .get(&format!("{p}/representations/proxy/:signed_blob_id/:variation_key/*filename"), RepresentationsProxyController::show)
        .as_("rails_blob_representation_proxy");
    routes
        .get(&format!("{p}/representations/:signed_blob_id/:variation_key/*filename"), RepresentationsRedirectController::show)
        .as_("rails_blob_representation_legacy");
    routes.get(&format!("{p}/disk/:encoded_key/*filename"), DiskController::show).as_("rails_disk_service");
    routes.put(&format!("{p}/disk/:encoded_token"), DiskController::update).skip_csrf().as_("update_rails_disk_service");
    if cfg.draw_direct_upload_route {
        routes.post(&format!("{p}/direct_uploads"), DirectUploadsController::create).as_("rails_direct_uploads");
    }
}

pub fn rails_direct_uploads_path() -> String {
    format!("{}/direct_uploads", config().routes_prefix.trim_end_matches('/'))
}

#[derive(Clone, Debug, Default)]
pub struct RouteUrlOptions {
    pub disposition: Option<Disposition>,
    pub expires_in: Option<Duration>,
}

fn effective_segment(mode: StorageRouteMode) -> &'static str {
    match mode {
        StorageRouteMode::Redirect => "redirect",
        StorageRouteMode::Proxy => "proxy",
        StorageRouteMode::Default => match config().resolve_model_to_route {
            RouteResolution::Redirect => "redirect",
            RouteResolution::Proxy => "proxy",
        },
    }
}

fn query_suffix(disposition: Option<Disposition>) -> String {
    match disposition {
        Some(Disposition::Attachment) => "?disposition=attachment".into(),
        Some(Disposition::Inline) => "?disposition=inline".into(),
        None => String::new(),
    }
}

fn blob_path_from_parts(id: i64, filename: &str, mode: StorageRouteMode, opts: &RouteUrlOptions) -> Result<String> {
    let signed = Blob::signed_id_for_id(id, None, opts.expires_in, None)?;
    let prefix = config().routes_prefix;
    let p = prefix.trim_end_matches('/');
    let seg = effective_segment(mode);
    let fname = escape_filename(&crate::media::Filename::new(filename).sanitized());
    Ok(format!("{p}/blobs/{seg}/{signed}/{fname}{}", query_suffix(opts.disposition)))
}

fn representation_path_from_parts(id: i64, filename: &str, variation_key: &str, mode: StorageRouteMode, opts: &RouteUrlOptions) -> Result<String> {
    let signed = Blob::signed_id_for_id(id, None, opts.expires_in, None)?;
    let prefix = config().routes_prefix;
    let p = prefix.trim_end_matches('/');
    let seg = effective_segment(mode);
    let fname = escape_filename(&crate::media::Filename::new(filename).sanitized());
    Ok(format!("{p}/representations/{seg}/{signed}/{variation_key}/{fname}{}", query_suffix(opts.disposition)))
}

fn blob_path_with_mode(blob: &Blob, mode: StorageRouteMode, opts: &RouteUrlOptions) -> Result<String> {
    blob_path_from_parts(blob.id, &blob.filename, mode, opts)
}

fn representation_path_with_mode(blob: &Blob, variation_key: &str, mode: StorageRouteMode, opts: &RouteUrlOptions) -> Result<String> {
    representation_path_from_parts(blob.id, &blob.filename, variation_key, mode, opts)
}

pub fn rails_blob_path(blob: &Blob, opts: &RouteUrlOptions) -> Result<String> {
    blob_path_with_mode(blob, StorageRouteMode::Default, opts)
}

pub fn rails_blob_url(blob: &Blob, opts: &RouteUrlOptions) -> Result<String> {
    Ok(format!("{}{}", current_base_url(), rails_blob_path(blob, opts)?))
}

pub fn rails_storage_redirect_path(blob: &Blob, opts: &RouteUrlOptions) -> Result<String> {
    blob_path_with_mode(blob, StorageRouteMode::Redirect, opts)
}

pub fn rails_storage_redirect_url(blob: &Blob, opts: &RouteUrlOptions) -> Result<String> {
    Ok(format!("{}{}", current_base_url(), rails_storage_redirect_path(blob, opts)?))
}

pub fn rails_storage_proxy_path(blob: &Blob, opts: &RouteUrlOptions) -> Result<String> {
    blob_path_with_mode(blob, StorageRouteMode::Proxy, opts)
}

pub fn rails_storage_proxy_url(blob: &Blob, opts: &RouteUrlOptions) -> Result<String> {
    Ok(format!("{}{}", current_base_url(), rails_storage_proxy_path(blob, opts)?))
}

pub fn rails_representation_path(rep: &Representation, opts: &RouteUrlOptions) -> Result<String> {
    representation_path_with_mode(rep.blob(), &rep.variation().key()?, StorageRouteMode::Default, opts)
}

pub fn rails_representation_url(rep: &Representation, opts: &RouteUrlOptions) -> Result<String> {
    Ok(format!("{}{}", current_base_url(), rails_representation_path(rep, opts)?))
}

pub fn rails_variant_path(variant: &Variant, opts: &RouteUrlOptions) -> Result<String> {
    representation_path_with_mode(variant.blob(), &variant.variation().key()?, StorageRouteMode::Default, opts)
}

pub fn rails_variant_proxy_path(variant: &Variant, opts: &RouteUrlOptions) -> Result<String> {
    representation_path_with_mode(variant.blob(), &variant.variation().key()?, StorageRouteMode::Proxy, opts)
}

pub fn rails_variant_redirect_path(variant: &Variant, opts: &RouteUrlOptions) -> Result<String> {
    representation_path_with_mode(variant.blob(), &variant.variation().key()?, StorageRouteMode::Redirect, opts)
}

pub fn rails_preview_path(preview: &Preview, opts: &RouteUrlOptions) -> Result<String> {
    representation_path_with_mode(preview.blob(), &preview.variation().key()?, StorageRouteMode::Default, opts)
}

fn extract_blob_parts(value: &minijinja::Value) -> Option<(i64, String)> {
    let id = value.get_attr("id").ok().and_then(|v| v.as_i64())?;
    let filename = value.get_attr("filename").ok().and_then(|v| v.as_str().map(str::to_string))?;
    value.get_attr("key").ok().and_then(|v| v.as_str().map(str::to_string))?;
    value.get_attr("service_name").ok().and_then(|v| v.as_str().map(str::to_string))?;
    value.get_attr("byte_size").ok().and_then(|v| v.as_i64())?;
    Some((id, filename))
}

/// Resolves a `MiniJinja` template value (a serialized `Blob`, `Attachment`,
/// `PreloadedAttachment`, `Variant`, `Preview`, or `Representation`) into a route path.
pub(crate) fn resolve_view_path(
    value: &minijinja::Value,
    mode: StorageRouteMode,
    disposition: Option<&str>,
    expires_in_secs: Option<u64>,
) -> Option<std::result::Result<String, String>> {
    let opts =
        RouteUrlOptions { disposition: disposition.map(|d| crate::service::parse_disposition(Some(d))), expires_in: expires_in_secs.map(Duration::from_secs) };
    if value.get_attr("__nails_storage_kind").ok().and_then(|v| v.as_str().map(str::to_string)).as_deref() == Some("representation") {
        let blob_id = value.get_attr("blob_id").ok().and_then(|v| v.as_i64())?;
        let vkey = value.get_attr("variation_key").ok().and_then(|v| v.as_str().map(str::to_string))?;
        let filename = value.get_attr("filename").ok().and_then(|v| v.as_str().map(str::to_string));
        return Some(match filename {
            Some(fname) => representation_path_from_parts(blob_id, &fname, &vkey, mode, &opts).map_err(|e| e.to_string()),
            None => Blob::find(blob_id).and_then(|b| representation_path_with_mode(&b, &vkey, mode, &opts)).map_err(|e| e.to_string()),
        });
    }
    if let Ok(nested) = value.get_attr("blob")
        && let Some((id, filename)) = extract_blob_parts(&nested)
    {
        return Some(blob_path_from_parts(id, &filename, mode, &opts).map_err(|e| e.to_string()));
    }
    if let Some(blob_id) = value.get_attr("blob_id").ok().and_then(|v| v.as_i64())
        && value.get_attr("record_type").ok().and_then(|v| v.as_str().map(str::to_string)).is_some()
        && value.get_attr("record_id").ok().and_then(|v| v.as_i64()).is_some()
        && value.get_attr("name").ok().and_then(|v| v.as_str().map(str::to_string)).is_some()
    {
        return Some(Blob::find(blob_id).and_then(|b| blob_path_with_mode(&b, mode, &opts)).map_err(|e| e.to_string()));
    }
    if let Some((id, filename)) = extract_blob_parts(value) {
        return Some(blob_path_from_parts(id, &filename, mode, &opts).map_err(|e| e.to_string()));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_view_path_ignores_unrelated_models_with_key_and_service_name() {
        let unrelated = minijinja::Value::from_serialize(serde_json::json!({
            "id": 7,
            "key": "api_key_abc",
            "service_name": "stripe"
        }));
        assert!(resolve_view_path(&unrelated, StorageRouteMode::Default, None, None).is_none());
    }
}
