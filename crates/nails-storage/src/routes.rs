//! Active Storage routes (`config/routes.rb`) and URL/path helpers
//! (`rails_blob_path`, `rails_representation_path`, `rails_storage_proxy_path`,
//! `rails_storage_redirect_path`).

use std::time::Duration;

use nails::Disposition;
use nails::error::Result;
use nails::record::Model;
use nails::routing::Routes;
use nails::storage::StorageRouteMode;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};

use crate::config::{RouteResolution, config};
use crate::controllers::{
    BlobsProxyController, BlobsRedirectController, DirectUploadsController, DiskController, RepresentationsProxyController, RepresentationsRedirectController,
};
use crate::current::Current;
use crate::models::blob::Blob;
use crate::models::preview::Preview;
use crate::models::variant::{BlobVariant, Representation};

const PATH_SEGMENT: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'.').remove(b'_').remove(b'~');

/// Draws Active Storage routes onto `routes` (respecting `config.draw_routes`,
/// `config.draw_direct_upload_route`, and `config.routes_prefix`).
pub fn draw(routes: &mut Routes) {
    let cfg = config();
    if !cfg.draw_routes {
        return;
    }
    let prefix = cfg.routes_prefix.trim_end_matches('/');
    routes.scope(prefix, |r| {
        r.get("/blobs/redirect/:signed_id/*filename", BlobsRedirectController::show).as_("rails_service_blob");
        r.get("/blobs/proxy/:signed_id/*filename", BlobsProxyController::show).as_("rails_service_blob_proxy");
        r.get("/blobs/:signed_id/*filename", BlobsRedirectController::show);

        r.get("/representations/redirect/:signed_blob_id/:variation_key/*filename", RepresentationsRedirectController::show).as_("rails_blob_representation");
        r.get("/representations/proxy/:signed_blob_id/:variation_key/*filename", RepresentationsProxyController::show).as_("rails_blob_representation_proxy");
        r.get("/representations/:signed_blob_id/:variation_key/*filename", RepresentationsRedirectController::show);

        r.get("/disk/:encoded_key/*filename", DiskController::show).as_("rails_disk_service");
        r.put("/disk/:encoded_token", DiskController::update).as_("update_rails_disk_service").skip_csrf();

        if cfg.draw_direct_upload_route {
            r.post("/direct_uploads", DirectUploadsController::create).as_("rails_direct_uploads");
        }
    });
}

/// Escapes a filename segment for Active Storage URLs.
pub fn escape_filename(filename: &str) -> String {
    utf8_percent_encode(filename, PATH_SEGMENT).to_string()
}

/// Returns `rails_direct_uploads_path` (e.g. `"/rails/active_storage/direct_uploads"`).
pub fn rails_direct_uploads_path() -> String {
    let prefix = config().routes_prefix;
    format!("{}/direct_uploads", prefix.trim_end_matches('/'))
}

/// Options for generating Active Storage paths and URLs.
#[derive(Clone, Debug, Default)]
pub struct RouteUrlOptions {
    pub disposition: Option<Disposition>,
    pub expires_in: Option<Duration>,
}

impl RouteUrlOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn disposition(mut self, disposition: Disposition) -> Self {
        self.disposition = Some(disposition);
        self
    }

    pub fn expires_in(mut self, duration: Duration) -> Self {
        self.expires_in = Some(duration);
        self
    }
}

fn disposition_query(disposition: Option<Disposition>) -> &'static str {
    match disposition {
        Some(Disposition::Attachment) => "?disposition=attachment",
        Some(Disposition::Inline) => "?disposition=inline",
        None => "",
    }
}

fn current_base_url() -> String {
    if let Some(opts) = Current::url_options() {
        return opts.base_url();
    }
    if let Some(app) = nails::app::current() {
        return format!("{}://{}", app.default_protocol, app.default_host);
    }
    "http://localhost:3000".into()
}

fn effective_proxy(mode: StorageRouteMode) -> bool {
    match mode {
        StorageRouteMode::Proxy => true,
        StorageRouteMode::Redirect => false,
        StorageRouteMode::Default => config().resolve_model_to_route == RouteResolution::Proxy,
    }
}

pub fn blob_path_with_mode(blob: &Blob, mode: StorageRouteMode, opts: &RouteUrlOptions) -> Result<String> {
    let cfg = config();
    let expires_in = opts.expires_in.or(cfg.urls_expire_in);
    let signed_id = blob.signed_id(None, expires_in, None)?;
    let prefix = cfg.routes_prefix.trim_end_matches('/');
    let kind = if effective_proxy(mode) { "proxy" } else { "redirect" };
    let fname = escape_filename(&blob.filename().sanitized());
    let qs = disposition_query(opts.disposition);
    Ok(format!("{prefix}/blobs/{kind}/{signed_id}/{fname}{qs}"))
}

pub fn representation_path_with_mode(blob: &Blob, variation_key: &str, mode: StorageRouteMode, opts: &RouteUrlOptions) -> Result<String> {
    let cfg = config();
    let expires_in = opts.expires_in.or(cfg.urls_expire_in);
    let signed_blob_id = blob.signed_id(None, expires_in, None)?;
    let prefix = cfg.routes_prefix.trim_end_matches('/');
    let kind = if effective_proxy(mode) { "proxy" } else { "redirect" };
    let fname = escape_filename(&blob.filename().sanitized());
    let qs = disposition_query(opts.disposition);
    Ok(format!("{prefix}/representations/{kind}/{signed_blob_id}/{variation_key}/{fname}{qs}"))
}

/// `rails_blob_path(blob)`
pub fn rails_blob_path(blob: &Blob, opts: &RouteUrlOptions) -> Result<String> {
    blob_path_with_mode(blob, StorageRouteMode::Default, opts)
}

/// `rails_blob_url(blob)`
pub fn rails_blob_url(blob: &Blob, opts: &RouteUrlOptions) -> Result<String> {
    Ok(format!("{}{}", current_base_url(), rails_blob_path(blob, opts)?))
}

/// `rails_storage_redirect_path(blob)`
pub fn rails_storage_redirect_path(blob: &Blob, opts: &RouteUrlOptions) -> Result<String> {
    blob_path_with_mode(blob, StorageRouteMode::Redirect, opts)
}

/// `rails_storage_redirect_url(blob)`
pub fn rails_storage_redirect_url(blob: &Blob, opts: &RouteUrlOptions) -> Result<String> {
    Ok(format!("{}{}", current_base_url(), rails_storage_redirect_path(blob, opts)?))
}

/// `rails_storage_proxy_path(blob)`
pub fn rails_storage_proxy_path(blob: &Blob, opts: &RouteUrlOptions) -> Result<String> {
    blob_path_with_mode(blob, StorageRouteMode::Proxy, opts)
}

/// `rails_storage_proxy_url(blob)`
pub fn rails_storage_proxy_url(blob: &Blob, opts: &RouteUrlOptions) -> Result<String> {
    Ok(format!("{}{}", current_base_url(), rails_storage_proxy_path(blob, opts)?))
}

/// `rails_representation_path(representation)`
pub fn rails_representation_path(rep: &Representation, opts: &RouteUrlOptions) -> Result<String> {
    let vkey = rep.variation().key()?;
    representation_path_with_mode(rep.blob(), &vkey, StorageRouteMode::Default, opts)
}

/// `rails_representation_url(representation)`
pub fn rails_representation_url(rep: &Representation, opts: &RouteUrlOptions) -> Result<String> {
    Ok(format!("{}{}", current_base_url(), rails_representation_path(rep, opts)?))
}

/// `rails_representation_path(variant)`
pub fn rails_variant_path(variant: &BlobVariant, opts: &RouteUrlOptions) -> Result<String> {
    let vkey = variant.variation().key()?;
    representation_path_with_mode(variant.blob(), &vkey, StorageRouteMode::Default, opts)
}

/// `rails_storage_proxy_path(variant)`
pub fn rails_variant_proxy_path(variant: &BlobVariant, opts: &RouteUrlOptions) -> Result<String> {
    let vkey = variant.variation().key()?;
    representation_path_with_mode(variant.blob(), &vkey, StorageRouteMode::Proxy, opts)
}

/// `rails_storage_redirect_path(variant)`
pub fn rails_variant_redirect_path(variant: &BlobVariant, opts: &RouteUrlOptions) -> Result<String> {
    let vkey = variant.variation().key()?;
    representation_path_with_mode(variant.blob(), &vkey, StorageRouteMode::Redirect, opts)
}

/// `rails_representation_path(preview)`
pub fn rails_preview_path(preview: &Preview, opts: &RouteUrlOptions) -> Result<String> {
    let vkey = preview.variation().key()?;
    representation_path_with_mode(preview.blob(), &vkey, StorageRouteMode::Default, opts)
}

/// Resolves a `MiniJinja` template value (a serialized `Blob`, `Attachment`,
/// `PreloadedAttachment`, `BlobVariant`, `Preview`, or `Representation`) into
/// its Active Storage route path.
pub(crate) fn resolve_view_path(
    value: &minijinja::Value,
    mode: StorageRouteMode,
    disposition: Option<&str>,
    expires_in_secs: Option<u64>,
) -> Option<std::result::Result<String, String>> {
    let opts =
        RouteUrlOptions { disposition: disposition.map(|d| crate::service::parse_disposition(Some(d))), expires_in: expires_in_secs.map(Duration::from_secs) };

    // Case 1: Serialized Variant / Preview / Representation
    if let Ok(kind) = value.get_attr("__nails_storage_kind")
        && kind.as_str() == Some("representation")
    {
        let blob_id = value.get_attr("blob_id").ok().and_then(|v| v.as_i64())?;
        let vkey = value.get_attr("variation_key").ok().and_then(|v| v.as_str().map(str::to_string))?;
        return Some(Blob::find(blob_id).and_then(|blob| representation_path_with_mode(&blob, &vkey, mode, &opts)).map_err(|e| e.to_string()));
    }

    // Case 2: Serialized PreloadedAttachment (has nested `blob` object)
    if let Ok(nested_blob) = value.get_attr("blob")
        && !nested_blob.is_undefined()
        && !nested_blob.is_none()
        && let Some(id) = nested_blob.get_attr("id").ok().and_then(|v| v.as_i64())
    {
        return Some(Blob::find(id).and_then(|blob| blob_path_with_mode(&blob, mode, &opts)).map_err(|e| e.to_string()));
    }

    // Case 3: Serialized Attachment (has `blob_id` and `record_type`)
    if let Ok(blob_id_val) = value.get_attr("blob_id")
        && let Some(blob_id) = blob_id_val.as_i64()
        && value.get_attr("record_type").ok().and_then(|v| v.as_str().map(str::to_string)).is_some()
    {
        return Some(Blob::find(blob_id).and_then(|blob| blob_path_with_mode(&blob, mode, &opts)).map_err(|e| e.to_string()));
    }

    // Case 4: Serialized Blob (has `id`, `key`, `filename`, `service_name`)
    if let Ok(id_val) = value.get_attr("id")
        && let Some(id) = id_val.as_i64()
        && value.get_attr("key").ok().and_then(|v| v.as_str().map(str::to_string)).is_some()
        && value.get_attr("service_name").ok().and_then(|v| v.as_str().map(str::to_string)).is_some()
    {
        return Some(Blob::find(id).and_then(|blob| blob_path_with_mode(&blob, mode, &opts)).map_err(|e| e.to_string()));
    }

    None
}
