//! `ActiveStorage::Service::GCSService`: Google Cloud Storage adapter using
//! GCS JSON/XML REST APIs and RSA-SHA256 V2 signed URLs via `aws-lc-rs`.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Mutex;
use std::time::Duration;

use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::signature::{RSA_PKCS1_SHA256, RsaKeyPair};
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use nails::error::{Error, Result};
use nails::storage::StorageError;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use serde::Deserialize;
use serde_json::{Value as Json, json};

use crate::http as http_client;
use crate::media::DEFAULT_CHUNK_SIZE;
use crate::service::{DirectUploadOptions, Service, ServiceMetadata, UploadOptions, UrlOptions, content_disposition_with};
use crate::verifier as log;

const GCS_SCOPE: &str = "https://www.googleapis.com/auth/devstorage.full_control";
const DEFAULT_TOKEN_URI: &str = "https://oauth2.googleapis.com/token";
const DEFAULT_ENDPOINT: &str = "https://storage.googleapis.com";

#[derive(Clone, Debug, Deserialize)]
struct ServiceAccountKey {
    client_email: String,
    private_key: String,
    #[serde(default)]
    token_uri: Option<String>,
}

#[derive(Clone, Debug)]
struct CachedToken {
    access_token: String,
    expires_at_unix: i64,
}

/// Configuration for [`GcsService`].
#[derive(Clone, Debug)]
pub struct GcsConfig {
    pub bucket: String,
    pub project: Option<String>,
    pub credentials: Option<String>,
    pub access_token: Option<String>,
    pub endpoint: Option<String>,
    pub public: bool,
    pub cache_control: Option<String>,
    pub iam: bool,
    pub gsa_email: Option<String>,
}

impl GcsConfig {
    pub fn from_options(options: &BTreeMap<String, Json>) -> Result<Self> {
        let str_opt = |k: &str| options.get(k).and_then(Json::as_str).map(str::to_string);
        let bucket = str_opt("bucket").ok_or_else(|| Error::Storage(StorageError::Configuration("GCS service requires `bucket`".into())))?;
        let credentials = match options.get("credentials") {
            Some(Json::String(s)) => Some(s.clone()),
            Some(obj @ Json::Object(_)) => Some(obj.to_string()),
            _ => std::env::var("GOOGLE_APPLICATION_CREDENTIALS").ok(),
        };
        Ok(Self {
            bucket,
            project: str_opt("project"),
            credentials,
            access_token: str_opt("access_token"),
            endpoint: str_opt("endpoint"),
            public: options.get("public").and_then(Json::as_bool).unwrap_or(false),
            cache_control: str_opt("cache_control"),
            iam: options.get("iam").and_then(Json::as_bool).unwrap_or(false),
            gsa_email: str_opt("gsa_email"),
        })
    }
}

/// `ActiveStorage::Service::GCSService`
pub struct GcsService {
    name: String,
    cfg: GcsConfig,
    service_account: Option<ServiceAccountKey>,
    cached_token: Mutex<Option<CachedToken>>,
}

impl GcsService {
    pub fn new(name: impl Into<String>, cfg: GcsConfig) -> Result<Self> {
        if cfg.bucket.is_empty() {
            return Err(Error::Storage(StorageError::Configuration("GCS service requires non-empty `bucket`".into())));
        }
        let service_account = match &cfg.credentials {
            Some(raw) => {
                let text = if raw.trim_start().starts_with('{') {
                    raw.clone()
                } else {
                    std::fs::read_to_string(raw).map_err(|e| Error::Storage(StorageError::Configuration(format!("reading GCS credentials {raw}: {e}"))))?
                };
                let parsed: ServiceAccountKey =
                    serde_json::from_str(&text).map_err(|e| Error::Storage(StorageError::Configuration(format!("parsing GCS credentials JSON: {e}"))))?;
                Some(parsed)
            }
            None => None,
        };
        Ok(Self { name: name.into(), cfg, service_account, cached_token: Mutex::new(None) })
    }

    fn endpoint(&self) -> &str {
        self.cfg.endpoint.as_deref().unwrap_or(DEFAULT_ENDPOINT).trim_end_matches('/')
    }

    fn bearer_header(&self) -> Result<Option<(String, String)>> {
        if let Some(tok) = &self.cfg.access_token {
            return Ok(Some(("authorization".into(), format!("Bearer {tok}"))));
        }
        let Some(sa) = &self.service_account else {
            return Ok(None);
        };
        let now = now_unix();
        if let Some(cached) = self.cached_token.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
            && cached.expires_at_unix > now + 60
        {
            return Ok(Some(("authorization".into(), format!("Bearer {}", cached.access_token))));
        }
        let token_uri = sa.token_uri.as_deref().unwrap_or(DEFAULT_TOKEN_URI);
        let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"RS256","typ":"JWT"}"#);
        let claims = json!({
            "iss": sa.client_email,
            "scope": GCS_SCOPE,
            "aud": token_uri,
            "iat": now,
            "exp": now + 3600,
        });
        let payload = URL_SAFE_NO_PAD.encode(claims.to_string().as_bytes());
        let signing_input = format!("{header}.{payload}");
        let sig = sign_rsa_sha256(&sa.private_key, signing_input.as_bytes())?;
        let assertion = format!("{signing_input}.{}", URL_SAFE_NO_PAD.encode(sig));
        let form = format!("grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer&assertion={assertion}");
        let resp = http_client::send("POST", token_uri, &[("content-type".into(), "application/x-www-form-urlencoded".into())], form.into_bytes())?;
        if resp.status >= 300 {
            return Err(Error::Storage(StorageError::Error(format!(
                "GCS OAuth2 token exchange failed (HTTP {}): {}",
                resp.status,
                String::from_utf8_lossy(&resp.body)
            ))));
        }
        let body: Json = serde_json::from_slice(&resp.body).map_err(|e| Error::Storage(StorageError::Error(format!("parsing GCS token response: {e}"))))?;
        let access_token = body
            .get("access_token")
            .and_then(Json::as_str)
            .ok_or_else(|| Error::Storage(StorageError::Error("GCS token response missing access_token".into())))?
            .to_string();
        let expires_in = body.get("expires_in").and_then(Json::as_i64).unwrap_or(3600);
        *self.cached_token.lock().unwrap_or_else(std::sync::PoisonError::into_inner) =
            Some(CachedToken { access_token: access_token.clone(), expires_at_unix: now + expires_in });
        Ok(Some(("authorization".into(), format!("Bearer {access_token}"))))
    }

    fn sign_string(&self, string_to_sign: &str) -> Result<(String, Vec<u8>)> {
        let sa = self.service_account.as_ref().ok_or_else(|| {
            Error::Storage(StorageError::Configuration("Generating GCS signed URLs requires service account credentials with a private_key".into()))
        })?;
        let issuer = self.cfg.gsa_email.clone().unwrap_or_else(|| sa.client_email.clone());
        let sig = sign_rsa_sha256(&sa.private_key, string_to_sign.as_bytes())?;
        Ok((issuer, sig))
    }

    /// Generates a GCS V2 signed URL (matching Rails' `GCSService`).
    #[allow(clippy::too_many_arguments)]
    pub fn signed_url_v2(
        &self,
        method: &str,
        key: &str,
        expires_in: Duration,
        content_md5: &str,
        content_type: &str,
        ext_headers: &BTreeMap<String, String>,
        extra_query: &[(&str, &str)],
    ) -> Result<String> {
        let expires = now_unix().saturating_add(i64::try_from(expires_in.as_secs()).unwrap_or(300));
        let encoded_key = encode_gcs_path(key);
        let canonical_resource = format!("/{}/{encoded_key}", self.cfg.bucket);
        let mut canonical_ext = String::new();
        for (k, v) in ext_headers {
            canonical_ext.push_str(&format!("{}:{}\n", k.to_ascii_lowercase(), v.trim()));
        }
        let string_to_sign = format!("{method}\n{content_md5}\n{content_type}\n{expires}\n{canonical_ext}{canonical_resource}");
        let (issuer, sig_bytes) = self.sign_string(&string_to_sign)?;
        let sig_b64 = STANDARD.encode(sig_bytes);
        let mut query = vec![format!("GoogleAccessId={}", pct_encode(&issuer)), format!("Expires={expires}"), format!("Signature={}", pct_encode(&sig_b64))];
        for (k, v) in extra_query {
            query.push(format!("{}={}", pct_encode(k), pct_encode(v)));
        }
        Ok(format!("{}{canonical_resource}?{}", self.endpoint(), query.join("&")))
    }

    fn auth_headers(&self, mut headers: Vec<(String, String)>) -> Result<Vec<(String, String)>> {
        if let Some(auth) = self.bearer_header()? {
            headers.push(auth);
        }
        Ok(headers)
    }
}

impl Service for GcsService {
    fn name(&self) -> &str {
        &self.name
    }

    fn service_type(&self) -> &'static str {
        "GCS"
    }

    fn is_public(&self) -> bool {
        self.cfg.public
    }

    fn upload(&self, key: &str, bytes: &[u8], opts: &UploadOptions) -> Result<()> {
        log::instrument_upload("GCS", key, opts.checksum.as_deref(), || {
            let boundary = "nails_gcs_multipart_boundary";
            let mut meta_obj = serde_json::Map::new();
            meta_obj.insert("name".into(), Json::String(key.to_string()));
            if let Some(ct) = &opts.metadata.content_type {
                meta_obj.insert("contentType".into(), Json::String(ct.clone()));
            }
            if let (Some(disp), Some(fname)) = (opts.metadata.disposition, &opts.metadata.filename) {
                meta_obj.insert("contentDisposition".into(), Json::String(content_disposition_with(disp, fname)));
            }
            if let Some(cc) = &self.cfg.cache_control {
                meta_obj.insert("cacheControl".into(), Json::String(cc.clone()));
            }
            if let Some(md5) = &opts.checksum {
                meta_obj.insert("md5Hash".into(), Json::String(md5.clone()));
            }
            if !opts.metadata.custom_metadata.is_empty() {
                let custom: serde_json::Map<String, Json> = opts.metadata.custom_metadata.iter().map(|(k, v)| (k.clone(), Json::String(v.clone()))).collect();
                meta_obj.insert("metadata".into(), Json::Object(custom));
            }
            let meta_json = Json::Object(meta_obj).to_string();
            let media_ct = opts.metadata.content_type.as_deref().unwrap_or("application/octet-stream");
            let mut body = Vec::new();
            body.extend_from_slice(
                format!("--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n{meta_json}\r\n--{boundary}\r\nContent-Type: {media_ct}\r\n\r\n")
                    .as_bytes(),
            );
            body.extend_from_slice(bytes);
            body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

            let url = format!("{}/upload/storage/v1/b/{}/o?uploadType=multipart", self.endpoint(), pct_encode(&self.cfg.bucket));
            let headers = self.auth_headers(vec![("content-type".into(), format!("multipart/related; boundary={boundary}"))])?;
            let resp = http_client::send("POST", &url, &headers, body)?;
            if resp.status == 400 {
                return Err(Error::Storage(StorageError::Integrity(format!("GCS rejected upload for '{key}': {}", String::from_utf8_lossy(&resp.body)))));
            }
            if resp.status >= 300 {
                return Err(gcs_error("upload", &resp));
            }
            Ok(())
        })
    }

    fn update_metadata(&self, key: &str, metadata: &ServiceMetadata) -> Result<()> {
        let mut patch = serde_json::Map::new();
        if let Some(ct) = &metadata.content_type {
            patch.insert("contentType".into(), Json::String(ct.clone()));
        }
        if let (Some(disp), Some(fname)) = (metadata.disposition, &metadata.filename) {
            patch.insert("contentDisposition".into(), Json::String(content_disposition_with(disp, fname)));
        }
        if !metadata.custom_metadata.is_empty() {
            let custom: serde_json::Map<String, Json> = metadata.custom_metadata.iter().map(|(k, v)| (k.clone(), Json::String(v.clone()))).collect();
            patch.insert("metadata".into(), Json::Object(custom));
        }
        let url = format!("{}/storage/v1/b/{}/o/{}", self.endpoint(), pct_encode(&self.cfg.bucket), pct_encode(key));
        let headers = self.auth_headers(vec![("content-type".into(), "application/json".into())])?;
        let resp = http_client::send("PATCH", &url, &headers, Json::Object(patch).to_string().into_bytes())?;
        if resp.status >= 300 {
            return Err(gcs_error("update_metadata", &resp));
        }
        Ok(())
    }

    fn download(&self, key: &str) -> Result<Vec<u8>> {
        log::instrument_download("GCS", key, || {
            let url = format!("{}/storage/v1/b/{}/o/{}?alt=media", self.endpoint(), pct_encode(&self.cfg.bucket), pct_encode(key));
            let headers = self.auth_headers(vec![])?;
            let resp = http_client::send("GET", &url, &headers, vec![])?;
            if resp.status == 404 {
                return Err(Error::Storage(StorageError::FileNotFound(format!("GCS object not found: {key}"))));
            }
            if resp.status >= 300 {
                return Err(gcs_error("download", &resp));
            }
            Ok(resp.body)
        })
    }

    fn download_stream(&self, key: &str, on_chunk: &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<()> {
        log::instrument_download("GCS", key, || {
            let meta_url = format!("{}/storage/v1/b/{}/o/{}", self.endpoint(), pct_encode(&self.cfg.bucket), pct_encode(key));
            let headers = self.auth_headers(vec![])?;
            let meta_resp = http_client::send("GET", &meta_url, &headers, vec![])?;
            if meta_resp.status == 404 {
                return Err(Error::Storage(StorageError::FileNotFound(format!("GCS object not found: {key}"))));
            }
            if meta_resp.status >= 300 {
                return Err(gcs_error("metadata", &meta_resp));
            }
            let meta: Json = serde_json::from_slice(&meta_resp.body).unwrap_or_default();
            let total: u64 = meta.get("size").and_then(|v| v.as_str().and_then(|s| s.parse().ok()).or_else(|| v.as_u64())).unwrap_or(0);
            if total == 0 {
                return Ok(());
            }
            let chunk_size = DEFAULT_CHUNK_SIZE as u64;
            let mut offset = 0u64;
            while offset < total {
                let end = (offset + chunk_size).min(total);
                let chunk = self.download_chunk(key, offset..end)?;
                on_chunk(&chunk)?;
                offset = end;
            }
            Ok(())
        })
    }

    fn download_chunk(&self, key: &str, range: Range<u64>) -> Result<Vec<u8>> {
        let url = format!("{}/storage/v1/b/{}/o/{}?alt=media", self.endpoint(), pct_encode(&self.cfg.bucket), pct_encode(key));
        let range_val = format!("bytes={}-{}", range.start, range.end.saturating_sub(1));
        let headers = self.auth_headers(vec![("range".into(), range_val)])?;
        let resp = http_client::send("GET", &url, &headers, vec![])?;
        if resp.status == 404 {
            return Err(Error::Storage(StorageError::FileNotFound(format!("GCS object not found: {key}"))));
        }
        if resp.status >= 300 {
            return Err(gcs_error("download_chunk", &resp));
        }
        Ok(resp.body)
    }

    fn compose(&self, source_keys: &[String], destination_key: &str, metadata: &ServiceMetadata) -> Result<()> {
        let sources: Vec<Json> = source_keys.iter().map(|k| json!({ "name": k })).collect();
        let mut dest = serde_json::Map::new();
        if let Some(ct) = &metadata.content_type {
            dest.insert("contentType".into(), Json::String(ct.clone()));
        }
        if let (Some(disp), Some(fname)) = (metadata.disposition, &metadata.filename) {
            dest.insert("contentDisposition".into(), Json::String(content_disposition_with(disp, fname)));
        }
        if !metadata.custom_metadata.is_empty() {
            let custom: serde_json::Map<String, Json> = metadata.custom_metadata.iter().map(|(k, v)| (k.clone(), Json::String(v.clone()))).collect();
            dest.insert("metadata".into(), Json::Object(custom));
        }
        let body = json!({ "sourceObjects": sources, "destination": Json::Object(dest) });
        let url = format!("{}/storage/v1/b/{}/o/{}/compose", self.endpoint(), pct_encode(&self.cfg.bucket), pct_encode(destination_key));
        let headers = self.auth_headers(vec![("content-type".into(), "application/json".into())])?;
        let resp = http_client::send("POST", &url, &headers, body.to_string().into_bytes())?;
        if resp.status >= 300 {
            return Err(gcs_error("compose", &resp));
        }
        Ok(())
    }

    fn delete(&self, key: &str) -> Result<()> {
        log::instrument_delete("GCS", key, || {
            let url = format!("{}/storage/v1/b/{}/o/{}", self.endpoint(), pct_encode(&self.cfg.bucket), pct_encode(key));
            let headers = self.auth_headers(vec![])?;
            let resp = http_client::send("DELETE", &url, &headers, vec![])?;
            if resp.status >= 300 && resp.status != 404 {
                return Err(gcs_error("delete", &resp));
            }
            Ok(())
        })
    }

    fn delete_prefixed(&self, prefix: &str) -> Result<()> {
        log::instrument_delete_prefixed("GCS", prefix, || {
            let mut page_token: Option<String> = None;
            loop {
                let mut url = format!("{}/storage/v1/b/{}/o?prefix={}", self.endpoint(), pct_encode(&self.cfg.bucket), pct_encode(prefix));
                if let Some(ref tok) = page_token {
                    url.push_str(&format!("&pageToken={}", pct_encode(tok)));
                }
                let headers = self.auth_headers(vec![])?;
                let resp = http_client::send("GET", &url, &headers, vec![])?;
                if resp.status >= 300 {
                    return Err(gcs_error("list", &resp));
                }
                let json: Json = serde_json::from_slice(&resp.body).unwrap_or_default();
                if let Some(items) = json.get("items").and_then(Json::as_array) {
                    for item in items {
                        if let Some(name) = item.get("name").and_then(Json::as_str) {
                            self.delete(name)?;
                        }
                    }
                }
                page_token = json.get("nextPageToken").and_then(Json::as_str).map(str::to_string);
                if page_token.is_none() {
                    break;
                }
            }
            Ok(())
        })
    }

    fn exists(&self, key: &str) -> Result<bool> {
        log::instrument_exist("GCS", key, || {
            let url = format!("{}/storage/v1/b/{}/o/{}", self.endpoint(), pct_encode(&self.cfg.bucket), pct_encode(key));
            let headers = self.auth_headers(vec![])?;
            let resp = http_client::send("GET", &url, &headers, vec![])?;
            match resp.status {
                200..=299 => Ok(true),
                404 => Ok(false),
                _ => Err(gcs_error("exists", &resp)),
            }
        })
    }

    fn url(&self, key: &str, opts: &UrlOptions) -> Result<String> {
        log::instrument_url("GCS", key, || {
            if self.cfg.public {
                return Ok(format!("{}/{}/{}", self.endpoint(), self.cfg.bucket, encode_gcs_path(key)));
            }
            let disp = content_disposition_with(opts.disposition, &opts.filename);
            let mut query = vec![("response-content-disposition", disp.as_str())];
            if let Some(ct) = opts.content_type.as_deref() {
                query.push(("response-content-type", ct));
            }
            self.signed_url_v2("GET", key, opts.expires_in, "", "", &BTreeMap::new(), &query)
        })
    }

    fn url_for_direct_upload(&self, key: &str, opts: &DirectUploadOptions) -> Result<String> {
        log::instrument_url("GCS", key, || {
            let mut ext = BTreeMap::new();
            ext.insert("x-goog-content-length-range".into(), format!("{},{}", opts.content_length, opts.content_length));
            for (k, v) in &opts.custom_metadata {
                ext.insert(format!("x-goog-meta-{}", k.to_ascii_lowercase()), v.clone());
            }
            self.signed_url_v2("PUT", key, opts.expires_in, &opts.checksum, "", &ext, &[])
        })
    }

    fn headers_for_direct_upload(&self, _key: &str, opts: &DirectUploadOptions) -> BTreeMap<String, String> {
        let mut headers = BTreeMap::new();
        headers.insert("Content-MD5".into(), opts.checksum.clone());
        headers.insert("x-goog-content-length-range".into(), format!("{},{}", opts.content_length, opts.content_length));
        if let Some(fname) = &opts.filename {
            let disp = opts.disposition.unwrap_or(nails::Disposition::Inline);
            headers.insert("Content-Disposition".into(), content_disposition_with(disp, fname));
        }
        for (k, v) in &opts.custom_metadata {
            headers.insert(format!("x-goog-meta-{k}"), v.clone());
        }
        if let Some(cc) = &self.cfg.cache_control
            && !cc.is_empty()
        {
            headers.insert("Cache-Control".into(), cc.clone());
        }
        headers
    }
}

fn sign_rsa_sha256(pem: &str, data: &[u8]) -> Result<Vec<u8>> {
    let der = decode_pem_block(pem).ok_or_else(|| Error::Storage(StorageError::Configuration("invalid PEM private_key in GCS credentials".into())))?;
    let key_pair = RsaKeyPair::from_pkcs8(&der)
        .or_else(|_| RsaKeyPair::from_der(&der))
        .map_err(|e| Error::Storage(StorageError::Configuration(format!("parsing RSA private_key: {e}"))))?;
    let rng = SystemRandom::new();
    let mut sig = vec![0u8; key_pair.public_modulus_len()];
    key_pair.sign(&RSA_PKCS1_SHA256, &rng, data, &mut sig).map_err(|e| Error::Storage(StorageError::Error(format!("RSA-SHA256 signing failed: {e}"))))?;
    Ok(sig)
}

fn decode_pem_block(pem: &str) -> Option<Vec<u8>> {
    let b64: String = pem.lines().filter(|l| !l.trim().starts_with("-----")).map(str::trim).collect();
    STANDARD.decode(b64).ok()
}

fn gcs_error(op: &str, resp: &http_client::HttpResponse) -> Error {
    Error::Storage(StorageError::Error(format!("GCS {op} failed (HTTP {}): {}", resp.status, String::from_utf8_lossy(&resp.body).trim())))
}

const RFC3986_UNRESERVED: &percent_encoding::AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.').remove(b'~');

fn pct_encode(s: &str) -> String {
    utf8_percent_encode(s, RFC3986_UNRESERVED).to_string()
}

fn encode_gcs_path(key: &str) -> String {
    key.split('/').map(pct_encode).collect::<Vec<_>>().join("/")
}

fn now_unix() -> i64 {
    jiff::tz::Offset::UTC.to_timestamp(nails::now()).expect("UTC datetime").as_second()
}
