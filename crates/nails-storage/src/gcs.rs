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

#[derive(Clone, Deserialize)]
struct ServiceAccountKey {
    client_email: String,
    private_key: String,
    #[serde(default)]
    token_uri: Option<String>,
}

impl std::fmt::Debug for ServiceAccountKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServiceAccountKey")
            .field("client_email", &self.client_email)
            .field("private_key", &"[REDACTED]")
            .field("token_uri", &self.token_uri)
            .finish()
    }
}

#[derive(Clone)]
struct CachedToken {
    access_token: String,
    expires_at_unix: i64,
}

impl std::fmt::Debug for CachedToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CachedToken").field("access_token", &"[REDACTED]").field("expires_at_unix", &self.expires_at_unix).finish()
    }
}

/// Configuration for [`GcsService`].
#[derive(Clone)]
pub struct GcsConfig {
    pub bucket: String,
    pub project: Option<String>,
    pub credentials: Option<String>,
    pub access_token: Option<String>,
    pub endpoint: Option<String>,
    pub public: bool,
    pub cache_control: Option<String>,
    pub gsa_email: Option<String>,
}

impl std::fmt::Debug for GcsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GcsConfig")
            .field("bucket", &self.bucket)
            .field("project", &self.project)
            .field("credentials", &self.credentials.as_ref().map(|_| "[REDACTED]"))
            .field("access_token", &self.access_token.as_ref().map(|_| "[REDACTED]"))
            .field("endpoint", &self.endpoint)
            .field("public", &self.public)
            .field("cache_control", &self.cache_control)
            .field("gsa_email", &self.gsa_email)
            .finish()
    }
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
            gsa_email: str_opt("gsa_email"),
        })
    }
}

/// Parameters for [`GcsService::signed_url_v2`].
#[derive(Clone, Copy, Debug)]
pub struct SignedUrlV2Params<'a> {
    pub method: &'a str,
    pub key: &'a str,
    pub expires_in: Duration,
    pub content_md5: &'a str,
    pub content_type: &'a str,
    pub ext_headers: &'a BTreeMap<String, String>,
    pub extra_query: &'a [(&'a str, &'a str)],
}

/// `ActiveStorage::Service::GCSService`
#[derive(Debug)]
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
    pub fn signed_url_v2(&self, params: SignedUrlV2Params<'_>) -> Result<String> {
        let no_ctl = |s: &str| !s.bytes().any(|b| b < 0x20 || b == 0x7F);
        if !no_ctl(params.method) || !no_ctl(params.content_md5) || !no_ctl(params.content_type) {
            return Err(Error::Storage(StorageError::Error("Invalid control character in GCS signed URL inputs".into())));
        }
        let expires = now_unix().saturating_add(i64::try_from(params.expires_in.as_secs()).unwrap_or(300));
        let encoded_key = encode_gcs_path(params.key);
        let canonical_resource = format!("/{}/{encoded_key}", self.cfg.bucket);
        let mut canonical_ext = String::new();
        for (k, v) in params.ext_headers {
            if !crate::media::is_valid_header_token(k) || !crate::media::is_safe_header_value(v) {
                return Err(Error::Storage(StorageError::Error("Invalid extension header in GCS signed URL".into())));
            }
            canonical_ext.push_str(&format!("{}:{}\n", k.to_ascii_lowercase(), v.trim()));
        }
        let string_to_sign = format!("{}\n{}\n{}\n{expires}\n{canonical_ext}{canonical_resource}", params.method, params.content_md5, params.content_type);
        let (issuer, sig_bytes) = self.sign_string(&string_to_sign)?;
        let sig_b64 = STANDARD.encode(sig_bytes);
        let mut query = vec![format!("GoogleAccessId={}", pct_encode(&issuer)), format!("Expires={expires}"), format!("Signature={}", pct_encode(&sig_b64))];
        for (k, v) in params.extra_query {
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
            let mut rand_bytes = [0u8; 16];
            rand::fill(&mut rand_bytes);
            let boundary = format!("nails_gcs_{}", hex::encode(rand_bytes));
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
            let media_ct = opts.metadata.content_type.as_deref().filter(|ct| crate::media::is_valid_media_type(ct)).unwrap_or("application/octet-stream");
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
            let chunk_size = u64::try_from(DEFAULT_CHUNK_SIZE).unwrap_or(u64::MAX);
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
            let empty = BTreeMap::new();
            self.signed_url_v2(SignedUrlV2Params {
                method: "GET",
                key,
                expires_in: opts.expires_in,
                content_md5: "",
                content_type: "",
                ext_headers: &empty,
                extra_query: &query,
            })
        })
    }

    fn url_for_direct_upload(&self, key: &str, opts: &DirectUploadOptions) -> Result<String> {
        log::instrument_url("GCS", key, || {
            let mut ext = BTreeMap::new();
            ext.insert("x-goog-content-length-range".into(), format!("{},{}", opts.content_length, opts.content_length));
            for (k, v) in &opts.custom_metadata {
                ext.insert(format!("x-goog-meta-{}", k.to_ascii_lowercase()), v.clone());
            }
            self.signed_url_v2(SignedUrlV2Params {
                method: "PUT",
                key,
                expires_in: opts.expires_in,
                content_md5: &opts.checksum,
                content_type: "",
                ext_headers: &ext,
                extra_query: &[],
            })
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
    let raw = String::from_utf8_lossy(&resp.body);
    let snippet: String = raw.trim().chars().filter(|c| !c.is_control()).take(256).collect();
    Error::Storage(StorageError::Error(format!("GCS {op} failed (HTTP {}): {snippet}", resp.status)))
}

const RFC3986_UNRESERVED: &percent_encoding::AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.').remove(b'~');

fn pct_encode(s: &str) -> String {
    utf8_percent_encode(s, RFC3986_UNRESERVED).to_string()
}

fn encode_gcs_path(key: &str) -> String {
    key.split('/').map(pct_encode).collect::<Vec<_>>().join("/")
}

fn now_unix() -> i64 {
    jiff::tz::Offset::UTC.to_timestamp(nails::now()).unwrap_or_else(|_| jiff::Timestamp::now()).as_second()
}

#[cfg(test)]
mod tests {
    use aws_lc_rs::signature::{KeyPair, RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey};
    use percent_encoding::percent_decode_str;

    use super::*;

    // Throwaway RSA-2048 PKCS#8 key generated solely for unit-testing GCS V2 URL signing.
    const TEST_PKCS8_B64: &str = concat!(
        "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQCoqeWkvkZbSw093WB/CNqfUtOrWsjtxAmpMcnLU3WrtxFvxENKPEuERXcQRzAyHTnHfli0HkOPtB/",
        "em47cbLbODYjKpLMmIkmbnLmfCpZKvPjbVjz5Rezk17l+9niB/fuyUJs1gYK3kkvF56aXsRSbRLd84KyUer6IK1qazmh8wQ7/XE7bPwGStITZqyIH3eph8p56TH/Fts",
        "VUlG6qeIB1H4T/ZhiIzV+1hBLNaw1FrpjBxKptUfdNUxwP+9YzZ/566QKCXHhoOiv3KcU19lsDjE96v4YOlcxU1yqituVjxIZHQ8DvUoo6KuFUfqsANf6zu1OzADmBf",
        "pAmb6ulHv5VAgMBAAECggEACdDzjNpHIX6Ve3WELXiQMsghCh7LRW1Mq6R6bGND3LXXpbPcP7iRI5ZgZtnhz/Tb/USY+IivYXB4D15p2uHX5NesT7D0vUIvGwes1PkK",
        "hLiJWkijXVWowyvb/6vsGRK1YKwo0F0khLcWwmKoUzlK6/t8m1+/I5geOTIewJZFRgdlBW42byWC1JH2UBgtQiFaAFq9P3301YkGtKEihSx5ew2YsKlipX/zFYVQq/ic",
        "x7RqcaYVNXejMvEgfiGmXJrWBHGVnkuK2SlEgpUIU+7rjDuf2MtwIcX6hwjMmYI8Jb1mZ61lZcCC2cdedIVXSMdUSQDYGz1HxMvlCHXPiDc12QKBgQDt72chAPT6cS5k",
        "Gq1HxG4fVBQKSbMqU+DV0jvDTPJ/T1cndUFLCqyZEwE4wTjJbfLLdtKib2ygHeb+mR/qyYmUUuTUw5KfZUBJ3hIVv5zzxtA5ddd1KX4cOQG9HeMYITxdj3jLNm2PoXzk",
        "BeUhSEosPFowfx31xdWrYiRYciTyLQKBgQC1eBtx2fUPQ26LUtm4WU8y/MWnp6rHbR0DSAhaq5jrySxWEoUYM4nB9JW7cKJd3NrZp5kpVCJn13Xzu+EJpjofGd1Y9bIp",
        "o4L1Jwh9T8Ymgnlmcn0wAY8z3/GTBDWQSTk8oTAVPYo/OHhHx8ruox/IcZCurrLDHY4otyZcaLzdyQKBgQDtJbf8RR/mnfhG/e/HoBjCUOLIfjx8660kcK3wMjlgeou7",
        "YDr7uF/fEfodvzgCS/u6n2vBSp1R2XvqNmSBdu4RT62UAnmZNSmmdhhAZQLiVj4jhziAJiLzrj31aFx4KGgqOF2E7XK1vZblDpsZWRvUizK5M3mBBPW6I89l+B6q4QKB",
        "gDfeh4yQzwro9tK8Kj3AeUq4Wd4ZF9IYPNNyzOelZwpIwHarcwCVdXcaZzLzJXoCcfqKx/PabFFOG4lzsX/4BnLm0qf91OFO7xWs88co1Ver2dZ5ryMlh8Iv0z8xD5Ch",
        "ipapBZW0gaifKSDoWQkJfdKHbETrkivSIJ9Wa+ANewBJAoGAP0YH7ua9vyPrsxex12F46Bm5wu6PMyDyR7JmAln7nJOUhF9hQrKeoHACoLa4Hv+lbQLKf2uDr0DK2ny4",
        "ctqsocLGEOI/PnK2OOw9YimUan2qZOU/eTEmrnK9VMr++WbFzPqk8O20mXeX7PQkinjKyqdI4D0jCUNUtdyd0QPJbwA="
    );

    #[test]
    fn signed_url_v2_produces_cryptographically_valid_rsa_sha256_signature() {
        let pem = format!("-----BEGIN {h}-----\n{TEST_PKCS8_B64}\n-----END {h}-----\n", h = "PRIVATE KEY");
        let creds = serde_json::json!({
            "client_email": "storage@example.iam.gserviceaccount.com",
            "private_key": pem,
        });
        let svc = GcsService::new(
            "gcs",
            GcsConfig {
                bucket: "my-bucket".into(),
                project: None,
                credentials: Some(creds.to_string()),
                access_token: None,
                endpoint: Some("https://storage.googleapis.com".into()),
                public: false,
                cache_control: None,
                gsa_email: None,
            },
        )
        .unwrap();

        let mut ext = BTreeMap::new();
        ext.insert("x-goog-meta-author".into(), "matt".into());
        let url = svc
            .signed_url_v2(SignedUrlV2Params {
                method: "PUT",
                key: "dir/file.txt",
                expires_in: Duration::from_secs(300),
                content_md5: "1B2M2Y8AsgTpgAmY7PhCfg==",
                content_type: "text/plain",
                ext_headers: &ext,
                extra_query: &[],
            })
            .unwrap();

        let query = url.split_once('?').unwrap().1;
        let params: BTreeMap<String, String> = query
            .split('&')
            .filter_map(|pair| pair.split_once('='))
            .map(|(k, v)| (percent_decode_str(k).decode_utf8_lossy().into_owned(), percent_decode_str(v).decode_utf8_lossy().into_owned()))
            .collect();
        assert_eq!(params.get("GoogleAccessId").map(String::as_str), Some("storage@example.iam.gserviceaccount.com"));
        let expires = params.get("Expires").unwrap();
        let sig_bytes = STANDARD.decode(params.get("Signature").unwrap()).unwrap();

        let expected_sts = format!("PUT\n1B2M2Y8AsgTpgAmY7PhCfg==\ntext/plain\n{expires}\nx-goog-meta-author:matt\n/my-bucket/dir/file.txt");
        let der = STANDARD.decode(TEST_PKCS8_B64).unwrap();
        let kp = RsaKeyPair::from_pkcs8(&der).unwrap();
        let pub_key = UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, kp.public_key().as_ref());
        pub_key.verify(expected_sts.as_bytes(), &sig_bytes).expect("GCS V2 RSA-SHA256 signature must verify");
    }

    #[test]
    fn gcs_config_debug_redacts_secrets_and_signed_url_rejects_crlf_injection() {
        let pem = format!("-----BEGIN {h}-----\n{TEST_PKCS8_B64}\n-----END {h}-----\n", h = "PRIVATE KEY");
        let creds = serde_json::json!({
            "client_email": "storage@example.iam.gserviceaccount.com",
            "private_key": pem,
        });
        let cfg = GcsConfig {
            bucket: "my-bucket".into(),
            project: None,
            credentials: Some(creds.to_string()),
            access_token: Some("SUPER_SECRET_ACCESS_TOKEN".into()),
            endpoint: Some("https://storage.googleapis.com".into()),
            public: false,
            cache_control: None,
            gsa_email: None,
        };
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("SUPER_SECRET_ACCESS_TOKEN"));
        assert!(!dbg.contains(TEST_PKCS8_B64));
        assert!(dbg.contains("[REDACTED]"));

        let svc = GcsService::new("gcs_sec", cfg).unwrap();
        let empty = BTreeMap::new();
        let make = |md5, ct, ext| SignedUrlV2Params {
            method: "PUT",
            key: "dir/file.txt",
            expires_in: Duration::from_secs(60),
            content_md5: md5,
            content_type: ct,
            ext_headers: ext,
            extra_query: &[],
        };
        assert!(svc.signed_url_v2(make("md5\nfake", "text/plain", &empty)).is_err());
        assert!(svc.signed_url_v2(make("", "text/plain\nx-goog-acl:public-read", &empty)).is_err());

        let mut bad_ext = BTreeMap::new();
        bad_ext.insert("x-goog-meta-author".into(), "ok\nx-goog-acl:public-read".into());
        assert!(svc.signed_url_v2(make("", "text/plain", &bad_ext)).is_err());

        let mut bad_key = BTreeMap::new();
        bad_key.insert("x-goog-meta-bad key".into(), "ok".into());
        assert!(svc.signed_url_v2(make("", "text/plain", &bad_key)).is_err());
    }
}
