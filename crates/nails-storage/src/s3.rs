//! `ActiveStorage::Service::S3Service`: Amazon S3 (and S3-compatible stores
//! like `MinIO`, Cloudflare R2, and `LocalStack`) implemented directly with AWS
//! Signature Version 4 and `hyper` + `rustls`.

use std::collections::BTreeMap;
use std::ops::Range;
use std::time::Duration;

use hmac::{Hmac, KeyInit, Mac};
use nails::error::{Error, Result};
use nails::storage::StorageError;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde_json::Value as Json;
use sha2::{Digest, Sha256};
use url::Url;

use crate::http as http_client;
use crate::media::{self as checksum, DEFAULT_CHUNK_SIZE, DigestType};
use crate::service::{DirectUploadOptions, Service, ServiceMetadata, UploadOptions, UrlOptions, content_disposition_with};
use crate::verifier as log;

type HmacSha256 = Hmac<Sha256>;

const MAXIMUM_UPLOAD_PARTS_COUNT: usize = 10_000;
const MINIMUM_UPLOAD_PART_SIZE: usize = 5 * 1024 * 1024;
const DEFAULT_MULTIPART_THRESHOLD: usize = 100 * 1024 * 1024;

/// AWS `SigV4` URI encoding set (RFC 3986 unreserved characters).
const AWS_ENCODE: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.').remove(b'~');

/// Configuration for [`S3Service`].
#[derive(Clone)]
pub struct S3Config {
    pub bucket: String,
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
    pub endpoint: Option<String>,
    pub force_path_style: bool,
    pub public: bool,
    pub default_digest_type: DigestType,
    pub multipart_upload_threshold: usize,
    pub upload_options: BTreeMap<String, String>,
}

impl std::fmt::Debug for S3Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Config")
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"[REDACTED]")
            .field("session_token", &self.session_token.as_ref().map(|_| "[REDACTED]"))
            .field("endpoint", &self.endpoint)
            .field("force_path_style", &self.force_path_style)
            .field("public", &self.public)
            .field("default_digest_type", &self.default_digest_type)
            .field("multipart_upload_threshold", &self.multipart_upload_threshold)
            .field("upload_options", &self.upload_options)
            .finish()
    }
}

impl S3Config {
    pub fn from_options(options: &BTreeMap<String, Json>) -> Result<Self> {
        let str_opt = |k: &str| options.get(k).and_then(Json::as_str).map(str::to_string);
        let bucket = str_opt("bucket").ok_or_else(|| Error::Storage(StorageError::Configuration("S3 service requires `bucket`".into())))?;
        let region = str_opt("region").or_else(|| std::env::var("AWS_REGION").ok()).unwrap_or_else(|| "us-east-1".into());
        let access_key_id = str_opt("access_key_id").or_else(|| std::env::var("AWS_ACCESS_KEY_ID").ok()).unwrap_or_default();
        let secret_access_key = str_opt("secret_access_key").or_else(|| std::env::var("AWS_SECRET_ACCESS_KEY").ok()).unwrap_or_default();
        let session_token = str_opt("session_token").or_else(|| std::env::var("AWS_SESSION_TOKEN").ok());
        let endpoint = str_opt("endpoint");
        let force_path_style = options.get("force_path_style").and_then(Json::as_bool).unwrap_or(endpoint.is_some());
        let public = options.get("public").and_then(Json::as_bool).unwrap_or(false);
        let default_digest_type = match str_opt("default_digest_type").as_deref() {
            Some(s) => DigestType::parse(s)?,
            None => DigestType::Md5,
        };
        let mut multipart_upload_threshold = DEFAULT_MULTIPART_THRESHOLD;
        let mut upload_options = BTreeMap::new();
        if let Some(upload) = options.get("upload").and_then(Json::as_object) {
            for (k, v) in upload {
                if k == "multipart_threshold" {
                    if let Some(n) = v.as_u64() {
                        multipart_upload_threshold = usize::try_from(n).unwrap_or(usize::MAX);
                    }
                } else if let Some(s) = v.as_str() {
                    upload_options.insert(k.clone(), s.to_string());
                }
            }
        }
        if public && crate::config::config().s3_public_uploads_via_acl && !upload_options.contains_key("acl") {
            upload_options.insert("acl".into(), "public-read".into());
        }
        Ok(Self {
            bucket,
            region,
            access_key_id,
            secret_access_key,
            session_token,
            endpoint,
            force_path_style,
            public,
            default_digest_type,
            multipart_upload_threshold,
            upload_options,
        })
    }
}

#[derive(Clone, Copy)]
struct SigV4Timestamp<'a> {
    amz_date: &'a str,
    date_stamp: &'a str,
}

/// `ActiveStorage::Service::S3Service`
#[derive(Debug)]
pub struct S3Service {
    name: String,
    cfg: S3Config,
    base_url: String,
    base_path: String,
    host: String,
}

impl S3Service {
    pub fn new(name: impl Into<String>, cfg: S3Config) -> Result<Self> {
        if cfg.bucket.is_empty() {
            return Err(Error::Storage(StorageError::Configuration("S3 service requires non-empty `bucket`".into())));
        }
        let (base_url, host) = compute_base_endpoint(&cfg)?;
        let parsed_base = Url::parse(&base_url).map_err(|e| Error::Storage(StorageError::Configuration(format!("Invalid S3 base URL '{base_url}': {e}"))))?;
        let base_path = parsed_base.path().trim_end_matches('/').to_string();
        Ok(Self { name: name.into(), cfg, base_url, base_path, host })
    }

    pub fn config(&self) -> &S3Config {
        &self.cfg
    }

    fn object_url(&self, key: &str, query: &[(&str, &str)]) -> (String, String, String) {
        let encoded_key = encode_s3_key(key);
        let canonical_uri = if encoded_key.is_empty() {
            if self.base_path.is_empty() { "/".into() } else { format!("{}/", self.base_path) }
        } else if self.base_path.is_empty() {
            format!("/{encoded_key}")
        } else {
            format!("{}/{encoded_key}", self.base_path)
        };
        let mut full = if encoded_key.is_empty() { format!("{}/", self.base_url) } else { format!("{}/{encoded_key}", self.base_url) };
        if !query.is_empty() {
            let qs: Vec<String> = query.iter().map(|(k, v)| format!("{}={}", aws_encode(k), aws_encode(v))).collect();
            full.push('?');
            full.push_str(&qs.join("&"));
        }
        (full, self.host.clone(), canonical_uri)
    }

    fn build_signed_headers(
        &self,
        method: &str,
        key: &str,
        query: &[(&str, &str)],
        extra_headers: &[(String, String)],
        body: &[u8],
        ts: SigV4Timestamp<'_>,
    ) -> (String, Vec<(String, String)>) {
        let (url, host, canonical_uri) = self.object_url(key, query);
        let payload_hash = hex::encode(Sha256::digest(body));

        let mut headers = BTreeMap::<String, String>::new();
        headers.insert("host".into(), host);
        headers.insert("x-amz-content-sha256".into(), payload_hash.clone());
        headers.insert("x-amz-date".into(), ts.amz_date.to_string());
        if let Some(tok) = &self.cfg.session_token {
            headers.insert("x-amz-security-token".into(), tok.clone());
        }
        for (k, v) in extra_headers {
            headers.insert(k.to_ascii_lowercase(), v.clone());
        }

        let canonical_query = canonical_query_string(query);
        let signed_headers: Vec<String> = headers.keys().cloned().collect();
        let canonical_headers: String = headers.iter().map(|(k, v)| format!("{k}:{}\n", v.trim())).collect();
        let signed_headers_str = signed_headers.join(";");
        let canonical_request = format!("{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers_str}\n{payload_hash}");
        let credential_scope = format!("{}/{}/s3/aws4_request", ts.date_stamp, self.cfg.region);
        let string_to_sign = format!("AWS4-HMAC-SHA256\n{}\n{credential_scope}\n{}", ts.amz_date, hex::encode(Sha256::digest(canonical_request.as_bytes())));
        let signature = sigv4_sign(&self.cfg.secret_access_key, ts.date_stamp, &self.cfg.region, "s3", &string_to_sign);
        let authorization =
            format!("AWS4-HMAC-SHA256 Credential={}/{credential_scope}, SignedHeaders={signed_headers_str}, Signature={signature}", self.cfg.access_key_id);
        headers.insert("authorization".into(), authorization);

        (url, headers.into_iter().collect())
    }

    fn signed_request(
        &self,
        method: &str,
        key: &str,
        query: &[(&str, &str)],
        extra_headers: &[(String, String)],
        body: Vec<u8>,
    ) -> Result<http_client::HttpResponse> {
        let (amz_date, date_stamp) = current_amz_timestamps();
        let ts = SigV4Timestamp { amz_date: &amz_date, date_stamp: &date_stamp };
        let (url, wire_headers) = self.build_signed_headers(method, key, query, extra_headers, &body, ts);
        http_client::send(method, &url, &wire_headers, body)
    }

    /// Generates an AWS `SigV4` presigned URL (GET or PUT).
    pub fn presigned_url(
        &self,
        method: &str,
        key: &str,
        expires_in: Duration,
        extra_query: &[(&str, &str)],
        signed_extra_headers: &[(String, String)],
    ) -> String {
        let (amz_date, date_stamp) = current_amz_timestamps();
        let ts = SigV4Timestamp { amz_date: &amz_date, date_stamp: &date_stamp };
        self.presigned_url_at(method, key, expires_in, extra_query, signed_extra_headers, ts)
    }

    fn presigned_url_at(
        &self,
        method: &str,
        key: &str,
        expires_in: Duration,
        extra_query: &[(&str, &str)],
        signed_extra_headers: &[(String, String)],
        ts: SigV4Timestamp<'_>,
    ) -> String {
        let encoded_key = encode_s3_key(key);
        let canonical_uri = if self.base_path.is_empty() { format!("/{encoded_key}") } else { format!("{}/{encoded_key}", self.base_path) };

        let credential_scope = format!("{}/{}/s3/aws4_request", ts.date_stamp, self.cfg.region);
        let credential = format!("{}/{credential_scope}", self.cfg.access_key_id);
        let expires_str = expires_in.as_secs().clamp(1, 604_800).to_string();

        let mut canonical_headers_map = BTreeMap::<String, String>::new();
        canonical_headers_map.insert("host".into(), self.host.clone());
        for (k, v) in signed_extra_headers {
            canonical_headers_map.insert(k.to_ascii_lowercase(), v.clone());
        }
        let signed_headers_str = canonical_headers_map.keys().cloned().collect::<Vec<_>>().join(";");
        let canonical_headers: String = canonical_headers_map.iter().map(|(k, v)| format!("{k}:{}\n", v.trim())).collect();

        let mut params: Vec<(String, String)> = vec![
            ("X-Amz-Algorithm".into(), "AWS4-HMAC-SHA256".into()),
            ("X-Amz-Credential".into(), credential),
            ("X-Amz-Date".into(), ts.amz_date.to_string()),
            ("X-Amz-Expires".into(), expires_str),
            ("X-Amz-SignedHeaders".into(), signed_headers_str.clone()),
        ];
        if let Some(tok) = &self.cfg.session_token {
            params.push(("X-Amz-Security-Token".into(), tok.clone()));
        }
        for (k, v) in extra_query {
            params.push(((*k).to_string(), (*v).to_string()));
        }
        let query_refs: Vec<(&str, &str)> = params.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        let canonical_query = canonical_query_string(&query_refs);
        let canonical_request = format!("{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers_str}\nUNSIGNED-PAYLOAD");
        let string_to_sign = format!("AWS4-HMAC-SHA256\n{}\n{credential_scope}\n{}", ts.amz_date, hex::encode(Sha256::digest(canonical_request.as_bytes())));
        let signature = sigv4_sign(&self.cfg.secret_access_key, ts.date_stamp, &self.cfg.region, "s3", &string_to_sign);
        format!("{}/{encoded_key}?{canonical_query}&X-Amz-Signature={signature}", self.base_url)
    }

    fn upload_policy_headers(&self) -> Vec<(String, String)> {
        self.cfg
            .upload_options
            .iter()
            .map(|(k, v)| {
                let header_name = match k.as_str() {
                    "acl" => "x-amz-acl".into(),
                    "cache_control" => "cache-control".into(),
                    "server_side_encryption" => "x-amz-server-side-encryption".into(),
                    "storage_class" => "x-amz-storage-class".into(),
                    other => other.replace('_', "-"),
                };
                (header_name, v.clone())
            })
            .collect()
    }

    fn upload_headers(&self, metadata: &ServiceMetadata, checksum: Option<&str>) -> Vec<(String, String)> {
        let mut headers = Vec::new();
        if let Some(ct) = &metadata.content_type {
            headers.push(("content-type".into(), ct.clone()));
        }
        if let (Some(disp), Some(fname)) = (metadata.disposition, &metadata.filename) {
            headers.push(("content-disposition".into(), content_disposition_with(disp, fname)));
        }
        if let Some(chk) = checksum {
            for (k, v) in s3_checksum_headers(chk) {
                headers.push((k.to_ascii_lowercase(), v));
            }
        }
        for (k, v) in &metadata.custom_metadata {
            headers.push((format!("x-amz-meta-{}", k.to_ascii_lowercase()), v.clone()));
        }
        headers.extend(self.upload_policy_headers());
        headers
    }

    fn upload_multipart(&self, key: &str, bytes: &[u8], metadata: &ServiceMetadata) -> Result<()> {
        let headers = self.upload_headers(metadata, None);
        let init = self.signed_request("POST", key, &[("uploads", "")], &headers, vec![])?;
        if init.status >= 300 {
            return Err(s3_error("CreateMultipartUpload", &init));
        }
        let xml = String::from_utf8_lossy(&init.body);
        let upload_id = extract_xml_tag(&xml, "UploadId")
            .ok_or_else(|| Error::Storage(StorageError::Error(format!("S3 CreateMultipartUpload missing UploadId: {xml}"))))?;

        let part_size = (bytes.len().div_ceil(MAXIMUM_UPLOAD_PARTS_COUNT)).max(MINIMUM_UPLOAD_PART_SIZE);
        let mut etags = Vec::new();
        for (idx, chunk) in bytes.chunks(part_size).enumerate() {
            let part_num = (idx + 1).to_string();
            let resp = self.signed_request("PUT", key, &[("partNumber", &part_num), ("uploadId", &upload_id)], &[], chunk.to_vec())?;
            if resp.status >= 300 {
                let _ = self.signed_request("DELETE", key, &[("uploadId", &upload_id)], &[], vec![]);
                return Err(s3_error("UploadPart", &resp));
            }
            let etag = resp.header("etag").unwrap_or("").to_string();
            etags.push((idx + 1, etag));
        }

        let mut complete_xml = String::from("<CompleteMultipartUpload>");
        for (num, etag) in etags {
            complete_xml.push_str(&format!("<Part><PartNumber>{num}</PartNumber><ETag>{}</ETag></Part>", xml_escape(&etag)));
        }
        complete_xml.push_str("</CompleteMultipartUpload>");
        let complete =
            self.signed_request("POST", key, &[("uploadId", &upload_id)], &[("content-type".into(), "application/xml".into())], complete_xml.into_bytes())?;
        if complete.status >= 300 {
            return Err(s3_error("CompleteMultipartUpload", &complete));
        }
        Ok(())
    }
}

impl Service for S3Service {
    fn name(&self) -> &str {
        &self.name
    }

    fn service_type(&self) -> &'static str {
        "S3"
    }

    fn is_public(&self) -> bool {
        self.cfg.public
    }

    fn upload(&self, key: &str, bytes: &[u8], opts: &UploadOptions) -> Result<()> {
        log::instrument_upload("S3", key, opts.checksum.as_deref(), || {
            if bytes.len() >= self.cfg.multipart_upload_threshold {
                return self.upload_multipart(key, bytes, &opts.metadata);
            }
            let headers = self.upload_headers(&opts.metadata, opts.checksum.as_deref());
            let resp = self.signed_request("PUT", key, &[], &headers, bytes.to_vec())?;
            if resp.status >= 300 {
                let body = String::from_utf8_lossy(&resp.body);
                if body.contains("BadDigest") || body.contains("InvalidDigest") || body.contains("XAmzContentSHA256Mismatch") {
                    return Err(Error::Storage(StorageError::Integrity(format!("S3 checksum mismatch uploading key '{key}'"))));
                }
                return Err(s3_error("PutObject", &resp));
            }
            Ok(())
        })
    }

    fn download(&self, key: &str) -> Result<Vec<u8>> {
        log::instrument_download("S3", key, || {
            let resp = self.signed_request("GET", key, &[], &[], vec![])?;
            if resp.status == 404 {
                return Err(Error::Storage(StorageError::FileNotFound(format!("S3 key not found: {key}"))));
            }
            if resp.status >= 300 {
                return Err(s3_error("GetObject", &resp));
            }
            Ok(resp.body)
        })
    }

    fn download_stream(&self, key: &str, on_chunk: &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<()> {
        log::instrument_download("S3", key, || {
            let head = self.signed_request("HEAD", key, &[], &[], vec![])?;
            if head.status == 404 {
                return Err(Error::Storage(StorageError::FileNotFound(format!("S3 key not found: {key}"))));
            }
            if head.status >= 300 {
                return Err(s3_error("HeadObject", &head));
            }
            let total: u64 = head.header("content-length").and_then(|v| v.parse().ok()).unwrap_or(0);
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
        let end_inclusive = range.end.saturating_sub(1);
        let range_header = format!("bytes={}-{end_inclusive}", range.start);
        let resp = self.signed_request("GET", key, &[], &[("range".into(), range_header)], vec![])?;
        if resp.status == 404 {
            return Err(Error::Storage(StorageError::FileNotFound(format!("S3 key not found: {key}"))));
        }
        if resp.status >= 300 {
            return Err(s3_error("GetObject(Range)", &resp));
        }
        Ok(resp.body)
    }

    fn compose(&self, source_keys: &[String], destination_key: &str, metadata: &ServiceMetadata) -> Result<()> {
        let mut combined = Vec::new();
        for key in source_keys {
            self.download_stream(key, &mut |chunk| {
                combined.extend_from_slice(chunk);
                Ok(())
            })?;
        }
        if combined.len() >= MINIMUM_UPLOAD_PART_SIZE {
            self.upload_multipart(destination_key, &combined, metadata)
        } else {
            self.upload(destination_key, &combined, &UploadOptions { checksum: None, metadata: metadata.clone() })
        }
    }

    fn delete(&self, key: &str) -> Result<()> {
        log::instrument_delete("S3", key, || {
            let resp = self.signed_request("DELETE", key, &[], &[], vec![])?;
            if resp.status >= 300 && resp.status != 404 {
                return Err(s3_error("DeleteObject", &resp));
            }
            Ok(())
        })
    }

    fn delete_prefixed(&self, prefix: &str) -> Result<()> {
        log::instrument_delete_prefixed("S3", prefix, || {
            let mut continuation: Option<String> = None;
            loop {
                let mut query = vec![("list-type", "2"), ("prefix", prefix)];
                if let Some(ref token) = continuation {
                    query.push(("continuation-token", token.as_str()));
                }
                let resp = self.signed_request("GET", "", &query, &[], vec![])?;
                if resp.status >= 300 {
                    return Err(s3_error("ListObjectsV2", &resp));
                }
                let xml = String::from_utf8_lossy(&resp.body);
                let keys = extract_all_xml_tags(&xml, "Key");
                if !keys.is_empty() {
                    let mut payload = String::from("<Delete><Quiet>true</Quiet>");
                    for k in &keys {
                        payload.push_str(&format!("<Object><Key>{}</Key></Object>", xml_escape(k)));
                    }
                    payload.push_str("</Delete>");
                    let md5 = checksum::md5_base64(payload.as_bytes());
                    let del = self.signed_request(
                        "POST",
                        "",
                        &[("delete", "")],
                        &[("content-type".into(), "application/xml".into()), ("content-md5".into(), md5)],
                        payload.into_bytes(),
                    )?;
                    if del.status >= 300 {
                        return Err(s3_error("DeleteObjects", &del));
                    }
                }
                let truncated = extract_xml_tag(&xml, "IsTruncated").is_some_and(|v| v == "true");
                if !truncated {
                    break;
                }
                continuation = extract_xml_tag(&xml, "NextContinuationToken");
                if continuation.is_none() {
                    break;
                }
            }
            Ok(())
        })
    }

    fn exists(&self, key: &str) -> Result<bool> {
        log::instrument_exist("S3", key, || {
            let resp = self.signed_request("HEAD", key, &[], &[], vec![])?;
            match resp.status {
                200..=299 => Ok(true),
                404 => Ok(false),
                _ => Err(s3_error("HeadObject", &resp)),
            }
        })
    }

    fn url(&self, key: &str, opts: &UrlOptions) -> Result<String> {
        log::instrument_url("S3", key, || {
            if self.cfg.public {
                return Ok(format!("{}/{}", self.base_url, encode_s3_key(key)));
            }
            let disp = content_disposition_with(opts.disposition, &opts.filename);
            let mut query = vec![("response-content-disposition", disp.as_str())];
            if let Some(ct) = opts.content_type.as_deref() {
                query.push(("response-content-type", ct));
            }
            Ok(self.presigned_url("GET", key, opts.expires_in, &query, &[]))
        })
    }

    fn url_for_direct_upload(&self, key: &str, opts: &DirectUploadOptions) -> Result<String> {
        log::instrument_url("S3", key, || {
            let mut signed_headers = vec![("content-length".into(), opts.content_length.to_string())];
            if let Some(ct) = &opts.content_type {
                if !checksum::is_valid_media_type(ct) {
                    return Err(Error::Storage(StorageError::Error("Invalid content_type for S3 direct upload".into())));
                }
                signed_headers.push(("content-type".into(), ct.clone()));
            }
            if !opts.checksum.is_empty() && !checksum::is_valid_checksum(&opts.checksum) {
                return Err(Error::Storage(StorageError::Error("Invalid checksum for S3 direct upload".into())));
            }
            for (k, v) in s3_checksum_headers(&opts.checksum) {
                signed_headers.push((k.to_ascii_lowercase(), v));
            }
            if let Some(fname) = &opts.filename {
                let disp = opts.disposition.unwrap_or(nails::Disposition::Inline);
                signed_headers.push(("content-disposition".into(), content_disposition_with(disp, fname)));
            }
            for (k, v) in &opts.custom_metadata {
                if !checksum::is_valid_header_token(k) || !checksum::is_safe_header_value(v) {
                    return Err(Error::Storage(StorageError::Error("Invalid custom metadata header for S3 direct upload".into())));
                }
                signed_headers.push((format!("x-amz-meta-{}", k.to_ascii_lowercase()), v.clone()));
            }
            signed_headers.extend(self.upload_policy_headers());
            Ok(self.presigned_url("PUT", key, opts.expires_in, &[], &signed_headers))
        })
    }

    fn headers_for_direct_upload(&self, _key: &str, opts: &DirectUploadOptions) -> BTreeMap<String, String> {
        let mut headers = BTreeMap::new();
        if let Some(ct) = &opts.content_type
            && checksum::is_valid_media_type(ct)
        {
            headers.insert("Content-Type".into(), ct.clone());
        }
        for (k, v) in s3_checksum_headers(&opts.checksum) {
            headers.insert(k, v);
        }
        if let Some(fname) = &opts.filename {
            let disp = opts.disposition.unwrap_or(nails::Disposition::Inline);
            headers.insert("Content-Disposition".into(), content_disposition_with(disp, fname));
        }
        for (k, v) in &opts.custom_metadata {
            if checksum::is_valid_header_token(k) && checksum::is_safe_header_value(v) {
                headers.insert(format!("x-amz-meta-{}", k.to_ascii_lowercase()), v.clone());
            }
        }
        for (k, v) in self.upload_policy_headers() {
            headers.insert(k, v);
        }
        headers
    }

    fn compute_checksum(&self, bytes: &[u8]) -> String {
        checksum::compute_checksum(bytes, self.cfg.default_digest_type)
    }
}

/// Maps Rails' `S3Service#s3_http_headers_for_direct_upload`.
pub fn s3_checksum_headers(digest_and_checksum: &str) -> Vec<(String, String)> {
    if digest_and_checksum.is_empty() || !checksum::is_valid_checksum(digest_and_checksum) {
        return vec![];
    }
    if let Some((algo, chk)) = digest_and_checksum.split_once(':') {
        vec![(format!("x-amz-checksum-{}", algo.to_ascii_lowercase()), chk.to_string())]
    } else {
        vec![("Content-MD5".into(), digest_and_checksum.to_string())]
    }
}

fn compute_base_endpoint(cfg: &S3Config) -> Result<(String, String)> {
    if let Some(ep) = &cfg.endpoint {
        let trimmed = ep.trim_end_matches('/');
        let parsed = Url::parse(trimmed).map_err(|e| Error::Storage(StorageError::Configuration(format!("Invalid S3 endpoint '{ep}': {e}"))))?;
        let host_name = parsed.host_str().ok_or_else(|| Error::Storage(StorageError::Configuration(format!("S3 endpoint '{ep}' is missing a host"))))?;
        let host = match parsed.port() {
            Some(p) => format!("{host_name}:{p}"),
            None => host_name.to_string(),
        };
        if cfg.force_path_style {
            return Ok((format!("{trimmed}/{}", cfg.bucket), host));
        }
        let scheme = parsed.scheme();
        let vhost = format!("{}.{host}", cfg.bucket);
        return Ok((format!("{scheme}://{vhost}"), vhost));
    }
    if cfg.force_path_style {
        let host = format!("s3.{}.amazonaws.com", cfg.region);
        Ok((format!("https://{host}/{}", cfg.bucket), host))
    } else {
        let host = format!("{}.s3.{}.amazonaws.com", cfg.bucket, cfg.region);
        Ok((format!("https://{host}"), host))
    }
}

fn s3_error(op: &str, resp: &http_client::HttpResponse) -> Error {
    let raw = String::from_utf8_lossy(&resp.body);
    let snippet: String = raw.trim().chars().filter(|c| !c.is_control()).take(256).collect();
    Error::Storage(StorageError::Error(format!("S3 {op} failed (HTTP {}): {snippet}", resp.status)))
}

fn aws_encode(s: &str) -> String {
    utf8_percent_encode(s, AWS_ENCODE).to_string()
}

fn encode_s3_key(key: &str) -> String {
    key.split('/').map(aws_encode).collect::<Vec<_>>().join("/")
}

fn canonical_query_string(params: &[(&str, &str)]) -> String {
    let mut pairs: Vec<(String, String)> = params.iter().map(|(k, v)| (aws_encode(k), aws_encode(v))).collect();
    pairs.sort();
    pairs.into_iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("&")
}

fn current_amz_timestamps() -> (String, String) {
    let now = nails::now();
    (now.strftime("%Y%m%dT%H%M%SZ").to_string(), now.strftime("%Y%m%d").to_string())
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC key");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn sigv4_sign(secret_key: &str, date_stamp: &str, region: &str, service: &str, string_to_sign: &str) -> String {
    let k_date = hmac_sha256(format!("AWS4{secret_key}").as_bytes(), date_stamp.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()))
}

fn extract_xml_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    Some(xml_unescape(&xml[start..end]))
}

fn extract_all_xml_tags(xml: &str, tag: &str) -> Vec<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut rest = xml;
    let mut out = Vec::new();
    while let Some(start) = rest.find(&open) {
        let after = &rest[start + open.len()..];
        let Some(end) = after.find(&close) else { break };
        out.push(xml_unescape(&after[..end]));
        rest = &after[end + close.len()..];
    }
    out
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;").replace('\'', "&apos;")
}

fn xml_unescape(s: &str) -> String {
    s.replace("&apos;", "'").replace("&quot;", "\"").replace("&gt;", ">").replace("&lt;", "<").replace("&amp;", "&")
}

#[cfg(test)]
mod tests {
    use super::*;

    // Official AWS SigV4 GetObject and Presigned URL known-answer vectors from AWS documentation.
    // https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-header-based-auth.html
    // https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-query-string-auth.html
    #[test]
    fn sigv4_matches_aws_known_answer_vector() {
        let s3 = S3Service::new(
            "aws_vector",
            S3Config {
                bucket: "examplebucket".into(),
                region: "us-east-1".into(),
                access_key_id: "AKIAIOSFODNN7EXAMPLE".into(),
                secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
                session_token: None,
                endpoint: None,
                force_path_style: false,
                public: false,
                default_digest_type: DigestType::Md5,
                multipart_upload_threshold: 100 * 1024 * 1024,
                upload_options: BTreeMap::new(),
            },
        )
        .unwrap();

        let ts = SigV4Timestamp { amz_date: "20130524T000000Z", date_stamp: "20130524" };
        // 1. Header-based GET /test.txt with Range: bytes=0-9 (must override host to examplebucket.s3.amazonaws.com)
        let (_url, headers) = s3.build_signed_headers(
            "GET",
            "test.txt",
            &[],
            &[("host".into(), "examplebucket.s3.amazonaws.com".into()), ("range".into(), "bytes=0-9".into())],
            b"",
            ts,
        );
        let auth = headers.iter().find(|(k, _)| k == "authorization").map(|(_, v)| v.as_str()).unwrap();
        assert_eq!(
            auth,
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );

        // 2. Presigned GET /test.txt valid for 86400 seconds
        let presigned = s3.presigned_url_at("GET", "test.txt", Duration::from_hours(24), &[], &[("host".into(), "examplebucket.s3.amazonaws.com".into())], ts);
        assert!(
            presigned.ends_with("&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"),
            "unexpected presigned URL signature: {presigned}"
        );
    }

    #[test]
    fn xml_tag_extraction_unescapes_entities_without_double_escaping() {
        let xml = "<ListBucketResult><Contents><Key>files/a&amp;b&lt;1&gt;.txt</Key></Contents></ListBucketResult>";
        let keys = extract_all_xml_tags(xml, "Key");
        assert_eq!(keys, vec!["files/a&b<1>.txt"]);
        assert_eq!(xml_escape(&keys[0]), "files/a&amp;b&lt;1&gt;.txt");
    }

    #[test]
    fn s3_config_debug_redacts_secrets_and_direct_upload_rejects_header_injection() {
        let cfg = S3Config {
            bucket: "examplebucket".into(),
            region: "us-east-1".into(),
            access_key_id: "AKIAIOSFODNN7EXAMPLE".into(),
            secret_access_key: "SUPER_SECRET_KEY_VALUE".into(),
            session_token: Some("SUPER_SECRET_SESSION_TOKEN".into()),
            endpoint: None,
            force_path_style: false,
            public: false,
            default_digest_type: DigestType::Md5,
            multipart_upload_threshold: 100 * 1024 * 1024,
            upload_options: BTreeMap::new(),
        };
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("SUPER_SECRET_KEY_VALUE"));
        assert!(!dbg.contains("SUPER_SECRET_SESSION_TOKEN"));
        assert!(dbg.contains("[REDACTED]"));

        let s3 = S3Service::new("aws_sec", cfg).unwrap();

        // Unknown checksum algorithm prefix must not synthesize arbitrary x-amz-* headers
        assert!(s3_checksum_headers("acl:public-read").is_empty());
        assert!(s3_checksum_headers("sha256:bad\r\nheader").is_empty());

        let base = DirectUploadOptions {
            expires_in: Duration::from_secs(300),
            content_type: Some("text/plain".into()),
            content_length: 5,
            checksum: "1B2M2Y8AsgTpgAmY7PhCfg==".into(),
            custom_metadata: BTreeMap::new(),
            filename: None,
            disposition: None,
        };

        let mut bad_ct = base.clone();
        bad_ct.content_type = Some("text/plain\r\nx-amz-acl: public-read".into());
        assert!(s3.url_for_direct_upload("k1", &bad_ct).is_err());

        let mut bad_ck = base.clone();
        bad_ck.checksum = "acl:public-read".into();
        assert!(s3.url_for_direct_upload("k1", &bad_ck).is_err());

        let mut bad_meta_key = base.clone();
        bad_meta_key.custom_metadata.insert("bad\r\nkey".into(), "ok".into());
        assert!(s3.url_for_direct_upload("k1", &bad_meta_key).is_err());

        let mut bad_meta_val = base;
        bad_meta_val.custom_metadata.insert("author".into(), "ok\r\nx-amz-acl: public-read".into());
        assert!(s3.url_for_direct_upload("k1", &bad_meta_val).is_err());

        // Malformed S3 endpoint/bucket must return Configuration error on construction instead of panicking later
        let mut bad_ep = s3.config().clone();
        bad_ep.endpoint = Some("not a valid url".into());
        assert!(matches!(S3Service::new("bad_ep", bad_ep), Err(Error::Storage(StorageError::Configuration(_)))));

        let mut bad_bucket = s3.config().clone();
        bad_bucket.bucket = "bad bucket with spaces".into();
        assert!(matches!(S3Service::new("bad_bucket", bad_bucket), Err(Error::Storage(StorageError::Configuration(_)))));
    }
}
