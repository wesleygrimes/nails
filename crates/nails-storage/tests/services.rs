use std::collections::BTreeMap;
use std::sync::OnceLock;
use std::time::Duration;

use nails::Application;
use nails::Disposition;
use nails::testing::{perform_enqueued_jobs, setup};
use nails_storage::media::{DigestType, md5_base64};
use nails_storage::{DirectUploadOptions, Filename, Service, StorageConfig, UploadOptions, UrlOptions, fetch_service};

fn mirror_dirs() -> &'static tempfile::TempDir {
    static DIR: OnceLock<tempfile::TempDir> = OnceLock::new();
    DIR.get_or_init(|| {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir_all(dir.path().join("primary")).unwrap();
        std::fs::create_dir_all(dir.path().join("m1")).unwrap();
        std::fs::create_dir_all(dir.path().join("m2")).unwrap();
        dir
    })
}

fn mirror_application() -> Application {
    Application::new("mirror_test").storage(|s| {
        nails_storage::install_with(s, |cfg: &mut StorageConfig| {
            let root = mirror_dirs().path();
            let mut next = std::mem::take(cfg)
                .add_disk_service("primary", root.join("primary"), false)
                .add_disk_service("mirror_1", root.join("m1"), false)
                .add_disk_service("mirror_2", root.join("m2"), false)
                .service("mirrored");
            next.service_configurations.insert(
                "mirrored".into(),
                nails_storage::ServiceEntry {
                    service: "Mirror".into(),
                    options: BTreeMap::from([
                        ("primary".into(), serde_json::json!("primary")),
                        ("mirrors".into(), serde_json::json!(["mirror_1", "mirror_2"])),
                    ]),
                },
            );
            *cfg = next;
        });
    })
}

// Rails: ActiveStorage::Service::MirrorService (upload + MirrorJob, mirror, download, compose, delete, delete_prefixed)
// https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Service/MirrorService.html
#[test]
fn mirror_service_uploads_mirrors_and_deletes_across_backends() {
    let _db = setup(mirror_application);

    let mirror = fetch_service(Some("mirrored")).unwrap();
    let primary = fetch_service(Some("primary")).unwrap();
    let m1 = fetch_service(Some("mirror_1")).unwrap();
    let m2 = fetch_service(Some("mirror_2")).unwrap();

    let data = b"mirrored blob content";
    let checksum = md5_base64(data);
    mirror.upload("item/abc", data, &UploadOptions { checksum: Some(checksum.clone()), ..UploadOptions::default() }).unwrap();

    // Upload writes synchronously to primary and enqueues MirrorJob for mirrors
    assert!(primary.exists("item/abc").unwrap());
    assert!(!m1.exists("item/abc").unwrap());
    assert!(!m2.exists("item/abc").unwrap());

    perform_enqueued_jobs();
    assert!(m1.exists("item/abc").unwrap());
    assert!(m2.exists("item/abc").unwrap());
    assert_eq!(mirror.download("item/abc").unwrap(), data);
    assert_eq!(mirror.download_chunk("item/abc", 9..13).unwrap(), b"blob");

    // Direct mirror() call copies primary -> mirrors synchronously
    primary.upload("direct/only", b"direct-bytes", &UploadOptions::default()).unwrap();
    assert!(!m1.exists("direct/only").unwrap());
    mirror.mirror("direct/only", Some(&md5_base64(b"direct-bytes"))).unwrap();
    assert_eq!(m1.download("direct/only").unwrap(), b"direct-bytes");
    assert_eq!(m2.download("direct/only").unwrap(), b"direct-bytes");

    // Compose delegates to primary (matching Rails)
    mirror.compose(&["item/abc".into(), "direct/only".into()], "composed/key", &nails_storage::ServiceMetadata::default()).unwrap();
    let expected = [data.as_slice(), b"direct-bytes".as_slice()].concat();
    assert_eq!(primary.download("composed/key").unwrap(), expected);

    // Delete & delete_prefixed propagate across primary and all mirrors
    mirror.delete("composed/key").unwrap();
    assert!(!primary.exists("composed/key").unwrap());

    mirror.delete_prefixed("item/").unwrap();
    assert!(!primary.exists("item/abc").unwrap());
    assert!(!m1.exists("item/abc").unwrap());
    assert!(!m2.exists("item/abc").unwrap());
    assert!(primary.exists("direct/only").unwrap());
}

#[cfg(feature = "s3")]
mod s3_tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use nails_storage::{S3Config, S3Service};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    type Store = Arc<Mutex<HashMap<String, Vec<u8>>>>;
    type MultipartStore = Arc<Mutex<HashMap<String, Vec<(usize, Vec<u8>)>>>>;

    async fn read_http_request(stream: &mut tokio::net::TcpStream) -> Option<(String, String, HashMap<String, String>, Vec<u8>)> {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        let header_end = loop {
            let n = stream.read(&mut tmp).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
        };
        let header_str = String::from_utf8_lossy(&buf[..header_end]).into_owned();
        let mut lines = header_str.lines();
        let req_line = lines.next()?;
        let mut parts = req_line.split_whitespace();
        let method = parts.next()?.to_string();
        let target = parts.next()?.to_string();
        let mut headers = HashMap::new();
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
            }
        }
        let content_len: usize = headers.get("content-length").and_then(|s| s.parse().ok()).unwrap_or(0);
        let mut body = buf[header_end..].to_vec();
        while body.len() < content_len {
            let n = stream.read(&mut tmp).await.ok()?;
            if n == 0 {
                break;
            }
            body.extend_from_slice(&tmp[..n]);
        }
        body.truncate(content_len);
        Some((method, target, headers, body))
    }

    fn verify_sigv4(method: &str, path: &str, query: &str, headers: &HashMap<String, String>, body: &[u8], secret_key: &str) -> bool {
        use hmac::{Hmac, KeyInit, Mac};
        use sha2::{Digest, Sha256};

        type HmacSha256 = Hmac<Sha256>;
        let hmac = |key: &[u8], data: &[u8]| -> Vec<u8> {
            let mut mac = HmacSha256::new_from_slice(key).unwrap();
            mac.update(data);
            mac.finalize().into_bytes().to_vec()
        };

        let Some(auth) = headers.get("authorization").and_then(|a| a.strip_prefix("AWS4-HMAC-SHA256 ")) else {
            return false;
        };
        let mut cred = None;
        let mut signed_headers = None;
        let mut sig = None;
        for part in auth.split(',') {
            let part = part.trim();
            if let Some(v) = part.strip_prefix("Credential=") {
                cred = Some(v);
            } else if let Some(v) = part.strip_prefix("SignedHeaders=") {
                signed_headers = Some(v);
            } else if let Some(v) = part.strip_prefix("Signature=") {
                sig = Some(v);
            }
        }
        let (Some(cred), Some(signed_headers), Some(sig)) = (cred, signed_headers, sig) else {
            return false;
        };
        let mut cred_parts = cred.split('/');
        let _access_key = cred_parts.next();
        let (Some(date_stamp), Some(region), Some(service), Some("aws4_request")) =
            (cred_parts.next(), cred_parts.next(), cred_parts.next(), cred_parts.next())
        else {
            return false;
        };
        let Some(amz_date) = headers.get("x-amz-date") else {
            return false;
        };
        let payload_hash = hex::encode(Sha256::digest(body));
        if headers.get("x-amz-content-sha256").map(String::as_str) != Some(payload_hash.as_str()) {
            return false;
        }
        let mut canonical_headers = String::new();
        for name in signed_headers.split(';') {
            let Some(val) = headers.get(name) else {
                return false;
            };
            canonical_headers.push_str(&format!("{name}:{}\n", val.trim()));
        }
        let mut q_pairs: Vec<(&str, &str)> = if query.is_empty() { vec![] } else { query.split('&').map(|p| p.split_once('=').unwrap_or((p, ""))).collect() };
        q_pairs.sort_unstable();
        let canonical_query = q_pairs.into_iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("&");
        let canonical_request = format!("{method}\n{path}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}");
        let scope = format!("{date_stamp}/{region}/{service}/aws4_request");
        let sts = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}", hex::encode(Sha256::digest(canonical_request.as_bytes())));
        let k_date = hmac(format!("AWS4{secret_key}").as_bytes(), date_stamp.as_bytes());
        let k_region = hmac(&k_date, region.as_bytes());
        let k_service = hmac(&k_region, service.as_bytes());
        let k_signing = hmac(&k_service, b"aws4_request");
        let expected = hex::encode(hmac(&k_signing, sts.as_bytes()));
        expected == sig
    }

    async fn write_http_response(stream: &mut tokio::net::TcpStream, status: &str, headers: &[(&str, &str)], body: &[u8]) {
        let mut resp = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n", body.len());
        for (k, v) in headers {
            resp.push_str(&format!("{k}: {v}\r\n"));
        }
        resp.push_str("\r\n");
        let _ = stream.write_all(resp.as_bytes()).await;
        let _ = stream.write_all(body).await;
    }

    fn spawn_mock_s3() -> (String, Store) {
        let store: Store = Arc::new(Mutex::new(HashMap::new()));
        let store_bg = Arc::clone(&store);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            rt.block_on(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                tx.send(format!("http://{addr}")).unwrap();
                let uploads: MultipartStore = Arc::new(Mutex::new(HashMap::new()));
                loop {
                    let Ok((mut stream, _)) = listener.accept().await else {
                        break;
                    };
                    let store = Arc::clone(&store_bg);
                    let uploads = Arc::clone(&uploads);
                    tokio::spawn(async move {
                        let Some((method, target, headers, body)) = read_http_request(&mut stream).await else {
                            return;
                        };
                        let (path, query) = target.split_once('?').unwrap_or((&target, ""));
                        // Path style: /my-bucket/<key>
                        let raw_key = path.strip_prefix("/my-bucket/").unwrap_or("");
                        let key = raw_key.replace("%26", "&").replace("%2F", "/");

                        // Cryptographically verify the AWS SigV4 Authorization header on every request
                        if !verify_sigv4(&method, path, query, &headers, &body, "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY") {
                            write_http_response(&mut stream, "403 Forbidden", &[], b"<Error><Code>SignatureDoesNotMatch</Code></Error>").await;
                            return;
                        }

                        match method.as_str() {
                            "PUT" if query.contains("uploadId=") => {
                                let part: usize = query.split('&').find_map(|p| p.strip_prefix("partNumber=")).and_then(|n| n.parse().ok()).unwrap_or(1);
                                let data = if let Some(copy_src) = headers.get("x-amz-copy-source") {
                                    let src_key = copy_src.trim_start_matches('/').strip_prefix("my-bucket/").unwrap_or("");
                                    store.lock().unwrap().get(src_key).cloned().unwrap_or_default()
                                } else {
                                    body
                                };
                                uploads.lock().unwrap().entry(key).or_default().push((part, data));
                                write_http_response(
                                    &mut stream,
                                    "200 OK",
                                    &[("ETag", "\"etag-part\"")],
                                    b"<CopyPartResult><ETag>\"etag-part\"</ETag></CopyPartResult>",
                                )
                                .await;
                            }
                            "PUT" => {
                                store.lock().unwrap().insert(key, body);
                                write_http_response(&mut stream, "200 OK", &[("ETag", "\"etag-1\"")], b"").await;
                            }
                            "POST" if query.contains("uploads") => {
                                let xml = b"<InitiateMultipartUploadResult><UploadId>up-123</UploadId></InitiateMultipartUploadResult>";
                                write_http_response(&mut stream, "200 OK", &[], xml).await;
                            }
                            "POST" if query.contains("uploadId=") => {
                                let mut parts = uploads.lock().unwrap().remove(&key).unwrap_or_default();
                                parts.sort_by_key(|(n, _)| *n);
                                let combined: Vec<u8> = parts.into_iter().flat_map(|(_, b)| b).collect();
                                store.lock().unwrap().insert(key, combined);
                                write_http_response(&mut stream, "200 OK", &[], b"<CompleteMultipartUploadResult/>").await;
                            }
                            "POST" if query.contains("delete") => {
                                let body_str = String::from_utf8_lossy(&body);
                                let mut rest = body_str.as_ref();
                                {
                                    let mut guard = store.lock().unwrap();
                                    while let Some(s) = rest.find("<Key>") {
                                        let after = &rest[s + 5..];
                                        if let Some(e) = after.find("</Key>") {
                                            let unescaped = after[..e]
                                                .replace("&apos;", "'")
                                                .replace("&quot;", "\"")
                                                .replace("&gt;", ">")
                                                .replace("&lt;", "<")
                                                .replace("&amp;", "&");
                                            guard.remove(&unescaped);
                                            rest = &after[e + 6..];
                                        } else {
                                            break;
                                        }
                                    }
                                }
                                write_http_response(&mut stream, "200 OK", &[], b"<DeleteResult/>").await;
                            }
                            "GET" if query.contains("list-type=2") => {
                                let prefix = query.split('&').find_map(|p| p.strip_prefix("prefix=")).unwrap_or("").replace("%2F", "/");
                                let keys: Vec<String> = store.lock().unwrap().keys().filter(|k| k.starts_with(&prefix)).cloned().collect();
                                let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
                                for k in keys {
                                    let escaped = k.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;");
                                    xml.push_str(&format!("<Contents><Key>{escaped}</Key></Contents>"));
                                }
                                xml.push_str("</ListBucketResult>");
                                write_http_response(&mut stream, "200 OK", &[], xml.as_bytes()).await;
                            }
                            "GET" => {
                                let data = store.lock().unwrap().get(&key).cloned();
                                if let Some(bytes) = data {
                                    if let Some(range) = headers.get("range").and_then(|r| r.strip_prefix("bytes="))
                                        && let Some((s, e)) = range.split_once('-')
                                    {
                                        let start: usize = s.parse().unwrap_or(0);
                                        let end: usize = e.parse().unwrap_or(bytes.len().saturating_sub(1));
                                        let slice = &bytes[start..=end.min(bytes.len() - 1)];
                                        write_http_response(&mut stream, "206 Partial Content", &[], slice).await;
                                    } else {
                                        write_http_response(&mut stream, "200 OK", &[], &bytes).await;
                                    }
                                } else {
                                    write_http_response(&mut stream, "404 Not Found", &[], b"").await;
                                }
                            }
                            "HEAD" => {
                                let len = store.lock().unwrap().get(&key).map(Vec::len);
                                if let Some(len) = len {
                                    let resp = format!("HTTP/1.1 200 OK\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n");
                                    let _ = stream.write_all(resp.as_bytes()).await;
                                } else {
                                    write_http_response(&mut stream, "404 Not Found", &[], b"").await;
                                }
                            }
                            "DELETE" => {
                                store.lock().unwrap().remove(&key);
                                write_http_response(&mut stream, "204 No Content", &[], b"").await;
                            }
                            _ => write_http_response(&mut stream, "400 Bad Request", &[], b"").await,
                        }
                    });
                }
            });
        });
        (rx.recv().unwrap(), store)
    }

    // Rails: ActiveStorage::Service::S3Service (SigV4, presigned URLs, upload, multipart, range, compose, delete_prefixed)
    // https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Service/S3Service.html
    #[test]
    fn s3_service_sigv4_presigned_urls_and_operations_against_mock_server() {
        let (endpoint, _store) = spawn_mock_s3();
        let cfg = S3Config {
            bucket: "my-bucket".into(),
            region: "us-east-1".into(),
            access_key_id: "AKIAIOSFODNN7EXAMPLE".into(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
            session_token: None,
            endpoint: Some(endpoint.clone()),
            force_path_style: true,
            public: false,
            default_digest_type: DigestType::Md5,
            multipart_upload_threshold: 1024,
            upload_options: BTreeMap::new(),
        };
        let s3 = S3Service::new("s3_test", cfg).unwrap();

        // Presigned GET & PUT URLs include AWS4-HMAC-SHA256 signature query params
        let dl_url = s3
            .url(
                "docs/file.txt",
                &UrlOptions {
                    expires_in: Duration::from_mins(5),
                    disposition: Disposition::Inline,
                    filename: Filename::new("file.txt"),
                    content_type: Some("text/plain".into()),
                },
            )
            .unwrap();
        assert!(dl_url.starts_with(&format!("{endpoint}/my-bucket/docs/file.txt?")));
        assert!(dl_url.contains("X-Amz-Algorithm=AWS4-HMAC-SHA256"));
        assert!(dl_url.contains("X-Amz-Signature="));

        let direct_url = s3
            .url_for_direct_upload(
                "docs/up.txt",
                &DirectUploadOptions {
                    expires_in: Duration::from_mins(5),
                    content_type: Some("text/plain".into()),
                    content_length: 5,
                    checksum: md5_base64(b"hello"),
                    custom_metadata: BTreeMap::new(),
                    disposition: None,
                    filename: None,
                },
            )
            .unwrap();
        assert!(direct_url.contains("X-Amz-Algorithm=AWS4-HMAC-SHA256"));
        let headers = s3.headers_for_direct_upload(
            "docs/up.txt",
            &DirectUploadOptions {
                expires_in: Duration::from_mins(5),
                content_type: Some("text/plain".into()),
                content_length: 5,
                checksum: md5_base64(b"hello"),
                custom_metadata: BTreeMap::from([("owner".into(), "ada".into())]),
                disposition: None,
                filename: None,
            },
        );
        assert_eq!(headers.get("Content-MD5").map(String::as_str), Some(md5_base64(b"hello").as_str()));
        assert_eq!(headers.get("x-amz-meta-owner").map(String::as_str), Some("ada"));

        // Single-part upload, exists, download, range download
        s3.upload("a/hello.txt", b"hello s3 world", &UploadOptions { checksum: Some(md5_base64(b"hello s3 world")), ..UploadOptions::default() }).unwrap();
        assert!(s3.exists("a/hello.txt").unwrap());
        assert_eq!(s3.download("a/hello.txt").unwrap(), b"hello s3 world");
        assert_eq!(s3.download_chunk("a/hello.txt", 6..8).unwrap(), b"s3");

        // Multipart upload (> threshold 1024 bytes)
        let big = vec![b'X'; 2048];
        s3.upload("a/big.bin", &big, &UploadOptions::default()).unwrap();
        assert_eq!(s3.download("a/big.bin").unwrap(), big);

        // Compose copies multiple source objects via multipart upload
        s3.upload("p/1", b"part1-", &UploadOptions::default()).unwrap();
        s3.upload("p/2", b"part2", &UploadOptions::default()).unwrap();
        s3.compose(&["p/1".into(), "p/2".into()], "p/joined", &nails_storage::ServiceMetadata::default()).unwrap();
        assert_eq!(s3.download("p/joined").unwrap(), b"part1-part2");

        // Delete & delete_prefixed (including XML-sensitive '&' in key)
        s3.upload("xml/a&b.txt", b"amp", &UploadOptions::default()).unwrap();
        assert!(s3.exists("xml/a&b.txt").unwrap());
        s3.delete_prefixed("xml/").unwrap();
        assert!(!s3.exists("xml/a&b.txt").unwrap());

        // Public S3 service includes x-amz-acl=public-read in both direct-upload URL and headers
        let pub_cfg = S3Config::from_options(&BTreeMap::from([
            ("bucket".into(), serde_json::json!("pub-bucket")),
            ("region".into(), serde_json::json!("us-east-1")),
            ("access_key_id".into(), serde_json::json!("AKIAIOSFODNN7EXAMPLE")),
            ("secret_access_key".into(), serde_json::json!("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")),
            ("endpoint".into(), serde_json::json!(endpoint.clone())),
            ("force_path_style".into(), serde_json::json!(true)),
            ("public".into(), serde_json::json!(true)),
        ]))
        .unwrap();
        let pub_s3 = S3Service::new("s3_pub", pub_cfg).unwrap();
        let pub_direct_opts = DirectUploadOptions {
            expires_in: Duration::from_mins(5),
            content_type: Some("text/plain".into()),
            content_length: 5,
            checksum: md5_base64(b"hello"),
            custom_metadata: BTreeMap::new(),
            disposition: None,
            filename: None,
        };
        let pub_direct_url = pub_s3.url_for_direct_upload("pub/up.txt", &pub_direct_opts).unwrap();
        assert!(pub_direct_url.contains("x-amz-acl"), "presigned PUT must sign x-amz-acl: {pub_direct_url}");
        let pub_direct_headers = pub_s3.headers_for_direct_upload("pub/up.txt", &pub_direct_opts);
        assert_eq!(pub_direct_headers.get("x-amz-acl").map(String::as_str), Some("public-read"));
        s3.delete("p/joined").unwrap();
        assert!(!s3.exists("p/joined").unwrap());
        s3.delete_prefixed("a/").unwrap();
        assert!(!s3.exists("a/hello.txt").unwrap());
        assert!(!s3.exists("a/big.bin").unwrap());
        assert!(s3.exists("p/1").unwrap());
    }
}

#[cfg(feature = "gcs")]
mod gcs_tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use nails_storage::{GcsConfig, GcsService};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    type Store = Arc<Mutex<HashMap<String, Vec<u8>>>>;

    async fn read_http_request(stream: &mut tokio::net::TcpStream) -> Option<(String, String, HashMap<String, String>, Vec<u8>)> {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        let header_end = loop {
            let n = stream.read(&mut tmp).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
        };
        let header_str = String::from_utf8_lossy(&buf[..header_end]).into_owned();
        let mut lines = header_str.lines();
        let req_line = lines.next()?;
        let mut parts = req_line.split_whitespace();
        let method = parts.next()?.to_string();
        let target = parts.next()?.to_string();
        let mut headers = HashMap::new();
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
            }
        }
        let content_len: usize = headers.get("content-length").and_then(|s| s.parse().ok()).unwrap_or(0);
        let mut body = buf[header_end..].to_vec();
        while body.len() < content_len {
            let n = stream.read(&mut tmp).await.ok()?;
            if n == 0 {
                break;
            }
            body.extend_from_slice(&tmp[..n]);
        }
        body.truncate(content_len);
        Some((method, target, headers, body))
    }

    async fn write_http_response(stream: &mut tokio::net::TcpStream, status: &str, body: &[u8]) {
        let resp = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
        let _ = stream.write_all(resp.as_bytes()).await;
        let _ = stream.write_all(body).await;
    }

    fn spawn_mock_gcs() -> String {
        let store: Store = Arc::new(Mutex::new(HashMap::new()));
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            rt.block_on(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                tx.send(format!("http://{addr}")).unwrap();
                loop {
                    let Ok((mut stream, _)) = listener.accept().await else {
                        break;
                    };
                    let store = Arc::clone(&store);
                    tokio::spawn(async move {
                        let Some((method, target, headers, body)) = read_http_request(&mut stream).await else {
                            return;
                        };
                        let (path, query) = target.split_once('?').unwrap_or((&target, ""));
                        if headers.get("authorization").map(String::as_str) != Some("Bearer test-gcs-token") {
                            write_http_response(&mut stream, "401 Unauthorized", b"").await;
                            return;
                        }
                        if method == "POST" && path == "/upload/storage/v1/b/gcs-bucket/o" {
                            // Parse multipart/related: part 1 = JSON metadata, part 2 = media bytes
                            let ct = headers.get("content-type").cloned().unwrap_or_default();
                            let boundary = ct.split("boundary=").nth(1).unwrap_or("nails_gcs_multipart_boundary");
                            let delim = format!("--{boundary}").into_bytes();
                            let mut parts: Vec<&[u8]> = Vec::new();
                            let mut pos = 0;
                            while let Some(i) = body[pos..].windows(delim.len()).position(|w| w == delim.as_slice()) {
                                let start = pos + i + delim.len();
                                if body.get(start..start + 2) == Some(b"--") {
                                    break;
                                }
                                let content_start = start + 2;
                                if let Some(next) = body[content_start..].windows(delim.len()).position(|w| w == delim.as_slice()) {
                                    let part =
                                        body[content_start..content_start + next].strip_suffix(b"\r\n").unwrap_or(&body[content_start..content_start + next]);
                                    if let Some(hdr_end) = part.windows(4).position(|w| w == b"\r\n\r\n") {
                                        parts.push(&part[hdr_end + 4..]);
                                    }
                                    pos = content_start + next;
                                } else {
                                    break;
                                }
                            }
                            let meta: serde_json::Value = parts.first().and_then(|p| serde_json::from_slice(p).ok()).unwrap_or_default();
                            let name = meta.get("name").and_then(serde_json::Value::as_str).unwrap_or("").to_string();
                            let data = parts.get(1).copied().unwrap_or_default().to_vec();
                            store.lock().unwrap().insert(name, data);
                            write_http_response(&mut stream, "200 OK", b"{}").await;
                        } else if method == "POST" && path.ends_with("/compose") {
                            let dest =
                                path.strip_prefix("/storage/v1/b/gcs-bucket/o/").and_then(|s| s.strip_suffix("/compose")).unwrap_or("").replace("%2F", "/");
                            let req_json: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
                            let mut combined = Vec::new();
                            if let Some(arr) = req_json.get("sourceObjects").and_then(serde_json::Value::as_array) {
                                let guard = store.lock().unwrap();
                                for obj in arr {
                                    if let Some(k) = obj.get("name").and_then(serde_json::Value::as_str)
                                        && let Some(bytes) = guard.get(k)
                                    {
                                        combined.extend_from_slice(bytes);
                                    }
                                }
                            }
                            store.lock().unwrap().insert(dest, combined);
                            write_http_response(&mut stream, "200 OK", b"{}").await;
                        } else if method == "GET" && path == "/storage/v1/b/gcs-bucket/o" {
                            let prefix = query.split('&').find_map(|p| p.strip_prefix("prefix=")).unwrap_or("").replace("%2F", "/");
                            let items: Vec<serde_json::Value> =
                                store.lock().unwrap().keys().filter(|k| k.starts_with(&prefix)).map(|k| serde_json::json!({ "name": k })).collect();
                            let body = serde_json::json!({ "items": items }).to_string();
                            write_http_response(&mut stream, "200 OK", body.as_bytes()).await;
                        } else if let Some(raw_key) = path.strip_prefix("/storage/v1/b/gcs-bucket/o/") {
                            let key = raw_key.replace("%2F", "/");
                            match method.as_str() {
                                "GET" if query.contains("alt=media") => {
                                    let data = store.lock().unwrap().get(&key).cloned();
                                    if let Some(bytes) = data {
                                        if let Some(range) = headers.get("range").and_then(|r| r.strip_prefix("bytes="))
                                            && let Some((s, e)) = range.split_once('-')
                                        {
                                            let start: usize = s.parse().unwrap_or(0);
                                            let end: usize = e.parse().unwrap_or(bytes.len().saturating_sub(1));
                                            write_http_response(&mut stream, "206 Partial Content", &bytes[start..=end.min(bytes.len() - 1)]).await;
                                        } else {
                                            write_http_response(&mut stream, "200 OK", &bytes).await;
                                        }
                                    } else {
                                        write_http_response(&mut stream, "404 Not Found", b"").await;
                                    }
                                }
                                "GET" => {
                                    if store.lock().unwrap().contains_key(&key) {
                                        write_http_response(&mut stream, "200 OK", b"{}").await;
                                    } else {
                                        write_http_response(&mut stream, "404 Not Found", b"").await;
                                    }
                                }
                                "PATCH" => {
                                    write_http_response(&mut stream, "200 OK", b"{}").await;
                                }
                                "DELETE" => {
                                    store.lock().unwrap().remove(&key);
                                    write_http_response(&mut stream, "204 No Content", b"").await;
                                }
                                _ => write_http_response(&mut stream, "400 Bad Request", b"").await,
                            }
                        } else {
                            write_http_response(&mut stream, "404 Not Found", b"").await;
                        }
                    });
                }
            });
        });
        rx.recv().unwrap()
    }

    // Rails: ActiveStorage::Service::GCSService (upload, download, range, exists, compose, delete_prefixed, public URL)
    // https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Service/GCSService.html
    #[test]
    fn gcs_service_operations_against_mock_server() {
        let endpoint = spawn_mock_gcs();
        let cfg = GcsConfig {
            bucket: "gcs-bucket".into(),
            project: Some("my-proj".into()),
            credentials: None,
            access_token: Some("test-gcs-token".into()),
            endpoint: Some(endpoint.clone()),
            public: true,
            cache_control: None,
            gsa_email: None,
        };
        let gcs = GcsService::new("gcs_test", cfg).unwrap();

        gcs.upload(
            "dir/a.txt",
            b"hello gcs",
            &UploadOptions {
                metadata: nails_storage::ServiceMetadata { content_type: Some("text/plain".into()), ..Default::default() },
                ..UploadOptions::default()
            },
        )
        .unwrap();
        assert!(gcs.exists("dir/a.txt").unwrap());
        assert_eq!(gcs.download("dir/a.txt").unwrap(), b"hello gcs");
        assert_eq!(gcs.download_chunk("dir/a.txt", 6..9).unwrap(), b"gcs");

        let pub_url = gcs
            .url(
                "dir/a.txt",
                &UrlOptions {
                    expires_in: Duration::from_mins(5),
                    disposition: Disposition::Inline,
                    filename: Filename::new("a.txt"),
                    content_type: Some("text/plain".into()),
                },
            )
            .unwrap();
        assert_eq!(pub_url, format!("{endpoint}/gcs-bucket/dir/a.txt"));

        gcs.upload("dir/b.txt", b"!", &UploadOptions::default()).unwrap();
        gcs.compose(&["dir/a.txt".into(), "dir/b.txt".into()], "merged/out.txt", &nails_storage::ServiceMetadata::default()).unwrap();
        assert_eq!(gcs.download("merged/out.txt").unwrap(), b"hello gcs!");

        gcs.delete_prefixed("dir/").unwrap();
        assert!(!gcs.exists("dir/a.txt").unwrap());
        assert!(!gcs.exists("dir/b.txt").unwrap());
        assert!(gcs.exists("merged/out.txt").unwrap());
        gcs.delete("merged/out.txt").unwrap();
        assert!(!gcs.exists("merged/out.txt").unwrap());
    }
}
