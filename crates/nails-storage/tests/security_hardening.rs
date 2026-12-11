use std::sync::OnceLock;

use nails::Application;
use nails::prelude::*;
use nails::testing::IntegrationTest;
use nails_storage::prelude::*;
use nails_storage::{CreateBlobOptions, StorageConfig};

fn app_root() -> &'static tempfile::TempDir {
    static DIR: OnceLock<tempfile::TempDir> = OnceLock::new();
    DIR.get_or_init(|| {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir_all(dir.path().join("storage")).unwrap();
        dir
    })
}

fn application() -> Application {
    Application::new("storage_security_test").storage(|s| {
        nails_storage::install_with(s, |cfg: &mut StorageConfig| {
            let next = std::mem::take(cfg)
                .add_disk_service("test", app_root().path().join("storage"), false)
                .service("test")
                .allowed_hosts(["app.example.test"])
                .authorize_direct_uploads(|c| if c.cookies.signed("user_id").as_deref() == Some("42") { Ok(None) } else { Ok(Some(c.head(401)?)) });
            *cfg = next;
        });
    })
}

fn header<'a>(resp: &'a nails::Response, name: &str) -> Option<&'a str> {
    resp.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
}

#[test]
fn security_hardening_blocks_xss_bypasses_replay_header_injection_and_host_spoofing() {
    let mut t = IntegrationTest::new(application);

    // 1. Direct upload authorizer blocks unauthenticated requests before creating any blob
    let body = b"authorized payload";
    let checksum = nails_storage::media::md5_base64(body);
    let before = Blob::count().unwrap();
    t.post_json(
        "/rails/active_storage/direct_uploads",
        serde_json::json!({
            "blob": {
                "filename": "doc.txt",
                "byte_size": body.len(),
                "checksum": checksum,
                "content_type": "text/plain"
            }
        }),
    );
    t.assert_response(401);
    assert_eq!(Blob::count().unwrap(), before, "rejected direct upload must not create a blob");

    // Authenticate via signed session cookie for remaining direct upload checks
    t.set_signed_cookie("user_id", "42");

    // 2. Direct upload validates content_type, checksum, filename length, metadata size, and custom_metadata headers
    let bad_payloads = [
        serde_json::json!({"blob": {"filename": "a.txt", "byte_size": 4, "checksum": checksum, "content_type": "text/plain\r\nX-Evil: 1"}}),
        serde_json::json!({"blob": {"filename": "a.txt", "byte_size": 4, "checksum": "abc\r\nx-amz-acl: public-read", "content_type": "text/plain"}}),
        serde_json::json!({"blob": {"filename": "a".repeat(2048), "byte_size": 4, "checksum": checksum, "content_type": "text/plain"}}),
        serde_json::json!({"blob": {"filename": "a.txt", "byte_size": 4, "checksum": checksum, "content_type": "text/plain", "metadata": {"pad": "x".repeat(20_000)}}}),
        serde_json::json!({"blob": {"filename": "a.txt", "byte_size": 4, "checksum": checksum, "content_type": "text/plain", "metadata": {"custom": {"bad key": "v"}}}}),
        serde_json::json!({"blob": {"filename": "a.txt", "byte_size": 4, "checksum": checksum, "content_type": "text/plain", "metadata": {"custom": {"k": "bad\r\nval"}}}}),
    ];
    for payload in bad_payloads {
        t.post_json("/rails/active_storage/direct_uploads", payload);
        t.assert_response(422);
    }

    // 3. Authorized direct upload returns attachable_sgid and makes disk PUT single-use (replay -> 409)
    let valid_payload = serde_json::json!({
        "blob": {
            "filename": "once.txt",
            "byte_size": body.len(),
            "checksum": checksum,
            "content_type": "text/plain"
        }
    });
    t.post_json("/rails/active_storage/direct_uploads", valid_payload);
    t.assert_response(200);
    let created = t.json();
    let upload_url = created["direct_upload"]["url"].as_str().unwrap().to_string();
    let upload_path = upload_url.split("://").nth(1).and_then(|rest| rest.find('/').map(|i| &rest[i..])).unwrap_or(&upload_url).to_string();
    let attachable_sgid = created["attachable_sgid"].as_str().unwrap().to_string();
    let signed_id = created["signed_id"].as_str().unwrap().to_string();

    t.put_raw(&upload_path, body.to_vec(), &[("content-type", "text/plain")]);
    t.assert_response(204);

    // Replaying the same PUT token must return 409 and preserve original contents
    t.put_raw(&upload_path, b"attacker overwrite".to_vec(), &[("content-type", "text/plain")]);
    t.assert_response(409);
    let uploaded_blob = Blob::find_signed(&signed_id, None).unwrap().expect("uploaded blob");
    assert_eq!(uploaded_blob.download().unwrap(), body);

    // 4. Separate attachable_sgid works even when allow_attaching_blob_signed_ids = false
    nails_storage::configure(|c| c.allow_attaching_blob_signed_ids = false);
    assert!(Blob::find_signed_for_attach(&signed_id).is_err(), "download signed_id must not attach when disabled");
    assert_eq!(Blob::find_signed_for_attach(&attachable_sgid).unwrap().id, uploaded_blob.id);
    nails_storage::configure(|c| c.allow_attaching_blob_signed_ids = true);

    // 5. Case/parameter XSS bypass (TEXT/HTML; charset=utf-8) is neutralized on both Proxy and DiskController::show
    let xss_blob = Blob::create_and_upload(b"plain", CreateBlobOptions::new("page.html").content_type("TEXT/HTML; charset=utf-8").identify(false)).unwrap();
    let proxy = rails_storage_proxy_path(&xss_blob, &RouteUrlOptions::default()).unwrap();
    t.get(&proxy);
    t.assert_response(200);
    assert_eq!(header(t.response(), "content-type"), Some("application/octet-stream"));
    assert!(header(t.response(), "content-disposition").unwrap_or("").starts_with("attachment"));
    assert_eq!(header(t.response(), "x-content-type-options"), Some("nosniff"));
    assert_eq!(header(t.response(), "content-security-policy"), Some("sandbox"));

    // 6. Host header spoofing against allowed_hosts falls back to trusted app default_host;
    //    DiskController::show also enforces binary content type, security headers, and skips session cookies
    let redirect = rails_storage_redirect_path(&xss_blob, &RouteUrlOptions::default()).unwrap();
    t.get_with_headers(&redirect, &[("host", "evil.attacker.test")]);
    t.assert_response(302);
    let location = header(t.response(), "location").expect("redirect location").to_string();
    assert!(!location.contains("evil.attacker.test"), "Host header must not poison signed redirect URL: {location}");

    let disk_path = location.split("://").nth(1).and_then(|rest| rest.find('/').map(|i| &rest[i..])).unwrap_or(&location);
    t.get(disk_path);
    t.assert_response(200);
    assert_eq!(header(t.response(), "content-type"), Some("application/octet-stream"));
    assert!(header(t.response(), "content-disposition").unwrap_or("").starts_with("attachment"));
    assert_eq!(header(t.response(), "x-content-type-options"), Some("nosniff"));
    assert_eq!(header(t.response(), "content-security-policy"), Some("sandbox"));
    assert!(header(t.response(), "set-cookie").is_none(), "DiskController::show must not emit Set-Cookie");
}
