use std::io::Cursor;
use std::sync::OnceLock;

use nails::Application;
use nails::migration::Migration;
use nails::prelude::*;
use nails::testing::{IntegrationTest, fixture_file_upload, json};
use nails_storage::prelude::*;
use nails_storage::{CreateBlobOptions, StorageConfig, Transformations};

#[nails::model]
#[has_one_attached(avatar)]
#[has_many_attached(docs)]
#[derive(Debug, Clone, Default)]
struct Profile {
    pub id: i64,
    pub display_name: String,
    pub created_at: DateTime,
    pub updated_at: DateTime,
}

impl Validations for Profile {
    fn validate(&self, errors: &mut Errors) {
        errors.validates_presence_of("display_name", &self.display_name);
    }
}

fn app_root() -> &'static tempfile::TempDir {
    static DIR: OnceLock<tempfile::TempDir> = OnceLock::new();
    DIR.get_or_init(|| {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir_all(dir.path().join("storage")).unwrap();
        dir
    })
}

fn create_profile(c: &mut Ctx) -> Result<Response> {
    let profile_params = c.params().require("profile")?.permit(&["display_name", "avatar", "docs[]"]);
    let profile = Profile::create(&profile_params)?;
    c.render_json(
        200,
        &json!({
            "id": profile.id,
            "display_name": profile.display_name,
            "has_avatar": profile.avatar_ref().is_attached()?,
            "avatar_filename": profile.avatar_blob()?.map(|b| b.filename),
            "docs_count": profile.docs_blobs()?.len(),
        }),
    )
}

fn show_views(c: &mut Ctx) -> Result<Response> {
    let id: i64 = c.params().get("id").unwrap_or("0").parse().unwrap_or(0);
    let profile = Profile::find(id)?;
    let blob = profile.avatar_blob()?.expect("avatar blob");
    let variant = blob.variant(Transformations::new().resize_to_limit(16, 16))?;
    let tpl = r#"blob={{ rails_blob_path(blob) }}|proxy={{ rails_storage_proxy_path(blob) }}|rep={{ rails_representation_path(variant) }}|url={{ url_for(blob) }}|img={{ image_tag(blob, alt="pic") }}|{{ form_with(url="/profiles", multipart=true) }}field={{ file_field("avatar", direct_upload=true) }}|multi={{ file_field("docs", multiple=true) }}{{ end_form() }}"#;
    let rendered = nails::view::render_inline(c, tpl, minijinja::context!(blob => blob, variant => variant))?;
    c.render_plain(200, rendered)
}

fn application() -> Application {
    Application::new("storage_controllers_test")
        .migrations(vec![Migration::new("20260101000001", "create_profiles", |m| {
            m.create_table("profiles", |t| {
                t.string("display_name").not_null();
                t.timestamps();
            });
        })])
        .routes(|r| {
            r.post("/profiles", create_profile);
            r.get("/profiles/:id/views", show_views);
        })
        .storage(|s| {
            nails_storage::install_with(s, |cfg: &mut StorageConfig| {
                let next = std::mem::take(cfg).add_disk_service("test", app_root().path().join("storage"), false).service("test");
                *cfg = next;
            });
        })
}

fn make_png(width: u32, height: u32) -> Vec<u8> {
    let img = image::RgbaImage::from_pixel(width, height, image::Rgba([60, 140, 220, 255]));
    let mut out = Cursor::new(Vec::new());
    image::DynamicImage::ImageRgba8(img).write_to(&mut out, image::ImageFormat::Png).expect("encode png");
    out.into_inner()
}

fn header<'a>(resp: &'a nails::Response, name: &str) -> Option<&'a str> {
    resp.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
}

// Rails: ActiveStorage::Blobs::RedirectController & ActiveStorage::DiskController#show
// https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Blobs/RedirectController.html
#[test]
fn blobs_redirect_and_disk_controller_serve_files_and_reject_bad_tokens() {
    let mut t = IntegrationTest::new(application);
    let blob = Blob::create_and_upload(b"hello redirect", CreateBlobOptions::new("hello.txt")).unwrap();

    let path = rails_storage_redirect_path(&blob, &RouteUrlOptions::default()).unwrap();
    t.get(&path);
    t.assert_response(302);
    assert!(header(t.response(), "cache-control").unwrap_or("").contains("max-age="));

    // Follow redirect to DiskController#show
    t.follow_redirect();
    t.assert_response(200);
    assert_eq!(t.response().body, b"hello redirect");
    assert_eq!(header(t.response(), "content-type"), Some("text/plain"));

    // Invalid signed_id returns 404
    t.get("/rails/active_storage/blobs/redirect/not-a-valid-token/hello.txt");
    t.assert_response(404);

    // Invalid disk encoded_key returns 404
    t.get("/rails/active_storage/disk/not-a-valid-token/hello.txt");
    t.assert_response(404);
}

// Rails: ActiveStorage::Blobs::ProxyController (streaming, Range 206, 416, 304, skip_session, XSS)
// https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Blobs/ProxyController.html
#[test]
fn blobs_proxy_controller_handles_streaming_ranges_caching_skip_session_and_xss() {
    let mut t = IntegrationTest::new(application);
    let payload = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
    let blob = Blob::create_and_upload(payload, CreateBlobOptions::new("alphabet.txt")).unwrap();
    let proxy_path = rails_storage_proxy_path(&blob, &RouteUrlOptions::default()).unwrap();

    // Full 200 response with immutable caching and NO Set-Cookie (`skip_session`)
    t.get(&proxy_path);
    t.assert_response(200);
    assert_eq!(t.response().body, payload);
    assert_eq!(header(t.response(), "accept-ranges"), Some("bytes"));
    assert!(header(t.response(), "cache-control").unwrap_or("").contains("immutable"));
    assert!(header(t.response(), "set-cookie").is_none(), "proxy responses must not emit Set-Cookie");

    // Conditional GET with If-Modified-Since returns 304 Not Modified
    let last_mod = header(t.response(), "last-modified").expect("last-modified header").to_string();
    t.get_with_headers(&proxy_path, &[("If-Modified-Since", &last_mod)]);
    t.assert_response(304);
    assert!(t.response().body.is_empty());

    // Single byte range returns 206 Partial Content
    t.get_with_headers(&proxy_path, &[("Range", "bytes=10-15")]);
    t.assert_response(206);
    assert_eq!(t.response().body, b"ABCDEF");
    assert_eq!(header(t.response(), "content-range"), Some("bytes 10-15/36"));

    // Default streaming_max_ranges = 1 rejects multi-range with 416
    t.get_with_headers(&proxy_path, &[("Range", "bytes=0-3, 10-12")]);
    t.assert_response(416);
    assert_eq!(header(t.response(), "content-range"), Some("bytes */36"));

    // Raising streaming_max_ranges enables 206 multipart/byteranges
    nails_storage::configure(|c| c.streaming_max_ranges = 4);
    t.get_with_headers(&proxy_path, &[("Range", "bytes=0-3, 10-12")]);
    t.assert_response(206);
    let ct = header(t.response(), "content-type").unwrap_or("");
    assert!(ct.starts_with("multipart/byteranges; boundary="));
    assert!(t.body().contains("0123"));
    assert!(t.body().contains("ABC"));
    nails_storage::configure(|c| c.streaming_max_ranges = 1);

    // Unsatisfiable range returns 416 with Content-Range: bytes */total
    t.get_with_headers(&proxy_path, &[("Range", "bytes=100-200")]);
    t.assert_response(416);
    assert_eq!(header(t.response(), "content-range"), Some("bytes */36"));

    // XSS protection: text/html served as application/octet-stream with attachment disposition
    let html_blob =
        Blob::create_and_upload(b"<script>alert(1)</script>", CreateBlobOptions::new("xss.html").content_type("text/html").identify(false)).unwrap();
    let html_proxy = rails_storage_proxy_path(&html_blob, &RouteUrlOptions::default()).unwrap();
    t.get(&html_proxy);
    t.assert_response(200);
    assert_eq!(header(t.response(), "content-type"), Some("application/octet-stream"));
    assert!(header(t.response(), "content-disposition").unwrap_or("").starts_with("attachment"));
}

// Rails: ActiveStorage::Representations::RedirectController & ProxyController
// https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Representations/ProxyController.html
#[test]
fn representations_redirect_and_proxy_controllers_transform_on_demand() {
    let mut t = IntegrationTest::new(application);
    let blob = Blob::create_and_upload(&make_png(120, 60), CreateBlobOptions::new("hero.png")).unwrap();
    let variant = blob.variant(Transformations::new().resize_to_limit(40, 40)).unwrap();

    // Proxy representation
    let proxy_path = rails_variant_proxy_path(&variant, &RouteUrlOptions::default()).unwrap();
    t.get(&proxy_path);
    t.assert_response(200);
    let img = image::load_from_memory(&t.response().body).unwrap();
    assert_eq!((img.width(), img.height()), (40, 20));
    assert!(header(t.response(), "set-cookie").is_none());

    // Redirect representation
    let redirect_path = rails_variant_redirect_path(&variant, &RouteUrlOptions::default()).unwrap();
    t.get(&redirect_path);
    t.assert_response(302);
    t.follow_redirect();
    t.assert_response(200);
    let img2 = image::load_from_memory(&t.response().body).unwrap();
    assert_eq!((img2.width(), img2.height()), (40, 20));

    // Invalid variation key returns 404
    let sid = blob.signed_id(None, None, None).unwrap();
    t.get(&format!("/rails/active_storage/representations/proxy/{sid}/bad-variation-key/hero.png"));
    t.assert_response(404);
}

// Rails: ActiveStorage::DirectUploadsController#create & DiskController#update
// https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/DirectUploadsController.html
#[test]
fn direct_upload_end_to_end_and_integrity_checks() {
    let mut t = IntegrationTest::new(application);
    let body = b"direct upload payload!".to_vec();
    let checksum = nails_storage::media::md5_base64(&body);

    // 1. POST /rails/active_storage/direct_uploads
    t.post_json(
        "/rails/active_storage/direct_uploads",
        json!({
            "blob": {
                "filename": "report.txt",
                "byte_size": body.len(),
                "checksum": checksum,
                "content_type": "text/plain"
            }
        }),
    );
    t.assert_response(200);
    let resp = t.json();
    let signed_id = resp["signed_id"].as_str().expect("signed_id").to_string();
    let upload_url = resp["direct_upload"]["url"].as_str().expect("direct_upload.url").to_string();
    let upload_path = upload_url.strip_prefix("http://www.example.com").unwrap_or(&upload_url).to_string();
    let content_type = resp["direct_upload"]["headers"]["Content-Type"].as_str().unwrap_or("text/plain").to_string();
    let len_str = body.len().to_string();

    // 2. Wrong checksum fails with 422 Unprocessable Entity
    t.put_raw(&upload_path, b"tampered bytes!!!!!!!!".to_vec(), &[("Content-Type", &content_type), ("Content-Length", &len_str)]);
    t.assert_response(422);

    // 3. Correct bytes succeed with 204 No Content
    t.put_raw(&upload_path, body.clone(), &[("Content-Type", &content_type), ("Content-Length", &len_str)]);
    t.assert_response(204);

    // 4. Attach by signed_id in a normal form POST
    t.post("/profiles", &[("profile[display_name]", "DirectUser".into()), ("profile[avatar]", signed_id)]);
    t.assert_response(200);
    let created = t.json();
    assert_eq!(created["has_avatar"], true);
    assert_eq!(created["avatar_filename"], "report.txt");

    let profile = Profile::find(created["id"].as_i64().unwrap()).unwrap();
    assert_eq!(profile.avatar_ref().download().unwrap(), body);
}

// Rails: fixture_file_upload + multipart form upload + Active Storage view helpers
// https://api.rubyonrails.org/v8.1.0/classes/ActionDispatch/TestProcess/FixtureFile.html
#[test]
fn multipart_fixture_upload_and_minijinja_view_helpers() {
    let mut t = IntegrationTest::new(application);

    let png_path = app_root().path().join("avatar_fixture.png");
    let png = make_png(32, 32);
    std::fs::write(&png_path, &png).unwrap();
    let doc1_path = app_root().path().join("doc1.txt");
    let doc2_path = app_root().path().join("doc2.txt");
    std::fs::write(&doc1_path, b"first doc").unwrap();
    std::fs::write(&doc2_path, b"second doc").unwrap();

    let avatar_upload = fixture_file_upload(&png_path, Some("image/png"));
    let doc1_upload = fixture_file_upload(&doc1_path, Some("text/plain"));
    let doc2_upload = fixture_file_upload(&doc2_path, Some("text/plain"));

    t.post_multipart(
        "/profiles",
        &[("profile[display_name]", "Ada".into())],
        &[("profile[avatar]", &avatar_upload), ("profile[docs][]", &doc1_upload), ("profile[docs][]", &doc2_upload)],
    );
    t.assert_response(200);
    let created = t.json();
    assert_eq!(created["display_name"], "Ada");
    assert_eq!(created["has_avatar"], true);
    assert_eq!(created["avatar_filename"], "avatar_fixture.png");
    assert_eq!(created["docs_count"], 2);

    let id = created["id"].as_i64().unwrap();
    t.get(&format!("/profiles/{id}/views"));
    t.assert_response(200);
    let rendered = t.body();
    assert!(rendered.contains("blob=/rails/active_storage/blobs/redirect/"));
    assert!(rendered.contains("proxy=/rails/active_storage/blobs/proxy/"));
    assert!(rendered.contains("rep=/rails/active_storage/representations/redirect/"));
    assert!(rendered.contains("url=/rails/active_storage/blobs/redirect/"));
    assert!(rendered.contains(r#"img=<img src="/rails/active_storage/blobs/redirect/"#));
    assert!(rendered.contains(r#"data-direct-upload-url="/rails/active_storage/direct_uploads""#));
    assert!(rendered.contains(r#"<input type="hidden" name="docs[]" value="" autocomplete="off">"#));
}

#[test]
fn direct_uploads_enforce_size_limit_ignore_service_name_and_proxy_416_omits_immutable_cache() {
    let mut t = IntegrationTest::new(application);

    // 1. Oversized byte_size (i64::MAX) is rejected with 422 before creating a blob
    t.post_json(
        "/rails/active_storage/direct_uploads",
        serde_json::json!({
            "blob": {
                "filename": "bomb.bin",
                "byte_size": i64::MAX,
                "checksum": "abc",
                "content_type": "application/octet-stream"
            }
        }),
    );
    t.assert_response(422);

    // 2. Client-supplied service_name is ignored (falls back to configured default service)
    let body = b"safe direct upload";
    t.post_json(
        "/rails/active_storage/direct_uploads",
        serde_json::json!({
            "blob": {
                "filename": "safe.txt",
                "byte_size": body.len(),
                "checksum": nails_storage::media::md5_base64(body),
                "content_type": "text/plain",
                "service_name": "nonexistent_attacker_service"
            }
        }),
    );
    t.assert_response(200);
    let created = t.json();
    assert_eq!(created["service_name"], "test");

    // 3. Unsatisfiable byte range (416) must not carry `immutable` / 1-year public cache header
    let blob = Blob::create_and_upload(b"short", CreateBlobOptions::new("short.txt").content_type("text/plain")).unwrap();
    let proxy = rails_storage_proxy_path(&blob, &RouteUrlOptions::default()).unwrap();
    t.get_with_headers(&proxy, &[("range", "bytes=9999-10000")]);
    t.assert_response(416);
    assert_eq!(header(t.response(), "content-range"), Some("bytes */5"));
    assert!(
        header(t.response(), "cache-control").is_none_or(|cc| !cc.contains("immutable")),
        "416 response must not be cached forever: {:?}",
        header(t.response(), "cache-control")
    );
}
