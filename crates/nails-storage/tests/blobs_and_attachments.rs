use std::collections::BTreeMap;
use std::path::Path;
use std::sync::OnceLock;

use nails::Application;
use nails::migration::Migration;
use nails::prelude::*;
use nails::storage::StorageError;
use nails::testing::{assert_enqueued_jobs, assert_queries_count, perform_enqueued_jobs, setup};
use nails_storage::prelude::*;
use nails_storage::{AnalyzeMode, AttachmentDependent, AttachmentMacro, CreateBlobOptions, DirectUploadBlobOptions, FixtureSet};

#[nails::model]
#[has_one_attached(avatar)]
#[has_one_attached(cover, dependent = purge)]
#[has_one_attached(badge, dependent = none)]
#[has_one_attached(secret_doc, service = "secondary")]
#[has_one_attached(routed_file, service_fn = pick_service)]
#[has_one_attached(eager_photo, analyze = immediately)]
#[has_one_attached(strict_badge, strict_loading)]
#[has_many_attached(highlights)]
#[derive(Debug, Clone, Default)]
struct User {
    pub id: i64,
    pub name: String,
    pub region: String,
    pub created_at: DateTime,
    pub updated_at: DateTime,
}

impl Validations for User {
    fn validate(&self, errors: &mut Errors) {
        errors.validates_presence_of("name", &self.name);
    }
}

impl User {
    fn pick_service(&self) -> Option<String> {
        if self.region == "eu" { Some("secondary".into()) } else { None }
    }
}

#[nails::model]
#[has_one_attached(doc, dependent = purge)]
#[derive(Debug, Clone, Default)]
#[allow(dead_code)]
struct UntouchedArchive {
    pub id: i64,
    pub created_at: DateTime,
    pub updated_at: DateTime,
}

impl Validations for UntouchedArchive {}

fn app_root() -> &'static tempfile::TempDir {
    static DIR: OnceLock<tempfile::TempDir> = OnceLock::new();
    DIR.get_or_init(|| {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir_all(dir.path().join("primary")).unwrap();
        std::fs::create_dir_all(dir.path().join("secondary")).unwrap();
        dir
    })
}

fn application() -> Application {
    Application::new("storage_blobs_test")
        .migrations(vec![Migration::new("20260101000001", "create_users", |m| {
            m.create_table("users", |t| {
                t.string("name").not_null();
                t.string("region").default("us");
                t.timestamps();
            });
        })])
        .storage(|s| {
            nails_storage::install_with(s, |cfg| {
                cfg.add_disk_service("test", app_root().path().join("primary"), false)
                    .add_disk_service("secondary", app_root().path().join("secondary"), false)
                    .service("test")
            });
        })
}

fn make_png(width: u32, height: u32) -> Vec<u8> {
    let img = image::RgbaImage::from_pixel(width, height, image::Rgba([20, 120, 220, 255]));
    let mut out = std::io::Cursor::new(Vec::new());
    image::DynamicImage::ImageRgba8(img).write_to(&mut out, image::ImageFormat::Png).expect("encode png");
    out.into_inner()
}

// Rails: ActiveStorage::Blob.create_and_upload!, #signed_id, .find_signed!, #download, #open, #purge
// https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Blob.html
#[test]
fn blob_lifecycle_signed_id_open_and_unattached() {
    let _db = setup(application);

    let png = make_png(24, 12);
    let blob = Blob::create_and_upload(&png, CreateBlobOptions::new("avatar.png")).unwrap();
    assert!(blob.is_persisted());
    assert_eq!(blob.filename, "avatar.png");
    assert_eq!(blob.content_type.as_deref(), Some("image/png"));
    assert_eq!(blob.byte_size, i64::try_from(png.len()).unwrap());
    assert!(blob.checksum.is_some());
    assert!(blob.is_identified());
    assert!(!blob.is_analyzed());
    assert!(blob.is_image());
    assert!(blob.is_variable());
    assert_eq!(blob.download().unwrap(), png);

    // signed_id roundtrip and tamper rejection
    let sid = blob.signed_id(None, None, None).unwrap();
    let found = Blob::find_signed_bang(&sid, None).unwrap();
    assert_eq!(found.id, blob.id);
    assert!(Blob::find_signed("not-a-valid-token", None).unwrap().is_none());
    let err = Blob::find_signed_bang("not-a-valid-token", None).unwrap_err();
    assert!(matches!(err, Error::Storage(StorageError::InvalidSignature(_))));

    // open downloads to a tempfile with validated extension
    let (opened_bytes, ext) = blob
        .open(None, |path| {
            let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("").to_string();
            Ok((std::fs::read(path)?, ext))
        })
        .unwrap();
    assert_eq!(opened_bytes, png);
    assert_eq!(ext, "png");

    // Unattached scope includes this blob until attached
    let unattached = Blob::unattached().load().unwrap();
    assert!(unattached.iter().any(|b| b.id == blob.id));

    // Purge deletes DB row and service file
    let key = blob.key.clone();
    let svc = blob.service().unwrap();
    assert!(svc.exists(&key).unwrap());
    blob.purge().unwrap();
    assert!(!svc.exists(&key).unwrap());
    assert!(Blob::find_by_key(&key).unwrap().is_none());
}

// Rails: ActiveStorage::Blob.create_before_direct_upload! protected metadata filtering
// https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Blob.html#method-c-create_before_direct_upload-21
#[test]
fn direct_upload_filters_protected_metadata_and_compose_merges_blobs() {
    let _db = setup(application);

    let mut meta = BTreeMap::new();
    meta.insert("identified".into(), serde_json::json!(true));
    meta.insert("analyzed".into(), serde_json::json!(true));
    meta.insert("composed".into(), serde_json::json!(true));
    meta.insert("custom".into(), serde_json::json!({ "author": "alice" }));

    let blob = Blob::create_before_direct_upload(
        DirectUploadBlobOptions::new("notes.txt", 5, nails_storage::media::md5_base64(b"hello")).content_type("text/plain").metadata(meta),
    )
    .unwrap();
    assert!(!blob.is_identified(), "protected metadata keys must be stripped");
    assert!(!blob.is_analyzed());
    assert!(!blob.is_composed());
    assert_eq!(blob.custom_metadata().get("author").map(String::as_str), Some("alice"));

    // Compose two blobs into one without a checksum
    let b1 = Blob::create_and_upload(b"Hello, ", CreateBlobOptions::new("part1.txt")).unwrap();
    let b2 = Blob::create_and_upload(b"Nails!", CreateBlobOptions::new("part2.txt")).unwrap();
    let composed = Blob::compose(&[b1, b2], "joined.txt", None, Some("text/plain".into()), None).unwrap();
    assert!(composed.is_composed());
    assert!(composed.checksum.is_none());
    assert_eq!(composed.byte_size, 13);
    assert_eq!(composed.download().unwrap(), b"Hello, Nails!");
}

// Rails: ActiveStorage::Blob::Servable#forced_disposition_for_serving, #content_type_for_serving
// https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Blob/Servable.html
#[test]
fn servable_forces_binary_and_attachment_for_xss_types_and_unsafe_tempfile_extensions() {
    let _db = setup(application);

    let html =
        Blob::create_and_upload(b"<html><script>alert(1)</script></html>", CreateBlobOptions::new("evil.html").content_type("text/html").identify(false))
            .unwrap();
    assert!(html.forcibly_serve_as_binary());
    assert_eq!(html.content_type_for_serving(), "application/octet-stream");
    assert_eq!(html.forced_disposition_for_serving(), Some(Disposition::Attachment));

    let svg = Blob::create_and_upload(b"<svg onload='alert(1)'/>", CreateBlobOptions::new("icon.svg").content_type("image/svg+xml").identify(false)).unwrap();
    assert_eq!(svg.forced_disposition_for_serving(), Some(Disposition::Attachment));

    // A PNG uploaded with a spoofed `.avs` extension must not pass `.avs` to tempfile
    let png = make_png(8, 8);
    let spoofed = Blob::create_and_upload(&png, CreateBlobOptions::new("trick.avs")).unwrap();
    assert_eq!(spoofed.content_type.as_deref(), Some("image/png"));
    let ext = spoofed.open(None, |p: &Path| Ok(p.extension().and_then(|e| e.to_str()).unwrap_or("").to_string())).unwrap();
    assert_eq!(ext, "", "mismatched extension must be stripped from tempfile");
}

// Rails: ActiveStorage::Attached::Model#has_one_attached, #has_many_attached, dependent, service, service_fn, analyze
// https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Attached/Model.html
#[test]
fn has_one_and_has_many_attached_lifecycle_dependent_and_services() {
    let _db = setup(application);

    let mut user = User { name: "Ada".into(), region: "eu".into(), ..User::default() };
    user.save().unwrap();

    // has_one_attached attach + read + download
    let png = make_png(16, 16);
    user.avatar().attach(Attachable::new(png.clone(), "ada.png")).unwrap();
    assert!(user.avatar_ref().is_attached().unwrap());
    assert_eq!(user.avatar_ref().download().unwrap(), png);
    let avatar_blob = user.avatar_blob().unwrap().expect("blob");
    assert_eq!(avatar_blob.service_name, "test");

    // Blob cannot be destroyed directly while still attached (InvalidForeignKey)
    let fk_err = avatar_blob.destroy().unwrap_err();
    assert!(matches!(fk_err, Error::InvalidForeignKey(_)));

    // Static service = "secondary"
    user.secret_doc().attach(Attachable::new(b"top secret".to_vec(), "secret.txt")).unwrap();
    let secret_blob = user.secret_doc_blob().unwrap().expect("secret blob");
    assert_eq!(secret_blob.service_name, "secondary");
    assert_eq!(secret_blob.download().unwrap(), b"top secret");

    // Dynamic service_fn = pick_service (region == "eu" -> "secondary")
    user.routed_file().attach(Attachable::new(b"eu-data".to_vec(), "eu.txt")).unwrap();
    let routed_blob = user.routed_file_blob().unwrap().expect("routed blob");
    assert_eq!(routed_blob.service_name, "secondary");

    // Immediate analysis (`analyze = immediately`) populates width/height before save
    let mut fresh = User { name: "Grace".into(), region: "us".into(), ..User::default() };
    fresh.set_eager_photo(Attachable::new(make_png(30, 20), "grace.png"));
    fresh.save().unwrap();
    let eager_blob = fresh.eager_photo_blob().unwrap().expect("eager blob");
    assert!(eager_blob.is_analyzed());
    assert_eq!(eager_blob.metadata_map().get("width").and_then(serde_json::Value::as_u64), Some(30));
    assert_eq!(eager_blob.metadata_map().get("height").and_then(serde_json::Value::as_u64), Some(20));

    // has_many_attached: attach appends, detach keeps blobs
    user.highlights().attach([Attachable::new(b"one".to_vec(), "1.txt"), Attachable::new(b"two".to_vec(), "2.txt")]).unwrap();
    assert_eq!(user.highlights_blobs().unwrap().len(), 2);

    user.highlights().attach([Attachable::new(b"three".to_vec(), "3.txt")]).unwrap();
    assert_eq!(user.highlights_blobs().unwrap().len(), 3);

    let first_blob = user.highlights_blobs().unwrap()[0].clone();
    user.highlights().detach().unwrap();
    assert!(!user.highlights_ref().is_attached().unwrap());
    assert!(Blob::find_by("id", first_blob.id).unwrap().is_some(), "detach leaves blobs intact");

    // dependent = purge vs dependent = none vs dependent = purge_later
    user.cover().attach(Attachable::new(b"cover".to_vec(), "cover.txt")).unwrap();
    user.badge().attach(Attachable::new(b"badge".to_vec(), "badge.txt")).unwrap();
    let cover_key = user.cover_blob().unwrap().unwrap().key;
    let badge_key = user.badge_blob().unwrap().unwrap().key;
    let avatar_key = avatar_blob.key.clone();

    // Clear earlier AnalyzeJobs so we assert the exact PurgeJob enqueued by destroy()
    perform_enqueued_jobs();
    assert_enqueued_jobs(3, || {
        user.destroy().unwrap();
    });

    // dependent = purge deletes immediately
    assert!(Blob::find_by_key(&cover_key).unwrap().is_none());
    // dependent = none keeps the blob
    assert!(Blob::find_by_key(&badge_key).unwrap().is_some());
    // dependent = purge_later enqueues PurgeJob; performing it deletes blob
    assert!(Blob::find_by_key(&avatar_key).unwrap().is_some());
    perform_enqueued_jobs();
    assert!(Blob::find_by_key(&avatar_key).unwrap().is_none());
}

// Rails: ActiveStorage::Attached::Model rollback preserves changes and does not upload
// https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Attached/Model.html
#[test]
fn failed_validation_and_rolled_back_transaction_do_not_upload() {
    let _db = setup(application);

    // Invalid user (blank name): save fails, nothing uploaded
    let mut invalid = User { name: String::new(), region: "us".into(), ..User::default() };
    invalid.set_avatar(Attachable::new(b"nope".to_vec(), "nope.txt"));
    let count_before = Blob::count().unwrap();
    assert!(invalid.save().is_err());
    assert_eq!(Blob::count().unwrap(), count_before);

    // Valid user inside a rolled-back transaction: blob row rolled back & upload never runs
    let mut user = User { name: "Rollback".into(), region: "us".into(), ..User::default() };
    let key_probe = "rollback-unique-key-12345";
    user.set_avatar(Attachable::new(b"rolled back".to_vec(), "rb.txt").key(key_probe));
    let tx_res: Result<()> = nails::transaction(|| {
        user.save()?;
        Err(Error::Other("abort".into()))
    });
    assert!(tx_res.is_err());
    assert!(Blob::find_by_key(key_probe).unwrap().is_none());
    let svc = nails_storage::default_service().unwrap();
    assert!(!svc.exists(key_probe).unwrap(), "after_commit upload must not run on rollback");
}

// Rails: ActiveStorage::Attached::Model.with_attached_*, ActiveStorage::Reflection
// https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Reflection/ClassMethods.html
#[test]
fn with_attached_avoids_n_plus_1_and_reflections_expose_metadata() {
    let _db = setup(application);

    let reflections = User::reflect_on_all_attachments();
    assert_eq!(reflections.len(), 8);
    let cover_refl = User::reflect_on_attachment("cover").expect("cover reflection");
    assert_eq!(cover_refl.macro_kind, AttachmentMacro::HasOneAttached);
    assert_eq!(cover_refl.dependent, AttachmentDependent::Purge);
    let eager_refl = User::reflect_on_attachment("eager_photo").expect("eager_photo reflection");
    assert_eq!(eager_refl.analyze, Some(AnalyzeMode::Immediately));
    let highlights_refl = User::reflect_on_attachment("highlights").expect("highlights reflection");
    assert_eq!(highlights_refl.macro_kind, AttachmentMacro::HasManyAttached);

    for i in 0..4 {
        let mut u = User { name: format!("User {i}"), region: "us".into(), ..User::default() };
        u.set_avatar(Attachable::new(format!("img-{i}").into_bytes(), format!("u{i}.txt")));
        u.save().unwrap();
    }

    // Loading 4 users with `with_attached_avatar` runs exactly 3 queries (users, attachments, blobs), not N+1
    let loaded = assert_queries_count(3, || User::with_attached_avatar().load_included().unwrap());
    assert_eq!(loaded.len(), 4);
    let serialized = serde_json::to_value(&loaded[0]).unwrap();
    assert!(serialized.get("avatar").is_some());

    // Resolving view helper URLs for all 4 preloaded users must run 0 additional DB queries
    let backend = nails::storage::active_backend().expect("storage backend");
    let paths: Vec<String> = assert_queries_count(0, || {
        loaded
            .iter()
            .map(|u| {
                let val = minijinja::Value::from_serialize(u);
                let avatar = val.get_attr("avatar").unwrap();
                backend.resolve_view_path(&avatar, nails::storage::StorageRouteMode::Default, None, None).unwrap().unwrap()
            })
            .collect()
    });
    assert_eq!(paths.len(), 4);
    assert!(paths.iter().all(|p| p.starts_with("/rails/active_storage/blobs/redirect/")));

    // FixtureSet helper creates and uploads a blob cleanly
    let fx_path = app_root().path().join("sample.txt");
    std::fs::write(&fx_path, b"fixture payload").unwrap();
    let fx_blob = FixtureSet::blob(&fx_path, Some("text/plain"), None).unwrap();
    assert_eq!(fx_blob.download().unwrap(), b"fixture payload");
}

#[test]
fn regression_strict_loading_pending_appends_key_reservation_shared_purge_and_direct_upload_analysis() {
    let _db = setup(application);

    // 1. Repeated attach() on an unsaved model keeps all pending items and readers see them
    let mut unsaved = User { name: "Unsaved".into(), region: "us".into(), ..User::default() };
    unsaved.highlights().attach([Attachable::new(b"first".to_vec(), "a.txt")]).unwrap();
    unsaved.highlights().attach([Attachable::new(b"second".to_vec(), "b.txt")]).unwrap();
    assert_eq!(unsaved.highlights_ref().count().unwrap(), 2);
    assert_eq!(unsaved.highlights_ref().blobs().unwrap().len(), 2);
    unsaved.save().unwrap();
    assert_eq!(unsaved.highlights_ref().count().unwrap(), 2);
    let names: Vec<String> = unsaved.highlights_ref().blobs().unwrap().into_iter().map(|b| b.filename).collect();
    assert_eq!(names, vec!["a.txt", "b.txt"]);

    // 2. Duplicate custom key in create_and_upload fails without overwriting existing object
    let orig = Blob::create_and_upload(b"original-bytes", CreateBlobOptions::new("orig.txt").key("reserved-key-1")).unwrap();
    let dup = Blob::create_and_upload(b"corrupted-bytes", CreateBlobOptions::new("dup.txt").key("reserved-key-1"));
    assert!(dup.is_err());
    assert_eq!(orig.download().unwrap(), b"original-bytes");

    // 3. strict_loading rejects lazy reads on persisted models while preloading works
    let mut strict_user = User { name: "Strict".into(), region: "us".into(), ..User::default() };
    strict_user.set_strict_badge(Attachable::new(b"badge".to_vec(), "badge.txt"));
    strict_user.save().unwrap();
    let reloaded = User::find(strict_user.id).unwrap();
    let err = reloaded.strict_badge_ref().blob().unwrap_err();
    assert!(matches!(err, Error::Storage(StorageError::StrictLoadingViolation(_))));
    let preloaded = User::with_attached_strict_badge().where_eq("id", strict_user.id).load_included().unwrap();
    assert_eq!(preloaded.len(), 1);
    assert_eq!(serde_json::to_value(&preloaded[0]).unwrap()["strict_badge"]["blob"]["filename"], "badge.txt");

    // 4. Shared blob purge preserves variants when another attachment still references it
    let mut png = Vec::new();
    image::DynamicImage::ImageRgba8(image::RgbaImage::from_pixel(20, 20, image::Rgba([10, 20, 30, 255])))
        .write_to(&mut std::io::Cursor::new(&mut png), image::ImageFormat::Png)
        .unwrap();
    let shared_blob = Blob::create_and_upload(&png, CreateBlobOptions::new("shared.png").content_type("image/png")).unwrap();
    let var = shared_blob.variant(Transformations::new().resize_to_limit(10, 10)).unwrap().processed().unwrap();
    assert!(var.is_processed().unwrap());

    let mut owner_a = User { name: "OwnerA".into(), region: "us".into(), ..User::default() };
    owner_a.set_avatar(shared_blob.clone());
    owner_a.save().unwrap();
    let mut owner_b = User { name: "OwnerB".into(), region: "us".into(), ..User::default() };
    owner_b.set_avatar(shared_blob.clone());
    owner_b.save().unwrap();

    owner_a.destroy().unwrap();
    perform_enqueued_jobs();
    assert!(Blob::find_by("id", shared_blob.id).unwrap().is_some(), "shared blob must survive");
    assert!(var.is_processed().unwrap(), "shared blob variant must not be deleted while owner_b still attaches it");
    assert_eq!(owner_b.avatar_ref().download().unwrap(), png);

    // 5. Signed direct-upload blob persists identification and immediate analysis on attach
    let checksum = nails_storage::media::md5_base64(&png);
    let direct_blob = Blob::create_before_direct_upload(
        DirectUploadBlobOptions::new("direct.bin", i64::try_from(png.len()).unwrap(), &checksum).content_type("application/octet-stream"),
    )
    .unwrap();
    direct_blob.upload_without_unfurling(&png).unwrap();
    let signed = direct_blob.signed_id(None, None, None).unwrap();

    let mut eager_user = User { name: "EagerDirect".into(), region: "us".into(), ..User::default() };
    eager_user.set_eager_photo(signed);
    eager_user.save().unwrap();
    let persisted = Blob::find(direct_blob.id).unwrap();
    assert_eq!(persisted.content_type.as_deref(), Some("image/png"));
    assert!(persisted.is_identified());
    assert!(persisted.is_analyzed());
    assert_eq!(persisted.metadata_map().get("width").and_then(serde_json::Value::as_u64), Some(20));

    // 6. Post-commit upload failure surfaces Err from save(), keeps retryable state, and succeeds on retry
    struct FlakyService {
        fail: std::sync::atomic::AtomicBool,
        inner: nails_storage::DiskService,
    }
    impl nails_storage::Service for FlakyService {
        fn name(&self) -> &str {
            "flaky"
        }
        fn service_type(&self) -> &'static str {
            "Flaky"
        }
        fn upload(&self, key: &str, bytes: &[u8], opts: &nails_storage::UploadOptions) -> Result<()> {
            if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(Error::Storage(StorageError::Error("transient storage outage".into())));
            }
            self.inner.upload(key, bytes, opts)
        }
        fn download(&self, key: &str) -> Result<Vec<u8>> {
            self.inner.download(key)
        }
        fn download_chunk(&self, key: &str, range: std::ops::Range<u64>) -> Result<Vec<u8>> {
            self.inner.download_chunk(key, range)
        }
        fn delete(&self, key: &str) -> Result<()> {
            self.inner.delete(key)
        }
        fn delete_prefixed(&self, prefix: &str) -> Result<()> {
            self.inner.delete_prefixed(prefix)
        }
        fn exists(&self, key: &str) -> Result<bool> {
            self.inner.exists(key)
        }
        fn url(&self, key: &str, opts: &nails_storage::UrlOptions) -> Result<String> {
            self.inner.url(key, opts)
        }
        fn url_for_direct_upload(&self, key: &str, opts: &nails_storage::DirectUploadOptions) -> Result<String> {
            self.inner.url_for_direct_upload(key, opts)
        }
    }
    let flaky_dir = tempfile::tempdir().unwrap();
    let flaky = std::sync::Arc::new(FlakyService {
        fail: std::sync::atomic::AtomicBool::new(true),
        inner: nails_storage::DiskService::new("flaky", flaky_dir.path(), false),
    });
    nails_storage::registry().register("flaky", flaky.clone());

    let mut flaky_user = User { name: "Flaky".into(), region: "us".into(), ..User::default() };
    flaky_user.set_avatar(Attachable::new(b"retry-me".to_vec(), "retry.txt").service_name("flaky"));
    assert!(flaky_user.save().is_err(), "post-commit upload failure must propagate from save()");
    assert!(flaky_user.has_pending_attachment_changes(), "failed upload must remain pending for retry");
    flaky.fail.store(false, std::sync::atomic::Ordering::SeqCst);
    flaky_user.save().unwrap();
    assert!(!flaky_user.has_pending_attachment_changes());
    assert_eq!(flaky_user.avatar_ref().download().unwrap(), b"retry-me");

    // 6b. Multi-file partial upload failure: failing file 1 does not skip file 2, and retrying uploads only file 1
    struct FailFirstKeyService {
        fail_key: std::sync::Mutex<Option<String>>,
        inner: nails_storage::DiskService,
    }
    impl nails_storage::Service for FailFirstKeyService {
        fn name(&self) -> &str {
            "partial_flaky"
        }
        fn service_type(&self) -> &'static str {
            "PartialFlaky"
        }
        fn upload(&self, key: &str, bytes: &[u8], opts: &nails_storage::UploadOptions) -> Result<()> {
            if self.fail_key.lock().unwrap().as_deref() == Some(key) {
                return Err(Error::Storage(StorageError::Error("file 1 transient failure".into())));
            }
            self.inner.upload(key, bytes, opts)
        }
        fn download(&self, key: &str) -> Result<Vec<u8>> {
            self.inner.download(key)
        }
        fn download_chunk(&self, key: &str, range: std::ops::Range<u64>) -> Result<Vec<u8>> {
            self.inner.download_chunk(key, range)
        }
        fn delete(&self, key: &str) -> Result<()> {
            self.inner.delete(key)
        }
        fn delete_prefixed(&self, prefix: &str) -> Result<()> {
            self.inner.delete_prefixed(prefix)
        }
        fn exists(&self, key: &str) -> Result<bool> {
            self.inner.exists(key)
        }
        fn url(&self, key: &str, opts: &nails_storage::UrlOptions) -> Result<String> {
            self.inner.url(key, opts)
        }
        fn url_for_direct_upload(&self, key: &str, opts: &nails_storage::DirectUploadOptions) -> Result<String> {
            self.inner.url_for_direct_upload(key, opts)
        }
    }
    let partial_dir = tempfile::tempdir().unwrap();
    let partial_svc = std::sync::Arc::new(FailFirstKeyService {
        fail_key: std::sync::Mutex::new(Some("partial-key-1".into())),
        inner: nails_storage::DiskService::new("partial_flaky", partial_dir.path(), false),
    });
    nails_storage::registry().register("partial_flaky", partial_svc.clone());

    let mut batch_user = User { name: "Batch".into(), region: "us".into(), ..User::default() };
    batch_user.set_highlights([
        Attachable::new(b"one".to_vec(), "one.txt").key("partial-key-1").service_name("partial_flaky"),
        Attachable::new(b"two".to_vec(), "two.txt").key("partial-key-2").service_name("partial_flaky"),
    ]);
    assert!(batch_user.save().is_err(), "partial upload failure must propagate");
    // File 2 succeeded independently despite file 1 failing
    assert!(partial_svc.exists("partial-key-2").unwrap());
    assert!(!partial_svc.exists("partial-key-1").unwrap());
    // Retrying while file 1 is still failing must preserve the already-uploaded sibling state
    assert!(batch_user.save().is_err(), "second retry while service is still down must propagate");
    assert!(partial_svc.exists("partial-key-2").unwrap());
    assert!(!partial_svc.exists("partial-key-1").unwrap());
    // Clearing the outage and retrying a third save() uploads file 1 without duplicating attachments
    *partial_svc.fail_key.lock().unwrap() = None;
    batch_user.save().unwrap();
    assert!(partial_svc.exists("partial-key-1").unwrap());
    assert!(partial_svc.exists("partial-key-2").unwrap());
    assert_eq!(batch_user.highlights_ref().count().unwrap(), 2);
    let mut contents: Vec<Vec<u8>> = batch_user.highlights_ref().blobs().unwrap().into_iter().map(|b| b.download().unwrap()).collect();
    contents.sort();
    assert_eq!(contents, vec![b"one".to_vec(), b"two".to_vec()]);

    // 7. Schema migration runs idempotently after boot-time ensure_tables()
    nails::migration::apply_schema(nails_storage::schema::define_schema).unwrap();

    // 8. detach() / purge() clears staged pending changes so save() does not re-attach them
    let mut staged = User { name: "Staged".into(), region: "us".into(), ..User::default() };
    staged.save().unwrap();
    staged.set_avatar(Attachable::new(b"unsaved".to_vec(), "unsaved.txt"));
    assert!(staged.avatar_ref().is_attached().unwrap());
    staged.avatar().detach().unwrap();
    assert!(!staged.avatar_ref().is_attached().unwrap(), "detach() must clear staged pending change");
    staged.save().unwrap();
    assert!(!staged.avatar_ref().is_attached().unwrap(), "save() after detach() must not persist cleared pending change");

    // 9. Models with #[has_one_attached] auto-register reflections at startup via `inventory`
    //    even when never constructed or referenced in-process
    let untouched = nails_storage::lookup_reflection("UntouchedArchive", "doc").expect("auto-registered reflection");
    assert_eq!(untouched.dependent, AttachmentDependent::Purge);

    // 10. Blob::purge() inside an outer transaction waits until commit to delete from storage,
    //     so rolling back the transaction leaves the file intact and downloadable.
    let rollback_blob = Blob::create_and_upload(b"keep me on rollback", CreateBlobOptions::new("rollback.txt")).unwrap();
    let rollback_res: Result<()> = nails::transaction(|| {
        rollback_blob.purge()?;
        Err(Error::Other("force rollback".into()))
    });
    assert!(rollback_res.is_err());
    let reloaded = Blob::find(rollback_blob.id).unwrap();
    assert_eq!(reloaded.download().unwrap(), b"keep me on rollback");

    // Committing the outer transaction deletes the file once the commit completes.
    nails::transaction(|| {
        reloaded.purge()?;
        Ok(())
    })
    .unwrap();
    assert!(Blob::find_by("id", rollback_blob.id).unwrap().is_none());
    assert!(matches!(reloaded.download(), Err(Error::Storage(StorageError::FileNotFound(_)))));
}
