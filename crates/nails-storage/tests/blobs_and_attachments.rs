use std::collections::BTreeMap;
use std::path::Path;
use std::sync::OnceLock;

use nails::Application;
use nails::migration::Migration;
use nails::prelude::*;
use nails::storage::StorageError;
use nails::testing::{assert_enqueued_jobs, assert_queries_count, perform_enqueued_jobs, setup};
use nails_storage::prelude::*;
use nails_storage::{AnalyzeMode, AttachmentDependent, AttachmentMacro, CreateBlobOptions, DirectUploadBlobOptions, FixtureSet, StorageConfig};

#[nails::model]
#[has_one_attached(avatar)]
#[has_one_attached(cover, dependent = purge)]
#[has_one_attached(badge, dependent = none)]
#[has_one_attached(secret_doc, service = "secondary")]
#[has_one_attached(routed_file, service_fn = pick_service)]
#[has_one_attached(eager_photo, analyze = immediately)]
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
            nails_storage::install_with(s, |cfg: &mut StorageConfig| {
                let next = std::mem::take(cfg)
                    .add_disk_service("test", app_root().path().join("primary"), false)
                    .add_disk_service("secondary", app_root().path().join("secondary"), false)
                    .service("test");
                *cfg = next;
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
        DirectUploadBlobOptions::new("notes.txt", 5, nails_storage::checksum::md5_base64(b"hello")).content_type("text/plain").metadata(meta),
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
    assert_eq!(reflections.len(), 7);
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

    // FixtureSet helper creates and uploads a blob cleanly
    let fx_path = app_root().path().join("sample.txt");
    std::fs::write(&fx_path, b"fixture payload").unwrap();
    let fx_blob = FixtureSet::blob(&fx_path, Some("text/plain"), None).unwrap();
    assert_eq!(fx_blob.download().unwrap(), b"fixture payload");
}
