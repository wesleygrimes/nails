use std::io::Cursor;
use std::sync::{Arc, Mutex, OnceLock};

use nails::Application;
use nails::migration::Migration;
use nails::prelude::*;
use nails::storage::StorageError;
use nails::testing::{perform_enqueued_jobs, setup};
use nails_storage::prelude::*;
use nails_storage::processing::{Analyzer, ImageAnalyzer, Previewer};
use nails_storage::{AttachableInput, CreateBlobOptions, ProcessMode, StorageConfig, Transformations, VariantProcessor, VariantRecord, configure};

static TEST_LOCK: Mutex<()> = Mutex::new(());

#[nails::model]
#[has_one_attached(
    photo,
    variant(thumb, resize_to_limit = [50, 50], process = immediately),
    variant(small, resize_to_fit = [80, 80], process = later),
    variant(lazy_gray, grayscale = true, format = "jpeg", process = lazily)
)]
#[derive(Debug, Clone, Default)]
struct Post {
    pub id: i64,
    pub title: String,
    pub created_at: DateTime,
    pub updated_at: DateTime,
}

impl Validations for Post {}

struct StubPdfPreviewer;

impl Previewer for StubPdfPreviewer {
    fn accept(&self, blob: &Blob) -> bool {
        blob.content_type.as_deref() == Some("application/pdf")
    }

    fn preview(&self, _blob: &Blob, service_name: Option<&str>) -> Result<AttachableInput> {
        // Synthesize a 40x20 PNG as the rendered first-page preview image.
        let img = image::RgbaImage::from_pixel(40, 20, image::Rgba([200, 50, 50, 255]));
        let mut out = Cursor::new(Vec::new());
        image::DynamicImage::ImageRgba8(img).write_to(&mut out, image::ImageFormat::Png).unwrap();
        let mut att = Attachable::new(out.into_inner(), "preview.png").content_type("image/png");
        if let Some(svc) = service_name {
            att = att.service_name(svc);
        }
        Ok(AttachableInput::Attachable(att))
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

fn application() -> Application {
    Application::new("storage_variants_test")
        .migrations(vec![Migration::new("20260101000001", "create_posts", |m| {
            m.create_table("posts", |t| {
                t.string("title").not_null();
                t.timestamps();
            });
        })])
        .storage(|s| {
            nails_storage::install_with(s, |cfg: &mut StorageConfig| {
                let mut next = std::mem::take(cfg).add_disk_service("test", app_root().path().join("storage"), false).service("test");
                next.previewers.insert(0, Arc::new(StubPdfPreviewer));
                *cfg = next;
            });
        })
}

fn make_png(width: u32, height: u32) -> Vec<u8> {
    let img = image::RgbaImage::from_fn(width, height, |x, y| {
        #[allow(clippy::cast_possible_truncation)]
        image::Rgba([(x % 256) as u8, (y % 256) as u8, 128, 255])
    });
    let mut out = Cursor::new(Vec::new());
    image::DynamicImage::ImageRgba8(img).write_to(&mut out, image::ImageFormat::Png).expect("encode png");
    out.into_inner()
}

fn make_jpeg_with_exif_orientation(width: u32, height: u32, orientation: u16) -> Vec<u8> {
    let img = image::RgbImage::from_pixel(width, height, image::Rgb([10, 200, 30]));
    let mut buf = Cursor::new(Vec::new());
    image::DynamicImage::ImageRgb8(img).write_to(&mut buf, image::ImageFormat::Jpeg).expect("encode jpeg");
    let jpeg = buf.into_inner();
    // Insert a minimal big-endian EXIF APP1 segment right after SOI (FF D8).
    let mut exif = Vec::new();
    exif.extend_from_slice(b"Exif\0\0");
    exif.extend_from_slice(b"MM"); // big-endian TIFF
    exif.extend_from_slice(&42u16.to_be_bytes());
    exif.extend_from_slice(&8u32.to_be_bytes()); // IFD0 offset
    exif.extend_from_slice(&1u16.to_be_bytes()); // 1 IFD entry
    exif.extend_from_slice(&0x0112u16.to_be_bytes()); // Orientation tag
    exif.extend_from_slice(&3u16.to_be_bytes()); // SHORT
    exif.extend_from_slice(&1u32.to_be_bytes()); // count = 1
    exif.extend_from_slice(&orientation.to_be_bytes());
    exif.extend_from_slice(&0u16.to_be_bytes());
    exif.extend_from_slice(&0u32.to_be_bytes()); // next IFD = 0

    let seg_len = u16::try_from(exif.len() + 2).unwrap();
    let mut out = Vec::with_capacity(jpeg.len() + exif.len() + 4);
    out.extend_from_slice(&jpeg[..2]); // SOI
    out.extend_from_slice(&[0xFF, 0xE1]); // APP1
    out.extend_from_slice(&seg_len.to_be_bytes());
    out.extend_from_slice(&exif);
    out.extend_from_slice(&jpeg[2..]);
    out
}

// Rails: ActiveStorage::Analyzer::ImageAnalyzer#metadata (width, height, EXIF rotation swap)
// https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Analyzer/ImageAnalyzer.html
#[test]
fn image_analyzer_extracts_dimensions_and_swaps_rotated_exif() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let _db = setup(application);

    let mut png_blob = Blob::create_and_upload(&make_png(120, 60), CreateBlobOptions::new("banner.png")).unwrap();
    assert!(ImageAnalyzer.accept(&png_blob));
    png_blob.analyze().unwrap();
    assert!(png_blob.is_analyzed());
    let meta = png_blob.metadata_map();
    assert_eq!(meta.get("width").and_then(serde_json::Value::as_u64), Some(120));
    assert_eq!(meta.get("height").and_then(serde_json::Value::as_u64), Some(60));

    // EXIF orientation 6 (90 deg clockwise) swaps width and height
    let rotated_jpeg = make_jpeg_with_exif_orientation(100, 40, 6);
    let mut rot_blob = Blob::create_and_upload(&rotated_jpeg, CreateBlobOptions::new("portrait.jpg")).unwrap();
    rot_blob.analyze().unwrap();
    let rmeta = rot_blob.metadata_map();
    assert_eq!(rmeta.get("width").and_then(serde_json::Value::as_u64), Some(40));
    assert_eq!(rmeta.get("height").and_then(serde_json::Value::as_u64), Some(100));
}

// Rails: ActiveStorage::VariantWithRecord, ActiveStorage::Variant, ActiveStorage::Transformers
// https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/VariantWithRecord.html
#[test]
fn pure_rust_image_transformer_variants_tracked_and_untracked() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let _db = setup(application);

    let blob = Blob::create_and_upload(&make_png(200, 100), CreateBlobOptions::new("photo.png")).unwrap();

    // resize_to_limit preserves aspect ratio (200x100 -> 100x50)
    let v1 = blob.variant(Transformations::new().resize_to_limit(100, 100)).unwrap().processed().unwrap();
    let v1_bytes = v1.download().unwrap();
    let img1 = image::load_from_memory(&v1_bytes).unwrap();
    assert_eq!((img1.width(), img1.height()), (100, 50));
    // Tracked variant created an ActiveStorage::VariantRecord row
    assert_eq!(VariantRecord::where_eq("blob_id", blob.id).count().unwrap(), 1);

    // resize_to_fill crops to exact target dimensions + format conversion to JPEG
    let v2 = blob.variant(Transformations::new().resize_to_fill(60, 60).grayscale().format("jpeg")).unwrap().processed().unwrap();
    let v2_bytes = v2.download().unwrap();
    assert_eq!(&v2_bytes[..2], &[0xFF, 0xD8], "output should be JPEG");
    let img2 = image::load_from_memory(&v2_bytes).unwrap();
    assert_eq!((img2.width(), img2.height()), (60, 60));

    // resize_and_pad pads to exact dimensions
    let v3 = blob.variant(Transformations::new().resize_and_pad(80, 80)).unwrap().processed().unwrap();
    let img3 = image::load_from_memory(&v3.download().unwrap()).unwrap();
    assert_eq!((img3.width(), img3.height()), (80, 80));

    // rotate(90) swaps dimensions (200x100 -> 100x200)
    let v4 = blob.variant(Transformations::new().rotate(90)).unwrap().processed().unwrap();
    let img4 = image::load_from_memory(&v4.download().unwrap()).unwrap();
    assert_eq!((img4.width(), img4.height()), (100, 200));

    // crop([10, 10, 40, 30]) extracts exact rectangle
    let v5 = blob.variant(Transformations::new().crop(10, 10, 40, 30)).unwrap().processed().unwrap();
    let img5 = image::load_from_memory(&v5.download().unwrap()).unwrap();
    assert_eq!((img5.width(), img5.height()), (40, 30));

    // NullTransformer (`variant_processor = Disabled`) passes original bytes through
    configure(|c| c.variant_processor = VariantProcessor::Disabled);
    let noop = blob.variant(Transformations::new().resize_to_limit(10, 10)).unwrap().processed().unwrap();
    let img_n = image::load_from_memory(&noop.download().unwrap()).unwrap();
    assert_eq!((img_n.width(), img_n.height()), (200, 100));
    configure(|c| c.variant_processor = VariantProcessor::Image);

    // Non-variable blob returns InvariableError
    let txt = Blob::create_and_upload(b"plain text", CreateBlobOptions::new("note.txt")).unwrap();
    let inv = txt.variant(Transformations::new().resize_to_limit(10, 10)).unwrap_err();
    assert!(matches!(inv, Error::Storage(StorageError::Invariable(_))));
}

// Rails: ActiveStorage::Attached::Model named variants (`process: :immediately | :later | :lazily`)
// https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Attached/Model.html
#[test]
fn named_variants_process_immediately_later_and_lazily() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let _db = setup(application);

    let refl = Post::reflect_on_attachment("photo").expect("photo reflection");
    assert_eq!(refl.named_variants["thumb"].process, ProcessMode::Immediately);
    assert_eq!(refl.named_variants["small"].process, ProcessMode::Later);
    assert_eq!(refl.named_variants["lazy_gray"].process, ProcessMode::Lazily);

    let mut post = Post { title: "Gallery".into(), ..Post::default() };
    post.set_photo(Attachable::new(make_png(160, 80), "gallery.png"));
    post.save().unwrap();

    let blob = post.photo_blob().unwrap().expect("photo blob");

    // `thumb` (`process = immediately`) already created a VariantRecord synchronously on save!
    let thumb_digest = post.photo_ref().variant("thumb").unwrap().variation().digest();
    assert!(VariantRecord::where_eq("blob_id", blob.id).where_eq("variation_digest", thumb_digest).exists().unwrap());

    // `small` (`process = later`) is processed when background jobs run
    let small_digest = post.photo_ref().variant("small").unwrap().variation().digest();
    assert!(!VariantRecord::where_eq("blob_id", blob.id).where_eq("variation_digest", &small_digest).exists().unwrap());
    perform_enqueued_jobs();
    assert!(VariantRecord::where_eq("blob_id", blob.id).where_eq("variation_digest", &small_digest).exists().unwrap());

    // Named variant lookup on AttachedOneRef works by name
    let lazy = post.photo_ref().variant("lazy_gray").unwrap().processed().unwrap();
    let lazy_bytes = lazy.download().unwrap();
    assert_eq!(&lazy_bytes[..2], &[0xFF, 0xD8]);
}

// Rails: ActiveStorage::Preview#processed, #image, #variant, UnprocessedError
// https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Preview.html
#[test]
fn preview_pipeline_handles_unprocessed_error_and_transforms_preview_image() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let _db = setup(application);

    let pdf = Blob::create_and_upload(b"%PDF-1.4 sample", CreateBlobOptions::new("doc.pdf").content_type("application/pdf")).unwrap();
    assert!(pdf.is_previewable());
    assert!(pdf.is_representable());

    let preview = pdf.preview(Transformations::new().resize_to_limit(20, 20)).unwrap();
    // Downloading/accessing key before processed() raises ActiveStorage::Preview::UnprocessedError
    let unproc = preview.download().unwrap_err();
    assert!(matches!(unproc, Error::Storage(StorageError::Unprocessed(_))));

    let processed = preview.processed().unwrap();
    let preview_blob = processed.image_blob().unwrap().expect("preview image blob");
    assert_eq!(preview_blob.content_type.as_deref(), Some("image/png"));

    // Downloading the preview returns the resized variant of the rendered preview image (40x20 -> 20x10)
    let bytes = processed.download().unwrap();
    let img = image::load_from_memory(&bytes).unwrap();
    assert_eq!((img.width(), img.height()), (20, 10));
}

#[test]
fn variants_handle_extensionless_images_exif_orientation_and_operation_order() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let _db = setup(application);

    // 1. Extensionless and mismatched-extension PNGs still decode and produce variants
    let png = make_png(200, 100);
    for fname in ["photo", "photo.jpg", "photo.bin"] {
        let blob = Blob::create_and_upload(&png, CreateBlobOptions::new(fname)).unwrap();
        assert_eq!(blob.content_type.as_deref(), Some("image/png"));
        let v = blob.variant(Transformations::new().resize_to_fit(50, 50)).unwrap().processed().unwrap();
        let img = image::load_from_memory(&v.download().unwrap()).unwrap();
        assert_eq!((img.width(), img.height()), (50, 25));
    }

    // 2. EXIF orientation 6 (90° CW): raw 100x40 becomes upright 40x100 before resizing to 50x50 -> 20x50
    let jpeg = make_jpeg_with_exif_orientation(100, 40, 6);
    let rotated_blob = Blob::create_and_upload(&jpeg, CreateBlobOptions::new("phone.jpg").content_type("image/jpeg")).unwrap();
    let upright = rotated_blob.variant(Transformations::new().resize_to_fit(50, 50)).unwrap().processed().unwrap();
    let upright_img = image::load_from_memory(&upright.download().unwrap()).unwrap();
    assert_eq!((upright_img.width(), upright_img.height()), (20, 50));

    // 3. Transformation declaration order is preserved: resize_to_fit(100, 100) -> 100x50, then crop(0, 0, 40, 30) -> 40x30
    let src = Blob::create_and_upload(&png, CreateBlobOptions::new("wide.png").content_type("image/png")).unwrap();
    let ordered = src.variant(Transformations::new().resize_to_fit(100, 100).crop(0, 0, 40, 30)).unwrap().processed().unwrap();
    let ordered_img = image::load_from_memory(&ordered.download().unwrap()).unwrap();
    assert_eq!((ordered_img.width(), ordered_img.height()), (40, 30));

    // 4. Image dimension cap rejects oversized images before decoding into memory
    configure(|c| c.max_image_dimension = 64);
    let err = src.variant(Transformations::new().resize_to_fit(32, 32)).unwrap().processed().unwrap_err();
    assert!(matches!(err, Error::Storage(_)), "oversized image must fail with storage error, got {err:?}");
    configure(|c| c.max_image_dimension = 16_384);
}
