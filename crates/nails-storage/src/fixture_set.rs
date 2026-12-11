//! `ActiveStorage::FixtureSet`: helper for uploading fixture files into a
//! storage service and creating persisted [`Blob`] rows in tests.

use std::path::{Path, PathBuf};

use nails::error::Result;

use crate::models::blob::{Blob, CreateBlobOptions};

/// `ActiveStorage::FixtureSet`
pub struct FixtureSet;

impl FixtureSet {
    /// Resolves `filename` relative to `test/fixtures/files/` (or uses it directly
    /// when absolute or already existing), unfurls it, uploads it to the service,
    /// and returns the persisted [`Blob`].
    pub fn blob(filename: impl AsRef<Path>, content_type: Option<&str>, service_name: Option<&str>) -> Result<Blob> {
        let path = Self::file_fixture(filename.as_ref());
        let bytes = std::fs::read(&path)?;
        let fname = path.file_name().and_then(|n| n.to_str()).unwrap_or("fixture").to_string();
        let mut opts = CreateBlobOptions::new(fname);
        if let Some(ct) = content_type {
            opts = opts.content_type(ct);
        }
        if let Some(svc) = service_name {
            opts = opts.service_name(svc);
        }
        Blob::create_and_upload(&bytes, opts)
    }

    /// Resolves a fixture file path under `test/fixtures/files/`.
    pub fn file_fixture(path: &Path) -> PathBuf {
        if path.is_absolute() || path.exists() {
            return path.to_path_buf();
        }
        if let Some(app) = nails::app::current() {
            let candidate = app.root.join("test/fixtures/files").join(path);
            if candidate.exists() {
                return candidate;
            }
        }
        Path::new("test/fixtures/files").join(path)
    }
}
