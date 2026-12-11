//! Attachable inputs accepted by `user.avatar().attach(...)` and
//! `user.set_avatar(...)` (matching Rails' `CreateOne#find_or_build_blob`).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use nails::UploadedFile;
use serde_json::Value as Json;

use crate::models::blob::Blob;

/// Explicit in-memory file payload matching Rails' `{ io:, filename:, content_type:, metadata:, identify:, key:, service_name: }` hash.
#[derive(Clone, Debug)]
pub struct Attachable {
    pub bytes: Arc<[u8]>,
    pub filename: String,
    pub content_type: Option<String>,
    pub metadata: Option<BTreeMap<String, Json>>,
    pub identify: bool,
    pub key: Option<String>,
    pub service_name: Option<String>,
}

impl Attachable {
    pub fn new(bytes: impl Into<Vec<u8>>, filename: impl Into<String>) -> Self {
        Self {
            bytes: Arc::from(bytes.into().into_boxed_slice()),
            filename: filename.into(),
            content_type: None,
            metadata: None,
            identify: true,
            key: None,
            service_name: None,
        }
    }

    pub fn content_type(mut self, ct: impl Into<String>) -> Self {
        self.content_type = Some(ct.into());
        self
    }

    pub fn metadata(mut self, metadata: BTreeMap<String, Json>) -> Self {
        self.metadata = Some(metadata);
        self
    }

    pub fn identify(mut self, identify: bool) -> Self {
        self.identify = identify;
        self
    }

    pub fn key(mut self, key: impl Into<String>) -> Self {
        self.key = Some(key.into());
        self
    }

    pub fn service_name(mut self, name: impl Into<String>) -> Self {
        self.service_name = Some(name.into());
        self
    }
}

/// Unified input accepted anywhere Rails takes an `attachable`:
/// - `UploadedFile` (multipart upload or `fixture_file_upload`)
/// - `Blob` (existing `ActiveStorage::Blob`)
/// - `SignedId(String)` (signed blob ID from direct upload)
/// - `Attachable` (raw bytes + filename + options)
/// - `Path(PathBuf)` (local file path)
/// - `Empty` (`nil` / `""`, deletes the attachment)
#[derive(Clone, Debug)]
pub enum AttachableInput {
    UploadedFile(UploadedFile),
    Blob(Blob),
    SignedId(String),
    Attachable(Attachable),
    Path(PathBuf),
    Empty,
}

impl AttachableInput {
    pub fn is_empty(&self) -> bool {
        match self {
            Self::Empty => true,
            Self::SignedId(s) => s.trim().is_empty(),
            _ => false,
        }
    }
}

impl From<UploadedFile> for AttachableInput {
    fn from(file: UploadedFile) -> Self {
        Self::UploadedFile(file)
    }
}

impl From<&UploadedFile> for AttachableInput {
    fn from(file: &UploadedFile) -> Self {
        Self::UploadedFile(file.clone())
    }
}

impl From<Blob> for AttachableInput {
    fn from(blob: Blob) -> Self {
        Self::Blob(blob)
    }
}

impl From<&Blob> for AttachableInput {
    fn from(blob: &Blob) -> Self {
        Self::Blob(blob.clone())
    }
}

impl From<Attachable> for AttachableInput {
    fn from(attachable: Attachable) -> Self {
        Self::Attachable(attachable)
    }
}

impl From<String> for AttachableInput {
    fn from(s: String) -> Self {
        if s.trim().is_empty() { Self::Empty } else { Self::SignedId(s) }
    }
}

impl From<&str> for AttachableInput {
    fn from(s: &str) -> Self {
        if s.trim().is_empty() { Self::Empty } else { Self::SignedId(s.to_string()) }
    }
}

impl From<PathBuf> for AttachableInput {
    fn from(path: PathBuf) -> Self {
        Self::Path(path)
    }
}

impl From<&Path> for AttachableInput {
    fn from(path: &Path) -> Self {
        Self::Path(path.to_path_buf())
    }
}

impl<T: Into<AttachableInput>> From<Option<T>> for AttachableInput {
    fn from(opt: Option<T>) -> Self {
        match opt {
            Some(v) => v.into(),
            None => Self::Empty,
        }
    }
}
