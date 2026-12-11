//! `ActiveStorage::Previewer`: generates preview images from non-image blobs
//! (PDFs and videos).

pub mod mupdf;
pub mod poppler;
pub mod video;

use std::process::{Command, Stdio};
use std::sync::Arc;

use nails::error::{Error, Result};
use nails::storage::StorageError;

use crate::attached::AttachableInput;
use crate::models::blob::Blob;

pub use mupdf::MuPdfPreviewer;
pub use poppler::PopplerPdfPreviewer;
pub use video::VideoPreviewer;

/// `ActiveStorage::Previewer`
pub trait Previewer: Send + Sync {
    /// Returns `true` when this previewer can generate a preview image for `blob`.
    fn accept(&self, blob: &Blob) -> bool;

    /// Generates a preview image and returns it as an [`AttachableInput`] ready
    /// to attach as `blob.preview_image`.
    fn preview(&self, blob: &Blob, service_name: Option<&str>) -> Result<AttachableInput>;
}

/// Default previewer list matching `ActiveStorage::Engine`: Poppler, `MuPDF`, Video.
pub fn default_previewers() -> Vec<Arc<dyn Previewer>> {
    vec![Arc::new(PopplerPdfPreviewer), Arc::new(MuPdfPreviewer), Arc::new(VideoPreviewer)]
}

/// Executes an external previewer command and captures its stdout bytes,
/// returning [`StorageError::Preview`] on failure (matching `Previewer#draw`).
pub fn draw(blob: &Blob, program: &str, args: &[String]) -> Result<Vec<u8>> {
    let service_type = blob.service().map_or("Disk", |s| s.service_type()).to_string();
    crate::log::instrument_preview(&service_type, &blob.key, || {
        let output = Command::new(program)
            .args(args)
            .stdin(Stdio::null())
            .output()
            .map_err(|e| Error::Storage(StorageError::Preview(format!("{program} failed to launch: {e}"))))?;
        if !output.status.success() {
            let err = String::from_utf8_lossy(&output.stderr);
            return Err(Error::Storage(StorageError::Preview(format!("{program} failed (status {:?}): {}", output.status.code(), err.trim()))));
        }
        Ok(output.stdout)
    })
}
