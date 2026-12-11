//! `ActiveStorage::Previewer::MuPDFPreviewer`

use std::process::{Command, Stdio};

use nails::error::Result;

use super::{Previewer, draw};
use crate::attached::{Attachable, AttachableInput};
use crate::config::config;
use crate::models::blob::Blob;

pub struct MuPdfPreviewer;

impl MuPdfPreviewer {
    pub fn mutool_path() -> String {
        config().paths.get("mutool").cloned().unwrap_or_else(|| "mutool".into())
    }

    pub fn mutool_exists() -> bool {
        Command::new(Self::mutool_path()).stdout(Stdio::null()).stderr(Stdio::null()).status().is_ok_and(|s| s.code() == Some(1))
    }
}

impl Previewer for MuPdfPreviewer {
    fn accept(&self, blob: &Blob) -> bool {
        blob.is_pdf() && Self::mutool_exists()
    }

    fn preview(&self, blob: &Blob, service_name: Option<&str>) -> Result<AttachableInput> {
        let mut bytes = Vec::new();
        blob.open(None, |input| {
            let args = vec!["draw".into(), "-F".into(), "png".into(), "-o".into(), "-".into(), input.display().to_string(), "1".into()];
            bytes = draw(blob, &Self::mutool_path(), &args)?;
            Ok(())
        })?;
        let mut attachable = Attachable::new(bytes, format!("{}.png", blob.filename().base())).content_type("image/png");
        if let Some(svc) = service_name {
            attachable = attachable.service_name(svc);
        }
        Ok(AttachableInput::Attachable(attachable))
    }
}
