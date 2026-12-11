//! `ActiveStorage::Previewer::PopplerPDFPreviewer`

use std::process::{Command, Stdio};

use nails::error::Result;

use super::{Previewer, draw};
use crate::attached::{Attachable, AttachableInput};
use crate::config::config;
use crate::models::blob::Blob;

pub struct PopplerPdfPreviewer;

impl PopplerPdfPreviewer {
    pub fn pdftoppm_path() -> String {
        config().paths.get("pdftoppm").cloned().unwrap_or_else(|| "pdftoppm".into())
    }

    pub fn pdftoppm_exists() -> bool {
        Command::new(Self::pdftoppm_path()).arg("-v").stdout(Stdio::null()).stderr(Stdio::null()).status().is_ok_and(|s| s.success())
    }
}

impl Previewer for PopplerPdfPreviewer {
    fn accept(&self, blob: &Blob) -> bool {
        blob.is_pdf() && Self::pdftoppm_exists()
    }

    fn preview(&self, blob: &Blob, service_name: Option<&str>) -> Result<AttachableInput> {
        let mut bytes = Vec::new();
        blob.open(None, |input| {
            let args = vec!["-singlefile".into(), "-cropbox".into(), "-r".into(), "72".into(), "-png".into(), input.display().to_string()];
            bytes = draw(blob, &Self::pdftoppm_path(), &args)?;
            Ok(())
        })?;
        let mut attachable = Attachable::new(bytes, format!("{}.png", blob.filename().base())).content_type("image/png");
        if let Some(svc) = service_name {
            attachable = attachable.service_name(svc);
        }
        Ok(AttachableInput::Attachable(attachable))
    }
}
