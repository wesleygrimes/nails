//! `ActiveStorage::Transformers::Vips`: shells out to `vipsthumbnail` / `vips`.

use std::path::Path;
use std::process::Command;

use nails::error::{Error, Result};
use nails::storage::StorageError;
use tempfile::NamedTempFile;

use super::Transformer;
use crate::config::config;
use crate::models::variation::Transformations;

pub struct VipsTransformer {
    transformations: Transformations,
}

impl VipsTransformer {
    pub fn new(transformations: Transformations) -> Self {
        Self { transformations }
    }
}

impl Transformer for VipsTransformer {
    fn process(&self, input: &Path, format: &str) -> Result<NamedTempFile> {
        for (name, _) in self.transformations.iter() {
            if name == "combine_options" {
                return Err(Error::Storage(StorageError::Error(
                    "Active Storage's ImageProcessing transformer doesn't support :combine_options, as it always generates a single command.".into(),
                )));
            }
        }
        let out = tempfile::Builder::new().prefix("ActiveStorage-").suffix(&format!(".{}", format.to_ascii_lowercase())).tempfile()?;
        let cfg = config();
        let vips_bin = cfg.paths.get("vips").map_or("vips", String::as_str);
        let thumb_bin = cfg.paths.get("vipsthumbnail").map_or("vipsthumbnail", String::as_str);

        if let Some(dim) = self
            .transformations
            .get("resize_to_limit")
            .or_else(|| self.transformations.get("resize_to_fit"))
            .or_else(|| self.transformations.get("resize_to_fill"))
            && let Some(arr) = dim.as_array()
            && arr.len() >= 2
        {
            let size = format!("{}x{}", arr[0], arr[1]);
            let mut cmd = Command::new(thumb_bin);
            cmd.arg(input).arg("--size").arg(&size);
            if self.transformations.get("resize_to_fill").is_some() {
                cmd.arg("--crop");
            }
            cmd.arg("-o").arg(out.path());
            let output = cmd.output().map_err(|e| Error::Storage(StorageError::Error(format!("running {thumb_bin}: {e}"))))?;
            if !output.status.success() {
                return Err(Error::Storage(StorageError::Error(format!(
                    "{thumb_bin} failed ({}): {}",
                    output.status,
                    String::from_utf8_lossy(&output.stderr).trim()
                ))));
            }
            return Ok(out);
        }

        let output = Command::new(vips_bin)
            .arg("copy")
            .arg(input)
            .arg(out.path())
            .output()
            .map_err(|e| Error::Storage(StorageError::Error(format!("running {vips_bin}: {e}"))))?;
        if !output.status.success() {
            return Err(Error::Storage(StorageError::Error(format!(
                "{vips_bin} failed ({}): {}",
                output.status,
                String::from_utf8_lossy(&output.stderr).trim()
            ))));
        }
        Ok(out)
    }
}
