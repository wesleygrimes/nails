//! `ActiveStorage::Transformers::NullTransformer`: copies the input file untouched.

use std::path::Path;

use nails::error::Result;
use tempfile::NamedTempFile;

use super::Transformer;

pub struct NullTransformer;

impl Transformer for NullTransformer {
    fn process(&self, input: &Path, format: &str) -> Result<NamedTempFile> {
        let out = tempfile::Builder::new().prefix("ActiveStorage-").suffix(&format!(".{format}")).tempfile()?;
        std::fs::copy(input, out.path())?;
        Ok(out)
    }
}
