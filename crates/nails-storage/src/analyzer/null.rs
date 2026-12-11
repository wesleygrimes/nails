//! `ActiveStorage::Analyzer::NullAnalyzer`

use std::collections::BTreeMap;

use nails::error::Result;
use serde_json::Value as Json;

use super::Analyzer;
use crate::models::blob::Blob;

pub struct NullAnalyzer;

impl Analyzer for NullAnalyzer {
    fn accept(&self, _blob: &Blob) -> bool {
        true
    }

    fn analyze_later(&self) -> bool {
        false
    }

    fn metadata(&self, _blob: &Blob) -> Result<BTreeMap<String, Json>> {
        Ok(BTreeMap::new())
    }
}
