//! `ActiveStorage::VariantRecord`: database row tracking a processed variant
//! when `config.track_variants == true`.

use nails::prelude::*;

/// `ActiveStorage::VariantRecord`
#[nails::model]
#[nails(table = "active_storage_variant_records")]
#[has_one_attached(image)]
#[derive(Debug, Clone, Default)]
pub struct VariantRecord {
    pub id: i64,
    pub blob_id: i64,
    pub variation_digest: String,
}

impl Validations for VariantRecord {}

impl VariantRecord {
    pub fn find_for_blob(blob_id: i64, variation_digest: &str) -> Result<Option<Self>> {
        Self::where_eq("blob_id", blob_id).where_eq("variation_digest", variation_digest).first()
    }

    pub fn for_blob(blob_id: i64) -> Relation<Self> {
        Self::where_eq("blob_id", blob_id)
    }
}
