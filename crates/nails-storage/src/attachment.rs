//! `ActiveStorage::Attachment` and `ActiveStorage::VariantRecord` models.

use std::sync::Arc;
use std::time::Duration;

use nails::Disposition;
use nails::prelude::*;
use nails::record::with_connection;
use nails::storage::StorageError;

use crate::attached::{AttachmentDependent, lookup_reflection};
use crate::blob::Blob;
use crate::config::{AnalyzeMode, config};
use crate::jobs::CreateVariantsJob;
use crate::variant::{ProcessMode, Representation, Transformations, Variant, VariationInput};

#[derive(Clone, Copy, PartialEq, Eq)]
enum ImmediateVariants {
    Run,
    AlreadyProcessed,
}

/// `ActiveStorage::Attachment`: polymorphic join row linking any model record to a [`Blob`].
#[nails::model]
#[nails(table = "active_storage_attachments")]
#[nails(callbacks)]
#[derive(Debug, Clone, Default)]
pub struct Attachment {
    pub id: i64,
    pub name: String,
    pub record_type: String,
    pub record_id: i64,
    pub blob_id: i64,
    pub created_at: DateTime,
    #[nails(transient)]
    #[doc(hidden)]
    pub pending_upload: bool,
}

impl Validations for Attachment {
    fn validate(&self, errors: &mut Errors) {
        errors.validates_presence_of("name", &self.name);
        errors.validates_presence_of("record_type", &self.record_type);
        if self.record_id <= 0 {
            errors.add("record_id", "must exist");
        }
        if self.blob_id <= 0 {
            errors.add("blob_id", "must exist");
        }
    }
}

impl Callbacks for Attachment {
    fn after_create_commit(&self) -> Result<()> {
        if !self.pending_upload {
            self.run_upload_callbacks()?;
        }
        Ok(())
    }

    fn after_commit(&self) -> Result<()> {
        if config().touch_attachment_records {
            let _ = self.touch_record_preserving_lock_version();
        }
        Ok(())
    }

    fn after_destroy_commit(&self) -> Result<()> {
        self.purge_dependent_blob()
    }
}

impl Attachment {
    pub fn blob(&self) -> Result<Blob> {
        Blob::find(self.blob_id)
    }

    pub fn url(&self, expires_in: Option<Duration>, disposition: Disposition) -> Result<String> {
        self.blob()?.url(expires_in, disposition, None)
    }

    pub fn download(&self) -> Result<Vec<u8>> {
        self.blob()?.download()
    }

    pub fn purge(&self) -> Result<()> {
        let blob = self.blob()?;
        self.delete()?;
        blob.purge()
    }

    pub fn purge_later(&self) -> Result<()> {
        let blob = self.blob()?;
        self.delete()?;
        blob.purge_later()
    }

    pub fn variant(&self, input: impl Into<VariationInput>) -> Result<Variant> {
        let blob = self.blob()?;
        let transformations = self.resolve_transformations(input.into())?;
        blob.variant(transformations)
    }

    pub fn representation(&self, input: impl Into<VariationInput>) -> Result<Representation> {
        let blob = self.blob()?;
        let transformations = self.resolve_transformations(input.into())?;
        blob.representation(transformations)
    }

    fn resolve_transformations(&self, input: VariationInput) -> Result<Transformations> {
        match input {
            VariationInput::Named(variant_name) => {
                let refl = lookup_reflection(&self.record_type, &self.name).ok_or_else(|| {
                    Error::Storage(StorageError::Error(format!("No named variant '{variant_name}' defined on {}#{}", self.record_type, self.name)))
                })?;
                let named = refl.named_variants.get(&variant_name).ok_or_else(|| {
                    Error::Storage(StorageError::Error(format!("No named variant '{variant_name}' defined on {}#{}", self.record_type, self.name)))
                })?;
                Ok(named.transformations.clone())
            }
            VariationInput::Transformations(t) => Ok(t),
            VariationInput::Variation(v) => Ok(v.transformations().clone()),
        }
    }

    /// Uploads local bytes after commit, runs immediate variants, and enqueues analysis/mirror/later variants.
    pub(crate) fn uploaded(&mut self, bytes: &Arc<[u8]>) -> Result<()> {
        let mut blob = self.blob()?;
        blob.upload_without_unfurling(bytes)?;
        crate::blob::with_staged_bytes(&blob.key, Arc::clone(bytes), || self.process_immediate_variants(&blob))?;
        self.run_upload_callbacks_for(&mut blob, ImmediateVariants::AlreadyProcessed)
    }

    pub(crate) fn run_upload_callbacks(&self) -> Result<()> {
        let mut blob = self.blob()?;
        self.run_upload_callbacks_for(&mut blob, ImmediateVariants::Run)
    }

    fn run_upload_callbacks_for(&self, blob: &mut Blob, immediate_variants: ImmediateVariants) -> Result<()> {
        blob.mirror_later()?;
        let mode = lookup_reflection(&self.record_type, &self.name).and_then(|r| r.analyze).unwrap_or_else(|| config().analyze);
        if !blob.is_analyzed() {
            match mode {
                AnalyzeMode::Immediately => blob.analyze()?,
                AnalyzeMode::Later => blob.analyze_later()?,
                AnalyzeMode::Lazily => {}
            }
        }
        self.create_variants(blob, immediate_variants)
    }

    fn process_immediate_variants(&self, blob: &Blob) -> Result<()> {
        if !blob.is_variable() {
            return Ok(());
        }
        let Some(refl) = lookup_reflection(&self.record_type, &self.name) else {
            return Ok(());
        };
        for named in refl.named_variants.values() {
            if named.process == ProcessMode::Immediately {
                let _ = blob.variant(named.transformations.clone())?.processed()?;
            }
        }
        Ok(())
    }

    fn create_variants(&self, blob: &Blob, immediate_variants: ImmediateVariants) -> Result<()> {
        if !blob.is_representable() {
            return Ok(());
        }
        let Some(refl) = lookup_reflection(&self.record_type, &self.name) else {
            return Ok(());
        };
        let mut immediate = Vec::new();
        let mut later = Vec::new();
        for named in refl.named_variants.values() {
            match named.process {
                ProcessMode::Immediately if immediate_variants == ImmediateVariants::Run => immediate.push(named.transformations.clone()),
                ProcessMode::Later => later.push(named.transformations.clone()),
                _ => {}
            }
        }
        if !immediate.is_empty() {
            CreateVariantsJob { blob: RecordRef::of(blob)?, variants: immediate, immediately: true }.perform_now()?;
        }
        if !later.is_empty() {
            CreateVariantsJob { blob: RecordRef::of(blob)?, variants: later, immediately: false }.perform_later()?;
        }
        Ok(())
    }

    fn purge_dependent_blob(&self) -> Result<()> {
        // Never purge if no reflection is registered (matches Rails; avoids accidental deletion of `dependent = none` blobs).
        let dependent = lookup_reflection(&self.record_type, &self.name).map_or(AttachmentDependent::None, |r| r.dependent);
        let Some(blob) = Blob::find_by("id", self.blob_id)? else {
            return Ok(());
        };
        match dependent {
            AttachmentDependent::PurgeLater => blob.purge_later(),
            AttachmentDependent::Purge => blob.purge(),
            AttachmentDependent::None => Ok(()),
        }
    }

    fn touch_record_preserving_lock_version(&self) -> Result<()> {
        if self.record_type.is_empty() || self.record_id <= 0 {
            return Ok(());
        }
        let Some(table) = lookup_reflection(&self.record_type, &self.name).and_then(|r| r.table_name) else {
            return Ok(());
        };
        with_connection(|c| {
            if !c.table_exists(&table)? || !c.columns(&table)?.iter().any(|col| col == "updated_at") {
                return Ok(());
            }
            let now = nails::record::to_value(&nails::now());
            c.execute(&format!(r#"UPDATE "{table}" SET "updated_at" = ? WHERE "id" = ?"#), &[now, nails::db::Value::Integer(self.record_id)])?;
            Ok(())
        })
    }
}

/// `ActiveStorage::VariantRecord`: tracks a processed [`Variant`] blob per `(blob_id, variation_digest)`.
#[nails::model]
#[nails(table = "active_storage_variant_records")]
#[has_one_attached(image, dependent = purge)]
#[derive(Debug, Clone, Default)]
pub struct VariantRecord {
    pub id: i64,
    pub blob_id: i64,
    pub variation_digest: String,
}

impl Validations for VariantRecord {
    fn validate(&self, errors: &mut Errors) {
        if self.blob_id <= 0 {
            errors.add("blob_id", "must exist");
        }
        errors.validates_presence_of("variation_digest", &self.variation_digest);
    }
}
