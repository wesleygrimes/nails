//! `ActiveStorage::Attachment`: polymorphic join record linking any model
//! record to a [`crate::Blob`].

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use nails::prelude::*;
use nails::record::with_connection;
use nails::storage::StorageError;
use serde_json::Value as Json;

use super::blob::Blob;
use super::named_variant::ProcessMode;
use super::preview::Preview;
use super::variant::{BlobVariant, Representation};
use super::variation::{Transformations, VariationInput};
use crate::attached::reflection::{AttachmentDependent, lookup_reflection};
use crate::config::{AnalyzeMode, config};
use crate::filename::Filename;
use crate::jobs::CreateVariantsJob;

/// `ActiveStorage::Attachment`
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
    /// True for fresh uploads whose bytes are uploaded in `after_commit`.
    #[nails(skip)]
    #[doc(hidden)]
    pub pending_upload: bool,
    /// True once immediate variants were processed from local IO during upload.
    #[nails(skip)]
    #[doc(hidden)]
    pub immediate_variants_processed: bool,
}

impl Validations for Attachment {
    fn validate(&self, errors: &mut Errors) {
        errors.validates_presence_of("name", &self.name);
        errors.validates_presence_of("record_type", &self.record_type);
        if self.blob_id <= 0 {
            errors.add("blob", "must exist");
        }
    }
}

impl Callbacks for Attachment {
    fn after_create(&self) -> Result<()> {
        if config().touch_attachment_records {
            let _ = self.touch_record_preserving_lock_version();
        }
        Ok(())
    }

    fn after_create_commit(&self) -> Result<()> {
        if !self.pending_upload {
            self.run_upload_callbacks()?;
        }
        Ok(())
    }

    fn after_destroy_commit(&self) -> Result<()> {
        self.purge_dependent_blob()
    }
}

impl Attachment {
    /// Returns the associated [`Blob`].
    pub fn blob(&self) -> Result<Blob> {
        Blob::find(self.blob_id)
    }

    /// Runs the full upload workflow for a fresh upload: processes immediate
    /// variants and analyzes from local bytes (avoiding download round-trips),
    /// uploads bytes to the service, persists metadata, and runs upload callbacks.
    pub fn uploaded(&mut self, bytes: &[u8]) -> Result<()> {
        let mut blob = self.blob()?;
        blob.local_bytes = Some(Arc::from(bytes.to_vec().into_boxed_slice()));

        let res = (|| -> Result<()> {
            self.process_immediate_variants_from_local(&blob)?;
            if !blob.is_analyzed() && !self.skip_later_analysis() {
                blob.analyze_without_saving()?;
            }
            blob.upload_without_unfurling(bytes)?;
            if blob.is_persisted() && blob.will_save_change_to("metadata") {
                blob.save()?;
            }
            self.run_upload_callbacks_for(&mut blob)?;
            Ok(())
        })();

        blob.local_bytes = None;
        res
    }

    /// Synchronously deletes this attachment, touches the parent record in a
    /// transaction, and purges the underlying blob.
    pub fn purge(&self) -> Result<()> {
        let blob = Blob::find_by("id", self.blob_id)?;
        transaction(|| {
            self.delete()?;
            if config().touch_attachment_records {
                let _ = self.touch_record_preserving_lock_version();
            }
            Ok(())
        })?;
        if let Some(blob) = blob {
            blob.purge()?;
        }
        Ok(())
    }

    /// Deletes this attachment, touches the parent record in a transaction, and
    /// enqueues [`crate::jobs::PurgeJob`] for the underlying blob.
    pub fn purge_later(&self) -> Result<()> {
        let blob = Blob::find_by("id", self.blob_id)?;
        transaction(|| {
            self.delete()?;
            if config().touch_attachment_records {
                let _ = self.touch_record_preserving_lock_version();
            }
            Ok(())
        })?;
        if let Some(blob) = blob {
            blob.purge_later()?;
        }
        Ok(())
    }

    // -- Variants / Previews / Representations -----------------------------

    pub fn variant(&self, input: impl Into<VariationInput>) -> Result<BlobVariant> {
        let resolved = self.resolve_variation_input(input.into())?;
        self.blob()?.variant(resolved)
    }

    pub fn preview(&self, input: impl Into<VariationInput>) -> Result<Preview> {
        let resolved = self.resolve_variation_input(input.into())?;
        self.blob()?.preview(resolved)
    }

    pub fn representation(&self, input: impl Into<VariationInput>) -> Result<Representation> {
        let resolved = self.resolve_variation_input(input.into())?;
        self.blob()?.representation(resolved)
    }

    fn resolve_variation_input(&self, input: VariationInput) -> Result<VariationInput> {
        match input {
            VariationInput::Named(variant_name) => {
                if let Some(refl) = lookup_reflection(&self.record_type, &self.name)
                    && let Some(named) = refl.named_variants.get(&variant_name)
                {
                    return Ok(VariationInput::Transformations(named.transformations.clone()));
                }
                Err(Error::Storage(StorageError::Error(format!("Cannot find variant :{variant_name} for {}#{}", self.record_type, self.name))))
            }
            other => Ok(other),
        }
    }

    // -- Delegated Blob methods --------------------------------------------

    pub fn signed_id(&self) -> Result<String> {
        self.blob()?.signed_id(None, None, None)
    }

    pub fn filename(&self) -> Result<Filename> {
        Ok(self.blob()?.filename())
    }

    pub fn content_type(&self) -> Result<Option<String>> {
        Ok(self.blob()?.content_type)
    }

    pub fn byte_size(&self) -> Result<i64> {
        Ok(self.blob()?.byte_size)
    }

    pub fn metadata(&self) -> Result<BTreeMap<String, Json>> {
        Ok(self.blob()?.metadata_map())
    }

    pub fn url(&self, expires_in: Option<Duration>, disposition: Disposition, filename: Option<Filename>) -> Result<String> {
        self.blob()?.url(expires_in, disposition, filename)
    }

    pub fn download(&self) -> Result<Vec<u8>> {
        self.blob()?.download()
    }

    pub fn open<T>(&self, tmpdir: Option<&Path>, f: impl FnMut(&Path) -> Result<T>) -> Result<T> {
        self.blob()?.open(tmpdir, f)
    }

    pub fn is_image(&self) -> Result<bool> {
        Ok(self.blob()?.is_image())
    }

    pub fn is_audio(&self) -> Result<bool> {
        Ok(self.blob()?.is_audio())
    }

    pub fn is_video(&self) -> Result<bool> {
        Ok(self.blob()?.is_video())
    }

    pub fn is_text(&self) -> Result<bool> {
        Ok(self.blob()?.is_text())
    }

    pub fn is_pdf(&self) -> Result<bool> {
        Ok(self.blob()?.is_pdf())
    }

    pub fn is_variable(&self) -> Result<bool> {
        Ok(self.blob()?.is_variable())
    }

    pub fn is_previewable(&self) -> Result<bool> {
        Ok(self.blob()?.is_previewable())
    }

    pub fn is_representable(&self) -> Result<bool> {
        Ok(self.blob()?.is_representable())
    }

    pub fn is_analyzed(&self) -> Result<bool> {
        Ok(self.blob()?.is_analyzed())
    }

    pub fn is_identified(&self) -> Result<bool> {
        Ok(self.blob()?.is_identified())
    }

    // -- Internal upload callbacks & touching ------------------------------

    pub(crate) fn run_upload_callbacks(&self) -> Result<()> {
        let mut blob = self.blob()?;
        self.run_upload_callbacks_for(&mut blob)
    }

    fn run_upload_callbacks_for(&self, blob: &mut Blob) -> Result<()> {
        blob.mirror_later()?;
        if !blob.is_analyzed() && !self.skip_later_analysis() {
            blob.analyze_later()?;
        }
        self.create_variants(blob)?;
        Ok(())
    }

    fn skip_later_analysis(&self) -> bool {
        let mode = lookup_reflection(&self.record_type, &self.name).and_then(|r| r.analyze).unwrap_or_else(|| config().analyze);
        mode == AnalyzeMode::Lazily
    }

    fn process_immediate_variants_from_local(&mut self, blob: &Blob) -> Result<()> {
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
        self.immediate_variants_processed = true;
        Ok(())
    }

    fn create_variants(&self, blob: &Blob) -> Result<()> {
        if !blob.is_representable() {
            return Ok(());
        }
        let Some(refl) = lookup_reflection(&self.record_type, &self.name) else {
            return Ok(());
        };
        let mut immediate: Vec<Transformations> = Vec::new();
        let mut later: Vec<Transformations> = Vec::new();
        for named in refl.named_variants.values() {
            match named.process {
                ProcessMode::Immediately if !self.immediate_variants_processed => immediate.push(named.transformations.clone()),
                ProcessMode::Later => later.push(named.transformations.clone()),
                _ => {}
            }
        }
        if !immediate.is_empty() {
            let job = CreateVariantsJob { blob: RecordRef::of(blob)?, variants: immediate, immediately: true };
            job.perform_now()?;
        }
        if !later.is_empty() {
            CreateVariantsJob { blob: RecordRef::of(blob)?, variants: later, immediately: false }.perform_later()?;
        }
        Ok(())
    }

    fn purge_dependent_blob(&self) -> Result<()> {
        let dependent = lookup_reflection(&self.record_type, &self.name).map_or(AttachmentDependent::PurgeLater, |r| r.dependent);
        let Some(blob) = Blob::find_by("id", self.blob_id)? else {
            return Ok(());
        };
        match dependent {
            AttachmentDependent::PurgeLater => blob.purge_later(),
            AttachmentDependent::Purge => blob.purge(),
            AttachmentDependent::None => Ok(()),
        }
    }

    /// Touches the parent record's `updated_at` column without incrementing
    /// `lock_version` (matching Rails' `preserve_lock_version_on_touch`).
    pub(crate) fn touch_record_preserving_lock_version(&self) -> Result<()> {
        if self.record_type.is_empty() || self.record_id <= 0 {
            return Ok(());
        }
        let table = lookup_reflection(&self.record_type, &self.name).and_then(|r| r.table_name).unwrap_or_else(|| table_for_model_name(&self.record_type));
        with_connection(|c| {
            if !c.table_exists(&table)? {
                return Ok(());
            }
            let cols = c.columns(&table)?;
            if !cols.iter().any(|col| col == "updated_at") {
                return Ok(());
            }
            let now = nails::record::to_value(&nails::now());
            let sql = format!(r#"UPDATE "{table}" SET "updated_at" = ? WHERE "id" = ?"#);
            c.execute(&sql, &[now, nails::db::Value::Integer(self.record_id)])?;
            Ok(())
        })
    }
}

fn table_for_model_name(model_name: &str) -> String {
    match model_name {
        "Blob" => "active_storage_blobs".into(),
        "Attachment" => "active_storage_attachments".into(),
        "VariantRecord" => "active_storage_variant_records".into(),
        other => {
            // Convert PascalCase (e.g. "BlogPost") to plural snake_case ("blog_posts").
            let mut snake = String::with_capacity(other.len() + 4);
            for (i, ch) in other.chars().enumerate() {
                if ch.is_uppercase() {
                    if i > 0 {
                        snake.push('_');
                    }
                    snake.push(ch.to_ascii_lowercase());
                } else {
                    snake.push(ch);
                }
            }
            if snake.ends_with('s') || snake.ends_with('x') || snake.ends_with("ch") || snake.ends_with("sh") {
                format!("{snake}es")
            } else if let Some(stem) = snake.strip_suffix('y') {
                format!("{stem}ies")
            } else {
                format!("{snake}s")
            }
        }
    }
}
