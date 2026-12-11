//! `ActiveStorage::Attached::One`: proxy for a single attachment (`has_one_attached`).

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use nails::error::{Error, Result};
use nails::storage::StorageError;
use nails::{Disposition, Model};
use serde_json::Value as Json;

use super::attachable::AttachableInput;
use super::changes::{AttachmentChange, HasAttachments, load_attachment, load_blob, set_one};
use crate::filename::Filename;
use crate::models::attachment::Attachment;
use crate::models::blob::Blob;
use crate::models::preview::Preview;
use crate::models::variant::{BlobVariant, Representation};
use crate::models::variation::VariationInput;

/// Mutable proxy returned by `record.avatar()`.
pub struct AttachedOne<'a, M: HasAttachments> {
    name: &'static str,
    record: &'a mut M,
}

impl<'a, M: HasAttachments> AttachedOne<'a, M> {
    pub fn new(name: &'static str, record: &'a mut M) -> Self {
        Self { name, record }
    }

    pub fn name(&self) -> &'static str {
        self.name
    }

    /// `record.avatar.attach(attachable)`: queues the attachment and saves immediately
    /// if the record is persisted and unchanged (matching Rails).
    pub fn attach(&mut self, attachable: impl Into<AttachableInput>) -> Result<()> {
        set_one(self.record, self.name, attachable.into());
        if self.record.is_persisted() && !self.record.changed() {
            self.record.save()?;
        }
        Ok(())
    }

    /// Alias for [`Self::attach`] (returns error if validations fail).
    pub fn attach_bang(&mut self, attachable: impl Into<AttachableInput>) -> Result<()> {
        self.attach(attachable)
    }

    /// Synchronously purges the attachment and its blob (`Changes::PurgeOne`).
    pub fn purge(&mut self) -> Result<()> {
        if let Some(att) = self.attachment()? {
            att.purge()?;
        }
        self.record.attachment_changes_mut().remove(self.name);
        Ok(())
    }

    /// Deletes the attachment and enqueues `PurgeJob` for its blob.
    pub fn purge_later(&mut self) -> Result<()> {
        if let Some(att) = self.attachment()? {
            att.purge_later()?;
        }
        self.record.attachment_changes_mut().remove(self.name);
        Ok(())
    }

    /// Deletes the attachment record without purging the blob (`Changes::DetachOne`).
    pub fn detach(&mut self) -> Result<()> {
        if let Some(att) = self.attachment()? {
            att.delete()?;
        }
        self.record.attachment_changes_mut().remove(self.name);
        Ok(())
    }

    pub fn as_ref(&self) -> AttachedOneRef<'_, M> {
        AttachedOneRef::new(self.name, self.record)
    }

    pub fn is_attached(&self) -> Result<bool> {
        self.as_ref().is_attached()
    }

    pub fn is_blank(&self) -> Result<bool> {
        self.as_ref().is_blank()
    }

    pub fn attachment(&self) -> Result<Option<Attachment>> {
        self.as_ref().attachment()
    }

    pub fn blob(&self) -> Result<Option<Blob>> {
        self.as_ref().blob()
    }

    pub fn variant(&self, input: impl Into<VariationInput>) -> Result<BlobVariant> {
        self.as_ref().variant(input)
    }

    pub fn preview(&self, input: impl Into<VariationInput>) -> Result<Preview> {
        self.as_ref().preview(input)
    }

    pub fn representation(&self, input: impl Into<VariationInput>) -> Result<Representation> {
        self.as_ref().representation(input)
    }

    pub fn download(&self) -> Result<Vec<u8>> {
        self.as_ref().download()
    }

    pub fn url(&self, expires_in: Option<Duration>, disposition: Disposition, filename: Option<Filename>) -> Result<String> {
        self.as_ref().url(expires_in, disposition, filename)
    }
}

/// Read-only proxy returned by `record.avatar_ref()` (usable inside `Validations` and read paths).
pub struct AttachedOneRef<'a, M: HasAttachments> {
    name: &'static str,
    record: &'a M,
}

impl<'a, M: HasAttachments> AttachedOneRef<'a, M> {
    pub fn new(name: &'static str, record: &'a M) -> Self {
        Self { name, record }
    }

    pub fn name(&self) -> &'static str {
        self.name
    }

    /// Returns `true` if an attachment is currently persisted or queued for creation.
    pub fn is_attached(&self) -> Result<bool> {
        if let Some(change) = self.record.attachment_changes().get(self.name) {
            return Ok(matches!(change, AttachmentChange::CreateOne(_)));
        }
        Ok(load_attachment(self.record, self.name)?.is_some())
    }

    pub fn is_blank(&self) -> Result<bool> {
        Ok(!self.is_attached()?)
    }

    pub fn attachment(&self) -> Result<Option<Attachment>> {
        if let Some(change) = self.record.attachment_changes().get(self.name) {
            return Ok(match change {
                AttachmentChange::CreateOne(pending) => pending.saved_attachment.clone(),
                _ => None,
            });
        }
        load_attachment(self.record, self.name)
    }

    pub fn blob(&self) -> Result<Option<Blob>> {
        if let Some(change) = self.record.attachment_changes().get(self.name) {
            return Ok(match change {
                AttachmentChange::CreateOne(pending) => pending.blob.clone(),
                _ => None,
            });
        }
        load_blob(self.record, self.name)
    }

    fn require_attachment(&self) -> Result<Attachment> {
        self.attachment()?.ok_or_else(|| Error::Storage(StorageError::FileNotFound(format!("{}#{} is not attached", M::MODEL_NAME, self.name))))
    }

    fn require_blob(&self) -> Result<Blob> {
        self.blob()?.ok_or_else(|| Error::Storage(StorageError::FileNotFound(format!("{}#{} is not attached", M::MODEL_NAME, self.name))))
    }

    pub fn variant(&self, input: impl Into<VariationInput>) -> Result<BlobVariant> {
        self.require_attachment()?.variant(input)
    }

    pub fn preview(&self, input: impl Into<VariationInput>) -> Result<Preview> {
        self.require_attachment()?.preview(input)
    }

    pub fn representation(&self, input: impl Into<VariationInput>) -> Result<Representation> {
        self.require_attachment()?.representation(input)
    }

    pub fn download(&self) -> Result<Vec<u8>> {
        self.require_blob()?.download()
    }

    pub fn open<T>(&self, tmpdir: Option<&Path>, f: impl FnMut(&Path) -> Result<T>) -> Result<T> {
        self.require_blob()?.open(tmpdir, f)
    }

    pub fn url(&self, expires_in: Option<Duration>, disposition: Disposition, filename: Option<Filename>) -> Result<String> {
        self.require_blob()?.url(expires_in, disposition, filename)
    }

    pub fn filename(&self) -> Result<Filename> {
        Ok(self.require_blob()?.filename())
    }

    pub fn content_type(&self) -> Result<Option<String>> {
        Ok(self.require_blob()?.content_type)
    }

    pub fn byte_size(&self) -> Result<i64> {
        Ok(self.require_blob()?.byte_size)
    }

    pub fn metadata(&self) -> Result<BTreeMap<String, Json>> {
        Ok(self.require_blob()?.metadata_map())
    }
}
