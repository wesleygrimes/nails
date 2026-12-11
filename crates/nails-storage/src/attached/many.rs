//! `ActiveStorage::Attached::Many`: proxy for multiple attachments (`has_many_attached`).

use nails::Model;
use nails::error::Result;

use super::attachable::AttachableInput;
use super::changes::{AttachmentChange, HasAttachments, load_attachments, load_blobs, set_many};
use crate::models::attachment::Attachment;
use crate::models::blob::Blob;

/// Mutable proxy returned by `record.photos()`.
pub struct AttachedMany<'a, M: HasAttachments> {
    name: &'static str,
    record: &'a mut M,
}

impl<'a, M: HasAttachments> AttachedMany<'a, M> {
    pub fn new(name: &'static str, record: &'a mut M) -> Self {
        Self { name, record }
    }

    pub fn name(&self) -> &'static str {
        self.name
    }

    /// Appends one attachable to existing attachments (matching `record.photos.attach(file)`).
    pub fn attach_one(&mut self, attachable: impl Into<AttachableInput>) -> Result<()> {
        self.attach(vec![attachable.into()])
    }

    /// Appends one or more attachables to existing attachments and saves
    /// immediately if the record is persisted and unchanged.
    pub fn attach<I, T>(&mut self, attachables: I) -> Result<()>
    where
        I: IntoIterator<Item = T>,
        T: Into<AttachableInput>,
    {
        let existing_blobs = self.blobs()?;
        let mut combined: Vec<AttachableInput> = existing_blobs.into_iter().map(AttachableInput::Blob).collect();
        combined.extend(attachables.into_iter().map(Into::into));
        set_many(self.record, self.name, combined);
        if self.record.is_persisted() && !self.record.changed() {
            self.record.save()?;
        }
        Ok(())
    }

    /// Alias for [`Self::attach`].
    pub fn attach_bang<I, T>(&mut self, attachables: I) -> Result<()>
    where
        I: IntoIterator<Item = T>,
        T: Into<AttachableInput>,
    {
        self.attach(attachables)
    }

    /// Synchronously purges every attachment and its blob (`Changes::PurgeMany`).
    pub fn purge(&mut self) -> Result<()> {
        for att in self.attachments()? {
            att.purge()?;
        }
        self.record.attachment_changes_mut().remove(self.name);
        Ok(())
    }

    /// Deletes every attachment and enqueues `PurgeJob` for each blob.
    pub fn purge_later(&mut self) -> Result<()> {
        for att in self.attachments()? {
            att.purge_later()?;
        }
        self.record.attachment_changes_mut().remove(self.name);
        Ok(())
    }

    /// Deletes all attachment rows without purging their blobs (`Changes::DetachMany`).
    pub fn detach(&mut self) -> Result<()> {
        for att in self.attachments()? {
            att.delete()?;
        }
        self.record.attachment_changes_mut().remove(self.name);
        Ok(())
    }

    pub fn as_ref(&self) -> AttachedManyRef<'_, M> {
        AttachedManyRef::new(self.name, self.record)
    }

    pub fn is_attached(&self) -> Result<bool> {
        self.as_ref().is_attached()
    }

    pub fn attachments(&self) -> Result<Vec<Attachment>> {
        self.as_ref().attachments()
    }

    pub fn blobs(&self) -> Result<Vec<Blob>> {
        self.as_ref().blobs()
    }

    pub fn byte_size(&self) -> Result<i64> {
        self.as_ref().byte_size()
    }
}

/// Read-only proxy returned by `record.photos_ref()`.
pub struct AttachedManyRef<'a, M: HasAttachments> {
    name: &'static str,
    record: &'a M,
}

impl<'a, M: HasAttachments> AttachedManyRef<'a, M> {
    pub fn new(name: &'static str, record: &'a M) -> Self {
        Self { name, record }
    }

    pub fn name(&self) -> &'static str {
        self.name
    }

    pub fn is_attached(&self) -> Result<bool> {
        if let Some(change) = self.record.attachment_changes().get(self.name) {
            return Ok(match change {
                AttachmentChange::CreateMany(items) => !items.is_empty(),
                _ => false,
            });
        }
        Ok(!load_attachments(self.record, self.name)?.is_empty())
    }

    pub fn attachments(&self) -> Result<Vec<Attachment>> {
        if let Some(change) = self.record.attachment_changes().get(self.name) {
            return Ok(match change {
                AttachmentChange::CreateMany(items) => items.iter().filter_map(|p| p.saved_attachment.clone()).collect(),
                _ => vec![],
            });
        }
        load_attachments(self.record, self.name)
    }

    pub fn blobs(&self) -> Result<Vec<Blob>> {
        if let Some(change) = self.record.attachment_changes().get(self.name) {
            return Ok(match change {
                AttachmentChange::CreateMany(items) => items.iter().filter_map(|p| p.blob.clone()).collect(),
                _ => vec![],
            });
        }
        load_blobs(self.record, self.name)
    }

    /// Returns the combined `byte_size` of all attached blobs.
    pub fn byte_size(&self) -> Result<i64> {
        Ok(self.blobs()?.iter().map(|b| b.byte_size).sum())
    }
}
