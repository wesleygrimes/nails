//! `ActiveStorage::Attached::Changes`: explicit state machine for queued
//! attachment mutations (`CreateOne`, `CreateMany`, `DeleteOne`, `DeleteMany`),
//! plus the [`HasAttachments`] trait implemented by `#[nails::model]`.

use std::collections::BTreeMap;
use std::sync::Arc;

use nails::error::{Error, Result};
use nails::params::Params;
use nails::record::Model;
use nails::storage::StorageError;

use super::attachable::AttachableInput;
use super::reflection::{AttachmentMacro, AttachmentReflection, lookup_reflection};
use crate::config::{AnalyzeMode, config};
use crate::models::attachment::Attachment;
use crate::models::blob::{Blob, CreateBlobOptions};
use crate::models::named_variant::ProcessMode;
use crate::service::registry;

/// Trait implemented automatically by `#[nails::model]` for structs carrying
/// `#[has_one_attached]` or `#[has_many_attached]`.
pub trait HasAttachments: Model {
    fn attachment_changes(&self) -> &AttachmentChanges;
    fn attachment_changes_mut(&mut self) -> &mut AttachmentChanges;
    fn attachment_reflections() -> Vec<AttachmentReflection>;
    fn resolve_service_name(&self, name: &str) -> Result<Option<String>>;
}

/// Converts a dynamic `service_fn` return value (`Option<String>`, `Option<&str>`,
/// `String`, or `&str`) into `Option<String>`.
pub trait IntoOptionalServiceName {
    fn into_optional_service_name(self) -> Option<String>;
}

impl IntoOptionalServiceName for Option<String> {
    fn into_optional_service_name(self) -> Option<String> {
        self
    }
}

impl IntoOptionalServiceName for Option<&str> {
    fn into_optional_service_name(self) -> Option<String> {
        self.map(str::to_string)
    }
}

impl IntoOptionalServiceName for String {
    fn into_optional_service_name(self) -> Option<String> {
        (!self.is_empty()).then_some(self)
    }
}

impl IntoOptionalServiceName for &str {
    fn into_optional_service_name(self) -> Option<String> {
        (!self.is_empty()).then(|| self.to_string())
    }
}

pub fn into_optional_service_name<T: IntoOptionalServiceName>(value: T) -> Option<String> {
    value.into_optional_service_name()
}

/// Prepared state for a single pending attachment creation (`Changes::CreateOne`).
#[derive(Clone, Debug)]
pub struct PendingOne {
    pub name: String,
    pub attachable: AttachableInput,
    pub blob: Option<Blob>,
    pub local_bytes: Option<Arc<[u8]>>,
    pub pending_upload: bool,
    pub saved_attachment: Option<Attachment>,
}

impl PendingOne {
    fn new(name: impl Into<String>, attachable: AttachableInput) -> Self {
        let pending_upload = !matches!(attachable, AttachableInput::Blob(_) | AttachableInput::SignedId(_) | AttachableInput::Empty);
        Self { name: name.into(), attachable, blob: None, local_bytes: None, pending_upload, saved_attachment: None }
    }

    fn ensure_blob<M: HasAttachments>(&mut self, record: &M) -> Result<&mut Blob> {
        if self.blob.is_some() {
            return Ok(self.blob.as_mut().unwrap_or_else(|| unreachable!()));
        }
        let service_name = record.resolve_service_name(&self.name)?;
        if let Some(ref svc) = service_name
            && !registry().contains(svc)
        {
            return Err(Error::Storage(StorageError::Configuration(format!("Cannot configure service {svc:?} for {}#{}", M::MODEL_NAME, self.name))));
        }

        let (mut blob, local_bytes) = match &self.attachable {
            AttachableInput::Blob(existing) => (existing.clone(), None),
            AttachableInput::SignedId(signed) => (Blob::find_signed_bang(signed, None)?, None),
            AttachableInput::UploadedFile(file) => {
                let mut opts = CreateBlobOptions::new(&file.original_filename);
                if let Some(ct) = &file.content_type {
                    opts = opts.content_type(ct);
                }
                if let Some(svc) = service_name {
                    opts = opts.service_name(svc);
                }
                let blob = Blob::build_after_unfurling(file.bytes(), opts)?;
                (blob, Some(Arc::clone(&file.bytes)))
            }
            AttachableInput::Attachable(att) => {
                let mut opts = CreateBlobOptions::new(&att.filename).identify(att.identify);
                if let Some(ct) = &att.content_type {
                    opts = opts.content_type(ct);
                }
                if let Some(meta) = &att.metadata {
                    opts = opts.metadata(meta.clone());
                }
                if let Some(k) = &att.key {
                    opts = opts.key(k);
                }
                if let Some(svc) = att.service_name.clone().or(service_name) {
                    opts = opts.service_name(svc);
                }
                let blob = Blob::build_after_unfurling(&att.bytes, opts)?;
                (blob, Some(Arc::clone(&att.bytes)))
            }
            AttachableInput::Path(path) => {
                let bytes = std::fs::read(path)?;
                let filename = path.file_name().and_then(|n| n.to_str()).unwrap_or("file").to_string();
                let mut opts = CreateBlobOptions::new(filename);
                if let Some(svc) = service_name {
                    opts = opts.service_name(svc);
                }
                let blob = Blob::build_after_unfurling(&bytes, opts)?;
                (blob, Some(Arc::from(bytes.into_boxed_slice())))
            }
            AttachableInput::Empty => {
                return Err(Error::Storage(StorageError::Error("Cannot build blob from empty attachable".into())));
            }
        };

        if !blob.is_identified() && blob.is_persisted() {
            blob.identify_without_saving()?;
        }
        self.local_bytes = local_bytes;
        self.blob = Some(blob);
        Ok(self.blob.as_mut().expect("just inserted"))
    }

    fn analyze_if_immediate<M: HasAttachments>(&mut self, record: &M) -> Result<()> {
        let should = should_analyze_immediately::<M>(&self.name);
        if !should {
            return Ok(());
        }
        let local = {
            let _ = self.ensure_blob(record)?;
            self.local_bytes.clone()
        };
        if let Some(blob) = self.blob.as_mut()
            && !blob.is_analyzed()
        {
            if let Some(bytes) = local {
                blob.local_bytes = Some(bytes);
                let res = blob.analyze_without_saving();
                blob.local_bytes = None;
                res?;
            } else if blob.is_persisted() {
                blob.analyze_without_saving()?;
            }
        }
        Ok(())
    }
}

/// Explicit state machine for one attachment slot's pending change.
#[derive(Clone, Debug)]
pub enum AttachmentChange {
    CreateOne(Box<PendingOne>),
    CreateMany(Vec<PendingOne>),
    DeleteOne,
    DeleteMany,
}

/// Per-record container of queued attachment changes (`__nails_attachments`).
#[derive(Clone, Debug, Default)]
pub struct AttachmentChanges {
    changes: BTreeMap<String, AttachmentChange>,
}

impl AttachmentChanges {
    pub fn is_empty(&self) -> bool {
        self.changes.is_empty()
    }

    pub fn get(&self, name: &str) -> Option<&AttachmentChange> {
        self.changes.get(name)
    }

    pub fn get_mut(&mut self, name: &str) -> Option<&mut AttachmentChange> {
        self.changes.get_mut(name)
    }

    pub fn insert(&mut self, name: impl Into<String>, change: AttachmentChange) {
        self.changes.insert(name.into(), change);
    }

    pub fn remove(&mut self, name: &str) -> Option<AttachmentChange> {
        self.changes.remove(name)
    }

    pub fn clear(&mut self) {
        self.changes.clear();
    }
}

/// Queues a `has_one_attached` assignment (`user.avatar = attachable`).
pub fn set_one<M: HasAttachments>(record: &mut M, name: &str, attachable: AttachableInput) {
    let _ = M::attachment_reflections();
    let change = if attachable.is_empty() { AttachmentChange::DeleteOne } else { AttachmentChange::CreateOne(Box::new(PendingOne::new(name, attachable))) };
    record.attachment_changes_mut().insert(name, change);
}

/// Queues a `has_many_attached` assignment (`gallery.photos = [...]`).
pub fn set_many<M: HasAttachments>(record: &mut M, name: &str, attachables: Vec<AttachableInput>) {
    let _ = M::attachment_reflections();
    let filtered: Vec<AttachableInput> = attachables.into_iter().filter(|a| !a.is_empty()).collect();
    if filtered.is_empty() {
        record.attachment_changes_mut().insert(name, AttachmentChange::DeleteMany);
        return;
    }
    let subchanges: Vec<PendingOne> = filtered.into_iter().map(|a| PendingOne::new(name, a)).collect();
    record.attachment_changes_mut().insert(name, AttachmentChange::CreateMany(subchanges));
}

/// Loads persisted `Attachment` for a `has_one_attached` slot.
pub fn load_attachment<M: HasAttachments>(record: &M, name: &str) -> Result<Option<Attachment>> {
    let _ = M::attachment_reflections();
    if record.is_new_record() {
        return Ok(None);
    }
    Attachment::where_eq("record_type", M::MODEL_NAME).where_eq("record_id", record.id()).where_eq("name", name).first()
}

/// Loads persisted `Blob` for a `has_one_attached` slot.
pub fn load_blob<M: HasAttachments>(record: &M, name: &str) -> Result<Option<Blob>> {
    let Some(att) = load_attachment(record, name)? else {
        return Ok(None);
    };
    Blob::find_by("id", att.blob_id)
}

/// Loads persisted `Attachment`s for a `has_many_attached` slot.
pub fn load_attachments<M: HasAttachments>(record: &M, name: &str) -> Result<Vec<Attachment>> {
    let _ = M::attachment_reflections();
    if record.is_new_record() {
        return Ok(vec![]);
    }
    Attachment::where_eq("record_type", M::MODEL_NAME).where_eq("record_id", record.id()).where_eq("name", name).order("id ASC").load()
}

/// Loads persisted `Blob`s for a `has_many_attached` slot.
pub fn load_blobs<M: HasAttachments>(record: &M, name: &str) -> Result<Vec<Blob>> {
    let atts = load_attachments(record, name)?;
    if atts.is_empty() {
        return Ok(vec![]);
    }
    let ids: Vec<i64> = atts.iter().map(|a| a.blob_id).collect();
    let blobs = Blob::query().where_in("id", &ids).load()?;
    let by_id: BTreeMap<i64, Blob> = blobs.into_iter().map(|b| (b.id, b)).collect();
    Ok(atts.iter().filter_map(|a| by_id.get(&a.blob_id).cloned()).collect())
}

/// Runs immediate analysis before validation (`before_validation`).
pub fn analyze_all<M: HasAttachments>(record: &mut M) -> Result<()> {
    let _ = M::attachment_reflections();
    let mut changes = std::mem::take(record.attachment_changes_mut());
    let res = (|| -> Result<()> {
        for change in changes.changes.values_mut() {
            match change {
                AttachmentChange::CreateOne(pending) => pending.analyze_if_immediate(record)?,
                AttachmentChange::CreateMany(items) => {
                    for pending in items {
                        pending.analyze_if_immediate(record)?;
                    }
                }
                AttachmentChange::DeleteOne | AttachmentChange::DeleteMany => {}
            }
        }
        Ok(())
    })();
    *record.attachment_changes_mut() = changes;
    res
}

/// Persists all queued attachment/blob records inside the model's `save` transaction.
pub fn save_all<M: HasAttachments>(record: &mut M) -> Result<()> {
    let _ = M::attachment_reflections();
    let mut changes = std::mem::take(record.attachment_changes_mut());
    let res = (|| -> Result<()> {
        for (name, change) in &mut changes.changes {
            match change {
                AttachmentChange::DeleteOne => {
                    if let Some(existing) = load_attachment(record, name)? {
                        existing.destroy()?;
                    }
                }
                AttachmentChange::DeleteMany => {
                    for existing in load_attachments(record, name)? {
                        existing.destroy()?;
                    }
                }
                AttachmentChange::CreateOne(pending) => {
                    let blob = pending.ensure_blob(record)?;
                    if blob.is_new_record() {
                        blob.save()?;
                    }
                    let blob_id = blob.id;
                    let existing = load_attachment(record, name)?;
                    if let Some(existing) = existing {
                        if existing.blob_id == blob_id {
                            pending.saved_attachment = Some(existing);
                            continue;
                        }
                        existing.destroy()?;
                    }
                    let mut att = Attachment {
                        name: name.clone(),
                        record_type: M::MODEL_NAME.to_string(),
                        record_id: record.id(),
                        blob_id,
                        pending_upload: pending.pending_upload,
                        ..Attachment::default()
                    };
                    att.save()?;
                    pending.saved_attachment = Some(att);
                }
                AttachmentChange::CreateMany(items) => {
                    let existing = load_attachments(record, name)?;
                    let mut existing_by_blob: BTreeMap<i64, Attachment> = BTreeMap::new();
                    for att in &existing {
                        existing_by_blob.entry(att.blob_id).or_insert_with(|| att.clone());
                    }
                    let mut keep_blob_ids = Vec::with_capacity(items.len());
                    for pending in items.iter_mut() {
                        let blob = pending.ensure_blob(record)?;
                        if blob.is_new_record() {
                            blob.save()?;
                        }
                        let blob_id = blob.id;
                        keep_blob_ids.push(blob_id);
                        if let Some(existing_att) = existing_by_blob.get(&blob_id) {
                            pending.saved_attachment = Some(existing_att.clone());
                            continue;
                        }
                        let mut att = Attachment {
                            name: name.clone(),
                            record_type: M::MODEL_NAME.to_string(),
                            record_id: record.id(),
                            blob_id,
                            pending_upload: pending.pending_upload,
                            ..Attachment::default()
                        };
                        att.save()?;
                        pending.saved_attachment = Some(att);
                    }
                    for old in existing {
                        if !keep_blob_ids.contains(&old.blob_id) {
                            old.destroy()?;
                        }
                    }
                }
            }
        }
        Ok(())
    })();
    *record.attachment_changes_mut() = changes;
    res
}

/// Extracts all pending file uploads so `Model::create_or_update` can run them
/// in `after_commit` (after the DB transaction commits) and clears queued changes.
pub fn take_uploads<M: HasAttachments>(record: &mut M) -> Option<Box<dyn FnOnce() -> Result<()>>> {
    let changes = std::mem::take(record.attachment_changes_mut());
    let mut uploads: Vec<(Attachment, Arc<[u8]>)> = Vec::new();
    for change in changes.changes.into_values() {
        match change {
            AttachmentChange::CreateOne(pending) => {
                if pending.pending_upload
                    && let (Some(att), Some(bytes)) = (pending.saved_attachment, pending.local_bytes)
                {
                    uploads.push((att, bytes));
                }
            }
            AttachmentChange::CreateMany(items) => {
                for pending in items {
                    if pending.pending_upload
                        && let (Some(att), Some(bytes)) = (pending.saved_attachment, pending.local_bytes)
                    {
                        uploads.push((att, bytes));
                    }
                }
            }
            AttachmentChange::DeleteOne | AttachmentChange::DeleteMany => {}
        }
    }
    if uploads.is_empty() {
        return None;
    }
    Some(Box::new(move || {
        for (mut att, bytes) in uploads {
            att.uploaded(&bytes)?;
        }
        Ok(())
    }))
}

/// Assigns uploaded files or signed blob IDs from `Params` onto a model's
/// `has_one_attached` / `has_many_attached` slots (called from `Model::assign_attributes`).
pub fn assign_from_params<M: HasAttachments>(record: &mut M, params: &Params) {
    let reflections = M::attachment_reflections();
    for refl in reflections {
        match refl.macro_kind {
            AttachmentMacro::HasOneAttached => {
                if let Some(file) = params.file(&refl.name) {
                    set_one(record, &refl.name, AttachableInput::UploadedFile(file.clone()));
                } else if let Some(val) = params.get(&refl.name) {
                    set_one(record, &refl.name, AttachableInput::from(val));
                }
            }
            AttachmentMacro::HasManyAttached => {
                let files = params.files(&refl.name);
                let arr_key = format!("{}[]", refl.name);
                let has_param = params.contains_key(&arr_key) || params.contains_key(&refl.name);
                if !files.is_empty() || has_param {
                    let mut inputs: Vec<AttachableInput> = Vec::new();
                    for s in params.get_all(&refl.name) {
                        if !s.trim().is_empty() {
                            inputs.push(AttachableInput::SignedId(s.to_string()));
                        }
                    }
                    for f in files {
                        inputs.push(AttachableInput::UploadedFile(f.clone()));
                    }
                    set_many(record, &refl.name, inputs);
                }
            }
        }
    }
}

/// Destroys all attachments belonging to `record` when `record.destroy()` runs.
pub fn destroy_all_attachments<M: HasAttachments>(record: &M) -> Result<()> {
    let reflections = M::attachment_reflections();
    for refl in reflections {
        for att in load_attachments(record, &refl.name)? {
            att.destroy()?;
        }
    }
    Ok(())
}

fn should_analyze_immediately<M: HasAttachments>(name: &str) -> bool {
    let refl = lookup_reflection(M::MODEL_NAME, name);
    let option = refl.as_ref().and_then(|r| r.analyze);
    match option {
        Some(AnalyzeMode::Immediately) => true,
        Some(AnalyzeMode::Later | AnalyzeMode::Lazily) => false,
        None => {
            let has_immediate_variants = refl.as_ref().is_some_and(|r| r.named_variants.values().any(|v| v.process == ProcessMode::Immediately));
            has_immediate_variants || config().analyze == AnalyzeMode::Immediately
        }
    }
}
