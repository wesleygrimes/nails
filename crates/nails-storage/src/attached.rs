//! Model attachment API (`#[has_one_attached]` / `#[has_many_attached]`):
//! attachables, reflection, transactional pending changes, proxies, and N+1-free preloading.

use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use nails::assoc::Preload;
use nails::error::{Error, Result};
use nails::storage::StorageError;
use nails::{Disposition, Model, Params, UploadedFile};
use serde_json::Value as Json;

use crate::attachment::Attachment;
use crate::blob::{Blob, CreateBlobOptions};
use crate::config::{AnalyzeMode, config};
use crate::media::Filename;
use crate::service::registry;
use crate::variant::{NamedVariant, Preview, ProcessMode, Representation, Variant, VariationInput};

// -- Attachable inputs -----------------------------------------------------

/// In-memory file payload for `attach(...)` and `set_*`.
#[derive(Clone, Debug)]
pub struct Attachable {
    pub bytes: Arc<[u8]>,
    pub filename: String,
    pub content_type: Option<String>,
    pub metadata: Option<BTreeMap<String, Json>>,
    pub identify: bool,
    pub key: Option<String>,
    pub service_name: Option<String>,
}

impl Attachable {
    pub fn new(bytes: impl Into<Vec<u8>>, filename: impl Into<String>) -> Self {
        Self {
            bytes: Arc::from(bytes.into().into_boxed_slice()),
            filename: filename.into(),
            content_type: None,
            metadata: None,
            identify: true,
            key: None,
            service_name: None,
        }
    }

    pub fn content_type(mut self, ct: impl Into<String>) -> Self {
        self.content_type = Some(ct.into());
        self
    }

    pub fn metadata(mut self, metadata: BTreeMap<String, Json>) -> Self {
        self.metadata = Some(metadata);
        self
    }

    pub fn identify(mut self, identify: bool) -> Self {
        self.identify = identify;
        self
    }

    pub fn key(mut self, key: impl Into<String>) -> Self {
        self.key = Some(key.into());
        self
    }

    pub fn service_name(mut self, name: impl Into<String>) -> Self {
        self.service_name = Some(name.into());
        self
    }
}

/// Any value that can be attached to a model (`Attachable`, `UploadedFile`, `Blob`, signed ID, or path).
#[derive(Clone, Debug)]
pub enum AttachableInput {
    Blob(Blob),
    SignedId(String),
    UploadedFile(UploadedFile),
    Attachable(Attachable),
    Path(PathBuf),
    Empty,
}

impl AttachableInput {
    pub fn is_empty(&self) -> bool {
        matches!(self, Self::Empty) || matches!(self, Self::SignedId(s) if s.trim().is_empty())
    }
}

impl From<Blob> for AttachableInput {
    fn from(b: Blob) -> Self {
        Self::Blob(b)
    }
}
impl From<UploadedFile> for AttachableInput {
    fn from(f: UploadedFile) -> Self {
        Self::UploadedFile(f)
    }
}
impl From<&UploadedFile> for AttachableInput {
    fn from(f: &UploadedFile) -> Self {
        Self::UploadedFile(f.clone())
    }
}
impl From<Attachable> for AttachableInput {
    fn from(a: Attachable) -> Self {
        Self::Attachable(a)
    }
}
impl From<PathBuf> for AttachableInput {
    fn from(p: PathBuf) -> Self {
        Self::Path(p)
    }
}
impl From<&Path> for AttachableInput {
    fn from(p: &Path) -> Self {
        Self::Path(p.to_path_buf())
    }
}
impl From<String> for AttachableInput {
    fn from(s: String) -> Self {
        if s.trim().is_empty() { Self::Empty } else { Self::SignedId(s) }
    }
}
impl From<&str> for AttachableInput {
    fn from(s: &str) -> Self {
        if s.trim().is_empty() { Self::Empty } else { Self::SignedId(s.to_string()) }
    }
}
impl<T: Into<AttachableInput>> From<Option<T>> for AttachableInput {
    fn from(opt: Option<T>) -> Self {
        opt.map_or(Self::Empty, Into::into)
    }
}

// -- Reflection ------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttachmentMacro {
    HasOneAttached,
    HasManyAttached,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AttachmentDependent {
    #[default]
    PurgeLater,
    Purge,
    None,
}

#[derive(Clone, Debug)]
pub struct AttachmentReflection {
    pub model_name: String,
    pub table_name: Option<String>,
    pub name: String,
    pub macro_kind: AttachmentMacro,
    pub dependent: AttachmentDependent,
    pub service_name: Option<String>,
    pub analyze: Option<AnalyzeMode>,
    pub strict_loading: bool,
    pub named_variants: BTreeMap<String, NamedVariant>,
}

impl AttachmentReflection {
    pub fn new(
        model_name: impl Into<String>,
        name: impl Into<String>,
        macro_kind: AttachmentMacro,
        dependent: AttachmentDependent,
        service_name: Option<String>,
        analyze: Option<AnalyzeMode>,
        strict_loading: bool,
    ) -> Self {
        Self {
            model_name: model_name.into(),
            table_name: None,
            name: name.into(),
            macro_kind,
            dependent,
            service_name,
            analyze,
            strict_loading,
            named_variants: BTreeMap::new(),
        }
    }

    pub fn set_table(&mut self, table_name: impl Into<String>) -> &mut Self {
        self.table_name = Some(table_name.into());
        self
    }

    pub fn add_variant(&mut self, name: impl Into<String>, variant: NamedVariant) -> &mut Self {
        self.named_variants.insert(name.into(), variant);
        self
    }
}

static REFLECTIONS: RwLock<BTreeMap<(String, String), AttachmentReflection>> = RwLock::new(BTreeMap::new());

pub fn register_model_reflections(reflections: &[AttachmentReflection]) {
    {
        let guard = REFLECTIONS.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        if reflections.iter().all(|r| guard.contains_key(&(r.model_name.clone(), r.name.clone()))) {
            return;
        }
    }
    let mut guard = REFLECTIONS.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    for r in reflections {
        let key = (r.model_name.clone(), r.name.clone());
        guard
            .entry(key)
            .and_modify(|existing| {
                let mut merged = r.named_variants.clone();
                for (vk, vv) in &existing.named_variants {
                    merged.entry(vk.clone()).or_insert_with(|| vv.clone());
                }
                *existing = r.clone();
                existing.named_variants = merged;
            })
            .or_insert_with(|| r.clone());
    }
}

pub fn lookup_reflection(model_name: &str, name: &str) -> Option<AttachmentReflection> {
    REFLECTIONS.read().unwrap_or_else(std::sync::PoisonError::into_inner).get(&(model_name.to_string(), name.to_string())).cloned()
}

/// Explicitly registers a model's attachment reflections at boot so standalone
/// `Attachment` queries (before the owner model is touched) see `dependent` and named variants.
pub fn register_model<M: HasAttachments>() {
    let _ = M::attachment_reflections();
}

pub fn register_named_variant<M: Model + HasAttachments>(attachment_name: &str, variant_name: impl Into<String>, variant: NamedVariant) {
    let _ = M::attachment_reflections();
    let mut guard = REFLECTIONS.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(refl) = guard.get_mut(&(M::MODEL_NAME.to_string(), attachment_name.to_string())) {
        refl.named_variants.insert(variant_name.into(), variant);
    }
}

// -- HasAttachments & transactional changes --------------------------------

pub trait HasAttachments: Model {
    fn attachment_changes(&self) -> &AttachmentChanges;
    fn attachment_changes_mut(&mut self) -> &mut AttachmentChanges;
    fn attachment_reflections() -> Vec<AttachmentReflection>;
    fn resolve_service_name(&self, _name: &str) -> Result<Option<String>> {
        Ok(None)
    }
}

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

pub fn into_optional_service_name(v: impl IntoOptionalServiceName) -> Option<String> {
    v.into_optional_service_name()
}

#[derive(Clone, Debug)]
enum PendingState {
    Staged(Box<AttachableInput>),
    Prepared { blob: Box<Blob>, dirty: bool, upload: Option<Arc<[u8]>> },
    Saved { blob: Box<Blob>, attachment: Box<Attachment>, upload: Arc<[u8]> },
    Uploaded { blob: Box<Blob> },
}

#[derive(Clone, Debug)]
pub struct PendingOne {
    name: String,
    state: PendingState,
}

impl PendingOne {
    fn new(name: impl Into<String>, attachable: AttachableInput) -> Self {
        Self { name: name.into(), state: PendingState::Staged(Box::new(attachable)) }
    }

    fn ensure_prepared<M: HasAttachments>(&mut self, record: &M) -> Result<()> {
        let PendingState::Staged(ref attachable) = self.state else {
            return Ok(());
        };
        let service_name = record.resolve_service_name(&self.name)?;
        if let Some(ref svc) = service_name
            && !registry().contains(svc)
        {
            return Err(Error::Storage(StorageError::Configuration(format!("Cannot configure service {svc:?} for {}#{}", M::MODEL_NAME, self.name))));
        }

        let (mut blob, upload) = match attachable.as_ref() {
            AttachableInput::Blob(existing) => (existing.clone(), None),
            AttachableInput::SignedId(signed) => (Blob::find_signed_for_attach(signed)?, None),
            AttachableInput::UploadedFile(file) => {
                let mut opts = CreateBlobOptions::new(&file.original_filename);
                if let Some(ct) = &file.content_type {
                    opts = opts.content_type(ct);
                }
                if let Some(svc) = service_name {
                    opts = opts.service_name(svc);
                }
                (Blob::build_after_unfurling(file.bytes(), opts)?, Some(Arc::clone(&file.bytes)))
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
                (Blob::build_after_unfurling(&att.bytes, opts)?, Some(Arc::clone(&att.bytes)))
            }
            AttachableInput::Path(path) => {
                let bytes = std::fs::read(path)?;
                let filename = path.file_name().and_then(|n| n.to_str()).unwrap_or("file").to_string();
                let mut opts = CreateBlobOptions::new(filename);
                if let Some(svc) = service_name {
                    opts = opts.service_name(svc);
                }
                (Blob::build_after_unfurling(&bytes, opts)?, Some(Arc::from(bytes.into_boxed_slice())))
            }
            AttachableInput::Empty => return Err(Error::Storage(StorageError::Error("Cannot build blob from empty attachable".into()))),
        };

        let mut dirty = false;
        if !blob.is_identified() && blob.is_persisted() {
            blob.identify_without_saving()?;
            dirty = true;
        }
        self.state = PendingState::Prepared { blob: Box::new(blob), dirty, upload };
        Ok(())
    }

    fn blob(&self) -> Option<&Blob> {
        match &self.state {
            PendingState::Staged(_) => None,
            PendingState::Prepared { blob, .. } | PendingState::Saved { blob, .. } | PendingState::Uploaded { blob } => Some(blob),
        }
    }

    fn preview_blob<M: HasAttachments>(&self, record: &M) -> Result<Blob> {
        if let Some(blob) = self.blob() {
            return Ok(blob.clone());
        }
        let mut copy = self.clone();
        copy.ensure_prepared(record)?;
        Ok(copy.blob().cloned().unwrap_or_else(|| unreachable!()))
    }

    fn prepare<M: HasAttachments>(&mut self, record: &M) -> Result<()> {
        self.ensure_prepared(record)?;
        self.analyze_if_immediate(record)
    }

    fn analyze_if_immediate<M: HasAttachments>(&mut self, record: &M) -> Result<()> {
        if !should_analyze_immediately::<M>(&self.name) {
            return Ok(());
        }
        self.ensure_prepared(record)?;
        if let PendingState::Prepared { blob, dirty, upload } = &mut self.state
            && !blob.is_analyzed()
        {
            if let Some(bytes) = upload.as_ref() {
                let key = blob.key.clone();
                crate::blob::with_staged_bytes(&key, Arc::clone(bytes), || blob.analyze_without_saving())?;
            } else if blob.is_persisted() {
                blob.analyze_without_saving()?;
                *dirty = true;
            }
        }
        Ok(())
    }

    /// Persists the blob and attachment row (reusing `existing` if it already points to the same blob),
    /// transitioning `Prepared -> Saved` (or `Uploaded` when no upload is needed).
    fn persist<M: HasAttachments>(&mut self, record: &M, existing: Option<Attachment>, replace_existing: bool) -> Result<i64> {
        self.ensure_prepared(record)?;
        match &self.state {
            PendingState::Saved { blob, .. } | PendingState::Uploaded { blob, .. } => return Ok(blob.id),
            PendingState::Staged(_) => unreachable!(),
            PendingState::Prepared { .. } => {}
        }

        let PendingState::Prepared { mut blob, dirty, upload } = std::mem::replace(&mut self.state, PendingState::Staged(Box::new(AttachableInput::Empty)))
        else {
            unreachable!()
        };
        let save_res = (|| -> Result<PendingState> {
            if blob.is_new_record() || dirty {
                blob.save()?;
            }
            let blob_id = blob.id;
            if let Some(existing) = existing {
                if existing.blob_id == blob_id {
                    return Ok(match upload {
                        Some(bytes) => PendingState::Saved { blob, attachment: Box::new(existing), upload: bytes },
                        None => PendingState::Uploaded { blob },
                    });
                }
                if replace_existing {
                    existing.destroy()?;
                }
            }
            let mut att = Attachment {
                name: self.name.clone(),
                record_type: M::MODEL_NAME.to_string(),
                record_id: record.id(),
                blob_id,
                pending_upload: upload.is_some(),
                ..Attachment::default()
            };
            att.save()?;
            Ok(match upload {
                Some(bytes) => PendingState::Saved { blob, attachment: Box::new(att), upload: bytes },
                None => PendingState::Uploaded { blob },
            })
        })();

        match save_res {
            Ok(next) => {
                let blob_id = match &next {
                    PendingState::Saved { blob, .. } | PendingState::Uploaded { blob } => blob.id,
                    _ => unreachable!(),
                };
                self.state = next;
                Ok(blob_id)
            }
            Err(err) => Err(err),
        }
    }

    fn take_upload(self) -> Option<(Attachment, Arc<[u8]>)> {
        match self.state {
            PendingState::Saved { attachment, upload, .. } => Some((*attachment, upload)),
            _ => None,
        }
    }

    fn needs_upload(&self) -> bool {
        matches!(self.state, PendingState::Saved { .. })
    }

    fn upload_if_needed(&mut self) -> Result<()> {
        let PendingState::Saved { blob, mut attachment, upload } = std::mem::replace(&mut self.state, PendingState::Staged(Box::new(AttachableInput::Empty)))
        else {
            return Ok(());
        };
        match attachment.uploaded(&upload) {
            Ok(()) => {
                self.state = PendingState::Uploaded { blob };
                Ok(())
            }
            Err(err) => {
                self.state = PendingState::Saved { blob, attachment, upload };
                Err(err)
            }
        }
    }
}

#[derive(Clone, Debug)]
pub enum AttachmentChange {
    CreateOne(Box<PendingOne>),
    CreateMany(Vec<PendingOne>),
    DeleteOne,
    DeleteMany,
}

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
    pub fn insert(&mut self, name: impl Into<String>, change: AttachmentChange) {
        self.changes.insert(name.into(), change);
    }
    pub fn clear(&mut self) {
        self.changes.clear();
    }
}

pub fn set_one<M: HasAttachments>(record: &mut M, name: &str, attachable: AttachableInput) {
    let _ = M::attachment_reflections();
    let change = if attachable.is_empty() { AttachmentChange::DeleteOne } else { AttachmentChange::CreateOne(Box::new(PendingOne::new(name, attachable))) };
    record.attachment_changes_mut().insert(name, change);
}

pub fn set_many<M: HasAttachments>(record: &mut M, name: &str, attachables: Vec<AttachableInput>) {
    let _ = M::attachment_reflections();
    let filtered: Vec<AttachableInput> = attachables.into_iter().filter(|a| !a.is_empty()).collect();
    if filtered.is_empty() {
        record.attachment_changes_mut().insert(name, AttachmentChange::DeleteMany);
    } else {
        let items = filtered.into_iter().map(|a| PendingOne::new(name, a)).collect();
        record.attachment_changes_mut().insert(name, AttachmentChange::CreateMany(items));
    }
}

fn check_strict_loading<M: HasAttachments>(record: &M, name: &str) -> Result<()> {
    if record.is_persisted() && lookup_reflection(M::MODEL_NAME, name).is_some_and(|r| r.strict_loading) {
        return Err(Error::Storage(StorageError::StrictLoadingViolation(format!(
            "{}#{name} is marked for strict_loading and cannot be lazily loaded; preload with {}::with_attached_{name}()",
            M::MODEL_NAME,
            M::MODEL_NAME
        ))));
    }
    Ok(())
}

fn load_attachment_unchecked<M: HasAttachments>(record: &M, name: &str) -> Result<Option<Attachment>> {
    let _ = M::attachment_reflections();
    if record.is_new_record() {
        return Ok(None);
    }
    Attachment::where_eq("record_type", M::MODEL_NAME).where_eq("record_id", record.id()).where_eq("name", name).first()
}

fn load_attachments_unchecked<M: HasAttachments>(record: &M, name: &str) -> Result<Vec<Attachment>> {
    let _ = M::attachment_reflections();
    if record.is_new_record() {
        return Ok(vec![]);
    }
    Attachment::where_eq("record_type", M::MODEL_NAME).where_eq("record_id", record.id()).where_eq("name", name).order("id ASC").load()
}

fn load_blobs_unchecked<M: HasAttachments>(record: &M, name: &str) -> Result<Vec<Blob>> {
    let atts = load_attachments_unchecked(record, name)?;
    if atts.is_empty() {
        return Ok(vec![]);
    }
    let ids: Vec<i64> = atts.iter().map(|a| a.blob_id).collect();
    let by_id: BTreeMap<i64, Blob> = Blob::query().where_in("id", &ids).load()?.into_iter().map(|b| (b.id, b)).collect();
    Ok(atts.iter().filter_map(|a| by_id.get(&a.blob_id).cloned()).collect())
}

pub fn load_attachment<M: HasAttachments>(record: &M, name: &str) -> Result<Option<Attachment>> {
    let _ = M::attachment_reflections();
    check_strict_loading(record, name)?;
    load_attachment_unchecked(record, name)
}

pub fn load_blob<M: HasAttachments>(record: &M, name: &str) -> Result<Option<Blob>> {
    let Some(att) = load_attachment(record, name)? else { return Ok(None) };
    Blob::find_by("id", att.blob_id)
}

pub fn load_attachments<M: HasAttachments>(record: &M, name: &str) -> Result<Vec<Attachment>> {
    let _ = M::attachment_reflections();
    check_strict_loading(record, name)?;
    load_attachments_unchecked(record, name)
}

pub fn load_blobs<M: HasAttachments>(record: &M, name: &str) -> Result<Vec<Blob>> {
    let _ = M::attachment_reflections();
    check_strict_loading(record, name)?;
    load_blobs_unchecked(record, name)
}

pub fn analyze_all<M: HasAttachments>(record: &mut M) -> Result<()> {
    let _ = M::attachment_reflections();
    let mut changes = std::mem::take(record.attachment_changes_mut());
    let res = (|| -> Result<()> {
        for change in changes.changes.values_mut() {
            match change {
                AttachmentChange::CreateOne(p) => p.prepare(record)?,
                AttachmentChange::CreateMany(items) => {
                    for p in items {
                        p.prepare(record)?;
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

pub fn save_all<M: HasAttachments>(record: &mut M) -> Result<()> {
    let _ = M::attachment_reflections();
    let mut changes = std::mem::take(record.attachment_changes_mut());
    let res = (|| -> Result<()> {
        for (name, change) in &mut changes.changes {
            match change {
                AttachmentChange::DeleteOne => {
                    if let Some(existing) = load_attachment_unchecked(record, name)? {
                        existing.destroy()?;
                    }
                }
                AttachmentChange::DeleteMany => {
                    for existing in load_attachments_unchecked(record, name)? {
                        existing.destroy()?;
                    }
                }
                AttachmentChange::CreateOne(pending) => {
                    // On Postgres, lock the owner row so concurrent singular replacements serialize cleanly.
                    if record.is_persisted() {
                        nails::record::with_connection(|c| {
                            if c.dialect() == nails::db::Dialect::Postgres {
                                let _ =
                                    c.query(&format!(r#"SELECT 1 FROM "{}" WHERE "id" = ? FOR UPDATE"#, M::TABLE), &[nails::db::Value::Integer(record.id())])?;
                            }
                            Ok(())
                        })?;
                    }
                    let existing = load_attachment_unchecked(record, name)?;
                    let _ = pending.persist(record, existing, true)?;
                }
                AttachmentChange::CreateMany(items) => {
                    let existing = load_attachments_unchecked(record, name)?;
                    let by_blob: BTreeMap<i64, Attachment> = existing.iter().map(|a| (a.blob_id, a.clone())).collect();
                    let mut keep = Vec::with_capacity(items.len());
                    for pending in items.iter_mut() {
                        pending.ensure_prepared(record)?;
                        let existing_for_blob = pending.blob().and_then(|b| by_blob.get(&b.id).cloned());
                        let blob_id = pending.persist(record, existing_for_blob, false)?;
                        keep.push(blob_id);
                    }
                    for old in existing {
                        if !keep.contains(&old.blob_id) {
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

pub fn take_uploads<M: HasAttachments>(record: &mut M) -> Option<Box<dyn FnOnce() -> Result<()>>> {
    let changes = std::mem::take(record.attachment_changes_mut());
    let mut uploads: Vec<(Attachment, Arc<[u8]>)> = Vec::new();
    for change in changes.changes.into_values() {
        match change {
            AttachmentChange::CreateOne(p) => {
                if let Some(u) = p.take_upload() {
                    uploads.push(u);
                }
            }
            AttachmentChange::CreateMany(items) => uploads.extend(items.into_iter().filter_map(PendingOne::take_upload)),
            AttachmentChange::DeleteOne | AttachmentChange::DeleteMany => {}
        }
    }
    if uploads.is_empty() {
        return None;
    }
    Some(Box::new(move || {
        let mut first_err: Option<Error> = None;
        for (mut att, bytes) in uploads {
            if let Err(err) = att.uploaded(&bytes)
                && first_err.is_none()
            {
                first_err = Some(err);
            }
        }
        first_err.map_or(Ok(()), Err)
    }))
}

/// Runs all pending post-commit uploads independently after top-level `save()` commits.
/// Succeeded uploads are cleared; failed uploads remain on `record` so calling `save()`
/// again retries only the unfinished files without duplicating database rows.
pub fn upload_pending<M: HasAttachments>(record: &mut M) -> Result<()> {
    let changes = std::mem::take(record.attachment_changes_mut());
    let mut remaining = AttachmentChanges::default();
    let mut first_err: Option<Error> = None;

    for (name, change) in changes.changes {
        match change {
            AttachmentChange::CreateOne(mut p) => {
                if let Err(err) = p.upload_if_needed() {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                    remaining.insert(name, AttachmentChange::CreateOne(p));
                }
            }
            AttachmentChange::CreateMany(mut items) => {
                for p in &mut items {
                    if let Err(err) = p.upload_if_needed()
                        && first_err.is_none()
                    {
                        first_err = Some(err);
                    }
                }
                // Keep already-uploaded siblings only if a sibling failed, so retrying save() preserves the full attachment set.
                if items.iter().any(PendingOne::needs_upload) {
                    remaining.insert(name, AttachmentChange::CreateMany(items));
                }
            }
            AttachmentChange::DeleteOne | AttachmentChange::DeleteMany => {}
        }
    }

    *record.attachment_changes_mut() = remaining;
    first_err.map_or(Ok(()), Err)
}

pub fn assign_from_params<M: HasAttachments>(record: &mut M, params: &Params) {
    for refl in M::attachment_reflections() {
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
                if !files.is_empty() || params.contains_key(&format!("{}[]", refl.name)) || params.contains_key(&refl.name) {
                    let mut inputs: Vec<AttachableInput> =
                        params.get_all(&refl.name).into_iter().filter(|s| !s.trim().is_empty()).map(|s| AttachableInput::SignedId(s.to_string())).collect();
                    inputs.extend(files.iter().cloned().map(AttachableInput::UploadedFile));
                    set_many(record, &refl.name, inputs);
                }
            }
        }
    }
}

pub fn destroy_all_attachments<M: HasAttachments>(record: &M) -> Result<()> {
    for refl in M::attachment_reflections() {
        for att in load_attachments_unchecked(record, &refl.name)? {
            att.destroy()?;
        }
    }
    Ok(())
}

fn should_analyze_immediately<M: HasAttachments>(name: &str) -> bool {
    let refl = lookup_reflection(M::MODEL_NAME, name);
    match refl.as_ref().and_then(|r| r.analyze) {
        Some(AnalyzeMode::Immediately) => true,
        Some(AnalyzeMode::Later | AnalyzeMode::Lazily) => false,
        None => {
            let has_immediate = refl.as_ref().is_some_and(|r| r.named_variants.values().any(|v| v.process == ProcessMode::Immediately));
            has_immediate || config().analyze == AnalyzeMode::Immediately
        }
    }
}

// -- AttachedOne / AttachedMany proxies ------------------------------------

pub struct AttachedOne<'a, M: HasAttachments> {
    name: &'static str,
    record: &'a mut M,
}

impl<'a, M: HasAttachments> AttachedOne<'a, M> {
    pub fn new(name: &'static str, record: &'a mut M) -> Self {
        Self { name, record }
    }

    pub fn attach(&mut self, attachable: impl Into<AttachableInput>) -> Result<()> {
        set_one(self.record, self.name, attachable.into());
        if self.record.is_persisted() {
            self.record.save()?;
        }
        Ok(())
    }

    pub fn purge(&mut self) -> Result<()> {
        self.record.attachment_changes_mut().changes.remove(self.name);
        if let Some(att) = load_attachment_unchecked(self.record, self.name)? {
            att.purge()?;
        }
        Ok(())
    }

    pub fn purge_later(&mut self) -> Result<()> {
        self.record.attachment_changes_mut().changes.remove(self.name);
        if let Some(att) = load_attachment_unchecked(self.record, self.name)? {
            att.purge_later()?;
        }
        Ok(())
    }

    pub fn detach(&mut self) -> Result<()> {
        self.record.attachment_changes_mut().changes.remove(self.name);
        if let Some(att) = load_attachment_unchecked(self.record, self.name)? {
            att.delete()?;
        }
        Ok(())
    }

    pub fn as_ref(&self) -> AttachedOneRef<'_, M> {
        AttachedOneRef::new(self.name, self.record)
    }
}

pub struct AttachedOneRef<'a, M: HasAttachments> {
    name: &'static str,
    record: &'a M,
}

impl<'a, M: HasAttachments> AttachedOneRef<'a, M> {
    pub fn new(name: &'static str, record: &'a M) -> Self {
        Self { name, record }
    }

    pub fn attachment(&self) -> Result<Option<Attachment>> {
        load_attachment(self.record, self.name)
    }

    pub fn blob(&self) -> Result<Option<Blob>> {
        match self.record.attachment_changes().get(self.name) {
            Some(AttachmentChange::CreateOne(p)) => Ok(Some(p.preview_blob(self.record)?)),
            Some(AttachmentChange::DeleteOne) => Ok(None),
            _ => load_blob(self.record, self.name),
        }
    }

    pub fn is_attached(&self) -> Result<bool> {
        if let Some(change) = self.record.attachment_changes().get(self.name) {
            return Ok(matches!(change, AttachmentChange::CreateOne(_)));
        }
        Ok(self.attachment()?.is_some())
    }

    pub fn is_blank(&self) -> Result<bool> {
        Ok(!self.is_attached()?)
    }

    fn require_attachment(&self) -> Result<Attachment> {
        self.attachment()?.ok_or_else(|| Error::Storage(StorageError::FileNotFound(format!("{}#{} is not attached", M::MODEL_NAME, self.name))))
    }

    fn require_blob(&self) -> Result<Blob> {
        self.blob()?.ok_or_else(|| Error::Storage(StorageError::FileNotFound(format!("{}#{} is not attached", M::MODEL_NAME, self.name))))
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
    pub fn download(&self) -> Result<Vec<u8>> {
        self.require_blob()?.download()
    }
    pub fn open<T>(&self, tmpdir: Option<&Path>, f: impl FnMut(&Path) -> Result<T>) -> Result<T> {
        self.require_blob()?.open(tmpdir, f)
    }
    pub fn url(&self, expires_in: Option<Duration>, disposition: Disposition) -> Result<String> {
        self.require_blob()?.url(expires_in, disposition, None)
    }
    pub fn variant(&self, input: impl Into<VariationInput>) -> Result<Variant> {
        self.require_attachment()?.variant(input)
    }
    pub fn preview(&self, input: impl Into<crate::variant::Variation>) -> Result<Preview> {
        self.require_blob()?.preview(input)
    }
    pub fn representation(&self, input: impl Into<VariationInput>) -> Result<Representation> {
        self.require_attachment()?.representation(input)
    }
}

pub struct AttachedMany<'a, M: HasAttachments> {
    name: &'static str,
    record: &'a mut M,
}

impl<'a, M: HasAttachments> AttachedMany<'a, M> {
    pub fn new(name: &'static str, record: &'a mut M) -> Self {
        Self { name, record }
    }

    pub fn attach<I, T>(&mut self, attachables: I) -> Result<()>
    where
        I: IntoIterator<Item = T>,
        T: Into<AttachableInput>,
    {
        let _ = M::attachment_reflections();
        let mut items: Vec<PendingOne> = match self.record.attachment_changes_mut().changes.remove(self.name) {
            Some(AttachmentChange::CreateMany(existing)) => existing,
            Some(AttachmentChange::DeleteMany) => Vec::new(),
            _ => load_blobs_unchecked(self.record, self.name)?.into_iter().map(|b| PendingOne::new(self.name, AttachableInput::Blob(b))).collect(),
        };
        for attachable in attachables {
            let input = attachable.into();
            if !input.is_empty() {
                items.push(PendingOne::new(self.name, input));
            }
        }
        if items.is_empty() {
            self.record.attachment_changes_mut().insert(self.name, AttachmentChange::DeleteMany);
        } else {
            self.record.attachment_changes_mut().insert(self.name, AttachmentChange::CreateMany(items));
        }
        if self.record.is_persisted() {
            self.record.save()?;
        }
        Ok(())
    }

    pub fn purge(&mut self) -> Result<()> {
        self.record.attachment_changes_mut().changes.remove(self.name);
        for att in load_attachments_unchecked(self.record, self.name)? {
            att.purge()?;
        }
        Ok(())
    }

    pub fn purge_later(&mut self) -> Result<()> {
        self.record.attachment_changes_mut().changes.remove(self.name);
        for att in load_attachments_unchecked(self.record, self.name)? {
            att.purge_later()?;
        }
        Ok(())
    }

    pub fn detach(&mut self) -> Result<()> {
        self.record.attachment_changes_mut().changes.remove(self.name);
        for att in load_attachments_unchecked(self.record, self.name)? {
            att.delete()?;
        }
        Ok(())
    }

    pub fn as_ref(&self) -> AttachedManyRef<'_, M> {
        AttachedManyRef::new(self.name, self.record)
    }
}

pub struct AttachedManyRef<'a, M: HasAttachments> {
    name: &'static str,
    record: &'a M,
}

impl<'a, M: HasAttachments> AttachedManyRef<'a, M> {
    pub fn new(name: &'static str, record: &'a M) -> Self {
        Self { name, record }
    }

    pub fn attachments(&self) -> Result<Vec<Attachment>> {
        load_attachments(self.record, self.name)
    }

    pub fn blobs(&self) -> Result<Vec<Blob>> {
        match self.record.attachment_changes().get(self.name) {
            Some(AttachmentChange::CreateMany(items)) => items.iter().map(|p| p.preview_blob(self.record)).collect(),
            Some(AttachmentChange::DeleteMany) => Ok(vec![]),
            _ => load_blobs(self.record, self.name),
        }
    }

    pub fn is_attached(&self) -> Result<bool> {
        if let Some(change) = self.record.attachment_changes().get(self.name) {
            return Ok(matches!(change, AttachmentChange::CreateMany(v) if !v.is_empty()));
        }
        Ok(!self.attachments()?.is_empty())
    }

    pub fn count(&self) -> Result<usize> {
        if let Some(change) = self.record.attachment_changes().get(self.name) {
            return Ok(match change {
                AttachmentChange::CreateMany(v) => v.len(),
                AttachmentChange::DeleteMany => 0,
                _ => 0,
            });
        }
        Ok(self.attachments()?.len())
    }
}

// -- Preloading (`with_attached_*`) ----------------------------------------

#[derive(Clone, Debug, serde::Serialize)]
pub struct PreloadedAttachment {
    #[serde(flatten)]
    pub attachment: Attachment,
    pub blob: Blob,
}

fn slot_to_json<T: serde::Serialize + 'static>(value: &(dyn Any + Send + Sync)) -> serde_json::Value {
    value.downcast_ref::<T>().map_or(serde_json::Value::Null, |v| serde_json::to_value(v).unwrap_or_default())
}

pub struct WithAttachedOne<M> {
    pub name: &'static str,
    _marker: PhantomData<fn() -> M>,
}
impl<M> Clone for WithAttachedOne<M> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<M> Copy for WithAttachedOne<M> {}
impl<M> WithAttachedOne<M> {
    pub const fn new(name: &'static str) -> Self {
        Self { name, _marker: PhantomData }
    }
}

impl<M: HasAttachments> Preload<M> for WithAttachedOne<M> {
    fn name(&self) -> &'static str {
        self.name
    }

    fn preload(&self, records: &[M]) -> Result<Vec<(Box<dyn Any + Send + Sync>, fn(&(dyn Any + Send + Sync)) -> serde_json::Value)>> {
        let _ = M::attachment_reflections();
        if records.is_empty() {
            return Ok(vec![]);
        }
        let ids: Vec<i64> = records.iter().map(Model::id).collect();
        let atts = Attachment::where_eq("record_type", M::MODEL_NAME).where_eq("name", self.name).where_in("record_id", &ids).load()?;
        let blob_ids: Vec<i64> = atts.iter().map(|a| a.blob_id).collect();
        let blobs: BTreeMap<i64, Blob> =
            if blob_ids.is_empty() { BTreeMap::new() } else { Blob::query().where_in("id", &blob_ids).load()?.into_iter().map(|b| (b.id, b)).collect() };
        let mut by_record: HashMap<i64, PreloadedAttachment> = HashMap::new();
        for att in atts {
            if let Some(blob) = blobs.get(&att.blob_id) {
                by_record.entry(att.record_id).or_insert_with(|| PreloadedAttachment { attachment: att, blob: blob.clone() });
            }
        }
        Ok(ids
            .iter()
            .map(|id| {
                (
                    Box::new(by_record.remove(id)) as Box<dyn Any + Send + Sync>,
                    slot_to_json::<Option<PreloadedAttachment>> as fn(&(dyn Any + Send + Sync)) -> serde_json::Value,
                )
            })
            .collect())
    }
}

pub struct WithAttachedMany<M> {
    pub name: &'static str,
    _marker: PhantomData<fn() -> M>,
}
impl<M> Clone for WithAttachedMany<M> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<M> Copy for WithAttachedMany<M> {}
impl<M> WithAttachedMany<M> {
    pub const fn new(name: &'static str) -> Self {
        Self { name, _marker: PhantomData }
    }
}

impl<M: HasAttachments> Preload<M> for WithAttachedMany<M> {
    fn name(&self) -> &'static str {
        self.name
    }

    fn preload(&self, records: &[M]) -> Result<Vec<(Box<dyn Any + Send + Sync>, fn(&(dyn Any + Send + Sync)) -> serde_json::Value)>> {
        let _ = M::attachment_reflections();
        if records.is_empty() {
            return Ok(vec![]);
        }
        let ids: Vec<i64> = records.iter().map(Model::id).collect();
        let atts = Attachment::where_eq("record_type", M::MODEL_NAME).where_eq("name", self.name).where_in("record_id", &ids).order("id ASC").load()?;
        let blob_ids: Vec<i64> = atts.iter().map(|a| a.blob_id).collect();
        let blobs: BTreeMap<i64, Blob> =
            if blob_ids.is_empty() { BTreeMap::new() } else { Blob::query().where_in("id", &blob_ids).load()?.into_iter().map(|b| (b.id, b)).collect() };
        let mut by_record: HashMap<i64, Vec<PreloadedAttachment>> = HashMap::new();
        for att in atts {
            if let Some(blob) = blobs.get(&att.blob_id) {
                by_record.entry(att.record_id).or_default().push(PreloadedAttachment { attachment: att, blob: blob.clone() });
            }
        }
        Ok(ids
            .iter()
            .map(|id| {
                (
                    Box::new(by_record.remove(id).unwrap_or_default()) as Box<dyn Any + Send + Sync>,
                    slot_to_json::<Vec<PreloadedAttachment>> as fn(&(dyn Any + Send + Sync)) -> serde_json::Value,
                )
            })
            .collect())
    }
}
