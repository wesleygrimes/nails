//! N+1-free preloading (`with_attached_*`) implementing [`nails::assoc::Preload`].

use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::marker::PhantomData;

use nails::assoc::Preload;
use nails::error::Result;
use nails::record::Model;

use crate::models::attachment::Attachment;
use crate::models::blob::Blob;

/// Preloaded attachment paired with its [`Blob`] for N+1-free reads (`User::with_attached_avatar()`).
#[derive(Clone, Debug, serde::Serialize)]
pub struct PreloadedAttachment {
    #[serde(flatten)]
    pub attachment: Attachment,
    pub blob: Blob,
}

/// `User::WITH_ATTACHED_AVATAR`: preloads `has_one_attached` attachment + blob in 2 queries.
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

fn slot_to_json<T: serde::Serialize + 'static>(value: &(dyn Any + Send + Sync)) -> serde_json::Value {
    value.downcast_ref::<T>().map_or(serde_json::Value::Null, |v| serde_json::to_value(v).unwrap_or_default())
}

impl<M: Model> Preload<M> for WithAttachedOne<M> {
    fn name(&self) -> &'static str {
        self.name
    }

    fn preload(&self, records: &[M]) -> Result<Vec<(Box<dyn Any + Send + Sync>, fn(&(dyn Any + Send + Sync)) -> serde_json::Value)>> {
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
                let item = by_record.remove(id);
                (Box::new(item) as Box<dyn Any + Send + Sync>, slot_to_json::<Option<PreloadedAttachment>> as fn(&(dyn Any + Send + Sync)) -> serde_json::Value)
            })
            .collect())
    }
}

/// `Gallery::WITH_ATTACHED_PHOTOS`: preloads `has_many_attached` attachments + blobs in 2 queries.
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

impl<M: Model> Preload<M> for WithAttachedMany<M> {
    fn name(&self) -> &'static str {
        self.name
    }

    fn preload(&self, records: &[M]) -> Result<Vec<(Box<dyn Any + Send + Sync>, fn(&(dyn Any + Send + Sync)) -> serde_json::Value)>> {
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
                let items = by_record.remove(id).unwrap_or_default();
                (Box::new(items) as Box<dyn Any + Send + Sync>, slot_to_json::<Vec<PreloadedAttachment>> as fn(&(dyn Any + Send + Sync)) -> serde_json::Value)
            })
            .collect())
    }
}
