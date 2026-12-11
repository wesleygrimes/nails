//! Active Storage background jobs (`app/jobs/active_storage/*`):
//! [`AnalyzeJob`], [`PurgeJob`], [`MirrorJob`], [`TransformJob`],
//! [`CreateVariantsJob`], [`SyncMetadataJob`], and [`PreviewImageJob`].

use std::collections::HashSet;
use std::sync::{Mutex, OnceLock};

use nails::jobs::Jobs;
use nails::prelude::*;
use nails::storage::StorageError;
use serde::{Deserialize, Serialize};

use crate::config::config;
use crate::models::blob::Blob;
use crate::models::variation::Transformations;
use crate::service::fetch_service;

/// Interns user-configured queue names from [`crate::config::QueueConfig`] so
/// [`Job::queue`] can return a borrowed `&str` for arbitrary queue names.
fn intern_queue(configured: Option<&str>) -> &'static str {
    let Some(name) = configured else {
        return "default";
    };
    static INTERN: OnceLock<Mutex<HashSet<&'static str>>> = OnceLock::new();
    let mut set = INTERN.get_or_init(|| Mutex::new(HashSet::new())).lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(&existing) = set.get(name) {
        return existing;
    }
    let leaked: &'static str = Box::leak(name.to_string().into_boxed_str());
    set.insert(leaked);
    leaked
}

fn is_record_not_found(err: &Error) -> bool {
    matches!(err, Error::RecordNotFound(_)) || matches!(err, Error::Job(JobError::Deserialization(_)))
}

fn is_integrity_error(err: &Error) -> bool {
    matches!(err, Error::Storage(StorageError::Integrity(_)))
}

fn is_deadlock_error(err: &Error) -> bool {
    match err {
        Error::Database(msg) => {
            let m = msg.to_ascii_lowercase();
            m.contains("deadlock") || m.contains("locked") || m.contains("busy")
        }
        _ => false,
    }
}

/// `ActiveStorage::AnalyzeJob`
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AnalyzeJob {
    pub blob: RecordRef<Blob>,
}

impl Job for AnalyzeJob {
    fn name() -> &'static str {
        "ActiveStorage::AnalyzeJob"
    }

    fn queue(&self) -> &str {
        intern_queue(config().queues.analysis.as_deref())
    }

    fn on_error(&self, _ctx: &JobCtx, err: &Error) -> OnError {
        if is_record_not_found(err) {
            OnError::Discard
        } else if is_integrity_error(err) {
            OnError::retry_polynomial(10)
        } else {
            OnError::Fail
        }
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        let mut blob = self.blob.load()?;
        blob.analyze()
    }
}

/// `ActiveStorage::PurgeJob`
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PurgeJob {
    pub blob: RecordRef<Blob>,
}

impl Job for PurgeJob {
    fn name() -> &'static str {
        "ActiveStorage::PurgeJob"
    }

    fn queue(&self) -> &str {
        intern_queue(config().queues.purge.as_deref())
    }

    fn on_error(&self, _ctx: &JobCtx, err: &Error) -> OnError {
        if is_record_not_found(err) {
            OnError::Discard
        } else if is_deadlock_error(err) {
            OnError::retry_polynomial(10)
        } else {
            OnError::Fail
        }
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        let blob = self.blob.load()?;
        blob.purge()
    }
}

/// `ActiveStorage::MirrorJob`
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MirrorJob {
    pub key: String,
    pub checksum: Option<String>,
    #[serde(default)]
    pub service_name: Option<String>,
}

impl Job for MirrorJob {
    fn name() -> &'static str {
        "ActiveStorage::MirrorJob"
    }

    fn queue(&self) -> &str {
        intern_queue(config().queues.mirror.as_deref())
    }

    fn on_error(&self, _ctx: &JobCtx, err: &Error) -> OnError {
        if matches!(err, Error::Storage(StorageError::FileNotFound(_))) {
            OnError::Discard
        } else if is_integrity_error(err) {
            OnError::retry_polynomial(10)
        } else {
            OnError::Fail
        }
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        let svc = fetch_service(self.service_name.as_deref())?;
        svc.mirror(&self.key, self.checksum.as_deref())
    }
}

/// `ActiveStorage::TransformJob`
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransformJob {
    pub blob: RecordRef<Blob>,
    pub transformations: Transformations,
}

impl Job for TransformJob {
    fn name() -> &'static str {
        "ActiveStorage::TransformJob"
    }

    fn queue(&self) -> &str {
        intern_queue(config().queues.transform.as_deref())
    }

    fn on_error(&self, _ctx: &JobCtx, err: &Error) -> OnError {
        if is_record_not_found(err) {
            OnError::Discard
        } else if is_integrity_error(err) {
            OnError::retry_polynomial(10)
        } else {
            OnError::Fail
        }
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        let blob = self.blob.load()?;
        let _ = blob.representation(self.transformations.clone())?.processed()?;
        Ok(())
    }
}

/// `ActiveStorage::CreateVariantsJob`
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateVariantsJob {
    pub blob: RecordRef<Blob>,
    pub variants: Vec<Transformations>,
    pub immediately: bool,
}

impl Job for CreateVariantsJob {
    fn name() -> &'static str {
        "ActiveStorage::CreateVariantsJob"
    }

    fn queue(&self) -> &str {
        intern_queue(config().queues.transform.as_deref())
    }

    fn on_error(&self, _ctx: &JobCtx, err: &Error) -> OnError {
        if is_record_not_found(err) {
            OnError::Discard
        } else if is_integrity_error(err) {
            OnError::retry_polynomial(10)
        } else {
            OnError::Fail
        }
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        let blob = self.blob.load()?;
        if blob.is_previewable() && !blob.preview_image_ref().is_attached()? {
            let _ = blob.preview(Transformations::new())?.processed()?;
        }
        for transformations in &self.variants {
            let job = TransformJob { blob: RecordRef::of(&blob)?, transformations: transformations.clone() };
            if self.immediately {
                job.perform_now()?;
            } else {
                job.perform_later()?;
            }
        }
        Ok(())
    }
}

/// `ActiveStorage::SyncMetadataJob`
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncMetadataJob {
    pub blob: RecordRef<Blob>,
}

impl Job for SyncMetadataJob {
    fn name() -> &'static str {
        "ActiveStorage::SyncMetadataJob"
    }

    fn queue(&self) -> &str {
        intern_queue(config().queues.sync_metadata.as_deref())
    }

    fn on_error(&self, _ctx: &JobCtx, err: &Error) -> OnError {
        if is_record_not_found(err) {
            OnError::Discard
        } else if is_deadlock_error(err) {
            OnError::retry_polynomial(10)
        } else {
            OnError::Fail
        }
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        let blob = self.blob.load()?;
        blob.sync_metadata()
    }
}

/// `ActiveStorage::PreviewImageJob` (kept for compatibility with Rails 8.1; prefer [`CreateVariantsJob`]).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreviewImageJob {
    pub blob: RecordRef<Blob>,
    pub variations: Vec<Transformations>,
}

impl Job for PreviewImageJob {
    fn name() -> &'static str {
        "ActiveStorage::PreviewImageJob"
    }

    fn queue(&self) -> &str {
        intern_queue(config().queues.preview_image.as_deref())
    }

    fn on_error(&self, _ctx: &JobCtx, err: &Error) -> OnError {
        if is_record_not_found(err) || matches!(err, Error::Storage(StorageError::Unrepresentable(_))) {
            OnError::Discard
        } else if is_integrity_error(err) {
            OnError::retry_polynomial(10)
        } else {
            OnError::Fail
        }
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        let blob = self.blob.load()?;
        let _ = blob.preview(Transformations::new())?.processed()?;
        for transformations in &self.variations {
            if blob.is_representable() {
                TransformJob { blob: RecordRef::of(&blob)?, transformations: transformations.clone() }.perform_later()?;
            }
        }
        Ok(())
    }
}

/// Registers all Active Storage jobs onto `jobs`.
pub fn register_jobs(jobs: &mut Jobs) {
    jobs.register::<AnalyzeJob>();
    jobs.register::<PurgeJob>();
    jobs.register::<MirrorJob>();
    jobs.register::<TransformJob>();
    jobs.register::<CreateVariantsJob>();
    jobs.register::<SyncMetadataJob>();
    jobs.register::<PreviewImageJob>();
}
