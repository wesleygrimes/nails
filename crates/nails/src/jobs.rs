//! Active Job with a lean [`QueueAdapter`] boundary, resumable multi-step
//! continuations, typed retry and discard policies, per-job concurrency
//! configuration, and an in-memory [`TestAdapter`].
//!
//! For a persistent SQLite/PostgreSQL queue with workers, semaphores, tracked
//! batches, recurring schedules, and a multi-pool supervisor, install the
//! companion `nails-queue` crate (`nails_queue::install(jobs)`).
//!
//! Queue backend crate authors should import SPI traits and hooks from [`backend`].

mod adapter;
mod concurrency;
mod continuation;
mod envelope;
mod registry;
mod retry;

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::time::Duration;

use jiff::SignedDuration;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::DateTime;
use crate::error::{Error, Result};
use crate::record::Model;

pub use adapter::{InlineAdapter, QueueAdapter, TestAdapter};
pub use concurrency::{ConcurrencyLimit, DEFAULT_CONCURRENCY_DURATION, OnConflict};
pub use continuation::{Advanceable, ContinuationConfig, ContinuationState, Step};
pub use envelope::{Callback, EnqueueAfterCommit, EnqueueCtx, EnqueueResult, EnqueueStatus, EnqueuedJob, JobCtx, JobEnvelope, JobError, default_job_name};
pub use registry::{Jobs, NextPerform, Perform, active_adapter, install, perform_all_later};
pub use retry::{Attempts, Backoff, DEFAULT_JITTER, DEFAULT_RETRY_WAIT, OnError, RetryPolicy};

pub(crate) use registry::prepare_schema;

/// Service Provider Interface (SPI) for queue backend crates (such as `nails-queue`).
///
/// Application code should import from `nails::prelude::*` or `nails::jobs::*`
/// rather than this module.
pub mod backend {
    pub use super::adapter::{
        JobBackend, QueueWatermark, ShutdownHandle, TestJobFilter, TestableQueueAdapter, block_on_shutdown_signal, spawn_second_signal_exit,
        wait_for_shutdown_signal,
    };
    pub use super::envelope::{StoppingFn, TestStoppingPredicate, test_stopping_reason, uuid_v4, with_test_stopping};
    pub use super::registry::{ExecutionOutcome, active_backend, current_registry, execute_envelope, without_after_commit_deferral};
}

/// A background job. Its struct fields are its typed arguments (serialized as JSON).
///
/// ```no_run
/// # use nails::prelude::*;
/// # use serde::{Deserialize, Serialize};
/// # #[nails::model]
/// # #[derive(Debug, Clone, Default)]
/// # pub struct Post {
/// #     pub id: i64,
/// # }
/// # impl Validations for Post {}
/// #[derive(Serialize, Deserialize)]
/// pub struct CleanupJob { pub post: RecordRef<Post> }
///
/// impl Job for CleanupJob {
///     fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
///         let post = self.post.load()?;
///         post.destroy()
///     }
/// }
///
/// # fn enqueue(post: Post) -> Result<()> {
/// CleanupJob { post: RecordRef::of(&post)? }.perform_later()?;
/// # Ok(())
/// # }
/// ```
pub trait Job: Serialize + DeserializeOwned + 'static {
    /// Runs the job. `&mut self` allows mutating state in memory (persisted across
    /// continuation resumptions, replacing Rails' `ActiveJob::Attributes`).
    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()>;

    /// Stable wire name stored in `nails_jobs.class_name` and `JobEnvelope::job_class`.
    /// Override to rename a Rust struct without breaking in-flight rows.
    fn name() -> &'static str
    where
        Self: Sized,
    {
        default_job_name::<Self>()
    }

    /// `queue_as`: static or dynamic per job instance.
    fn queue(&self) -> &str {
        "default"
    }

    /// `queue_with_priority`: lower numbers run first (Rails convention).
    /// Returns `None` to inherit [`Jobs::default_priority`] (default `0`).
    fn priority(&self) -> Option<i32> {
        None
    }

    /// Per-job concurrency limit (`limits_concurrency(key:, to:, duration:, on_conflict:)`).
    fn concurrency(&self) -> Option<ConcurrencyLimit> {
        None
    }

    /// `enqueue_after_transaction_commit`: defaults to [`EnqueueAfterCommit::AdapterDefault`].
    fn enqueue_after_transaction_commit() -> EnqueueAfterCommit
    where
        Self: Sized,
    {
        EnqueueAfterCommit::AdapterDefault
    }

    /// Set to `false` (`self.log_arguments = false`) to suppress argument logging.
    fn log_arguments() -> bool
    where
        Self: Sized,
    {
        true
    }

    /// Hard cap on stale-lease crash reclaims, independent of [`Job::on_error`].
    fn max_reclaims() -> u32
    where
        Self: Sized,
    {
        2
    }

    /// Resumable continuation settings (`max_resumptions`, `resume_wait`, etc.).
    fn continuation_config() -> ContinuationConfig
    where
        Self: Sized,
    {
        ContinuationConfig::default()
    }

    /// Error policy (`retry_on` / `discard_on` / `rescue_from`). Defaults to failing immediately.
    fn on_error(&self, _ctx: &JobCtx, _err: &Error) -> OnError {
        OnError::Fail
    }

    /// Error policy when persisted JSON cannot be deserialized into `Self`.
    fn on_deserialization_error(_ctx: &JobCtx, _err: &Error) -> OnError
    where
        Self: Sized,
    {
        OnError::Fail
    }

    /// Runs whenever a job is discarded, exhausts retries, or fails unhandled.
    fn after_discard(&self, _ctx: &JobCtx, _err: &Error) {}

    /// Return `Ok(Callback::Halt)` to cancel enqueuing and skip `after_enqueue`.
    fn before_enqueue(&mut self, _ctx: &mut EnqueueCtx) -> Result<Callback> {
        Ok(Callback::Continue)
    }

    fn after_enqueue(&self, _ctx: &EnqueueCtx) {}

    /// Return `Ok(Callback::Halt)` to skip `around_perform`, `perform`, and `after_perform`.
    fn before_perform(&mut self, _ctx: &mut JobCtx) -> Result<Callback> {
        Ok(Callback::Continue)
    }

    fn around_perform(&mut self, ctx: &mut JobCtx, next: Perform<'_, Self>) -> Result<()>
    where
        Self: Sized,
    {
        next.run(self, ctx)
    }

    fn after_perform(&self, _ctx: &JobCtx) {}

    /// `Job.set(queue:, priority:, wait:, wait_until:)` builder.
    fn set(self) -> JobBuilder<Self>
    where
        Self: Sized,
    {
        JobBuilder { job: self, queue: None, priority: None, scheduled_at: None, metadata: BTreeMap::new() }
    }

    /// Converts this job into a type-erased [`PendingJob`] for [`perform_all_later`].
    fn into_pending(self) -> Result<PendingJob>
    where
        Self: Sized,
    {
        self.set().into_pending()
    }

    /// Enqueues the job to run as soon as a worker is free.
    fn perform_later(self) -> Result<EnqueuedJob>
    where
        Self: Sized,
    {
        registry::enqueue_job(self, None, None, None, BTreeMap::new())
    }

    /// Runs the job inline, with callbacks, middleware, and job logging.
    fn perform_now(self) -> Result<()>
    where
        Self: Sized,
    {
        registry::perform_now_typed(self, None, None, BTreeMap::new())
    }
}

/// Configured job returned by [`Job::set`] (`ActiveJob::ConfiguredJob`).
pub struct JobBuilder<J: Job> {
    job: J,
    queue: Option<String>,
    priority: Option<i32>,
    scheduled_at: Option<DateTime>,
    metadata: BTreeMap<String, String>,
}

impl<J: Job> JobBuilder<J> {
    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = Some(queue.into());
        self
    }

    pub fn priority(mut self, priority: i32) -> Self {
        self.priority = Some(priority);
        self
    }

    pub fn wait(mut self, delay: Duration) -> Self {
        let delta = SignedDuration::try_from(delay).unwrap_or_default();
        self.scheduled_at = Some(crate::now() + delta);
        self
    }

    pub fn wait_until(mut self, at: DateTime) -> Self {
        self.scheduled_at = Some(at);
        self
    }

    /// Attaches a persisted key-value entry to the job's metadata bag (`JobCtx::metadata`).
    pub fn metadata(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.metadata.insert(key.into(), value.into());
        self
    }

    pub fn perform_later(self) -> Result<EnqueuedJob> {
        registry::enqueue_job(self.job, self.queue, self.priority, self.scheduled_at, self.metadata)
    }

    pub fn perform_now(self) -> Result<()> {
        registry::perform_now_typed(self.job, self.queue, self.priority, self.metadata)
    }

    pub fn into_pending(self) -> Result<PendingJob> {
        let queue_name = self.queue.unwrap_or_else(|| self.job.queue().to_string());
        let priority = self.priority.or_else(|| self.job.priority());
        let mut envelope = JobEnvelope::build_for(&self.job, queue_name, priority.unwrap_or(0), self.metadata)?;
        envelope.scheduled_at = self.scheduled_at;
        active_adapter().capture_extensions(&mut envelope.extensions);
        Ok(PendingJob { job_class: J::name(), after_commit: J::enqueue_after_transaction_commit(), priority, envelope })
    }
}

/// Type-erased job payload for bulk [`perform_all_later`] enqueuing.
pub struct PendingJob {
    pub(crate) job_class: &'static str,
    pub(crate) after_commit: EnqueueAfterCommit,
    pub(crate) priority: Option<i32>,
    pub(crate) envelope: JobEnvelope,
}

impl PendingJob {
    /// Resolves queue prefixing and default priority against the active registry
    /// and returns the ready-to-enqueue [`JobEnvelope`].
    pub fn into_resolved_envelope(mut self) -> JobEnvelope {
        let registry = registry::current_registry();
        self.envelope.queue_name = registry.qualified_queue(&self.envelope.queue_name);
        self.envelope.priority = self.priority.unwrap_or_else(|| registry.configured_default_priority());
        self.envelope
    }
}

/// Typed database record reference (`GlobalID` equivalent).
///
/// Serializes as `{"model": M::MODEL_NAME, "id": id}` so refactoring a field from
/// `RecordRef<Post>` to `RecordRef<User>` fails loudly at deserialization instead
/// of loading the wrong table. Rejects unsaved / non-positive IDs (`id <= 0`).
pub struct RecordRef<M: Model> {
    id: i64,
    _model: PhantomData<fn() -> M>,
}

impl<M: Model> RecordRef<M> {
    pub fn new(id: i64) -> Result<Self> {
        if id <= 0 {
            return Err(Error::Job(JobError::Serialization(format!("Unable to reference {} with non-positive id {id}", M::MODEL_NAME))));
        }
        Ok(Self { id, _model: PhantomData })
    }

    pub fn of(record: &M) -> Result<Self> {
        if record.is_new_record() || record.id() <= 0 {
            return Err(Error::Job(JobError::Serialization(format!(
                "Unable to serialize unsaved {} without an id (maybe you forgot to call save?)",
                M::MODEL_NAME
            ))));
        }
        Ok(Self { id: record.id(), _model: PhantomData })
    }

    pub fn id(&self) -> i64 {
        self.id
    }

    pub fn load(&self) -> Result<M> {
        M::find(self.id)
    }

    /// Batch loads all referenced records in a single `WHERE id IN (...)` query,
    /// preserving the caller's order and duplicates. Returns `Error::RecordNotFound`
    /// if any referenced ID is missing.
    pub fn load_all(refs: &[Self]) -> Result<Vec<M>> {
        if refs.is_empty() {
            return Ok(Vec::new());
        }
        let mut unique_ids: Vec<i64> = Vec::with_capacity(refs.len());
        let mut seen = std::collections::HashSet::with_capacity(refs.len());
        for r in refs {
            if seen.insert(r.id) {
                unique_ids.push(r.id);
            }
        }
        let loaded = M::query().where_in("id", &unique_ids).load()?;
        let by_id: HashMap<i64, M> = loaded.into_iter().map(|m| (m.id(), m)).collect();
        let mut out = Vec::with_capacity(refs.len());
        for r in refs {
            let record = by_id.get(&r.id).ok_or_else(|| Error::RecordNotFound(format!("Couldn't find {} with 'id'={}", M::MODEL_NAME, r.id)))?;
            out.push(record.clone());
        }
        Ok(out)
    }
}

impl<M: Model> fmt::Debug for RecordRef<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RecordRef<{}>({})", M::MODEL_NAME, self.id)
    }
}

// derive(Clone) would add an M: Clone bound that models don't need.
#[allow(clippy::expl_impl_clone_on_copy)]
impl<M: Model> Clone for RecordRef<M> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<M: Model> Copy for RecordRef<M> {}

impl<M: Model> PartialEq for RecordRef<M> {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl<M: Model> Eq for RecordRef<M> {}

impl<M: Model> Hash for RecordRef<M> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}

#[derive(Serialize, Deserialize)]
struct RecordRefWire {
    model: String,
    id: i64,
}

impl<M: Model> Serialize for RecordRef<M> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        RecordRefWire { model: M::MODEL_NAME.to_string(), id: self.id }.serialize(serializer)
    }
}

impl<'de, M: Model> Deserialize<'de> for RecordRef<M> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let wire = RecordRefWire::deserialize(deserializer)?;
        if wire.model != M::MODEL_NAME {
            return Err(serde::de::Error::custom(format!("expected RecordRef<{}>, got model {:?}", M::MODEL_NAME, wire.model)));
        }
        if wire.id <= 0 {
            return Err(serde::de::Error::custom(format!("invalid non-positive RecordRef<{}> id {}", M::MODEL_NAME, wire.id)));
        }
        Ok(Self { id: wire.id, _model: PhantomData })
    }
}

/// Wire name for a job type (`J::name()`).
pub fn job_name<J: Job>() -> &'static str {
    J::name()
}
