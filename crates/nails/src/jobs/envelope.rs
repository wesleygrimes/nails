//! Job wire format (`JobEnvelope`), execution contexts (`JobCtx`, `EnqueueCtx`),
//! enqueue outcomes, and Active Job errors (`JobError`).

use std::any::type_name;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::DateTime;
use crate::error::{Error, Result};
use crate::jobs::concurrency::OnConflict;
use crate::jobs::continuation::{Advanceable, ContinuationRunner, ContinuationState, Step};

/// Active Job-specific errors (`ActiveJob::*`), wrapped by [`crate::Error::Job`].
#[derive(Debug)]
pub enum JobError {
    /// `ActiveJob::EnqueueError`
    Enqueue(String),
    /// `ActiveJob::SerializationError`
    Serialization(String),
    /// `ActiveJob::DeserializationError`
    Deserialization(String),
    /// `ActiveJob::UnknownJobClassError`
    UnknownJobClass(String),
    /// `ActiveJob::Continuation::Interrupt`
    Interrupted { reason: String },
    /// `ActiveJob::Continuation::InvalidStepError`
    InvalidStep(String),
    /// `ActiveJob::Continuation::CheckpointError`
    Checkpoint(String),
    /// `ActiveJob::Continuation::ResumeLimitError`
    ResumeLimit(String),
    /// Adapter does not support the requested operation (e.g. `InlineAdapter::enqueue_at`).
    Unsupported(String),
}

impl JobError {
    pub fn class_name(&self) -> &'static str {
        match self {
            JobError::Enqueue(_) => "ActiveJob::EnqueueError",
            JobError::Serialization(_) => "ActiveJob::SerializationError",
            JobError::Deserialization(_) => "ActiveJob::DeserializationError",
            JobError::UnknownJobClass(_) => "ActiveJob::UnknownJobClassError",
            JobError::Interrupted { .. } => "ActiveJob::Continuation::Interrupt",
            JobError::InvalidStep(_) => "ActiveJob::Continuation::InvalidStepError",
            JobError::Checkpoint(_) => "ActiveJob::Continuation::CheckpointError",
            JobError::ResumeLimit(_) => "ActiveJob::Continuation::ResumeLimitError",
            JobError::Unsupported(_) => "NotImplementedError",
        }
    }
}

impl fmt::Display for JobError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JobError::Enqueue(m)
            | JobError::Serialization(m)
            | JobError::Deserialization(m)
            | JobError::UnknownJobClass(m)
            | JobError::InvalidStep(m)
            | JobError::Checkpoint(m)
            | JobError::ResumeLimit(m)
            | JobError::Unsupported(m) => f.write_str(m),
            JobError::Interrupted { reason } => write!(f, "Job interrupted ({reason})"),
        }
    }
}

impl std::error::Error for JobError {}

/// Return value for `before_enqueue` and `before_perform` callbacks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Callback {
    #[default]
    Continue,
    /// Halt execution and skip the corresponding `after_*` callback.
    Halt,
}

/// Controls whether enqueuing inside an open `nails::transaction` defers via
/// `nails::record::after_commit`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EnqueueAfterCommit {
    /// Ask the active [`crate::jobs::QueueAdapter::enqueue_after_transaction_commit_default`].
    /// `DatabaseAdapter` and `InlineAdapter` return `false` (DB enqueue is already atomic
    /// with the active transaction); external out-of-band adapters return `true`.
    #[default]
    AdapterDefault,
    /// Always defer via `nails::record::after_commit` when inside a transaction.
    Always,
    /// Never defer; always enqueue immediately.
    Never,
}

/// Result returned by [`crate::jobs::QueueAdapter::enqueue`] and `enqueue_at`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnqueueResult {
    /// Accepted by the adapter with an optional backend job ID.
    Enqueued(Option<String>),
    /// Discarded before queueing (for example due to `OnConflict::Discard`).
    Discarded,
}

/// Outcome of a `perform_later` call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EnqueueStatus {
    /// Enqueued immediately to the active adapter.
    Enqueued { provider_job_id: Option<String> },
    /// Deferred to `nails::record::after_commit` because a transaction is open.
    Deferred,
    /// Halted by a `before_enqueue` callback returning `Callback::Halt`.
    Halted,
    /// Discarded on enqueue due to a concurrency conflict (`OnConflict::Discard`).
    Discarded,
}

/// Returned by `perform_later` and `perform_all_later`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnqueuedJob {
    pub job_id: String,
    pub queue_name: String,
    pub priority: i32,
    pub scheduled_at: Option<DateTime>,
    pub status: EnqueueStatus,
}

impl EnqueuedJob {
    pub fn is_enqueued(&self) -> bool {
        matches!(self.status, EnqueueStatus::Enqueued { .. })
    }

    pub fn is_deferred(&self) -> bool {
        matches!(self.status, EnqueueStatus::Deferred)
    }

    pub fn is_halted(&self) -> bool {
        matches!(self.status, EnqueueStatus::Halted)
    }

    pub fn is_discarded(&self) -> bool {
        matches!(self.status, EnqueueStatus::Discarded)
    }

    pub fn provider_job_id(&self) -> Option<&str> {
        match &self.status {
            EnqueueStatus::Enqueued { provider_job_id } => provider_job_id.as_deref(),
            _ => None,
        }
    }
}

/// Serialized wire representation of a job shared across registries, adapters,
/// middleware, and database storage. Mirrors Rails' `ActiveJob::Core#serialize`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobEnvelope {
    pub job_id: String,
    pub provider_job_id: Option<String>,
    pub job_class: String,
    pub queue_name: String,
    pub priority: i32,
    pub arguments: serde_json::Value,
    pub executions: u32,
    #[serde(default)]
    pub reclaims: u32,
    #[serde(default)]
    pub exception_executions: BTreeMap<String, u32>,
    pub enqueued_at: Option<DateTime>,
    pub scheduled_at: Option<DateTime>,
    #[serde(default)]
    pub continuation: Option<ContinuationState>,
    #[serde(default)]
    pub resumptions: u32,
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
    #[serde(default)]
    pub concurrency_key: Option<String>,
    #[serde(default)]
    pub concurrency_limit: Option<u32>,
    #[serde(default)]
    pub concurrency_duration_secs: Option<u64>,
    #[serde(default)]
    pub concurrency_on_conflict: Option<OnConflict>,
    /// Adapter-owned correlation/extension fields (kept separate from user-mutable `metadata`).
    #[serde(default)]
    pub extensions: BTreeMap<String, String>,
    /// `I18n.locale` active when the job was enqueued (restored during `perform`).
    #[serde(default)]
    pub locale: Option<String>,
}

impl JobEnvelope {
    /// Builds a fresh [`JobEnvelope`] for `job`, serializing its arguments and
    /// capturing its concurrency settings in one place.
    pub fn build_for<J: crate::jobs::Job>(job: &J, queue_name: String, priority: i32, metadata: BTreeMap<String, String>) -> Result<Self> {
        let (concurrency_key, concurrency_limit, concurrency_duration_secs, concurrency_on_conflict) = match job.concurrency() {
            Some(c) => (Some(c.full_key(J::name())), Some(c.limit.max(1)), Some(c.duration.as_secs().max(1)), Some(c.on_conflict)),
            None => (None, None, None, None),
        };
        let arguments =
            serde_json::to_value(job).map_err(|e| Error::Job(JobError::Serialization(format!("could not serialize {} arguments: {e}", J::name()))))?;
        Ok(Self {
            job_id: uuid_v4(),
            provider_job_id: None,
            job_class: J::name().to_string(),
            queue_name,
            priority,
            arguments,
            executions: 0,
            reclaims: 0,
            exception_executions: BTreeMap::new(),
            enqueued_at: Some(crate::now()),
            scheduled_at: None,
            continuation: None,
            resumptions: 0,
            metadata,
            concurrency_key,
            concurrency_limit,
            concurrency_duration_secs,
            concurrency_on_conflict,
            extensions: BTreeMap::new(),
            locale: Some(crate::i18n::locale()),
        })
    }
}

/// Context passed to `before_enqueue` and `after_enqueue`.
#[derive(Debug, Clone)]
pub struct EnqueueCtx {
    pub job_id: String,
    pub job_class: &'static str,
    pub queue_name: String,
    pub priority: i32,
    pub scheduled_at: Option<DateTime>,
    pub metadata: BTreeMap<String, String>,
    pub(crate) extensions: BTreeMap<String, String>,
    pub status: Option<EnqueueStatus>,
}

impl EnqueueCtx {
    /// Reads a backend-owned extension value captured for this enqueue.
    pub fn extension(&self, key: &str) -> Option<&str> {
        self.extensions.get(key).map(String::as_str)
    }
}

/// Callback checked at continuation checkpoints to ask whether the worker or
/// test harness wants this job to yield cooperatively.
pub type StoppingFn = Arc<dyn Fn(Option<&JobEnvelope>) -> Option<String> + Send + Sync>;

/// Thread-local stopping predicate installed by [`crate::testing::interrupt_job_during_step`]
/// and [`crate::testing::interrupt_job_after_step`].
pub type TestStoppingPredicate = Arc<dyn Fn(&JobEnvelope) -> Option<String> + Send + Sync>;

thread_local! {
    static TEST_STOPPING: RefCell<Option<TestStoppingPredicate>> = const { RefCell::new(None) };
}

/// Runs `block` with a thread-local continuation stopping predicate active across
/// every queue adapter.
pub fn with_test_stopping<T>(predicate: TestStoppingPredicate, block: impl FnOnce() -> T) -> T {
    struct Restore(Option<TestStoppingPredicate>);
    impl Drop for Restore {
        fn drop(&mut self) {
            TEST_STOPPING.with(|s| *s.borrow_mut() = self.0.take());
        }
    }
    let prev = TEST_STOPPING.with(|s| s.borrow_mut().replace(predicate));
    let _restore = Restore(prev);
    block()
}

/// Evaluates the active thread-local test stopping predicate, if any.
pub fn test_stopping_reason(job: Option<&JobEnvelope>) -> Option<String> {
    let env = job?;
    TEST_STOPPING.with(|s| s.borrow().as_ref().and_then(|f| f(env)))
}

/// Execution context passed into `Job::perform`, callbacks, `on_error`, and `after_discard`.
pub struct JobCtx {
    pub job_id: String,
    pub provider_job_id: Option<String>,
    pub job_class: String,
    pub queue_name: String,
    pub priority: i32,
    pub executions: u32,
    pub reclaims: u32,
    pub resumptions: u32,
    pub enqueued_at: Option<DateTime>,
    pub scheduled_at: Option<DateTime>,
    pub locale: String,
    pub metadata: BTreeMap<String, String>,
    extensions: BTreeMap<String, String>,
    pub(crate) exception_executions: BTreeMap<String, u32>,
    pub(crate) continuation: ContinuationRunner,
    pub(crate) stopping: Option<StoppingFn>,
    pub(crate) adapter_name: &'static str,
}

impl JobCtx {
    pub(crate) fn from_envelope(envelope: &JobEnvelope, adapter_name: &'static str, stopping: Option<StoppingFn>) -> Self {
        let state = envelope.continuation.clone().unwrap_or_default();
        Self {
            job_id: envelope.job_id.clone(),
            provider_job_id: envelope.provider_job_id.clone(),
            job_class: envelope.job_class.clone(),
            queue_name: envelope.queue_name.clone(),
            priority: envelope.priority,
            executions: envelope.executions,
            reclaims: envelope.reclaims,
            resumptions: envelope.resumptions,
            enqueued_at: envelope.enqueued_at,
            scheduled_at: envelope.scheduled_at,
            locale: envelope.locale.clone().unwrap_or_else(crate::i18n::default_locale),
            metadata: envelope.metadata.clone(),
            extensions: envelope.extensions.clone(),
            exception_executions: envelope.exception_executions.clone(),
            continuation: ContinuationRunner::new(state, envelope.job_class.clone(), envelope.job_id.clone()),
            stopping,
            adapter_name,
        }
    }

    /// Reads a backend-owned extension value (such as `nails-queue` batch correlation).
    pub fn extension(&self, key: &str) -> Option<&str> {
        self.extensions.get(key).map(String::as_str)
    }

    /// Name of the active queue adapter running this job (e.g. `"NailsQueue"`, `"Inline"`).
    pub fn adapter_name(&self) -> &'static str {
        self.adapter_name
    }

    /// How many retries have already been recorded for `bucket` (`exception_executions`).
    pub fn attempts_for(&self, bucket: &str) -> u32 {
        self.exception_executions.get(bucket).copied().unwrap_or(0)
    }

    /// Increments and returns the execution count for `bucket`.
    pub(crate) fn record_bucket_execution(&mut self, bucket: &str) -> u32 {
        let entry = self.exception_executions.entry(bucket.to_string()).or_insert(0);
        *entry = entry.saturating_add(1);
        *entry
    }

    /// Snapshot an envelope representing the current runtime state for stopping predicates.
    pub(crate) fn snapshot_envelope(&self) -> JobEnvelope {
        JobEnvelope {
            job_id: self.job_id.clone(),
            provider_job_id: self.provider_job_id.clone(),
            job_class: self.job_class.clone(),
            queue_name: self.queue_name.clone(),
            priority: self.priority,
            arguments: serde_json::Value::Null,
            executions: self.executions,
            reclaims: self.reclaims,
            exception_executions: self.exception_executions.clone(),
            enqueued_at: self.enqueued_at,
            scheduled_at: self.scheduled_at,
            continuation: if self.continuation.is_started() { Some(self.continuation.state()) } else { None },
            resumptions: self.resumptions,
            metadata: self.metadata.clone(),
            concurrency_key: None,
            concurrency_limit: None,
            concurrency_duration_secs: None,
            concurrency_on_conflict: None,
            extensions: self.extensions.clone(),
            locale: Some(self.locale.clone()),
        }
    }

    /// Queries the active worker/test stopping hook and [`crate::jobs::QueueAdapter::is_stopping`].
    pub fn stopping_reason(&self) -> Option<String> {
        let env = self.snapshot_envelope();
        if let Some(stopping) = self.stopping.as_ref()
            && let Some(reason) = stopping(Some(&env))
        {
            return Some(reason);
        }
        if let Some(reason) = test_stopping_reason(Some(&env)) {
            return Some(reason);
        }
        crate::jobs::active_adapter().is_stopping(Some(&env))
    }

    /// Cooperative checkpoint. Fails with [`JobError::Checkpoint`] if inside an
    /// open `nails::transaction`, or [`JobError::Interrupted`] if the worker is stopping.
    pub fn checkpoint(&self) -> Result<()> {
        if crate::record::has_open_transaction() {
            return Err(Error::Job(JobError::Checkpoint("Cannot checkpoint job with open transactions".into())));
        }
        if let Some(reason) = self.stopping_reason() {
            return Err(self.interrupt(reason));
        }
        Ok(())
    }

    /// Constructs a [`JobError::Interrupted`] error and logs the interruption.
    pub fn interrupt(&self, reason: impl Into<String>) -> Error {
        let reason = reason.into();
        let desc = self.continuation.description();
        crate::log(format!("[ActiveJob] [{}] [{}] Interrupted {} (Job ID: {}) {desc} ({reason})", self.job_class, self.job_id, self.job_class, self.job_id));
        Error::Job(JobError::Interrupted { reason })
    }

    /// Runs a resumable continuation step with no cursor (`()`).
    pub fn step<F>(&mut self, name: &str, f: F) -> Result<()>
    where
        F: FnOnce(&mut Step<'_, ()>) -> Result<()>,
    {
        self.run_step(name, (), false, f)
    }

    /// Runs a resumable continuation step starting from `start` (or the persisted cursor on resume).
    pub fn step_from<C, F>(&mut self, name: &str, start: C, f: F) -> Result<()>
    where
        C: Serialize + serde::de::DeserializeOwned + PartialEq + 'static,
        F: FnOnce(&mut Step<'_, C>) -> Result<()>,
    {
        self.run_step(name, start, false, f)
    }

    /// Runs a step isolated in its own execution (interrupting before it if earlier
    /// steps already advanced, and interrupting before any subsequent step).
    pub fn step_isolated<C, F>(&mut self, name: &str, start: C, f: F) -> Result<()>
    where
        C: Serialize + serde::de::DeserializeOwned + PartialEq + 'static,
        F: FnOnce(&mut Step<'_, C>) -> Result<()>,
    {
        self.run_step(name, start, true, f)
    }

    /// Convenience alias for `step_from` when the cursor implements [`Advanceable`].
    pub fn step_advancing<C, F>(&mut self, name: &str, start: C, f: F) -> Result<()>
    where
        C: Advanceable + Serialize + serde::de::DeserializeOwned + PartialEq + 'static,
        F: FnOnce(&mut Step<'_, C>) -> Result<()>,
    {
        self.run_step(name, start, false, f)
    }

    fn run_step<C, F>(&mut self, name: &str, start: C, isolated: bool, f: F) -> Result<()>
    where
        C: Serialize + serde::de::DeserializeOwned + PartialEq + 'static,
        F: FnOnce(&mut Step<'_, C>) -> Result<()>,
    {
        if self.continuation.is_advanced() {
            self.checkpoint()?;
        }
        let stopping = self.stopping.clone();
        let base = self.snapshot_envelope();
        let check_stop = move |state: &ContinuationState| -> Result<()> {
            if crate::record::has_open_transaction() {
                return Err(Error::Job(JobError::Checkpoint("Cannot checkpoint job with open transactions".into())));
            }
            let mut env = base.clone();
            env.continuation = Some(state.clone());
            if let Some(ref f) = stopping
                && let Some(reason) = f(Some(&env))
            {
                return Err(Error::Job(JobError::Interrupted { reason }));
            }
            if let Some(reason) = test_stopping_reason(Some(&env)) {
                return Err(Error::Job(JobError::Interrupted { reason }));
            }
            if let Some(reason) = crate::jobs::active_adapter().is_stopping(Some(&env)) {
                return Err(Error::Job(JobError::Interrupted { reason }));
            }
            Ok(())
        };
        self.continuation.run_step(name, start, isolated, &check_stop, f)
    }
}

/// Default wire name derived from the Rust type. Non-generic types use the
/// short name (`CleanupJob`, matching Rails); generic types keep the full path
/// so `Wrapper<a::Bar>` does not truncate to `Bar>`.
pub fn default_job_name<J: ?Sized>() -> &'static str {
    let full = type_name::<J>();
    if full.contains('<') { full } else { full.rsplit("::").next().unwrap_or(full) }
}

/// Generates an RFC 4122 version-4 UUID.
pub fn uuid_v4() -> String {
    uuid::Uuid::new_v4().to_string()
}
