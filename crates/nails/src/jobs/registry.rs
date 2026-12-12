//! Job registry, enqueue/perform lifecycle, callbacks, middleware, and Rails-format logging.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::Instant;

use jiff::SignedDuration;

use crate::DateTime;
use crate::error::{Error, Result};
use crate::jobs::adapter::{InlineAdapter, JobBackend, QueueAdapter};
use crate::jobs::continuation::ContinuationConfig;
use crate::jobs::envelope::{
    Callback, EnqueueAfterCommit, EnqueueCtx, EnqueueResult, EnqueueStatus, EnqueuedJob, JobCtx, JobEnvelope, JobError, StoppingFn, uuid_v4,
};
use crate::jobs::retry::OnError;
use crate::jobs::{Job, PendingJob};

type PerformFn<'a, J> = Box<dyn FnOnce(&mut J, &mut JobCtx) -> Result<()> + 'a>;
type NextPerformFn<'a> = Box<dyn FnOnce(&mut JobCtx) -> Result<()> + 'a>;
type JobRunnerFn = Box<dyn Fn(JobEnvelope, &'static str, Option<StoppingFn>, &[Middleware], &[TerminalFailureHook]) -> ExecutionOutcome + Send + Sync>;
type EnqueueJsonFn = Box<dyn Fn(serde_json::Value, Option<String>, Option<i32>) -> Result<EnqueuedJob> + Send + Sync>;
type ValidateJsonFn = Box<dyn Fn(&serde_json::Value) -> Result<()> + Send + Sync>;
type TerminalFailureHook = Arc<dyn Fn(&JobCtx, &Error) + Send + Sync>;

/// Stateless continuation passed to [`Job::around_perform`]. Call `next.run(self, ctx)`
/// to invoke `Job::perform`.
pub struct Perform<'a, J>(PerformFn<'a, J>);

impl<'a, J> Perform<'a, J> {
    pub(crate) fn new(f: impl FnOnce(&mut J, &mut JobCtx) -> Result<()> + 'a) -> Self {
        Self(Box::new(f))
    }

    pub fn run(self, job: &mut J, ctx: &mut JobCtx) -> Result<()> {
        (self.0)(job, ctx)
    }
}

/// Continuation passed to app-wide [`Jobs::around_perform`] middleware.
pub struct NextPerform<'a>(NextPerformFn<'a>);

impl<'a> NextPerform<'a> {
    pub(crate) fn new(f: impl FnOnce(&mut JobCtx) -> Result<()> + 'a) -> Self {
        Self(Box::new(f))
    }

    pub fn run(self, ctx: &mut JobCtx) -> Result<()> {
        (self.0)(ctx)
    }
}

type Middleware = Arc<dyn Fn(&mut JobCtx, NextPerform<'_>) -> Result<()> + Send + Sync>;

/// Outcome of running a single [`JobEnvelope`] through [`execute_envelope`].
#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum ExecutionOutcome {
    /// Completed normally (or halted via `before_perform`).
    Finished { scrub_arguments: bool, metadata: BTreeMap<String, String> },
    /// Discarded via `OnError::Discard` (or `on_deserialization_error -> Discard`).
    Discarded { error: String, metadata: BTreeMap<String, String> },
    /// Needs re-execution at `scheduled_at` (retry or continuation resume).
    Rescheduled { envelope: JobEnvelope, scheduled_at: DateTime, last_error: Option<String>, is_resume: bool },
    /// Terminal failure (`failed_at` should be recorded).
    Failed { error: String, metadata: BTreeMap<String, String> },
}

struct RegisteredJob {
    max_reclaims: u32,
    run: JobRunnerFn,
    enqueue_json: EnqueueJsonFn,
    validate_json: ValidateJsonFn,
}

/// The job registry and Active Job configuration installed at boot via `Application::jobs`.
pub struct Jobs {
    handlers: HashMap<&'static str, RegisteredJob>,
    middleware: Vec<Middleware>,
    terminal_failure_hooks: Vec<TerminalFailureHook>,
    queue_prefix: Option<String>,
    queue_delimiter: String,
    default_priority: i32,
    adapter: Arc<dyn QueueAdapter>,
    has_explicit_adapter: bool,
    backend: Option<Arc<dyn JobBackend>>,
}

impl Default for Jobs {
    fn default() -> Self {
        Self {
            handlers: HashMap::new(),
            middleware: Vec::new(),
            terminal_failure_hooks: Vec::new(),
            queue_prefix: None,
            queue_delimiter: "_".into(),
            default_priority: 0,
            adapter: Arc::new(InlineAdapter),
            has_explicit_adapter: false,
            backend: None,
        }
    }
}

fn deserialize_job_from_config<J: Job>(args: &serde_json::Value) -> Result<J> {
    if let Ok(job) = serde_json::from_value::<J>(args.clone()) {
        return Ok(job);
    }
    // Support unit structs (`struct MyJob;`) when recurring.yml omits `args:` (defaulting to `{}`).
    if args.as_object().is_some_and(serde_json::Map::is_empty)
        && let Ok(job) = serde_json::from_value::<J>(serde_json::Value::Null)
    {
        return Ok(job);
    }
    serde_json::from_value::<J>(args.clone()).map_err(|e| Error::Job(JobError::Deserialization(format!("could not deserialize {} from args: {e}", J::name()))))
}

fn enqueue_from_json_typed<J: Job>(args: serde_json::Value, queue: Option<String>, priority: Option<i32>) -> Result<EnqueuedJob> {
    let job = deserialize_job_from_config::<J>(&args)?;
    enqueue_job(job, queue, priority, None, BTreeMap::new())
}

fn validate_json_typed<J: Job>(args: &serde_json::Value) -> Result<()> {
    let _ = deserialize_job_from_config::<J>(args)?;
    Ok(())
}

impl Jobs {
    /// Registers a job type so workers and `InlineAdapter` can execute it.
    /// Panics if another job type is already registered with the same [`Job::name`].
    pub fn register<J: Job>(&mut self) -> &mut Self {
        let name = J::name();
        assert!(!self.handlers.contains_key(name), "duplicate job registration for wire name {name:?}; override `fn name()` on one of the job types");
        self.handlers.insert(
            name,
            RegisteredJob {
                max_reclaims: J::max_reclaims(),
                run: Box::new(execute_typed::<J>),
                enqueue_json: Box::new(enqueue_from_json_typed::<J>),
                validate_json: Box::new(validate_json_typed::<J>),
            },
        );
        self
    }

    /// Registers app-wide middleware invoked around every job execution
    /// (Rust equivalent of `ActiveJob::Callbacks` `:execute` / `ApplicationJob`).
    pub fn around_perform(&mut self, f: impl Fn(&mut JobCtx, NextPerform<'_>) -> Result<()> + Send + Sync + 'static) -> &mut Self {
        self.middleware.push(Arc::new(f));
        self
    }

    /// Registers a global callback invoked once whenever any job reaches a
    /// terminal `Failed` state (after retries exhaust, unhandled error,
    /// deserialization failure, max reclaims exceeded, or panic).
    pub fn on_terminal_failure(&mut self, f: impl Fn(&JobCtx, &Error) + Send + Sync + 'static) -> &mut Self {
        self.terminal_failure_hooks.push(Arc::new(f));
        self
    }

    /// `config.active_job.queue_name_prefix`
    pub fn queue_prefix(&mut self, prefix: impl Into<String>) -> &mut Self {
        let prefix = prefix.into();
        self.queue_prefix = if prefix.is_empty() { None } else { Some(prefix) };
        self
    }

    /// `config.active_job.queue_name_delimiter` (defaults to `"_"`).
    pub fn queue_delimiter(&mut self, delimiter: impl Into<String>) -> &mut Self {
        self.queue_delimiter = delimiter.into();
        self
    }

    /// `ActiveJob::Base.default_priority` (defaults to `0`; lower numbers run first).
    pub fn default_priority(&mut self, priority: i32) -> &mut Self {
        self.default_priority = priority;
        self
    }

    /// Sets the active [`QueueAdapter`] (defaults to [`InlineAdapter`]; tests
    /// default to [`crate::jobs::TestAdapter`] unless an adapter is installed).
    pub fn adapter(&mut self, adapter: Arc<dyn QueueAdapter>) -> &mut Self {
        self.adapter = adapter;
        self.has_explicit_adapter = true;
        self
    }

    /// Registers an optional [`JobBackend`] providing CLI commands (`nails jobs*`),
    /// schema setup, and in-server supervision (e.g. via `nails_queue::install`).
    pub fn backend(&mut self, backend: Arc<dyn JobBackend>) -> &mut Self {
        self.backend = Some(backend);
        self
    }

    pub fn active_adapter(&self) -> Arc<dyn QueueAdapter> {
        self.adapter.clone()
    }

    pub fn active_backend(&self) -> Option<Arc<dyn JobBackend>> {
        self.backend.clone()
    }

    pub(crate) fn has_explicit_adapter(&self) -> bool {
        self.has_explicit_adapter
    }

    pub fn is_registered(&self, name: &str) -> bool {
        self.handlers.contains_key(name)
    }

    pub fn qualified_queue(&self, part: &str) -> String {
        match &self.queue_prefix {
            Some(prefix) if !prefix.is_empty() => format!("{prefix}{}{part}", self.queue_delimiter),
            _ => part.to_string(),
        }
    }

    pub(crate) fn configured_default_priority(&self) -> i32 {
        self.default_priority
    }

    pub fn validate_job_json(&self, class_name: &str, args: &serde_json::Value) -> Result<()> {
        let entry = self.handlers.get(class_name).ok_or_else(|| Error::Job(JobError::UnknownJobClass(format!("unregistered job class '{class_name}'"))))?;
        (entry.validate_json)(args)
    }

    pub fn enqueue_from_json(&self, class_name: &str, args: serde_json::Value, queue: Option<String>, priority: Option<i32>) -> Result<EnqueuedJob> {
        let entry = self.handlers.get(class_name).ok_or_else(|| Error::Job(JobError::UnknownJobClass(format!("unregistered job class '{class_name}'"))))?;
        (entry.enqueue_json)(args, queue, priority)
    }
}

fn notify_terminal_failure(hooks: &[TerminalFailureHook], ctx: &JobCtx, err: &Error) {
    for hook in hooks {
        if let Err(panic) = catch_unwind(AssertUnwindSafe(|| hook(ctx, err))) {
            let msg = panic_message(panic);
            crate::log(format!("[ActiveJob] Error in on_terminal_failure hook for {}: {msg}", ctx.job_class));
        }
    }
}

static REGISTRY: RwLock<Option<Arc<Jobs>>> = RwLock::new(None);

thread_local! {
    static BYPASS_AFTER_COMMIT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Runs `f` with `EnqueueAfterCommit` deferral temporarily disabled so atomic
/// transactional enqueue wrappers (such as recurring task dispatch) can insert
/// the job and its deduplication record in the same transaction.
pub fn without_after_commit_deferral<T>(f: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            BYPASS_AFTER_COMMIT.set(self.0);
        }
    }
    let _restore = Restore(BYPASS_AFTER_COMMIT.replace(true));
    f()
}

fn register_builtin_jobs(jobs: &mut Jobs) {
    if !jobs.handlers.contains_key(crate::mailer::MailDeliveryJob::name()) {
        jobs.register::<crate::mailer::MailDeliveryJob>();
    }
    if !jobs.handlers.contains_key(crate::mailer::MailerDeliveryJob::name()) {
        jobs.register::<crate::mailer::MailerDeliveryJob>();
    }
    if !jobs.handlers.contains_key(crate::mailbox::RoutingJob::name()) {
        jobs.register::<crate::mailbox::RoutingJob>();
    }
    if !jobs.handlers.contains_key(crate::mailbox::IncinerationJob::name()) {
        jobs.register::<crate::mailbox::IncinerationJob>();
    }
}

/// Installs the job registry (automatically registering built-in mailer and mailbox jobs).
pub fn install(mut jobs: Jobs) {
    register_builtin_jobs(&mut jobs);
    let mut slot = REGISTRY.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    *slot = Some(Arc::new(jobs));
}

/// Returns the currently installed [`Jobs`] registry (for external queue backend crates).
pub fn current_registry() -> Arc<Jobs> {
    if let Some(reg) = REGISTRY.read().unwrap_or_else(std::sync::PoisonError::into_inner).as_ref() {
        return reg.clone();
    }
    let mut slot = REGISTRY.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    slot.get_or_insert_with(|| {
        let mut jobs = Jobs::default();
        register_builtin_jobs(&mut jobs);
        Arc::new(jobs)
    })
    .clone()
}

/// Returns the currently installed [`QueueAdapter`].
pub fn active_adapter() -> Arc<dyn QueueAdapter> {
    current_registry().active_adapter()
}

/// Returns the currently installed [`JobBackend`], if any.
pub fn active_backend() -> Option<Arc<dyn JobBackend>> {
    current_registry().active_backend()
}

/// Prepares the active [`JobBackend`]'s schema, if one is installed.
pub(crate) fn prepare_schema() -> Result<()> {
    match active_backend() {
        Some(backend) => backend.prepare_schema(),
        None => Ok(()),
    }
}

fn warn_unsupported_concurrency(adapter: &dyn QueueAdapter, envelope: &JobEnvelope) {
    if envelope.concurrency_key.is_none() || adapter.supports_concurrency() {
        return;
    }
    static WARNED: OnceLock<Mutex<HashSet<(&'static str, String)>>> = OnceLock::new();
    let seen = WARNED.get_or_init(|| Mutex::new(HashSet::new()));
    if seen.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert((adapter.name(), envelope.job_class.clone())) {
        crate::log(format!(
            "[ActiveJob] Adapter '{}' does not support concurrency limits; ignoring concurrency limit for {} (warning logged once per adapter/job).",
            adapter.name(),
            envelope.job_class
        ));
    }
}

fn resolve_priority(explicit: Option<i32>, job_priority: Option<i32>, default_priority: i32) -> i32 {
    explicit.or(job_priority).unwrap_or(default_priority)
}

/// Enqueues a single job with optional `.set(...)` overrides.
pub(crate) fn enqueue_job<J: Job>(
    job: J,
    queue: Option<String>,
    priority: Option<i32>,
    scheduled_at: Option<DateTime>,
    metadata: BTreeMap<String, String>,
) -> Result<EnqueuedJob> {
    let registry = current_registry();
    let adapter = registry.active_adapter();
    let queue_name = registry.qualified_queue(queue.as_deref().unwrap_or_else(|| job.queue()));
    let priority = resolve_priority(priority, job.priority(), registry.configured_default_priority());
    // Capture adapter-owned extensions synchronously before any `after_commit` deferral
    // so ambient thread-local state (such as a `nails-queue` batch context) is preserved.
    let mut extensions = BTreeMap::new();
    adapter.capture_extensions(&mut extensions);
    let ctx = EnqueueCtx { job_id: uuid_v4(), job_class: J::name(), queue_name, priority, scheduled_at, metadata, extensions, status: None };
    let should_defer = if BYPASS_AFTER_COMMIT.get() {
        false
    } else {
        match J::enqueue_after_transaction_commit() {
            EnqueueAfterCommit::Always => crate::record::has_open_transaction(),
            EnqueueAfterCommit::Never => false,
            EnqueueAfterCommit::AdapterDefault => crate::record::has_open_transaction() && adapter.enqueue_after_transaction_commit_default(),
        }
    };

    if should_defer {
        let result = EnqueuedJob {
            job_id: ctx.job_id.clone(),
            queue_name: ctx.queue_name.clone(),
            priority: ctx.priority,
            scheduled_at: ctx.scheduled_at,
            status: EnqueueStatus::Deferred,
        };
        crate::record::after_commit(move || {
            let _ = enqueue_now(job, ctx, adapter)?;
            Ok(())
        })?;
        return Ok(result);
    }

    enqueue_now(job, ctx, adapter)
}

fn enqueue_now<J: Job>(mut job: J, mut ctx: EnqueueCtx, adapter: Arc<dyn QueueAdapter>) -> Result<EnqueuedJob> {
    if job.before_enqueue(&mut ctx)? == Callback::Halt {
        ctx.status = Some(EnqueueStatus::Halted);
        crate::log(format!(
            "[ActiveJob] Failed enqueuing {} to {}({}), a before_enqueue callback halted the enqueuing execution.",
            J::name(),
            adapter.name(),
            ctx.queue_name
        ));
        return Ok(EnqueuedJob {
            job_id: ctx.job_id,
            queue_name: ctx.queue_name,
            priority: ctx.priority,
            scheduled_at: ctx.scheduled_at,
            status: EnqueueStatus::Halted,
        });
    }

    let mut envelope = JobEnvelope::build_for(&job, ctx.queue_name.clone(), ctx.priority, ctx.metadata.clone())?;
    envelope.job_id.clone_from(&ctx.job_id);
    envelope.scheduled_at = ctx.scheduled_at;
    envelope.extensions = ctx.extensions.clone();
    warn_unsupported_concurrency(adapter.as_ref(), &envelope);

    let outcome = match ctx.scheduled_at {
        Some(at) => adapter.enqueue_at(&envelope, at)?,
        None => adapter.enqueue(&envelope)?,
    };

    let status = match outcome {
        EnqueueResult::Enqueued(provider_job_id) => EnqueueStatus::Enqueued { provider_job_id },
        EnqueueResult::Discarded => EnqueueStatus::Discarded,
    };
    ctx.status = Some(status.clone());
    if matches!(status, EnqueueStatus::Enqueued { .. }) {
        log_enqueued(adapter.name(), &envelope, J::log_arguments());
        job.after_enqueue(&ctx);
    }

    Ok(EnqueuedJob { job_id: ctx.job_id, queue_name: ctx.queue_name, priority: ctx.priority, scheduled_at: ctx.scheduled_at, status })
}

/// Bulk enqueue (`ActiveJob.perform_all_later`). Skips per-job enqueue callbacks
/// (matching Rails `active_job.rb:64`), partitions deferred vs immediate jobs when
/// inside an open transaction, and delegates to [`QueueAdapter::enqueue_all`].
pub fn perform_all_later(jobs: impl IntoIterator<Item = PendingJob>) -> Result<Vec<EnqueuedJob>> {
    let registry = current_registry();
    let adapter = registry.active_adapter();
    let in_tx = crate::record::has_open_transaction();
    let default_defer = adapter.enqueue_after_transaction_commit_default();

    let mut immediate: Vec<(usize, PendingJob)> = Vec::new();
    let mut deferred: Vec<(usize, PendingJob)> = Vec::new();
    let mut results: Vec<Option<EnqueuedJob>> = Vec::new();

    for (idx, mut pending) in jobs.into_iter().enumerate() {
        pending.envelope.queue_name = registry.qualified_queue(&pending.envelope.queue_name);
        pending.envelope.priority = resolve_priority(pending.priority, None, registry.configured_default_priority());
        adapter.capture_extensions(&mut pending.envelope.extensions);
        warn_unsupported_concurrency(adapter.as_ref(), &pending.envelope);
        let defer = match pending.after_commit {
            EnqueueAfterCommit::Always => in_tx,
            EnqueueAfterCommit::Never => false,
            EnqueueAfterCommit::AdapterDefault => in_tx && default_defer,
        };
        results.push(None);
        if defer {
            results[idx] = Some(EnqueuedJob {
                job_id: pending.envelope.job_id.clone(),
                queue_name: pending.envelope.queue_name.clone(),
                priority: pending.envelope.priority,
                scheduled_at: pending.envelope.scheduled_at,
                status: EnqueueStatus::Deferred,
            });
            deferred.push((idx, pending));
        } else {
            immediate.push((idx, pending));
        }
    }

    if !immediate.is_empty() {
        let envelopes: Vec<JobEnvelope> = immediate.iter().map(|(_, p)| p.envelope.clone()).collect();
        let outcomes = adapter.enqueue_all(&envelopes)?;
        let mut enqueued_count = 0usize;
        let mut class_counts: BTreeMap<&str, usize> = BTreeMap::new();
        for ((idx, pending), outcome) in immediate.into_iter().zip(outcomes) {
            let status = match outcome? {
                EnqueueResult::Enqueued(provider_job_id) => {
                    enqueued_count += 1;
                    *class_counts.entry(pending.job_class).or_insert(0) += 1;
                    EnqueueStatus::Enqueued { provider_job_id }
                }
                EnqueueResult::Discarded => EnqueueStatus::Discarded,
            };
            results[idx] = Some(EnqueuedJob {
                job_id: pending.envelope.job_id,
                queue_name: pending.envelope.queue_name,
                priority: pending.envelope.priority,
                scheduled_at: pending.envelope.scheduled_at,
                status,
            });
        }
        let summary = class_counts.into_iter().map(|(k, v)| format!("{v} {k}")).collect::<Vec<_>>().join(", ");
        let noun = if enqueued_count == 1 { "job" } else { "jobs" };
        crate::log(format!("[ActiveJob] Enqueued {enqueued_count} {noun} to {} ({summary})", adapter.name()));
    }

    if !deferred.is_empty() {
        let deferred_envelopes: Vec<JobEnvelope> = deferred.into_iter().map(|(_, p)| p.envelope).collect();
        let adapter_clone = adapter.clone();
        crate::record::after_commit(move || {
            let outcomes = adapter_clone.enqueue_all(&deferred_envelopes)?;
            for outcome in outcomes {
                outcome?;
            }
            Ok(())
        })?;
    }

    Ok(results.into_iter().flatten().collect())
}

/// Runs a job inline without touching any queue adapter (`Job.perform_now`).
/// Retries and continuation resumptions are rescheduled through the active
/// adapter, matching Rails' `perform_now` + `retry_job`.
pub(crate) fn perform_now_typed<J: Job>(job: J, queue: Option<String>, priority: Option<i32>, metadata: BTreeMap<String, String>) -> Result<()> {
    let registry = current_registry();
    let queue_name = registry.qualified_queue(queue.as_deref().unwrap_or_else(|| job.queue()));
    let priority = resolve_priority(priority, job.priority(), registry.configured_default_priority());
    let mut envelope = JobEnvelope::build_for(&job, queue_name, priority, metadata)?;
    envelope.executions = 1;
    envelope.enqueued_at = None;

    let exec = ExecContext::new(envelope, "Inline", None, &registry.middleware, &registry.terminal_failure_hooks);
    let (outcome, err) = exec.run_instance(job);
    match outcome {
        ExecutionOutcome::Finished { .. } | ExecutionOutcome::Discarded { .. } => Ok(()),
        ExecutionOutcome::Rescheduled { envelope, scheduled_at, .. } => {
            registry.active_adapter().enqueue_at(&envelope, scheduled_at)?;
            Ok(())
        }
        ExecutionOutcome::Failed { error, .. } => Err(err.unwrap_or_else(|| Error::Other(error))),
    }
}

/// Executes a serialized [`JobEnvelope`] through the registered job handler,
/// callbacks, continuation handling, panic boundary, and retry/discard policy.
pub fn execute_envelope(envelope: JobEnvelope, adapter_name: &'static str, stopping: Option<StoppingFn>) -> ExecutionOutcome {
    let registry = current_registry();
    let Some(entry) = registry.handlers.get(envelope.job_class.as_str()) else {
        let err = Error::Job(JobError::UnknownJobClass(format!("uninitialized constant {} (register it in app/jobs/mod.rs)", envelope.job_class)));
        crate::log(format!("[ActiveJob] [{}] [{}] Error performing {}: {} ({err})", envelope.job_class, envelope.job_id, envelope.job_class, err.class_name()));
        let ctx = JobCtx::from_envelope(&envelope, adapter_name, None);
        notify_terminal_failure(&registry.terminal_failure_hooks, &ctx, &err);
        return ExecutionOutcome::Failed { error: err.to_string(), metadata: envelope.metadata };
    };
    if envelope.reclaims > entry.max_reclaims {
        let msg = "the worker running this job stopped before it finished".to_string();
        let err = Error::Other(msg.clone());
        crate::log(format!(
            "[ActiveJob] [{}] [{}] Error performing {} (Job ID: {}) from {}({}): {msg} (reclaims {} exceeded max {})",
            envelope.job_class, envelope.job_id, envelope.job_class, envelope.job_id, adapter_name, envelope.queue_name, envelope.reclaims, entry.max_reclaims
        ));
        let ctx = JobCtx::from_envelope(&envelope, adapter_name, None);
        notify_terminal_failure(&registry.terminal_failure_hooks, &ctx, &err);
        return ExecutionOutcome::Failed { error: msg, metadata: envelope.metadata };
    }
    (entry.run)(envelope, adapter_name, stopping, &registry.middleware, &registry.terminal_failure_hooks)
}

/// Shared execution state for a single job run, eliminating parameter threading
/// and unifying terminal-failure logging, `after_discard` panic isolation, and
/// `on_terminal_failure` hook dispatch.
struct ExecContext<'a> {
    envelope: JobEnvelope,
    original_arguments: serde_json::Value,
    original_continuation: Option<crate::jobs::continuation::ContinuationState>,
    ctx: JobCtx,
    adapter_name: &'static str,
    middleware: &'a [Middleware],
    failure_hooks: &'a [TerminalFailureHook],
    tag: String,
    started: Instant,
}

impl<'a> ExecContext<'a> {
    fn new(
        envelope: JobEnvelope,
        adapter_name: &'static str,
        stopping: Option<StoppingFn>,
        middleware: &'a [Middleware],
        failure_hooks: &'a [TerminalFailureHook],
    ) -> Self {
        let tag = format!("[ActiveJob] [{}] [{}]", envelope.job_class, envelope.job_id);
        let original_arguments = envelope.arguments.clone();
        let original_continuation = envelope.continuation.clone();
        let ctx = JobCtx::from_envelope(&envelope, adapter_name, stopping);
        Self { envelope, original_arguments, original_continuation, ctx, adapter_name, middleware, failure_hooks, tag, started: Instant::now() }
    }

    fn log_error(&self, detail: &str) {
        crate::log(format!(
            "{} Error performing {} (Job ID: {}) from {}({}) in {:.1}ms: {detail}",
            self.tag,
            self.envelope.job_class,
            self.envelope.job_id,
            self.adapter_name,
            self.envelope.queue_name,
            ms(self.started)
        ));
    }

    fn fail(&self, err: Error) -> (ExecutionOutcome, Option<Error>) {
        notify_terminal_failure(self.failure_hooks, &self.ctx, &err);
        (ExecutionOutcome::Failed { error: err.to_string(), metadata: self.ctx.metadata.clone() }, Some(err))
    }

    fn fail_logged(&self, err: Error) -> (ExecutionOutcome, Option<Error>) {
        self.log_error(&format!("{} ({err})", err.class_name()));
        self.fail(err)
    }

    fn fail_panic(&self, panic: Box<dyn std::any::Any + Send>) -> (ExecutionOutcome, Option<Error>) {
        let msg = panic_message(panic);
        self.log_error(&msg);
        self.fail(Error::Other(msg))
    }

    fn run_after_discard<J: Job>(&self, job: &J, err: &Error) -> Option<(ExecutionOutcome, Option<Error>)> {
        if let Err(panic) = catch_unwind(AssertUnwindSafe(|| job.after_discard(&self.ctx, err))) {
            let msg = panic_message(panic);
            crate::log(format!("{} Error in after_discard for {}: {msg}", self.tag, self.envelope.job_class));
            return Some(self.fail(Error::Other(msg)));
        }
        None
    }

    fn fail_after_discard<J: Job>(&self, job: &J, err: Error) -> (ExecutionOutcome, Option<Error>) {
        if let Some(panic_outcome) = self.run_after_discard(job, &err) {
            return panic_outcome;
        }
        self.fail_logged(err)
    }

    fn run_instance<J: Job>(mut self, mut job: J) -> (ExecutionOutcome, Option<Error>) {
        let name = J::name();
        let scrub_arguments = name == crate::mailer::MailDeliveryJob::name() || name == crate::mailer::MailerDeliveryJob::name();
        self.started = Instant::now();

        log_perform_start(&self.tag, &self.envelope, self.adapter_name, J::log_arguments());

        // Any previously rescheduled continuation (`envelope.continuation.is_some()`)
        // counts as a resumption — even if the job interrupted before entering its first step.
        if self.envelope.continuation.is_some() {
            self.ctx.resumptions = self.ctx.resumptions.saturating_add(1);
            crate::log(format!("{} Resuming {name} (Job ID: {}) {}", self.tag, self.envelope.job_id, self.ctx.continuation.description()));
        }

        let _locale_guard = crate::i18n::enter_locale(self.envelope.locale.as_deref());
        let run = catch_unwind(AssertUnwindSafe(|| run_with_middleware(self.middleware, &mut self.ctx, |ctx| run_job_callbacks(&mut job, ctx))));

        match run {
            Ok(Ok(Callback::Continue)) => {
                crate::log(format!(
                    "{} Performed {name} (Job ID: {}) from {}({}) in {:.1}ms",
                    self.tag,
                    self.envelope.job_id,
                    self.adapter_name,
                    self.envelope.queue_name,
                    ms(self.started)
                ));
                (ExecutionOutcome::Finished { scrub_arguments, metadata: self.ctx.metadata }, None)
            }
            Ok(Ok(Callback::Halt)) => {
                self.log_error("a before_perform callback halted the job execution");
                (ExecutionOutcome::Finished { scrub_arguments, metadata: self.ctx.metadata }, None)
            }
            Ok(Err(err)) => {
                let cont_cfg = J::continuation_config();
                match &err {
                    Error::Job(JobError::Interrupted { .. }) => {
                        return self.schedule_continuation_resume(&job, &cont_cfg, Some(&err));
                    }
                    Error::Job(JobError::InvalidStep(_) | JobError::Checkpoint(_) | JobError::ResumeLimit(_)) => {
                        return self.fail_after_discard(&job, err);
                    }
                    _ => {
                        if cont_cfg.resume_errors_after_advancing && self.ctx.continuation.is_advanced() {
                            return self.schedule_continuation_resume(&job, &cont_cfg, Some(&err));
                        }
                    }
                }

                let action = match catch_unwind(AssertUnwindSafe(|| job.on_error(&self.ctx, &err))) {
                    Ok(a) => a,
                    Err(panic) => {
                        let msg = panic_message(panic);
                        crate::log(format!("{} Error in on_error for {name}: {msg}", self.tag));
                        return self.fail(Error::Other(msg));
                    }
                };

                match action {
                    OnError::Discard => {
                        crate::log(format!("{} Discarded {name} (Job ID: {}) due to a {} ({err}).", self.tag, self.envelope.job_id, err.class_name()));
                        if let Some(panic_outcome) = self.run_after_discard(&job, &err) {
                            return panic_outcome;
                        }
                        (ExecutionOutcome::Discarded { error: err.to_string(), metadata: self.ctx.metadata }, None)
                    }
                    OnError::Retry(retry) => self.schedule_retry(retry, err, Some(&job)),
                    OnError::Fail => self.fail_after_discard(&job, err),
                }
            }
            Err(panic) => {
                // Never re-serialize possibly half-mutated `job` after a panic.
                self.fail_panic(panic)
            }
        }
    }

    fn schedule_continuation_resume<J: Job>(mut self, job: &J, cfg: &ContinuationConfig, err: Option<&Error>) -> (ExecutionOutcome, Option<Error>) {
        if let Some(max) = cfg.max_resumptions
            && self.ctx.resumptions >= max
        {
            let limit_err = Error::Job(JobError::ResumeLimit(format!("Job was resumed a maximum of {max} times")));
            return self.fail_after_discard(job, limit_err);
        }

        // Persist mutated `&mut self` fields cleanly on continuation checkpoint/resume (replaces ActiveJob::Attributes).
        let serialized_args = match catch_unwind(AssertUnwindSafe(|| serde_json::to_value(job))) {
            Ok(Ok(v)) => v,
            Ok(Err(e)) => {
                let msg = format!("could not serialize {} on continuation resume: {e}", self.envelope.job_class);
                return self.fail(Error::Job(JobError::Serialization(msg)));
            }
            Err(panic) => return self.fail(Error::Other(panic_message(panic))),
        };

        let wait_delta = SignedDuration::try_from(cfg.resume_wait).unwrap_or_else(|_| SignedDuration::from_secs(5));
        let scheduled_at = crate::now() + wait_delta;
        self.envelope.arguments = serialized_args;
        self.envelope.continuation = Some(self.ctx.continuation.state());
        self.envelope.resumptions = self.ctx.resumptions;
        self.envelope.exception_executions = self.ctx.exception_executions;
        self.envelope.metadata = self.ctx.metadata;
        self.envelope.scheduled_at = Some(scheduled_at);
        if let Some(q) = &cfg.resume_queue {
            self.envelope.queue_name = current_registry().qualified_queue(q);
        }
        if let Some(p) = cfg.resume_priority {
            self.envelope.priority = p;
        }

        let wait_secs = cfg.resume_wait.as_secs();
        crate::log(format!(
            "{} Retrying {} (Job ID: {}) after {} attempts in {wait_secs} seconds{}.",
            self.tag,
            self.envelope.job_class,
            self.envelope.job_id,
            self.envelope.executions,
            err.map_or_default(|e| format!(", due to a {} ({e})", e.class_name()))
        ));

        (ExecutionOutcome::Rescheduled { envelope: self.envelope, scheduled_at, last_error: err.map(ToString::to_string), is_resume: true }, None)
    }

    fn schedule_retry<J: Job>(mut self, retry: crate::jobs::retry::RetryPolicy, err: Error, job: Option<&J>) -> (ExecutionOutcome, Option<Error>) {
        let bucket_count = self.ctx.record_bucket_execution(retry.bucket);
        if !retry.attempts.allows_retry(bucket_count) {
            crate::log(format!(
                "{} Stopped retrying {} (Job ID: {}) due to a {} ({err}), which reoccurred on {bucket_count} attempts.",
                self.tag,
                self.envelope.job_class,
                self.envelope.job_id,
                err.class_name()
            ));
            if let Some(job) = job
                && let Some(panic_outcome) = self.run_after_discard(job, &err)
            {
                return panic_outcome;
            }
            return self.fail_logged(err);
        }

        let delay = retry.wait.compute(bucket_count);
        let wait_delta = SignedDuration::try_from(delay).unwrap_or_else(|_| SignedDuration::from_secs(3));
        let scheduled_at = crate::now() + wait_delta;

        // Restore both arguments and continuation from the same pre-execution snapshot.
        self.envelope.arguments = self.original_arguments;
        self.envelope.continuation = self.original_continuation;
        self.envelope.exception_executions = self.ctx.exception_executions;
        self.envelope.metadata = self.ctx.metadata;
        self.envelope.scheduled_at = Some(scheduled_at);
        self.envelope.resumptions = self.ctx.resumptions;
        if let Some(q) = retry.queue {
            self.envelope.queue_name = current_registry().qualified_queue(&q);
        }
        if let Some(p) = retry.priority {
            self.envelope.priority = p;
        }

        crate::log(format!(
            "{} Retrying {} (Job ID: {}) after {bucket_count} attempts in {} seconds, due to a {} ({err}).",
            self.tag,
            self.envelope.job_class,
            self.envelope.job_id,
            delay.as_secs(),
            err.class_name()
        ));

        (ExecutionOutcome::Rescheduled { envelope: self.envelope, scheduled_at, last_error: Some(err.to_string()), is_resume: false }, None)
    }
}

fn execute_typed<J: Job>(
    mut envelope: JobEnvelope,
    adapter_name: &'static str,
    stopping: Option<StoppingFn>,
    middleware: &[Middleware],
    failure_hooks: &[TerminalFailureHook],
) -> ExecutionOutcome {
    let name = J::name();
    envelope.executions = envelope.executions.saturating_add(1);
    let exec = ExecContext::new(envelope, adapter_name, stopping, middleware, failure_hooks);

    // Pre-instantiation deserialization (wrapped in catch_unwind so custom
    // Deserialize panics cannot kill worker threads).
    let job: J = match catch_unwind(AssertUnwindSafe(|| serde_json::from_value(exec.envelope.arguments.clone()))) {
        Ok(Ok(job)) => job,
        Ok(Err(e)) => {
            let _locale_guard = crate::i18n::enter_locale(exec.envelope.locale.as_deref());
            let err = Error::Job(JobError::Deserialization(format!("could not deserialize {name}: {e}")));
            return match catch_unwind(AssertUnwindSafe(|| J::on_deserialization_error(&exec.ctx, &err))) {
                Ok(OnError::Discard) => {
                    crate::log(format!("{} Discarded {name} (Job ID: {}) due to a {} ({err}).", exec.tag, exec.envelope.job_id, err.class_name()));
                    ExecutionOutcome::Discarded { error: err.to_string(), metadata: exec.ctx.metadata }
                }
                Ok(OnError::Retry(retry)) => exec.schedule_retry::<J>(retry, err, None).0,
                Ok(OnError::Fail) => exec.fail_logged(err).0,
                Err(panic) => exec.fail_panic(panic).0,
            };
        }
        Err(panic) => return exec.fail_panic(panic).0,
    };

    exec.run_instance(job).0
}

fn run_with_middleware(middleware: &[Middleware], ctx: &mut JobCtx, inner: impl FnOnce(&mut JobCtx) -> Result<Callback>) -> Result<Callback> {
    if middleware.is_empty() {
        return inner(ctx);
    }
    let mut halted = false;
    let halted_ref = &mut halted;
    let mut inner_opt = Some(inner);
    run_middleware_chain(middleware, ctx, &mut |ctx| {
        let cb = inner_opt.take().expect("middleware invoked next more than once")(ctx)?;
        if cb == Callback::Halt {
            *halted_ref = true;
        }
        Ok(())
    })?;
    Ok(if halted { Callback::Halt } else { Callback::Continue })
}

fn run_middleware_chain(middleware: &[Middleware], ctx: &mut JobCtx, leaf: &mut dyn FnMut(&mut JobCtx) -> Result<()>) -> Result<()> {
    match middleware.split_first() {
        None => leaf(ctx),
        Some((first, rest)) => {
            let next = NextPerform::new(move |ctx| run_middleware_chain(rest, ctx, leaf));
            first(ctx, next)
        }
    }
}

fn run_job_callbacks<J: Job>(job: &mut J, ctx: &mut JobCtx) -> Result<Callback> {
    if job.before_perform(ctx)? == Callback::Halt {
        return Ok(Callback::Halt);
    }
    let next = Perform::new(|job: &mut J, ctx: &mut JobCtx| job.perform(ctx));
    job.around_perform(ctx, next)?;
    job.after_perform(ctx);
    Ok(Callback::Continue)
}

fn log_enqueued(adapter_name: &str, envelope: &JobEnvelope, log_arguments: bool) {
    let now = crate::now();
    let when = match envelope.scheduled_at {
        Some(at) if at > now => format!(" at {}", at.strftime("%Y-%m-%d %H:%M:%S UTC")),
        _ => String::new(),
    };
    let args = if log_arguments { format!(" with arguments: {}", preview(&envelope.job_class, &envelope.arguments.to_string())) } else { String::new() };
    crate::log(format!("[ActiveJob] Enqueued {} (Job ID: {}) to {adapter_name}({}){when}{args}", envelope.job_class, envelope.job_id, envelope.queue_name));
}

fn log_perform_start(tag: &str, envelope: &JobEnvelope, adapter_name: &str, log_arguments: bool) {
    let enqueued = envelope.enqueued_at.map_or_default(|t| format!(" enqueued at {}", t.strftime("%Y-%m-%dT%H:%M:%SZ")));
    let args = if log_arguments { format!(" with arguments: {}", preview(&envelope.job_class, &envelope.arguments.to_string())) } else { String::new() };
    crate::log(format!("{tag} Performing {} (Job ID: {}) from {adapter_name}({}){enqueued}{args}", envelope.job_class, envelope.job_id, envelope.queue_name));
}

/// Job arguments for the log, shortened like Rails' log truncation. Mail bodies
/// can hold working reset links, so mail jobs log only the mailer and subject.
pub(crate) fn preview(name: &str, args: &str) -> String {
    let filtered = serde_json::from_str::<serde_json::Value>(args).map(|mut v| {
        if name == crate::mailer::MailDeliveryJob::name() {
            v = serde_json::json!({ "mailer": v["message"]["mailer"], "subject": v["message"]["subject"] });
        }
        crate::params::filter_json(&mut v);
        v.to_string()
    });
    let args = filtered.as_deref().unwrap_or(args);
    if args.chars().count() <= 200 { args.to_string() } else { format!("{}...", args.chars().take(200).collect::<String>()) }
}

fn ms(started: Instant) -> f64 {
    started.elapsed().as_secs_f64() * 1000.0
}

fn panic_message(panic: Box<dyn std::any::Any + Send>) -> String {
    let msg = panic.downcast_ref::<&str>().map(ToString::to_string).or_else(|| panic.downcast_ref::<String>().cloned());
    format!("job panicked: {}", msg.unwrap_or_else(|| "unknown panic".into()))
}

#[cfg(test)]
mod tests {
    #[test]
    fn mail_job_preview_hides_the_body() {
        let args = r#"{"message":{"mailer":"passwords_mailer/reset","subject":"Reset your password","html":"/passwords/abc123/edit"}}"#;
        assert_eq!(super::preview("MailDeliveryJob", args), r#"{"mailer":"passwords_mailer/reset","subject":"Reset your password"}"#);
    }
}
