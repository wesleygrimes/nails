//! Active Job queue adapter contract ([`QueueAdapter`]), optional test-inspection
//! trait ([`TestableQueueAdapter`]), backend lifecycle hooks ([`JobBackend`]),
//! synchronous [`InlineAdapter`], and thread-local in-memory [`TestAdapter`].

use std::any::Any;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::path::Path;

use crate::DateTime;
use crate::error::{Error, Result};
use crate::jobs::envelope::{EnqueueResult, JobEnvelope, JobError};
use crate::jobs::registry::{ExecutionOutcome, execute_envelope};

/// Opaque queue watermark returned by [`TestableQueueAdapter::queue_watermark`]
/// so test assertions (`assert_enqueued_with`, `assert_performed_jobs`) can scope
/// to jobs enqueued after a point in time without assuming SQL row IDs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub struct QueueWatermark(u64);

impl QueueWatermark {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

/// Filter criteria shared by [`crate::testing`] helpers and
/// [`TestableQueueAdapter`] inspection hooks.
#[derive(Debug, Clone, Default)]
pub struct TestJobFilter {
    pub queues: Vec<String>,
    pub only_classes: Vec<String>,
    pub except_classes: Vec<String>,
    pub due_before: Option<DateTime>,
}

impl TestJobFilter {
    pub fn matches_envelope(&self, env: &JobEnvelope) -> bool {
        if !self.only_classes.is_empty() && !self.only_classes.iter().any(|c| c == &env.job_class) {
            return false;
        }
        if self.except_classes.iter().any(|c| c == &env.job_class) {
            return false;
        }
        if !self.queues.is_empty() && !self.queues.iter().any(|q| q == &env.queue_name) {
            return false;
        }
        if let Some(cutoff) = self.due_before
            && env.scheduled_at.is_some_and(|at| at > cutoff)
        {
            return false;
        }
        true
    }
}

/// Optional test-inspection and synchronous draining contract implemented by
/// queue adapters that support [`crate::testing`] helpers (`TestAdapter`,
/// `nails_queue::DatabaseAdapter`).
pub trait TestableQueueAdapter: Send + Sync {
    /// Monotonic high-water mark before a test block (`assert_enqueued_with`,
    /// `assert_performed_jobs`).
    fn queue_watermark(&self) -> QueueWatermark;

    /// Open (unfinished, unfailed) job envelopes matching `filter`.
    fn enqueued_envelopes_matching(&self, filter: &TestJobFilter) -> Result<Vec<JobEnvelope>>;

    /// Envelopes enqueued after `watermark`, optionally restricted to `class_name`.
    fn enqueued_envelopes_after(&self, watermark: QueueWatermark, class_name: Option<&str>) -> Result<Vec<JobEnvelope>>;

    /// Most recent terminal failure message recorded by this adapter (for tests).
    fn last_failed_error(&self) -> Option<String>;

    /// Drains due jobs matching `filter` synchronously on the current thread for
    /// [`crate::testing::perform_enqueued_jobs`] and friends.
    fn work_off_for_test(
        &self,
        filter: &TestJobFilter,
        after: Option<QueueWatermark>,
        propagate_errors: bool,
        max_jobs: usize,
        on_performed: &mut dyn FnMut(JobEnvelope),
    ) -> Result<usize>;

    /// Resets any thread-local in-memory test state when a test transaction ends.
    /// Database-backed adapters inherit the default no-op because test
    /// transactions roll back automatically.
    fn clear_for_test(&self) -> Result<()> {
        Ok(())
    }
}

/// Object-safe backend interface for enqueuing jobs (`ActiveJob::QueueAdapters::AbstractAdapter`).
pub trait QueueAdapter: Send + Sync + 'static {
    fn name(&self) -> &'static str;

    fn enqueue(&self, job: &JobEnvelope) -> Result<EnqueueResult>;

    fn enqueue_at(&self, job: &JobEnvelope, at: DateTime) -> Result<EnqueueResult>;

    fn enqueue_all(&self, jobs: &[JobEnvelope]) -> Result<Vec<Result<EnqueueResult>>> {
        Ok(jobs
            .iter()
            .map(|j| match j.scheduled_at {
                Some(at) => self.enqueue_at(j, at),
                None => self.enqueue(j),
            })
            .collect())
    }

    /// Whether [`crate::jobs::EnqueueAfterCommit::AdapterDefault`] should defer
    /// enqueues inside an open `nails::transaction` via `nails::record::after_commit`.
    ///
    /// In-transaction database adapters (such as `nails_queue::DatabaseAdapter`),
    /// [`InlineAdapter`], and [`TestAdapter`] return `false`. External out-of-band
    /// adapters (Redis, SQS, etc.) inherit `true`.
    fn enqueue_after_transaction_commit_default(&self) -> bool {
        true
    }

    /// Whether this adapter enforces [`crate::jobs::Job::concurrency`] limits.
    /// Adapters that return `false` trigger a one-time warning when a job with
    /// concurrency limits is enqueued.
    fn supports_concurrency(&self) -> bool {
        false
    }

    /// Cooperative shutdown / test-interruption signal checked at continuation checkpoints.
    fn is_stopping(&self, _job: Option<&JobEnvelope>) -> Option<String> {
        None
    }

    /// Captures adapter-specific ambient context (such as a thread-local batch ID
    /// in `nails-queue`) into `extensions` synchronously at enqueue time — before
    /// any `after_commit` deferral.
    fn capture_extensions(&self, _extensions: &mut BTreeMap<String, String>) {}

    /// Opts this adapter into [`crate::testing`] inspection and synchronous
    /// draining (`assert_enqueued_jobs`, `perform_enqueued_jobs`, etc.).
    fn as_testable(&self) -> Option<&dyn TestableQueueAdapter> {
        None
    }
}

/// Handle returned by [`JobBackend::spawn_in_server`] so `nails server` can
/// cleanly drain background job workers after HTTP shutdown.
pub trait ShutdownHandle: Send {
    fn shutdown(self: Box<Self>);
}

/// Optional CLI, schema, and in-server supervisor hooks registered by a queue
/// backend crate (such as `nails-queue`).
pub trait JobBackend: Send + Sync + 'static {
    /// Downcast hook so a backend crate can retrieve its own installed configuration
    /// atomically from [`crate::jobs::backend::active_backend`].
    fn as_any(&self) -> &dyn Any;

    /// Ensures backend tables or schema exist (called on boot, `db:prepare`, and test setup).
    fn prepare_schema(&self) -> Result<()> {
        Ok(())
    }

    /// Handles `nails jobs` and `nails jobs:*` subcommands. Return `None` if
    /// `command` is not recognized by this backend.
    fn run_command(&self, _command: &str, _args: &[String], _root: &Path, _env: &str) -> Option<Result<()>> {
        None
    }

    /// Spawns an in-process job supervisor during `nails server` (e.g. dev mode
    /// or `NAILS_JOBS_IN_SERVER=1`).
    fn spawn_in_server(&self, _root: &Path, _env: &str) -> Result<Option<Box<dyn ShutdownHandle>>> {
        Ok(None)
    }
}

/// Runs jobs synchronously on enqueue through full `JobEnvelope` serialization.
/// Rejects delayed `enqueue_at` calls, matching Rails' `InlineAdapter`.
#[derive(Debug, Default, Clone, Copy)]
pub struct InlineAdapter;

impl QueueAdapter for InlineAdapter {
    fn name(&self) -> &'static str {
        "Inline"
    }

    fn enqueue(&self, job: &JobEnvelope) -> Result<EnqueueResult> {
        let mut current = job.clone();
        let mut hops = 0u32;
        loop {
            match execute_envelope(current, self.name(), None) {
                ExecutionOutcome::Finished { .. } | ExecutionOutcome::Discarded { .. } => return Ok(EnqueueResult::Enqueued(None)),
                ExecutionOutcome::Failed { error, .. } => return Err(Error::Other(error)),
                ExecutionOutcome::Rescheduled { envelope, scheduled_at, .. } => {
                    hops += 1;
                    if hops > 100 {
                        return Err(Error::Job(JobError::Enqueue("InlineAdapter exceeded 100 inline retry hops".into())));
                    }
                    if scheduled_at > crate::now() {
                        return self.enqueue_at(&envelope, scheduled_at);
                    }
                    current = envelope;
                }
            }
        }
    }

    fn enqueue_at(&self, _job: &JobEnvelope, _at: DateTime) -> Result<EnqueueResult> {
        Err(Error::Job(JobError::Unsupported("InlineAdapter does not support delayed jobs; install nails-framework-queue or another queueing backend".into())))
    }

    fn enqueue_after_transaction_commit_default(&self) -> bool {
        false
    }
}

// ---------------------------------------------------------------------------
// Thread-local in-memory `TestAdapter` (`ActiveJob::QueueAdapters::TestAdapter`)
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct TestQueuedJob {
    id: u64,
    envelope: JobEnvelope,
    scheduled_at: DateTime,
    claimed: bool,
    finished: bool,
    failed: bool,
    last_error: Option<String>,
}

#[derive(Default)]
struct TestQueueState {
    next_id: u64,
    jobs: Vec<TestQueuedJob>,
}

thread_local! {
    static TEST_QUEUE: RefCell<TestQueueState> = RefCell::new(TestQueueState::default());
}

/// Thread-local in-memory queue adapter used automatically by [`crate::testing`]
/// when no external queue adapter (such as `nails_queue::DatabaseAdapter`) is installed.
#[derive(Debug, Default, Clone, Copy)]
pub struct TestAdapter;

impl TestAdapter {
    pub fn new() -> Self {
        Self
    }

    /// Clears all jobs stored on the current thread.
    pub fn clear() {
        TEST_QUEUE.with(|q| {
            let mut state = q.borrow_mut();
            state.jobs.clear();
        });
    }
}

impl QueueAdapter for TestAdapter {
    fn name(&self) -> &'static str {
        "Test"
    }

    fn enqueue(&self, job: &JobEnvelope) -> Result<EnqueueResult> {
        let at = job.scheduled_at.unwrap_or_else(crate::now);
        self.enqueue_at(job, at)
    }

    fn enqueue_at(&self, job: &JobEnvelope, at: DateTime) -> Result<EnqueueResult> {
        let id = TEST_QUEUE.with(|q| {
            let mut state = q.borrow_mut();
            state.next_id += 1;
            let id = state.next_id;
            let mut envelope = job.clone();
            envelope.provider_job_id = Some(id.to_string());
            envelope.scheduled_at = Some(at);
            state.jobs.push(TestQueuedJob { id, envelope, scheduled_at: at, claimed: false, finished: false, failed: false, last_error: None });
            id
        });
        Ok(EnqueueResult::Enqueued(Some(id.to_string())))
    }

    fn enqueue_after_transaction_commit_default(&self) -> bool {
        false
    }

    fn as_testable(&self) -> Option<&dyn TestableQueueAdapter> {
        Some(self)
    }
}

impl TestableQueueAdapter for TestAdapter {
    fn queue_watermark(&self) -> QueueWatermark {
        QueueWatermark::new(TEST_QUEUE.with(|q| q.borrow().next_id))
    }

    fn enqueued_envelopes_matching(&self, filter: &TestJobFilter) -> Result<Vec<JobEnvelope>> {
        Ok(TEST_QUEUE.with(|q| {
            q.borrow().jobs.iter().filter(|j| !j.finished && !j.failed && filter.matches_envelope(&j.envelope)).map(|j| j.envelope.clone()).collect()
        }))
    }

    fn enqueued_envelopes_after(&self, watermark: QueueWatermark, class_name: Option<&str>) -> Result<Vec<JobEnvelope>> {
        let min_id = watermark.as_u64();
        Ok(TEST_QUEUE.with(|q| {
            q.borrow().jobs.iter().filter(|j| j.id > min_id && class_name.is_none_or(|c| j.envelope.job_class == c)).map(|j| j.envelope.clone()).collect()
        }))
    }

    fn last_failed_error(&self) -> Option<String> {
        TEST_QUEUE.with(|q| q.borrow().jobs.iter().rev().find(|j| j.failed).and_then(|j| j.last_error.clone()))
    }

    fn work_off_for_test(
        &self,
        filter: &TestJobFilter,
        after: Option<QueueWatermark>,
        propagate_errors: bool,
        max_jobs: usize,
        on_performed: &mut dyn FnMut(JobEnvelope),
    ) -> Result<usize> {
        let min_id = after.map(QueueWatermark::as_u64);
        let mut count = 0;
        while count < max_jobs {
            let cutoff = filter.due_before.unwrap_or_else(crate::now);
            let next: Option<(u64, JobEnvelope)> = TEST_QUEUE.with(|q| {
                let mut state = q.borrow_mut();
                let best_idx = state
                    .jobs
                    .iter()
                    .enumerate()
                    .filter(|(_, j)| {
                        !j.claimed
                            && !j.finished
                            && !j.failed
                            && min_id.is_none_or(|min| j.id > min)
                            && j.scheduled_at <= cutoff
                            && filter.matches_envelope(&j.envelope)
                    })
                    .min_by_key(|(_, j)| (j.envelope.priority, j.scheduled_at, j.id))
                    .map(|(i, _)| i)?;
                let entry = &mut state.jobs[best_idx];
                entry.claimed = true;
                Some((entry.id, entry.envelope.clone()))
            });
            let Some((row_id, envelope)) = next else {
                break;
            };
            let recorded = envelope.clone();
            let outcome = execute_envelope(envelope, self.name(), None);
            let failed_err = TEST_QUEUE.with(|q| {
                let mut state = q.borrow_mut();
                let entry = state.jobs.iter_mut().find(|j| j.id == row_id)?;
                entry.claimed = false;
                match outcome {
                    ExecutionOutcome::Finished { scrub_arguments, metadata } => {
                        entry.finished = true;
                        entry.envelope.executions = entry.envelope.executions.saturating_add(1);
                        entry.envelope.metadata = metadata;
                        if scrub_arguments {
                            entry.envelope.arguments = serde_json::json!({});
                        }
                        None
                    }
                    ExecutionOutcome::Discarded { error, metadata } => {
                        entry.finished = true;
                        entry.envelope.executions = entry.envelope.executions.saturating_add(1);
                        entry.envelope.metadata = metadata;
                        entry.last_error = Some(error);
                        None
                    }
                    ExecutionOutcome::Rescheduled { envelope, scheduled_at, last_error, .. } => {
                        entry.envelope = envelope;
                        entry.scheduled_at = scheduled_at;
                        entry.last_error = last_error;
                        None
                    }
                    ExecutionOutcome::Failed { error, metadata } => {
                        entry.failed = true;
                        entry.envelope.executions = entry.envelope.executions.saturating_add(1);
                        entry.envelope.metadata = metadata;
                        entry.last_error = Some(error.clone());
                        Some(error)
                    }
                }
            });
            count += 1;
            on_performed(recorded);
            if propagate_errors && let Some(err) = failed_err {
                return Err(Error::Other(err));
            }
        }
        Ok(count)
    }

    fn clear_for_test(&self) -> Result<()> {
        Self::clear();
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Shared OS shutdown signal helpers (`nails server` & queue worker processes)
// ---------------------------------------------------------------------------

/// Awaits the first `SIGINT` or `SIGTERM` (on Unix) / Ctrl-C (elsewhere).
pub async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Synchronously blocks the current thread until `SIGINT` or `SIGTERM` arrives.
pub fn block_on_shutdown_signal() {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("tokio signal runtime");
    runtime.block_on(wait_for_shutdown_signal());
}

/// Spawns a lightweight signal watcher during graceful shutdown drain so a
/// second `SIGINT`/`SIGTERM` force-exits instead of waiting for drain timeout.
pub fn spawn_second_signal_exit() {
    let _ = std::thread::Builder::new().name("nails-force-exit".into()).spawn(|| {
        if let Ok(rt) = tokio::runtime::Builder::new_current_thread().enable_all().build() {
            rt.block_on(wait_for_shutdown_signal());
            eprintln!("\n- Force stopping");
            std::process::exit(130);
        }
    });
}
