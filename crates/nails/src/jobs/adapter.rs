//! Active Job queue adapter contract ([`QueueAdapter`]) and synchronous
//! [`InlineAdapter`]. The default database-backed adapter lives in
//! [`crate::jobs::solid_queue::DatabaseAdapter`].

use crate::DateTime;
use crate::error::{Error, Result};
use crate::jobs::envelope::{EnqueueResult, JobEnvelope, JobError};
use crate::jobs::registry::{ExecutionOutcome, execute_envelope};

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
    /// Built-in [`crate::jobs::DatabaseAdapter`] and [`InlineAdapter`] return `false`
    /// (DB enqueue already commits/rolls back atomically with the active transaction,
    /// and inline execution should propagate errors immediately). External out-of-band
    /// adapters (Redis, SQS, etc.) inherit `true`.
    fn enqueue_after_transaction_commit_default(&self) -> bool {
        true
    }

    /// Cooperative shutdown / test-interruption signal checked at continuation checkpoints.
    fn is_stopping(&self, _job: Option<&JobEnvelope>) -> Option<String> {
        None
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
        Err(Error::Job(JobError::Unsupported("InlineAdapter does not support delayed jobs; use DatabaseAdapter or another queueing backend".into())))
    }

    fn enqueue_after_transaction_commit_default(&self) -> bool {
        false
    }
}
