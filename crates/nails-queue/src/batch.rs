//! Tracked job batches with `on_finish`, `on_success`, and `on_failure`
//! callback jobs, JSON metadata, Postgres-safe completion detection, and a
//! stalled-batch sweeper (`SolidQueue::Batch` & `SolidQueue::BatchExecution`).

use std::cell::Cell;
use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use jiff::SignedDuration;
use serde::{Deserialize, Serialize};

use crate::adapter::enqueue_batch_callback_envelope;
use crate::schema::ensure_table;
use nails::DateTime;
use nails::db::{Row, ToValue};
use nails::error::{Error, Result};
use nails::jobs::backend::uuid_v4;
use nails::jobs::{Job, JobCtx, JobEnvelope, JobError, PendingJob};
use nails::record::{has_open_transaction, transaction, with_connection, write_transaction};

pub(crate) const BATCH_ID_EXT: &str = "nails_queue.batch_id";
pub(crate) const CALLBACK_BATCH_ID_EXT: &str = "nails_queue.callback_batch_id";

/// Error returned when adding jobs to a [`Batch`] that has already finished
/// (`SolidQueue::Batch::AlreadyFinished`), wrapped in [`nails::Error::Custom`].
/// Match via `err.is::<BatchAlreadyFinished>()` or `err.downcast_ref::<BatchAlreadyFinished>()`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchAlreadyFinished(pub String);

impl fmt::Display for BatchAlreadyFinished {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for BatchAlreadyFinished {}

pub(crate) fn parse_ext_i64(val: Option<&str>) -> Option<i64> {
    val.and_then(|s| s.parse::<i64>().ok())
}

pub(crate) fn envelope_batch_id(env: &JobEnvelope) -> Option<i64> {
    parse_ext_i64(env.extensions.get(BATCH_ID_EXT).map(String::as_str))
}

pub(crate) fn envelope_callback_batch_id(env: &JobEnvelope) -> Option<i64> {
    parse_ext_i64(env.extensions.get(CALLBACK_BATCH_ID_EXT).map(String::as_str))
}

pub(crate) fn set_envelope_batch_id(env: &mut JobEnvelope, id: i64) {
    env.extensions.insert(BATCH_ID_EXT.to_string(), id.to_string());
}

pub(crate) fn set_envelope_callback_batch_id(env: &mut JobEnvelope, id: i64) {
    env.extensions.insert(CALLBACK_BATCH_ID_EXT.to_string(), id.to_string());
}

pub(crate) fn clear_envelope_batch_ids(env: &mut JobEnvelope) {
    env.extensions.remove(BATCH_ID_EXT);
    env.extensions.remove(CALLBACK_BATCH_ID_EXT);
}

pub(crate) fn capture_batch_extension(extensions: &mut BTreeMap<String, String>) {
    if let Some(id) = current_batch_id() {
        extensions.entry(BATCH_ID_EXT.to_string()).or_insert_with(|| id.to_string());
    }
}

/// Extension trait adding [`Batch`] lookup and batch ID accessors to
/// [`nails::JobCtx`] (`ActiveJob::BatchId#batch`).
pub trait JobCtxBatchExt {
    /// Loads the owning or callback [`Batch`] for this job, checking
    /// `callback_batch_id` before `batch_id`. Delegates to [`Batch::for_ctx`].
    fn batch(&self) -> Result<Option<Batch>>;

    /// The owning batch ID for a member job, if any.
    fn batch_id(&self) -> Option<i64>;

    /// The observed batch ID for an `on_finish` / `on_success` / `on_failure` callback job.
    fn callback_batch_id(&self) -> Option<i64>;
}

impl JobCtxBatchExt for JobCtx {
    fn batch(&self) -> Result<Option<Batch>> {
        Batch::for_ctx(self)
    }

    fn batch_id(&self) -> Option<i64> {
        parse_ext_i64(self.extension(BATCH_ID_EXT))
    }

    fn callback_batch_id(&self) -> Option<i64> {
        parse_ext_i64(self.extension(CALLBACK_BATCH_ID_EXT))
    }
}

thread_local! {
    static CURRENT_BATCH_ID: Cell<Option<i64>> = const { Cell::new(None) };
}

pub(crate) fn current_batch_id() -> Option<i64> {
    CURRENT_BATCH_ID.get()
}

pub(crate) fn with_batch_context<T>(batch_id: Option<i64>, f: impl FnOnce() -> T) -> T {
    struct Restore(Option<i64>);
    impl Drop for Restore {
        fn drop(&mut self) {
            CURRENT_BATCH_ID.set(self.0);
        }
    }
    let _restore = Restore(CURRENT_BATCH_ID.replace(batch_id));
    f()
}

/// Lifecycle state of a [`Batch`], matching `SolidQueue::Batch#status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchStatus {
    Pending,
    Enqueued,
    Completed,
    Failed,
}

/// Progress snapshot of a [`Batch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchProgress {
    pub total: u32,
    pub completed: u32,
    pub failed: u32,
    pub pending: u32,
}

/// Result counts returned by [`Batch::sweep_stalled`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BatchSweepResult {
    pub stale_executions: usize,
    pub finished_batches: usize,
    pub started_batches: usize,
}

/// A tracked group of jobs with completion callbacks and JSON metadata.
#[derive(Debug, Clone)]
pub struct Batch {
    pub id: i64,
    pub active_job_batch_id: String,
    pub description: Option<String>,
    pub metadata: serde_json::Value,
    pub total_jobs: u32,
    pub completed_jobs_stored: u32,
    pub failed_jobs_stored: u32,
    pub enqueued_at: Option<DateTime>,
    pub finished_at: Option<DateTime>,
    pub failed_at: Option<DateTime>,
    pub created_at: DateTime,
    pub updated_at: DateTime,
}

/// Builder for creating and enqueueing a [`Batch`].
#[derive(Default)]
pub struct BatchBuilder {
    description: Option<String>,
    metadata: serde_json::Value,
    on_finish: Option<JobEnvelope>,
    on_success: Option<JobEnvelope>,
    on_failure: Option<JobEnvelope>,
}

fn prepare_callback_envelope(pending: PendingJob) -> JobEnvelope {
    // Callbacks are never part of the batch they observe.
    let mut envelope = pending.into_resolved_envelope();
    clear_envelope_batch_ids(&mut envelope);
    envelope
}

impl BatchBuilder {
    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    pub fn metadata(mut self, metadata: serde_json::Value) -> Self {
        self.metadata = metadata;
        self
    }

    pub fn on_finish<J: Job>(self, job: J) -> Result<Self> {
        Ok(self.on_finish_pending(job.into_pending()?))
    }

    pub fn on_finish_pending(mut self, pending: PendingJob) -> Self {
        self.on_finish = Some(prepare_callback_envelope(pending));
        self
    }

    pub fn on_success<J: Job>(self, job: J) -> Result<Self> {
        Ok(self.on_success_pending(job.into_pending()?))
    }

    pub fn on_success_pending(mut self, pending: PendingJob) -> Self {
        self.on_success = Some(prepare_callback_envelope(pending));
        self
    }

    pub fn on_failure<J: Job>(self, job: J) -> Result<Self> {
        Ok(self.on_failure_pending(job.into_pending()?))
    }

    pub fn on_failure_pending(mut self, pending: PendingJob) -> Self {
        self.on_failure = Some(prepare_callback_envelope(pending));
        self
    }

    /// Creates the batch, runs `f` with this batch active in thread-local context
    /// so every `perform_later` and `perform_all_later` joins it, and marks the
    /// batch enqueued once the surrounding transaction commits.
    pub fn enqueue(self, f: impl FnOnce(&Batch) -> Result<()>) -> Result<Batch> {
        ensure_table()?;
        let nested_in_outer_tx = has_open_transaction();
        let meta_value = if self.metadata.is_null() { serde_json::json!({}) } else { self.metadata };
        let meta_json = meta_value.to_string();
        let on_finish_json = self.on_finish.as_ref().and_then(|e| serde_json::to_string(e).ok());
        let on_success_json = self.on_success.as_ref().and_then(|e| serde_json::to_string(e).ok());
        let on_failure_json = self.on_failure.as_ref().and_then(|e| serde_json::to_string(e).ok());

        let batch = transaction(|| {
            let now = nails::now();
            let uid = uuid_v4();
            let id: i64 = with_connection(|c| {
                c.query_row(
                    "INSERT INTO nails_job_batches
                     (active_job_batch_id, description, on_finish, on_success, on_failure, metadata, created_at, updated_at)
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                     RETURNING id",
                    &[
                        uid.to_value(),
                        self.description.to_value(),
                        on_finish_json.to_value(),
                        on_success_json.to_value(),
                        on_failure_json.to_value(),
                        meta_json.to_value(),
                        now.to_value(),
                        now.to_value(),
                    ],
                )
            })?;
            let batch = Batch::find(id)?.expect("inserted batch row");
            with_batch_context(Some(id), || f(&batch))?;
            if nested_in_outer_tx {
                nails::record::after_commit(move || start_by_id(id))?;
            }
            Ok(batch)
        })?;

        if !nested_in_outer_tx {
            start_by_id(batch.id)?;
        }

        Ok(Batch::find(batch.id)?.unwrap_or(batch))
    }
}

impl Batch {
    pub fn builder() -> BatchBuilder {
        BatchBuilder::default()
    }

    /// Loads the owning or callback [`Batch`] for `ctx`, checking callback
    /// correlation before membership (matching `ActiveJob::BatchId#batch`).
    pub fn for_ctx(ctx: &JobCtx) -> Result<Option<Self>> {
        match ctx.callback_batch_id().or_else(|| ctx.batch_id()) {
            Some(id) => Self::find(id),
            None => Ok(None),
        }
    }

    pub fn find(id: i64) -> Result<Option<Self>> {
        ensure_table()?;
        with_connection(|c| {
            let rows = c.query(
                "SELECT id, active_job_batch_id, description, metadata, total_jobs, completed_jobs, failed_jobs,
                        enqueued_at, finished_at, failed_at, created_at, updated_at
                 FROM nails_job_batches
                 WHERE id = ?",
                &[id.to_value()],
            )?;
            rows.first().map(row_to_batch).transpose()
        })
    }

    pub fn find_by_uid(active_job_batch_id: &str) -> Result<Option<Self>> {
        ensure_table()?;
        with_connection(|c| {
            let rows = c.query(
                "SELECT id, active_job_batch_id, description, metadata, total_jobs, completed_jobs, failed_jobs,
                        enqueued_at, finished_at, failed_at, created_at, updated_at
                 FROM nails_job_batches
                 WHERE active_job_batch_id = ?",
                &[active_job_batch_id.to_value()],
            )?;
            rows.first().map(row_to_batch).transpose()
        })
    }

    pub fn reload(&self) -> Result<Self> {
        Self::find(self.id)?.ok_or_else(|| Error::RecordNotFound(format!("Batch {} not found", self.id)))
    }

    /// Adds more jobs to an unfinished batch, failing with
    /// [`BatchAlreadyFinished`] (via [`Error::custom`]) if the batch already finished.
    pub fn add(&self, f: impl FnOnce(&Batch) -> Result<()>) -> Result<Batch> {
        let fresh = self.reload()?;
        if fresh.is_finished() {
            return Err(Error::custom(BatchAlreadyFinished(format!("Can't enqueue into already finished batch {}", self.id))));
        }
        let nested_in_outer_tx = has_open_transaction();
        let id = self.id;
        transaction(|| {
            with_batch_context(Some(id), || f(&fresh))?;
            if nested_in_outer_tx {
                nails::record::after_commit(move || start_by_id(id))?;
            }
            Ok(())
        })?;
        if !nested_in_outer_tx {
            start_by_id(id)?;
        }
        self.reload()
    }

    pub fn update_metadata(&self, metadata: serde_json::Value) -> Result<Batch> {
        let now = nails::now();
        with_connection(|c| {
            c.execute(
                "UPDATE nails_job_batches SET metadata = ?, updated_at = ? WHERE id = ?",
                &[metadata.to_string().to_value(), now.to_value(), self.id.to_value()],
            )
        })?;
        self.reload()
    }

    pub fn set_on_finish_pending(&self, pending: PendingJob) -> Result<()> {
        let env = prepare_callback_envelope(pending);
        let json = serde_json::to_string(&env).map_err(|e| Error::Job(JobError::Serialization(e.to_string())))?;
        let now = nails::now();
        with_connection(|c| {
            c.execute("UPDATE nails_job_batches SET on_finish = ?, updated_at = ? WHERE id = ?", &[json.to_value(), now.to_value(), self.id.to_value()])
        })?;
        Ok(())
    }

    pub fn set_on_success_pending(&self, pending: PendingJob) -> Result<()> {
        let env = prepare_callback_envelope(pending);
        let json = serde_json::to_string(&env).map_err(|e| Error::Job(JobError::Serialization(e.to_string())))?;
        let now = nails::now();
        with_connection(|c| {
            c.execute("UPDATE nails_job_batches SET on_success = ?, updated_at = ? WHERE id = ?", &[json.to_value(), now.to_value(), self.id.to_value()])
        })?;
        Ok(())
    }

    pub fn set_on_failure_pending(&self, pending: PendingJob) -> Result<()> {
        let env = prepare_callback_envelope(pending);
        let json = serde_json::to_string(&env).map_err(|e| Error::Job(JobError::Serialization(e.to_string())))?;
        let now = nails::now();
        with_connection(|c| {
            c.execute("UPDATE nails_job_batches SET on_failure = ?, updated_at = ? WHERE id = ?", &[json.to_value(), now.to_value(), self.id.to_value()])
        })?;
        Ok(())
    }

    pub fn status(&self) -> BatchStatus {
        if self.finished_at.is_some() {
            if self.failed_at.is_some() { BatchStatus::Failed } else { BatchStatus::Completed }
        } else if self.enqueued_at.is_some() {
            BatchStatus::Enqueued
        } else {
            BatchStatus::Pending
        }
    }

    pub fn is_finished(&self) -> bool {
        self.finished_at.is_some()
    }

    pub fn is_failed(&self) -> bool {
        self.failed_at.is_some()
    }

    pub fn is_succeeded(&self) -> bool {
        self.finished_at.is_some() && self.failed_at.is_none()
    }

    pub fn is_enqueued(&self) -> bool {
        self.enqueued_at.is_some()
    }

    pub fn progress(&self) -> Result<BatchProgress> {
        if self.is_finished() {
            return Ok(BatchProgress { total: self.total_jobs, completed: self.completed_jobs_stored, failed: self.failed_jobs_stored, pending: 0 });
        }
        let (pending, failed): (i64, i64) = with_connection(|c| {
            let pending: i64 = c.query_row("SELECT COUNT(*) FROM nails_job_batch_executions WHERE batch_id = ?", &[self.id.to_value()])?;
            let failed: i64 = c.query_row("SELECT COUNT(*) FROM nails_jobs WHERE batch_id = ? AND failed_at IS NOT NULL", &[self.id.to_value()])?;
            Ok((pending, failed))
        })?;
        let pending = pending.max(0) as u32;
        let failed = failed.max(0) as u32;
        let completed = self.total_jobs.saturating_sub(pending).saturating_sub(failed);
        Ok(BatchProgress { total: self.total_jobs, completed, failed, pending })
    }

    pub fn progress_percentage(&self) -> Result<f64> {
        let p = self.progress()?;
        if p.total == 0 {
            return Ok(0.0);
        }
        let done = f64::from(p.total.saturating_sub(p.pending));
        Ok(((done * 100.0 / f64::from(p.total)) * 100.0).round() / 100.0)
    }

    /// Repairs batches whose normal completion detection missed an edge case:
    /// stale tracking rows for finished/failed jobs, unfinalized empty batches,
    /// and crashed unstarted batches (`SolidQueue::Batch::Sweepable`).
    pub fn sweep_stalled(stalled_for: Duration, batch_size: usize) -> Result<BatchSweepResult> {
        ensure_table()?;
        let limit = batch_size.max(1) as i64;
        let mut res = BatchSweepResult::default();

        // 1. Remove tracking rows whose jobs are already finished or failed.
        let stale: Vec<(i64, i64)> = with_connection(|c| {
            c.query(
                "SELECT be.job_id, be.batch_id
                 FROM nails_job_batch_executions be
                 JOIN nails_jobs j ON j.id = be.job_id
                 WHERE j.finished_at IS NOT NULL OR j.failed_at IS NOT NULL
                 LIMIT ?",
                &[limit.to_value()],
            )?
            .iter()
            .map(|r| Ok((r.get_index(0)?, r.get_index(1)?)))
            .collect()
        })?;
        for (job_id, batch_id) in stale {
            let deleted = with_connection(|c| c.execute("DELETE FROM nails_job_batch_executions WHERE job_id = ?", &[job_id.to_value()]))?;
            if deleted > 0 {
                res.stale_executions += 1;
                let _ = try_finish(batch_id);
            }
        }

        // 2. Finalize enqueued batches with no remaining tracking rows.
        let unfinalized: Vec<i64> = with_connection(|c| {
            c.query(
                "SELECT b.id
                 FROM nails_job_batches b
                 WHERE b.finished_at IS NULL
                   AND b.enqueued_at IS NOT NULL
                   AND NOT EXISTS (SELECT 1 FROM nails_job_batch_executions be WHERE be.batch_id = b.id)
                 LIMIT ?",
                &[limit.to_value()],
            )?
            .iter()
            .map(|r| r.get_index(0))
            .collect()
        })?;
        for id in unfinalized {
            match try_finish(id) {
                Ok(true) => res.finished_batches += 1,
                Ok(false) => {}
                Err(e) => nails::log(format!("[NailsQueue] Batch sweeper failed to finalize batch {id}: {e}")),
            }
        }

        // 3. Start batches that crashed before setting `enqueued_at`.
        let cutoff = nails::now() - SignedDuration::try_from(stalled_for).unwrap_or_else(|_| SignedDuration::from_mins(5));
        let unstarted: Vec<i64> = with_connection(|c| {
            c.query(
                "SELECT id FROM nails_job_batches WHERE finished_at IS NULL AND enqueued_at IS NULL AND created_at < ? LIMIT ?",
                &[cutoff.to_value(), limit.to_value()],
            )?
            .iter()
            .map(|r| r.get_index(0))
            .collect()
        })?;
        for id in unstarted {
            start_by_id(id)?;
            res.started_batches += 1;
        }

        Ok(res)
    }

    /// Deletes succeeded batches older than `older_than` in chunks (`SolidQueue::Batch::Clearable`).
    pub fn clear_finished(older_than: Duration, batch_size: usize) -> Result<usize> {
        ensure_table()?;
        let limit = batch_size.max(1) as i64;
        let before = nails::now() - SignedDuration::try_from(older_than).unwrap_or_else(|_| SignedDuration::from_hours(24));
        let mut total = 0usize;
        loop {
            let deleted = with_connection(|c| {
                c.execute(
                    "DELETE FROM nails_job_batches
                     WHERE id IN (
                         SELECT id FROM nails_job_batches
                         WHERE finished_at IS NOT NULL
                           AND failed_at IS NULL
                           AND finished_at < ?
                           AND NOT EXISTS (SELECT 1 FROM nails_job_batch_executions be WHERE be.batch_id = nails_job_batches.id)
                         LIMIT ?
                     )",
                    &[before.to_value(), limit.to_value()],
                )
            })?;
            total += deleted;
            if deleted < batch_size.max(1) {
                return Ok(total);
            }
        }
    }
}

fn row_to_batch(r: &Row) -> Result<Batch> {
    let raw_meta: String = r.get("metadata")?;
    let metadata = serde_json::from_str(&raw_meta).unwrap_or_else(|_| serde_json::json!({}));
    Ok(Batch {
        id: r.get("id")?,
        active_job_batch_id: r.get("active_job_batch_id")?,
        description: r.get("description")?,
        metadata,
        total_jobs: r.get("total_jobs")?,
        completed_jobs_stored: r.get("completed_jobs")?,
        failed_jobs_stored: r.get("failed_jobs")?,
        enqueued_at: r.get("enqueued_at")?,
        finished_at: r.get("finished_at")?,
        failed_at: r.get("failed_at")?,
        created_at: r.get("created_at")?,
        updated_at: r.get("updated_at")?,
    })
}

/// Atomically increments `total_jobs` on an unfinished batch BEFORE inserting
/// `nails_job_batch_executions` tracking rows (matching `SolidQueue::BatchExecution.create_all_from_jobs`).
pub(crate) fn attach_jobs(batch_id: i64, job_ids: &[i64]) -> Result<()> {
    if job_ids.is_empty() {
        return Ok(());
    }
    let now = nails::now();
    let count = job_ids.len() as i64;
    let updated = with_connection(|c| {
        c.execute(
            "UPDATE nails_job_batches SET total_jobs = total_jobs + ?, updated_at = ? WHERE id = ? AND finished_at IS NULL",
            &[count.to_value(), now.to_value(), batch_id.to_value()],
        )
    })?;
    if updated == 0 {
        return Err(Error::custom(BatchAlreadyFinished(format!("Can't add jobs into an already finished batch {batch_id}"))));
    }
    with_connection(|c| {
        for &job_id in job_ids {
            c.execute(
                "INSERT INTO nails_job_batch_executions (job_id, batch_id, created_at) VALUES (?, ?, ?) ON CONFLICT (job_id) DO NOTHING",
                &[job_id.to_value(), batch_id.to_value(), now.to_value()],
            )?;
        }
        Ok(())
    })
}

/// Re-inserts a tracking row when a failed job belonging to an unfinished batch
/// is manually retried, without double-counting `total_jobs`.
///
/// Updates `updated_at` on `nails_job_batches WHERE finished_at IS NULL` first so
/// the batch row lock serializes with concurrent Postgres `try_finish` calls,
/// matching the locking protocol in [`attach_jobs`].
pub(crate) fn reattach_retried_job(batch_id: i64, job_id: i64) -> Result<()> {
    let now = nails::now();
    let updated = with_connection(|c| {
        c.execute("UPDATE nails_job_batches SET updated_at = ? WHERE id = ? AND finished_at IS NULL", &[now.to_value(), batch_id.to_value()])
    })?;
    if updated == 0 {
        return Ok(());
    }
    with_connection(|c| {
        c.execute(
            "INSERT INTO nails_job_batch_executions (job_id, batch_id, created_at) VALUES (?, ?, ?) ON CONFLICT (job_id) DO NOTHING",
            &[job_id.to_value(), batch_id.to_value(), now.to_value()],
        )?;
        Ok(())
    })
}

/// Deletes a job's batch tracking row (meant to be called INSIDE the same
/// transaction as the terminal `nails_jobs` update or deletion so a concurrent
/// `retry_failed` can never race with tracking cleanup).
pub(crate) fn delete_execution(job_id: i64) -> Result<usize> {
    with_connection(|c| c.execute("DELETE FROM nails_job_batch_executions WHERE job_id = ?", &[job_id.to_value()]))
}

/// Calls [`try_finish`] after a terminal job transaction commits, logging errors.
pub(crate) fn try_finish_logged(batch_id: i64) {
    if let Err(e) = try_finish(batch_id) {
        nails::log(format!("[NailsQueue] Failed to finish batch {batch_id}: {e}"));
    }
}

pub(crate) fn start_by_id(batch_id: i64) -> Result<()> {
    let now = nails::now();
    with_connection(|c| {
        c.execute(
            "UPDATE nails_job_batches SET enqueued_at = ?, updated_at = ? WHERE id = ? AND enqueued_at IS NULL",
            &[now.to_value(), now.to_value(), batch_id.to_value()],
        )
    })?;
    let _ = try_finish(batch_id)?;
    Ok(())
}

/// Attempts to finalize `batch_id` once all its tracking rows are gone.
/// Mirrors `SolidQueue::Batch#finish` and `#finalize`, including the Postgres
/// `READ COMMITTED` second-statement re-check while holding the batch row lock.
pub(crate) fn try_finish(batch_id: i64) -> Result<bool> {
    let eligible: i64 = with_connection(|c| {
        c.query_row(
            "SELECT COUNT(*) FROM nails_job_batches
             WHERE id = ?
               AND finished_at IS NULL
               AND enqueued_at IS NOT NULL
               AND NOT EXISTS (SELECT 1 FROM nails_job_batch_executions WHERE batch_id = ?)",
            &[batch_id.to_value(), batch_id.to_value()],
        )
    })?;
    if eligible == 0 {
        return Ok(false);
    }

    let now = nails::now();
    let finalized = write_transaction(|| {
        let updated = with_connection(|c| {
            c.execute(
                "UPDATE nails_job_batches
                 SET finished_at = ?, updated_at = ?
                 WHERE id = ?
                   AND finished_at IS NULL
                   AND enqueued_at IS NOT NULL
                   AND NOT EXISTS (SELECT 1 FROM nails_job_batch_executions WHERE batch_id = ?)",
                &[now.to_value(), now.to_value(), batch_id.to_value(), batch_id.to_value()],
            )
        })?;
        if updated == 0 {
            return Ok(false);
        }

        // Fresh statement while holding the batch row lock to defeat Postgres
        // READ COMMITTED stale subquery snapshots when an adder committed during lock wait.
        let still_pending: i64 =
            with_connection(|c| c.query_row("SELECT COUNT(*) FROM nails_job_batch_executions WHERE batch_id = ?", &[batch_id.to_value()]))?;
        if still_pending > 0 {
            return Err(Error::Other("batch still has pending executions".into()));
        }

        let (total_jobs, on_finish, on_success, on_failure): (i64, Option<String>, Option<String>, Option<String>) = with_connection(|c| {
            let r = &c.query("SELECT total_jobs, on_finish, on_success, on_failure FROM nails_job_batches WHERE id = ?", &[batch_id.to_value()])?[0];
            Ok((r.get("total_jobs")?, r.get("on_finish")?, r.get("on_success")?, r.get("on_failure")?))
        })?;
        let failed_jobs: i64 =
            with_connection(|c| c.query_row("SELECT COUNT(*) FROM nails_jobs WHERE batch_id = ? AND failed_at IS NOT NULL", &[batch_id.to_value()]))?;
        let completed_jobs = (total_jobs - failed_jobs).max(0);
        let failed_at = if failed_jobs > 0 { Some(now) } else { None };

        with_connection(|c| {
            c.execute(
                "UPDATE nails_job_batches SET completed_jobs = ?, failed_jobs = ?, failed_at = ?, updated_at = ? WHERE id = ?",
                &[completed_jobs.to_value(), failed_jobs.to_value(), failed_at.to_value(), now.to_value(), batch_id.to_value()],
            )
        })?;

        // Enqueue callback jobs inside the same transaction so finalization and
        // callbacks commit atomically (never inside any batch context).
        with_batch_context(None, || -> Result<()> {
            if failed_jobs > 0 {
                if let Some(raw) = on_failure {
                    enqueue_callback_json(batch_id, &raw)?;
                }
            } else if let Some(raw) = on_success {
                enqueue_callback_json(batch_id, &raw)?;
            }
            if let Some(raw) = on_finish {
                enqueue_callback_json(batch_id, &raw)?;
            }
            Ok(())
        })?;

        Ok(true)
    });

    match finalized {
        Ok(done) => Ok(done),
        Err(Error::Other(ref msg)) if msg == "batch still has pending executions" => Ok(false),
        Err(e) => Err(e),
    }
}

fn enqueue_callback_json(batch_id: i64, raw: &str) -> Result<()> {
    let mut envelope: JobEnvelope = serde_json::from_str(raw).map_err(|e| Error::Job(JobError::Deserialization(format!("invalid batch callback job: {e}"))))?;
    envelope.job_id = uuid_v4();
    clear_envelope_batch_ids(&mut envelope);
    set_envelope_callback_batch_id(&mut envelope, batch_id);
    envelope.enqueued_at = Some(nails::now());
    enqueue_batch_callback_envelope(&envelope)
}
