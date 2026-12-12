//! Solid Queue [`DatabaseAdapter`] implementation (single & bulk enqueue with
//! concurrency semaphore acquisition and batch tracking).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::batch;
use crate::concurrency::{self, ConcurrencyParams, SlotResolution};
use crate::schema::{self, ensure_table};
use crate::worker::{ClaimFilter, work_off_filtered};
use nails::DateTime;
use nails::db::{ToValue, Value};
use nails::error::Result;
use nails::jobs::backend::{QueueWatermark, TestJobFilter, TestableQueueAdapter, test_stopping_reason};
use nails::jobs::{EnqueueResult, JobEnvelope, QueueAdapter};
use nails::record::{with_connection, write_transaction};

/// Nails' default Solid Queue-style database adapter backed by `nails_jobs`
/// (SQLite and Postgres).
#[derive(Debug, Default, Clone)]
pub struct DatabaseAdapter {
    stopping: Arc<AtomicBool>,
}

impl DatabaseAdapter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_stop_flag(stopping: Arc<AtomicBool>) -> Self {
        Self { stopping }
    }
}

impl QueueAdapter for DatabaseAdapter {
    fn name(&self) -> &'static str {
        "NailsQueue"
    }

    fn enqueue(&self, job: &JobEnvelope) -> Result<EnqueueResult> {
        let at = job.scheduled_at.unwrap_or_else(nails::now);
        insert_single_job(job, at)
    }

    fn enqueue_at(&self, job: &JobEnvelope, at: DateTime) -> Result<EnqueueResult> {
        insert_single_job(job, at)
    }

    fn enqueue_all(&self, jobs: &[JobEnvelope]) -> Result<Vec<Result<EnqueueResult>>> {
        if jobs.is_empty() {
            return Ok(vec![]);
        }
        ensure_table()?;
        let now = nails::now();

        let mut unlimited: Vec<(usize, &JobEnvelope)> = Vec::new();
        let mut concurrency_due: Vec<(usize, &JobEnvelope)> = Vec::new();
        for (idx, job) in jobs.iter().enumerate() {
            let at = job.scheduled_at.unwrap_or(now);
            if job.concurrency_key.is_some() && at <= now {
                concurrency_due.push((idx, job));
            } else {
                unlimited.push((idx, job));
            }
        }

        let needs_tx = jobs.len() > 500 || !concurrency_due.is_empty() || jobs.iter().any(|j| batch::envelope_batch_id(j).is_some());
        let run = || -> Result<Vec<Result<EnqueueResult>>> {
            let mut results: Vec<Option<Result<EnqueueResult>>> = (0..jobs.len()).map(|_| None).collect();

            // 1. Batch-insert unlimited / future-scheduled jobs in chunks of 500.
            let mut batch_groups: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
            for chunk in unlimited.chunks(500) {
                let slice: Vec<&JobEnvelope> = chunk.iter().map(|(_, j)| *j).collect();
                let ids = insert_rows_batch(&slice)?;
                for ((idx, job), id) in chunk.iter().zip(ids) {
                    if let Some(bid) = batch::envelope_batch_id(job) {
                        batch_groups.entry(bid).or_default().push(id);
                    }
                    results[*idx] = Some(Ok(EnqueueResult::Enqueued(Some(id.to_string()))));
                }
            }
            for (bid, ids) in batch_groups {
                batch::attach_jobs(bid, &ids)?;
            }

            // 2. Sort due concurrency-limited jobs by (concurrency_key, idx) so concurrent
            //    bulk callers acquire semaphore locks in the same order and never deadlock.
            concurrency_due.sort_by(|(idx_a, a), (idx_b, b)| a.concurrency_key.cmp(&b.concurrency_key).then_with(|| idx_a.cmp(idx_b)));
            for (idx, job) in concurrency_due {
                let at = job.scheduled_at.unwrap_or(now);
                let res = insert_single_job(job, at)?;
                results[idx] = Some(Ok(res));
            }

            Ok(results.into_iter().map(|r| r.expect("filled result slot")).collect())
        };

        if needs_tx { write_transaction(run) } else { run() }
    }

    fn enqueue_after_transaction_commit_default(&self) -> bool {
        false
    }

    fn supports_concurrency(&self) -> bool {
        true
    }

    fn is_stopping(&self, job: Option<&JobEnvelope>) -> Option<String> {
        if self.stopping.load(Ordering::Acquire) {
            return Some("stopping".into());
        }
        test_stopping_reason(job)
    }

    fn capture_extensions(&self, extensions: &mut BTreeMap<String, String>) {
        batch::capture_batch_extension(extensions);
    }

    fn as_testable(&self) -> Option<&dyn TestableQueueAdapter> {
        Some(self)
    }
}

impl TestableQueueAdapter for DatabaseAdapter {
    fn queue_watermark(&self) -> QueueWatermark {
        QueueWatermark::new(schema::max_job_id().max(0) as u64)
    }

    fn enqueued_envelopes_matching(&self, filter: &TestJobFilter) -> Result<Vec<JobEnvelope>> {
        schema::select_open_envelopes_matching(filter)
    }

    fn enqueued_envelopes_after(&self, watermark: QueueWatermark, class_name: Option<&str>) -> Result<Vec<JobEnvelope>> {
        schema::select_enqueued_envelopes_after(watermark.as_u64() as i64, class_name)
    }

    fn last_failed_error(&self) -> Option<String> {
        schema::last_failed_error()
    }

    fn work_off_for_test(
        &self,
        filter: &TestJobFilter,
        after: Option<QueueWatermark>,
        propagate_errors: bool,
        max_jobs: usize,
        on_performed: &mut dyn FnMut(JobEnvelope),
    ) -> Result<usize> {
        let claim_filter = ClaimFilter {
            queues: &filter.queues,
            only_classes: &filter.only_classes,
            except_classes: &filter.except_classes,
            due_before: filter.due_before,
            min_id: after.map(|w| w.as_u64() as i64),
            process_id: None,
        };
        work_off_filtered(&claim_filter, propagate_errors, max_jobs, on_performed)
    }
}

/// Inserts a batch callback job directly into `nails_jobs` inside the caller's
/// finalization transaction (mirroring `SolidQueue::Batch::Callbacks`).
pub(crate) fn enqueue_batch_callback_envelope(job: &JobEnvelope) -> Result<()> {
    let at = job.scheduled_at.unwrap_or_else(nails::now);
    let _ = insert_single_job(job, at)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Row insertion helpers
// ---------------------------------------------------------------------------

fn insert_single_job(job: &JobEnvelope, at: DateTime) -> Result<EnqueueResult> {
    ensure_table()?;
    let now = nails::now();
    let due_now = at <= now;

    if let Some(key) = &job.concurrency_key
        && due_now
    {
        let params = ConcurrencyParams::from_envelope(job);

        return write_transaction(|| {
            let (sem_id, blocked_until) = match concurrency::resolve_slot(key, params, now)? {
                SlotResolution::Acquired(id) => (Some(id), None),
                SlotResolution::Blocked(until) => (None, Some(until)),
                SlotResolution::Discard => return Ok(EnqueueResult::Discarded),
            };
            let id = insert_row(job, at, sem_id, blocked_until)?;
            if let Some(bid) = batch::envelope_batch_id(job) {
                batch::attach_jobs(bid, &[id])?;
            }
            Ok(EnqueueResult::Enqueued(Some(id.to_string())))
        });
    }

    if let Some(bid) = batch::envelope_batch_id(job) {
        return write_transaction(|| {
            let id = insert_row(job, at, None, None)?;
            batch::attach_jobs(bid, &[id])?;
            Ok(EnqueueResult::Enqueued(Some(id.to_string())))
        });
    }

    let id = insert_row(job, at, None, None)?;
    Ok(EnqueueResult::Enqueued(Some(id.to_string())))
}

fn insert_row(job: &JobEnvelope, at: DateTime, semaphore_id: Option<i64>, blocked_until: Option<DateTime>) -> Result<i64> {
    let ids = insert_rows_with_slots(&[(job, at, semaphore_id, blocked_until)])?;
    Ok(ids[0])
}

fn insert_rows_batch(jobs: &[&JobEnvelope]) -> Result<Vec<i64>> {
    let now = nails::now();
    let entries: Vec<(&JobEnvelope, DateTime, Option<i64>, Option<DateTime>)> = jobs.iter().map(|&j| (j, j.scheduled_at.unwrap_or(now), None, None)).collect();
    insert_rows_with_slots(&entries)
}

fn insert_rows_with_slots(rows: &[(&JobEnvelope, DateTime, Option<i64>, Option<DateTime>)]) -> Result<Vec<i64>> {
    let mut placeholders = Vec::with_capacity(rows.len());
    let mut binds: Vec<Value> = Vec::with_capacity(rows.len() * 21);
    for &(job, at, semaphore_id, blocked_until) in rows {
        let now = job.enqueued_at.unwrap_or_else(nails::now);
        let args = job.arguments.to_string();
        let exc = serde_json::to_string(&job.exception_executions).unwrap_or_else(|_| "{}".into());
        let cont = job.continuation.as_ref().and_then(|c| serde_json::to_string(c).ok());
        let meta = serde_json::to_string(&job.metadata).unwrap_or_else(|_| "{}".into());
        let c_limit = job.concurrency_limit.map(i64::from);
        let c_dur = job.concurrency_duration_secs.map(|v| v as i64);
        let c_conflict = job.concurrency_on_conflict.map(|v| v.as_str().to_string());
        placeholders.push("(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
        binds.push(job.job_id.to_value());
        binds.push(job.queue_name.to_value());
        binds.push(job.priority.to_value());
        binds.push(job.job_class.to_value());
        binds.push(args.to_value());
        binds.push(job.executions.to_value());
        binds.push(exc.to_value());
        binds.push(cont.to_value());
        binds.push(job.resumptions.to_value());
        binds.push(meta.to_value());
        binds.push(job.concurrency_key.to_value());
        binds.push(c_limit.to_value());
        binds.push(c_dur.to_value());
        binds.push(c_conflict.to_value());
        binds.push(semaphore_id.to_value());
        binds.push(blocked_until.to_value());
        binds.push(batch::envelope_batch_id(job).to_value());
        binds.push(batch::envelope_callback_batch_id(job).to_value());
        binds.push(job.locale.to_value());
        binds.push(at.to_value());
        binds.push(now.to_value());
    }
    let sql = format!(
        "INSERT INTO nails_jobs (
             job_id, queue, priority, class_name, arguments, attempts, exception_executions,
             continuation, resumptions, metadata,
             concurrency_key, concurrency_limit, concurrency_duration_secs, concurrency_on_conflict,
             semaphore_id, blocked_until, batch_id, callback_batch_id, locale, scheduled_at, created_at
         )
         VALUES {} RETURNING id",
        placeholders.join(", ")
    );
    with_connection(|c| {
        let rows = c.query(&sql, &binds)?;
        rows.iter().map(|r| r.get_index(0)).collect()
    })
}
