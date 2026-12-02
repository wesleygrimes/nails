//! Queue adapters (`DatabaseAdapter`, `InlineAdapter`) and the Solid Queue-style
//! database worker pool with claim fencing, heartbeats, concurrency semaphores,
//! batch tracking, queue pauses, and graceful shutdown.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use chrono::TimeDelta;

use crate::DateTime;
use crate::db::{Connection, Dialect, ToValue, Value};
use crate::error::{Error, Result};
use crate::jobs::batch;
use crate::jobs::concurrency::{self, ConcurrencyParams, OnConflict, SlotResolution};
use crate::jobs::continuation::ContinuationState;
use crate::jobs::envelope::{EnqueueResult, JobEnvelope, JobError, StoppingFn};
use crate::jobs::ops;
use crate::jobs::registry::{ExecutionOutcome, execute_envelope};
use crate::jobs::supervisor::{DEFAULT_PROCESS_ALIVE_THRESHOLD, ResolvedQueues, resolve_queues};
use crate::record::{with_connection, write_transaction};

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
    /// Built-in [`DatabaseAdapter`] and [`InlineAdapter`] return `false` (DB enqueue
    /// already commits/rolls back atomically with the active transaction, and inline
    /// execution should propagate errors immediately). External out-of-band adapters
    /// (Redis, SQS, etc.) inherit `true`.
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
        let at = job.scheduled_at.unwrap_or_else(crate::now);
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
        let now = crate::now();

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

        let needs_tx = jobs.len() > 500 || !concurrency_due.is_empty() || jobs.iter().any(|j| j.batch_id.is_some());
        let run = || -> Result<Vec<Result<EnqueueResult>>> {
            let mut results: Vec<Option<Result<EnqueueResult>>> = (0..jobs.len()).map(|_| None).collect();

            // 1. Batch-insert unlimited / future-scheduled jobs in chunks of 500.
            let mut batch_groups: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
            for chunk in unlimited.chunks(500) {
                let slice: Vec<&JobEnvelope> = chunk.iter().map(|(_, j)| *j).collect();
                let ids = insert_rows_batch(&slice)?;
                for ((idx, job), id) in chunk.iter().zip(ids) {
                    if let Some(bid) = job.batch_id {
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

    fn is_stopping(&self, job: Option<&JobEnvelope>) -> Option<String> {
        if self.stopping.load(Ordering::Acquire) {
            return Some("stopping".into());
        }
        check_test_stopping(job)
    }
}

pub(crate) fn enqueue_batch_callback_envelope(job: &JobEnvelope) -> Result<()> {
    let at = job.scheduled_at.unwrap_or_else(crate::now);
    let _ = insert_single_job(job, at)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Test-only stopping predicate (used by `interrupt_job_during_step` / `after_step`)
// ---------------------------------------------------------------------------

type TestStoppingPredicate = Arc<dyn Fn(&JobEnvelope) -> Option<String> + Send + Sync>;

thread_local! {
    static TEST_STOPPING: std::cell::RefCell<Option<TestStoppingPredicate>> = const { std::cell::RefCell::new(None) };
    static TABLE_READY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// True while running inside `testing::perform_enqueued_jobs()` so we skip
    /// spawning a separate heartbeat thread (whose connection cannot see `:memory:`
    /// SQLite or uncommitted Postgres test rows).
    static IN_TEST_PERFORM: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(crate) fn with_test_stopping<T>(predicate: TestStoppingPredicate, block: impl FnOnce() -> T) -> T {
    struct Restore(Option<TestStoppingPredicate>);
    impl Drop for Restore {
        fn drop(&mut self) {
            TEST_STOPPING.with(|slot| *slot.borrow_mut() = self.0.take());
        }
    }
    let prev = TEST_STOPPING.with(|slot| slot.borrow_mut().replace(predicate));
    let _restore = Restore(prev);
    block()
}

pub(crate) fn check_test_stopping(job: Option<&JobEnvelope>) -> Option<String> {
    let job = job?;
    TEST_STOPPING.with(|slot| slot.borrow().as_ref().and_then(|f| f(job)))
}

// ---------------------------------------------------------------------------
// Schema management (`nails_jobs` + Solid Queue coordination tables)
// ---------------------------------------------------------------------------

pub(crate) fn ensure_table() -> Result<()> {
    if TABLE_READY.get() {
        return Ok(());
    }
    with_connection(|c| {
        let dialect = c.dialect();
        let (id, timestamp, bool_true) = match dialect {
            Dialect::Sqlite => ("id INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL", "datetime(6)", "1"),
            Dialect::Postgres => ("id bigserial PRIMARY KEY", "timestamp(6)", "true"),
        };

        // Check catalog metadata first so steady-state threads never issue DDL or
        // take ACCESS EXCLUSIVE / SHARE locks on `nails_jobs` on Postgres.
        let mut existing = c.columns("nails_jobs")?;
        if existing.is_empty() {
            c.execute_batch(&format!(
                "CREATE TABLE IF NOT EXISTS nails_jobs (
                    {id},
                    job_id varchar NOT NULL DEFAULT '',
                    queue varchar NOT NULL,
                    priority integer NOT NULL DEFAULT 0,
                    class_name varchar NOT NULL,
                    arguments text NOT NULL,
                    attempts integer NOT NULL DEFAULT 0,
                    claim_generation integer NOT NULL DEFAULT 0,
                    reclaims integer NOT NULL DEFAULT 0,
                    exception_executions text NOT NULL DEFAULT '{{}}',
                    continuation text,
                    resumptions integer NOT NULL DEFAULT 0,
                    metadata text NOT NULL DEFAULT '{{}}',
                    concurrency_key varchar,
                    concurrency_limit integer,
                    concurrency_duration_secs integer,
                    concurrency_on_conflict varchar,
                    semaphore_id bigint,
                    blocked_until {timestamp},
                    batch_id bigint,
                    callback_batch_id bigint,
                    process_id bigint,
                    scheduled_at {timestamp} NOT NULL,
                    claimed_at {timestamp},
                    finished_at {timestamp},
                    failed_at {timestamp},
                    last_error text,
                    created_at {timestamp} NOT NULL
                );"
            ))?;
            existing = c.columns("nails_jobs")?;
        }

        // Upgrade pre-existing tables safely, issuing ALTER TABLE only for missing columns.
        let extra_columns: &[(&str, &str)] = &[
            ("job_id", "varchar NOT NULL DEFAULT ''"),
            ("priority", "integer NOT NULL DEFAULT 0"),
            ("claim_generation", "integer NOT NULL DEFAULT 0"),
            ("reclaims", "integer NOT NULL DEFAULT 0"),
            ("exception_executions", "text NOT NULL DEFAULT '{}'"),
            ("continuation", "text"),
            ("resumptions", "integer NOT NULL DEFAULT 0"),
            ("metadata", "text NOT NULL DEFAULT '{}'"),
            ("concurrency_key", "varchar"),
            ("concurrency_limit", "integer"),
            ("concurrency_duration_secs", "integer"),
            ("concurrency_on_conflict", "varchar"),
            ("semaphore_id", "bigint"),
            ("blocked_until", timestamp),
            ("batch_id", "bigint"),
            ("callback_batch_id", "bigint"),
            ("process_id", "bigint"),
        ];
        for (col, spec) in extra_columns {
            if existing.iter().any(|name| name == col) {
                continue;
            }
            match dialect {
                Dialect::Postgres => {
                    c.execute(&format!("ALTER TABLE nails_jobs ADD COLUMN IF NOT EXISTS {col} {spec}"), &[])?;
                }
                Dialect::Sqlite => {
                    if let Err(e) = c.execute(&format!("ALTER TABLE nails_jobs ADD COLUMN {col} {spec}"), &[]) {
                        let refreshed = c.columns("nails_jobs")?;
                        if !refreshed.iter().any(|name| name == col) {
                            return Err(e);
                        }
                    }
                }
            }
        }

        // Check existing indexes on `nails_jobs` before running index DDL.
        let indexes = table_indexes(c, "nails_jobs")?;
        for legacy in ["index_nails_jobs_for_polling", "index_nails_jobs_for_polling_v2", "index_nails_jobs_for_polling_all_v2"] {
            if indexes.iter().any(|n| n == legacy) {
                c.execute(&format!("DROP INDEX IF EXISTS {legacy}"), &[])?;
            }
        }
        let job_indexes: &[(&str, &str)] = &[
            (
                "index_nails_jobs_for_polling_v3",
                "CREATE INDEX IF NOT EXISTS index_nails_jobs_for_polling_v3
                     ON nails_jobs (queue, priority, scheduled_at, id)
                     WHERE finished_at IS NULL AND failed_at IS NULL AND blocked_until IS NULL",
            ),
            (
                "index_nails_jobs_for_polling_all_v3",
                "CREATE INDEX IF NOT EXISTS index_nails_jobs_for_polling_all_v3
                     ON nails_jobs (priority, scheduled_at, id)
                     WHERE finished_at IS NULL AND failed_at IS NULL AND blocked_until IS NULL",
            ),
            (
                "index_nails_jobs_for_blocked_release",
                "CREATE INDEX IF NOT EXISTS index_nails_jobs_for_blocked_release
                     ON nails_jobs (concurrency_key, priority, id)
                     WHERE blocked_until IS NOT NULL AND finished_at IS NULL AND failed_at IS NULL",
            ),
            (
                "index_nails_jobs_for_blocked_expiry",
                "CREATE INDEX IF NOT EXISTS index_nails_jobs_for_blocked_expiry
                     ON nails_jobs (blocked_until, concurrency_key)
                     WHERE blocked_until IS NOT NULL AND finished_at IS NULL AND failed_at IS NULL",
            ),
            ("index_nails_jobs_on_batch_id", "CREATE INDEX IF NOT EXISTS index_nails_jobs_on_batch_id ON nails_jobs (batch_id) WHERE batch_id IS NOT NULL"),
        ];
        for (name, sql) in job_indexes {
            if !indexes.iter().any(|n| n == name) {
                c.execute(sql, &[])?;
            }
        }

        // Support tables (catalog-checked before any DDL).
        if !c.table_exists("nails_job_semaphores")? {
            c.execute_batch(&format!(
                "CREATE TABLE IF NOT EXISTS nails_job_semaphores (
                    {id},
                    key varchar NOT NULL UNIQUE,
                    value integer NOT NULL DEFAULT 1,
                    expires_at {timestamp} NOT NULL,
                    created_at {timestamp} NOT NULL,
                    updated_at {timestamp} NOT NULL
                );
                CREATE INDEX IF NOT EXISTS index_nails_job_semaphores_on_expires_at ON nails_job_semaphores (expires_at);"
            ))?;
        }

        if !c.table_exists("nails_job_batches")? {
            c.execute_batch(&format!(
                "CREATE TABLE IF NOT EXISTS nails_job_batches (
                    {id},
                    active_job_batch_id varchar NOT NULL UNIQUE,
                    description varchar,
                    on_finish text,
                    on_success text,
                    on_failure text,
                    metadata text NOT NULL DEFAULT '{{}}',
                    total_jobs integer NOT NULL DEFAULT 0,
                    completed_jobs integer NOT NULL DEFAULT 0,
                    failed_jobs integer NOT NULL DEFAULT 0,
                    enqueued_at {timestamp},
                    finished_at {timestamp},
                    failed_at {timestamp},
                    created_at {timestamp} NOT NULL,
                    updated_at {timestamp} NOT NULL
                );
                CREATE INDEX IF NOT EXISTS index_nails_job_batches_on_finished_at ON nails_job_batches (finished_at);"
            ))?;
        }

        if !c.table_exists("nails_job_batch_executions")? {
            c.execute_batch(&format!(
                "CREATE TABLE IF NOT EXISTS nails_job_batch_executions (
                    {id},
                    job_id bigint NOT NULL UNIQUE REFERENCES nails_jobs(id) ON DELETE CASCADE,
                    batch_id bigint NOT NULL REFERENCES nails_job_batches(id) ON DELETE CASCADE,
                    created_at {timestamp} NOT NULL
                );
                CREATE INDEX IF NOT EXISTS index_nails_job_batch_executions_on_batch_id ON nails_job_batch_executions (batch_id);"
            ))?;
        }

        if !c.table_exists("nails_job_recurring_tasks")? {
            c.execute_batch(&format!(
                "CREATE TABLE IF NOT EXISTS nails_job_recurring_tasks (
                    {id},
                    key varchar NOT NULL UNIQUE,
                    schedule varchar NOT NULL,
                    command varchar,
                    class_name varchar,
                    arguments text NOT NULL DEFAULT '{{}}',
                    queue_name varchar,
                    priority integer,
                    is_static boolean NOT NULL DEFAULT {bool_true},
                    description text,
                    created_at {timestamp} NOT NULL,
                    updated_at {timestamp} NOT NULL
                );
                CREATE INDEX IF NOT EXISTS index_nails_job_recurring_tasks_on_static ON nails_job_recurring_tasks (is_static);"
            ))?;
        }

        if !c.table_exists("nails_job_recurring_executions")? {
            c.execute_batch(&format!(
                "CREATE TABLE IF NOT EXISTS nails_job_recurring_executions (
                    {id},
                    job_id bigint NOT NULL UNIQUE REFERENCES nails_jobs(id) ON DELETE CASCADE,
                    task_key varchar NOT NULL,
                    run_at {timestamp} NOT NULL,
                    created_at {timestamp} NOT NULL,
                    UNIQUE (task_key, run_at)
                );"
            ))?;
        }

        if !c.table_exists("nails_job_pauses")? {
            c.execute_batch(&format!(
                "CREATE TABLE IF NOT EXISTS nails_job_pauses (
                    {id},
                    queue_name varchar NOT NULL UNIQUE,
                    created_at {timestamp} NOT NULL
                );"
            ))?;
        }

        if !c.table_exists("nails_job_processes")? {
            c.execute_batch(&format!(
                "CREATE TABLE IF NOT EXISTS nails_job_processes (
                    {id},
                    kind varchar NOT NULL,
                    name varchar NOT NULL,
                    supervisor_id bigint,
                    pid integer NOT NULL,
                    hostname varchar,
                    metadata text NOT NULL DEFAULT '{{}}',
                    last_heartbeat_at {timestamp} NOT NULL,
                    created_at {timestamp} NOT NULL,
                    UNIQUE (name, supervisor_id)
                );
                CREATE INDEX IF NOT EXISTS index_nails_job_processes_on_heartbeat ON nails_job_processes (last_heartbeat_at);"
            ))?;
        }

        Ok(())
    })?;
    // Only cache readiness outside explicit transactions (Postgres DDL rolls back!).
    if !crate::record::has_open_transaction() {
        TABLE_READY.set(true);
    }
    Ok(())
}

fn table_indexes(c: &Connection, table: &str) -> Result<Vec<String>> {
    let sql = match c.dialect() {
        Dialect::Postgres => "SELECT indexname FROM pg_indexes WHERE schemaname = current_schema() AND tablename = ?",
        Dialect::Sqlite => "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = ?",
    };
    c.query(sql, &[table.to_value()])?.iter().map(|r| r.get_index(0)).collect()
}

fn insert_single_job(job: &JobEnvelope, at: DateTime) -> Result<EnqueueResult> {
    ensure_table()?;
    let now = crate::now();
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
            if let Some(bid) = job.batch_id {
                batch::attach_jobs(bid, &[id])?;
            }
            Ok(EnqueueResult::Enqueued(Some(id.to_string())))
        });
    }

    if let Some(bid) = job.batch_id {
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
    let now = job.enqueued_at.unwrap_or_else(crate::now);
    let args = job.arguments.to_string();
    let exc = serde_json::to_string(&job.exception_executions).unwrap_or_else(|_| "{}".into());
    let cont = job.continuation.as_ref().and_then(|c| serde_json::to_string(c).ok());
    let meta = serde_json::to_string(&job.metadata).unwrap_or_else(|_| "{}".into());
    let c_limit = job.concurrency_limit.map(|v| v as i64);
    let c_dur = job.concurrency_duration_secs.map(|v| v as i64);
    let c_conflict = job.concurrency_on_conflict.map(|v| v.as_str().to_string());
    with_connection(|c| {
        c.query_row(
            "INSERT INTO nails_jobs (
                 job_id, queue, priority, class_name, arguments, attempts, exception_executions,
                 continuation, resumptions, metadata,
                 concurrency_key, concurrency_limit, concurrency_duration_secs, concurrency_on_conflict,
                 semaphore_id, blocked_until, batch_id, callback_batch_id,
                 scheduled_at, created_at
             )
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             RETURNING id",
            &[
                job.job_id.to_value(),
                job.queue_name.to_value(),
                job.priority.to_value(),
                job.job_class.to_value(),
                args.to_value(),
                job.executions.to_value(),
                exc.to_value(),
                cont.to_value(),
                job.resumptions.to_value(),
                meta.to_value(),
                job.concurrency_key.to_value(),
                c_limit.to_value(),
                c_dur.to_value(),
                c_conflict.to_value(),
                semaphore_id.to_value(),
                blocked_until.to_value(),
                job.batch_id.to_value(),
                job.callback_batch_id.to_value(),
                at.to_value(),
                now.to_value(),
            ],
        )
    })
}

fn insert_rows_batch(jobs: &[&JobEnvelope]) -> Result<Vec<i64>> {
    let mut placeholders = Vec::with_capacity(jobs.len());
    let mut binds: Vec<Value> = Vec::with_capacity(jobs.len() * 18);
    for job in jobs {
        let now = job.enqueued_at.unwrap_or_else(crate::now);
        let at = job.scheduled_at.unwrap_or(now);
        let args = job.arguments.to_string();
        let exc = serde_json::to_string(&job.exception_executions).unwrap_or_else(|_| "{}".into());
        let cont = job.continuation.as_ref().and_then(|c| serde_json::to_string(c).ok());
        let meta = serde_json::to_string(&job.metadata).unwrap_or_else(|_| "{}".into());
        let c_limit = job.concurrency_limit.map(|v| v as i64);
        let c_dur = job.concurrency_duration_secs.map(|v| v as i64);
        let c_conflict = job.concurrency_on_conflict.map(|v| v.as_str().to_string());
        placeholders.push("(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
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
        binds.push(job.batch_id.to_value());
        binds.push(job.callback_batch_id.to_value());
        binds.push(at.to_value());
        binds.push(now.to_value());
    }
    let sql = format!(
        "INSERT INTO nails_jobs (
             job_id, queue, priority, class_name, arguments, attempts, exception_executions,
             continuation, resumptions, metadata,
             concurrency_key, concurrency_limit, concurrency_duration_secs, concurrency_on_conflict,
             batch_id, callback_batch_id, scheduled_at, created_at
         )
         VALUES {} RETURNING id",
        placeholders.join(", ")
    );
    with_connection(|c| {
        let rows = c.query(&sql, &binds)?;
        rows.iter().map(|r| r.get_index(0)).collect()
    })
}

// ---------------------------------------------------------------------------
// Claiming, fencing, heartbeats, and execution
// ---------------------------------------------------------------------------

struct Claimed {
    id: i64,
    claim_generation: i64,
    semaphore_id: Option<i64>,
    envelope: JobEnvelope,
}

fn claim_timeout() -> TimeDelta {
    let secs = std::env::var("NAILS_JOB_CLAIM_TIMEOUT").ok().and_then(|s| s.parse::<u32>().ok()).filter(|&s| s > 0).unwrap_or(600);
    TimeDelta::seconds(secs.into())
}

fn heartbeat(id: i64, claim_generation: i64, claim_lost: Arc<AtomicBool>, stop: &Receiver<()>) {
    let interval = (claim_timeout() / 3).to_std().unwrap_or(Duration::from_secs(1));
    while stop.recv_timeout(interval) == Err(RecvTimeoutError::Timeout) {
        match with_connection(|c| {
            c.execute(
                "UPDATE nails_jobs SET claimed_at = ? WHERE id = ? AND claim_generation = ?",
                &[crate::now().to_value(), id.to_value(), claim_generation.to_value()],
            )
        }) {
            Ok(1) => {}
            Ok(_) => {
                claim_lost.store(true, Ordering::Release);
                crate::log(format!("[NailsQueue] Lost claim on job {id} (generation {claim_generation}); stopping heartbeat"));
                return;
            }
            Err(e) => {
                crate::log(format!("[NailsQueue] Could not renew the claim on job {id}: {e}"));
            }
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct ClaimFilter<'a> {
    pub queues: &'a [String],
    pub only_classes: &'a [String],
    pub except_classes: &'a [String],
    pub due_before: Option<DateTime>,
    pub min_id: Option<i64>,
    pub process_id: Option<i64>,
}

pub(crate) fn row_to_envelope(r: &crate::db::Row) -> Result<JobEnvelope> {
    let id: i64 = r.get("id")?;
    let raw_job_id: String = r.get("job_id")?;
    let job_id = if raw_job_id.is_empty() { id.to_string() } else { raw_job_id };
    let raw_args: String = r.get("arguments")?;
    let arguments = serde_json::from_str(&raw_args).unwrap_or(serde_json::Value::String(raw_args));
    let raw_exc: String = r.get("exception_executions")?;
    let exception_executions: BTreeMap<String, u32> = serde_json::from_str(&raw_exc).unwrap_or_default();
    let raw_cont: Option<String> = r.get("continuation")?;
    let continuation: Option<ContinuationState> = raw_cont.as_deref().and_then(|s| serde_json::from_str(s).ok());
    let raw_meta: String = r.get("metadata")?;
    let metadata: BTreeMap<String, String> = serde_json::from_str(&raw_meta).unwrap_or_default();
    let scheduled_at: DateTime = r.get("scheduled_at")?;
    let created_at: DateTime = r.get("created_at")?;
    let concurrency_key: Option<String> = r.get("concurrency_key").unwrap_or(None);
    let concurrency_limit: Option<i64> = r.get("concurrency_limit").unwrap_or(None);
    let concurrency_duration_secs: Option<i64> = r.get("concurrency_duration_secs").unwrap_or(None);
    let concurrency_on_conflict: Option<String> = r.get("concurrency_on_conflict").unwrap_or(None);
    let batch_id: Option<i64> = r.get("batch_id").unwrap_or(None);
    let callback_batch_id: Option<i64> = r.get("callback_batch_id").unwrap_or(None);

    Ok(JobEnvelope {
        job_id,
        provider_job_id: Some(id.to_string()),
        job_class: r.get("class_name")?,
        queue_name: r.get("queue")?,
        priority: r.get("priority")?,
        arguments,
        executions: r.get("attempts")?,
        reclaims: r.get("reclaims")?,
        exception_executions,
        enqueued_at: Some(created_at),
        scheduled_at: Some(scheduled_at),
        continuation,
        resumptions: r.get("resumptions")?,
        metadata,
        concurrency_key,
        concurrency_limit: concurrency_limit.map(|v| v.max(1) as u32),
        concurrency_duration_secs: concurrency_duration_secs.map(|v| v.max(1) as u64),
        concurrency_on_conflict: concurrency_on_conflict.as_deref().map(|s| OnConflict::parse(Some(s))),
        batch_id,
        callback_batch_id,
    })
}

/// Atomically claims the next due, unblocked job in a non-paused queue matching `filter`.
/// For due future-scheduled or retried jobs with a concurrency limit that do not yet
/// hold a semaphore slot, acquires the semaphore or blocks/discards the row cleanly.
fn claim_next_filtered(filter: &ClaimFilter<'_>) -> Result<Option<Claimed>> {
    loop {
        let now = crate::now();
        let stale = now - claim_timeout();
        let cutoff = filter.due_before.unwrap_or(now);

        let maybe_claimed = match resolve_queues(filter.queues)? {
            ResolvedQueues::None => None,
            ResolvedQueues::AllUnfiltered => claim_next_from_queue(filter, None, now, stale, cutoff)?,
            ResolvedQueues::Exact(queues) => {
                let mut found = None;
                for queue in &queues {
                    if let Some(c) = claim_next_from_queue(filter, Some(queue.as_str()), now, stale, cutoff)? {
                        found = Some(c);
                        break;
                    }
                }
                found
            }
        };

        let Some(mut claimed) = maybe_claimed else {
            return Ok(None);
        };

        // If a future-scheduled or retried concurrency-limited job just became due,
        // resolve its semaphore slot AND persist the transition (acquire / block /
        // discard) in a single write transaction so a releasing holder cannot race
        // between a failed acquire and setting `blocked_until`.
        if let Some(key) = claimed.envelope.concurrency_key.clone()
            && claimed.semaphore_id.is_none()
        {
            let params = ConcurrencyParams::from_envelope(&claimed.envelope);
            enum ClaimSlotOutcome {
                Ready(i64),
                Skip(Option<i64>),
            }

            let step = write_transaction(|| -> Result<ClaimSlotOutcome> {
                match concurrency::resolve_slot(&key, params, now)? {
                    SlotResolution::Acquired(sem_id) => {
                        let updated = with_connection(|c| {
                            c.execute(
                                "UPDATE nails_jobs SET semaphore_id = ? WHERE id = ? AND claim_generation = ?",
                                &[sem_id.to_value(), claimed.id.to_value(), claimed.claim_generation.to_value()],
                            )
                        })?;
                        if updated == 0 {
                            let _ = concurrency::release_semaphore(sem_id, params.limit, params.duration);
                            return Ok(ClaimSlotOutcome::Skip(None));
                        }
                        Ok(ClaimSlotOutcome::Ready(sem_id))
                    }
                    SlotResolution::Discard => {
                        let updated = with_connection(|c| {
                            c.execute(
                                "UPDATE nails_jobs
                                 SET finished_at = ?, claimed_at = NULL, process_id = NULL, last_error = 'discarded due to concurrency conflict'
                                 WHERE id = ? AND claim_generation = ?",
                                &[now.to_value(), claimed.id.to_value(), claimed.claim_generation.to_value()],
                            )
                        })?;
                        if updated > 0
                            && let Some(bid) = claimed.envelope.batch_id
                        {
                            batch::delete_execution(claimed.id)?;
                            return Ok(ClaimSlotOutcome::Skip(Some(bid)));
                        }
                        Ok(ClaimSlotOutcome::Skip(None))
                    }
                    SlotResolution::Blocked(until) => {
                        with_connection(|c| {
                            c.execute(
                                "UPDATE nails_jobs
                                 SET claimed_at = NULL, process_id = NULL, blocked_until = ?
                                 WHERE id = ? AND claim_generation = ?",
                                &[until.to_value(), claimed.id.to_value(), claimed.claim_generation.to_value()],
                            )
                        })?;
                        Ok(ClaimSlotOutcome::Skip(None))
                    }
                }
            })?;

            match step {
                ClaimSlotOutcome::Ready(sem_id) => {
                    claimed.semaphore_id = Some(sem_id);
                    return Ok(Some(claimed));
                }
                ClaimSlotOutcome::Skip(maybe_bid) => {
                    if let Some(bid) = maybe_bid {
                        batch::try_finish_logged(bid);
                    }
                    continue;
                }
            }
        }

        return Ok(Some(claimed));
    }
}

fn claim_next(queues: &[String], due_before: Option<DateTime>, process_id: Option<i64>) -> Result<Option<Claimed>> {
    ensure_table()?;
    claim_next_filtered(&ClaimFilter { queues, due_before, process_id, ..Default::default() })
}

fn claim_next_from_queue(filter: &ClaimFilter<'_>, queue: Option<&str>, now: DateTime, stale: DateTime, cutoff: DateTime) -> Result<Option<Claimed>> {
    with_connection(|c| {
        let lock = if c.dialect() == Dialect::Postgres { " FOR UPDATE SKIP LOCKED" } else { "" };
        let mut where_extra = String::new();
        let mut binds: Vec<Value> = vec![now.to_value(), filter.process_id.to_value(), stale.to_value(), cutoff.to_value()];
        if let Some(id) = filter.min_id {
            where_extra.push_str(" AND id > ?");
            binds.push(id.to_value());
        }
        if let Some(q) = queue {
            where_extra.push_str(" AND queue = ?");
            binds.push(q.to_value());
        }
        if !filter.only_classes.is_empty() {
            let marks = vec!["?"; filter.only_classes.len()].join(", ");
            where_extra.push_str(&format!(" AND class_name IN ({marks})"));
            for name in filter.only_classes {
                binds.push(name.to_value());
            }
        }
        if !filter.except_classes.is_empty() {
            let marks = vec!["?"; filter.except_classes.len()].join(", ");
            where_extra.push_str(&format!(" AND class_name NOT IN ({marks})"));
            for name in filter.except_classes {
                binds.push(name.to_value());
            }
        }
        let rows = c.query(
            &format!(
                "UPDATE nails_jobs
                 SET reclaims = reclaims + CASE WHEN claimed_at IS NOT NULL THEN 1 ELSE 0 END,
                     claimed_at = ?,
                     process_id = ?,
                     claim_generation = claim_generation + 1
                 WHERE id = (
                     SELECT id FROM nails_jobs
                     WHERE finished_at IS NULL
                       AND failed_at IS NULL
                       AND blocked_until IS NULL
                       AND (claimed_at IS NULL OR claimed_at <= ?)
                       AND scheduled_at <= ?{where_extra}
                     ORDER BY priority ASC, scheduled_at ASC, id ASC
                     LIMIT 1{lock}
                 )
                 RETURNING id, job_id, queue, priority, class_name, arguments, attempts, claim_generation, reclaims,
                           exception_executions, continuation, resumptions, metadata,
                           concurrency_key, concurrency_limit, concurrency_duration_secs, concurrency_on_conflict,
                           semaphore_id, batch_id, callback_batch_id, scheduled_at, created_at"
            ),
            &binds,
        )?;
        let Some(r) = rows.first() else {
            return Ok(None);
        };
        let id: i64 = r.get("id")?;
        let claim_generation: i64 = r.get("claim_generation")?;
        let semaphore_id: Option<i64> = r.get("semaphore_id").unwrap_or(None);
        let envelope = row_to_envelope(r)?;
        Ok(Some(Claimed { id, claim_generation, semaphore_id, envelope }))
    })
}

/// Runs one claimed row, persists its fenced transition (`AND claim_generation = ?`),
/// releases any concurrency semaphore + unblocks waiting jobs, and advances any owning batch.
/// Returns `Ok(Some(error_message))` when the job reached a terminal `Failed` state.
fn run_claimed(claimed: Claimed, worker_stopping: Option<Arc<AtomicBool>>) -> Result<Option<String>> {
    let id = claimed.id;
    let generation = claimed.claim_generation;
    let semaphore_id = claimed.semaphore_id;
    let concurrency_key = claimed.envelope.concurrency_key.clone();
    let concurrency_params = ConcurrencyParams::from_envelope(&claimed.envelope);
    let batch_id = claimed.envelope.batch_id;

    let claim_lost = Arc::new(AtomicBool::new(false));
    let claim_lost_for_stop = claim_lost.clone();
    let stopping: StoppingFn = Arc::new(move |env: Option<&JobEnvelope>| {
        if claim_lost_for_stop.load(Ordering::Acquire) {
            return Some("claim_lost".into());
        }
        if worker_stopping.as_ref().is_some_and(|f| f.load(Ordering::Acquire)) {
            return Some("stopping".into());
        }
        check_test_stopping(env)
    });

    let use_heartbeat = !IN_TEST_PERFORM.get() && !crate::testing::in_test_transaction();
    let outcome = if use_heartbeat {
        std::thread::scope(|s| {
            let (running, stop) = mpsc::channel();
            let lost = claim_lost.clone();
            s.spawn(move || heartbeat(id, generation, lost, &stop));
            let outcome = execute_envelope(claimed.envelope, "NailsQueue", Some(stopping));
            drop(running);
            outcome
        })
    } else {
        execute_envelope(claimed.envelope, "NailsQueue", Some(stopping))
    };

    let now = crate::now();
    // Commit the fenced job transition, semaphore slot release, and batch execution
    // removal atomically in one transaction so crashes or manual retries cannot leak
    // capacity or delete a newly-retried job's batch tracking row.
    let (updated, is_terminal, released_semaphore, failed_err) = write_transaction(|| -> Result<(usize, bool, bool, Option<String>)> {
        let (updated, is_terminal, failed_err) = match &outcome {
            ExecutionOutcome::Finished { scrub_arguments, metadata } => {
                let meta = serde_json::to_string(metadata).unwrap_or_else(|_| "{}".into());
                let sql = if *scrub_arguments {
                    "UPDATE nails_jobs SET finished_at = ?, attempts = attempts + 1, metadata = ?, semaphore_id = NULL, process_id = NULL, arguments = '{}' WHERE id = ? AND claim_generation = ?"
                } else {
                    "UPDATE nails_jobs SET finished_at = ?, attempts = attempts + 1, metadata = ?, semaphore_id = NULL, process_id = NULL WHERE id = ? AND claim_generation = ?"
                };
                let updated = with_connection(|c| c.execute(sql, &[now.to_value(), meta.to_value(), id.to_value(), generation.to_value()]))?;
                if updated == 0 {
                    crate::log(format!("[NailsQueue] Skipped finishing job {id}: claim generation {generation} was superseded"));
                }
                (updated, true, None)
            }
            ExecutionOutcome::Discarded { error, metadata } => {
                let meta = serde_json::to_string(metadata).unwrap_or_else(|_| "{}".into());
                let updated = with_connection(|c| {
                    c.execute(
                        "UPDATE nails_jobs SET finished_at = ?, attempts = attempts + 1, metadata = ?, semaphore_id = NULL, process_id = NULL, last_error = ? WHERE id = ? AND claim_generation = ?",
                        &[now.to_value(), meta.to_value(), error.to_value(), id.to_value(), generation.to_value()],
                    )
                })?;
                if updated == 0 {
                    crate::log(format!("[NailsQueue] Skipped discarding job {id}: claim generation {generation} was superseded"));
                }
                (updated, true, None)
            }
            ExecutionOutcome::Rescheduled { envelope, scheduled_at, last_error, .. } => {
                let args = envelope.arguments.to_string();
                let exc = serde_json::to_string(&envelope.exception_executions).unwrap_or_else(|_| "{}".into());
                let cont = envelope.continuation.as_ref().and_then(|c| serde_json::to_string(c).ok());
                let meta = serde_json::to_string(&envelope.metadata).unwrap_or_else(|_| "{}".into());
                let updated = with_connection(|c| {
                    c.execute(
                        "UPDATE nails_jobs
                         SET claimed_at = NULL,
                             process_id = NULL,
                             semaphore_id = NULL,
                             queue = ?,
                             priority = ?,
                             arguments = ?,
                             attempts = ?,
                             exception_executions = ?,
                             continuation = ?,
                             resumptions = ?,
                             metadata = ?,
                             scheduled_at = ?,
                             last_error = ?
                         WHERE id = ? AND claim_generation = ?",
                        &[
                            envelope.queue_name.to_value(),
                            envelope.priority.to_value(),
                            args.to_value(),
                            envelope.executions.to_value(),
                            exc.to_value(),
                            cont.to_value(),
                            envelope.resumptions.to_value(),
                            meta.to_value(),
                            scheduled_at.to_value(),
                            last_error.to_value(),
                            id.to_value(),
                            generation.to_value(),
                        ],
                    )
                })?;
                if updated == 0 {
                    crate::log(format!("[NailsQueue] Skipped rescheduling job {id}: claim generation {generation} was superseded"));
                }
                (updated, false, None)
            }
            ExecutionOutcome::Failed { error, metadata } => {
                let meta = serde_json::to_string(metadata).unwrap_or_else(|_| "{}".into());
                let updated = with_connection(|c| {
                    c.execute(
                        "UPDATE nails_jobs SET failed_at = ?, attempts = attempts + 1, metadata = ?, semaphore_id = NULL, process_id = NULL, last_error = ? WHERE id = ? AND claim_generation = ?",
                        &[now.to_value(), meta.to_value(), error.to_value(), id.to_value(), generation.to_value()],
                    )
                })?;
                if updated == 0 {
                    crate::log(format!("[NailsQueue] Skipped failing job {id}: claim generation {generation} was superseded"));
                    (0, true, None)
                } else {
                    (updated, true, Some(error.clone()))
                }
            }
        };

        let mut released = false;
        if updated > 0 {
            if let Some(sem_id) = semaphore_id {
                released = concurrency::release_semaphore(sem_id, concurrency_params.limit, concurrency_params.duration)?;
            }
            if is_terminal && batch_id.is_some() {
                batch::delete_execution(id)?;
            }
        }
        Ok((updated, is_terminal, released, failed_err))
    })?;

    if updated > 0 {
        if released_semaphore
            && let Some(key) = concurrency_key.as_deref()
            && let Err(e) = concurrency::unblock_one(key)
        {
            crate::log(format!("[NailsQueue] Failed to unblock next job for concurrency key '{key}': {e}"));
        }
        if is_terminal && let Some(bid) = batch_id {
            batch::try_finish_logged(bid);
        }
    }

    Ok(failed_err)
}

/// Runs every job that is due right now and returns how many ran (does not
/// propagate terminal job errors—matches `nails jobs:work_off`).
pub fn work_off() -> Result<usize> {
    work_off_queues(&[])
}

/// Runs every due job in `queues` (or all queues when empty).
pub fn work_off_queues(queues: &[String]) -> Result<usize> {
    let mut count = 0;
    while let Some(job) = claim_next(queues, None, None)? {
        let _ = run_claimed(job, None)?;
        count += 1;
    }
    Ok(count)
}

/// Internal test runner used by `nails::testing::perform_enqueued_jobs*` and
/// `assert_performed_*`. Skips spawning a heartbeat thread (safe under `:memory:`
/// SQLite & Postgres `TestTransaction`), invokes `on_performed` for every claimed
/// job before any argument scrubbing, and optionally propagates terminal failures.
pub(crate) fn work_off_filtered(
    filter: &ClaimFilter<'_>,
    propagate_errors: bool,
    max_jobs: usize,
    mut on_performed: impl FnMut(i64, JobEnvelope),
) -> Result<usize> {
    if !with_connection(|c| c.table_exists("nails_jobs"))? {
        return Ok(0);
    }
    ensure_table()?;
    struct ResetTestFlag(bool);
    impl Drop for ResetTestFlag {
        fn drop(&mut self) {
            IN_TEST_PERFORM.set(self.0);
        }
    }
    let _reset = ResetTestFlag(IN_TEST_PERFORM.replace(true));
    let mut count = 0;
    while count < max_jobs {
        let Some(job) = claim_next_filtered(filter)? else {
            break;
        };
        let row_id = job.id;
        let recorded = job.envelope.clone();
        let failed = run_claimed(job, None)?;
        count += 1;
        on_performed(row_id, recorded);
        if propagate_errors && let Some(err) = failed {
            return Err(Error::Other(err));
        }
    }
    Ok(count)
}

/// Deletes finished jobs older than `NAILS_CLEAR_FINISHED_JOBS_AFTER` seconds
/// (default one day), 500 at a time so no delete holds a long lock.
pub fn clear_finished() -> Result<usize> {
    let secs = std::env::var("NAILS_CLEAR_FINISHED_JOBS_AFTER").ok().and_then(|s| s.parse::<u64>().ok()).unwrap_or(86_400);
    ops::clear_finished_before(Duration::from_secs(secs), 500)
}

/// Cooperative shutdown signal backed by a `Condvar` + `AtomicBool`.
/// Threads sleeping in [`ShutdownSignal::wait_timeout`] wake immediately when
/// [`ShutdownSignal::trigger`] is called, with zero idle polling wakeups.
#[derive(Clone, Default)]
pub(crate) struct ShutdownSignal {
    flag: Arc<AtomicBool>,
    gate: Arc<(Mutex<bool>, Condvar)>,
}

impl ShutdownSignal {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn is_stopping(&self) -> bool {
        self.flag.load(Ordering::Acquire)
    }

    pub(crate) fn stop_flag(&self) -> Arc<AtomicBool> {
        self.flag.clone()
    }

    pub(crate) fn trigger(&self) {
        self.flag.store(true, Ordering::Release);
        let (lock, cvar) = &*self.gate;
        let mut stopped = lock.lock().unwrap_or_else(|e| e.into_inner());
        *stopped = true;
        cvar.notify_all();
    }

    /// Waits up to `duration` for shutdown to be signaled. Returns `true`
    /// immediately if already stopping or signaled during the wait.
    pub(crate) fn wait_timeout(&self, duration: Duration) -> bool {
        if self.is_stopping() {
            return true;
        }
        if duration.is_zero() {
            return false;
        }
        let (lock, cvar) = &*self.gate;
        let mut stopped = lock.lock().unwrap_or_else(|e| e.into_inner());
        let deadline = Instant::now() + duration;
        while !*stopped {
            if self.is_stopping() {
                return true;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let (guard, _) = cvar.wait_timeout(stopped, remaining).unwrap_or_else(|e| e.into_inner());
            stopped = guard;
        }
        true
    }
}

/// Configuration for [`spawn_worker_with`] and `nails jobs`.
#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub queues: Vec<String>,
    pub threads: usize,
    pub poll_interval: Duration,
    pub shutdown_timeout: Duration,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self { queues: Vec::new(), threads: 1, poll_interval: Duration::from_secs(1), shutdown_timeout: Duration::from_secs(30) }
    }
}

/// Handle to a running background worker pool. Call [`WorkerHandle::shutdown`]
/// to stop claiming new jobs and wait for active jobs to finish or checkpoint.
pub struct WorkerHandle {
    stopping: ShutdownSignal,
    threads: Vec<Option<JoinHandle<()>>>,
    done_rx: Receiver<usize>,
    shutdown_timeout: Duration,
}

impl WorkerHandle {
    pub fn stop_flag(&self) -> Arc<AtomicBool> {
        self.stopping.stop_flag()
    }

    pub fn shutdown(self) {
        let timeout = self.shutdown_timeout;
        self.shutdown_with_timeout(timeout);
    }

    pub(crate) fn shutdown_with_timeout(mut self, timeout: Duration) {
        self.stopping.trigger();
        let deadline = Instant::now() + timeout;
        let mut remaining_threads = self.threads.len();
        while remaining_threads > 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                crate::log(format!("[NailsQueue] Shutdown timeout ({timeout:?}) reached with {remaining_threads} worker thread(s) still running"));
                break;
            }
            match self.done_rx.recv_timeout(left) {
                Ok(idx) => {
                    remaining_threads -= 1;
                    if let Some(handle) = self.threads[idx].take() {
                        let _ = handle.join();
                    }
                }
                Err(RecvTimeoutError::Timeout) => {
                    crate::log(format!("[NailsQueue] Shutdown timeout ({timeout:?}) reached with {remaining_threads} worker thread(s) still running"));
                    break;
                }
                Err(RecvTimeoutError::Disconnected) => break,
            }
        }
    }
}

fn worker_loop(queues: Vec<String>, interval: Duration, stopping: ShutdownSignal, clear_old: bool, process_id: Option<i64>) {
    let mut cleared: Option<Instant> = None;
    while !stopping.is_stopping() {
        if clear_old && cleared.is_none_or(|at| at.elapsed() >= Duration::from_secs(300)) {
            if let Err(e) = clear_finished() {
                crate::log(format!("[NailsQueue] Could not clear finished jobs: {e}"));
            }
            cleared = Some(Instant::now());
        }
        match claim_next(&queues, None, process_id) {
            Ok(Some(job)) => {
                if let Err(e) = run_claimed(job, Some(stopping.stop_flag())) {
                    crate::log(format!("[NailsQueue] Worker error: {e}"));
                }
            }
            Ok(None) => {
                if stopping.wait_timeout(interval) {
                    break;
                }
            }
            Err(e) => {
                crate::log(format!("[NailsQueue] Worker error: {e}"));
                if stopping.wait_timeout(interval) {
                    break;
                }
            }
        }
    }
}

/// Spawns a worker pool returning a [`WorkerHandle`] for coordinated shutdown.
pub fn spawn_worker_with(config: WorkerConfig) -> WorkerHandle {
    spawn_worker_for_process(config, None, ShutdownSignal::new())
}

pub(crate) fn spawn_worker_for_process(config: WorkerConfig, process_id: Option<i64>, stopping: ShutdownSignal) -> WorkerHandle {
    struct NotifyDone(usize, mpsc::Sender<usize>);
    impl Drop for NotifyDone {
        fn drop(&mut self) {
            let _ = self.1.send(self.0);
        }
    }

    let count = config.threads.max(1);
    let (done_tx, done_rx) = mpsc::channel();
    let mut threads = Vec::with_capacity(count);
    for idx in 0..count {
        let queues = config.queues.clone();
        let interval = config.poll_interval;
        let flag = stopping.clone();
        let tx = done_tx.clone();
        let handle = std::thread::Builder::new()
            .name(format!("nails-jobs-{idx}"))
            .spawn(move || {
                let _notify = NotifyDone(idx, tx);
                worker_loop(queues, interval, flag, idx == 0 && process_id.is_none(), process_id);
            })
            .expect("spawn job worker");
        threads.push(Some(handle));
    }
    WorkerHandle { stopping, threads, done_rx, shutdown_timeout: config.shutdown_timeout }
}

/// Spawns a lightweight signal watcher during graceful shutdown drain so a
/// second `SIGINT`/`SIGTERM` force-exits instead of waiting for `shutdown_timeout`.
pub(crate) fn spawn_second_signal_exit() {
    let _ = std::thread::Builder::new().name("nails-force-exit".into()).spawn(|| {
        if let Ok(rt) = tokio::runtime::Builder::new_current_thread().enable_all().build() {
            rt.block_on(wait_for_shutdown_signal());
            eprintln!("\n- Force stopping");
            std::process::exit(130);
        }
    });
}

/// Runs the dedicated worker process (`nails jobs`), draining cleanly on `SIGINT`/`SIGTERM`.
pub fn work_with(config: WorkerConfig) {
    let handle = spawn_worker_with(config);
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("tokio signal runtime");
    runtime.block_on(wait_for_shutdown_signal());
    drop(runtime);
    println!("\n- Gracefully stopping job worker, waiting for active jobs to finish");
    spawn_second_signal_exit();
    handle.shutdown();
    println!("- Goodbye!");
}

/// Runs the default single-threaded worker loop, draining cleanly on `SIGINT`/`SIGTERM`.
pub fn work(interval: Duration) {
    work_with(WorkerConfig { poll_interval: interval, ..WorkerConfig::default() });
}

pub(crate) async fn wait_for_shutdown_signal() {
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

/// Counts by state, queue breakdown, and online processes for `nails jobs:status`.
pub fn status() -> Result<()> {
    ensure_table()?;
    let stale = crate::now() - claim_timeout();
    let counts: Vec<(String, i64)> = with_connection(|c| {
        c.query(
            "SELECT CASE WHEN finished_at IS NOT NULL THEN 'finished'
                         WHEN failed_at IS NOT NULL THEN 'failed'
                         WHEN blocked_until IS NOT NULL THEN 'blocked'
                         WHEN claimed_at <= ? THEN 'stale'
                         WHEN claimed_at IS NOT NULL THEN 'claimed'
                         ELSE 'pending' END AS state, COUNT(*)
             FROM nails_jobs GROUP BY state ORDER BY state",
            &[stale.to_value()],
        )?
        .iter()
        .map(|r| Ok((r.get_index(0)?, r.get_index(1)?)))
        .collect::<Result<Vec<_>>>()
    })?;
    if counts.is_empty() {
        println!("No jobs.");
    } else {
        for (state, n) in counts {
            println!("{state:>9}  {n}");
        }
    }

    let queues = ops::queue_stats()?;
    if !queues.is_empty() {
        println!("\nQueues:");
        for q in queues {
            let paused = if q.paused { " [PAUSED]" } else { "" };
            println!(
                "  {}{}  ready={} scheduled={} blocked={} claimed={} failed={} finished={}",
                q.queue, paused, q.ready, q.scheduled, q.blocked, q.claimed, q.failed, q.finished
            );
        }
    }

    let procs = ops::list_processes(DEFAULT_PROCESS_ALIVE_THRESHOLD)?;
    if !procs.is_empty() {
        println!("\nProcesses:");
        for p in procs {
            let status = if p.online { "online" } else { "stale" };
            println!("  {} ({}) pid={} status={} busy={}", p.name, p.kind, p.pid, status, p.busy_count);
        }
    }
    Ok(())
}
