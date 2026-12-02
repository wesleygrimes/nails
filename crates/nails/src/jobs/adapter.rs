//! Queue adapters (`DatabaseAdapter`, `InlineAdapter`) and the Solid Queue-style
//! database worker pool with claim fencing, heartbeats, and graceful shutdown.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use chrono::TimeDelta;

use crate::DateTime;
use crate::db::{Dialect, ToValue, Value};
use crate::error::{Error, Result};
use crate::jobs::continuation::ContinuationState;
use crate::jobs::envelope::{JobEnvelope, JobError, StoppingFn};
use crate::jobs::registry::{ExecutionOutcome, execute_envelope};
use crate::record::with_connection;

/// Object-safe backend interface for enqueuing jobs (`ActiveJob::QueueAdapters::AbstractAdapter`).
pub trait QueueAdapter: Send + Sync + 'static {
    fn name(&self) -> &'static str;

    fn enqueue(&self, job: &JobEnvelope) -> Result<Option<String>>;

    fn enqueue_at(&self, job: &JobEnvelope, at: DateTime) -> Result<Option<String>>;

    fn enqueue_all(&self, jobs: &[JobEnvelope]) -> Result<Vec<Result<Option<String>>>> {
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

    fn enqueue(&self, job: &JobEnvelope) -> Result<Option<String>> {
        let mut current = job.clone();
        let mut hops = 0u32;
        loop {
            match execute_envelope(current, self.name(), None) {
                ExecutionOutcome::Finished { .. } | ExecutionOutcome::Discarded { .. } => return Ok(None),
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

    fn enqueue_at(&self, _job: &JobEnvelope, _at: DateTime) -> Result<Option<String>> {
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

    fn enqueue(&self, job: &JobEnvelope) -> Result<Option<String>> {
        let at = job.scheduled_at.unwrap_or_else(crate::now);
        let id = insert_row(job, at)?;
        Ok(Some(id.to_string()))
    }

    fn enqueue_at(&self, job: &JobEnvelope, at: DateTime) -> Result<Option<String>> {
        let id = insert_row(job, at)?;
        Ok(Some(id.to_string()))
    }

    fn enqueue_all(&self, jobs: &[JobEnvelope]) -> Result<Vec<Result<Option<String>>>> {
        if jobs.is_empty() {
            return Ok(vec![]);
        }
        ensure_table()?;
        let insert_chunks = || {
            let mut out = Vec::with_capacity(jobs.len());
            // Chunk at 500 rows to stay comfortably below SQLite's bind-variable limit.
            for chunk in jobs.chunks(500) {
                let ids = insert_rows_batch(chunk)?;
                for id in ids {
                    out.push(Ok(Some(id.to_string())));
                }
            }
            Ok(out)
        };
        if jobs.len() > 500 { crate::record::transaction(insert_chunks) } else { insert_chunks() }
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
// Schema management (`nails_jobs`)
// ---------------------------------------------------------------------------

pub(crate) fn ensure_table() -> Result<()> {
    if TABLE_READY.get() {
        return Ok(());
    }
    with_connection(|c| {
        let dialect = c.dialect();
        let (id, timestamp) = match dialect {
            Dialect::Sqlite => ("id INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL", "datetime(6)"),
            Dialect::Postgres => ("id bigserial PRIMARY KEY", "timestamp(6)"),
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
                        // Re-read schema in case another process added the column concurrently.
                        let refreshed = c.columns("nails_jobs")?;
                        if !refreshed.iter().any(|name| name == col) {
                            return Err(e);
                        }
                    }
                }
            }
        }

        // Check existing indexes before running index DDL.
        let index_sql = match dialect {
            Dialect::Postgres => "SELECT indexname FROM pg_indexes WHERE schemaname = current_schema() AND tablename = 'nails_jobs'",
            Dialect::Sqlite => "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'nails_jobs'",
        };
        let indexes: Vec<String> = c.query(index_sql, &[])?.iter().map(|r| r.get_index(0)).collect::<Result<Vec<_>>>()?;

        if indexes.iter().any(|n| n == "index_nails_jobs_for_polling") {
            c.execute("DROP INDEX IF EXISTS index_nails_jobs_for_polling", &[])?;
        }
        if !indexes.iter().any(|n| n == "index_nails_jobs_for_polling_v2") {
            c.execute(
                "CREATE INDEX IF NOT EXISTS index_nails_jobs_for_polling_v2
                     ON nails_jobs (queue, priority, scheduled_at, id)
                     WHERE finished_at IS NULL AND failed_at IS NULL",
                &[],
            )?;
        }
        if !indexes.iter().any(|n| n == "index_nails_jobs_for_polling_all_v2") {
            c.execute(
                "CREATE INDEX IF NOT EXISTS index_nails_jobs_for_polling_all_v2
                     ON nails_jobs (priority, scheduled_at, id)
                     WHERE finished_at IS NULL AND failed_at IS NULL",
                &[],
            )?;
        }
        Ok(())
    })?;
    // Only cache readiness outside explicit transactions (Postgres DDL rolls back!).
    if !crate::record::has_open_transaction() {
        TABLE_READY.set(true);
    }
    Ok(())
}

fn insert_row(job: &JobEnvelope, at: DateTime) -> Result<i64> {
    ensure_table()?;
    let now = job.enqueued_at.unwrap_or_else(crate::now);
    let args = job.arguments.to_string();
    let exc = serde_json::to_string(&job.exception_executions).unwrap_or_else(|_| "{}".into());
    let cont = job.continuation.as_ref().and_then(|c| serde_json::to_string(c).ok());
    let meta = serde_json::to_string(&job.metadata).unwrap_or_else(|_| "{}".into());
    with_connection(|c| {
        c.query_row(
            "INSERT INTO nails_jobs (job_id, queue, priority, class_name, arguments, attempts, exception_executions, continuation, resumptions, metadata, scheduled_at, created_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING id",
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
                at.to_value(),
                now.to_value(),
            ],
        )
    })
}

fn insert_rows_batch(jobs: &[JobEnvelope]) -> Result<Vec<i64>> {
    let mut placeholders = Vec::with_capacity(jobs.len());
    let mut binds: Vec<Value> = Vec::with_capacity(jobs.len() * 12);
    for job in jobs {
        let now = job.enqueued_at.unwrap_or_else(crate::now);
        let at = job.scheduled_at.unwrap_or(now);
        let args = job.arguments.to_string();
        let exc = serde_json::to_string(&job.exception_executions).unwrap_or_else(|_| "{}".into());
        let cont = job.continuation.as_ref().and_then(|c| serde_json::to_string(c).ok());
        let meta = serde_json::to_string(&job.metadata).unwrap_or_else(|_| "{}".into());
        placeholders.push("(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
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
        binds.push(at.to_value());
        binds.push(now.to_value());
    }
    let sql = format!(
        "INSERT INTO nails_jobs (job_id, queue, priority, class_name, arguments, attempts, exception_executions, continuation, resumptions, metadata, scheduled_at, created_at)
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
    })
}

/// Atomically claims the next due job matching `filter`. Increments
/// `claim_generation` for ownership fencing and increments `reclaims` only when
/// reclaiming a stale previously-claimed row (never `attempts`).
fn claim_next_filtered(filter: &ClaimFilter<'_>) -> Result<Option<Claimed>> {
    let now = crate::now();
    let stale = now - claim_timeout();
    let cutoff = filter.due_before.unwrap_or(now);

    if filter.queues.is_empty() {
        return claim_next_from_queue(filter, None, now, stale, cutoff);
    }
    for queue in filter.queues {
        if let Some(claimed) = claim_next_from_queue(filter, Some(queue.as_str()), now, stale, cutoff)? {
            return Ok(Some(claimed));
        }
    }
    Ok(None)
}

fn claim_next(queues: &[String], due_before: Option<DateTime>) -> Result<Option<Claimed>> {
    ensure_table()?;
    claim_next_filtered(&ClaimFilter { queues, due_before, ..Default::default() })
}

fn claim_next_from_queue(filter: &ClaimFilter<'_>, queue: Option<&str>, now: DateTime, stale: DateTime, cutoff: DateTime) -> Result<Option<Claimed>> {
    with_connection(|c| {
        let lock = if c.dialect() == Dialect::Postgres { " FOR UPDATE SKIP LOCKED" } else { "" };
        let mut where_extra = String::new();
        let mut binds: Vec<Value> = vec![now.to_value(), stale.to_value(), cutoff.to_value()];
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
                     claim_generation = claim_generation + 1
                 WHERE id = (
                     SELECT id FROM nails_jobs
                     WHERE finished_at IS NULL
                       AND failed_at IS NULL
                       AND (claimed_at IS NULL OR claimed_at <= ?)
                       AND scheduled_at <= ?{where_extra}
                     ORDER BY priority ASC, scheduled_at ASC, id ASC
                     LIMIT 1{lock}
                 )
                 RETURNING id, job_id, queue, priority, class_name, arguments, attempts, claim_generation, reclaims,
                           exception_executions, continuation, resumptions, metadata, scheduled_at, created_at"
            ),
            &binds,
        )?;
        let Some(r) = rows.first() else {
            return Ok(None);
        };
        let id: i64 = r.get("id")?;
        let claim_generation: i64 = r.get("claim_generation")?;
        let envelope = row_to_envelope(r)?;
        Ok(Some(Claimed { id, claim_generation, envelope }))
    })
}

/// Runs one claimed row and persists its fenced transition (`AND claim_generation = ?`).
/// Returns `Ok(Some(error_message))` when the job reached a terminal `Failed` state.
fn run_claimed(claimed: Claimed, worker_stopping: Option<Arc<AtomicBool>>) -> Result<Option<String>> {
    let id = claimed.id;
    let generation = claimed.claim_generation;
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
    match outcome {
        ExecutionOutcome::Finished { scrub_arguments, metadata } => {
            let meta = serde_json::to_string(&metadata).unwrap_or_else(|_| "{}".into());
            let sql = if scrub_arguments {
                "UPDATE nails_jobs SET finished_at = ?, attempts = attempts + 1, metadata = ?, arguments = '{}' WHERE id = ? AND claim_generation = ?"
            } else {
                "UPDATE nails_jobs SET finished_at = ?, attempts = attempts + 1, metadata = ? WHERE id = ? AND claim_generation = ?"
            };
            let updated = with_connection(|c| c.execute(sql, &[now.to_value(), meta.to_value(), id.to_value(), generation.to_value()]))?;
            if updated == 0 {
                crate::log(format!("[NailsQueue] Skipped finishing job {id}: claim generation {generation} was superseded"));
            }
            Ok(None)
        }
        ExecutionOutcome::Discarded { error, metadata } => {
            let meta = serde_json::to_string(&metadata).unwrap_or_else(|_| "{}".into());
            let updated = with_connection(|c| {
                c.execute(
                    "UPDATE nails_jobs SET finished_at = ?, attempts = attempts + 1, metadata = ?, last_error = ? WHERE id = ? AND claim_generation = ?",
                    &[now.to_value(), meta.to_value(), error.to_value(), id.to_value(), generation.to_value()],
                )
            })?;
            if updated == 0 {
                crate::log(format!("[NailsQueue] Skipped discarding job {id}: claim generation {generation} was superseded"));
            }
            Ok(None)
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
            Ok(None)
        }
        ExecutionOutcome::Failed { error, metadata } => {
            let meta = serde_json::to_string(&metadata).unwrap_or_else(|_| "{}".into());
            let updated = with_connection(|c| {
                c.execute(
                    "UPDATE nails_jobs SET failed_at = ?, attempts = attempts + 1, metadata = ?, last_error = ? WHERE id = ? AND claim_generation = ?",
                    &[now.to_value(), meta.to_value(), error.to_value(), id.to_value(), generation.to_value()],
                )
            })?;
            if updated == 0 {
                crate::log(format!("[NailsQueue] Skipped failing job {id}: claim generation {generation} was superseded"));
                return Ok(None);
            }
            Ok(Some(error))
        }
    }
}

/// Runs every job that is due right now and returns how many ran (does not
/// propagate terminal job errors—matches `nails jobs:work_off`).
pub fn work_off() -> Result<usize> {
    work_off_queues(&[])
}

/// Runs every due job in `queues` (or all queues when empty).
pub fn work_off_queues(queues: &[String]) -> Result<usize> {
    let mut count = 0;
    while let Some(job) = claim_next(queues, None)? {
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
    ensure_table()?;
    let secs = std::env::var("NAILS_CLEAR_FINISHED_JOBS_AFTER").ok().and_then(|s| s.parse::<u32>().ok()).unwrap_or(86_400);
    let before = crate::now() - TimeDelta::seconds(secs.into());
    let mut total = 0;
    loop {
        let deleted = with_connection(|c| {
            c.execute(
                "DELETE FROM nails_jobs WHERE id IN (SELECT id FROM nails_jobs WHERE finished_at IS NOT NULL AND finished_at < ? LIMIT 500)",
                &[before.to_value()],
            )
        })?;
        total += deleted;
        if deleted < 500 {
            return Ok(total);
        }
    }
}

/// Configuration for [`spawn_worker`] and `nails jobs`.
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
    stopping: Arc<AtomicBool>,
    threads: Vec<Option<JoinHandle<()>>>,
    done_rx: Receiver<usize>,
    shutdown_timeout: Duration,
}

impl WorkerHandle {
    pub fn stop_flag(&self) -> Arc<AtomicBool> {
        self.stopping.clone()
    }

    pub fn shutdown(mut self) {
        self.stopping.store(true, Ordering::Release);
        let deadline = Instant::now() + self.shutdown_timeout;
        let mut remaining_threads = self.threads.len();
        while remaining_threads > 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                crate::log(format!(
                    "[NailsQueue] Shutdown timeout ({:?}) reached with {remaining_threads} worker thread(s) still running",
                    self.shutdown_timeout
                ));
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
                    crate::log(format!(
                        "[NailsQueue] Shutdown timeout ({:?}) reached with {remaining_threads} worker thread(s) still running",
                        self.shutdown_timeout
                    ));
                    break;
                }
                Err(RecvTimeoutError::Disconnected) => break,
            }
        }
    }
}

fn worker_loop(queues: Vec<String>, interval: Duration, stopping: Arc<AtomicBool>, clear_old: bool) {
    let mut cleared: Option<Instant> = None;
    let sleep_slice = Duration::from_millis(100).min(interval);
    while !stopping.load(Ordering::Acquire) {
        if clear_old && cleared.is_none_or(|at| at.elapsed() >= Duration::from_secs(300)) {
            if let Err(e) = clear_finished() {
                crate::log(format!("[NailsQueue] Could not clear finished jobs: {e}"));
            }
            cleared = Some(Instant::now());
        }
        match claim_next(&queues, None) {
            Ok(Some(job)) => {
                if let Err(e) = run_claimed(job, Some(stopping.clone())) {
                    crate::log(format!("[NailsQueue] Worker error: {e}"));
                }
            }
            Ok(None) => {
                let mut waited = Duration::ZERO;
                while waited < interval && !stopping.load(Ordering::Acquire) {
                    let step = sleep_slice.min(interval - waited);
                    std::thread::sleep(step);
                    waited += step;
                }
            }
            Err(e) => {
                crate::log(format!("[NailsQueue] Worker error: {e}"));
                let mut waited = Duration::ZERO;
                while waited < interval && !stopping.load(Ordering::Acquire) {
                    let step = sleep_slice.min(interval - waited);
                    std::thread::sleep(step);
                    waited += step;
                }
            }
        }
    }
}

/// Spawns a worker pool returning a [`WorkerHandle`] for coordinated shutdown.
pub fn spawn_worker_with(config: WorkerConfig) -> WorkerHandle {
    struct NotifyDone(usize, mpsc::Sender<usize>);
    impl Drop for NotifyDone {
        fn drop(&mut self) {
            let _ = self.1.send(self.0);
        }
    }

    let stopping = Arc::new(AtomicBool::new(false));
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
                worker_loop(queues, interval, flag, idx == 0);
            })
            .expect("spawn job worker");
        threads.push(Some(handle));
    }
    WorkerHandle { stopping, threads, done_rx, shutdown_timeout: config.shutdown_timeout }
}

pub(crate) fn spawn_worker() -> WorkerHandle {
    spawn_worker_with(WorkerConfig::default())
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

/// Counts by state, for `nails jobs:status`.
pub fn status() -> Result<()> {
    ensure_table()?;
    let stale = crate::now() - claim_timeout();
    let counts: Vec<(String, i64)> = with_connection(|c| {
        c.query(
            "SELECT CASE WHEN finished_at IS NOT NULL THEN 'finished' WHEN failed_at IS NOT NULL THEN 'failed'
                         WHEN claimed_at <= ? THEN 'stale' WHEN claimed_at IS NOT NULL THEN 'claimed' ELSE 'pending' END AS state, COUNT(*)
             FROM nails_jobs GROUP BY state ORDER BY state",
            &[stale.to_value()],
        )?
        .iter()
        .map(|r| Ok((r.get_index(0)?, r.get_index(1)?)))
        .collect::<Result<Vec<_>>>()
    })?;
    if counts.is_empty() {
        println!("No jobs.");
    }
    for (state, n) in counts {
        println!("{state:>9}  {n}");
    }
    Ok(())
}
