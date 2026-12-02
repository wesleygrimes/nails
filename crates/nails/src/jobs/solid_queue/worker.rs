//! Solid Queue worker pool, claim fencing, job heartbeats, `ShutdownSignal`,
//! `work_off`, OS shutdown signals, and `status()`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use chrono::TimeDelta;

use crate::DateTime;
use crate::db::{Dialect, ToValue, Value};
use crate::error::{Error, Result};
use crate::jobs::envelope::{JobEnvelope, StoppingFn};
use crate::jobs::registry::{ExecutionOutcome, execute_envelope};
use crate::jobs::solid_queue::adapter::check_test_stopping;
use crate::jobs::solid_queue::batch;
use crate::jobs::solid_queue::concurrency::{self, ConcurrencyParams, SlotResolution};
use crate::jobs::solid_queue::ops;
use crate::jobs::solid_queue::schema::{JOB_ENVELOPE_COLUMNS, WHERE_CLAIMED, WHERE_UNBLOCKED_OPEN, ensure_table, row_to_envelope};
use crate::jobs::solid_queue::supervisor::{DEFAULT_PROCESS_ALIVE_THRESHOLD, ResolvedQueues, resolve_queues};
use crate::record::{with_connection, write_transaction};

thread_local! {
    /// True while running inside `testing::perform_enqueued_jobs()` so we skip
    /// spawning a separate heartbeat thread (whose connection cannot see `:memory:`
    /// SQLite or uncommitted Postgres test rows).
    static IN_TEST_PERFORM: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

// ---------------------------------------------------------------------------
// Cooperative ShutdownSignal (`Condvar` + `AtomicBool`)
// ---------------------------------------------------------------------------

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

        // Resolve semaphore slot AND persist the transition (acquire / block / discard)
        // in one write transaction so a releasing holder cannot race ahead of `blocked_until`.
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
                     WHERE {WHERE_UNBLOCKED_OPEN}
                       AND (claimed_at IS NULL OR claimed_at <= ?)
                       AND scheduled_at <= ?{where_extra}
                     ORDER BY priority ASC, scheduled_at ASC, id ASC
                     LIMIT 1{lock}
                 )
                 RETURNING {JOB_ENVELOPE_COLUMNS}"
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
    // Commit fenced transition, semaphore slot release, and batch execution deletion atomically.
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

/// Runs every job that is due right now and returns how many ran (`nails jobs:work_off`).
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

/// Internal test runner used by `nails::testing::perform_enqueued_jobs*` and `assert_performed_*`.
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

// ---------------------------------------------------------------------------
// Worker pool (`WorkerConfig`, `WorkerHandle`, `spawn_worker_with`, `work`)
// ---------------------------------------------------------------------------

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

/// Runs a standalone worker process, draining cleanly on `SIGINT`/`SIGTERM`.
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

/// Counts by state (derived from [`ops::queue_stats`] plus stale-claim reporting),
/// queue breakdown, and online processes for `nails jobs:status`.
pub fn status() -> Result<()> {
    ensure_table()?;
    let queues = ops::queue_stats()?;
    let stale_cutoff = crate::now() - claim_timeout();
    let stale: u64 = with_connection(|c| {
        let count: i64 = c.query_row(&format!("SELECT COUNT(*) FROM nails_jobs WHERE {WHERE_CLAIMED} AND claimed_at <= ?"), &[stale_cutoff.to_value()])?;
        Ok(count.max(0) as u64)
    })?;

    let mut ready = 0u64;
    let mut scheduled = 0u64;
    let mut blocked = 0u64;
    let mut claimed = 0u64;
    let mut failed = 0u64;
    let mut finished = 0u64;
    for q in &queues {
        ready += q.ready;
        scheduled += q.scheduled;
        blocked += q.blocked;
        claimed += q.claimed;
        failed += q.failed;
        finished += q.finished;
    }
    let active_claimed = claimed.saturating_sub(stale);
    let totals = [
        ("blocked", blocked),
        ("claimed", active_claimed),
        ("failed", failed),
        ("finished", finished),
        ("ready", ready),
        ("scheduled", scheduled),
        ("stale", stale),
    ];
    let any_jobs = totals.iter().any(|(_, n)| *n > 0);
    if !any_jobs {
        println!("No jobs.");
    } else {
        for (state, n) in totals {
            if n > 0 {
                println!("{state:>9}  {n}");
            }
        }
    }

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
