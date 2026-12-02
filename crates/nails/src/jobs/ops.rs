//! Operational, observability, queue-control, and retention APIs
//! (`SolidQueue::Queue`, `SolidQueue::Pause`, `SolidQueue::FailedExecution`,
//! `SolidQueue::Process`, and `QueueOps` / `QueueOverview` snapshots).

use std::collections::BTreeMap;
use std::time::Duration;

use chrono::TimeDelta;
use serde::{Deserialize, Serialize};

use crate::DateTime;
use crate::db::{Dialect, Row, ToValue, Value};
use crate::error::Result;
use crate::jobs::adapter::ensure_table;
use crate::jobs::batch;
use crate::jobs::concurrency::{self, ConcurrencyParams, SlotResolution};
use crate::record::{with_connection, write_transaction};

// ---------------------------------------------------------------------------
// Queue pause / resume / stats (`SolidQueue::Queue` & `SolidQueue::Pause`)
// ---------------------------------------------------------------------------

/// Handle for managing a named queue (`SolidQueue::Queue`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Queue {
    pub name: String,
}

impl Queue {
    pub fn named(name: impl Into<String>) -> Self {
        Self { name: name.into() }
    }

    pub fn pause(queue_name: &str) -> Result<()> {
        ensure_table()?;
        let now = crate::now();
        with_connection(|c| {
            c.execute(
                "INSERT INTO nails_job_pauses (queue_name, created_at) VALUES (?, ?) ON CONFLICT (queue_name) DO NOTHING",
                &[queue_name.to_value(), now.to_value()],
            )?;
            Ok(())
        })
    }

    pub fn resume(queue_name: &str) -> Result<bool> {
        ensure_table()?;
        let deleted = with_connection(|c| c.execute("DELETE FROM nails_job_pauses WHERE queue_name = ?", &[queue_name.to_value()]))?;
        Ok(deleted > 0)
    }

    pub fn is_paused(queue_name: &str) -> Result<bool> {
        ensure_table()?;
        let count: i64 = with_connection(|c| c.query_row("SELECT COUNT(*) FROM nails_job_pauses WHERE queue_name = ?", &[queue_name.to_value()]))?;
        Ok(count > 0)
    }

    pub fn paused_names() -> Result<Vec<String>> {
        ensure_table()?;
        with_connection(|c| c.query("SELECT queue_name FROM nails_job_pauses ORDER BY queue_name ASC", &[])?.iter().map(|r| r.get_index(0)).collect())
    }

    pub fn all_names() -> Result<Vec<String>> {
        ensure_table()?;
        with_connection(|c| c.query("SELECT DISTINCT queue FROM nails_jobs ORDER BY queue ASC", &[])?.iter().map(|r| r.get_index(0)).collect())
    }

    /// Number of ready (due, unblocked, unclaimed) jobs waiting in `queue_name`.
    pub fn size(queue_name: &str) -> Result<u64> {
        ensure_table()?;
        let now = crate::now();
        let count: i64 = with_connection(|c| {
            c.query_row(
                "SELECT COUNT(*) FROM nails_jobs
                 WHERE queue = ? AND finished_at IS NULL AND failed_at IS NULL
                   AND claimed_at IS NULL AND blocked_until IS NULL AND scheduled_at <= ?",
                &[queue_name.to_value(), now.to_value()],
            )
        })?;
        Ok(count.max(0) as u64)
    }

    /// Age in seconds of the oldest ready job in `queue_name` (`0` when empty).
    pub fn latency(queue_name: &str) -> Result<u64> {
        ensure_table()?;
        let now = crate::now();
        let oldest: Option<DateTime> = with_connection(|c| {
            c.query_row(
                "SELECT MIN(scheduled_at) FROM nails_jobs
                 WHERE queue = ? AND finished_at IS NULL AND failed_at IS NULL
                   AND claimed_at IS NULL AND blocked_until IS NULL AND scheduled_at <= ?",
                &[queue_name.to_value(), now.to_value()],
            )
        })?;
        Ok(oldest.map(|t| (now - t).num_seconds().max(0) as u64).unwrap_or(0))
    }

    /// Cancels all ready (due, unblocked, unclaimed) jobs in `queue_name`, releasing
    /// held semaphores and advancing any owning batches (`SolidQueue::Queue#clear`).
    /// Future-scheduled, retrying, and blocked jobs are preserved.
    pub fn clear(queue_name: &str) -> Result<usize> {
        ensure_table()?;
        let now = crate::now();
        let ids: Vec<i64> = with_connection(|c| {
            c.query(
                "SELECT id FROM nails_jobs
                 WHERE queue = ? AND finished_at IS NULL AND failed_at IS NULL
                   AND claimed_at IS NULL AND blocked_until IS NULL AND scheduled_at <= ?",
                &[queue_name.to_value(), now.to_value()],
            )?
            .iter()
            .map(|r| r.get_index(0))
            .collect()
        })?;
        let mut count = 0usize;
        for id in ids {
            if cancel_job(id)? {
                count += 1;
            }
        }
        Ok(count)
    }
}

// ---------------------------------------------------------------------------
// Failed & pending job management
// ---------------------------------------------------------------------------

/// Result of calling [`retry_failed`] on a job row ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryOutcome {
    /// The failed job was reset and requeued (ready or blocked on concurrency).
    Retried,
    /// The failed job hit `OnConflict::Discard` and was marked finished.
    Discarded,
    /// No failed job with that ID was found.
    NotFailed,
}

impl RetryOutcome {
    pub fn is_retried(self) -> bool {
        self == RetryOutcome::Retried
    }
}

struct RetryFailedRow {
    concurrency_key: Option<String>,
    concurrency_limit: Option<i64>,
    concurrency_duration_secs: Option<i64>,
    concurrency_on_conflict: Option<String>,
    batch_id: Option<i64>,
}

/// Retries a single failed job (`SolidQueue::FailedExecution#retry`), resetting
/// execution/retry counters, re-acquiring concurrency locks if needed, and
/// re-attaching it to an unfinished batch without double-counting `total_jobs`.
pub fn retry_failed(job_id: i64) -> Result<RetryOutcome> {
    ensure_table()?;
    let now = crate::now();
    write_transaction(|| {
        let info: Option<RetryFailedRow> = with_connection(|c| {
            let lock = if c.dialect() == Dialect::Postgres { " FOR UPDATE" } else { "" };
            let rows = c.query(
                &format!(
                    "SELECT concurrency_key, concurrency_limit, concurrency_duration_secs, concurrency_on_conflict, batch_id
                     FROM nails_jobs
                     WHERE id = ? AND failed_at IS NOT NULL{lock}"
                ),
                &[job_id.to_value()],
            )?;
            let Some(r) = rows.first() else {
                return Ok(None);
            };
            Ok(Some(RetryFailedRow {
                concurrency_key: r.get("concurrency_key")?,
                concurrency_limit: r.get("concurrency_limit")?,
                concurrency_duration_secs: r.get("concurrency_duration_secs")?,
                concurrency_on_conflict: r.get("concurrency_on_conflict")?,
                batch_id: r.get("batch_id")?,
            }))
        })?;

        let Some(RetryFailedRow {
            concurrency_key: ckey,
            concurrency_limit: climit,
            concurrency_duration_secs: cdur,
            concurrency_on_conflict: cconflict,
            batch_id,
        }) = info
        else {
            return Ok(RetryOutcome::NotFailed);
        };

        let params = ConcurrencyParams::from_db_parts(climit, cdur, cconflict.as_deref());
        let (sem_id, blocked_until) = if let Some(key) = &ckey {
            match concurrency::resolve_slot(key, params, now)? {
                SlotResolution::Acquired(id) => (Some(id), None),
                SlotResolution::Blocked(until) => (None, Some(until)),
                SlotResolution::Discard => {
                    with_connection(|c| {
                        c.execute(
                            "UPDATE nails_jobs SET failed_at = NULL, finished_at = ?, last_error = 'discarded due to concurrency conflict' WHERE id = ?",
                            &[now.to_value(), job_id.to_value()],
                        )
                    })?;
                    return Ok(RetryOutcome::Discarded);
                }
            }
        } else {
            (None, None)
        };

        let updated = with_connection(|c| {
            c.execute(
                "UPDATE nails_jobs
                 SET failed_at = NULL,
                     claimed_at = NULL,
                     attempts = 0,
                     reclaims = 0,
                     exception_executions = '{}',
                     last_error = NULL,
                     scheduled_at = ?,
                     semaphore_id = ?,
                     blocked_until = ?
                 WHERE id = ? AND failed_at IS NOT NULL",
                &[now.to_value(), sem_id.to_value(), blocked_until.to_value(), job_id.to_value()],
            )
        })?;

        if updated == 0 {
            if let Some(sid) = sem_id {
                let _ = concurrency::release_semaphore(sid, params.limit, params.duration);
            }
            return Ok(RetryOutcome::NotFailed);
        }

        if let Some(bid) = batch_id {
            batch::reattach_retried_job(bid, job_id)?;
        }
        Ok(RetryOutcome::Retried)
    })
}

/// Retries all failed jobs (optionally filtered by queue and/or class name).
pub fn retry_all_failed(queue: Option<&str>, class_name: Option<&str>) -> Result<usize> {
    ensure_table()?;
    let mut sql = String::from("SELECT id FROM nails_jobs WHERE failed_at IS NOT NULL");
    let mut binds: Vec<Value> = Vec::new();
    if let Some(q) = queue {
        sql.push_str(" AND queue = ?");
        binds.push(q.to_value());
    }
    if let Some(c) = class_name {
        sql.push_str(" AND class_name = ?");
        binds.push(c.to_value());
    }
    sql.push_str(" ORDER BY id ASC");
    let ids: Vec<i64> = with_connection(|c| c.query(&sql, &binds)?.iter().map(|r| r.get_index(0)).collect())?;
    let mut retried = 0usize;
    for id in ids {
        if retry_failed(id)?.is_retried() {
            retried += 1;
        }
    }
    Ok(retried)
}

/// Permanently deletes a failed job, cleaning up any stale batch tracking row.
pub fn discard_failed(job_id: i64) -> Result<bool> {
    ensure_table()?;
    let (deleted, batch_id) = write_transaction(|| -> Result<(bool, Option<i64>)> {
        let deleted: Option<Option<i64>> = with_connection(|c| {
            let rows = c.query("DELETE FROM nails_jobs WHERE id = ? AND failed_at IS NOT NULL RETURNING batch_id", &[job_id.to_value()])?;
            match rows.first() {
                Some(r) => Ok(Some(r.get("batch_id")?)),
                None => Ok(None),
            }
        })?;
        match deleted {
            Some(bid) => {
                if bid.is_some() {
                    batch::delete_execution(job_id)?;
                }
                Ok((true, bid))
            }
            None => Ok((false, None)),
        }
    })?;
    if deleted && let Some(bid) = batch_id {
        batch::try_finish_logged(bid);
    }
    Ok(deleted)
}

struct CancelJobRow {
    concurrency_key: Option<String>,
    concurrency_limit: Option<i64>,
    concurrency_duration_secs: Option<i64>,
    semaphore_id: Option<i64>,
    batch_id: Option<i64>,
}

/// Cancels an unclaimed pending, scheduled, or blocked job, releasing any held
/// concurrency slot (and unblocking the next blocked job) and advancing any
/// owning batch.
pub fn cancel_job(job_id: i64) -> Result<bool> {
    ensure_table()?;
    let (deleted, unblock_key, batch_id) = write_transaction(|| -> Result<(bool, Option<String>, Option<i64>)> {
        let row_info: Option<CancelJobRow> = with_connection(|c| {
            let rows = c.query(
                "DELETE FROM nails_jobs
                 WHERE id = ? AND finished_at IS NULL AND failed_at IS NULL AND claimed_at IS NULL
                 RETURNING concurrency_key, concurrency_limit, concurrency_duration_secs, semaphore_id, batch_id",
                &[job_id.to_value()],
            )?;
            let Some(r) = rows.first() else {
                return Ok(None);
            };
            Ok(Some(CancelJobRow {
                concurrency_key: r.get("concurrency_key")?,
                concurrency_limit: r.get("concurrency_limit")?,
                concurrency_duration_secs: r.get("concurrency_duration_secs")?,
                semaphore_id: r.get("semaphore_id")?,
                batch_id: r.get("batch_id")?,
            }))
        })?;

        let Some(CancelJobRow { concurrency_key, concurrency_limit, concurrency_duration_secs, semaphore_id, batch_id }) = row_info else {
            return Ok((false, None, None));
        };

        let mut released_key = None;
        if let (Some(key), Some(sid)) = (concurrency_key, semaphore_id) {
            let params = ConcurrencyParams::from_db_parts(concurrency_limit, concurrency_duration_secs, None);
            if concurrency::release_semaphore(sid, params.limit, params.duration)? {
                released_key = Some(key);
            }
        }
        if batch_id.is_some() {
            batch::delete_execution(job_id)?;
        }
        Ok((true, released_key, batch_id))
    })?;

    if deleted {
        if let Some(key) = unblock_key
            && let Err(e) = concurrency::unblock_one(&key)
        {
            crate::log(format!("[NailsQueue] Failed to unblock next job for concurrency key '{key}': {e}"));
        }
        if let Some(bid) = batch_id {
            batch::try_finish_logged(bid);
        }
    }
    Ok(deleted)
}

// ---------------------------------------------------------------------------
// Retention cleanup (`QueueMaintenance`)
// ---------------------------------------------------------------------------

/// Deletes finished jobs older than `older_than` in bounded chunks.
pub fn clear_finished_before(older_than: Duration, batch_size: usize) -> Result<usize> {
    ensure_table()?;
    let limit = batch_size.max(1) as i64;
    let before = crate::now() - TimeDelta::from_std(older_than).unwrap_or_else(|_| TimeDelta::days(1));
    let mut total = 0usize;
    loop {
        let deleted = with_connection(|c| {
            c.execute(
                "DELETE FROM nails_jobs WHERE id IN (SELECT id FROM nails_jobs WHERE finished_at IS NOT NULL AND finished_at < ? LIMIT ?)",
                &[before.to_value(), limit.to_value()],
            )
        })?;
        total += deleted;
        if deleted < batch_size.max(1) {
            return Ok(total);
        }
    }
}

/// Deletes failed jobs older than `older_than` in bounded chunks (for separate
/// completed vs failed retention windows, e.g. 7d finished / 30d failed).
pub fn clear_failed_before(older_than: Duration, batch_size: usize) -> Result<usize> {
    ensure_table()?;
    let limit = batch_size.max(1) as i64;
    let before = crate::now() - TimeDelta::from_std(older_than).unwrap_or_else(|_| TimeDelta::days(30));
    let mut total = 0usize;
    loop {
        let deleted = with_connection(|c| {
            c.execute(
                "DELETE FROM nails_jobs WHERE id IN (SELECT id FROM nails_jobs WHERE failed_at IS NOT NULL AND failed_at < ? LIMIT ?)",
                &[before.to_value(), limit.to_value()],
            )
        })?;
        total += deleted;
        if deleted < batch_size.max(1) {
            return Ok(total);
        }
    }
}

// ---------------------------------------------------------------------------
// Introspection snapshots (`QueueOverview`, `QueueStats`, `ProcessInfo`, `JobSnapshot`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    Ready,
    Scheduled,
    Blocked,
    Claimed,
    Finished,
    Failed,
}

#[derive(Debug, Clone, Default)]
pub struct JobQuery {
    pub state: Option<JobState>,
    pub queue: Option<String>,
    pub class_name: Option<String>,
    pub batch_id: Option<i64>,
    pub limit: usize,
    pub offset: usize,
}

impl JobQuery {
    pub fn new() -> Self {
        Self { limit: 50, ..Default::default() }
    }

    pub fn state(mut self, state: JobState) -> Self {
        self.state = Some(state);
        self
    }

    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = Some(queue.into());
        self
    }

    pub fn class_name(mut self, class_name: impl Into<String>) -> Self {
        self.class_name = Some(class_name.into());
        self
    }

    pub fn batch_id(mut self, batch_id: i64) -> Self {
        self.batch_id = Some(batch_id);
        self
    }

    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }

    pub fn offset(mut self, offset: usize) -> Self {
        self.offset = offset;
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobSnapshot {
    pub id: i64,
    pub job_id: String,
    pub queue: String,
    pub priority: i32,
    pub class_name: String,
    pub state: JobState,
    pub attempts: u32,
    pub reclaims: u32,
    pub resumptions: u32,
    pub concurrency_key: Option<String>,
    pub batch_id: Option<i64>,
    pub callback_batch_id: Option<i64>,
    pub metadata: BTreeMap<String, String>,
    pub scheduled_at: DateTime,
    pub claimed_at: Option<DateTime>,
    pub blocked_until: Option<DateTime>,
    pub finished_at: Option<DateTime>,
    pub failed_at: Option<DateTime>,
    pub last_error: Option<String>,
    pub created_at: DateTime,
}

pub fn list_jobs(query: JobQuery) -> Result<Vec<JobSnapshot>> {
    ensure_table()?;
    let now = crate::now();
    let mut sql = String::from(
        "SELECT id, job_id, queue, priority, class_name, attempts, reclaims, resumptions,
                concurrency_key, batch_id, callback_batch_id, metadata,
                scheduled_at, claimed_at, blocked_until, finished_at, failed_at, last_error, created_at
         FROM nails_jobs WHERE 1 = 1",
    );
    let mut binds: Vec<Value> = Vec::new();
    if let Some(state) = query.state {
        match state {
            JobState::Ready => {
                sql.push_str(" AND finished_at IS NULL AND failed_at IS NULL AND claimed_at IS NULL AND blocked_until IS NULL AND scheduled_at <= ?");
                binds.push(now.to_value());
            }
            JobState::Scheduled => {
                sql.push_str(" AND finished_at IS NULL AND failed_at IS NULL AND claimed_at IS NULL AND blocked_until IS NULL AND scheduled_at > ?");
                binds.push(now.to_value());
            }
            JobState::Blocked => {
                sql.push_str(" AND finished_at IS NULL AND failed_at IS NULL AND blocked_until IS NOT NULL");
            }
            JobState::Claimed => {
                sql.push_str(" AND finished_at IS NULL AND failed_at IS NULL AND claimed_at IS NOT NULL");
            }
            JobState::Finished => sql.push_str(" AND finished_at IS NOT NULL"),
            JobState::Failed => sql.push_str(" AND failed_at IS NOT NULL"),
        }
    }
    if let Some(q) = &query.queue {
        sql.push_str(" AND queue = ?");
        binds.push(q.to_value());
    }
    if let Some(c) = &query.class_name {
        sql.push_str(" AND class_name = ?");
        binds.push(c.to_value());
    }
    if let Some(b) = query.batch_id {
        sql.push_str(" AND batch_id = ?");
        binds.push(b.to_value());
    }
    let limit = if query.limit == 0 { 50 } else { query.limit } as i64;
    let offset = query.offset as i64;
    sql.push_str(" ORDER BY id DESC LIMIT ? OFFSET ?");
    binds.push(limit.to_value());
    binds.push(offset.to_value());

    with_connection(|c| c.query(&sql, &binds)?.iter().map(|r| row_to_snapshot(r, now)).collect())
}

fn row_to_snapshot(r: &Row, now: DateTime) -> Result<JobSnapshot> {
    let finished_at: Option<DateTime> = r.get("finished_at")?;
    let failed_at: Option<DateTime> = r.get("failed_at")?;
    let claimed_at: Option<DateTime> = r.get("claimed_at")?;
    let blocked_until: Option<DateTime> = r.get("blocked_until")?;
    let scheduled_at: DateTime = r.get("scheduled_at")?;
    let state = if finished_at.is_some() {
        JobState::Finished
    } else if failed_at.is_some() {
        JobState::Failed
    } else if claimed_at.is_some() {
        JobState::Claimed
    } else if blocked_until.is_some() {
        JobState::Blocked
    } else if scheduled_at > now {
        JobState::Scheduled
    } else {
        JobState::Ready
    };
    let raw_meta: String = r.get("metadata")?;
    let metadata: BTreeMap<String, String> = serde_json::from_str(&raw_meta).unwrap_or_default();
    Ok(JobSnapshot {
        id: r.get("id")?,
        job_id: r.get("job_id")?,
        queue: r.get("queue")?,
        priority: r.get("priority")?,
        class_name: r.get("class_name")?,
        state,
        attempts: r.get("attempts")?,
        reclaims: r.get("reclaims")?,
        resumptions: r.get("resumptions")?,
        concurrency_key: r.get("concurrency_key")?,
        batch_id: r.get("batch_id")?,
        callback_batch_id: r.get("callback_batch_id")?,
        metadata,
        scheduled_at,
        claimed_at,
        blocked_until,
        finished_at,
        failed_at,
        last_error: r.get("last_error")?,
        created_at: r.get("created_at")?,
    })
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct QueueStats {
    pub queue: String,
    pub paused: bool,
    pub ready: u64,
    pub scheduled: u64,
    pub blocked: u64,
    pub claimed: u64,
    pub failed: u64,
    pub finished: u64,
    pub oldest_ready_age_secs: u64,
}

pub fn queue_stats() -> Result<Vec<QueueStats>> {
    ensure_table()?;
    let now = crate::now();
    let paused = Queue::paused_names()?;
    let mut map: BTreeMap<String, QueueStats> = BTreeMap::new();
    for p in &paused {
        map.entry(p.clone()).or_insert_with(|| QueueStats { queue: p.clone(), paused: true, ..Default::default() });
    }

    let rows = with_connection(|c| {
        c.query(
            "SELECT queue,
                    SUM(CASE WHEN finished_at IS NULL AND failed_at IS NULL AND claimed_at IS NULL AND blocked_until IS NULL AND scheduled_at <= ? THEN 1 ELSE 0 END),
                    SUM(CASE WHEN finished_at IS NULL AND failed_at IS NULL AND claimed_at IS NULL AND blocked_until IS NULL AND scheduled_at > ? THEN 1 ELSE 0 END),
                    SUM(CASE WHEN finished_at IS NULL AND failed_at IS NULL AND blocked_until IS NOT NULL THEN 1 ELSE 0 END),
                    SUM(CASE WHEN finished_at IS NULL AND failed_at IS NULL AND claimed_at IS NOT NULL THEN 1 ELSE 0 END),
                    SUM(CASE WHEN failed_at IS NOT NULL THEN 1 ELSE 0 END),
                    SUM(CASE WHEN finished_at IS NOT NULL THEN 1 ELSE 0 END),
                    MIN(CASE WHEN finished_at IS NULL AND failed_at IS NULL AND claimed_at IS NULL AND blocked_until IS NULL AND scheduled_at <= ? THEN scheduled_at ELSE NULL END)
             FROM nails_jobs
             GROUP BY queue
             ORDER BY queue ASC",
            &[now.to_value(), now.to_value(), now.to_value()],
        )
    })?;

    for r in &rows {
        let queue: String = r.get_index(0)?;
        let ready: i64 = r.get_index(1)?;
        let scheduled: i64 = r.get_index(2)?;
        let blocked: i64 = r.get_index(3)?;
        let claimed: i64 = r.get_index(4)?;
        let failed: i64 = r.get_index(5)?;
        let finished: i64 = r.get_index(6)?;
        let oldest: Option<DateTime> = r.get_index(7)?;
        let age = oldest.map(|t| (now - t).num_seconds().max(0) as u64).unwrap_or(0);
        let entry =
            map.entry(queue.clone()).or_insert_with(|| QueueStats { queue: queue.clone(), paused: paused.iter().any(|p| p == &queue), ..Default::default() });
        entry.ready = ready.max(0) as u64;
        entry.scheduled = scheduled.max(0) as u64;
        entry.blocked = blocked.max(0) as u64;
        entry.claimed = claimed.max(0) as u64;
        entry.failed = failed.max(0) as u64;
        entry.finished = finished.max(0) as u64;
        entry.oldest_ready_age_secs = age;
    }

    Ok(map.into_values().collect())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProcessInfo {
    pub id: i64,
    pub kind: String,
    pub name: String,
    pub supervisor_id: Option<i64>,
    pub pid: u32,
    pub hostname: Option<String>,
    pub metadata: serde_json::Value,
    pub last_heartbeat_at: DateTime,
    pub online: bool,
    pub busy_count: u64,
}

/// Lists registered supervisor/worker/scheduler processes with online status and busy job counts.
pub fn list_processes(alive_threshold: Duration) -> Result<Vec<ProcessInfo>> {
    ensure_table()?;
    let cutoff = crate::now() - TimeDelta::from_std(alive_threshold).unwrap_or_else(|_| TimeDelta::minutes(5));
    let busy: BTreeMap<i64, u64> = with_connection(|c| {
        let rows = c.query(
            "SELECT process_id, COUNT(*) FROM nails_jobs WHERE process_id IS NOT NULL AND claimed_at IS NOT NULL AND finished_at IS NULL AND failed_at IS NULL GROUP BY process_id",
            &[],
        )?;
        let mut out = BTreeMap::new();
        for r in &rows {
            let pid: i64 = r.get_index(0)?;
            let count: i64 = r.get_index(1)?;
            out.insert(pid, count.max(0) as u64);
        }
        Ok(out)
    })?;

    with_connection(|c| {
        let rows = c.query(
            "SELECT id, kind, name, supervisor_id, pid, hostname, metadata, last_heartbeat_at
             FROM nails_job_processes
             ORDER BY kind ASC, hostname ASC, id ASC",
            &[],
        )?;
        rows.iter()
            .map(|r| {
                let id: i64 = r.get("id")?;
                let raw_meta: String = r.get("metadata")?;
                let metadata = serde_json::from_str(&raw_meta).unwrap_or_else(|_| serde_json::json!({}));
                let last_heartbeat_at: DateTime = r.get("last_heartbeat_at")?;
                let pid: i64 = r.get("pid")?;
                Ok(ProcessInfo {
                    id,
                    kind: r.get("kind")?,
                    name: r.get("name")?,
                    supervisor_id: r.get("supervisor_id")?,
                    pid: pid.max(0) as u32,
                    hostname: r.get("hostname")?,
                    metadata,
                    last_heartbeat_at,
                    online: last_heartbeat_at > cutoff,
                    busy_count: busy.get(&id).copied().unwrap_or(0),
                })
            })
            .collect()
    })
}

struct PrunedClaimRow {
    job_id: i64,
    concurrency_key: Option<String>,
    concurrency_limit: Option<i64>,
    concurrency_duration_secs: Option<i64>,
    semaphore_id: Option<i64>,
    batch_id: Option<i64>,
}

/// Removes dead process rows whose `last_heartbeat_at <= now - alive_threshold`,
/// failing any jobs still claimed by those pruned processes, releasing their
/// held concurrency semaphores, and advancing their batches (`SolidQueue::Process::Prunable`).
pub fn prune_dead_processes(alive_threshold: Duration) -> Result<usize> {
    ensure_table()?;
    let now = crate::now();
    let cutoff = now - TimeDelta::from_std(alive_threshold).unwrap_or_else(|_| TimeDelta::minutes(5));
    let (pruned, unblock_keys, affected_batches) = write_transaction(|| -> Result<(usize, Vec<String>, Vec<i64>)> {
        let dead_ids: Vec<i64> = with_connection(|c| {
            c.query("SELECT id FROM nails_job_processes WHERE last_heartbeat_at <= ?", &[cutoff.to_value()])?.iter().map(|r| r.get_index(0)).collect()
        })?;
        if dead_ids.is_empty() {
            return Ok((0, Vec::new(), Vec::new()));
        }

        let mut unblock_keys = Vec::new();
        let mut affected_batches = Vec::new();
        let mut pruned = 0usize;

        for proc_id in dead_ids {
            let claimed_rows: Vec<PrunedClaimRow> = with_connection(|c| {
                c.query(
                    "UPDATE nails_jobs
                     SET failed_at = ?,
                         process_id = NULL,
                         semaphore_id = NULL,
                         last_error = 'Process was pruned (last heartbeat expired)'
                     WHERE process_id = ? AND claimed_at IS NOT NULL AND finished_at IS NULL AND failed_at IS NULL
                     RETURNING id, concurrency_key, concurrency_limit, concurrency_duration_secs, semaphore_id, batch_id",
                    &[now.to_value(), proc_id.to_value()],
                )?
                .iter()
                .map(|r| {
                    Ok(PrunedClaimRow {
                        job_id: r.get_index(0)?,
                        concurrency_key: r.get_index(1)?,
                        concurrency_limit: r.get_index(2)?,
                        concurrency_duration_secs: r.get_index(3)?,
                        semaphore_id: r.get_index(4)?,
                        batch_id: r.get_index(5)?,
                    })
                })
                .collect()
            })?;

            for row in claimed_rows {
                if let (Some(key), Some(sid)) = (row.concurrency_key, row.semaphore_id) {
                    let params = ConcurrencyParams::from_db_parts(row.concurrency_limit, row.concurrency_duration_secs, None);
                    if concurrency::release_semaphore(sid, params.limit, params.duration)? {
                        unblock_keys.push(key);
                    }
                }
                if let Some(bid) = row.batch_id {
                    batch::delete_execution(row.job_id)?;
                    if !affected_batches.contains(&bid) {
                        affected_batches.push(bid);
                    }
                }
            }

            pruned += with_connection(|c| c.execute("DELETE FROM nails_job_processes WHERE id = ?", &[proc_id.to_value()]))?;
        }

        Ok((pruned, unblock_keys, affected_batches))
    })?;

    for key in unblock_keys {
        if let Err(e) = concurrency::unblock_one(&key) {
            crate::log(format!("[NailsQueue] Failed to unblock next job for '{key}' after process prune: {e}"));
        }
    }
    for bid in affected_batches {
        batch::try_finish_logged(bid);
    }
    Ok(pruned)
}
