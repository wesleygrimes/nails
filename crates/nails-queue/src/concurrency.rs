//! Concurrency controls (`limits_concurrency`), database-backed semaphores with
//! ID fencing, and blocked-execution release (`SolidQueue::Semaphore` &
//! `SolidQueue::BlockedExecution`).

use std::time::Duration;

use jiff::SignedDuration;

use crate::schema::{WHERE_OPEN, ensure_table};
use nails::DateTime;
use nails::db::{Dialect, ToValue};
use nails::error::Result;
use nails::jobs::JobEnvelope;
use nails::record::{with_connection, write_transaction};

pub use nails::jobs::{ConcurrencyLimit, DEFAULT_CONCURRENCY_DURATION, OnConflict};

/// Normalized concurrency settings decoded from a [`JobEnvelope`] or database row.
/// Centralizes default limit (`1`) and [`DEFAULT_CONCURRENCY_DURATION`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ConcurrencyParams {
    pub limit: u32,
    pub duration: Duration,
    pub on_conflict: OnConflict,
}

impl ConcurrencyParams {
    pub(crate) fn from_envelope(env: &JobEnvelope) -> Self {
        Self {
            limit: env.concurrency_limit.unwrap_or(1).max(1),
            duration: Duration::from_secs(env.concurrency_duration_secs.unwrap_or(DEFAULT_CONCURRENCY_DURATION.as_secs()).max(1)),
            on_conflict: env.concurrency_on_conflict.unwrap_or_default(),
        }
    }

    pub(crate) fn from_db_parts(limit: Option<i64>, dur_secs: Option<i64>, on_conflict: Option<&str>) -> Self {
        Self {
            limit: limit.unwrap_or(1).max(1) as u32,
            duration: Duration::from_secs(dur_secs.unwrap_or(DEFAULT_CONCURRENCY_DURATION.as_secs() as i64).max(1) as u64),
            on_conflict: OnConflict::parse(on_conflict),
        }
    }

    pub(crate) fn blocked_until(self, now: DateTime) -> DateTime {
        now + duration_delta(self.duration)
    }
}

/// Outcome of attempting to acquire a concurrency slot for a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SlotResolution {
    /// Acquired slot on semaphore row `id`.
    Acquired(i64),
    /// All slots taken and `on_conflict == Block`; hold until `blocked_until`.
    Blocked(DateTime),
    /// All slots taken and `on_conflict == Discard`.
    Discard,
}

fn duration_delta(duration: Duration) -> SignedDuration {
    SignedDuration::try_from(duration).unwrap_or_else(|_| SignedDuration::try_from(DEFAULT_CONCURRENCY_DURATION).expect("default concurrency duration"))
}

/// Attempts to acquire a concurrency slot or decide `Blocked`/`Discard` inside the
/// caller's transaction (holding the Postgres `FOR UPDATE` row lock or SQLite
/// `BEGIN IMMEDIATE` write lock across the caller's job state update).
pub(crate) fn resolve_slot(key: &str, params: ConcurrencyParams, now: DateTime) -> Result<SlotResolution> {
    match acquire_semaphore(key, params.limit, params.duration)? {
        Some(id) => Ok(SlotResolution::Acquired(id)),
        None => match params.on_conflict {
            OnConflict::Discard => Ok(SlotResolution::Discard),
            OnConflict::Block => Ok(SlotResolution::Blocked(params.blocked_until(now))),
        },
    }
}

/// Attempts to acquire one concurrency slot for `key`, returning the acquired
/// semaphore row ID on success or `None` if all slots are taken.
///
/// Mirrors `SolidQueue::Semaphore::Proxy#wait`: checks availability without
/// deleting expired rows inline (reclamation is owned by [`maintain_concurrency`]).
pub(crate) fn acquire_semaphore(key: &str, limit: u32, duration: Duration) -> Result<Option<i64>> {
    ensure_table()?;
    let limit = i64::from(limit.max(1));
    let now = nails::now();
    let expires_at = now + duration_delta(duration);

    write_transaction(|| {
        with_connection(|c| {
            let lock = if c.dialect() == Dialect::Postgres { " FOR UPDATE" } else { "" };
            let rows = c.query(&format!("SELECT id, value FROM nails_job_semaphores WHERE key = ?{lock}"), &[key.to_value()])?;

            if let Some(row) = rows.first() {
                let id: i64 = row.get("id")?;
                let value: i64 = row.get("value")?;
                if value > 0 {
                    let updated = c.execute(
                        "UPDATE nails_job_semaphores SET value = value - 1, expires_at = ?, updated_at = ? WHERE id = ? AND value > 0",
                        &[expires_at.to_value(), now.to_value(), id.to_value()],
                    )?;
                    return Ok(if updated > 0 { Some(id) } else { None });
                }
                return Ok(None);
            }

            let initial_value = limit - 1;
            let inserted = c.query(
                "INSERT INTO nails_job_semaphores (key, value, expires_at, created_at, updated_at)
                 VALUES (?, ?, ?, ?, ?)
                 ON CONFLICT (key) DO NOTHING
                 RETURNING id",
                &[key.to_value(), initial_value.to_value(), expires_at.to_value(), now.to_value(), now.to_value()],
            )?;
            if let Some(row) = inserted.first() {
                return Ok(Some(row.get_index(0)?));
            }

            // Concurrent creator won the race; lock the row and decrement if limit > 1.
            let existing = c.query(&format!("SELECT id, value FROM nails_job_semaphores WHERE key = ?{lock}"), &[key.to_value()])?;
            if let Some(row) = existing.first() {
                let id: i64 = row.get("id")?;
                let value: i64 = row.get("value")?;
                if limit > 1 && value > 0 {
                    let updated = c.execute(
                        "UPDATE nails_job_semaphores SET value = value - 1, expires_at = ?, updated_at = ? WHERE id = ? AND value > 0",
                        &[expires_at.to_value(), now.to_value(), id.to_value()],
                    )?;
                    if updated > 0 {
                        return Ok(Some(id));
                    }
                }
            }
            Ok(None)
        })
    })
}

/// Releases one concurrency slot strictly against the semaphore row `semaphore_id`
/// that granted it (fenced by `id = ? AND value < limit`), matching
/// `SolidQueue::Semaphore::Proxy#signal`.
pub(crate) fn release_semaphore(semaphore_id: i64, limit: u32, duration: Duration) -> Result<bool> {
    let limit = i64::from(limit.max(1));
    let now = nails::now();
    let expires_at = now + duration_delta(duration);
    let updated = with_connection(|c| {
        c.execute(
            "UPDATE nails_job_semaphores
             SET value = value + 1, expires_at = ?, updated_at = ?
             WHERE id = ? AND value < ?",
            &[expires_at.to_value(), now.to_value(), semaphore_id.to_value(), limit.to_value()],
        )
    })?;
    Ok(updated > 0)
}

/// Promotes the highest-priority blocked job for `concurrency_key` to ready by
/// acquiring a semaphore slot and clearing `blocked_until`.
/// Mirrors `SolidQueue::BlockedExecution.release_one`.
pub(crate) fn unblock_one(concurrency_key: &str) -> Result<bool> {
    ensure_table()?;
    write_transaction(|| {
        let candidate: Option<(i64, ConcurrencyParams)> = with_connection(|c| {
            let lock = if c.dialect() == Dialect::Postgres { " FOR UPDATE SKIP LOCKED" } else { "" };
            let rows = c.query(
                &format!(
                    "SELECT id, concurrency_limit, concurrency_duration_secs, concurrency_on_conflict
                     FROM nails_jobs
                     WHERE concurrency_key = ?
                       AND blocked_until IS NOT NULL
                       AND {WHERE_OPEN}
                     ORDER BY priority ASC, id ASC
                     LIMIT 1{lock}"
                ),
                &[concurrency_key.to_value()],
            )?;
            let Some(r) = rows.first() else {
                return Ok(None);
            };
            let id: i64 = r.get("id")?;
            let limit: Option<i64> = r.get("concurrency_limit")?;
            let dur_secs: Option<i64> = r.get("concurrency_duration_secs")?;
            let on_conflict: Option<String> = r.get("concurrency_on_conflict")?;
            Ok(Some((id, ConcurrencyParams::from_db_parts(limit, dur_secs, on_conflict.as_deref()))))
        })?;

        let Some((job_id, params)) = candidate else {
            return Ok(false);
        };

        let Some(sem_id) = acquire_semaphore(concurrency_key, params.limit, params.duration)? else {
            return Ok(false);
        };

        let updated = with_connection(|c| {
            c.execute(
                "UPDATE nails_jobs SET blocked_until = NULL, semaphore_id = ? WHERE id = ? AND blocked_until IS NOT NULL",
                &[sem_id.to_value(), job_id.to_value()],
            )
        })?;
        if updated == 0 {
            let _ = release_semaphore(sem_id, params.limit, params.duration);
            return Ok(false);
        }
        Ok(true)
    })
}

/// Deletes expired semaphores and unblocks one blocked job per releasable key
/// whose `blocked_until` has expired (`SolidQueue::Dispatcher::Maintenance`
/// concurrency sweep). Returns the number of blocked jobs promoted to ready.
pub fn maintain_concurrency(batch_size: usize) -> Result<usize> {
    ensure_table()?;
    let limit = batch_size.max(1) as i64;
    let now = nails::now();

    // 1. Delete expired semaphores in chunks.
    loop {
        let deleted = with_connection(|c| {
            c.execute(
                "DELETE FROM nails_job_semaphores WHERE id IN (SELECT id FROM nails_job_semaphores WHERE expires_at < ? LIMIT ?)",
                &[now.to_value(), limit.to_value()],
            )
        })?;
        if deleted < batch_size.max(1) {
            break;
        }
    }

    // 2. Find distinct concurrency keys with expired blocked rows.
    let expired_keys: Vec<String> = with_connection(|c| {
        c.query(
            &format!(
                "SELECT DISTINCT concurrency_key
                 FROM nails_jobs
                 WHERE blocked_until IS NOT NULL
                   AND blocked_until < ?
                   AND {WHERE_OPEN}
                   AND concurrency_key IS NOT NULL
                 ORDER BY concurrency_key ASC
                 LIMIT ?"
            ),
            &[now.to_value(), limit.to_value()],
        )?
        .iter()
        .map(|r| r.get_index(0))
        .collect()
    })?;

    if expired_keys.is_empty() {
        return Ok(0);
    }

    // 3. Filter to keys whose semaphore is missing or has available slots (`value > 0`).
    let mut unblocked = 0usize;
    for key in expired_keys {
        let can_release = with_connection(|c| {
            let rows = c.query("SELECT value FROM nails_job_semaphores WHERE key = ?", &[key.to_value()])?;
            match rows.first() {
                None => Ok(true),
                Some(r) => {
                    let value: i64 = r.get("value")?;
                    Ok(value > 0)
                }
            }
        })?;
        if can_release && unblock_one(&key)? {
            unblocked += 1;
        }
    }
    Ok(unblocked)
}
