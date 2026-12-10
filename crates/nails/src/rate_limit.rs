//! The store behind `Ctx::rate_limit`: hit counts are rows in the
//! `nails_rate_limits` table, so every worker thread and process shares
//! them, where Rails would use its cache store.

use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use jiff::SignedDuration;

use crate::DateTime;
use crate::db::{Dialect, ToValue};
use crate::error::Result;
use crate::record::with_connection;

thread_local! {
    // Per connection (connections are per thread): has the table been ensured?
    static TABLE_READY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(crate) fn ensure_table() -> Result<()> {
    if TABLE_READY.get() {
        return Ok(());
    }
    with_connection(|c| {
        let timestamp = match c.dialect() {
            Dialect::Sqlite => "datetime(6)",
            Dialect::Postgres => "timestamp(6)",
        };
        c.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS nails_rate_limits (
                key varchar PRIMARY KEY NOT NULL,
                count integer NOT NULL,
                expires_at {timestamp} NOT NULL
            )"
        ))
    })?;
    TABLE_READY.set(true);
    Ok(())
}

/// Counts a hit on `key` and returns the hits so far in its window. A window
/// opens on the first hit and lasts `within`; an expired one starts over.
pub fn hit(key: &str, within: Duration) -> Result<i64> {
    ensure_table()?;
    let now = crate::now();
    let expires_at = now + SignedDuration::try_from(within).unwrap_or_default();
    prune(now)?;
    with_connection(|c| {
        c.query_row(
            "INSERT INTO nails_rate_limits (key, count, expires_at) VALUES (?, 1, ?)
             ON CONFLICT (key) DO UPDATE SET
               count = CASE WHEN nails_rate_limits.expires_at <= ? THEN 1 ELSE nails_rate_limits.count + 1 END,
               expires_at = CASE WHEN nails_rate_limits.expires_at <= ? THEN excluded.expires_at ELSE nails_rate_limits.expires_at END
             RETURNING count",
            &[key.to_value(), expires_at.to_value(), now.to_value(), now.to_value()],
        )
    })
}

/// Deletes expired windows, at most once a minute per process.
fn prune(now: DateTime) -> Result<()> {
    static LAST: AtomicI64 = AtomicI64::new(0);
    let secs = jiff::tz::Offset::UTC.to_timestamp(now).map_or(0, jiff::Timestamp::as_second);
    let last = LAST.load(Ordering::Relaxed);
    if secs - last < 60 || LAST.compare_exchange(last, secs, Ordering::Relaxed, Ordering::Relaxed).is_err() {
        return Ok(());
    }
    with_connection(|c| c.execute("DELETE FROM nails_rate_limits WHERE expires_at <= ?", &[now.to_value()])).map(drop)
}
