//! Pure-leaf schema management, shared SQL job-state predicates, and row-to-envelope
//! decoding for `nails_jobs` and Solid Queue coordination tables.

use std::collections::BTreeMap;

use crate::batch;
use crate::concurrency::OnConflict;
use nails::DateTime;
use nails::db::{Connection, Dialect, Row, ToValue, Value};
use nails::error::Result;
use nails::jobs::backend::TestJobFilter;
use nails::jobs::{ContinuationState, JobEnvelope};
use nails::record::with_connection;

/// Column projection matching [`row_to_envelope`] (shared by worker claiming and test helpers).
pub(crate) const JOB_ENVELOPE_COLUMNS: &str = "id, job_id, queue, priority, class_name, arguments, attempts, claim_generation, reclaims, \
    exception_executions, continuation, resumptions, metadata, \
    concurrency_key, concurrency_limit, concurrency_duration_secs, concurrency_on_conflict, \
    semaphore_id, batch_id, callback_batch_id, locale, scheduled_at, created_at";

/// Shared SQL predicates defining mutually exclusive open job states.
/// Ranking matches [`crate::ops::JobState`]:
/// `Finished` > `Failed` > `Claimed` > `Blocked` > `Scheduled` > `Ready`.
pub(crate) const WHERE_OPEN: &str = "finished_at IS NULL AND failed_at IS NULL";
pub(crate) const WHERE_UNBLOCKED_OPEN: &str = "finished_at IS NULL AND failed_at IS NULL AND blocked_until IS NULL";
pub(crate) const WHERE_READY: &str = "finished_at IS NULL AND failed_at IS NULL AND claimed_at IS NULL AND blocked_until IS NULL AND scheduled_at <= ?";
pub(crate) const WHERE_SCHEDULED: &str = "finished_at IS NULL AND failed_at IS NULL AND claimed_at IS NULL AND blocked_until IS NULL AND scheduled_at > ?";
pub(crate) const WHERE_BLOCKED: &str = "finished_at IS NULL AND failed_at IS NULL AND claimed_at IS NULL AND blocked_until IS NOT NULL";
pub(crate) const WHERE_CLAIMED: &str = "finished_at IS NULL AND failed_at IS NULL AND claimed_at IS NOT NULL";

thread_local! {
    static TABLE_READY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Ensures `nails_jobs`, its `v3` partial indexes, and all 7 Solid Queue coordination
/// tables exist. Checks catalog metadata first so steady-state threads never issue DDL
/// or acquire Postgres schema locks, and caches readiness only outside transactions.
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
                    locale varchar,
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
            ("locale", "varchar"),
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
    if !nails::record::has_open_transaction() {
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

/// Decodes a `nails_jobs` row projected with [`JOB_ENVELOPE_COLUMNS`] into a [`JobEnvelope`].
pub(crate) fn row_to_envelope(r: &Row) -> Result<JobEnvelope> {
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
    let locale: Option<String> = r.get("locale").unwrap_or(None);

    let mut envelope = JobEnvelope {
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
        extensions: BTreeMap::new(),
        locale,
    };
    if let Some(bid) = batch_id {
        batch::set_envelope_batch_id(&mut envelope, bid);
    }
    if let Some(cbid) = callback_batch_id {
        batch::set_envelope_callback_batch_id(&mut envelope, cbid);
    }
    Ok(envelope)
}

/// Returns the current highest `nails_jobs.id` (or `0` if empty/missing).
pub(crate) fn max_job_id() -> i64 {
    with_connection(|c| {
        if !c.table_exists("nails_jobs")? {
            return Ok(0);
        }
        c.query_row("SELECT COALESCE(MAX(id), 0) FROM nails_jobs", &[])
    })
    .unwrap_or(0)
}

/// Loads all open (`finished_at IS NULL AND failed_at IS NULL`) envelopes matching `filter`.
pub(crate) fn select_open_envelopes_matching(filter: &TestJobFilter) -> Result<Vec<JobEnvelope>> {
    with_connection(|c| {
        if !c.table_exists("nails_jobs")? {
            return Ok(vec![]);
        }
        let mut sql = format!("SELECT {JOB_ENVELOPE_COLUMNS} FROM nails_jobs WHERE {WHERE_OPEN}");
        let mut binds: Vec<Value> = Vec::new();
        if !filter.only_classes.is_empty() {
            let marks = vec!["?"; filter.only_classes.len()].join(", ");
            sql.push_str(&format!(" AND class_name IN ({marks})"));
            for name in &filter.only_classes {
                binds.push(name.to_value());
            }
        }
        if !filter.except_classes.is_empty() {
            let marks = vec!["?"; filter.except_classes.len()].join(", ");
            sql.push_str(&format!(" AND class_name NOT IN ({marks})"));
            for name in &filter.except_classes {
                binds.push(name.to_value());
            }
        }
        if !filter.queues.is_empty() {
            let marks = vec!["?"; filter.queues.len()].join(", ");
            sql.push_str(&format!(" AND queue IN ({marks})"));
            for queue in &filter.queues {
                binds.push(queue.to_value());
            }
        }
        if let Some(at) = filter.due_before {
            sql.push_str(" AND scheduled_at <= ?");
            binds.push(at.to_value());
        }
        sql.push_str(" ORDER BY id");
        c.query(&sql, &binds)?.iter().map(row_to_envelope).collect()
    })
}

/// Loads all `nails_jobs` envelopes inserted after `after_id`, optionally filtered by `class_name`.
pub(crate) fn select_enqueued_envelopes_after(after_id: i64, class_name: Option<&str>) -> Result<Vec<JobEnvelope>> {
    with_connection(|c| {
        if !c.table_exists("nails_jobs")? {
            return Ok(vec![]);
        }
        let rows = if let Some(name) = class_name {
            let sql = format!("SELECT {JOB_ENVELOPE_COLUMNS} FROM nails_jobs WHERE id > ? AND class_name = ? ORDER BY id");
            c.query(&sql, &[after_id.to_value(), name.to_value()])?
        } else {
            let sql = format!("SELECT {JOB_ENVELOPE_COLUMNS} FROM nails_jobs WHERE id > ? ORDER BY id");
            c.query(&sql, &[after_id.to_value()])?
        };
        rows.iter().map(row_to_envelope).collect()
    })
}

/// Returns the most recent terminal `last_error` from `nails_jobs`.
pub(crate) fn last_failed_error() -> Option<String> {
    with_connection(|c| {
        if !c.table_exists("nails_jobs")? {
            return Ok(None);
        }
        let rows = c.query("SELECT last_error FROM nails_jobs WHERE failed_at IS NOT NULL ORDER BY id DESC LIMIT 1", &[])?;
        match rows.first() {
            Some(r) => r.get_index(0),
            None => Ok(None),
        }
    })
    .ok()
    .flatten()
}
