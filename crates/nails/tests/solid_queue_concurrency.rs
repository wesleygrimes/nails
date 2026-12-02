//! Solid Queue concurrency controls integration tests:
//! `limits_concurrency`, `OnConflict::Block | Discard`, semaphore ID fencing,
//! future-scheduled jobs, retry slot release, bulk sorted dispatch, and
//! `maintain_concurrency()`.

use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use nails::db::ToValue;
use nails::jobs::{
    Attempts, Backoff, ConcurrencyLimit, EnqueueStatus, Jobs, OnConflict, OnError, RetryPolicy, maintain_concurrency, perform_all_later, work_off,
};
use nails::prelude::*;
use nails::record::with_connection;
use nails::testing::{freeze_time, travel};
use serde::{Deserialize, Serialize};
use tempfile::TempDir;

static TEST_LOCK: Mutex<()> = Mutex::new(());
static TEST_DB: OnceLock<TempDir> = OnceLock::new();
static EVENTS: OnceLock<Mutex<Vec<String>>> = OnceLock::new();

fn lock_and_reset() -> std::sync::MutexGuard<'static, ()> {
    let guard = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    TEST_DB.get_or_init(|| {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("solid_queue_concurrency.sqlite3");
        nails::record::establish_connection(&db);
        let _ = work_off();
        tmp
    });
    let _ = with_connection(|c| {
        for table in ["nails_job_batch_executions", "nails_job_batches", "nails_job_semaphores", "nails_job_pauses", "nails_jobs"] {
            if c.table_exists(table)? {
                c.execute(&format!("DELETE FROM {table}"), &[])?;
            }
        }
        Ok(())
    });
    events().lock().unwrap().clear();
    guard
}

fn events() -> &'static Mutex<Vec<String>> {
    EVENTS.get_or_init(|| Mutex::new(Vec::new()))
}

fn push(ev: impl Into<String>) {
    events().lock().unwrap().push(ev.into());
}

fn take_events() -> Vec<String> {
    std::mem::take(&mut *events().lock().unwrap())
}

#[derive(Serialize, Deserialize)]
struct SerialJob {
    key: String,
    label: String,
    limit: u32,
    discard_on_conflict: bool,
    duration_secs: u64,
}

impl Job for SerialJob {
    fn concurrency(&self) -> Option<ConcurrencyLimit> {
        let conflict = if self.discard_on_conflict { OnConflict::Discard } else { OnConflict::Block };
        Some(ConcurrencyLimit::new(&self.key).limit(self.limit).duration(Duration::from_secs(self.duration_secs)).on_conflict(conflict))
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        push(format!("ran:{}", self.label));
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct RetryingLimitedJob {
    key: String,
    label: String,
    fail_once: bool,
}

impl Job for RetryingLimitedJob {
    fn concurrency(&self) -> Option<ConcurrencyLimit> {
        Some(ConcurrencyLimit::new(&self.key).limit(1).duration(Duration::from_secs(60)))
    }

    fn on_error(&self, _ctx: &JobCtx, _err: &Error) -> OnError {
        RetryPolicy::new(Backoff::Custom(Duration::from_secs(30)), Attempts::Max(3)).into_action()
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        push(format!("retry_job:{}:exec={}", self.label, ctx.executions));
        if self.fail_once && ctx.executions == 1 { Err(Error::Other("transient".into())) } else { Ok(()) }
    }
}

fn install_jobs() {
    let mut jobs = Jobs::default();
    jobs.register::<SerialJob>().register::<RetryingLimitedJob>();
    nails::jobs::install(jobs);
}

#[test]
fn block_conflict_enforces_limit_and_unblocks_in_priority_order() {
    let _g = lock_and_reset();
    install_jobs();

    freeze_time(|| {
        // Limit = 1: first acquires semaphore, next two block.
        let j1 = SerialJob { key: "acct:1".into(), label: "first".into(), limit: 1, discard_on_conflict: false, duration_secs: 60 }
            .set()
            .priority(5)
            .perform_later()
            .unwrap();
        let j2 = SerialJob { key: "acct:1".into(), label: "low_prio".into(), limit: 1, discard_on_conflict: false, duration_secs: 60 }
            .set()
            .priority(10)
            .perform_later()
            .unwrap();
        let j3 = SerialJob { key: "acct:1".into(), label: "high_prio".into(), limit: 1, discard_on_conflict: false, duration_secs: 60 }
            .set()
            .priority(-5)
            .perform_later()
            .unwrap();
        assert!(j1.is_enqueued() && j2.is_enqueued() && j3.is_enqueued());

        let blocked_count: i64 = with_connection(|c| c.query_row("SELECT COUNT(*) FROM nails_jobs WHERE blocked_until IS NOT NULL", &[])).unwrap();
        assert_eq!(blocked_count, 2, "2 of 3 jobs must be blocked under limit=1");

        // work_off runs first, which releases & unblocks high_prio (-5), which then unblocks low_prio (10).
        assert_eq!(work_off().unwrap(), 3);
        assert_eq!(take_events(), vec!["ran:first", "ran:high_prio", "ran:low_prio"]);

        // Limit = 2: first two acquire slots immediately, third blocks.
        for label in ["a", "b", "c"] {
            SerialJob { key: "acct:2".into(), label: label.into(), limit: 2, discard_on_conflict: false, duration_secs: 60 }.perform_later().unwrap();
        }
        let blocked_l2: i64 = with_connection(|c| c.query_row("SELECT COUNT(*) FROM nails_jobs WHERE blocked_until IS NOT NULL", &[])).unwrap();
        assert_eq!(blocked_l2, 1, "only 3rd job should block when limit=2");
        assert_eq!(work_off().unwrap(), 3);
        assert_eq!(take_events(), vec!["ran:a", "ran:b", "ran:c"]);
    });
}

#[test]
fn discard_conflict_drops_duplicate_without_inserting_row() {
    let _g = lock_and_reset();
    install_jobs();

    freeze_time(|| {
        let j1 = SerialJob { key: "dedup".into(), label: "winner".into(), limit: 1, discard_on_conflict: true, duration_secs: 60 }.perform_later().unwrap();
        let j2 = SerialJob { key: "dedup".into(), label: "loser".into(), limit: 1, discard_on_conflict: true, duration_secs: 60 }.perform_later().unwrap();
        assert!(j1.is_enqueued());
        assert!(j2.is_discarded());
        assert_eq!(j2.status, EnqueueStatus::Discarded);

        let total_rows: i64 = with_connection(|c| c.query_row("SELECT COUNT(*) FROM nails_jobs", &[])).unwrap();
        assert_eq!(total_rows, 1);

        assert_eq!(work_off().unwrap(), 1);
        assert_eq!(take_events(), vec!["ran:winner"]);
    });
}

#[test]
fn semaphore_expiry_and_id_fencing_prevents_over_increment() {
    let _g = lock_and_reset();
    install_jobs();

    freeze_time(|| {
        // Enqueue 1st job (gets semaphore S1) and 2nd job (blocks with blocked_until = now + 10s).
        let j1_id: i64 = SerialJob { key: "fence".into(), label: "j1".into(), limit: 1, discard_on_conflict: false, duration_secs: 10 }
            .perform_later()
            .unwrap()
            .provider_job_id()
            .unwrap()
            .parse()
            .unwrap();
        let j2_id: i64 = SerialJob { key: "fence".into(), label: "j2".into(), limit: 1, discard_on_conflict: false, duration_secs: 10 }
            .perform_later()
            .unwrap()
            .provider_job_id()
            .unwrap()
            .parse()
            .unwrap();

        let s1: i64 = with_connection(|c| c.query_row("SELECT semaphore_id FROM nails_jobs WHERE id = ?", &[j1_id.to_value()])).unwrap();

        // Travel past 10s TTL and run maintenance: S1 expires & is deleted, j2 acquires new semaphore S2.
        travel(Duration::from_secs(15), || {
            assert_eq!(maintain_concurrency(100).unwrap(), 1);
            let s2: i64 = with_connection(|c| c.query_row("SELECT semaphore_id FROM nails_jobs WHERE id = ?", &[j2_id.to_value()])).unwrap();
            assert_ne!(s1, s2, "j2 must hold a fresh semaphore row after S1 expired");

            // Now run j1 (whose semaphore_id is the deleted S1): releasing S1 must NOT increment S2!
            let sem_val_before: i64 = with_connection(|c| c.query_row("SELECT value FROM nails_job_semaphores WHERE id = ?", &[s2.to_value()])).unwrap();
            assert_eq!(sem_val_before, 0);

            // Simulate only j1 finishing by temporarily marking j2 scheduled in future.
            let future = nails::now() + chrono::TimeDelta::seconds(300);
            with_connection(|c| c.execute("UPDATE nails_jobs SET scheduled_at = ? WHERE id = ?", &[future.to_value(), j2_id.to_value()])).unwrap();
            assert_eq!(work_off().unwrap(), 1);
            assert_eq!(take_events(), vec!["ran:j1"]);

            let sem_val_after: i64 = with_connection(|c| c.query_row("SELECT value FROM nails_job_semaphores WHERE id = ?", &[s2.to_value()])).unwrap();
            assert_eq!(sem_val_after, 0, "finishing stale S1 job must never increment newer semaphore S2");
        });
    });
}

#[test]
fn future_scheduled_and_retrying_jobs_manage_semaphore_slots_cleanly() {
    let _g = lock_and_reset();
    install_jobs();

    freeze_time(|| {
        // 1. Future-scheduled job holds NO semaphore while waiting.
        SerialJob { key: "sched".into(), label: "later".into(), limit: 1, discard_on_conflict: false, duration_secs: 60 }
            .set()
            .wait(Duration::from_secs(30))
            .perform_later()
            .unwrap();
        let sem_count: i64 = with_connection(|c| c.query_row("SELECT COUNT(*) FROM nails_job_semaphores", &[])).unwrap();
        assert_eq!(sem_count, 0, "future-scheduled job must not acquire semaphore early");

        // An immediate job for the same key acquires the slot right away.
        SerialJob { key: "sched".into(), label: "now".into(), limit: 1, discard_on_conflict: false, duration_secs: 60 }.perform_later().unwrap();
        assert_eq!(work_off().unwrap(), 1);
        assert_eq!(take_events(), vec!["ran:now"]);

        // Once 30s passes, the future-scheduled job acquires the slot on claim and runs.
        travel(Duration::from_secs(31), || {
            assert_eq!(work_off().unwrap(), 1);
        });
        assert_eq!(take_events(), vec!["ran:later"]);

        // 2. Retrying job releases its semaphore slot on reschedule, unblocking the waiting job.
        RetryingLimitedJob { key: "retry_k".into(), label: "flaky".into(), fail_once: true }.perform_later().unwrap();
        RetryingLimitedJob { key: "retry_k".into(), label: "waiting".into(), fail_once: false }.perform_later().unwrap();

        // work_off runs flaky (fails & reschedules +30s, releasing slot -> unblocks waiting -> runs waiting!).
        assert_eq!(work_off().unwrap(), 2);
        assert_eq!(take_events(), vec!["retry_job:flaky:exec=1", "retry_job:waiting:exec=1"]);

        // After 31s, flaky re-acquires the slot and succeeds on attempt 2.
        travel(Duration::from_secs(31), || {
            assert_eq!(work_off().unwrap(), 1);
        });
        assert_eq!(take_events(), vec!["retry_job:flaky:exec=2"]);
    });
}

#[test]
fn perform_all_later_respects_concurrency_limits_and_discard() {
    let _g = lock_and_reset();
    install_jobs();

    freeze_time(|| {
        let batch = vec![
            SerialJob { key: "bulk_b".into(), label: "b1".into(), limit: 1, discard_on_conflict: false, duration_secs: 60 }.into_pending().unwrap(),
            SerialJob { key: "bulk_a".into(), label: "a1".into(), limit: 1, discard_on_conflict: true, duration_secs: 60 }.into_pending().unwrap(),
            SerialJob { key: "bulk_a".into(), label: "a2_drop".into(), limit: 1, discard_on_conflict: true, duration_secs: 60 }.into_pending().unwrap(),
            SerialJob { key: "bulk_b".into(), label: "b2_block".into(), limit: 1, discard_on_conflict: false, duration_secs: 60 }.into_pending().unwrap(),
        ];
        let outcomes = perform_all_later(batch).unwrap();
        assert!(outcomes[0].is_enqueued());
        assert!(outcomes[1].is_enqueued());
        assert!(outcomes[2].is_discarded());
        assert!(outcomes[3].is_enqueued());

        assert_eq!(work_off().unwrap(), 3);
        let ran = take_events();
        assert_eq!(ran.len(), 3);
        assert!(ran.contains(&"ran:b1".to_string()));
        assert!(ran.contains(&"ran:a1".to_string()));
        assert!(ran.contains(&"ran:b2_block".to_string()));
        assert!(!ran.contains(&"ran:a2_drop".to_string()));
    });
}
