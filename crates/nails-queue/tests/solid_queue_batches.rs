//! Solid Queue tracked batch integration tests:
//! `Batch::builder`, `on_finish` / `on_success` / `on_failure`, `callback_batch_id`,
//! empty batches, `batch.add` & `AlreadyFinished`, retries inside batches,
//! `Batch::sweep_stalled`, and `Batch::clear_finished`.

use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use nails::db::ToValue;
use nails::jobs::{Attempts, Backoff, EnqueueAfterCommit, Jobs, OnError, RetryPolicy, perform_all_later};
use nails::prelude::*;
use nails::record::with_connection;
use nails::testing::{freeze_time, travel};
use nails_queue::prelude::*;
use nails_queue::{BatchAlreadyFinished, work_off};
use serde::{Deserialize, Serialize};
use tempfile::TempDir;

static TEST_LOCK: Mutex<()> = Mutex::new(());
static TEST_DB: OnceLock<TempDir> = OnceLock::new();
static EVENTS: OnceLock<Mutex<Vec<String>>> = OnceLock::new();

fn lock_and_reset() -> std::sync::MutexGuard<'static, ()> {
    let guard = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    TEST_DB.get_or_init(|| {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("solid_queue_batches.sqlite3");
        nails::record::establish_connection(&db);
        let _ = work_off();
        tmp
    });
    let _ = with_connection(|c| {
        for table in ["nails_job_batch_executions", "nails_job_batches", "nails_job_semaphores", "nails_jobs"] {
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
struct BatchWorkerJob {
    label: String,
    fail: bool,
    retry_once: bool,
}

impl Job for BatchWorkerJob {
    fn on_error(&self, _ctx: &JobCtx, _err: &Error) -> OnError {
        if self.retry_once { RetryPolicy::new(Backoff::Custom(Duration::from_secs(10)), Attempts::Max(3)).into_action() } else { OnError::Fail }
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        // Clearing user metadata must never clobber backend-owned batch correlation.
        ctx.metadata.clear();
        push(format!("work:{}:batch={:?}:exec={}", self.label, ctx.batch_id(), ctx.executions));
        if self.retry_once && ctx.executions == 1 {
            return Err(Error::Other("retry once".into()));
        }
        if self.fail {
            return Err(Error::Other("terminal batch child failure".into()));
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct BatchCallbackJob {
    kind: String,
}

impl Job for BatchCallbackJob {
    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        let batch = Batch::for_ctx(ctx)?.expect("Batch::for_ctx must resolve callback batch");
        assert_eq!(ctx.batch()?.map(|b| b.id), Some(batch.id));
        assert!(ctx.batch_id().is_none(), "callback job must never belong to the batch itself");
        assert_eq!(ctx.callback_batch_id(), Some(batch.id));
        push(format!("cb:{}:status={:?}:meta_kind={}", self.kind, batch.status(), batch.metadata["kind"].as_str().unwrap_or("")));
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct DeferredBatchJob {
    label: String,
}

impl Job for DeferredBatchJob {
    fn enqueue_after_transaction_commit() -> EnqueueAfterCommit {
        EnqueueAfterCommit::Always
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        push(format!("deferred:{}:batch={:?}", self.label, ctx.batch_id()));
        Ok(())
    }
}

fn install_jobs() {
    let mut jobs = Jobs::default();
    nails_queue::install(&mut jobs);
    jobs.register::<BatchWorkerJob>().register::<BatchCallbackJob>().register::<DeferredBatchJob>();
    nails::jobs::install(jobs);
}

#[test]
fn batch_tracks_progress_and_fires_on_success_and_on_finish() {
    let _g = lock_and_reset();
    install_jobs();

    freeze_time(|| {
        let batch = Batch::builder()
            .description("Render wraps")
            .metadata(serde_json::json!({ "kind": "wrap_generation", "owner_id": 42 }))
            .on_success(BatchCallbackJob { kind: "success".into() })
            .unwrap()
            .on_failure(BatchCallbackJob { kind: "failure".into() })
            .unwrap()
            .on_finish(BatchCallbackJob { kind: "finish".into() })
            .unwrap()
            .enqueue(|_b| {
                BatchWorkerJob { label: "a".into(), fail: false, retry_once: false }.perform_later()?;
                perform_all_later([
                    BatchWorkerJob { label: "b".into(), fail: false, retry_once: false }.into_pending()?,
                    BatchWorkerJob { label: "c".into(), fail: false, retry_once: false }.into_pending()?,
                ])?;
                Ok(())
            })
            .unwrap();

        assert_eq!(batch.status(), BatchStatus::Enqueued);
        let prog = batch.progress().unwrap();
        assert_eq!((prog.total, prog.pending, prog.completed, prog.failed), (3, 3, 0, 0));

        // Run all 3 child jobs + the 2 callback jobs (on_success + on_finish).
        assert_eq!(work_off().unwrap(), 5);

        let done = batch.reload().unwrap();
        assert_eq!(done.status(), BatchStatus::Completed);
        assert!(done.is_succeeded());
        assert_eq!(done.progress_percentage().unwrap(), 100.0);
        let done_prog = done.progress().unwrap();
        assert_eq!((done_prog.total, done_prog.completed, done_prog.failed, done_prog.pending), (3, 3, 0, 0));

        let ev = take_events();
        assert!(ev.contains(&"cb:success:status=Completed:meta_kind=wrap_generation".to_string()), "ev={ev:?}");
        assert!(ev.contains(&"cb:finish:status=Completed:meta_kind=wrap_generation".to_string()), "ev={ev:?}");
        assert!(!ev.iter().any(|e| e.starts_with("cb:failure")), "on_failure must not run on succeeded batch");

        // Adding to a finished batch fails with BatchAlreadyFinished.
        let err = done
            .add(|_| {
                BatchWorkerJob { label: "late".into(), fail: false, retry_once: false }.perform_later()?;
                Ok(())
            })
            .unwrap_err();
        assert!(err.is::<BatchAlreadyFinished>(), "got: {err:?}");
    });
}

#[test]
fn failed_child_fires_on_failure_and_on_finish_while_retries_keep_batch_open() {
    let _g = lock_and_reset();
    install_jobs();

    freeze_time(|| {
        let batch = Batch::builder()
            .metadata(serde_json::json!({ "kind": "mixed" }))
            .on_success(BatchCallbackJob { kind: "success".into() })
            .unwrap()
            .on_failure(BatchCallbackJob { kind: "failure".into() })
            .unwrap()
            .on_finish(BatchCallbackJob { kind: "finish".into() })
            .unwrap()
            .enqueue(|_| {
                BatchWorkerJob { label: "retry_ok".into(), fail: false, retry_once: true }.perform_later()?;
                BatchWorkerJob { label: "hard_fail".into(), fail: true, retry_once: false }.perform_later()?;
                Ok(())
            })
            .unwrap();

        // First work_off: retry_ok reschedules (+10s) and hard_fail fails terminally.
        // Batch must STILL be Enqueued (pending=1) because retry_ok is not resolved yet!
        assert_eq!(work_off().unwrap(), 2);
        let mid = batch.reload().unwrap();
        assert_eq!(mid.status(), BatchStatus::Enqueued);
        let mid_prog = mid.progress().unwrap();
        assert_eq!((mid_prog.total, mid_prog.pending, mid_prog.failed, mid_prog.completed), (2, 1, 1, 0));

        // Advance time 11s: retry_ok finishes on attempt 2 -> batch finalizes as Failed -> on_failure + on_finish run.
        travel(Duration::from_secs(11), || {
            assert_eq!(work_off().unwrap(), 3);
        });

        let done = batch.reload().unwrap();
        assert_eq!(done.status(), BatchStatus::Failed);
        assert!(done.is_failed());
        let done_prog = done.progress().unwrap();
        assert_eq!((done_prog.total, done_prog.completed, done_prog.failed, done_prog.pending), (2, 1, 1, 0));

        let ev = take_events();
        assert!(ev.contains(&"cb:failure:status=Failed:meta_kind=mixed".to_string()), "ev={ev:?}");
        assert!(ev.contains(&"cb:finish:status=Failed:meta_kind=mixed".to_string()), "ev={ev:?}");
        assert!(!ev.iter().any(|e| e.starts_with("cb:success")));
    });
}

#[test]
fn empty_batch_finishes_immediately_and_sweeper_plus_cleanup_work() {
    let _g = lock_and_reset();
    install_jobs();

    freeze_time(|| {
        // 1. Empty batch finishes immediately on enqueue and enqueues callbacks.
        let empty = Batch::builder()
            .metadata(serde_json::json!({ "kind": "empty" }))
            .on_success(BatchCallbackJob { kind: "success".into() })
            .unwrap()
            .on_finish(BatchCallbackJob { kind: "finish".into() })
            .unwrap()
            .enqueue(|_| Ok(()))
            .unwrap();
        assert_eq!(empty.status(), BatchStatus::Completed);
        assert_eq!(work_off().unwrap(), 2);
        assert_eq!(take_events(), vec!["cb:success:status=Completed:meta_kind=empty", "cb:finish:status=Completed:meta_kind=empty"]);

        // 2. sweep_stalled repairs a batch that crashed before setting enqueued_at.
        let now = nails::now();
        let old = now - chrono::TimeDelta::minutes(10);
        let stalled_id: i64 = with_connection(|c| {
            c.query_row(
                "INSERT INTO nails_job_batches (active_job_batch_id, description, metadata, created_at, updated_at)
                 VALUES ('stalled-uid', 'crashed before start', '{}', ?, ?) RETURNING id",
                &[old.to_value(), old.to_value()],
            )
        })
        .unwrap();
        let swept = Batch::sweep_stalled(Duration::from_secs(300), 100).unwrap();
        assert_eq!(swept.started_batches, 1);
        assert_eq!(Batch::find(stalled_id).unwrap().unwrap().status(), BatchStatus::Completed);

        // 3. clear_finished deletes old succeeded batches after retention window.
        travel(Duration::from_secs(2 * 86_400), || {
            let cleared = Batch::clear_finished(Duration::from_secs(86_400), 100).unwrap();
            assert_eq!(cleared, 2);
        });
    });
}

#[test]
fn after_commit_jobs_inside_batch_preserve_batch_id() {
    let _g = lock_and_reset();
    install_jobs();

    freeze_time(|| {
        let batch = Batch::builder()
            .metadata(serde_json::json!({ "kind": "after_commit" }))
            .on_finish(BatchCallbackJob { kind: "finish".into() })
            .unwrap()
            .enqueue(|_| {
                DeferredBatchJob { label: "d1".into() }.perform_later()?;
                Ok(())
            })
            .unwrap();

        assert_eq!(batch.status(), BatchStatus::Enqueued);
        let prog = batch.progress().unwrap();
        assert_eq!((prog.total, prog.pending), (1, 1));

        assert_eq!(work_off().unwrap(), 2);
        let done = batch.reload().unwrap();
        assert_eq!(done.status(), BatchStatus::Completed);
        let ev = take_events();
        assert_eq!(ev, vec![format!("deferred:d1:batch=Some({})", batch.id), "cb:finish:status=Completed:meta_kind=after_commit".to_string()]);
    });
}
