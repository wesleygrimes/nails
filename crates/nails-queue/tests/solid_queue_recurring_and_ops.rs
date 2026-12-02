//! Solid Queue recurring schedules, multi-pool `config/queue.yml` supervisor,
//! wildcard + pause `QueueSelector`, `Jobs::on_terminal_failure`, and ops APIs.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use chrono::NaiveDate;
use nails::db::ToValue;
use nails::jobs::{Attempts, Backoff, ConcurrencyLimit, EnqueueAfterCommit, Jobs, OnConflict, OnError, RetryPolicy};
use nails::prelude::*;
use nails::record::with_connection;
use nails::testing::{freeze_time, travel, travel_to};
use nails_queue::{
    Batch, BatchStatus, JobQuery, JobState, Queue, RecurringTaskConfig, RetryOutcome, SupervisorConfig, cancel_job, clear_failed_before, clear_finished_before,
    create_dynamic_task, delete_dynamic_task, discard_failed, enqueue_recurring_task, list_jobs, list_processes, list_recurring_tasks, load_recurring_config,
    prune_dead_processes, queue_stats, retry_all_failed, retry_failed, spawn_supervisor, sync_static_tasks, tick_recurring_tasks, work_off,
};
use serde::{Deserialize, Serialize};
use tempfile::TempDir;

static TEST_LOCK: Mutex<()> = Mutex::new(());
static TEST_DB: OnceLock<TempDir> = OnceLock::new();
static EVENTS: OnceLock<Mutex<Vec<String>>> = OnceLock::new();
static TERMINAL_FAILURES: OnceLock<Mutex<Vec<String>>> = OnceLock::new();
static CMD_HITS: AtomicUsize = AtomicUsize::new(0);

fn lock_and_reset() -> std::sync::MutexGuard<'static, ()> {
    let guard = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    TEST_DB.get_or_init(|| {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("solid_queue_recurring_ops.sqlite3");
        nails::record::establish_connection(&db);
        let _ = work_off();
        tmp
    });
    let _ = with_connection(|c| {
        for table in [
            "nails_job_recurring_executions",
            "nails_job_recurring_tasks",
            "nails_job_batch_executions",
            "nails_job_batches",
            "nails_job_semaphores",
            "nails_job_pauses",
            "nails_job_processes",
            "nails_jobs",
        ] {
            if c.table_exists(table)? {
                c.execute(&format!("DELETE FROM {table}"), &[])?;
            }
        }
        Ok(())
    });
    events().lock().unwrap().clear();
    terminal_failures().lock().unwrap().clear();
    CMD_HITS.store(0, Ordering::SeqCst);
    guard
}

fn events() -> &'static Mutex<Vec<String>> {
    EVENTS.get_or_init(|| Mutex::new(Vec::new()))
}

fn terminal_failures() -> &'static Mutex<Vec<String>> {
    TERMINAL_FAILURES.get_or_init(|| Mutex::new(Vec::new()))
}

fn push(ev: impl Into<String>) {
    events().lock().unwrap().push(ev.into());
}

fn take_events() -> Vec<String> {
    std::mem::take(&mut *events().lock().unwrap())
}

fn take_terminal_failures() -> Vec<String> {
    std::mem::take(&mut *terminal_failures().lock().unwrap())
}

#[derive(Serialize, Deserialize)]
struct MaintenanceJob {
    #[serde(default)]
    tag: String,
}

impl Job for MaintenanceJob {
    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        push(format!("maint:{}:q={}:p={}", self.tag, ctx.queue_name, ctx.priority));
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct UnitRecurringJob;

impl Job for UnitRecurringJob {
    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        push("unit_recurring");
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct OpsTestJob {
    label: String,
    mode: String,
    #[serde(default)]
    lock_key: Option<String>,
}

impl Job for OpsTestJob {
    fn concurrency(&self) -> Option<ConcurrencyLimit> {
        self.lock_key.as_ref().map(|k| ConcurrencyLimit::new(k).limit(1).duration(Duration::from_secs(60)))
    }

    fn on_error(&self, _ctx: &JobCtx, _err: &Error) -> OnError {
        match self.mode.as_str() {
            "retry_exhaust" => RetryPolicy::new(Backoff::Custom(Duration::from_secs(5)), Attempts::Max(2)).into_action(),
            "discard" => OnError::Discard,
            _ => OnError::Fail,
        }
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        push(format!("ops:{}:exec={}", self.label, ctx.executions));
        match self.mode.as_str() {
            "ok" => Ok(()),
            "retry_exhaust" | "fail" | "discard" => Err(Error::Other(format!("err:{}", self.label))),
            "fail_once_then_ok" => {
                // Fails when first run; manual retry resets attempts -> succeeds if metadata flag is set!
                if ctx.metadata.get("allow_pass").map(String::as_str) == Some("1") { Ok(()) } else { Err(Error::Other("needs fix".into())) }
            }
            _ => Ok(()),
        }
    }
}

#[derive(Serialize, Deserialize)]
struct DeferredRecurringJob {
    tag: String,
}

impl Job for DeferredRecurringJob {
    fn enqueue_after_transaction_commit() -> EnqueueAfterCommit {
        EnqueueAfterCommit::Always
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        push(format!("deferred_rec:{}", self.tag));
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct DiscardConflictJob {
    key: String,
    fail: bool,
}

impl Job for DiscardConflictJob {
    fn concurrency(&self) -> Option<ConcurrencyLimit> {
        Some(ConcurrencyLimit::new(&self.key).limit(1).on_conflict(OnConflict::Discard))
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        if self.fail { Err(Error::Other("boom".into())) } else { Ok(()) }
    }
}

fn install_jobs() {
    let mut jobs = Jobs::default();
    nails_queue::install_with(&mut jobs, |q| {
        q.register_command("warm_catalog", |_ctx| {
            CMD_HITS.fetch_add(1, Ordering::SeqCst);
            push("cmd:warm_catalog");
            Ok(())
        });
        Ok(())
    })
    .unwrap();
    jobs.register::<MaintenanceJob>()
        .register::<UnitRecurringJob>()
        .register::<DeferredRecurringJob>()
        .register::<DiscardConflictJob>()
        .register::<OpsTestJob>()
        .on_terminal_failure(|ctx, err| {
            terminal_failures().lock().unwrap().push(format!("{}:{}", ctx.job_class, err));
        });
    nails::jobs::install(jobs);
}

#[test]
fn recurring_yml_anchors_dedupe_dynamic_tasks_and_commands() {
    let _g = lock_and_reset();
    // Eager timezone validation on QueueConfig rejects invalid zones immediately.
    let mut bad_cfg = nails_queue::QueueConfig::new();
    assert!(bad_cfg.time_zone("Not/A_Real_Zone").is_err());
    assert!(bad_cfg.time_zone("America/Toronto").is_ok());

    install_jobs();

    let tmp = tempfile::tempdir().unwrap();
    let recurring_path = tmp.path().join("recurring.yml");
    std::fs::write(
        &recurring_path,
        r#"
production: &production
  maint_task:
    class: MaintenanceJob
    args:
      tag: nightly
    queue: work
    priority: 20
    schedule: every 5 minutes
  unit_task:
    class: UnitRecurringJob
    queue: work
    schedule: every hour at minute 12
  warm_cmd:
    command: warm_catalog
    queue: work
    priority: 15
    schedule: every 1 minute

staging:
  <<: *production
"#,
    )
    .unwrap();

    // Load staging (inherits production via YAML merge key <<:) and validate.
    let tasks = load_recurring_config(&recurring_path, "staging").unwrap();
    assert_eq!(tasks.len(), 3);
    let sup_cfg = SupervisorConfig { recurring_tasks: tasks.clone(), ..Default::default() };
    sup_cfg.validate().unwrap();

    let persisted = sync_static_tasks(&tasks).unwrap();
    assert_eq!(persisted.len(), 3);

    // Deduplication: enqueueing the exact same (task_key, run_at) twice inserts only 1 job.
    let run_at = NaiveDate::from_ymd_opt(2026, 6, 1).unwrap().and_hms_opt(10, 5, 0).unwrap();
    let maint = persisted.iter().find(|t| t.key == "maint_task").unwrap();
    assert!(enqueue_recurring_task(maint, run_at).unwrap());
    assert!(!enqueue_recurring_task(maint, run_at).unwrap(), "duplicate (task_key, run_at) must be skipped");

    let unit = persisted.iter().find(|t| t.key == "unit_task").unwrap();
    assert!(enqueue_recurring_task(unit, run_at).unwrap());

    let cmd = persisted.iter().find(|t| t.key == "warm_cmd").unwrap();
    assert!(enqueue_recurring_task(cmd, run_at).unwrap());

    assert_eq!(work_off().unwrap(), 3);
    let ev = take_events();
    assert!(ev.contains(&"maint:nightly:q=work:p=20".to_string()), "ev={ev:?}");
    assert!(ev.contains(&"unit_recurring".to_string()), "ev={ev:?}");
    assert!(ev.contains(&"cmd:warm_catalog".to_string()), "ev={ev:?}");
    assert_eq!(CMD_HITS.load(Ordering::SeqCst), 1);

    // Dynamic task create + tick_recurring_tasks + delete.
    let dyn_cfg = RecurringTaskConfig::for_command("dyn_ping", "every 5 minutes", "warm_catalog").queue("work");
    create_dynamic_task(dyn_cfg).unwrap();
    assert_eq!(list_recurring_tasks(Some(false)).unwrap().len(), 1);

    let t1 = NaiveDate::from_ymd_opt(2026, 6, 1).unwrap().and_hms_opt(10, 10, 0).unwrap();
    travel_to(t1, || {
        assert!(tick_recurring_tasks(t1).unwrap() >= 1);
        assert_eq!(tick_recurring_tasks(t1).unwrap(), 0, "second tick at same instant must enqueue 0");
    });

    assert!(delete_dynamic_task("dyn_ping").unwrap());
    assert!(list_recurring_tasks(Some(false)).unwrap().is_empty());
    let _ = work_off().unwrap();
    take_events();

    // Deferred (EnqueueAfterCommit::Always) recurring jobs must still deduplicate atomically.
    let def_cfg = RecurringTaskConfig::for_job("def_task", "every 5 minutes", &DeferredRecurringJob { tag: "t1".into() }).unwrap();
    let def_persisted = create_dynamic_task(def_cfg).unwrap();
    let slot = NaiveDate::from_ymd_opt(2026, 6, 1).unwrap().and_hms_opt(11, 0, 0).unwrap();
    assert!(enqueue_recurring_task(&def_persisted, slot).unwrap());
    assert!(!enqueue_recurring_task(&def_persisted, slot).unwrap(), "deferred recurring job must still dedupe on (task_key, run_at)");
    assert_eq!(work_off().unwrap(), 1);
    assert_eq!(take_events(), vec!["deferred_rec:t1"]);

    // Missing `schedule:` key in recurring.yml must error instead of being silently skipped.
    let bad_path = tmp.path().join("bad_recurring.yml");
    std::fs::write(&bad_path, "production:\n  broken_task:\n    class: UnitRecurringJob\n").unwrap();
    assert!(load_recurring_config(&bad_path, "production").is_err());
}

#[test]
fn multi_pool_queue_yml_supervisor_wildcards_pauses_and_processes() {
    let _g = lock_and_reset();
    install_jobs();

    let tmp = tempfile::tempdir().unwrap();
    let queue_path = tmp.path().join("queue.yml");
    std::fs::write(
        &queue_path,
        r#"
default: &default
  dispatchers:
    - polling_interval: 0.1
      batch_size: 100
      concurrency_maintenance_interval: 60
  workers:
    - queues: [work]
      threads: 1
      polling_interval: 0.05
    - queues: [work, bulk, "mailers*"]
      threads: 2
      polling_interval: 0.05

production:
  <<: *default
"#,
    )
    .unwrap();

    let cfg = SupervisorConfig::load(tmp.path(), "production", Some(&queue_path), None).unwrap();
    assert_eq!(cfg.workers.len(), 2);
    assert_eq!(cfg.workers[0].queues, vec!["work"]);
    assert_eq!(cfg.workers[0].threads, 1);
    assert_eq!(cfg.workers[1].queues, vec!["work", "bulk", "mailers*"]);
    assert_eq!(cfg.workers[1].threads, 2);

    // Pause "bulk" before starting supervisor: "work" and "mailers_vip" (wildcard) run, "bulk" stays paused!
    Queue::pause("bulk").unwrap();
    assert!(Queue::is_paused("bulk").unwrap());

    OpsTestJob { label: "w1".into(), mode: "ok".into(), lock_key: None }.set().queue("work").perform_later().unwrap();
    OpsTestJob { label: "m1".into(), mode: "ok".into(), lock_key: None }.set().queue("mailers_vip").perform_later().unwrap();
    OpsTestJob { label: "b1".into(), mode: "ok".into(), lock_key: None }.set().queue("bulk").perform_later().unwrap();

    let handle = spawn_supervisor(cfg).unwrap();

    // Verify Supervisor + 2 Worker process rows are registered and online.
    let procs = list_processes(Duration::from_secs(60)).unwrap();
    assert_eq!(procs.len(), 3, "expected 1 Supervisor + 2 Workers, got: {procs:?}");
    assert!(procs.iter().all(|p| p.online));

    // Wait for w1 and m1 to run while b1 remains paused.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while events().lock().unwrap().len() < 2 && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    let ev = take_events();
    assert!(ev.contains(&"ops:w1:exec=1".to_string()), "ev={ev:?}");
    assert!(ev.contains(&"ops:m1:exec=1".to_string()), "ev={ev:?}");
    assert!(!ev.contains(&"ops:b1:exec=1".to_string()), "paused bulk queue must not run");

    // Resume "bulk" -> b1 runs promptly!
    Queue::resume("bulk").unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while events().lock().unwrap().is_empty() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(take_events(), vec!["ops:b1:exec=1"]);

    handle.shutdown();

    // After clean shutdown, processes are deregistered.
    assert!(list_processes(Duration::from_secs(60)).unwrap().is_empty());

    // Dead process pruning removes stale rows, fails jobs still claimed by that dead
    // process, releases their held concurrency semaphore, and unblocks waiting jobs.
    let stale_ts = nails::now() - chrono::TimeDelta::minutes(10);
    let dead_proc_id: i64 = with_connection(|c| {
        c.query_row(
            "INSERT INTO nails_job_processes (kind, name, pid, last_heartbeat_at, created_at) VALUES ('Worker', 'dead-1', 99999, ?, ?) RETURNING id",
            &[stale_ts.to_value(), stale_ts.to_value()],
        )
    })
    .unwrap();
    let orphaned_id: i64 = OpsTestJob { label: "orphaned".into(), mode: "ok".into(), lock_key: Some("dead_proc_lock".into()) }
        .perform_later()
        .unwrap()
        .provider_job_id()
        .unwrap()
        .parse()
        .unwrap();
    OpsTestJob { label: "waiting".into(), mode: "ok".into(), lock_key: Some("dead_proc_lock".into()) }.perform_later().unwrap();
    assert_eq!(list_jobs(JobQuery::new().state(JobState::Blocked)).unwrap().len(), 1, "second locked job must start blocked");
    with_connection(|c| {
        c.execute("UPDATE nails_jobs SET claimed_at = ?, process_id = ? WHERE id = ?", &[stale_ts.to_value(), dead_proc_id.to_value(), orphaned_id.to_value()])
    })
    .unwrap();
    assert_eq!(prune_dead_processes(Duration::from_secs(300)).unwrap(), 1);
    let failed_after_prune = list_jobs(JobQuery::new().state(JobState::Failed)).unwrap();
    assert_eq!(failed_after_prune.len(), 1);
    assert_eq!(failed_after_prune[0].id, orphaned_id);
    assert!(failed_after_prune[0].last_error.as_deref().unwrap_or("").contains("Process was pruned"));
    assert_eq!(
        list_jobs(JobQuery::new().state(JobState::Blocked)).unwrap().len(),
        0,
        "pruning a locked orphaned job must release its semaphore and unblock waiting jobs"
    );
    assert_eq!(work_off().unwrap(), 1);
    assert_eq!(take_events(), vec!["ops:waiting:exec=1"]);
}

#[test]
fn terminal_failure_hook_and_ops_retry_cancel_prune_stats() {
    let _g = lock_and_reset();
    install_jobs();

    freeze_time(|| {
        // 1. on_terminal_failure fires ONCE when retries exhaust, NEVER on intermediate retry or discard.
        OpsTestJob { label: "exhaust".into(), mode: "retry_exhaust".into(), lock_key: None }.perform_later().unwrap();
        OpsTestJob { label: "quiet".into(), mode: "discard".into(), lock_key: None }.perform_later().unwrap();

        assert_eq!(work_off().unwrap(), 2);
        assert!(take_terminal_failures().is_empty(), "must not fire on intermediate retry or OnError::Discard");

        travel(Duration::from_secs(6), || {
            assert_eq!(work_off().unwrap(), 1);
        });
        assert_eq!(take_terminal_failures(), vec!["OpsTestJob:err:exhaust"]);

        // 2. retry_failed resets counters and re-runs failed job to completion.
        let failed_jobs = list_jobs(JobQuery::new().state(JobState::Failed)).unwrap();
        assert_eq!(failed_jobs.len(), 1);
        let failed_id = failed_jobs[0].id;

        // Flip mode to ok via retry_failed test using a fresh fail_once_then_ok job.
        assert!(discard_failed(failed_id).unwrap());
        assert!(list_jobs(JobQuery::new().state(JobState::Failed)).unwrap().is_empty());

        let fix_id: i64 = OpsTestJob { label: "fixme".into(), mode: "fail_once_then_ok".into(), lock_key: None }
            .perform_later()
            .unwrap()
            .provider_job_id()
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(work_off().unwrap(), 1);
        assert_eq!(take_terminal_failures(), vec!["OpsTestJob:needs fix"]);

        with_connection(|c| c.execute("UPDATE nails_jobs SET metadata = '{\"allow_pass\":\"1\"}' WHERE id = ?", &[fix_id.to_value()])).unwrap();
        assert_eq!(retry_all_failed(None, None).unwrap(), 1);
        assert_eq!(work_off().unwrap(), 1);
        assert!(list_jobs(JobQuery::new().state(JobState::Failed)).unwrap().is_empty());

        // 3. cancel_job releases held semaphore (unblocking next blocked job) AND advances batch!
        let batch = Batch::builder()
            .enqueue(|_| {
                let first_id: i64 = OpsTestJob { label: "c1".into(), mode: "ok".into(), lock_key: Some("ck".into()) }
                    .perform_later()?
                    .provider_job_id()
                    .unwrap()
                    .parse()
                    .unwrap();
                let _second = OpsTestJob { label: "c2".into(), mode: "ok".into(), lock_key: Some("ck".into()) }.perform_later()?;
                // c1 holds semaphore, c2 is blocked -> cancel c1 -> c2 unblocks!
                assert!(cancel_job(first_id)?);
                Ok(())
            })
            .unwrap();

        let stats = queue_stats().unwrap();
        let default_q = stats.iter().find(|q| q.queue == "default").unwrap();
        assert_eq!(default_q.blocked, 0, "cancelling c1 must unblock c2");
        assert_eq!(default_q.ready, 1);

        assert_eq!(work_off().unwrap(), 1);
        assert_eq!(batch.reload().unwrap().status(), BatchStatus::Completed);

        // 4. Queue::clear clears ONLY ready jobs (preserving future-scheduled and blocked jobs).
        OpsTestJob { label: "ready_q".into(), mode: "ok".into(), lock_key: None }.set().queue("clear_me").perform_later().unwrap();
        OpsTestJob { label: "future_q".into(), mode: "ok".into(), lock_key: None }
            .set()
            .queue("clear_me")
            .wait(Duration::from_secs(120))
            .perform_later()
            .unwrap();
        assert_eq!(Queue::clear("clear_me").unwrap(), 1, "Queue::clear must clear ready jobs only");
        assert_eq!(list_jobs(JobQuery::new().queue("clear_me").state(JobState::Scheduled)).unwrap().len(), 1);

        // 5. RetryOutcome distinguishes Retried, Discarded, and NotFailed.
        assert_eq!(retry_failed(999_999).unwrap(), RetryOutcome::NotFailed);
        let d_fail_id: i64 = DiscardConflictJob { key: "retry_disc".into(), fail: true }.perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();
        assert_eq!(work_off().unwrap(), 1);
        // Hold the slot with a new job so retrying d_fail_id hits OnConflict::Discard.
        let holder_id: i64 = DiscardConflictJob { key: "retry_disc".into(), fail: false }.perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();
        assert_eq!(retry_failed(d_fail_id).unwrap(), RetryOutcome::Discarded);
        assert!(cancel_job(holder_id).unwrap());

        // 6. Separate retention: clear_finished_before vs clear_failed_before.
        let doomed_id: i64 =
            OpsTestJob { label: "old_fail".into(), mode: "fail".into(), lock_key: None }.perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();
        assert_eq!(work_off().unwrap(), 1);
        assert_eq!(retry_failed(doomed_id).unwrap(), RetryOutcome::Retried);
        assert_eq!(work_off().unwrap(), 1);

        travel(Duration::from_secs(10 * 86_400), || {
            // 7d finished retention deletes finished rows, keeps 10d-old failed row (< 30d).
            assert!(clear_finished_before(Duration::from_secs(7 * 86_400), 100).unwrap() >= 1);
            assert_eq!(clear_failed_before(Duration::from_secs(30 * 86_400), 100).unwrap(), 0);
        });
        travel(Duration::from_secs(35 * 86_400), || {
            assert_eq!(clear_failed_before(Duration::from_secs(30 * 86_400), 100).unwrap(), 1);
        });
    });

    // Silence unused Arc import warning if any.
    let _ = Arc::new(());
}
