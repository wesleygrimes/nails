//! The SQLite-backed job queue: enqueue, work off, retries, scheduling,
//! claim fencing, crash reclaims, queue precedence, legacy schema upgrade,
//! duplicate registration checks, and graceful worker shutdown.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use nails::db::ToValue;
use nails::jobs::{Attempts, Backoff, RetryPolicy};
use nails::mailer::{MailDeliveryJob, Message};
use nails::prelude::*;
use nails::testing::travel;
use nails::{Jobs, record::with_connection};
use nails_queue::{WorkerConfig, clear_finished, spawn_worker_with, work_off, work_off_queues};
use serde::{Deserialize, Serialize};

static TEST_LOCK: Mutex<()> = Mutex::new(());

fn lock_and_reset() -> std::sync::MutexGuard<'static, ()> {
    let guard = TEST_LOCK.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    common::setup_database("jobs.sqlite3", || {});
    let _ = with_connection(|c| {
        if c.table_exists("nails_jobs")? {
            c.execute("DELETE FROM nails_jobs", &[])?;
        }
        Ok(())
    });
    guard
}

static PERFORMED: AtomicUsize = AtomicUsize::new(0);

#[derive(Serialize, Deserialize)]
struct CountJob {
    by: usize,
}

impl Job for CountJob {
    fn on_error(&self, _ctx: &JobCtx, _err: &Error) -> OnError {
        OnError::retry_polynomial(2)
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        PERFORMED.fetch_add(self.by, Ordering::SeqCst);
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct FlakyJob;

impl Job for FlakyJob {
    fn on_error(&self, _ctx: &JobCtx, _err: &Error) -> OnError {
        OnError::retry(Backoff::Polynomial { jitter: 0.0 }, 2)
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        Err(Error::Other("upstream timeout".into()))
    }
}

fn job_state(id: i64) -> (i64, bool, bool) {
    with_connection(|c| {
        let rows = c.query("SELECT attempts, finished_at IS NOT NULL, failed_at IS NOT NULL FROM nails_jobs WHERE id = ?", &[id.to_value()])?;
        Ok((rows[0].get_index(0)?, rows[0].get_index(1)?, rows[0].get_index(2)?))
    })
    .unwrap()
}

#[test]
fn job_queue() {
    let _g = lock_and_reset();
    PERFORMED.store(0, Ordering::SeqCst);

    let mut jobs = Jobs::default();
    nails_queue::install(&mut jobs);
    jobs.register::<CountJob>().register::<FlakyJob>();
    nails::jobs::install(jobs);

    // perform_later waits for a worker; work_off runs it
    let id: i64 = CountJob { by: 3 }.perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();
    assert_eq!(PERFORMED.load(Ordering::SeqCst), 0);
    assert_eq!(work_off().unwrap(), 1);
    assert_eq!(PERFORMED.load(Ordering::SeqCst), 3);
    assert_eq!(job_state(id), (1, true, false));

    // perform_now runs inline without touching the queue
    CountJob { by: 1 }.perform_now().unwrap();
    assert_eq!(PERFORMED.load(Ordering::SeqCst), 4);

    // scheduled jobs wait until they are due
    let later: i64 = CountJob { by: 100 }.set().wait(Duration::from_secs(3600)).perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();
    assert_eq!(work_off().unwrap(), 0);
    assert_eq!(job_state(later), (0, false, false));

    // failures retry with backoff until max attempts, then fail for good
    let flaky: i64 = FlakyJob.perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();
    assert_eq!(work_off().unwrap(), 1);
    assert_eq!(job_state(flaky), (1, false, false), "rescheduled, not failed");
    travel(Duration::from_secs(3), || assert_eq!(work_off().unwrap(), 1));
    assert_eq!(job_state(flaky), (2, false, true));

    // a claim left behind by a worker that died is taken again after the timeout
    let orphan: i64 = CountJob { by: 10 }.perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();
    with_connection(|c| c.execute("UPDATE nails_jobs SET claimed_at = '2000-01-01 00:00:00' WHERE id = ?", &[orphan.to_value()])).unwrap();
    assert_eq!(work_off().unwrap(), 1);
    assert_eq!(PERFORMED.load(Ordering::SeqCst), 14);
    assert_eq!(job_state(orphan), (1, true, false));

    // a delivered mail's rendered body is cleared right away
    unsafe { std::env::set_var("NAILS_MAIL_DELIVERY", "test") };
    let message = Message {
        id: "1@test.mail".into(),
        mailer: "UserMailer#reset".into(),
        from: "from@example.com".into(),
        to: vec!["a@example.com".into()],
        cc: vec![],
        bcc: vec![],
        reply_to: None,
        subject: "Reset".into(),
        html: None,
        text: Some("reset link".into()),
        date: String::new(),
        attachments: vec![],
        ..Default::default()
    };
    let mail: i64 = MailDeliveryJob { message }.perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();
    assert_eq!(work_off().unwrap(), 1);
    let args: String = with_connection(|c| c.query("SELECT arguments FROM nails_jobs WHERE id = ?", &[mail.to_value()])?[0].get_index(0)).unwrap();
    assert_eq!(args, "{}");

    // finished jobs older than a day are cleared; recent and failed ones are kept
    with_connection(|c| c.execute("UPDATE nails_jobs SET finished_at = '2000-01-01 00:00:00' WHERE id = ?", &[id.to_value()])).unwrap();
    with_connection(|c| c.execute("UPDATE nails_jobs SET failed_at = '2000-01-01 00:00:00' WHERE id = ?", &[flaky.to_value()])).unwrap();
    assert_eq!(clear_finished().unwrap(), 1);
    let left: Vec<i64> = with_connection(|c| c.query("SELECT id FROM nails_jobs ORDER BY id", &[])?.iter().map(|r| r.get_index(0)).collect()).unwrap();
    assert_eq!(left, vec![later, flaky, orphan, mail]);
}

// ---------------------------------------------------------------------------
// Claim fencing: stale worker cannot overwrite row reclaimed by another worker
// ---------------------------------------------------------------------------

struct FenceChannels {
    a_entered: mpsc::Sender<()>,
    a_release: Mutex<mpsc::Receiver<()>>,
}

static FENCE: Mutex<Option<Arc<FenceChannels>>> = Mutex::new(None);
static FENCE_CALL: AtomicUsize = AtomicUsize::new(0);

#[derive(Serialize, Deserialize)]
struct FenceJob {
    worker_a_outcome: String, // "fail", "retry", or "ok"
    worker_b_outcome: String, // "ok" or "fail"
}

impl Job for FenceJob {
    fn on_error(&self, _ctx: &JobCtx, _err: &Error) -> OnError {
        if self.worker_a_outcome == "retry" { OnError::retry(Backoff::Custom(Duration::from_secs(60)), 5) } else { OnError::Fail }
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        let call = FENCE_CALL.fetch_add(1, Ordering::SeqCst);
        if call == 0 {
            // Worker A: notify main test thread and pause until Worker B finishes.
            let ch = FENCE.lock().unwrap().as_ref().unwrap().clone();
            ch.a_entered.send(()).unwrap();
            ch.a_release.lock().unwrap().recv().unwrap();
            match self.worker_a_outcome.as_str() {
                "ok" => Ok(()),
                _ => Err(Error::Other("stale worker A error".into())),
            }
        } else {
            // Worker B: reclaimed row with generation 2.
            match self.worker_b_outcome.as_str() {
                "ok" => Ok(()),
                _ => Err(Error::Other("worker B terminal failure".into())),
            }
        }
    }
}

#[test]
fn claim_fencing_prevents_stale_worker_overwriting_reclaimed_row() {
    let _g = lock_and_reset();

    let mut jobs = Jobs::default();
    nails_queue::install(&mut jobs);
    jobs.register::<FenceJob>();
    nails::jobs::install(jobs);

    // Case 1: Worker A (gen 1) pauses; Worker B reclaims (gen 2) and finishes;
    // Worker A then returns Err (retry) — stale generation 1 must affect 0 rows!
    for worker_a_outcome in ["retry", "fail"] {
        with_connection(|c| {
            if c.table_exists("nails_jobs")? {
                c.execute("DELETE FROM nails_jobs", &[])?;
            }
            Ok(())
        })
        .unwrap();
        FENCE_CALL.store(0, Ordering::SeqCst);
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        *FENCE.lock().unwrap() = Some(Arc::new(FenceChannels { a_entered: entered_tx, a_release: Mutex::new(release_rx) }));

        let id: i64 = FenceJob { worker_a_outcome: worker_a_outcome.into(), worker_b_outcome: "ok".into() }
            .perform_later()
            .unwrap()
            .provider_job_id()
            .unwrap()
            .parse()
            .unwrap();

        let worker_a = std::thread::spawn(|| work_off().unwrap());
        entered_rx.recv_timeout(Duration::from_secs(5)).expect("worker A entered perform");

        let gen_a: i64 = with_connection(|c| c.query_row("SELECT claim_generation FROM nails_jobs WHERE id = ?", &[id.to_value()])).unwrap();
        assert_eq!(gen_a, 1);

        // Simulate stale lease and have Worker B reclaim & finish.
        with_connection(|c| c.execute("UPDATE nails_jobs SET claimed_at = '2000-01-01 00:00:00' WHERE id = ?", &[id.to_value()])).unwrap();
        assert_eq!(work_off().unwrap(), 1);

        let (gen_b, reclaims_b, finished_b, failed_b): (i64, i64, bool, bool) = with_connection(|c| {
            let r = &c
                .query("SELECT claim_generation, reclaims, finished_at IS NOT NULL, failed_at IS NOT NULL FROM nails_jobs WHERE id = ?", &[id.to_value()])?[0];
            Ok((r.get_index(0)?, r.get_index(1)?, r.get_index(2)?, r.get_index(3)?))
        })
        .unwrap();
        assert_eq!((gen_b, reclaims_b, finished_b, failed_b), (2, 1, true, false));

        // Release Worker A so it attempts its fenced UPDATE with generation 1.
        release_tx.send(()).unwrap();
        worker_a.join().unwrap();

        // Row must remain Worker B's finished state untouched!
        let (gen_after, finished_after, failed_after, last_err): (i64, bool, bool, Option<String>) = with_connection(|c| {
            let r = &c
                .query("SELECT claim_generation, finished_at IS NOT NULL, failed_at IS NOT NULL, last_error FROM nails_jobs WHERE id = ?", &[id.to_value()])?
                [0];
            Ok((r.get_index(0)?, r.get_index(1)?, r.get_index(2)?, r.get_index(3)?))
        })
        .unwrap();
        assert_eq!((gen_after, finished_after, failed_after, last_err), (2, true, false, None));
    }

    // Case 2: Worker A (gen 1) pauses; Worker B reclaims (gen 2) and fails;
    // Worker A then returns Ok(()) — stale finish must NOT overwrite Worker B's failure!
    with_connection(|c| c.execute("DELETE FROM nails_jobs", &[])).unwrap();
    FENCE_CALL.store(0, Ordering::SeqCst);
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    *FENCE.lock().unwrap() = Some(Arc::new(FenceChannels { a_entered: entered_tx, a_release: Mutex::new(release_rx) }));

    let id: i64 =
        FenceJob { worker_a_outcome: "ok".into(), worker_b_outcome: "fail".into() }.perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();

    let worker_a = std::thread::spawn(|| work_off().unwrap());
    entered_rx.recv_timeout(Duration::from_secs(5)).expect("worker A entered perform");

    with_connection(|c| c.execute("UPDATE nails_jobs SET claimed_at = '2000-01-01 00:00:00' WHERE id = ?", &[id.to_value()])).unwrap();
    assert_eq!(work_off().unwrap(), 1);

    release_tx.send(()).unwrap();
    worker_a.join().unwrap();

    let (gen_after, finished_after, failed_after, last_err): (i64, bool, bool, Option<String>) = with_connection(|c| {
        let r =
            &c.query("SELECT claim_generation, finished_at IS NOT NULL, failed_at IS NOT NULL, last_error FROM nails_jobs WHERE id = ?", &[id.to_value()])?[0];
        Ok((r.get_index(0)?, r.get_index(1)?, r.get_index(2)?, r.get_index(3)?))
    })
    .unwrap();
    assert_eq!(gen_after, 2);
    assert!(!finished_after);
    assert!(failed_after);
    assert_eq!(last_err.as_deref(), Some("worker B terminal failure"));
    *FENCE.lock().unwrap() = None;
}

// ---------------------------------------------------------------------------
// Crash reclaims vs retries: reclaims != attempts, max_reclaims hard cap
// ---------------------------------------------------------------------------

static RECLAIM_OBSERVED: Mutex<Vec<(u32, u32)>> = Mutex::new(Vec::new());

#[derive(Serialize, Deserialize)]
struct ReclaimCapJob {
    fail: bool,
}

impl Job for ReclaimCapJob {
    fn max_reclaims() -> u32 {
        2
    }

    fn on_error(&self, _ctx: &JobCtx, _err: &Error) -> OnError {
        // Unlimited retries must NOT bypass max_reclaims!
        RetryPolicy::new(Backoff::Custom(Duration::from_secs(60)), Attempts::Unlimited).into_action()
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        RECLAIM_OBSERVED.lock().unwrap().push((ctx.reclaims, ctx.executions));
        if self.fail { Err(Error::Other("retryable".into())) } else { Ok(()) }
    }
}

#[test]
fn crash_reclaims_vs_retries_and_max_reclaims() {
    let _g = lock_and_reset();
    RECLAIM_OBSERVED.lock().unwrap().clear();

    let mut jobs = Jobs::default();
    nails_queue::install(&mut jobs);
    jobs.register::<ReclaimCapJob>();
    nails::jobs::install(jobs);

    // 1. Stale reclaim increments `reclaims` without incrementing `attempts`.
    let id1: i64 = ReclaimCapJob { fail: true }.perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();
    with_connection(|c| c.execute("UPDATE nails_jobs SET claimed_at = '2000-01-01 00:00:00' WHERE id = ?", &[id1.to_value()])).unwrap();
    assert_eq!(work_off().unwrap(), 1);
    assert_eq!(*RECLAIM_OBSERVED.lock().unwrap(), vec![(1, 1)], "reclaims=1, executions=1 (attempts was 0 prior to perform)");

    let (reclaims, attempts, failed): (i64, i64, bool) = with_connection(|c| {
        let r = &c.query("SELECT reclaims, attempts, failed_at IS NOT NULL FROM nails_jobs WHERE id = ?", &[id1.to_value()])?[0];
        Ok((r.get_index(0)?, r.get_index(1)?, r.get_index(2)?))
    })
    .unwrap();
    assert_eq!((reclaims, attempts, failed), (1, 1, false));

    // 2. Exceeding max_reclaims() fails the job cleanly without calling perform or retrying.
    RECLAIM_OBSERVED.lock().unwrap().clear();
    let id2: i64 = ReclaimCapJob { fail: true }.perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();
    // Simulate 2 prior crash reclaims + a 3rd stale claim waiting to be reclaimed.
    with_connection(|c| c.execute("UPDATE nails_jobs SET reclaims = 2, claimed_at = '2000-01-01 00:00:00' WHERE id = ?", &[id2.to_value()])).unwrap();
    assert_eq!(work_off().unwrap(), 1);
    assert!(RECLAIM_OBSERVED.lock().unwrap().is_empty(), "perform must not run once reclaims > max_reclaims");

    let (reclaims, failed, last_err): (i64, bool, String) = with_connection(|c| {
        let r = &c.query("SELECT reclaims, failed_at IS NOT NULL, last_error FROM nails_jobs WHERE id = ?", &[id2.to_value()])?[0];
        Ok((r.get_index(0)?, r.get_index(1)?, r.get_index(2)?))
    })
    .unwrap();
    assert_eq!(reclaims, 3);
    assert!(failed);
    assert!(last_err.contains("stopped before it finished"), "got: {last_err}");
}

// ---------------------------------------------------------------------------
// Queue precedence & priority ordering
// ---------------------------------------------------------------------------

static ORDER_LOG: Mutex<Vec<(String, i32)>> = Mutex::new(Vec::new());

#[derive(Serialize, Deserialize)]
struct OrderJob {
    label: String,
}

impl Job for OrderJob {
    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        ORDER_LOG.lock().unwrap().push((ctx.queue_name.clone(), ctx.priority));
        Ok(())
    }
}

#[test]
fn queue_precedence_and_priority_ordering() {
    let _g = lock_and_reset();
    ORDER_LOG.lock().unwrap().clear();

    let mut jobs = Jobs::default();
    nails_queue::install(&mut jobs);
    jobs.register::<OrderJob>();
    nails::jobs::install(jobs);

    OrderJob { label: "d10".into() }.set().queue("default").priority(10).perform_later().unwrap();
    OrderJob { label: "d0".into() }.set().queue("default").priority(0).perform_later().unwrap();
    OrderJob { label: "d-5".into() }.set().queue("default").priority(-5).perform_later().unwrap();
    OrderJob { label: "c5".into() }.set().queue("critical").priority(5).perform_later().unwrap();
    OrderJob { label: "c-1".into() }.set().queue("critical").priority(-1).perform_later().unwrap();
    OrderJob { label: "c0".into() }.set().queue("critical").priority(0).perform_later().unwrap();
    OrderJob { label: "low".into() }.set().queue("low").priority(-100).perform_later().unwrap();

    let ran = work_off_queues(&["critical".into(), "default".into()]).unwrap();
    assert_eq!(ran, 6);
    assert_eq!(
        *ORDER_LOG.lock().unwrap(),
        vec![("critical".into(), -1), ("critical".into(), 0), ("critical".into(), 5), ("default".into(), -5), ("default".into(), 0), ("default".into(), 10),]
    );

    // "low" queue job remained pending.
    let pending_low: i64 = with_connection(|c| c.query_row("SELECT COUNT(*) FROM nails_jobs WHERE queue = 'low' AND finished_at IS NULL", &[])).unwrap();
    assert_eq!(pending_low, 1);
}

// ---------------------------------------------------------------------------
// Legacy 11-column nails_jobs table upgrade + index replacement
// ---------------------------------------------------------------------------

#[test]
fn legacy_nails_jobs_table_upgrade() {
    let _g = lock_and_reset();
    PERFORMED.store(0, Ordering::SeqCst);

    let mut jobs = Jobs::default();
    nails_queue::install(&mut jobs);
    jobs.register::<CountJob>();
    nails::jobs::install(jobs);

    // Run on a fresh thread so thread-local TABLE_READY starts as false.
    std::thread::spawn(|| {
        with_connection(|c| {
            c.execute_batch(
                "DROP TABLE IF EXISTS nails_jobs;
                 CREATE TABLE nails_jobs (
                     id INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL,
                     queue varchar NOT NULL,
                     class_name varchar NOT NULL,
                     arguments text NOT NULL,
                     attempts integer NOT NULL DEFAULT 0,
                     scheduled_at datetime(6) NOT NULL,
                     claimed_at datetime(6),
                     finished_at datetime(6),
                     failed_at datetime(6),
                     last_error text,
                     created_at datetime(6) NOT NULL
                 );
                 CREATE INDEX index_nails_jobs_for_polling ON nails_jobs (queue, scheduled_at, id);",
            )?;
            let now = nails::now();
            c.execute(
                "INSERT INTO nails_jobs (queue, class_name, arguments, scheduled_at, created_at)
                 VALUES ('default', 'CountJob', '{\"by\":7}', ?, ?)",
                &[now.to_value(), now.to_value()],
            )?;
            Ok(())
        })
        .unwrap();

        // Enqueuing triggers ensure_table() upgrade on this fresh thread.
        CountJob { by: 5 }.perform_later().unwrap();

        // Verify all 8 new columns were added.
        let cols = with_connection(|c| c.columns("nails_jobs")).unwrap();
        for expected in ["job_id", "priority", "claim_generation", "reclaims", "exception_executions", "continuation", "resumptions", "metadata", "locale"] {
            assert!(cols.iter().any(|c| c == expected), "missing upgraded column {expected}; cols={cols:?}");
        }

        // Verify old index was dropped and v2 index exists.
        let indexes: Vec<String> = with_connection(|c| {
            c.query("SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'nails_jobs'", &[])?.iter().map(|r| r.get_index(0)).collect()
        })
        .unwrap();
        assert!(!indexes.iter().any(|i| i == "index_nails_jobs_for_polling"), "legacy index should be dropped; indexes={indexes:?}");
        assert!(indexes.iter().any(|i| i == "index_nails_jobs_for_polling_v3"), "v3 queue index should exist; indexes={indexes:?}");
        assert!(indexes.iter().any(|i| i == "index_nails_jobs_for_polling_all_v3"), "v3 all-queues index should exist; indexes={indexes:?}");

        // Both the legacy row (7) and the newly enqueued row (5) run cleanly.
        assert_eq!(work_off().unwrap(), 2);
        assert_eq!(PERFORMED.load(Ordering::SeqCst), 12);
    })
    .join()
    .unwrap();
}

// ---------------------------------------------------------------------------
// Duplicate J::name() registration panics
// ---------------------------------------------------------------------------

mod dup_a {
    use nails::prelude::*;
    use serde::{Deserialize, Serialize};

    #[derive(Serialize, Deserialize)]
    pub struct DuplicateNameJob;

    impl Job for DuplicateNameJob {
        fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
            Ok(())
        }
    }
}

mod dup_b {
    use nails::prelude::*;
    use serde::{Deserialize, Serialize};

    #[derive(Serialize, Deserialize)]
    pub struct DuplicateNameJob;

    impl Job for DuplicateNameJob {
        fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
            Ok(())
        }
    }
}

#[test]
#[should_panic(expected = "duplicate job registration")]
fn duplicate_job_name_registration_panics() {
    let mut jobs = Jobs::default();
    nails_queue::install(&mut jobs);
    jobs.register::<dup_a::DuplicateNameJob>().register::<dup_b::DuplicateNameJob>();
}

// ---------------------------------------------------------------------------
// WorkerHandle::shutdown() drains cleanly and joins worker threads
// ---------------------------------------------------------------------------

static SHUTDOWN_STARTED: Mutex<Option<mpsc::Sender<()>>> = Mutex::new(None);

#[derive(Serialize, Deserialize)]
struct SlowDrainJob {
    sleep_ms: u64,
}

impl Job for SlowDrainJob {
    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        if let Some(tx) = SHUTDOWN_STARTED.lock().unwrap().take() {
            let _ = tx.send(());
        }
        std::thread::sleep(Duration::from_millis(self.sleep_ms));
        Ok(())
    }
}

#[test]
fn worker_handle_shutdown_drains_cleanly() {
    let _g = lock_and_reset();

    let mut jobs = Jobs::default();
    nails_queue::install(&mut jobs);
    jobs.register::<SlowDrainJob>();
    nails::jobs::install(jobs);

    let (started_tx, started_rx) = mpsc::channel();
    *SHUTDOWN_STARTED.lock().unwrap() = Some(started_tx);

    let id: i64 = SlowDrainJob { sleep_ms: 80 }.perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();

    let handle =
        spawn_worker_with(WorkerConfig { queues: vec![], threads: 2, poll_interval: Duration::from_millis(20), shutdown_timeout: Duration::from_secs(5) });

    started_rx.recv_timeout(Duration::from_secs(5)).expect("worker picked up job");
    handle.shutdown();

    let (attempts, finished, failed) = job_state(id);
    assert_eq!((attempts, finished, failed), (1, true, false), "active job must finish before shutdown returns");
}

static BLOCKING_SHUTDOWN_STARTED: Mutex<Option<mpsc::Sender<()>>> = Mutex::new(None);
static BLOCKING_SHUTDOWN_RELEASE: Mutex<Option<mpsc::Receiver<()>>> = Mutex::new(None);
static BLOCKING_SHUTDOWN_DONE: Mutex<Option<mpsc::Sender<()>>> = Mutex::new(None);

#[derive(Serialize, Deserialize)]
struct BlockingShutdownJob;

impl Job for BlockingShutdownJob {
    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        if let Some(tx) = BLOCKING_SHUTDOWN_STARTED.lock().unwrap().take() {
            let _ = tx.send(());
        }
        if let Some(rx) = BLOCKING_SHUTDOWN_RELEASE.lock().unwrap().take() {
            let _ = rx.recv_timeout(Duration::from_secs(5));
        }
        if let Some(tx) = BLOCKING_SHUTDOWN_DONE.lock().unwrap().take() {
            let _ = tx.send(());
        }
        Ok(())
    }
}

#[test]
fn worker_handle_shutdown_enforces_shutdown_timeout() {
    let _g = lock_and_reset();

    let mut jobs = Jobs::default();
    nails_queue::install(&mut jobs);
    jobs.register::<BlockingShutdownJob>();
    nails::jobs::install(jobs);

    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    *BLOCKING_SHUTDOWN_STARTED.lock().unwrap() = Some(started_tx);
    *BLOCKING_SHUTDOWN_RELEASE.lock().unwrap() = Some(release_rx);
    *BLOCKING_SHUTDOWN_DONE.lock().unwrap() = Some(done_tx);

    BlockingShutdownJob.perform_later().unwrap();

    let handle =
        spawn_worker_with(WorkerConfig { queues: vec![], threads: 1, poll_interval: Duration::from_millis(20), shutdown_timeout: Duration::from_millis(150) });

    started_rx.recv_timeout(Duration::from_secs(5)).expect("worker picked up blocking job");
    let before = std::time::Instant::now();
    handle.shutdown();
    let elapsed = before.elapsed();
    assert!(elapsed < Duration::from_millis(800), "shutdown() must honor shutdown_timeout instead of hanging indefinitely (took {elapsed:?})");

    // Unblock the lingering job so the worker thread exits cleanly before releasing TEST_LOCK.
    let _ = release_tx.send(());
    done_rx.recv_timeout(Duration::from_secs(5)).expect("blocking job exited after release");
}

// ---------------------------------------------------------------------------
// Heartbeat claim_lost interrupts continuation checkpoint & stays fenced
// ---------------------------------------------------------------------------

static CLAIM_LOST_ENTERED: Mutex<Option<mpsc::Sender<()>>> = Mutex::new(None);
static CLAIM_LOST_OBSERVED: Mutex<Option<String>> = Mutex::new(None);

#[derive(Serialize, Deserialize)]
struct HeartbeatInterruptJob;

impl Job for HeartbeatInterruptJob {
    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        ctx.step("wait_for_claim_loss", |step| {
            if let Some(tx) = CLAIM_LOST_ENTERED.lock().unwrap().take() {
                let _ = tx.send(());
            }
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while std::time::Instant::now() < deadline {
                if let Err(err) = step.checkpoint() {
                    if let Error::Job(JobError::Interrupted { ref reason }) = err {
                        *CLAIM_LOST_OBSERVED.lock().unwrap() = Some(reason.clone());
                    }
                    return Err(err);
                }
                std::thread::sleep(Duration::from_millis(30));
            }
            Ok(())
        })
    }
}

#[test]
fn claim_lost_heartbeat_interrupts_continuation() {
    let _g = lock_and_reset();
    *CLAIM_LOST_OBSERVED.lock().unwrap() = None;

    struct RestoreEnv(Option<String>);
    impl Drop for RestoreEnv {
        fn drop(&mut self) {
            // SAFETY: serialized under TEST_LOCK; only this test binary touches NAILS_JOB_CLAIM_TIMEOUT.
            unsafe {
                match &self.0 {
                    Some(v) => std::env::set_var("NAILS_JOB_CLAIM_TIMEOUT", v),
                    None => std::env::remove_var("NAILS_JOB_CLAIM_TIMEOUT"),
                }
            }
        }
    }
    let _restore = RestoreEnv(std::env::var("NAILS_JOB_CLAIM_TIMEOUT").ok());
    // SAFETY: serialized under TEST_LOCK; 1s claim timeout -> ~333ms heartbeat interval.
    unsafe {
        std::env::set_var("NAILS_JOB_CLAIM_TIMEOUT", "1");
    }

    let mut jobs = Jobs::default();
    nails_queue::install(&mut jobs);
    jobs.register::<HeartbeatInterruptJob>();
    nails::jobs::install(jobs);

    let (entered_tx, entered_rx) = mpsc::channel();
    *CLAIM_LOST_ENTERED.lock().unwrap() = Some(entered_tx);

    let id: i64 = HeartbeatInterruptJob.perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();

    let worker = std::thread::spawn(|| work_off().unwrap());
    entered_rx.recv_timeout(Duration::from_secs(5)).expect("worker entered step");

    // Supersede the worker's claim generation externally so the next heartbeat sees 0 updated rows.
    with_connection(|c| c.execute("UPDATE nails_jobs SET claim_generation = claim_generation + 1 WHERE id = ?", &[id.to_value()])).unwrap();

    assert_eq!(worker.join().unwrap(), 1);
    assert_eq!(CLAIM_LOST_OBSERVED.lock().unwrap().as_deref(), Some("claim_lost"));

    // Because claim_generation was superseded, the fenced reschedule update was skipped (claimed_at remains set, gen == 2).
    let (generation, claimed_still_set, finished): (i64, bool, bool) = with_connection(|c| {
        let r = &c.query("SELECT claim_generation, claimed_at IS NOT NULL, finished_at IS NOT NULL FROM nails_jobs WHERE id = ?", &[id.to_value()])?[0];
        Ok((r.get_index(0)?, r.get_index(1)?, r.get_index(2)?))
    })
    .unwrap();
    assert_eq!((generation, claimed_still_set, finished), (2, true, false));
}

// ---------------------------------------------------------------------------
// Active Job I18n locale persistence through nails_jobs.locale
// ---------------------------------------------------------------------------

static OBSERVED_DB_JOB_LOCALE: Mutex<Option<(String, String)>> = Mutex::new(None);

#[derive(Serialize, Deserialize)]
struct LocaleCaptureJob;

impl Job for LocaleCaptureJob {
    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        *OBSERVED_DB_JOB_LOCALE.lock().unwrap() = Some((ctx.locale.clone(), nails::i18n::locale()));
        Ok(())
    }
}

// Rails: ActiveJob::Core#serialize and ActiveJob::ExecutionState#perform_now (locale)
// https://api.rubyonrails.org/v8.1.0/classes/ActiveJob/Core.html
#[test]
fn job_persists_and_restores_i18n_locale_through_database() {
    let _g = lock_and_reset();
    *OBSERVED_DB_JOB_LOCALE.lock().unwrap() = None;

    nails::i18n::store_yaml("es:\n  hello: \"hola\"\n").unwrap();

    let mut jobs = Jobs::default();
    nails_queue::install(&mut jobs);
    jobs.register::<LocaleCaptureJob>();
    nails::jobs::install(jobs);

    let id: i64 = nails::i18n::with_locale("es", || LocaleCaptureJob.perform_later()).unwrap().unwrap().provider_job_id().unwrap().parse().unwrap();

    // Verify the SQL row itself stored "es" before the worker runs under default "en".
    let stored_locale: Option<String> = with_connection(|c| c.query_row("SELECT locale FROM nails_jobs WHERE id = ?", &[id.to_value()])).unwrap();
    assert_eq!(stored_locale.as_deref(), Some("es"));
    assert_eq!(nails::i18n::locale(), "en");

    assert_eq!(work_off().unwrap(), 1);
    assert_eq!(OBSERVED_DB_JOB_LOCALE.lock().unwrap().as_ref(), Some(&("es".to_string(), "es".to_string())));
    assert_eq!(nails::i18n::locale(), "en");
}
