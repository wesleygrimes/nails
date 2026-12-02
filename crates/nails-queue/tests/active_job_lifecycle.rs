//! Comprehensive Active Job lifecycle tests: callbacks, halting, middleware,
//! error policies, panics, `.set()` builder, `perform_all_later`,
//! `EnqueueAfterCommit` across adapters, and `RecordRef<M>`.

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use chrono::TimeDelta;
use nails::db::ToValue;
use nails::jobs::{
    Attempts, Backoff, Callback, EnqueueAfterCommit, EnqueueCtx, EnqueueResult, EnqueueStatus, InlineAdapter, Job, JobCtx, JobEnvelope, JobError, Jobs,
    OnError, Perform, QueueAdapter, RecordRef, RetryPolicy, default_job_name, perform_all_later,
};
use nails::prelude::*;
use nails::record::with_connection;
use nails::testing::{freeze_time, travel};
use nails_queue::{DatabaseAdapter, work_off};
use serde::{Deserialize, Serialize};

static TEST_LOCK: Mutex<()> = Mutex::new(());
static TEST_DB: OnceLock<tempfile::TempDir> = OnceLock::new();

fn lock_and_reset() -> std::sync::MutexGuard<'static, ()> {
    let guard = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    TEST_DB.get_or_init(|| {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("active_job_lifecycle.sqlite3");
        nails::record::establish_connection(&db);
        with_connection(|c| {
            c.execute_batch(
                "CREATE TABLE IF NOT EXISTS items (
                    id INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL,
                    name varchar NOT NULL
                );
                CREATE TABLE IF NOT EXISTS other_items (
                    id INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL,
                    label varchar NOT NULL
                );",
            )
        })
        .unwrap();
        let _ = work_off();
        tmp
    });
    // Ensure nails_jobs exists and is empty before each test.
    let _ = with_connection(|c| {
        if c.table_exists("nails_jobs")? {
            c.execute("DELETE FROM nails_jobs", &[])?;
        }
        c.execute("DELETE FROM items", &[])?;
        c.execute("DELETE FROM other_items", &[])?;
        Ok(())
    });
    guard
}

fn events() -> &'static Mutex<Vec<String>> {
    static EVENTS: OnceLock<Mutex<Vec<String>>> = OnceLock::new();
    EVENTS.get_or_init(|| Mutex::new(Vec::new()))
}

fn clear_events() {
    events().lock().unwrap_or_else(|e| e.into_inner()).clear();
}

fn push_event(ev: impl Into<String>) {
    events().lock().unwrap_or_else(|e| e.into_inner()).push(ev.into());
}

fn take_events() -> Vec<String> {
    std::mem::take(&mut *events().lock().unwrap_or_else(|e| e.into_inner()))
}

// ---------------------------------------------------------------------------
// 1. Callbacks, halting, and middleware nesting order
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct CallbackJob {
    halt_enqueue: bool,
    halt_perform: bool,
    tag: String,
}

impl Job for CallbackJob {
    fn before_enqueue(&mut self, ctx: &mut EnqueueCtx) -> Result<Callback> {
        push_event("before_enqueue");
        if self.halt_enqueue {
            return Ok(Callback::Halt);
        }
        self.tag = format!("{}:enriched", self.tag);
        ctx.metadata.insert("trace_id".into(), "abc-123".into());
        Ok(Callback::Continue)
    }

    fn after_enqueue(&self, ctx: &EnqueueCtx) {
        let status = match &ctx.status {
            Some(EnqueueStatus::Enqueued { .. }) => "enqueued",
            Some(EnqueueStatus::Deferred) => "deferred",
            Some(EnqueueStatus::Halted) => "halted",
            Some(EnqueueStatus::Discarded) => "discarded",
            None => "none",
        };
        push_event(format!("after_enqueue:{status}"));
    }

    fn before_perform(&mut self, ctx: &mut JobCtx) -> Result<Callback> {
        push_event(format!("before_perform:{}", ctx.adapter_name()));
        if self.halt_perform {
            return Ok(Callback::Halt);
        }
        Ok(Callback::Continue)
    }

    fn around_perform(&mut self, ctx: &mut JobCtx, next: Perform<'_, Self>) -> Result<()> {
        push_event("job_around:before");
        let res = next.run(self, ctx);
        push_event("job_around:after");
        res
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        let trace = ctx.metadata.get("trace_id").map(String::as_str).unwrap_or("-");
        push_event(format!("perform:{}:{trace}", self.tag));
        Ok(())
    }

    fn after_perform(&self, _ctx: &JobCtx) {
        push_event("after_perform");
    }
}

#[test]
fn callbacks_halting_and_middleware_nesting() {
    let _g = lock_and_reset();
    clear_events();

    let mut jobs = Jobs::default();
    nails_queue::install(&mut jobs);
    jobs.register::<CallbackJob>()
        .around_perform(|ctx, next| {
            push_event(format!("mw1:before:{}", ctx.adapter_name()));
            let res = next.run(ctx);
            push_event("mw1:after");
            res
        })
        .around_perform(|ctx, next| {
            push_event("mw2:before");
            let res = next.run(ctx);
            push_event("mw2:after");
            res
        });
    nails::jobs::install(jobs);

    // 1. before_enqueue halt skips adapter & after_enqueue and returns Halted.
    let halted = CallbackJob { halt_enqueue: true, halt_perform: false, tag: "x".into() }.perform_later().unwrap();
    assert!(halted.is_halted());
    assert_eq!(halted.status, EnqueueStatus::Halted);
    assert_eq!(halted.provider_job_id(), None);
    assert_eq!(take_events(), vec!["before_enqueue"]);
    assert_eq!(work_off().unwrap(), 0);

    // 2. Full enqueue + perform lifecycle with middleware nesting order.
    let enqueued = CallbackJob { halt_enqueue: false, halt_perform: false, tag: "ok".into() }.perform_later().unwrap();
    assert!(enqueued.is_enqueued());
    assert!(enqueued.provider_job_id().is_some());
    assert_eq!(take_events(), vec!["before_enqueue", "after_enqueue:enqueued"]);

    assert_eq!(work_off().unwrap(), 1);
    assert_eq!(
        take_events(),
        vec![
            "mw1:before:NailsQueue",
            "mw2:before",
            "before_perform:NailsQueue",
            "job_around:before",
            "perform:ok:enriched:abc-123",
            "job_around:after",
            "after_perform",
            "mw2:after",
            "mw1:after",
        ]
    );

    // 3. before_perform halt skips around_perform, perform, and after_perform,
    //    while middleware still wraps and the row finishes cleanly.
    let h = CallbackJob { halt_enqueue: false, halt_perform: true, tag: "stop".into() }.perform_later().unwrap();
    let row_id: i64 = h.provider_job_id().unwrap().parse().unwrap();
    clear_events();
    assert_eq!(work_off().unwrap(), 1);
    assert_eq!(take_events(), vec!["mw1:before:NailsQueue", "mw2:before", "before_perform:NailsQueue", "mw2:after", "mw1:after"]);
    let (finished, failed): (bool, bool) = with_connection(|c| {
        let rows = c.query("SELECT finished_at IS NOT NULL, failed_at IS NOT NULL FROM nails_jobs WHERE id = ?", &[row_id.to_value()])?;
        Ok((rows[0].get_index(0)?, rows[0].get_index(1)?))
    })
    .unwrap();
    assert!(finished && !failed);

    // 4. perform_now uses adapter_name == "Inline".
    CallbackJob { halt_enqueue: false, halt_perform: false, tag: "now".into() }.perform_now().unwrap();
    assert_eq!(
        take_events(),
        vec![
            "mw1:before:Inline",
            "mw2:before",
            "before_perform:Inline",
            "job_around:before",
            "perform:now:-",
            "job_around:after",
            "after_perform",
            "mw2:after",
            "mw1:after",
        ]
    );
}

// ---------------------------------------------------------------------------
// 2. Error handling: Fail, Discard, Retry buckets, Unlimited, Backoff,
//    after_discard, on_deserialization_error, Error::custom / downcast_ref / source
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct TransientNetError(String);

impl fmt::Display for TransientNetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "transient: {}", self.0)
    }
}
impl std::error::Error for TransientNetError {}

#[derive(Debug)]
struct RateLimitError(u32);

impl fmt::Display for RateLimitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "rate limited ({}s)", self.0)
    }
}
impl std::error::Error for RateLimitError {}

#[derive(Debug)]
struct DiscardableError;

impl fmt::Display for DiscardableError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("permanently gone")
    }
}
impl std::error::Error for DiscardableError {}

#[derive(Serialize, Deserialize)]
struct PolicyJob {
    mode: String,
}

static MULTI_BUCKET_STEP: AtomicUsize = AtomicUsize::new(0);
static UNLIMITED_RUNS: AtomicUsize = AtomicUsize::new(0);

impl Job for PolicyJob {
    fn on_error(&self, _ctx: &JobCtx, err: &Error) -> OnError {
        if err.downcast_ref::<DiscardableError>().is_some() {
            return OnError::discard();
        }
        if err.downcast_ref::<TransientNetError>().is_some() {
            return RetryPolicy::new(Backoff::Custom(Duration::from_secs(10)), Attempts::Max(2)).bucket("transient").queue("retries").priority(7).into_action();
        }
        if err.downcast_ref::<RateLimitError>().is_some() {
            return RetryPolicy::new(Backoff::Custom(Duration::from_secs(5)), Attempts::Max(3)).bucket("rate_limit").into_action();
        }
        if self.mode == "unlimited" {
            return RetryPolicy::new(Backoff::Custom(Duration::from_secs(1)), Attempts::Unlimited).bucket("unlimited").into_action();
        }
        OnError::fail()
    }

    fn after_discard(&self, ctx: &JobCtx, err: &Error) {
        push_event(format!("after_discard:{}:{}:exec={}", self.mode, err, ctx.executions));
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        match self.mode.as_str() {
            "fail" => Err(Error::Other("boom".into())),
            "discard" => Err(Error::custom(DiscardableError)),
            "buckets" => {
                let n = MULTI_BUCKET_STEP.fetch_add(1, Ordering::SeqCst);
                // Sequence: transient(#1) -> rate_limit(#1) -> rate_limit(#2) -> transient(#2, exhausts max=2!)
                match n {
                    0 | 3 => Err(Error::custom(TransientNetError(format!("step-{n}")))),
                    _ => Err(Error::custom(RateLimitError(5))),
                }
            }
            "unlimited" => {
                let n = UNLIMITED_RUNS.fetch_add(1, Ordering::SeqCst);
                if n < 5 { Err(Error::Other(format!("try-{n}"))) } else { Ok(()) }
            }
            _ => Ok(()),
        }
    }
}

#[derive(Serialize, Deserialize)]
struct DeserFailJob {
    required_num: u64,
}
impl Job for DeserFailJob {
    fn on_deserialization_error(_ctx: &JobCtx, _err: &Error) -> OnError {
        push_event("deser_fail");
        OnError::Fail
    }
    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct DeserDiscardJob {
    required_num: u64,
}
impl Job for DeserDiscardJob {
    fn on_deserialization_error(_ctx: &JobCtx, _err: &Error) -> OnError {
        push_event("deser_discard");
        OnError::Discard
    }
    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct DeserRetryJob {
    required_num: u64,
}
impl Job for DeserRetryJob {
    fn on_deserialization_error(_ctx: &JobCtx, _err: &Error) -> OnError {
        push_event("deser_retry");
        OnError::retry(Backoff::Custom(Duration::from_secs(2)), 2)
    }
    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        Ok(())
    }
}

#[test]
fn error_policies_buckets_backoff_deserialization_and_custom_errors() {
    let _g = lock_and_reset();
    clear_events();
    MULTI_BUCKET_STEP.store(0, Ordering::SeqCst);
    UNLIMITED_RUNS.store(0, Ordering::SeqCst);

    // Error::custom + downcast_ref + std::error::Error::source
    let err = Error::custom(TransientNetError("reset".into()));
    assert!(err.downcast_ref::<TransientNetError>().is_some());
    assert!(err.downcast_ref::<RateLimitError>().is_none());
    assert!(err.class_name().ends_with("TransientNetError"));
    let src = std::error::Error::source(&err).expect("Error::Custom must expose source()");
    assert_eq!(src.to_string(), "transient: reset");

    let job_err = Error::Job(JobError::Unsupported("nope".into()));
    assert_eq!(job_err.class_name(), "NotImplementedError");
    assert!(std::error::Error::source(&job_err).is_some());

    // Backoff deterministic calculations
    assert_eq!(Backoff::Fixed { delay: Duration::from_secs(10), jitter: 0.2 }.compute_with_random(1, 0.5), Duration::from_secs(11));
    assert_eq!(Backoff::Polynomial { jitter: 0.0 }.compute_with_random(2, 0.0), Duration::from_secs(18));
    let exp = Backoff::exponential(Duration::from_secs(2), Duration::from_secs(10)).with_jitter(0.0);
    assert_eq!(exp.compute_with_random(1, 0.0), Duration::from_secs(2));
    assert_eq!(exp.compute_with_random(2, 0.0), Duration::from_secs(4));
    assert_eq!(exp.compute_with_random(3, 0.0), Duration::from_secs(8));
    assert_eq!(exp.compute_with_random(4, 0.0), Duration::from_secs(10)); // capped at max
    assert_eq!(Backoff::Custom(Duration::from_millis(250)).compute_with_random(99, 1.0), Duration::from_millis(250));

    let mut jobs = Jobs::default();
    nails_queue::install(&mut jobs);
    jobs.register::<PolicyJob>().register::<DeserFailJob>().register::<DeserDiscardJob>().register::<DeserRetryJob>();
    nails::jobs::install(jobs);

    // OnError::Fail -> fails immediately & calls after_discard
    let fail_id: i64 = PolicyJob { mode: "fail".into() }.perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();
    assert_eq!(work_off().unwrap(), 1);
    assert_eq!(take_events(), vec!["after_discard:fail:boom:exec=1"]);
    let (attempts, finished, failed): (i64, bool, bool) = with_connection(|c| {
        let r = &c.query("SELECT attempts, finished_at IS NOT NULL, failed_at IS NOT NULL FROM nails_jobs WHERE id = ?", &[fail_id.to_value()])?[0];
        Ok((r.get_index(0)?, r.get_index(1)?, r.get_index(2)?))
    })
    .unwrap();
    assert_eq!((attempts, finished, failed), (1, false, true));

    // OnError::Discard -> finished_at set, failed_at NULL, after_discard called
    let disc_id: i64 = PolicyJob { mode: "discard".into() }.perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();
    assert_eq!(work_off().unwrap(), 1);
    assert_eq!(take_events(), vec!["after_discard:discard:permanently gone:exec=1"]);
    let (attempts, finished, failed): (i64, bool, bool) = with_connection(|c| {
        let r = &c.query("SELECT attempts, finished_at IS NOT NULL, failed_at IS NOT NULL FROM nails_jobs WHERE id = ?", &[disc_id.to_value()])?[0];
        Ok((r.get_index(0)?, r.get_index(1)?, r.get_index(2)?))
    })
    .unwrap();
    assert_eq!((attempts, finished, failed), (1, true, false));

    // Per-bucket exception_executions + queue/priority overrides + exhaustion calls after_discard
    freeze_time(|| {
        let bucket_id: i64 = PolicyJob { mode: "buckets".into() }.perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();
        // Run 1: transient #1 -> rescheduled +10s on queue "retries" priority 7
        assert_eq!(work_off().unwrap(), 1);
        assert!(take_events().is_empty());
        let (queue, prio, attempts, exc_json): (String, i32, i64, String) = with_connection(|c| {
            let r = &c.query("SELECT queue, priority, attempts, exception_executions FROM nails_jobs WHERE id = ?", &[bucket_id.to_value()])?[0];
            Ok((r.get_index(0)?, r.get_index(1)?, r.get_index(2)?, r.get_index(3)?))
        })
        .unwrap();
        assert_eq!(queue, "retries");
        assert_eq!(prio, 7);
        assert_eq!(attempts, 1);
        assert_eq!(serde_json::from_str::<serde_json::Value>(&exc_json).unwrap(), serde_json::json!({"transient": 1}));

        // Run 2 (+10s): rate_limit #1 -> rescheduled +5s
        travel(Duration::from_secs(10), || {
            assert_eq!(work_off().unwrap(), 1);
            let exc_json: String =
                with_connection(|c| c.query("SELECT exception_executions FROM nails_jobs WHERE id = ?", &[bucket_id.to_value()])?[0].get_index(0)).unwrap();
            assert_eq!(serde_json::from_str::<serde_json::Value>(&exc_json).unwrap(), serde_json::json!({"transient": 1, "rate_limit": 1}));

            // Run 3 (+5s): rate_limit #2 -> rescheduled +5s
            travel(Duration::from_secs(5), || {
                assert_eq!(work_off().unwrap(), 1);
                let exc_json: String =
                    with_connection(|c| c.query("SELECT exception_executions FROM nails_jobs WHERE id = ?", &[bucket_id.to_value()])?[0].get_index(0)).unwrap();
                assert_eq!(serde_json::from_str::<serde_json::Value>(&exc_json).unwrap(), serde_json::json!({"transient": 1, "rate_limit": 2}));

                // Run 4 (+5s): transient #2 -> exhausts transient max(2), calls after_discard, marks failed!
                travel(Duration::from_secs(5), || {
                    assert_eq!(work_off().unwrap(), 1);
                    assert_eq!(take_events(), vec!["after_discard:buckets:transient: step-3:exec=4"]);
                    let (attempts, failed): (i64, bool) = with_connection(|c| {
                        let r = &c.query("SELECT attempts, failed_at IS NOT NULL FROM nails_jobs WHERE id = ?", &[bucket_id.to_value()])?[0];
                        Ok((r.get_index(0)?, r.get_index(1)?))
                    })
                    .unwrap();
                    assert_eq!((attempts, failed), (4, true));
                });
            });
        });
    });

    // Attempts::Unlimited retries 5 times then succeeds on attempt 6
    freeze_time(|| {
        let unlim_id: i64 = PolicyJob { mode: "unlimited".into() }.perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();
        for step in 0..6 {
            travel(Duration::from_secs(step), || {
                assert_eq!(work_off().unwrap(), 1);
            });
        }
        let (attempts, finished, failed): (i64, bool, bool) = with_connection(|c| {
            let r = &c.query("SELECT attempts, finished_at IS NOT NULL, failed_at IS NOT NULL FROM nails_jobs WHERE id = ?", &[unlim_id.to_value()])?[0];
            Ok((r.get_index(0)?, r.get_index(1)?, r.get_index(2)?))
        })
        .unwrap();
        assert_eq!((attempts, finished, failed), (6, true, false));
    });

    // on_deserialization_error with malformed JSON for Fail, Discard, Retry
    let insert_malformed = |class_name: &str| -> i64 {
        let now = nails::now();
        with_connection(|c| {
            c.query_row(
                "INSERT INTO nails_jobs (job_id, queue, priority, class_name, arguments, scheduled_at, created_at)
                 VALUES (?, 'default', 0, ?, ?, ?, ?) RETURNING id",
                &[class_name.to_value(), class_name.to_value(), "{\"wrong_field\":true}".to_value(), now.to_value(), now.to_value()],
            )
        })
        .unwrap()
    };

    let df = insert_malformed(DeserFailJob::name());
    let dd = insert_malformed(DeserDiscardJob::name());
    let dr = insert_malformed(DeserRetryJob::name());

    freeze_time(|| {
        assert_eq!(work_off().unwrap(), 3);
        assert_eq!(take_events(), vec!["deser_fail", "deser_discard", "deser_retry"]);

        let state = |id: i64| -> (i64, bool, bool) {
            with_connection(|c| {
                let r = &c.query("SELECT attempts, finished_at IS NOT NULL, failed_at IS NOT NULL FROM nails_jobs WHERE id = ?", &[id.to_value()])?[0];
                Ok((r.get_index(0)?, r.get_index(1)?, r.get_index(2)?))
            })
            .unwrap()
        };
        assert_eq!(state(df), (1, false, true));
        assert_eq!(state(dd), (1, true, false));
        assert_eq!(state(dr), (1, false, false)); // rescheduled for retry #2

        travel(Duration::from_secs(2), || {
            assert_eq!(work_off().unwrap(), 1);
        });
        assert_eq!(take_events(), vec!["deser_retry"]);
        assert_eq!(state(dr), (2, false, true)); // exhausted max=2
    });
}

// ---------------------------------------------------------------------------
// 3. Panics: catch_unwind, fail without retrying, preserve original arguments
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct PanickingJob {
    state: String,
}

impl Job for PanickingJob {
    fn on_error(&self, _ctx: &JobCtx, _err: &Error) -> OnError {
        // Must NOT be consulted on panic!
        OnError::retry_fixed(Duration::from_secs(1), 5)
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        self.state = "mutated_before_panic".into();
        panic!("boom inside perform");
    }
}

#[test]
fn panic_caught_fails_without_retry_and_preserves_arguments() {
    let _g = lock_and_reset();

    let mut jobs = Jobs::default();
    nails_queue::install(&mut jobs);
    jobs.register::<PanickingJob>();
    nails::jobs::install(jobs);

    let id: i64 = PanickingJob { state: "original".into() }.perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();
    assert_eq!(work_off().unwrap(), 1);

    let (attempts, failed, last_error, arguments): (i64, bool, String, String) = with_connection(|c| {
        let r = &c.query("SELECT attempts, failed_at IS NOT NULL, last_error, arguments FROM nails_jobs WHERE id = ?", &[id.to_value()])?[0];
        Ok((r.get_index(0)?, r.get_index(1)?, r.get_index(2)?, r.get_index(3)?))
    })
    .unwrap();
    assert_eq!(attempts, 1);
    assert!(failed);
    assert!(last_error.contains("job panicked: boom inside perform"), "got: {last_error}");
    assert_eq!(serde_json::from_str::<serde_json::Value>(&arguments).unwrap(), serde_json::json!({"state": "original"}));

    // perform_now also catches panics cleanly instead of unwinding the caller.
    let err = PanickingJob { state: "inline".into() }.perform_now().unwrap_err();
    assert!(err.to_string().contains("job panicked: boom inside perform"), "got: {err}");
}

// ---------------------------------------------------------------------------
// 4. `.set()` builder, dynamic queue/priority, queue_prefix/delimiter/default_priority
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct DynamicJob {
    tier: String,
    custom_priority: Option<i32>,
}

impl Job for DynamicJob {
    fn queue(&self) -> &str {
        if self.tier == "vip" { "vip" } else { "default" }
    }

    fn priority(&self) -> Option<i32> {
        self.custom_priority
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        push_event(format!("ran:{}:{}", ctx.queue_name, ctx.priority));
        Ok(())
    }
}

#[test]
fn set_builder_dynamic_queue_priority_and_prefixes() {
    let _g = lock_and_reset();
    clear_events();

    let mut jobs = Jobs::default();
    nails_queue::install(&mut jobs);
    jobs.register::<DynamicJob>().queue_prefix("prod").queue_delimiter(":").default_priority(10);
    nails::jobs::install(jobs);

    freeze_time(|| {
        let base_time = nails::now();

        // Dynamic queue + default_priority applied when job.priority() returns None
        let j1 = DynamicJob { tier: "vip".into(), custom_priority: None }.perform_later().unwrap();
        assert_eq!(j1.queue_name, "prod:vip");
        assert_eq!(j1.priority, 10);

        // Explicit Some(0) from Job::priority(&self) is NOT overwritten by default_priority(10)
        let j_zero = DynamicJob { tier: "std".into(), custom_priority: Some(0) }.perform_later().unwrap();
        assert_eq!(j_zero.queue_name, "prod:default");
        assert_eq!(j_zero.priority, 0);

        // Non-zero dynamic priority overrides default_priority
        let j2 = DynamicJob { tier: "std".into(), custom_priority: Some(-5) }.perform_later().unwrap();
        assert_eq!(j2.queue_name, "prod:default");
        assert_eq!(j2.priority, -5);

        // .set() overrides queue, explicit priority(0) is NOT overwritten by default_priority, and .wait()
        let j3 = DynamicJob { tier: "std".into(), custom_priority: Some(-5) }
            .set()
            .queue("mailers")
            .priority(0)
            .wait(Duration::from_secs(60))
            .perform_later()
            .unwrap();
        assert_eq!(j3.queue_name, "prod:mailers");
        assert_eq!(j3.priority, 0);
        assert_eq!(j3.scheduled_at, Some(base_time + TimeDelta::seconds(60)));

        // .set().wait_until()
        let target = base_time + TimeDelta::seconds(3600);
        let j4 = DynamicJob { tier: "std".into(), custom_priority: None }.set().wait_until(target).perform_later().unwrap();
        assert_eq!(j4.scheduled_at, Some(target));

        // .set().perform_now()
        DynamicJob { tier: "std".into(), custom_priority: None }.set().queue("urgent").priority(-3).perform_now().unwrap();
        assert_eq!(take_events(), vec!["ran:prod:urgent:-3"]);
    });
}

// ---------------------------------------------------------------------------
// 5. perform_all_later: heterogeneous, skips callbacks, tx partition, >500 batch
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct BulkA {
    n: usize,
}
impl Job for BulkA {
    fn before_enqueue(&mut self, _ctx: &mut EnqueueCtx) -> Result<Callback> {
        push_event("bulk_a_before_enqueue");
        Ok(Callback::Continue)
    }
    fn after_enqueue(&self, _ctx: &EnqueueCtx) {
        push_event("bulk_a_after_enqueue");
    }
    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct BulkDeferred {
    label: String,
}
impl Job for BulkDeferred {
    fn enqueue_after_transaction_commit() -> EnqueueAfterCommit {
        EnqueueAfterCommit::Always
    }
    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        Ok(())
    }
}

#[test]
fn perform_all_later_heterogeneous_callbacks_tx_partition_and_chunked_batch() {
    let _g = lock_and_reset();
    clear_events();

    let mut jobs = Jobs::default();
    nails_queue::install(&mut jobs);
    jobs.register::<BulkA>().register::<BulkDeferred>();
    nails::jobs::install(jobs);

    // 1. Inside transaction: partition immediate (DatabaseAdapter AdapterDefault) vs Always-deferred
    let outcomes = nails::transaction(|| {
        let res = perform_all_later([
            BulkDeferred { label: "first".into() }.into_pending()?,
            BulkA { n: 1 }.set().queue("high").priority(-2).into_pending()?,
            BulkDeferred { label: "third".into() }.into_pending()?,
        ])?;
        // Immediate job is visible inside tx; deferred jobs are not yet inserted!
        let count: i64 = with_connection(|c| c.query_row("SELECT COUNT(*) FROM nails_jobs", &[]))?;
        assert_eq!(count, 1);
        Ok(res)
    })
    .unwrap();

    assert_eq!(outcomes.len(), 3);
    assert!(outcomes[0].is_deferred());
    assert!(outcomes[1].is_enqueued());
    assert_eq!(outcomes[1].queue_name, "high");
    assert_eq!(outcomes[1].priority, -2);
    assert!(outcomes[2].is_deferred());
    // Callbacks were skipped!
    assert!(take_events().is_empty());

    // After commit, all 3 rows exist in nails_jobs!
    let count: i64 = with_connection(|c| c.query_row("SELECT COUNT(*) FROM nails_jobs", &[])).unwrap();
    assert_eq!(count, 3);

    // 2. Chunked batch insert (> 500 rows)
    with_connection(|c| c.execute("DELETE FROM nails_jobs", &[])).unwrap();
    let batch: Vec<_> = (0..550).map(|n| BulkA { n }.into_pending().unwrap()).collect();
    let results = perform_all_later(batch).unwrap();
    assert_eq!(results.len(), 550);
    assert!(results.iter().all(|r| r.is_enqueued() && r.provider_job_id().is_some()));
    let db_count: i64 = with_connection(|c| c.query_row("SELECT COUNT(*) FROM nails_jobs", &[])).unwrap();
    assert_eq!(db_count, 550);
}

// ---------------------------------------------------------------------------
// 6. EnqueueAfterCommit across DatabaseAdapter, custom QueueAdapter, InlineAdapter
// ---------------------------------------------------------------------------

#[derive(Default)]
struct MemoryExternalAdapter {
    enqueued: Arc<Mutex<Vec<JobEnvelope>>>,
}

impl QueueAdapter for MemoryExternalAdapter {
    fn name(&self) -> &'static str {
        "MemoryExternal"
    }

    fn enqueue(&self, job: &JobEnvelope) -> Result<EnqueueResult> {
        let mut q = self.enqueued.lock().unwrap();
        q.push(job.clone());
        Ok(EnqueueResult::Enqueued(Some(format!("ext-{}", q.len()))))
    }

    fn enqueue_at(&self, job: &JobEnvelope, _at: DateTime) -> Result<EnqueueResult> {
        self.enqueue(job)
    }
    // Inherits `enqueue_after_transaction_commit_default() -> true`!
}

#[derive(Serialize, Deserialize)]
struct DefaultCommitJob {
    id: usize,
}
impl Job for DefaultCommitJob {
    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        push_event(format!("default_ran:{}", self.id));
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct AlwaysCommitJob {
    id: usize,
}
impl Job for AlwaysCommitJob {
    fn enqueue_after_transaction_commit() -> EnqueueAfterCommit {
        EnqueueAfterCommit::Always
    }
    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        push_event(format!("always_ran:{}", self.id));
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct NeverCommitJob {
    id: usize,
}
impl Job for NeverCommitJob {
    fn enqueue_after_transaction_commit() -> EnqueueAfterCommit {
        EnqueueAfterCommit::Never
    }
    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        push_event(format!("never_ran:{}", self.id));
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct InlineRetryJob {
    zero_delay: bool,
}
static INLINE_RETRY_COUNT: AtomicUsize = AtomicUsize::new(0);
impl Job for InlineRetryJob {
    fn on_error(&self, _ctx: &JobCtx, _err: &Error) -> OnError {
        let wait = if self.zero_delay { Backoff::Custom(Duration::ZERO) } else { Backoff::Custom(Duration::from_secs(5)) };
        OnError::retry(wait, 3)
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        let n = INLINE_RETRY_COUNT.fetch_add(1, Ordering::SeqCst);
        if n < 2 { Err(Error::Other("try again".into())) } else { Ok(()) }
    }
}

#[test]
fn enqueue_after_commit_across_database_custom_and_inline_adapters() {
    let _g = lock_and_reset();
    clear_events();

    // A) DatabaseAdapter: AdapterDefault inserts atomically inside tx (rolls back on Err!)
    let mut db_jobs = Jobs::default();
    db_jobs.adapter(Arc::new(DatabaseAdapter::new())).register::<DefaultCommitJob>().register::<AlwaysCommitJob>().register::<NeverCommitJob>();
    nails::jobs::install(db_jobs);

    let rolled_back: Result<()> = nails::transaction(|| {
        let j_def = DefaultCommitJob { id: 1 }.perform_later()?;
        assert!(j_def.is_enqueued(), "DatabaseAdapter AdapterDefault inserts inside tx");
        let j_alw = AlwaysCommitJob { id: 2 }.perform_later()?;
        assert!(j_alw.is_deferred(), "Always defers until after_commit");
        let j_nev = NeverCommitJob { id: 3 }.perform_later()?;
        assert!(j_nev.is_enqueued(), "Never inserts immediately");
        let in_tx_count: i64 = with_connection(|c| c.query_row("SELECT COUNT(*) FROM nails_jobs", &[]))?;
        assert_eq!(in_tx_count, 2);
        Err(Error::Other("rollback".into()))
    });
    assert!(rolled_back.is_err());
    let after_rb_count: i64 = with_connection(|c| c.query_row("SELECT COUNT(*) FROM nails_jobs", &[])).unwrap();
    assert_eq!(after_rb_count, 0, "rolled-back DB rows & deferred callbacks must leave 0 rows");

    nails::transaction(|| {
        assert!(DefaultCommitJob { id: 10 }.perform_later()?.is_enqueued());
        assert!(AlwaysCommitJob { id: 20 }.perform_later()?.is_deferred());
        Ok(())
    })
    .unwrap();
    let after_commit_count: i64 = with_connection(|c| c.query_row("SELECT COUNT(*) FROM nails_jobs", &[])).unwrap();
    assert_eq!(after_commit_count, 2);

    // B) Custom external QueueAdapter: AdapterDefault auto-defers (drops on rollback, enqueues on commit); Never enqueues immediately
    let ext = Arc::new(MemoryExternalAdapter::default());
    let ext_q = ext.enqueued.clone();
    let mut ext_jobs = Jobs::default();
    ext_jobs.adapter(ext).register::<DefaultCommitJob>().register::<AlwaysCommitJob>().register::<NeverCommitJob>();
    nails::jobs::install(ext_jobs);

    let rb: Result<()> = nails::transaction(|| {
        assert!(DefaultCommitJob { id: 1 }.perform_later()?.is_deferred());
        assert!(NeverCommitJob { id: 2 }.perform_later()?.is_enqueued());
        assert_eq!(ext_q.lock().unwrap().len(), 1);
        Err(Error::Other("abort".into()))
    });
    assert!(rb.is_err());
    assert_eq!(ext_q.lock().unwrap().len(), 1, "deferred job dropped on rollback; Never job stayed");
    assert_eq!(ext_q.lock().unwrap()[0].job_class, NeverCommitJob::name());

    ext_q.lock().unwrap().clear();
    nails::transaction(|| {
        assert!(DefaultCommitJob { id: 3 }.perform_later()?.is_deferred());
        assert_eq!(ext_q.lock().unwrap().len(), 0, "not enqueued before commit");
        Ok(())
    })
    .unwrap();
    assert_eq!(ext_q.lock().unwrap().len(), 1, "enqueued after commit");
    assert_eq!(ext_q.lock().unwrap()[0].job_class, DefaultCommitJob::name());

    // C) InlineAdapter: executes immediately inside tx without deferring, rejects enqueue_at, handles zero vs future retry
    let mut inline_jobs = Jobs::default();
    inline_jobs.adapter(Arc::new(InlineAdapter)).register::<DefaultCommitJob>().register::<InlineRetryJob>();
    nails::jobs::install(inline_jobs);

    clear_events();
    nails::transaction(|| {
        let r = DefaultCommitJob { id: 99 }.perform_later()?;
        assert!(r.is_enqueued());
        assert_eq!(take_events(), vec!["default_ran:99"], "InlineAdapter executes immediately inside tx");
        Ok(())
    })
    .unwrap();

    // enqueue_at rejected with JobError::Unsupported
    let delayed = DefaultCommitJob { id: 100 }.set().wait(Duration::from_secs(10)).perform_later();
    assert!(matches!(delayed, Err(Error::Job(JobError::Unsupported(_)))));

    // InlineAdapter retry with Duration::ZERO succeeds inline
    INLINE_RETRY_COUNT.store(0, Ordering::SeqCst);
    InlineRetryJob { zero_delay: true }.perform_later().unwrap();
    assert_eq!(INLINE_RETRY_COUNT.load(Ordering::SeqCst), 3);

    // InlineAdapter retry with future delay returns JobError::Unsupported
    INLINE_RETRY_COUNT.store(0, Ordering::SeqCst);
    let future_retry = InlineRetryJob { zero_delay: false }.perform_later();
    assert!(matches!(future_retry, Err(Error::Job(JobError::Unsupported(_)))));
}

// ---------------------------------------------------------------------------
// 7. RecordRef<M>: unsaved/non-positive rejection, model mismatch, load & load_all
// ---------------------------------------------------------------------------

#[nails::model]
#[derive(Debug, Clone, Default)]
pub struct Item {
    pub id: i64,
    pub name: String,
}
impl Validations for Item {}

#[nails::model]
#[derive(Debug, Clone, Default)]
pub struct OtherItem {
    pub id: i64,
    pub label: String,
}
impl Validations for OtherItem {}

#[test]
fn record_ref_validation_serialization_and_batch_loading() {
    let _g = lock_and_reset();

    // Rejects unsaved model & non-positive IDs
    let unsaved = Item { name: "draft".into(), ..Item::default() };
    assert!(matches!(RecordRef::of(&unsaved), Err(Error::Job(JobError::Serialization(_)))));
    assert!(matches!(RecordRef::<Item>::new(0), Err(Error::Job(JobError::Serialization(_)))));
    assert!(matches!(RecordRef::<Item>::new(-42), Err(Error::Job(JobError::Serialization(_)))));

    let mut a = Item { name: "alpha".into(), ..Item::default() };
    a.save().unwrap();
    let mut b = Item { name: "beta".into(), ..Item::default() };
    b.save().unwrap();

    let ref_a = RecordRef::of(&a).unwrap();
    let ref_b = RecordRef::of(&b).unwrap();

    // JSON wire shape {"model": "Item", "id": ...}
    let json = serde_json::to_value(ref_a).unwrap();
    assert_eq!(json, serde_json::json!({ "model": "Item", "id": a.id }));
    let decoded: RecordRef<Item> = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(decoded, ref_a);

    // Rejects mismatched model name & non-positive ID on deserialize
    assert!(serde_json::from_value::<RecordRef<OtherItem>>(json).is_err());
    assert!(serde_json::from_value::<RecordRef<Item>>(serde_json::json!({ "model": "Item", "id": 0 })).is_err());
    assert!(serde_json::from_value::<RecordRef<Item>>(serde_json::json!({ "model": "Item", "id": -1 })).is_err());

    // Single load
    let loaded_a = ref_a.load().unwrap();
    assert_eq!(loaded_a.name, "alpha");

    // Batch load_all preserves order & duplicates
    assert!(RecordRef::<Item>::load_all(&[]).unwrap().is_empty());
    let batch = RecordRef::load_all(&[ref_b, ref_a, ref_b]).unwrap();
    let names: Vec<&str> = batch.iter().map(|i| i.name.as_str()).collect();
    assert_eq!(names, vec!["beta", "alpha", "beta"]);

    // Missing ID returns Error::RecordNotFound
    let missing = RecordRef::<Item>::new(999_999).unwrap();
    assert!(matches!(RecordRef::load_all(&[ref_a, missing]), Err(Error::RecordNotFound(_))));
}

// ---------------------------------------------------------------------------
// 8. default_job_name for non-generic vs generic types
// ---------------------------------------------------------------------------

struct PlainNameJob;
struct GenericNameJob<T>(std::marker::PhantomData<T>);

#[test]
fn default_job_name_handles_plain_and_generic_types() {
    assert_eq!(default_job_name::<PlainNameJob>(), "PlainNameJob");
    let generic = default_job_name::<GenericNameJob<Item>>();
    assert!(generic.contains("GenericNameJob<"), "generic job name must keep full path, got: {generic}");
}

// ---------------------------------------------------------------------------
// 9. perform_now retry/continuation rescheduling, serde panic catching,
//    after_discard panic escalation, and adapter.is_stopping() wiring
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct PerformNowRetryJob {
    label: String,
}

impl Job for PerformNowRetryJob {
    fn on_error(&self, _ctx: &JobCtx, _err: &Error) -> OnError {
        RetryPolicy::new(Backoff::Custom(Duration::from_secs(30)), Attempts::Max(3)).into_action()
    }

    fn after_discard(&self, _ctx: &JobCtx, _err: &Error) {
        push_event("unexpected_after_discard");
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        push_event(format!("retry_job:exec={}", ctx.executions));
        if ctx.executions == 1 { Err(Error::Other("transient".into())) } else { Ok(()) }
    }
}

#[derive(Serialize, Deserialize)]
struct PerformNowIsolatedJob {
    label: String,
}

impl Job for PerformNowIsolatedJob {
    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        ctx.step("first", |_| {
            push_event("isolated:first");
            Ok(())
        })?;
        ctx.step_isolated("second", (), |_| {
            push_event("isolated:second");
            Ok(())
        })
    }
}

#[test]
fn perform_now_reschedules_retries_and_continuations_via_active_adapter() {
    let _g = lock_and_reset();
    clear_events();

    let mut jobs = Jobs::default();
    nails_queue::install(&mut jobs);
    jobs.register::<PerformNowRetryJob>().register::<PerformNowIsolatedJob>();
    nails::jobs::install(jobs);

    freeze_time(|| {
        // 1. OnError::Retry via perform_now() reschedules into DB queue without calling after_discard.
        PerformNowRetryJob { label: "r1".into() }.perform_now().unwrap();
        assert_eq!(take_events(), vec!["retry_job:exec=1"]);
        let pending: i64 = with_connection(|c| c.query_row("SELECT COUNT(*) FROM nails_jobs WHERE finished_at IS NULL AND failed_at IS NULL", &[])).unwrap();
        assert_eq!(pending, 1);

        travel(Duration::from_secs(31), || {
            assert_eq!(work_off().unwrap(), 1);
        });
        assert_eq!(take_events(), vec!["retry_job:exec=2"]);

        // 2. step_isolated via perform_now() reschedules remaining step into DB queue.
        with_connection(|c| c.execute("DELETE FROM nails_jobs", &[])).unwrap();
        PerformNowIsolatedJob { label: "iso".into() }.perform_now().unwrap();
        assert_eq!(take_events(), vec!["isolated:first"]);
        let pending: i64 = with_connection(|c| c.query_row("SELECT COUNT(*) FROM nails_jobs WHERE finished_at IS NULL AND failed_at IS NULL", &[])).unwrap();
        assert_eq!(pending, 1);

        travel(Duration::from_secs(10), || {
            assert_eq!(work_off().unwrap(), 1);
        });
        assert_eq!(take_events(), vec!["isolated:second"]);
    });
}

struct PanickingDeserJob {
    boom: bool,
}

impl Serialize for PanickingDeserJob {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serde_json::json!({ "boom": self.boom }).serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for PanickingDeserJob {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let v = serde_json::Value::deserialize(deserializer)?;
        let boom = v.get("boom").and_then(serde_json::Value::as_bool).unwrap_or(false);
        if boom {
            panic!("custom deserialize exploded");
        }
        Ok(Self { boom })
    }
}

impl Job for PanickingDeserJob {
    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct PanickingAfterDiscardJob;

impl Job for PanickingAfterDiscardJob {
    fn on_error(&self, _ctx: &JobCtx, _err: &Error) -> OnError {
        OnError::Discard
    }

    fn after_discard(&self, _ctx: &JobCtx, _err: &Error) {
        panic!("after_discard hook exploded");
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        Err(Error::Other("trigger discard".into()))
    }
}

#[test]
fn custom_deserialize_and_after_discard_panics_return_failed() {
    let _g = lock_and_reset();

    let mut jobs = Jobs::default();
    nails_queue::install(&mut jobs);
    jobs.register::<PanickingDeserJob>().register::<PanickingAfterDiscardJob>();
    nails::jobs::install(jobs);

    // 1. Custom Deserialize panic does not unwind the worker thread; row is marked failed.
    let deser_id: i64 = PanickingDeserJob { boom: true }.perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();
    assert_eq!(work_off().unwrap(), 1);
    let (failed, last_err): (bool, String) = with_connection(|c| {
        let r = &c.query("SELECT failed_at IS NOT NULL, last_error FROM nails_jobs WHERE id = ?", &[deser_id.to_value()])?[0];
        Ok((r.get_index(0)?, r.get_index(1)?))
    })
    .unwrap();
    assert!(failed);
    assert!(last_err.contains("custom deserialize exploded"), "got: {last_err}");

    // 2. after_discard panic overrides OnError::Discard -> Failed (failed_at IS NOT NULL).
    let discard_id: i64 = PanickingAfterDiscardJob.perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();
    assert_eq!(work_off().unwrap(), 1);
    let (failed, finished, last_err): (bool, bool, String) = with_connection(|c| {
        let r = &c.query("SELECT failed_at IS NOT NULL, finished_at IS NOT NULL, last_error FROM nails_jobs WHERE id = ?", &[discard_id.to_value()])?[0];
        Ok((r.get_index(0)?, r.get_index(1)?, r.get_index(2)?))
    })
    .unwrap();
    assert!(failed, "after_discard panic must mark row failed");
    assert!(!finished, "after_discard panic must not mark row finished/discarded");
    assert!(last_err.contains("after_discard hook exploded"), "got: {last_err}");
}

static ADAPTER_STOP_FLAG: OnceLock<Arc<std::sync::atomic::AtomicBool>> = OnceLock::new();

#[derive(Serialize, Deserialize)]
struct AdapterStoppingJob;

impl Job for AdapterStoppingJob {
    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        ctx.step("first", |_| {
            push_event("adapter_stop:first");
            if let Some(flag) = ADAPTER_STOP_FLAG.get() {
                flag.store(true, Ordering::Release);
            }
            Ok(())
        })?;
        ctx.step("second", |_| {
            push_event("adapter_stop:second");
            Ok(())
        })
    }
}

#[test]
fn adapter_is_stopping_interrupts_continuation_checkpoint() {
    let _g = lock_and_reset();
    clear_events();

    let stop_flag = ADAPTER_STOP_FLAG.get_or_init(|| Arc::new(std::sync::atomic::AtomicBool::new(false))).clone();
    stop_flag.store(false, Ordering::Release);

    let mut jobs = Jobs::default();
    nails_queue::install(&mut jobs);
    jobs.adapter(Arc::new(DatabaseAdapter::with_stop_flag(stop_flag.clone()))).register::<AdapterStoppingJob>();
    nails::jobs::install(jobs);

    freeze_time(|| {
        AdapterStoppingJob.perform_later().unwrap();
        assert_eq!(work_off().unwrap(), 1);
        assert_eq!(take_events(), vec!["adapter_stop:first"]);
        let pending: i64 = with_connection(|c| c.query_row("SELECT COUNT(*) FROM nails_jobs WHERE finished_at IS NULL AND failed_at IS NULL", &[])).unwrap();
        assert_eq!(pending, 1, "adapter.is_stopping() must interrupt before step 'second'");

        // Clear stop flag, advance past resume_wait, and finish step 'second'.
        stop_flag.store(false, Ordering::Release);
        travel(Duration::from_secs(10), || {
            assert_eq!(work_off().unwrap(), 1);
        });
        assert_eq!(take_events(), vec!["adapter_stop:second"]);
    });
}

// ---------------------------------------------------------------------------
// 10. JobBuilder::metadata and metadata persistence across all outcomes
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct MetadataJob {
    mode: String,
}

impl Job for MetadataJob {
    fn before_enqueue(&mut self, ctx: &mut EnqueueCtx) -> Result<Callback> {
        let initial = ctx.metadata.get("tenant").cloned().unwrap_or_default();
        ctx.metadata.insert("from_hook".into(), format!("seen:{initial}"));
        Ok(Callback::Continue)
    }

    fn on_error(&self, _ctx: &JobCtx, _err: &Error) -> OnError {
        if self.mode == "discard" { OnError::Discard } else { OnError::Fail }
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        let tenant = ctx.metadata.get("tenant").cloned().unwrap_or_default();
        push_event(format!("meta:{}:{tenant}", self.mode));
        ctx.metadata.insert("result_stage".into(), format!("ran:{}", self.mode));
        match self.mode.as_str() {
            "ok" => Ok(()),
            "discard" => Err(Error::Other("discard me".into())),
            "fail" => Err(Error::Other("fail me".into())),
            _ => Ok(()),
        }
    }
}

#[test]
fn metadata_persists_from_set_and_perform_across_all_terminal_outcomes() {
    let _g = lock_and_reset();
    clear_events();

    let mut jobs = Jobs::default();
    nails_queue::install(&mut jobs);
    jobs.register::<MetadataJob>();
    nails::jobs::install(jobs);

    // 1. .set().metadata(...) flows into before_enqueue, perform, and persists on Finished/Discarded/Failed.
    let ok_id: i64 = MetadataJob { mode: "ok".into() }.set().metadata("tenant", "acme").perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();
    let discard_id: i64 =
        MetadataJob { mode: "discard".into() }.set().metadata("tenant", "beta").perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();
    let fail_id: i64 =
        MetadataJob { mode: "fail".into() }.set().metadata("tenant", "gamma").perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();

    // 2. perform_all_later preserves .set().metadata(...) too.
    let bulk = perform_all_later([MetadataJob { mode: "ok".into() }.set().metadata("tenant", "bulk").into_pending().unwrap()]).unwrap();
    let bulk_id: i64 = bulk[0].provider_job_id().unwrap().parse().unwrap();

    assert_eq!(work_off().unwrap(), 4);

    let read_meta = |id: i64| -> std::collections::BTreeMap<String, String> {
        let raw: String = with_connection(|c| c.query_row("SELECT metadata FROM nails_jobs WHERE id = ?", &[id.to_value()])).unwrap();
        serde_json::from_str(&raw).unwrap()
    };

    let m_ok = read_meta(ok_id);
    assert_eq!(m_ok.get("tenant").map(String::as_str), Some("acme"));
    assert_eq!(m_ok.get("from_hook").map(String::as_str), Some("seen:acme"));
    assert_eq!(m_ok.get("result_stage").map(String::as_str), Some("ran:ok"));

    let m_discard = read_meta(discard_id);
    assert_eq!(m_discard.get("tenant").map(String::as_str), Some("beta"));
    assert_eq!(m_discard.get("result_stage").map(String::as_str), Some("ran:discard"));

    let m_fail = read_meta(fail_id);
    assert_eq!(m_fail.get("tenant").map(String::as_str), Some("gamma"));
    assert_eq!(m_fail.get("result_stage").map(String::as_str), Some("ran:fail"));

    let m_bulk = read_meta(bulk_id);
    assert_eq!(m_bulk.get("tenant").map(String::as_str), Some("bulk"));
    assert_eq!(m_bulk.get("result_stage").map(String::as_str), Some("ran:ok"));

    // 3. .set().metadata(...).perform_now() passes metadata directly into ctx.metadata.
    clear_events();
    MetadataJob { mode: "ok".into() }.set().metadata("tenant", "inline").perform_now().unwrap();
    assert_eq!(take_events(), vec!["meta:ok:inline"]);
}
