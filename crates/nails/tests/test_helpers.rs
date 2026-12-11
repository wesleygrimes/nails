//! `nails::testing` helpers: time travel, job, mail, continuation, and change
//! assertions, and fixture placeholders. Its own binary because the job
//! registry and database config are process-global.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Mutex;
use std::time::Duration;

use jiff::SignedDuration;
use nails::Jobs;
use nails::jobs::{Callback, TestAdapter};
use nails::mailer::{MailDeliveryJob, Message};
use nails::prelude::*;
use nails::record::with_connection;
use nails::testing::*;
use serde::{Deserialize, Serialize};

fn at(day: i8) -> DateTime {
    jiff::civil::date(2030, 1, day).at(12, 0, 0, 0)
}

fn fails(block: impl FnOnce()) -> bool {
    catch_unwind(AssertUnwindSafe(block)).is_err()
}

fn sample_message(subject: &str) -> Message {
    Message {
        id: format!("{subject}@test.mail"),
        mailer: "UserMailer#welcome".into(),
        from: "from@example.com".into(),
        to: vec!["a@example.com".into()],
        cc: vec![],
        bcc: vec![],
        reply_to: None,
        subject: subject.into(),
        html: None,
        text: Some("hi".into()),
        date: String::new(),
        attachments: vec![],
        ..Default::default()
    }
}

#[test]
fn time_travel() {
    travel_to(at(1), || {
        assert_eq!(nails::now(), at(1));
        travel(Duration::from_hours(24), || assert_eq!(nails::now(), at(2)));
        assert_eq!(nails::now(), at(1));
        assert!(fails(|| {
            travel_to(at(9), || panic!("restored anyway"));
        }));
        assert_eq!(nails::now(), at(1));
    });
    assert_ne!(nails::now(), at(1));

    freeze_time(|| {
        let frozen = nails::now();
        std::thread::sleep(Duration::from_millis(2));
        assert_eq!(nails::now(), frozen);
    });
}

#[test]
fn change_assertions() {
    let value = std::cell::Cell::new(1);
    assert_changes(|| value.get(), 1, 2, || value.set(2));
    assert_no_changes(|| value.get(), || ());
    assert!(fails(|| {
        assert_changes(|| value.get(), 2, 3, || ());
    }));
    assert!(fails(|| {
        assert_no_changes(|| value.get(), || value.set(5));
    }));

    let title = std::cell::RefCell::new(String::from("old"));
    assert_changes(|| title.borrow().clone(), "old", "new", || *title.borrow_mut() = "new".into());
}

#[derive(Serialize, Deserialize)]
struct CleanupJob {
    post_id: i64,
}

impl Job for CleanupJob {
    fn before_enqueue(&mut self, ctx: &mut EnqueueCtx) -> Result<Callback> {
        ctx.metadata.insert("source".into(), "cleanup".into());
        Ok(Callback::Continue)
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct UrgentJob {
    ticket_id: i64,
}

impl Job for UrgentJob {
    fn queue(&self) -> &str {
        "urgent"
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct ParentJob {
    post_id: i64,
}

impl Job for ParentJob {
    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        CleanupJob { post_id: self.post_id }.perform_later()?;
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct FailingJob {
    reason: String,
}

impl Job for FailingJob {
    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        Err(Error::Other(self.reason.clone()))
    }
}

#[derive(Serialize, Deserialize)]
struct PanickingJob;

impl Job for PanickingJob {
    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        panic!("unexpected panic in job");
    }
}

static IMPORT_EVENTS: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn take_import_events() -> Vec<String> {
    std::mem::take(&mut *IMPORT_EVENTS.lock().unwrap())
}

#[derive(Serialize, Deserialize)]
struct ImportJob {
    count: i64,
}

impl Job for ImportJob {
    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        ctx.step("prepare", |_step| {
            IMPORT_EVENTS.lock().unwrap().push("prepare".into());
            Ok(())
        })?;
        ctx.step_advancing("process", 0i64, |step| {
            while *step.cursor() < self.count {
                let item = *step.cursor();
                IMPORT_EVENTS.lock().unwrap().push(format!("item:{item}"));
                step.advance()?;
            }
            Ok(())
        })?;
        ctx.step("finalize", |_step| {
            IMPORT_EVENTS.lock().unwrap().push("finalize".into());
            Ok(())
        })?;
        Ok(())
    }
}

fn clear_jobs_table() {
    clear_enqueued_jobs();
}

fn test_basic_and_scoped_performed_jobs() {
    clear_jobs_table();

    assert_enqueued_with(|job: &CleanupJob| job.post_id == 1, || CleanupJob { post_id: 1 }.perform_later().unwrap());
    assert!(fails(|| {
        assert_enqueued_with(|job: &CleanupJob| job.post_id == 1, || CleanupJob { post_id: 2 }.perform_later().unwrap());
    }));
    // Two jobs (post_id 1 and 2) are now waiting in nails_jobs.
    assert_eq!(enqueued_jobs(), 2);

    // assert_performed_jobs is scoped to jobs enqueued or performed *during* the block:
    // the 2 earlier jobs remain untouched, and only post_id=3 runs.
    assert_performed_jobs(1, || CleanupJob { post_id: 3 }.perform_later().unwrap());
    assert_eq!(enqueued_jobs(), 2);

    // assert_no_performed_jobs passes even with pre-existing pending jobs.
    assert_no_performed_jobs(|| ());
    assert_eq!(enqueued_jobs(), 2);

    // assert_no_performed_jobs fails when the block enqueues a due job.
    assert!(fails(|| {
        assert_no_performed_jobs(|| CleanupJob { post_id: 4 }.perform_later().unwrap());
    }));

    // Explicitly performing inside the block counts those performed jobs too.
    assert_performed_jobs(2, || {
        perform_enqueued_jobs();
    });
    assert_no_enqueued_jobs(|| ());
    assert_no_performed_jobs(|| ());
}

fn test_error_propagation_vs_allowing_errors() {
    clear_jobs_table();

    FailingJob { reason: "boom".into() }.perform_later().unwrap();
    assert!(fails(|| {
        perform_enqueued_jobs();
    }));
    assert_eq!(enqueued_jobs(), 0);

    PanickingJob.perform_later().unwrap();
    assert!(fails(|| {
        perform_enqueued_jobs();
    }));

    // perform_enqueued_jobs_allowing_errors records failed_at/last_error without panicking.
    FailingJob { reason: "expected failure".into() }.perform_later().unwrap();
    assert_eq!(perform_enqueued_jobs_allowing_errors(), 1);
    let last_error = last_failed_job_error().unwrap();
    assert!(last_error.contains("expected failure"), "{last_error}");
}

fn test_job_filter_helpers() {
    clear_jobs_table();

    // assert_enqueued_jobs_with / assert_no_enqueued_jobs_with: only, except, queue, at.
    travel_to(at(10), || {
        let later = at(10) + SignedDuration::from_hours(2);
        assert_enqueued_jobs_with(1, JobFilter::new().only::<CleanupJob>(), || {
            CleanupJob { post_id: 10 }.perform_later().unwrap();
            UrgentJob { ticket_id: 20 }.perform_later().unwrap();
        });
        assert_enqueued_jobs_with(2, JobFilter::new().only::<CleanupJob>().only::<UrgentJob>(), || {
            CleanupJob { post_id: 11 }.perform_later().unwrap();
            UrgentJob { ticket_id: 21 }.perform_later().unwrap();
        });
        assert_enqueued_jobs_with(1, JobFilter::new().except::<CleanupJob>(), || {
            CleanupJob { post_id: 12 }.perform_later().unwrap();
            UrgentJob { ticket_id: 22 }.perform_later().unwrap();
        });
        assert_no_enqueued_jobs_with(JobFilter::new().except::<CleanupJob>().except::<UrgentJob>(), || {
            CleanupJob { post_id: 13 }.perform_later().unwrap();
            UrgentJob { ticket_id: 23 }.perform_later().unwrap();
        });
        assert_enqueued_jobs_with(1, JobFilter::new().queue("urgent"), || {
            CleanupJob { post_id: 14 }.perform_later().unwrap();
            UrgentJob { ticket_id: 24 }.perform_later().unwrap();
        });
        assert_no_enqueued_jobs_with(JobFilter::new().at(at(10) + SignedDuration::from_hours(1)), || {
            CleanupJob { post_id: 15 }.set().wait_until(later).perform_later().unwrap();
        });
        assert_enqueued_jobs_with(1, JobFilter::new().at(later), || {
            CleanupJob { post_id: 16 }.set().wait_until(later).perform_later().unwrap();
        });

        assert!(fails(|| {
            assert_no_enqueued_jobs_with(JobFilter::new().only::<UrgentJob>(), || {
                UrgentJob { ticket_id: 25 }.perform_later().unwrap();
            });
        }));
    });

    // perform_enqueued_jobs_with: only, except, queue, at.
    clear_jobs_table();
    travel_to(at(10), || {
        CleanupJob { post_id: 1 }.perform_later().unwrap();
        UrgentJob { ticket_id: 2 }.perform_later().unwrap();
        CleanupJob { post_id: 3 }.set().queue("special").perform_later().unwrap();
        CleanupJob { post_id: 4 }.set().wait(Duration::from_secs(3600)).perform_later().unwrap();
        CleanupJob { post_id: 5 }.set().wait(Duration::from_secs(7200)).perform_later().unwrap();

        // Only UrgentJob runs.
        assert_eq!(perform_enqueued_jobs_with(JobFilter::new().only::<UrgentJob>()), 1);
        assert_eq!(enqueued_jobs(), 4);

        // Only "special" queue runs.
        assert_eq!(perform_enqueued_jobs_with(JobFilter::new().queue("special")), 1);
        assert_eq!(enqueued_jobs(), 3);

        // Except CleanupJob runs nothing now (only CleanupJobs remain).
        assert_eq!(perform_enqueued_jobs_with(JobFilter::new().except::<CleanupJob>()), 0);
        assert_eq!(enqueued_jobs(), 3);

        // Cutoff at +1h runs post_id=1 (due now) and post_id=4 (due at +1h), leaving post_id=5 (+2h).
        assert_eq!(perform_enqueued_jobs_with(JobFilter::new().at(at(10) + SignedDuration::from_hours(1))), 2);
        assert_eq!(enqueued_jobs(), 1);

        // Cutoff at +2h runs the last scheduled job.
        assert_eq!(perform_enqueued_jobs_with(JobFilter::new().at(at(10) + SignedDuration::from_hours(2))), 1);
        assert_eq!(enqueued_jobs(), 0);
    });

    // assert_performed_jobs_with: scoped to block AND filtered.
    clear_jobs_table();
    travel_to(at(10), || {
        // Pre-existing job must stay untouched.
        UrgentJob { ticket_id: 999 }.perform_later().unwrap();

        assert_performed_jobs_with(1, JobFilter::new().only::<UrgentJob>(), || {
            CleanupJob { post_id: 100 }.perform_later().unwrap();
            UrgentJob { ticket_id: 101 }.perform_later().unwrap();
        });
        // Pre-existing UrgentJob (999) + non-matching CleanupJob (100) still queued.
        assert_eq!(enqueued_jobs(), 2);

        let future = at(10) + SignedDuration::from_mins(30);
        assert_performed_jobs_with(1, JobFilter::new().only::<CleanupJob>().at(future), || {
            CleanupJob { post_id: 102 }.set().wait_until(future).perform_later().unwrap();
            CleanupJob { post_id: 103 }.set().wait(Duration::from_secs(7200)).perform_later().unwrap();
        });
        // 999, 100, and 103 remain queued.
        assert_eq!(enqueued_jobs(), 3);

        assert!(fails(|| {
            assert_performed_jobs_with(2, JobFilter::new().only::<CleanupJob>(), || {
                CleanupJob { post_id: 104 }.perform_later().unwrap();
            });
        }));

        // Pre-enqueued job executed inside the block via perform_enqueued_jobs()
        // is logged into PERFORMED_LOG and matched accurately by assert_performed_jobs_with.
        clear_jobs_table();
        UrgentJob { ticket_id: 777 }.perform_later().unwrap();
        assert_performed_jobs_with(1, JobFilter::new().only::<UrgentJob>(), || {
            perform_enqueued_jobs();
        });
    });
}

fn test_assert_performed_with_and_envelope_with() {
    clear_jobs_table();
    nails::mailer::clear_deliveries();

    // assert_enqueued_envelope_with inspects both JobEnvelope fields and typed job args.
    travel_to(at(12), || {
        let scheduled = at(12) + SignedDuration::from_mins(15);
        assert_enqueued_envelope_with(
            |env, job: &CleanupJob| {
                job.post_id == 77
                    && env.queue_name == "low"
                    && env.priority == 5
                    && env.scheduled_at == Some(scheduled)
                    && env.metadata.get("source").map(String::as_str) == Some("cleanup")
            },
            || {
                CleanupJob { post_id: 77 }.set().queue("low").priority(5).wait_until(scheduled).perform_later().unwrap();
            },
        );
        assert!(fails(|| {
            assert_enqueued_envelope_with(
                |env, job: &CleanupJob| job.post_id == 77 && env.queue_name == "wrong",
                || {
                    CleanupJob { post_id: 77 }.set().queue("low").perform_later().unwrap();
                },
            );
        }));
    });

    // assert_performed_with matches direct jobs, child jobs enqueued during execution,
    // and MailDeliveryJob (even though SQL scrubs MailDeliveryJob arguments on finish).
    clear_jobs_table();
    assert_performed_with(
        |job: &CleanupJob| job.post_id == 42,
        || {
            CleanupJob { post_id: 42 }.perform_later().unwrap();
        },
    );
    assert_performed_with(
        |job: &CleanupJob| job.post_id == 55,
        || {
            ParentJob { post_id: 55 }.perform_later().unwrap();
        },
    );
    assert_performed_with(
        |job: &MailDeliveryJob| job.message.subject == "Hello",
        || {
            MailDeliveryJob { message: sample_message("Hello") }.perform_later().unwrap();
        },
    );
    // Pre-enqueued MailDeliveryJob performed via perform_enqueued_jobs() inside the
    // block is also captured before SQL argument scrubbing.
    clear_jobs_table();
    MailDeliveryJob { message: sample_message("PreEnqueued") }.perform_later().unwrap();
    assert_performed_with(
        |job: &MailDeliveryJob| job.message.subject == "PreEnqueued",
        || {
            perform_enqueued_jobs();
        },
    );
    assert!(fails(|| {
        assert_performed_with(
            |job: &CleanupJob| job.post_id == 999,
            || {
                CleanupJob { post_id: 1 }.perform_later().unwrap();
            },
        );
    }));
}

fn test_email_job_helpers() {
    clear_jobs_table();
    nails::mailer::clear_deliveries();

    assert_no_emails(|| ());
    assert!(fails(|| {
        assert_no_emails(|| sample_message("Immediate").deliver().unwrap());
    }));
    nails::mailer::clear_deliveries();

    // assert_enqueued_emails / assert_no_enqueued_emails ignore non-mail jobs.
    assert_no_enqueued_emails(|| {
        CleanupJob { post_id: 1 }.perform_later().unwrap();
    });
    assert_enqueued_emails(1, || {
        CleanupJob { post_id: 2 }.perform_later().unwrap();
        MailDeliveryJob { message: sample_message("Queued 1") }.perform_later().unwrap();
    });
    assert!(fails(|| {
        assert_no_enqueued_emails(|| {
            MailDeliveryJob { message: sample_message("Queued 2") }.perform_later().unwrap();
        });
    }));

    // deliver_enqueued_emails runs only MailDeliveryJob, leaving the 2 CleanupJobs queued.
    assert_emails(2, || {
        assert_eq!(deliver_enqueued_emails(), 2);
    });
    assert_eq!(enqueued_jobs(), 2);
    assert_eq!(deliveries().len(), 2);
    assert_eq!(deliveries()[0].subject, "Queued 1");
    assert_eq!(deliveries()[1].subject, "Queued 2");
}

fn test_continuation_interrupt_helpers() {
    // 1. interrupt_job_during_step with a specific cursor.
    clear_jobs_table();
    take_import_events();
    travel_to(at(15), || {
        ImportJob { count: 4 }.perform_later().unwrap();
        interrupt_job_during_step::<ImportJob, i64, _>("process", Some(2), || {
            assert_eq!(perform_enqueued_jobs(), 1);
        });
        assert_eq!(take_import_events(), vec!["prepare", "item:0", "item:1"]);
        assert_eq!(enqueued_jobs(), 1);
        let state = pending_job_envelopes()[0].continuation.clone().unwrap();
        assert_eq!(state.completed, vec!["prepare"]);
        assert_eq!(state.current, Some(("process".into(), serde_json::json!(2))));

        // Travel past default 5s resume_wait and resume to completion.
        travel(Duration::from_secs(10), || {
            assert_eq!(perform_enqueued_jobs(), 1);
        });
        assert_eq!(take_import_events(), vec!["item:2", "item:3", "finalize"]);
        assert_eq!(enqueued_jobs(), 0);
    });

    // 2. interrupt_job_during_step with cursor = None (matches any cursor in step).
    clear_jobs_table();
    take_import_events();
    travel_to(at(16), || {
        ImportJob { count: 3 }.perform_later().unwrap();
        interrupt_job_during_step::<ImportJob, (), _>("process", None, || {
            assert_eq!(perform_enqueued_jobs(), 1);
        });
        // Interrupted on first advance() inside "process" (cursor moved from 0 -> 1).
        assert_eq!(take_import_events(), vec!["prepare", "item:0"]);
        assert_eq!(enqueued_jobs(), 1);

        travel(Duration::from_secs(10), || {
            assert_eq!(perform_enqueued_jobs(), 1);
        });
        assert_eq!(take_import_events(), vec!["item:1", "item:2", "finalize"]);
        assert_eq!(enqueued_jobs(), 0);
    });

    // 3. interrupt_job_after_step interrupts between steps before the next step starts.
    clear_jobs_table();
    take_import_events();
    travel_to(at(17), || {
        ImportJob { count: 2 }.perform_later().unwrap();
        interrupt_job_after_step::<ImportJob, _>("prepare", || {
            assert_eq!(perform_enqueued_jobs(), 1);
        });
        assert_eq!(take_import_events(), vec!["prepare"]);
        assert_eq!(enqueued_jobs(), 1);
        let state = pending_job_envelopes()[0].continuation.clone().unwrap();
        assert_eq!(state.completed, vec!["prepare"]);
        assert_eq!(state.current, None);

        travel(Duration::from_secs(10), || {
            assert_eq!(perform_enqueued_jobs(), 1);
        });
        assert_eq!(take_import_events(), vec!["item:0", "item:1", "finalize"]);
        assert_eq!(enqueued_jobs(), 0);
    });
}

#[test]
fn jobs_mail_and_fixtures() {
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("test_helpers.sqlite3");
    nails::record::establish_connection(&db);
    let mut jobs = Jobs::default();
    jobs.adapter(std::sync::Arc::new(TestAdapter::new()))
        .register::<CleanupJob>()
        .register::<UrgentJob>()
        .register::<ParentJob>()
        .register::<FailingJob>()
        .register::<PanickingJob>()
        .register::<ImportJob>();
    nails::jobs::install(jobs);

    unsafe { std::env::set_var("NAILS_MAIL_DELIVERY", "test") };

    test_basic_and_scoped_performed_jobs();
    test_error_propagation_vs_allowing_errors();
    test_job_filter_helpers();
    test_assert_performed_with_and_envelope_with();
    test_email_job_helpers();
    test_continuation_interrupt_helpers();

    let dir = tmp.path().join("fixtures");
    std::fs::create_dir(&dir).unwrap();
    with_connection(|c| {
        c.execute_batch("CREATE TABLE events (id integer PRIMARY KEY, starts_at datetime(6), ends_at datetime(6), created_at datetime(6), on_day date)")
    })
    .unwrap();
    std::fs::write(
        dir.join("events.yml"),
        "past:\n  starts_at: {{ 2.days.ago }}\n  ends_at: {{1.hour.from_now}}\n  created_at: {{ now }}\n  on_day: {{ today }}\n",
    )
    .unwrap();
    travel_to(at(10), || load_fixtures(&dir)).unwrap();
    let row = with_connection(|c| c.query("SELECT starts_at, ends_at, created_at, on_day FROM events", &[])).unwrap();
    let get = |i| row[0].get_index::<String>(i).unwrap();
    assert_eq!([get(0), get(1), get(2), get(3)], ["2030-01-08 12:00:00", "2030-01-10 13:00:00", "2030-01-10 12:00:00", "2030-01-10"]);

    // Error::is<E>() works for both Error::Custom and Error::Job(JobError).
    #[derive(Debug)]
    struct CustomRateLimit;
    impl std::fmt::Display for CustomRateLimit {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("rate limited")
        }
    }
    impl std::error::Error for CustomRateLimit {}
    assert!(Error::custom(CustomRateLimit).is::<CustomRateLimit>());
    assert!(!Error::custom(CustomRateLimit).is::<JobError>());
    assert!(Error::Job(JobError::Enqueue("boom".into())).is::<JobError>());

    // Capability flags on built-in adapters.
    assert!(!nails::jobs::QueueAdapter::supports_concurrency(&TestAdapter::new()));
    assert!(!nails::jobs::QueueAdapter::supports_concurrency(&nails::jobs::InlineAdapter));

    // Non-testable adapters (such as InlineAdapter) fail loudly on nails::testing job assertions
    // instead of passing vacuously.
    let mut inline_jobs = Jobs::default();
    inline_jobs.adapter(std::sync::Arc::new(nails::jobs::InlineAdapter));
    nails::jobs::install(inline_jobs);
    let panic_payload = catch_unwind(AssertUnwindSafe(|| {
        assert_no_enqueued_jobs(|| ());
    }))
    .unwrap_err();
    let msg = panic_payload.downcast_ref::<String>().map(String::as_str).or_else(|| panic_payload.downcast_ref::<&str>().copied()).unwrap_or("");
    assert!(msg.contains("Inline"), "expected adapter name in panic message, got: {msg}");

    std::fs::write(dir.join("events.yml"), "bad:\n  starts_at: {{ yesterday }}\n").unwrap();
    let error = load_fixtures(&dir).unwrap_err().to_string();
    assert!(error.contains("unknown placeholder {{ yesterday }}"), "{error}");
}
