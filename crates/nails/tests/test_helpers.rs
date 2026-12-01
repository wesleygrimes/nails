//! nails::testing helpers: time travel, job, mail and change assertions,
//! and fixture placeholders. Its own binary because the job registry is
//! process-global.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use chrono::NaiveDate;
use nails::Jobs;
use nails::mailer::Message;
use nails::prelude::*;
use nails::record::with_connection;
use nails::testing::*;
use serde::{Deserialize, Serialize};

fn at(day: u32) -> DateTime {
    NaiveDate::from_ymd_opt(2030, 1, day).unwrap().and_hms_opt(12, 0, 0).unwrap()
}

fn fails(block: impl FnOnce()) -> bool {
    catch_unwind(AssertUnwindSafe(block)).is_err()
}

#[test]
fn time_travel() {
    travel_to(at(1), || {
        assert_eq!(nails::now(), at(1));
        travel(Duration::from_secs(86_400), || assert_eq!(nails::now(), at(2)));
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
    fn perform(&self) -> Result<()> {
        Ok(())
    }
}

#[test]
fn jobs_mail_and_fixtures() {
    let db = std::env::temp_dir().join(format!("nails_test_helpers_{}.sqlite3", std::process::id()));
    let _ = std::fs::remove_file(&db);
    nails::record::establish_connection(&db);
    let mut jobs = Jobs::default();
    jobs.register::<CleanupJob>();
    nails::jobs::install(jobs);

    assert_enqueued_with(|job: &CleanupJob| job.post_id == 1, || CleanupJob { post_id: 1 }.perform_later().unwrap());
    assert!(fails(|| {
        assert_enqueued_with(|job: &CleanupJob| job.post_id == 1, || CleanupJob { post_id: 2 }.perform_later().unwrap());
    }));
    // the two jobs enqueued above, and this one
    assert_performed_jobs(3, || CleanupJob { post_id: 3 }.perform_later().unwrap());
    assert_no_enqueued_jobs(|| ());
    assert_performed_jobs(0, || ());

    unsafe { std::env::set_var("NAILS_MAIL_DELIVERY", "test") };
    assert_no_emails(|| ());
    let message = Message {
        id: "1@test.mail".into(),
        mailer: "UserMailer#welcome".into(),
        from: "from@example.com".into(),
        to: vec!["a@example.com".into()],
        cc: vec![],
        bcc: vec![],
        reply_to: None,
        subject: "Welcome".into(),
        html: None,
        text: Some("hi".into()),
        date: String::new(),
        attachments: vec![],
    };
    assert!(fails(|| {
        assert_no_emails(|| message.deliver().unwrap());
    }));

    let dir = std::env::temp_dir().join(format!("nails_test_helpers_fixtures_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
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

    std::fs::write(dir.join("events.yml"), "bad:\n  starts_at: {{ yesterday }}\n").unwrap();
    let error = load_fixtures(&dir).unwrap_err().to_string();
    assert!(error.contains("unknown placeholder {{ yesterday }}"), "{error}");

    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_file(&db);
}
