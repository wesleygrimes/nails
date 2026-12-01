//! The SQLite-backed job queue: enqueue, work off, retries and scheduling.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use nails::db::ToValue;
use nails::mailer::{MailDeliveryJob, Message};
use nails::prelude::*;
use nails::{Jobs, record::with_connection};
use serde::{Deserialize, Serialize};

static PERFORMED: AtomicUsize = AtomicUsize::new(0);

#[derive(Serialize, Deserialize)]
struct CountJob {
    by: usize,
}

impl Job for CountJob {
    fn max_attempts() -> u32 {
        2
    }

    fn perform(&self) -> Result<()> {
        PERFORMED.fetch_add(self.by, Ordering::SeqCst);
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct FlakyJob;

impl Job for FlakyJob {
    fn max_attempts() -> u32 {
        2
    }

    fn perform(&self) -> Result<()> {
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
    let db = std::env::temp_dir().join(format!("nails_jobs_{}.sqlite3", std::process::id()));
    let _ = std::fs::remove_file(&db);
    nails::record::establish_connection(&db);
    let mut jobs = Jobs::default();
    jobs.register::<CountJob>().register::<FlakyJob>();
    nails::jobs::install(jobs);

    // perform_later waits for a worker; work_off runs it
    let id = CountJob { by: 3 }.perform_later().unwrap();
    assert_eq!(PERFORMED.load(Ordering::SeqCst), 0);
    assert_eq!(nails::jobs::work_off().unwrap(), 1);
    assert_eq!(PERFORMED.load(Ordering::SeqCst), 3);
    assert_eq!(job_state(id), (1, true, false));

    // perform_now runs inline without touching the queue
    CountJob { by: 1 }.perform_now().unwrap();
    assert_eq!(PERFORMED.load(Ordering::SeqCst), 4);

    // scheduled jobs wait until they are due
    let later = CountJob { by: 100 }.perform_later_in(Duration::from_secs(3600)).unwrap();
    assert_eq!(nails::jobs::work_off().unwrap(), 0);
    assert_eq!(job_state(later), (0, false, false));

    // failures retry with backoff until max_attempts, then fail for good
    let flaky = FlakyJob.perform_later().unwrap();
    assert_eq!(nails::jobs::work_off().unwrap(), 1);
    assert_eq!(job_state(flaky), (1, false, false), "rescheduled, not failed");
    with_connection(|c| c.execute("UPDATE nails_jobs SET scheduled_at = '2000-01-01 00:00:00' WHERE id = ?", &[flaky.to_value()])).unwrap();
    assert_eq!(nails::jobs::work_off().unwrap(), 1);
    assert_eq!(job_state(flaky), (2, false, true));

    // a claim left behind by a worker that died is taken again after the timeout
    let orphan = CountJob { by: 10 }.perform_later().unwrap();
    with_connection(|c| c.execute("UPDATE nails_jobs SET claimed_at = '2000-01-01 00:00:00', attempts = 1 WHERE id = ?", &[orphan.to_value()])).unwrap();
    assert_eq!(nails::jobs::work_off().unwrap(), 1);
    assert_eq!(PERFORMED.load(Ordering::SeqCst), 14);
    assert_eq!(job_state(orphan), (2, true, false));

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
    };
    let mail = MailDeliveryJob { message }.perform_later().unwrap();
    assert_eq!(nails::jobs::work_off().unwrap(), 1);
    let args: String = with_connection(|c| c.query("SELECT arguments FROM nails_jobs WHERE id = ?", &[mail.to_value()])?[0].get_index(0)).unwrap();
    assert_eq!(args, "{}");

    // finished jobs older than a day are cleared; recent and failed ones are kept
    with_connection(|c| c.execute("UPDATE nails_jobs SET finished_at = '2000-01-01 00:00:00' WHERE id = ?", &[id.to_value()])).unwrap();
    with_connection(|c| c.execute("UPDATE nails_jobs SET failed_at = '2000-01-01 00:00:00' WHERE id = ?", &[flaky.to_value()])).unwrap();
    assert_eq!(nails::jobs::clear_finished().unwrap(), 1);
    let left: Vec<i64> = with_connection(|c| c.query("SELECT id FROM nails_jobs ORDER BY id", &[])?.iter().map(|r| r.get_index(0)).collect()).unwrap();
    assert_eq!(left, vec![later, flaky, orphan, mail]);

    let _ = std::fs::remove_file(&db);
}
