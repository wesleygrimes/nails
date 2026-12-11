//! `ActionMailer::TestHelper`, `ActionMailer::TestCase`, and `ActiveJob::ActionMailerTestHelper`.

use std::path::PathBuf;

use crate::DateTime;
use crate::jobs::Job;
use crate::mailer::base::{Mailer, MailerDeliveryJob};
use crate::mailer::delivery::{MailDeliveryJob, deliveries};
use crate::mailer::message::{Message, normalize_part_mime};
use crate::testing::{JobFilter, assert_enqueued_jobs_with, pending_job_envelopes, perform_enqueued_jobs_with};

/// Returns a [`JobFilter`] matching both [`MailDeliveryJob`] and [`MailerDeliveryJob`].
pub fn mail_delivery_job_filter() -> JobFilter {
    JobFilter::new().only::<MailDeliveryJob>().only::<MailerDeliveryJob>()
}

/// `ActionMailer::TestHelper#capture_emails` (with Active Job integration):
/// runs `block`, delivers any emails enqueued during `block`, and returns
/// all messages delivered during `block`.
#[track_caller]
pub fn capture_emails(block: impl FnOnce()) -> Vec<Message> {
    let before_count = deliveries().len();
    block();
    let _ = perform_enqueued_jobs_with(mail_delivery_job_filter());
    let all = deliveries();
    all.into_iter().skip(before_count).collect()
}

/// `ActionMailer::TestHelper#assert_emails(number) { ... }`: asserts that
/// running `block` delivers exactly `n` emails immediately (`deliver_now` / `deliver_enqueued_emails`).
#[track_caller]
pub fn assert_emails<T>(n: i64, block: impl FnOnce() -> T) -> T {
    let before_count = deliveries().len() as i64;
    let result = block();
    let after_count = deliveries().len() as i64;
    let diff = after_count - before_count;
    assert_eq!(diff, n, "{n} emails expected, but {diff} were sent");
    result
}

/// `ActionMailer::TestHelper#assert_emails(number)` without a block (checks total `deliveries.len()`).
#[track_caller]
pub fn assert_emails_count(n: usize) {
    let actual = deliveries().len();
    assert_eq!(actual, n, "{n} emails expected, but {actual} were sent");
}

/// `ActionMailer::TestHelper#assert_no_emails { ... }`.
#[track_caller]
pub fn assert_no_emails<T>(block: impl FnOnce() -> T) -> T {
    assert_emails(0, block)
}

/// `ActiveJob::ActionMailerTestHelper#assert_enqueued_emails(number) { ... }`.
#[track_caller]
pub fn assert_enqueued_emails<T>(n: i64, block: impl FnOnce() -> T) -> T {
    assert_enqueued_jobs_with(n, mail_delivery_job_filter(), block)
}

/// `ActiveJob::ActionMailerTestHelper#assert_no_enqueued_emails { ... }`.
#[track_caller]
pub fn assert_no_enqueued_emails<T>(block: impl FnOnce() -> T) -> T {
    assert_enqueued_emails(0, block)
}

/// `ActiveJob::ActionMailerTestHelper#assert_enqueued_email_with(Mailer, :action, params:, args:, queue:) { ... }`.
#[track_caller]
pub fn assert_enqueued_email_with<M: Mailer, T>(
    action: &str,
    expected_params: Option<&serde_json::Value>,
    expected_args: Option<&[serde_json::Value]>,
    queue: Option<&str>,
    block: impl FnOnce() -> T,
) -> T {
    let before_ids: std::collections::HashSet<String> = pending_job_envelopes().into_iter().map(|e| e.job_id).collect();
    let result = block();
    let expected_queue = queue.unwrap_or_else(|| M::deliver_later_queue_name());
    let expected_class = M::class_name();
    let new_envelopes: Vec<_> =
        pending_job_envelopes().into_iter().filter(|e| !before_ids.contains(&e.job_id) && e.job_class == MailerDeliveryJob::name()).collect();

    let found = new_envelopes.iter().any(|env| {
        if env.queue_name != expected_queue {
            return false;
        }
        let Ok(job) = serde_json::from_value::<MailerDeliveryJob>(env.arguments.clone()) else {
            return false;
        };
        if job.mailer != expected_class || job.action != action || job.delivery_method != "deliver_now" {
            return false;
        }
        if let Some(params) = expected_params
            && job.params.as_ref() != Some(params)
        {
            return false;
        }
        if let Some(args) = expected_args
            && job.args.as_slice() != args
        {
            return false;
        }
        true
    });

    assert!(
        found,
        "No enqueued email found for {expected_class}#{action} on queue {expected_queue:?} (params={expected_params:?}, args={expected_args:?}). Enqueued mailer jobs: {new_envelopes:?}"
    );
    result
}

/// `ActiveJob::ActionMailerTestHelper#deliver_enqueued_emails`: performs all due
/// enqueued mail delivery jobs (`MailDeliveryJob` and `MailerDeliveryJob`).
#[track_caller]
pub fn deliver_enqueued_emails() -> usize {
    perform_enqueued_jobs_with(mail_delivery_job_filter())
}

/// `ActiveJob::ActionMailerTestHelper#deliver_enqueued_emails(queue:, at:)`.
#[track_caller]
pub fn deliver_enqueued_emails_with(queue: Option<&str>, at: Option<DateTime>) -> usize {
    let mut filter = mail_delivery_job_filter();
    if let Some(q) = queue {
        filter = filter.queue(q);
    }
    if let Some(at) = at {
        filter = filter.at(at);
    }
    perform_enqueued_jobs_with(filter)
}

/// `ActionMailer::TestCase#assert_part(content_type, mail)` — asserts `message`
/// has a part matching `content_type` (`"text"`, `"html"`, `"text/plain"`, etc.)
/// and returns its decoded body.
#[track_caller]
pub fn assert_part(content_type: &str, message: &Message) -> String {
    let mime = normalize_part_mime(content_type);
    message.part_body(mime).unwrap_or_else(|| panic!("expected part matching {mime} in {message:?}"))
}

/// `ActionMailer::TestCase#assert_part(content_type)` against the last delivered email.
#[track_caller]
pub fn assert_part_last(content_type: &str) -> String {
    let list = deliveries();
    let last = list.last().expect("No e-mail in delivery list");
    assert_part(content_type, last)
}

/// `ActionMailer::TestCase#assert_no_part(content_type, mail)`.
#[track_caller]
pub fn assert_no_part(content_type: &str, message: &Message) {
    let mime = normalize_part_mime(content_type);
    assert!(message.part_body(mime).is_none(), "expected no part matching {mime} in {message:?}");
}

/// `ActionMailer::TestCase#assert_no_part(content_type)` against the last delivered email.
#[track_caller]
pub fn assert_no_part_last(content_type: &str) {
    let list = deliveries();
    let last = list.last().expect("No e-mail in delivery list");
    assert_no_part(content_type, last);
}

/// `ActionMailer::TestCase#read_fixture(action)`: reads `test/fixtures/<mailer_name>/<action>`.
pub fn read_fixture<M: Mailer>(action: &str) -> crate::Result<String> {
    let root = crate::app::current().map_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")), |a| a.root.clone());
    let path = root.join("test/fixtures").join(M::mailer_path()).join(action);
    Ok(std::fs::read_to_string(path)?)
}
