//! ActiveSupport::TestCase and ActionDispatch::IntegrationTest for Nails apps.
//!
//! Each test thread gets its own in-memory SQLite database with the schema
//! and `test/fixtures/*.yml` loaded, and every test runs inside a transaction
//! that is rolled back when it ends, so tests are isolated and run in parallel.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use chrono::TimeDelta;

use crate::DateTime;
use crate::db::{Connection, ToValue, Value};

use crate::app::{AppState, Application};
use crate::controller::{Request, Response};
use crate::error::{Error, Result};
use crate::jobs::{ClaimFilter, JobEnvelope, row_to_envelope};
use crate::record::{Model, ToParam, with_connection};

pub use serde_json::json;

static APP: OnceLock<Arc<AppState>> = OnceLock::new();

thread_local! {
    static IN_TEST_TRANSACTION: Cell<usize> = const { Cell::new(0) };
}

pub(crate) fn in_test_transaction() -> bool {
    IN_TEST_TRANSACTION.get() > 0
}

fn boot(application: fn() -> Application) -> Arc<AppState> {
    APP.get_or_init(|| application().boot_for_test()).clone()
}

/// Rolls the database back to where it was when the test started.
pub struct TestTransaction {
    open: bool,
}

impl TestTransaction {
    fn begin() -> Self {
        with_connection(|c| c.begin()).expect("begin test transaction");
        IN_TEST_TRANSACTION.set(IN_TEST_TRANSACTION.get() + 1);
        Self { open: true }
    }
}

impl Drop for TestTransaction {
    fn drop(&mut self) {
        if self.open {
            IN_TEST_TRANSACTION.set(IN_TEST_TRANSACTION.get().saturating_sub(1));
            let _ = with_connection(|c| c.rollback());
            crate::mailer::clear_deliveries();
            PERFORMED_LOG.with(|log| log.borrow_mut().clear());
        }
    }
}

/// For model tests: `let _db = setup(myapp::application);`
pub fn setup(application: fn() -> Application) -> TestTransaction {
    boot(application);
    TestTransaction::begin()
}

// ---------------------------------------------------------------------------
// Time travel
// ---------------------------------------------------------------------------

thread_local! {
    static CLOCK: Cell<Option<DateTime>> = const { Cell::new(None) };
}

pub(crate) fn travelled_now() -> Option<DateTime> {
    CLOCK.get()
}

/// `travel_to(time) { ... }`: [`crate::now`] returns `time`, frozen, on this
/// thread until `block` returns or panics.
pub fn travel_to<T>(time: DateTime, block: impl FnOnce() -> T) -> T {
    struct Restore(Option<DateTime>);
    impl Drop for Restore {
        fn drop(&mut self) {
            CLOCK.set(self.0);
        }
    }
    let _restore = Restore(CLOCK.replace(Some(time)));
    block()
}

/// `travel(1.day) { ... }`
pub fn travel<T>(duration: Duration, block: impl FnOnce() -> T) -> T {
    travel_to(crate::now() + TimeDelta::from_std(duration).expect("travel duration out of range"), block)
}

/// `freeze_time { ... }`
pub fn freeze_time<T>(block: impl FnOnce() -> T) -> T {
    travel_to(crate::now(), block)
}

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

/// Rails' fixture ids: `Zlib.crc32(label) % (2**30 - 1)`, so ids are stable
/// and associations can refer to labels.
pub fn fixture_id(label: &str) -> i64 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for byte in label.bytes() {
        crc ^= byte as u32;
        for _ in 0..8 {
            crc = if crc & 1 == 1 { (crc >> 1) ^ 0xEDB8_8320 } else { crc >> 1 };
        }
    }
    (!crc as i64) % ((1 << 30) - 1)
}

/// `posts(:one)` is `fixture::<Post>("one")`.
pub fn fixture<M: Model>(label: &str) -> M {
    M::find(fixture_id(label)).unwrap_or_else(|e| panic!("fixture {}({label:?}) not found: {e}", M::TABLE))
}

fn yaml_to_value(v: &serde_yaml::Value) -> Value {
    use serde_yaml::Value as Y;
    match v {
        Y::Null => Value::Null,
        Y::Bool(b) => Value::Bool(*b),
        Y::Number(n) => n.as_i64().map(Value::Integer).unwrap_or_else(|| Value::Real(n.as_f64().unwrap_or_default())),
        Y::String(s) => Value::Text(s.clone()),
        other => Value::Text(serde_yaml::to_string(other).unwrap_or_default().trim().to_string()),
    }
}

/// Inserts every `test/fixtures/<table>.yml`. Foreign keys are checked only
/// after all tables load, since fixtures may reference each other in any order.
pub fn load_fixtures(dir: &Path) -> Result<()> {
    let mut files: Vec<_> =
        std::fs::read_dir(dir).into_iter().flatten().flatten().map(|e| e.path()).filter(|p| p.extension().is_some_and(|e| e == "yml")).collect();
    files.sort();
    with_connection(|c| {
        c.without_foreign_keys(|| {
            for file in &files {
                load_fixture_file(c, file)?;
            }
            Ok(())
        })
    })
}

/// Fixtures' stand-in for ERB: `{{ now }}`, `{{ today }}` and
/// `{{ 2.days.ago }}` or `{{ 3.hours.from_now }}` (seconds, minutes, hours,
/// days or weeks).
fn expand_placeholders(source: &str) -> std::result::Result<String, String> {
    let mut out = String::new();
    let mut rest = source;
    while let Some(start) = rest.find("{{") {
        let end = rest[start..].find("}}").ok_or("unclosed {{")? + start;
        out.push_str(&rest[..start]);
        out.push_str(&placeholder(rest[start + 2..end].trim())?);
        rest = &rest[end + 2..];
    }
    out.push_str(rest);
    Ok(out)
}

fn placeholder(expr: &str) -> std::result::Result<String, String> {
    let now = crate::now();
    let unknown = || format!("unknown placeholder {{{{ {expr} }}}}");
    let time = match expr.split('.').collect::<Vec<_>>()[..] {
        ["now"] => now,
        ["today"] => return Ok(now.date().to_string()),
        [n, unit, direction @ ("ago" | "from_now")] => {
            let n: i64 = n.parse().map_err(|_| unknown())?;
            let delta = match unit.trim_end_matches('s') {
                "second" => TimeDelta::seconds(n),
                "minute" => TimeDelta::minutes(n),
                "hour" => TimeDelta::hours(n),
                "day" => TimeDelta::days(n),
                "week" => TimeDelta::weeks(n),
                _ => return Err(unknown()),
            };
            if direction == "ago" { now - delta } else { now + delta }
        }
        _ => return Err(unknown()),
    };
    Ok(crate::db::format_datetime(&time))
}

fn load_fixture_file(c: &Connection, file: &Path) -> Result<()> {
    let now = crate::record::to_value(&crate::now());
    let table = file.file_stem().unwrap_or_default().to_string_lossy().into_owned();
    let source = expand_placeholders(&std::fs::read_to_string(file)?).map_err(|e| Error::Other(format!("{}: {e}", file.display())))?;
    let doc: BTreeMap<String, Option<BTreeMap<String, serde_yaml::Value>>> =
        serde_yaml::from_str(&source).map_err(|e| Error::Other(format!("{}: {e}", file.display())))?;
    let columns = c.columns(&table)?;
    if columns.is_empty() {
        return Err(Error::Other(format!("fixture {} has no table named {table}", file.display())));
    }
    for (label, attrs) in doc {
        let mut row: BTreeMap<String, Value> = BTreeMap::new();
        row.insert("id".into(), Value::Integer(fixture_id(&label)));
        for (key, value) in attrs.unwrap_or_default() {
            if columns.contains(&key) {
                row.insert(key, yaml_to_value(&value));
            } else if columns.contains(&format!("{key}_id")) {
                // `post: one` refers to the posts fixture labelled one;
                // `commentable: one (Post)` also sets commentable_type.
                let reference = value.as_str().unwrap_or_default();
                let typed = reference.strip_suffix(')').and_then(|r| r.split_once(" ("));
                let label = typed.map(|(label, _)| label).unwrap_or(reference);
                if let Some((_, type_name)) = typed {
                    if !columns.contains(&format!("{key}_type")) {
                        return Err(Error::Other(format!("fixture {table}({label}): table has no column {key}_type")));
                    }
                    row.insert(format!("{key}_type"), Value::Text(type_name.to_string()));
                }
                let id = if value.is_string() { Value::Integer(fixture_id(label)) } else { Value::Null };
                row.insert(format!("{key}_id"), id);
            } else {
                return Err(Error::Other(format!("fixture {table}({label}): table has no column {key}")));
            }
        }
        for stamp in ["created_at", "updated_at"] {
            if columns.iter().any(|c| c == stamp) {
                row.entry(stamp.into()).or_insert_with(|| now.clone());
            }
        }
        let names = row.keys().map(|k| format!("\"{k}\"")).collect::<Vec<_>>().join(", ");
        let marks = vec!["?"; row.len()].join(", ");
        let sql = format!("INSERT INTO \"{table}\" ({names}) VALUES ({marks})");
        c.execute(&sql, &row.into_values().collect::<Vec<_>>())?;
    }
    // Rails' reset_pk_sequence!: new records get ids above the fixtures'.
    // (SQLite's AUTOINCREMENT already continues from the largest id.)
    if c.dialect() == crate::db::Dialect::Postgres {
        c.execute(
            &format!("SELECT setval(pg_get_serial_sequence(?, 'id'), COALESCE((SELECT MAX(\"id\") FROM \"{table}\"), 0) + 1, false)"),
            &[crate::db::ToValue::to_value(&format!("\"{table}\""))],
        )?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Assertions
// ---------------------------------------------------------------------------

/// `assert_difference("Post.count", 1) { ... }`
#[track_caller]
pub fn assert_difference<T>(count: impl Fn() -> i64, difference: i64, block: impl FnOnce() -> T) -> T {
    let before = count();
    let result = block();
    let after = count();
    assert_eq!(after - before, difference, "expected a difference of {difference}, but it changed by {}", after - before);
    result
}

/// `assert_no_difference("Post.count") { ... }`
#[track_caller]
pub fn assert_no_difference<T>(count: impl Fn() -> i64, block: impl FnOnce() -> T) -> T {
    assert_difference(count, 0, block)
}

/// `assert_queries_count(2) { ... }`: exactly `n` SQL queries run in `block`.
#[track_caller]
pub fn assert_queries_count<T>(n: usize, block: impl FnOnce() -> T) -> T {
    let before = crate::record::query_count();
    let result = block();
    let ran = crate::record::query_count() - before;
    assert_eq!(ran, n, "expected {n} queries, but {ran} ran");
    result
}

/// Filter for job test helpers (`only:`, `except:`, `queue:`, `at:`).
#[derive(Debug, Clone, Default)]
pub struct JobFilter {
    only: Vec<String>,
    except: Vec<String>,
    queues: Vec<String>,
    at: Option<DateTime>,
}

impl JobFilter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn only<J: crate::Job>(mut self) -> Self {
        self.only.push(crate::jobs::job_name::<J>().to_string());
        self
    }

    pub fn except<J: crate::Job>(mut self) -> Self {
        self.except.push(crate::jobs::job_name::<J>().to_string());
        self
    }

    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queues.push(queue.into());
        self
    }

    /// Cutoff time for scheduled jobs (`scheduled_at <= at`).
    pub fn at(mut self, at: DateTime) -> Self {
        self.at = Some(at);
        self
    }

    fn append_class_sql(&self, sql: &mut String, binds: &mut Vec<Value>) {
        if !self.only.is_empty() {
            let marks = vec!["?"; self.only.len()].join(", ");
            sql.push_str(&format!(" AND class_name IN ({marks})"));
            for name in &self.only {
                binds.push(name.to_value());
            }
        }
        if !self.except.is_empty() {
            let marks = vec!["?"; self.except.len()].join(", ");
            sql.push_str(&format!(" AND class_name NOT IN ({marks})"));
            for name in &self.except {
                binds.push(name.to_value());
            }
        }
    }

    fn append_sql(&self, sql: &mut String, binds: &mut Vec<Value>) {
        self.append_class_sql(sql, binds);
        if !self.queues.is_empty() {
            let marks = vec!["?"; self.queues.len()].join(", ");
            sql.push_str(&format!(" AND queue IN ({marks})"));
            for queue in &self.queues {
                binds.push(queue.to_value());
            }
        }
        if let Some(at) = self.at {
            sql.push_str(" AND scheduled_at <= ?");
            binds.push(at.to_value());
        }
    }

    fn matches_envelope(&self, env: &JobEnvelope) -> bool {
        if !self.only.is_empty() && !self.only.iter().any(|c| c == &env.job_class) {
            return false;
        }
        if self.except.iter().any(|c| c == &env.job_class) {
            return false;
        }
        if !self.queues.is_empty() && !self.queues.iter().any(|q| q == &env.queue_name) {
            return false;
        }
        if let Some(cutoff) = self.at
            && env.scheduled_at.is_some_and(|at| at > cutoff)
        {
            return false;
        }
        true
    }
}

fn last_job_id() -> i64 {
    with_connection(|c| {
        if !c.table_exists("nails_jobs")? {
            return Ok(0);
        }
        c.query_row("SELECT COALESCE(MAX(id), 0) FROM nails_jobs", &[])
    })
    .unwrap_or(0)
}

fn perform_filtered_jobs(filter: &JobFilter, min_id: Option<i64>, propagate_errors: bool, max_jobs: usize) -> Result<usize> {
    let claim_filter =
        ClaimFilter { queues: &filter.queues, only_classes: &filter.only, except_classes: &filter.except, due_before: filter.at, min_id, process_id: None };
    crate::jobs::work_off_filtered(&claim_filter, propagate_errors, max_jobs, |row_id, recorded| {
        PERFORMED.set(PERFORMED.get() + 1);
        PERFORMED_LOG.with(|log| log.borrow_mut().push((row_id, recorded)));
    })
}

fn enqueued_jobs_matching(filter: &JobFilter) -> i64 {
    with_connection(|c| {
        if !c.table_exists("nails_jobs")? {
            return Ok(0);
        }
        let mut sql = String::from("SELECT COUNT(*) FROM nails_jobs WHERE finished_at IS NULL AND failed_at IS NULL");
        let mut binds: Vec<Value> = Vec::new();
        filter.append_sql(&mut sql, &mut binds);
        c.query_row(&sql, &binds)
    })
    .unwrap_or(0)
}

/// Jobs waiting in the queue right now.
pub fn enqueued_jobs() -> i64 {
    enqueued_jobs_matching(&JobFilter::new())
}

/// `assert_enqueued_jobs 1 do ... end`
#[track_caller]
pub fn assert_enqueued_jobs<T>(n: i64, block: impl FnOnce() -> T) -> T {
    assert_difference(enqueued_jobs, n, block)
}

/// `assert_no_enqueued_jobs do ... end`
#[track_caller]
pub fn assert_no_enqueued_jobs<T>(block: impl FnOnce() -> T) -> T {
    assert_enqueued_jobs(0, block)
}

/// `assert_enqueued_jobs 1, only: ..., except: ..., queue: ... do ... end`
#[track_caller]
pub fn assert_enqueued_jobs_with<T>(n: i64, filter: JobFilter, block: impl FnOnce() -> T) -> T {
    assert_difference(|| enqueued_jobs_matching(&filter), n, block)
}

/// `assert_no_enqueued_jobs only: ..., except: ..., queue: ... do ... end`
#[track_caller]
pub fn assert_no_enqueued_jobs_with<T>(filter: JobFilter, block: impl FnOnce() -> T) -> T {
    assert_enqueued_jobs_with(0, filter, block)
}

/// `assert_enqueued_with(job: CleanupJob, args: ...) { ... }` is
/// `assert_enqueued_with(|job: &CleanupJob| job.post_id == 1, || { ... })`:
/// `block` enqueued a `CleanupJob` whose arguments match.
#[track_caller]
pub fn assert_enqueued_with<J: crate::Job, T>(matches: impl Fn(&J) -> bool, block: impl FnOnce() -> T) -> T {
    let before = last_job_id();
    let result = block();
    let name = crate::jobs::job_name::<J>();
    let enqueued: Vec<String> = with_connection(|c| {
        if !c.table_exists("nails_jobs")? {
            return Ok(Vec::new());
        }
        c.query("SELECT arguments FROM nails_jobs WHERE id > ? AND class_name = ? ORDER BY id", &[before.to_value(), name.to_value()])?
            .iter()
            .map(|r| r.get_index(0))
            .collect()
    })
    .expect("enqueued jobs");
    let found = enqueued.iter().any(|args| serde_json::from_str::<J>(args).is_ok_and(|job| matches(&job)));
    assert!(found, "No matching {name} was enqueued. Enqueued {name} arguments: {enqueued:?}");
    result
}

/// Asserts that `block` enqueued a job of type `J` whose [`JobEnvelope`] and
/// deserialized arguments both satisfy `matches` (e.g. checking queue, priority,
/// scheduled_at, or metadata alongside arguments).
#[track_caller]
pub fn assert_enqueued_envelope_with<J: crate::Job, T>(matches: impl Fn(&JobEnvelope, &J) -> bool, block: impl FnOnce() -> T) -> T {
    let before = last_job_id();
    let result = block();
    let name = crate::jobs::job_name::<J>();
    let envelopes: Vec<JobEnvelope> = with_connection(|c| {
        if !c.table_exists("nails_jobs")? {
            return Ok(Vec::new());
        }
        c.query(
            "SELECT id, job_id, queue, priority, class_name, arguments, attempts, reclaims,
                    exception_executions, continuation, resumptions, metadata,
                    concurrency_key, concurrency_limit, concurrency_duration_secs, concurrency_on_conflict,
                    batch_id, callback_batch_id, scheduled_at, created_at
             FROM nails_jobs WHERE id > ? AND class_name = ? ORDER BY id",
            &[before.to_value(), name.to_value()],
        )?
        .iter()
        .map(row_to_envelope)
        .collect()
    })
    .expect("enqueued job envelopes");
    let found = envelopes.iter().any(|env| serde_json::from_value::<J>(env.arguments.clone()).is_ok_and(|job| matches(env, &job)));
    assert!(found, "No matching {name} envelope was enqueued. Enqueued {name} envelopes: {envelopes:?}");
    result
}

thread_local! {
    static PERFORMED: Cell<usize> = const { Cell::new(0) };
    static PERFORMED_LOG: RefCell<Vec<(i64, JobEnvelope)>> = const { RefCell::new(Vec::new()) };
}

/// `perform_enqueued_jobs`: runs every due job on this thread, propagating
/// unhandled terminal job failures and panics.
pub fn perform_enqueued_jobs() -> usize {
    perform_filtered_jobs(&JobFilter::new(), None, true, 1000).expect("perform enqueued jobs")
}

/// Runs every due job on this thread without propagating terminal job failures
/// (recording `failed_at` and `last_error` in `nails_jobs` instead).
pub fn perform_enqueued_jobs_allowing_errors() -> usize {
    perform_filtered_jobs(&JobFilter::new(), None, false, 1000).expect("perform enqueued jobs")
}

/// Runs due jobs matching `filter`, leaving non-matching rows untouched.
/// Propagates unhandled terminal job failures.
pub fn perform_enqueued_jobs_with(filter: JobFilter) -> usize {
    perform_filtered_jobs(&filter, None, true, 1000).expect("perform enqueued jobs")
}

/// `assert_performed_jobs 1 do ... end`: runs due jobs enqueued during `block`
/// (leaving earlier enqueued jobs untouched) and asserts the total jobs performed
/// during `block` equals `n`.
#[track_caller]
pub fn assert_performed_jobs<T>(n: usize, block: impl FnOnce() -> T) -> T {
    let before_id = last_job_id();
    let before_performed = PERFORMED.get();
    let result = block();
    perform_filtered_jobs(&JobFilter::new(), Some(before_id), true, 1000).expect("perform enqueued jobs");
    let ran = PERFORMED.get() - before_performed;
    assert_eq!(ran, n, "expected {n} performed jobs, but {ran} ran");
    result
}

/// `assert_no_performed_jobs do ... end`
#[track_caller]
pub fn assert_no_performed_jobs<T>(block: impl FnOnce() -> T) -> T {
    assert_performed_jobs(0, block)
}

/// `assert_performed_jobs 1, only: ..., except: ..., queue: ..., at: ... do ... end`:
/// runs matching due jobs enqueued during `block` and asserts `n` matching jobs
/// were performed during `block`.
#[track_caller]
pub fn assert_performed_jobs_with<T>(n: usize, filter: JobFilter, block: impl FnOnce() -> T) -> T {
    let before_id = last_job_id();
    let before_log = PERFORMED_LOG.with(|l| l.borrow().len());
    let result = block();
    perform_filtered_jobs(&filter, Some(before_id), true, 1000).expect("perform enqueued jobs");

    let ran = PERFORMED_LOG.with(|l| l.borrow()[before_log..].iter().filter(|(_, env)| filter.matches_envelope(env)).count());
    assert_eq!(ran, n, "expected {n} performed jobs matching {filter:?}, but {ran} ran");
    result
}

/// `assert_performed_with(job: CleanupJob, args: ...) { ... }`:
/// runs due jobs enqueued during `block` and asserts a performed `J` matches.
#[track_caller]
pub fn assert_performed_with<J: crate::Job, T>(matches: impl Fn(&J) -> bool, block: impl FnOnce() -> T) -> T {
    let before_id = last_job_id();
    let before_log = PERFORMED_LOG.with(|l| l.borrow().len());
    let result = block();
    perform_filtered_jobs(&JobFilter::new(), Some(before_id), true, 1000).expect("perform enqueued jobs");

    let name = crate::jobs::job_name::<J>();
    let envelopes: Vec<JobEnvelope> =
        PERFORMED_LOG.with(|l| l.borrow()[before_log..].iter().filter(|(_, env)| env.job_class == name).map(|(_, env)| env.clone()).collect());

    let found = envelopes.iter().any(|env| serde_json::from_value::<J>(env.arguments.clone()).is_ok_and(|job| matches(&job)));
    let args: Vec<_> = envelopes.iter().map(|e| &e.arguments).collect();
    assert!(found, "No matching {name} was performed. Performed {name} arguments: {args:?}");
    result
}

/// `ActionMailer::Base.deliveries`
pub fn deliveries() -> Vec<crate::mailer::Message> {
    crate::mailer::deliveries()
}

/// `assert_emails 1 do ... end`
#[track_caller]
pub fn assert_emails<T>(n: i64, block: impl FnOnce() -> T) -> T {
    assert_difference(|| crate::mailer::deliveries().len() as i64, n, block)
}

/// `assert_no_emails do ... end`
#[track_caller]
pub fn assert_no_emails<T>(block: impl FnOnce() -> T) -> T {
    assert_emails(0, block)
}

/// `assert_enqueued_emails 1 do ... end`
#[track_caller]
pub fn assert_enqueued_emails<T>(n: i64, block: impl FnOnce() -> T) -> T {
    assert_enqueued_jobs_with(n, JobFilter::new().only::<crate::mailer::MailDeliveryJob>(), block)
}

/// `assert_no_enqueued_emails do ... end`
#[track_caller]
pub fn assert_no_enqueued_emails<T>(block: impl FnOnce() -> T) -> T {
    assert_enqueued_emails(0, block)
}

/// Performs all due enqueued `MailDeliveryJob`s and returns how many ran.
pub fn deliver_enqueued_emails() -> usize {
    perform_enqueued_jobs_with(JobFilter::new().only::<crate::mailer::MailDeliveryJob>())
}

/// `interrupt_job_during_step(step_name, cursor) { ... }`: triggers a cooperative
/// continuation interrupt while job `J` is inside `step_name` (matching `cursor`
/// when `Some`, or any cursor when `None`).
pub fn interrupt_job_during_step<J: crate::Job, C: serde::Serialize, T>(step_name: &str, cursor: Option<C>, block: impl FnOnce() -> T) -> T {
    let expected_cursor = cursor.map(|c| serde_json::to_value(c).expect("serialize interrupt cursor"));
    let step_name = step_name.to_string();
    let job_class = crate::jobs::job_name::<J>();
    let predicate = Arc::new(move |env: &JobEnvelope| {
        if env.job_class != job_class {
            return None;
        }
        let cont = env.continuation.as_ref()?;
        let (name, cur) = cont.current.as_ref()?;
        if name != &step_name {
            return None;
        }
        if let Some(expected) = &expected_cursor
            && cur != expected
        {
            return None;
        }
        Some(format!("test interrupt during step '{step_name}'"))
    });
    crate::jobs::with_test_stopping(predicate, block)
}

/// `interrupt_job_after_step(step_name) { ... }`: triggers a cooperative
/// continuation interrupt right after job `J` completes `step_name` (before the
/// next step starts).
pub fn interrupt_job_after_step<J: crate::Job, T>(step_name: &str, block: impl FnOnce() -> T) -> T {
    let step_name = step_name.to_string();
    let job_class = crate::jobs::job_name::<J>();
    let predicate = Arc::new(move |env: &JobEnvelope| {
        if env.job_class != job_class {
            return None;
        }
        let cont = env.continuation.as_ref()?;
        if cont.current.is_none() && cont.completed.last().map(String::as_str) == Some(step_name.as_str()) {
            Some(format!("test interrupt after step '{step_name}'"))
        } else {
            None
        }
    });
    crate::jobs::with_test_stopping(predicate, block)
}

/// `assert_changes -> { post.title }, from: "a", to: "b" do ... end`
#[track_caller]
pub fn assert_changes<V: PartialEq<W> + Debug, W: Debug, T>(value: impl Fn() -> V, from: W, to: W, block: impl FnOnce() -> T) -> T {
    let before = value();
    assert!(before == from, "expected the value to change from {from:?}, but it was {before:?}");
    let result = block();
    let after = value();
    assert!(after == to, "expected the value to change to {to:?}, but it became {after:?}");
    result
}

/// `assert_no_changes -> { post.title } do ... end`
#[track_caller]
pub fn assert_no_changes<V: PartialEq + Debug, T>(value: impl Fn() -> V, block: impl FnOnce() -> T) -> T {
    let before = value();
    let result = block();
    let after = value();
    assert!(after == before, "expected the value not to change, but it changed from {before:?} to {after:?}");
    result
}

/// What `assert_response` accepts: a status code or a Rails symbol name.
pub trait StatusMatcher {
    fn matches(&self, status: u16) -> bool;
    fn describe(&self) -> String;
}

impl StatusMatcher for u16 {
    fn matches(&self, status: u16) -> bool {
        *self == status
    }
    fn describe(&self) -> String {
        self.to_string()
    }
}

impl StatusMatcher for &str {
    fn matches(&self, status: u16) -> bool {
        match *self {
            "success" => (200..300).contains(&status),
            "redirect" => (300..400).contains(&status),
            "missing" | "not_found" => status == 404,
            "error" => status >= 500,
            "created" => status == 201,
            "no_content" => status == 204,
            "unprocessable_entity" | "unprocessable_content" => status == 422,
            "bad_request" => status == 400,
            other => panic!("unknown response type :{other}"),
        }
    }
    fn describe(&self) -> String {
        format!(":{self}")
    }
}

// ---------------------------------------------------------------------------
// Integration tests
// ---------------------------------------------------------------------------

/// `ActionDispatch::IntegrationTest`: requests go straight through the app's
/// router and controllers (no socket), cookies persist across requests, and
/// the database is rolled back when this value drops.
pub struct IntegrationTest {
    app: Arc<AppState>,
    cookies: BTreeMap<String, String>,
    response: Option<Response>,
    _transaction: TestTransaction,
}

impl IntegrationTest {
    pub fn new(application: fn() -> Application) -> Self {
        let app = boot(application);
        Self { app, cookies: BTreeMap::new(), response: None, _transaction: TestTransaction::begin() }
    }

    /// `posts_path` is `t.path("posts")`.
    pub fn path(&self, name: &str) -> String {
        self.app.routes.path(name, &[]).unwrap_or_else(|e| panic!("{e}"))
    }

    /// `post_path(@post)` is `t.path_for("post", &post)`.
    pub fn path_for(&self, name: &str, record: &impl ToParam) -> String {
        self.app.routes.path(name, &[record.to_param()]).unwrap_or_else(|e| panic!("{e}"))
    }

    fn request(&mut self, method: &str, path: &str, body: Vec<u8>, content_type: Option<&str>, accept: Option<&str>) -> &Response {
        let (path, query) = path.split_once('?').map(|(p, q)| (p.to_string(), q.to_string())).unwrap_or((path.to_string(), String::new()));
        let mut headers = vec![("host".to_string(), "www.example.com".to_string())];
        if let Some(ct) = content_type {
            headers.push(("content-type".into(), ct.into()));
        }
        if let Some(a) = accept {
            headers.push(("accept".into(), a.into()));
        }
        if !self.cookies.is_empty() {
            headers.push(("cookie".into(), self.cookie_header()));
        }
        let request = Request { method: method.into(), path, query_string: query, headers, remote_ip: "127.0.0.1".into() };
        let response = crate::app::dispatch(self.app.clone(), request, body);
        for (k, v) in &response.headers {
            if k == "set-cookie" {
                self.store_cookie(v);
            }
        }
        self.response.insert(response)
    }

    fn cookie_header(&self) -> String {
        self.cookies.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("; ")
    }

    fn store_cookie(&mut self, set_cookie: &str) {
        if let Some((name, value)) = set_cookie.split(';').next().and_then(|c| c.split_once('=')) {
            self.cookies.insert(name.to_string(), value.to_string());
        }
    }

    fn cookie_jar(&self) -> crate::cookies::Cookies {
        crate::cookies::Cookies::new(Some(&self.cookie_header()), self.app.cookie_signing_key, self.app.cookie_encryption_key)
    }

    /// `cookies.signed[:name]`, as the app would read it.
    pub fn signed_cookie(&self, name: &str) -> Option<String> {
        self.cookie_jar().signed(name)
    }

    /// Sets a cookie signed with the app's key, as if a response had set it.
    pub fn set_signed_cookie(&mut self, name: &str, value: &str) {
        let mut jar = self.cookie_jar();
        jar.set_signed(name, value);
        for set_cookie in std::mem::take(&mut jar.outgoing) {
            self.store_cookie(&set_cookie);
        }
    }

    /// `cookies.delete(:name)`
    pub fn delete_cookie(&mut self, name: &str) {
        self.cookies.remove(name);
    }

    fn form(params: &[(&str, String)]) -> Vec<u8> {
        let mut s = form_urlencoded::Serializer::new(String::new());
        for (k, v) in params {
            s.append_pair(k, v);
        }
        s.finish().into_bytes()
    }

    pub fn get(&mut self, path: &str) -> &Response {
        self.request("GET", path, vec![], None, None)
    }

    /// `post posts_url, params: { post: { title: "x" } }` is
    /// `t.post(&t.path("posts"), &[("post[title]", "x".into())])`.
    pub fn post(&mut self, path: &str, params: &[(&str, String)]) -> &Response {
        self.request("POST", path, Self::form(params), Some("application/x-www-form-urlencoded"), None)
    }

    pub fn patch(&mut self, path: &str, params: &[(&str, String)]) -> &Response {
        self.request("PATCH", path, Self::form(params), Some("application/x-www-form-urlencoded"), None)
    }

    pub fn put(&mut self, path: &str, params: &[(&str, String)]) -> &Response {
        self.request("PUT", path, Self::form(params), Some("application/x-www-form-urlencoded"), None)
    }

    pub fn delete(&mut self, path: &str) -> &Response {
        self.request("DELETE", path, vec![], None, None)
    }

    pub fn get_json(&mut self, path: &str) -> &Response {
        self.request("GET", path, vec![], None, Some("application/json"))
    }

    /// `post posts_url, params: {...}, as: :json`
    pub fn post_json(&mut self, path: &str, body: serde_json::Value) -> &Response {
        self.request("POST", path, body.to_string().into_bytes(), Some("application/json"), Some("application/json"))
    }

    pub fn patch_json(&mut self, path: &str, body: serde_json::Value) -> &Response {
        self.request("PATCH", path, body.to_string().into_bytes(), Some("application/json"), Some("application/json"))
    }

    pub fn delete_json(&mut self, path: &str) -> &Response {
        self.request("DELETE", path, vec![], None, Some("application/json"))
    }

    /// `response`
    pub fn response(&self) -> &Response {
        self.response.as_ref().expect("no request has been made yet")
    }

    /// `response.body`
    pub fn body(&self) -> String {
        String::from_utf8_lossy(&self.response().body).into_owned()
    }

    /// `response.parsed_body` for JSON responses.
    pub fn json(&self) -> serde_json::Value {
        serde_json::from_slice(&self.response().body).unwrap_or_else(|e| panic!("response is not JSON ({e}): {}", self.body()))
    }

    /// `assert_response :success` is `t.assert_response("success")`; codes work too.
    #[track_caller]
    pub fn assert_response(&self, expected: impl StatusMatcher) {
        let status = self.response().status;
        assert!(expected.matches(status), "Expected response to be a <{}>, but was a <{status}>\n{}", expected.describe(), self.excerpt());
    }

    /// `assert_redirected_to post_url(@post)`
    #[track_caller]
    pub fn assert_redirected_to(&self, path: &str) {
        let location = self.response().headers.iter().find(|(k, _)| k == "location").map(|(_, v)| v.as_str()).unwrap_or("");
        let location = location.strip_prefix("http://www.example.com").unwrap_or(location);
        assert!((300..400).contains(&self.response().status), "Expected response to be a redirect, but was a <{}>\n{}", self.response().status, self.excerpt());
        assert_eq!(location, path, "Expected redirect to <{path}>, but was <{location}>");
    }

    /// Asserts the body contains `text` (a lightweight `assert_select`).
    #[track_caller]
    pub fn assert_body_includes(&self, text: &str) {
        assert!(self.body().contains(text), "Expected response body to include {text:?}\n{}", self.excerpt());
    }

    fn select(&self, css: &str) -> Vec<String> {
        let selector = scraper::Selector::parse(css).unwrap_or_else(|e| panic!("invalid CSS selector {css:?}: {e}"));
        let html = scraper::Html::parse_document(&self.body());
        html.select(&selector).map(|el| el.text().collect::<String>().split_whitespace().collect::<Vec<_>>().join(" ")).collect()
    }

    /// `assert_select "h1"`: at least one element matches `css`.
    #[track_caller]
    pub fn assert_select(&self, css: &str) {
        assert!(!self.select(css).is_empty(), "Expected at least 1 element matching {css:?}, found 0\n{}", self.excerpt());
    }

    /// `assert_select "li", count: 2`
    #[track_caller]
    pub fn assert_select_count(&self, css: &str, n: usize) {
        let found = self.select(css).len();
        assert_eq!(found, n, "Expected exactly {n} elements matching {css:?}, found {found}\n{}", self.excerpt());
    }

    /// `assert_select "h1", "Posts"`: some match has exactly this text
    /// (whitespace collapsed, like Rails).
    #[track_caller]
    pub fn assert_select_text(&self, css: &str, text: &str) {
        let texts = self.select(css);
        assert!(texts.iter().any(|t| t == text), "Expected an element matching {css:?} with text {text:?}, found {texts:?}");
    }

    /// `follow_redirect!`
    pub fn follow_redirect(&mut self) -> &Response {
        let location = self.response().headers.iter().find(|(k, _)| k == "location").map(|(_, v)| v.clone()).expect("not a redirect");
        let path = location.strip_prefix("http://www.example.com").unwrap_or(&location).to_string();
        self.get(&path)
    }

    fn excerpt(&self) -> String {
        let body = self.body();
        let short: String = body.chars().take(600).collect();
        if short.len() < body.len() { format!("{short}...") } else { short }
    }
}
