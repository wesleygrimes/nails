//! Active Job with a Solid Queue-style backend: jobs are rows in the
//! `nails_jobs` table, claimed atomically by workers polling SQLite.
//! `nails server` runs a worker thread in development; `nails jobs` runs a
//! dedicated worker process (Rails' `bin/jobs`).

use std::any::type_name;
use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::OnceLock;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

use chrono::TimeDelta;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::DateTime;
use crate::db::{Dialect, ToValue};
use crate::error::{Error, Result};
use crate::record::with_connection;

/// A background job. Its fields are the job's arguments and are stored as
/// JSON, so derive `Serialize` and `Deserialize`.
///
/// ```ignore
/// #[derive(Serialize, Deserialize)]
/// pub struct CleanupJob { pub post_id: i64 }
///
/// impl Job for CleanupJob {
///     fn perform(&self) -> Result<()> { Ok(()) }
/// }
///
/// CleanupJob { post_id: 1 }.perform_later()?;
/// ```
pub trait Job: Serialize + DeserializeOwned + 'static {
    fn perform(&self) -> Result<()>;

    /// `queue_as :default`
    fn queue() -> &'static str
    where
        Self: Sized,
    {
        "default"
    }

    /// `retry_on StandardError, attempts: n`. Defaults to no retries, like Rails.
    fn max_attempts() -> u32
    where
        Self: Sized,
    {
        1
    }

    /// Runs the job inline, with the usual job logging.
    fn perform_now(&self) -> Result<()>
    where
        Self: Sized,
    {
        let name = job_name::<Self>();
        crate::log(format!("[ActiveJob] [{name}] Performing {name} from Inline({}) with arguments: {}", Self::queue(), preview(&arguments(self)?)));
        let started = Instant::now();
        let result = self.perform();
        crate::log(format!("[ActiveJob] [{name}] Performed {name} from Inline({}) in {:.1}ms", Self::queue(), ms(started)));
        result
    }

    /// Enqueues the job to run as soon as a worker is free. Returns the job id.
    fn perform_later(&self) -> Result<i64>
    where
        Self: Sized,
    {
        enqueue(self, crate::now())
    }

    /// `set(wait: 10.minutes).perform_later`
    fn perform_later_in(&self, wait: Duration) -> Result<i64>
    where
        Self: Sized,
    {
        enqueue(self, crate::now() + TimeDelta::from_std(wait).unwrap_or_default())
    }

    /// `set(wait_until: time).perform_later`
    fn perform_later_at(&self, at: DateTime) -> Result<i64>
    where
        Self: Sized,
    {
        enqueue(self, at)
    }
}

/// `CleanupJob`, from the job's Rust type.
pub fn job_name<J: ?Sized>() -> &'static str {
    let full = type_name::<J>();
    full.rsplit("::").next().unwrap_or(full)
}

fn arguments<J: Serialize>(job: &J) -> Result<String> {
    serde_json::to_string(job).map_err(|e| Error::Other(format!("could not serialize job arguments: {e}")))
}

/// Job arguments for the log, shortened like Rails' log truncation.
fn preview(args: &str) -> String {
    if args.chars().count() <= 200 { args.to_string() } else { format!("{}...", args.chars().take(200).collect::<String>()) }
}

fn ms(started: Instant) -> f64 {
    started.elapsed().as_secs_f64() * 1000.0
}

type Handler = Box<dyn Fn(&str) -> Result<()> + Send + Sync>;

/// The job classes a worker can run, registered in `app/jobs/mod.rs`.
#[derive(Default)]
pub struct Jobs {
    handlers: HashMap<&'static str, (Handler, u32)>,
}

impl Jobs {
    pub fn register<J: Job>(&mut self) -> &mut Self {
        let handler: Handler = Box::new(|args: &str| {
            let job: J = serde_json::from_str(args).map_err(|e| Error::Other(format!("could not deserialize {}: {e}", job_name::<J>())))?;
            job.perform()
        });
        self.handlers.insert(job_name::<J>(), (handler, J::max_attempts()));
        self
    }
}

static REGISTRY: OnceLock<Jobs> = OnceLock::new();

thread_local! {
    // Per connection (connections are per thread): has the table been ensured?
    static TABLE_READY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Installs the job registry (plus the built-in mail delivery job). Called
/// at boot by `Application::run`; tests call it directly.
pub fn install(mut jobs: Jobs) {
    jobs.register::<crate::mailer::MailDeliveryJob>();
    let _ = REGISTRY.set(jobs);
}

pub(crate) fn ensure_table() -> Result<()> {
    if TABLE_READY.get() {
        return Ok(());
    }
    with_connection(|c| {
        let (id, timestamp) = match c.dialect() {
            Dialect::Sqlite => ("id INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL", "datetime(6)"),
            Dialect::Postgres => ("id bigserial PRIMARY KEY", "timestamp(6)"),
        };
        c.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS nails_jobs (
                {id},
                queue varchar NOT NULL,
                class_name varchar NOT NULL,
                arguments text NOT NULL,
                attempts integer NOT NULL DEFAULT 0,
                scheduled_at {timestamp} NOT NULL,
                claimed_at {timestamp},
                finished_at {timestamp},
                failed_at {timestamp},
                last_error text,
                created_at {timestamp} NOT NULL
            );
            CREATE INDEX IF NOT EXISTS index_nails_jobs_for_polling ON nails_jobs (finished_at, failed_at, claimed_at, scheduled_at);",
        ))?;
        Ok(())
    })?;
    TABLE_READY.set(true);
    Ok(())
}

fn enqueue<J: Job>(job: &J, at: DateTime) -> Result<i64> {
    ensure_table()?;
    let args = arguments(job)?;
    let now = crate::now();
    let id: i64 = with_connection(|c| {
        c.query_row(
            "INSERT INTO nails_jobs (queue, class_name, arguments, scheduled_at, created_at) VALUES (?, ?, ?, ?, ?) RETURNING id",
            &[J::queue().to_value(), job_name::<J>().to_value(), args.to_value(), at.to_value(), now.to_value()],
        )
    })?;
    let when = if at > now { format!(" at {}", at.format("%Y-%m-%d %H:%M:%S UTC")) } else { String::new() };
    crate::log(format!("[ActiveJob] Enqueued {} (Job ID: {id}) to NailsQueue({}){when} with arguments: {}", job_name::<J>(), J::queue(), preview(&args)));
    Ok(id)
}

struct Claimed {
    id: i64,
    class_name: String,
    arguments: String,
    attempts: u32,
    queue: String,
    created_at: DateTime,
}

/// How long a claim lasts before another worker may take the job, for a
/// worker that died mid-job. `NAILS_JOB_CLAIM_TIMEOUT` (seconds) overrides
/// the 10 minute default. A live worker renews its claim while the job runs,
/// so only a dead worker's claim gets this old.
fn claim_timeout() -> TimeDelta {
    let secs = std::env::var("NAILS_JOB_CLAIM_TIMEOUT").ok().and_then(|s| s.parse::<u32>().ok()).filter(|&s| s > 0).unwrap_or(600);
    TimeDelta::seconds(secs.into())
}

/// Renews job `id`'s claim every third of the timeout until `stop` hangs up.
/// It runs on its own thread, so it opens its own connection, and only once
/// the job outlasts the first interval.
fn heartbeat(id: i64, stop: &Receiver<()>) {
    let interval = (claim_timeout() / 3).to_std().unwrap_or(Duration::from_secs(1));
    while stop.recv_timeout(interval) == Err(RecvTimeoutError::Timeout) {
        if let Err(e) = with_connection(|c| c.execute("UPDATE nails_jobs SET claimed_at = ? WHERE id = ?", &[crate::now().to_value(), id.to_value()])) {
            crate::log(format!("[NailsQueue] Could not renew the claim on job {id}: {e}"));
        }
    }
}

/// Atomically claims the next due job, including one whose claim has timed
/// out. One UPDATE ... RETURNING, so two workers can never take the same row.
fn claim_next() -> Result<Option<Claimed>> {
    ensure_table()?;
    let now = crate::now();
    let stale = now - claim_timeout();
    with_connection(|c| {
        // On Postgres, SKIP LOCKED lets workers claim different rows at
        // once instead of queueing behind each other's locks.
        let lock = if c.dialect() == Dialect::Postgres { " FOR UPDATE SKIP LOCKED" } else { "" };
        let rows = c.query(
            &format!(
                "UPDATE nails_jobs SET claimed_at = ?, attempts = attempts + 1
                 WHERE id = (SELECT id FROM nails_jobs
                             WHERE finished_at IS NULL AND failed_at IS NULL AND (claimed_at IS NULL OR claimed_at <= ?) AND scheduled_at <= ?
                             ORDER BY scheduled_at, id LIMIT 1{lock})
                 RETURNING id, class_name, arguments, attempts, queue, created_at"
            ),
            &[now.to_value(), stale.to_value(), now.to_value()],
        )?;
        Ok(match rows.first() {
            Some(r) => Some(Claimed {
                id: r.get("id")?,
                class_name: r.get("class_name")?,
                arguments: r.get("arguments")?,
                attempts: r.get("attempts")?,
                queue: r.get("queue")?,
                created_at: r.get("created_at")?,
            }),
            None => None,
        })
    })
}

fn execute(job: Claimed) -> Result<()> {
    let registry = REGISTRY.get_or_init(|| {
        let mut jobs = Jobs::default();
        jobs.register::<crate::mailer::MailDeliveryJob>();
        jobs
    });
    let name = job.class_name.as_str();
    let tag = format!("[ActiveJob] [{name}] [{}]", job.id);
    crate::log(format!(
        "{tag} Performing {name} (Job ID: {}) from NailsQueue({}) enqueued at {} with arguments: {}",
        job.id,
        job.queue,
        job.created_at.format("%Y-%m-%dT%H:%M:%SZ"),
        preview(&job.arguments)
    ));
    let started = Instant::now();
    let (outcome, max_attempts) = match registry.handlers.get(name) {
        // Only a reclaim after a worker died can push attempts past the max.
        Some((_, max)) if job.attempts > *max => (Err(Error::Other("the worker running this job stopped before it finished".into())), *max),
        Some((handler, max)) => {
            let run = std::thread::scope(|s| {
                let (running, stop) = mpsc::channel();
                s.spawn(move || heartbeat(job.id, &stop));
                let run = catch_unwind(AssertUnwindSafe(|| handler(&job.arguments)));
                drop(running);
                run
            });
            (run.unwrap_or_else(|panic| Err(Error::Other(panic_message(panic)))), *max)
        }
        None => (Err(Error::Other(format!("uninitialized constant {name} (register it in app/jobs/mod.rs)"))), 1),
    };
    let now = crate::now();
    match outcome {
        Ok(()) => {
            // A delivered mail's rendered body, reset links included, is no longer needed.
            let sql = if name == job_name::<crate::mailer::MailDeliveryJob>() {
                "UPDATE nails_jobs SET finished_at = ?, arguments = '{}' WHERE id = ?"
            } else {
                "UPDATE nails_jobs SET finished_at = ? WHERE id = ?"
            };
            with_connection(|c| c.execute(sql, &[now.to_value(), job.id.to_value()]))?;
            crate::log(format!("{tag} Performed {name} (Job ID: {}) from NailsQueue({}) in {:.1}ms", job.id, job.queue, ms(started)));
        }
        Err(e) if job.attempts < max_attempts => {
            // Rails' :polynomially_longer backoff: attempts**4 + 2 seconds.
            let wait = (job.attempts as i64).pow(4) + 2;
            let at = now + TimeDelta::seconds(wait);
            with_connection(|c| {
                c.execute(
                    "UPDATE nails_jobs SET claimed_at = NULL, scheduled_at = ?, last_error = ? WHERE id = ?",
                    &[at.to_value(), e.to_string().to_value(), job.id.to_value()],
                )
            })?;
            crate::log(format!(
                "{tag} Retrying {name} (Job ID: {}) after {} attempts in {wait} seconds, due to a {} ({e}).",
                job.id,
                job.attempts,
                e.class_name()
            ));
        }
        Err(e) => {
            with_connection(|c| {
                c.execute("UPDATE nails_jobs SET failed_at = ?, last_error = ? WHERE id = ?", &[now.to_value(), e.to_string().to_value(), job.id.to_value()])
            })?;
            crate::log(format!(
                "{tag} Error performing {name} (Job ID: {}) from NailsQueue({}) in {:.1}ms: {} ({e})",
                job.id,
                job.queue,
                ms(started),
                e.class_name()
            ));
        }
    }
    Ok(())
}

fn panic_message(panic: Box<dyn std::any::Any + Send>) -> String {
    let msg = panic.downcast_ref::<&str>().map(|s| s.to_string()).or_else(|| panic.downcast_ref::<String>().cloned());
    format!("job panicked: {}", msg.unwrap_or_else(|| "unknown panic".into()))
}

/// Runs every job that is due right now and returns how many ran. Tests use
/// this like Rails' `perform_enqueued_jobs`.
pub fn work_off() -> Result<usize> {
    let mut count = 0;
    while let Some(job) = claim_next()? {
        execute(job)?;
        count += 1;
    }
    Ok(count)
}

/// Deletes finished jobs older than `NAILS_CLEAR_FINISHED_JOBS_AFTER` seconds
/// (default one day), 500 at a time so no delete holds a long lock, like
/// Solid Queue's `clear_finished_in_batches`. Failed jobs are kept.
pub fn clear_finished() -> Result<usize> {
    ensure_table()?;
    let secs = std::env::var("NAILS_CLEAR_FINISHED_JOBS_AFTER").ok().and_then(|s| s.parse::<u32>().ok()).unwrap_or(86_400);
    let before = crate::now() - TimeDelta::seconds(secs.into());
    let mut total = 0;
    loop {
        let deleted = with_connection(|c| {
            c.execute(
                "DELETE FROM nails_jobs WHERE id IN (SELECT id FROM nails_jobs WHERE finished_at IS NOT NULL AND finished_at < ? LIMIT 500)",
                &[before.to_value()],
            )
        })?;
        total += deleted;
        if deleted < 500 {
            return Ok(total);
        }
    }
}

/// The worker loop: run due jobs, then poll again after `interval`. Old
/// finished jobs are cleared at most every five minutes.
pub fn work(interval: Duration) -> ! {
    let mut cleared: Option<Instant> = None;
    loop {
        if cleared.is_none_or(|at| at.elapsed() >= Duration::from_secs(300)) {
            if let Err(e) = clear_finished() {
                crate::log(format!("[NailsQueue] Could not clear finished jobs: {e}"));
            }
            cleared = Some(Instant::now());
        }
        match work_off() {
            Ok(0) => std::thread::sleep(interval),
            Ok(_) => {}
            Err(e) => {
                crate::log(format!("[NailsQueue] Worker error: {e}"));
                std::thread::sleep(interval);
            }
        }
    }
}

pub(crate) fn spawn_worker() {
    std::thread::Builder::new().name("nails-jobs".into()).spawn(|| work(Duration::from_secs(1))).expect("spawn job worker");
}

/// Counts by state, for `nails jobs:status`.
pub fn status() -> Result<()> {
    ensure_table()?;
    let stale = crate::now() - claim_timeout();
    let counts: Vec<(String, i64)> = with_connection(|c| {
        c.query(
            "SELECT CASE WHEN finished_at IS NOT NULL THEN 'finished' WHEN failed_at IS NOT NULL THEN 'failed'
                         WHEN claimed_at <= ? THEN 'stale' WHEN claimed_at IS NOT NULL THEN 'claimed' ELSE 'pending' END AS state, COUNT(*)
             FROM nails_jobs GROUP BY state ORDER BY state",
            &[stale.to_value()],
        )?
        .iter()
        .map(|r| Ok((r.get_index(0)?, r.get_index(1)?)))
        .collect::<Result<Vec<_>>>()
    })?;
    if counts.is_empty() {
        println!("No jobs.");
    }
    for (state, n) in counts {
        println!("{state:>9}  {n}");
    }
    Ok(())
}
