//! Solid Queue-style RDBMS job queue for [Nails](https://github.com/wesleygrimes/nails)
//! Active Job (SQLite and PostgreSQL).
//!
//! Install in `app/jobs/mod.rs`:
//! ```ignore
//! pub fn register(jobs: &mut nails::Jobs) {
//!     nails_queue::install(jobs);
//!     // jobs.register::<SendWelcomeJob>();
//! }
//! ```
//!
//! Or configure recurring commands and a default IANA timezone via [`install_with`]:
//! ```ignore
//! pub fn register(jobs: &mut nails::Jobs) {
//!     nails_queue::install_with(jobs, |q| {
//!         q.time_zone("America/Toronto")?;
//!         q.register_command("clear_old_sessions", |_ctx| Ok(()));
//!         Ok(())
//!     })
//!     .expect("valid nails-queue configuration");
//! }
//! ```
//!
//! Calling [`install`] or [`install_with`] configures [`DatabaseAdapter`],
//! registers [`RecurringCommandJob`], and wires the `nails jobs*` CLI commands,
//! schema preparation, and in-server supervisor into [`nails::Application`].

pub mod adapter;
pub mod batch;
pub mod concurrency;
pub mod ops;
pub mod recurring;
pub mod schedule;
pub(crate) mod schema;
pub mod supervisor;
pub mod worker;

use std::any::Any;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use nails::error::{Error, Result};
use nails::jobs::backend::{JobBackend, ShutdownHandle, active_backend};
use nails::jobs::{Job, JobCtx, JobError, Jobs};

pub use adapter::DatabaseAdapter;
pub use batch::{Batch, BatchAlreadyFinished, BatchBuilder, BatchProgress, BatchStatus, BatchSweepResult, JobCtxBatchExt};
pub use concurrency::maintain_concurrency;
pub use nails::jobs::{ConcurrencyLimit, DEFAULT_CONCURRENCY_DURATION, OnConflict};
pub use ops::{
    JobQuery, JobSnapshot, JobState, ProcessInfo, Queue, QueueStats, RetryOutcome, cancel_job, clear_failed_before, clear_finished_before, discard_failed,
    list_jobs, list_processes, prune_dead_processes, queue_stats, retry_all_failed, retry_failed,
};
pub use recurring::{
    RecurringCommandJob, RecurringTask, RecurringTaskConfig, create_dynamic_task, delete_dynamic_task, enqueue_recurring_task, find_recurring_task,
    list_recurring_tasks, load_recurring_config, sync_static_tasks, tick_recurring_tasks,
};
pub use schedule::{Schedule, TimeZone};
pub use supervisor::{DispatcherConfig, SchedulerConfig, SupervisorConfig, SupervisorHandle, run_supervisor, spawn_supervisor};
pub use worker::{WorkerConfig, WorkerHandle, clear_finished, spawn_worker_with, status, work, work_off, work_off_queues, work_with};

/// Focused imports for application job files using `nails-queue` batches and
/// concurrency limits (`use nails_queue::prelude::*;`).
pub mod prelude {
    pub use crate::batch::{Batch, BatchBuilder, BatchProgress, BatchStatus, JobCtxBatchExt};
    pub use nails::jobs::{ConcurrencyLimit, OnConflict};
}

type CommandFn = Arc<dyn Fn(&mut JobCtx) -> Result<()> + Send + Sync>;

/// Queue-specific configuration owned by [`SolidQueueBackend`] (swaps atomically
/// with [`nails::jobs::install`]).
#[derive(Default)]
pub struct QueueConfig {
    commands: HashMap<String, CommandFn>,
    time_zone: Option<String>,
}

impl QueueConfig {
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the default IANA timezone (or fixed offset) for recurring schedules
    /// without an explicit zone, validating it eagerly via [`TimeZone::load`].
    pub fn time_zone(&mut self, tz: &str) -> Result<&mut Self> {
        let trimmed = tz.trim();
        if trimmed.is_empty() {
            self.time_zone = None;
            return Ok(self);
        }
        TimeZone::load(trimmed)?;
        self.time_zone = Some(trimmed.to_string());
        Ok(self)
    }

    /// Registers a named Rust closure callable from `config/recurring.yml`
    /// `command:` entries via [`RecurringCommandJob`].
    pub fn register_command(&mut self, name: impl Into<String>, f: impl Fn(&mut JobCtx) -> Result<()> + Send + Sync + 'static) -> &mut Self {
        self.commands.insert(name.into(), Arc::new(f));
        self
    }

    pub(crate) fn configured_time_zone(&self) -> Option<&str> {
        self.time_zone.as_deref()
    }

    pub(crate) fn has_command(&self, name: &str) -> bool {
        self.commands.contains_key(name)
    }

    pub(crate) fn run_command(&self, name: &str, ctx: &mut JobCtx) -> Result<()> {
        let cmd = self.commands.get(name).ok_or_else(|| {
            Error::Job(JobError::UnknownJobClass(format!("unregistered recurring command '{name}' (register it with nails_queue::install_with)")))
        })?;
        cmd(ctx)
    }
}

/// Configures `jobs` to use the RDBMS-backed [`DatabaseAdapter`], registers
/// [`RecurringCommandJob`], and installs the `nails jobs*` CLI & in-server
/// supervisor backend with default [`QueueConfig`].
pub fn install(jobs: &mut Jobs) -> &mut Jobs {
    install_config(jobs, QueueConfig::default())
}

/// Like [`install`], with a closure to configure [`QueueConfig`] (default
/// recurring timezone and named recurring commands).
pub fn install_with(jobs: &mut Jobs, configure: impl FnOnce(&mut QueueConfig) -> Result<()>) -> Result<&mut Jobs> {
    let mut config = QueueConfig::default();
    configure(&mut config)?;
    Ok(install_config(jobs, config))
}

fn install_config(jobs: &mut Jobs, config: QueueConfig) -> &mut Jobs {
    if !jobs.is_registered(RecurringCommandJob::name()) {
        jobs.register::<RecurringCommandJob>();
    }
    jobs.adapter(Arc::new(DatabaseAdapter::default())).backend(Arc::new(SolidQueueBackend::new(config)))
}

pub(crate) fn active_config() -> Arc<QueueConfig> {
    active_backend()
        .and_then(|b| b.as_any().downcast_ref::<SolidQueueBackend>().map(|sq| sq.config.clone()))
        .unwrap_or_else(|| Arc::new(QueueConfig::default()))
}

impl ShutdownHandle for SupervisorHandle {
    fn shutdown(self: Box<Self>) {
        (*self).shutdown();
    }
}

/// [`JobBackend`] wiring `nails jobs*` commands, table creation, recurring
/// configuration, and the in-process supervisor into `nails::Application`.
#[derive(Default, Clone)]
pub struct SolidQueueBackend {
    config: Arc<QueueConfig>,
}

impl SolidQueueBackend {
    pub fn new(config: QueueConfig) -> Self {
        Self { config: Arc::new(config) }
    }
}

impl JobBackend for SolidQueueBackend {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn prepare_schema(&self) -> Result<()> {
        schema::ensure_table()
    }

    fn run_command(&self, command: &str, args: &[String], root: &Path, env: &str) -> Option<Result<()>> {
        match command {
            "jobs" => Some(run_jobs_command(args, root, env)),
            "jobs:check" => Some(run_jobs_check_command(args, root, env)),
            "jobs:status" => Some(worker::status()),
            "jobs:work_off" => Some(worker::work_off().map(|n| println!("Performed {n} job(s)"))),
            "jobs:clear" => Some(worker::clear_finished().map(|n| println!("Cleared {n} finished job(s)"))),
            "jobs:retry" => Some(run_jobs_retry_command(args)),
            "jobs:pause" => Some(run_jobs_pause_command(args)),
            "jobs:resume" => Some(run_jobs_resume_command(args)),
            _ => None,
        }
    }

    fn spawn_in_server(&self, root: &Path, env: &str) -> Result<Option<Box<dyn ShutdownHandle>>> {
        let cfg = SupervisorConfig::load(root, env, None, None)?;
        cfg.validate()?;
        let handle = spawn_supervisor(cfg)?;
        Ok(Some(Box::new(handle)))
    }
}

fn flag(args: &[String], names: &[&str]) -> Option<String> {
    let mut iter = args.iter().skip(1);
    while let Some(arg) = iter.next() {
        for name in names {
            if arg == name {
                return iter.next().cloned();
            }
            if let Some(rest) = arg.strip_prefix(name).and_then(|s| s.strip_prefix('=')) {
                return Some(rest.to_string());
            }
        }
    }
    None
}

fn run_jobs_command(args: &[String], root: &Path, env: &str) -> Result<()> {
    let config_path = flag(args, &["-c", "--config"]).map(PathBuf::from);
    let recurring_path = flag(args, &["-r", "--recurring"]).map(PathBuf::from);
    let mut cfg = SupervisorConfig::load(root, env, config_path.as_deref(), recurring_path.as_deref())?;
    if let Some(q_arg) = flag(args, &["-q", "--queues"]) {
        let queues: Vec<String> = q_arg.split(',').map(str::trim).filter(|q| !q.is_empty()).map(str::to_string).collect();
        let threads = flag(args, &["-t", "--threads"]).and_then(|s| s.parse::<usize>().ok()).filter(|&n| n > 0).unwrap_or(1);
        cfg.workers = vec![WorkerConfig { queues, threads, ..WorkerConfig::default() }];
    } else if let Some(threads) = flag(args, &["-t", "--threads"]).and_then(|s| s.parse::<usize>().ok()).filter(|&n| n > 0)
        && let Some(first) = cfg.workers.first_mut()
    {
        first.threads = threads;
    }
    if args.iter().any(|a| a == "--only-work") {
        cfg.run_scheduler = false;
    }
    if args.iter().any(|a| a == "--only-recurring") {
        cfg.run_workers = false;
    }
    if args.iter().any(|a| a == "--skip-recurring") {
        cfg.run_scheduler = false;
    }
    cfg.validate()?;
    let pool_desc: Vec<String> = cfg
        .workers
        .iter()
        .map(|w| {
            let qs = if w.queues.is_empty() { "*".to_string() } else { w.queues.join(",") };
            format!("[{qs}]x{}", w.threads)
        })
        .collect();
    println!("=> Nails job supervisor started in {env} (pools: {}, recurring: {}; Ctrl-C to stop)", pool_desc.join(", "), cfg.recurring_tasks.len());
    run_supervisor(cfg)
}

fn run_jobs_check_command(args: &[String], root: &Path, env: &str) -> Result<()> {
    let config_path = flag(args, &["-c", "--config"]).map(PathBuf::from);
    let recurring_path = flag(args, &["-r", "--recurring"]).map(PathBuf::from);
    let cfg = SupervisorConfig::load(root, env, config_path.as_deref(), recurring_path.as_deref())?;
    cfg.validate()?;
    println!("Nails job configuration is valid ({} worker pool(s), {} recurring task(s)).", cfg.workers.len(), cfg.recurring_tasks.len());
    Ok(())
}

fn run_jobs_retry_command(args: &[String]) -> Result<()> {
    match args.get(1).map(String::as_str) {
        Some("all") => {
            let n = ops::retry_all_failed(None, None)?;
            println!("Retried {n} failed job(s)");
        }
        Some(raw_id) => {
            let id: i64 = raw_id.parse().map_err(|_| Error::Other(format!("invalid job id '{raw_id}'")))?;
            match ops::retry_failed(id)? {
                RetryOutcome::Retried => println!("Retried job {id}"),
                RetryOutcome::Discarded => println!("Job {id} was discarded due to concurrency conflict"),
                RetryOutcome::NotFailed => println!("Job {id} was not failed"),
            }
        }
        None => return Err(Error::Other("usage: nails jobs:retry <id|all>".into())),
    }
    Ok(())
}

fn run_jobs_pause_command(args: &[String]) -> Result<()> {
    let queue = args.get(1).ok_or_else(|| Error::Other("usage: nails jobs:pause <queue>".into()))?;
    Queue::pause(queue)?;
    println!("Paused queue '{queue}'");
    Ok(())
}

fn run_jobs_resume_command(args: &[String]) -> Result<()> {
    let queue = args.get(1).ok_or_else(|| Error::Other("usage: nails jobs:resume <queue>".into()))?;
    Queue::resume(queue)?;
    println!("Resumed queue '{queue}'");
    Ok(())
}
