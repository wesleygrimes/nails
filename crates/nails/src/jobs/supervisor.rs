//! Multi-pool worker configuration (`config/queue.yml`), wildcard + pause-aware
//! [`QueueSelector`], process registry heartbeats, and coordinated [`Supervisor`].

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::db::ToValue;
use crate::error::{Error, Result};
use crate::jobs::adapter::{
    WorkerConfig, WorkerHandle, clear_finished, ensure_table, spawn_second_signal_exit, spawn_worker_for_process, wait_for_shutdown_signal,
};
use crate::jobs::batch::Batch;
use crate::jobs::concurrency::maintain_concurrency;
use crate::jobs::envelope::uuid_v4;
use crate::jobs::ops::{Queue, prune_dead_processes};
use crate::jobs::recurring::{RecurringTaskConfig, load_recurring_config, scheduler_loop};
use crate::jobs::registry::current_registry;
use crate::record::with_connection;

/// Default threshold after which a silent process row is considered dead (5 minutes).
pub const DEFAULT_PROCESS_ALIVE_THRESHOLD: Duration = Duration::from_secs(300);

/// Default interval between process heartbeats (60 seconds).
pub const DEFAULT_PROCESS_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(60);

/// Maintenance & dispatcher settings from `config/queue.yml`.
#[derive(Debug, Clone)]
pub struct DispatcherConfig {
    pub batch_size: usize,
    pub polling_interval: Duration,
    pub concurrency_maintenance: bool,
    pub concurrency_maintenance_interval: Duration,
    pub batch_maintenance: bool,
    pub batch_stalled_for: Duration,
}

impl Default for DispatcherConfig {
    fn default() -> Self {
        Self {
            batch_size: 500,
            polling_interval: Duration::from_secs(1),
            concurrency_maintenance: true,
            concurrency_maintenance_interval: Duration::from_secs(600),
            batch_maintenance: true,
            batch_stalled_for: Duration::from_secs(300),
        }
    }
}

/// Recurring scheduler settings from `config/queue.yml`.
#[derive(Debug, Clone)]
pub struct SchedulerConfig {
    pub polling_interval: Duration,
    pub dynamic_tasks_enabled: bool,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self { polling_interval: Duration::from_secs(5), dynamic_tasks_enabled: false }
    }
}

/// Full parsed `config/queue.yml` + `config/recurring.yml` supervisor configuration.
#[derive(Debug, Clone)]
pub struct SupervisorConfig {
    pub workers: Vec<WorkerConfig>,
    pub dispatcher: DispatcherConfig,
    pub scheduler: SchedulerConfig,
    pub recurring_tasks: Vec<RecurringTaskConfig>,
    pub run_workers: bool,
    pub run_maintenance: bool,
    pub run_scheduler: bool,
    pub process_alive_threshold: Duration,
    pub process_heartbeat_interval: Duration,
    pub shutdown_timeout: Duration,
}

impl Default for SupervisorConfig {
    fn default() -> Self {
        Self {
            workers: vec![WorkerConfig::default()],
            dispatcher: DispatcherConfig::default(),
            scheduler: SchedulerConfig::default(),
            recurring_tasks: Vec::new(),
            run_workers: true,
            run_maintenance: true,
            run_scheduler: true,
            process_alive_threshold: DEFAULT_PROCESS_ALIVE_THRESHOLD,
            process_heartbeat_interval: DEFAULT_PROCESS_HEARTBEAT_INTERVAL,
            shutdown_timeout: Duration::from_secs(30),
        }
    }
}

impl SupervisorConfig {
    /// Loads `config/queue.yml` and `config/recurring.yml` for `env`, falling
    /// back cleanly to defaults when either file does not exist.
    pub fn load(root: &Path, env: &str, queue_file: Option<&Path>, recurring_file: Option<&Path>) -> Result<Self> {
        let mut cfg = Self::default();
        let qpath = queue_file.map(Path::to_path_buf).unwrap_or_else(|| root.join("config/queue.yml"));
        if qpath.exists() {
            let parsed = load_queue_yml(&qpath, env)?;
            if !parsed.workers.is_empty() {
                cfg.workers = parsed.workers;
            }
            cfg.dispatcher = parsed.dispatcher;
            cfg.scheduler = parsed.scheduler;
            if let Some(t) = parsed.shutdown_timeout {
                cfg.shutdown_timeout = t;
            }
        }
        let rpath = recurring_file.map(Path::to_path_buf).unwrap_or_else(|| root.join("config/recurring.yml"));
        if rpath.exists() {
            cfg.recurring_tasks = load_recurring_config(&rpath, env)?;
        }
        Ok(cfg)
    }

    /// Validates worker pool specs and every configured recurring task (`nails jobs:check`).
    pub fn validate(&self) -> Result<()> {
        if self.run_workers && self.workers.is_empty() {
            return Err(Error::Other("no worker pools configured".into()));
        }
        for (idx, w) in self.workers.iter().enumerate() {
            if w.threads == 0 {
                return Err(Error::Other(format!("worker pool #{idx} must have threads >= 1")));
            }
        }
        if self.run_scheduler {
            let default_tz = current_registry().configured_time_zone().map(str::to_string);
            let mut errors = Vec::new();
            for task in &self.recurring_tasks {
                if let Err(e) = task.validate(default_tz.as_deref()) {
                    errors.push(format!("- {}: {e}", task.key));
                }
            }
            if !errors.is_empty() {
                return Err(Error::Other(format!("invalid recurring tasks:\n{}", errors.join("\n"))));
            }
        }
        Ok(())
    }
}

struct ParsedQueueYml {
    workers: Vec<WorkerConfig>,
    dispatcher: DispatcherConfig,
    scheduler: SchedulerConfig,
    shutdown_timeout: Option<Duration>,
}

fn load_queue_yml(path: &Path, env: &str) -> Result<ParsedQueueYml> {
    let raw = std::fs::read_to_string(path)?;
    let mut doc: serde_yaml::Value = serde_yaml::from_str(&raw).map_err(|e| Error::Other(format!("invalid {}: {e}", path.display())))?;
    doc.apply_merge().map_err(|e| Error::Other(format!("invalid YAML merge in {}: {e}", path.display())))?;

    let section = match doc.as_mapping() {
        Some(map) => map.get(serde_yaml::Value::String(env.to_string())).unwrap_or(&doc),
        None => &doc,
    };

    let mut workers = Vec::new();
    let mut dispatcher = DispatcherConfig::default();
    let mut scheduler = SchedulerConfig::default();
    let mut shutdown_timeout = None;

    if let Some(map) = section.as_mapping() {
        if let Some(secs) = map.get(serde_yaml::Value::String("shutdown_timeout".into())).and_then(yaml_duration_secs) {
            shutdown_timeout = Some(Duration::from_secs_f64(secs));
        }

        if let Some(ws) = map.get(serde_yaml::Value::String("workers".into())).and_then(serde_yaml::Value::as_sequence) {
            for item in ws {
                let Some(wm) = item.as_mapping() else { continue };
                let queues = parse_yaml_queues(wm.get(serde_yaml::Value::String("queues".into())));
                let threads = wm.get(serde_yaml::Value::String("threads".into())).and_then(serde_yaml::Value::as_u64).unwrap_or(3).max(1) as usize;
                let poll = wm.get(serde_yaml::Value::String("polling_interval".into())).and_then(yaml_duration_secs).unwrap_or(0.1);
                let pool_shutdown =
                    wm.get(serde_yaml::Value::String("shutdown_timeout".into())).and_then(yaml_duration_secs).map(Duration::from_secs_f64).or(shutdown_timeout);
                workers.push(WorkerConfig {
                    queues,
                    threads,
                    poll_interval: Duration::from_secs_f64(poll.max(0.01)),
                    shutdown_timeout: pool_shutdown.unwrap_or(Duration::from_secs(30)),
                });
            }
        }

        if let Some(ds) = map.get(serde_yaml::Value::String("dispatchers".into())).and_then(serde_yaml::Value::as_sequence)
            && let Some(first) = ds.first().and_then(serde_yaml::Value::as_mapping)
        {
            if let Some(bs) = first.get(serde_yaml::Value::String("batch_size".into())).and_then(serde_yaml::Value::as_u64) {
                dispatcher.batch_size = bs.max(1) as usize;
            }
            if let Some(pi) = first.get(serde_yaml::Value::String("polling_interval".into())).and_then(yaml_duration_secs) {
                dispatcher.polling_interval = Duration::from_secs_f64(pi.max(0.05));
            }
            if let Some(cm) = first.get(serde_yaml::Value::String("concurrency_maintenance".into())).and_then(serde_yaml::Value::as_bool) {
                dispatcher.concurrency_maintenance = cm;
            }
            if let Some(cmi) = first.get(serde_yaml::Value::String("concurrency_maintenance_interval".into())).and_then(yaml_duration_secs) {
                dispatcher.concurrency_maintenance_interval = Duration::from_secs_f64(cmi.max(1.0));
            }
            if let Some(bm) = first.get(serde_yaml::Value::String("batch_maintenance".into())).and_then(serde_yaml::Value::as_bool) {
                dispatcher.batch_maintenance = bm;
            }
        }

        if let Some(sm) = map.get(serde_yaml::Value::String("scheduler".into())).and_then(serde_yaml::Value::as_mapping) {
            if let Some(pi) = sm.get(serde_yaml::Value::String("polling_interval".into())).and_then(yaml_duration_secs) {
                scheduler.polling_interval = Duration::from_secs_f64(pi.max(0.1));
            }
            if let Some(dt) = sm.get(serde_yaml::Value::String("dynamic_tasks_enabled".into())).and_then(serde_yaml::Value::as_bool) {
                scheduler.dynamic_tasks_enabled = dt;
            }
        }
    }

    Ok(ParsedQueueYml { workers, dispatcher, scheduler, shutdown_timeout })
}

fn yaml_duration_secs(v: &serde_yaml::Value) -> Option<f64> {
    v.as_f64().or_else(|| v.as_i64().map(|n| n as f64)).or_else(|| v.as_u64().map(|n| n as f64))
}

fn parse_yaml_queues(v: Option<&serde_yaml::Value>) -> Vec<String> {
    match v {
        None => Vec::new(),
        Some(serde_yaml::Value::String(s)) => s.split(',').map(str::trim).filter(|q| !q.is_empty()).map(str::to_string).collect(),
        Some(serde_yaml::Value::Sequence(seq)) => {
            seq.iter().filter_map(serde_yaml::Value::as_str).map(str::trim).filter(|q| !q.is_empty()).map(str::to_string).collect()
        }
        _ => Vec::new(),
    }
}

// ---------------------------------------------------------------------------
// QueueSelector (exact names, `*`, `prefix*` wildcards, minus paused queues)
// ---------------------------------------------------------------------------

/// Resolved queue polling strategy (`SolidQueue::QueueSelector`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ResolvedQueues {
    /// Poll all queues with no queue filter (fast path when no queues are paused).
    AllUnfiltered,
    /// No eligible queues (e.g. every configured queue is paused).
    None,
    /// Poll these exact queues in strict priority order.
    Exact(Vec<String>),
}

/// Resolves raw queue specs (`*`, exact names, `prefix*` wildcards) against
/// active queues and `nails_job_pauses`, preserving configured precedence order.
pub(crate) fn resolve_queues(raw_queues: &[String]) -> Result<ResolvedQueues> {
    let paused = Queue::paused_names()?;
    let include_all = raw_queues.is_empty() || raw_queues.iter().any(|q| q == "*");
    if include_all && paused.is_empty() {
        return Ok(ResolvedQueues::AllUnfiltered);
    }

    if include_all {
        let active: Vec<String> = with_connection(|c| {
            c.query("SELECT DISTINCT queue FROM nails_jobs WHERE finished_at IS NULL AND failed_at IS NULL AND blocked_until IS NULL ORDER BY queue ASC", &[])?
                .iter()
                .map(|r| r.get_index(0))
                .collect()
        })?;
        let eligible: Vec<String> = active.into_iter().filter(|q| !paused.contains(q)).collect();
        return Ok(if eligible.is_empty() { ResolvedQueues::None } else { ResolvedQueues::Exact(eligible) });
    }

    let has_prefixes = raw_queues.iter().any(|q| q.ends_with('*'));
    let mut prefix_candidates: Vec<String> = if has_prefixes {
        let prefixes: Vec<&str> = raw_queues.iter().filter_map(|q| q.strip_suffix('*')).collect();
        let mut likes = Vec::with_capacity(prefixes.len());
        let mut binds = Vec::with_capacity(prefixes.len());
        for p in &prefixes {
            likes.push("queue LIKE ? ESCAPE '!'");
            binds.push(format!("{}%", sanitize_like(p)).to_value());
        }
        with_connection(|c| {
            c.query(
                &format!(
                    "SELECT DISTINCT queue FROM nails_jobs WHERE finished_at IS NULL AND failed_at IS NULL AND blocked_until IS NULL AND ({}) ORDER BY queue ASC",
                    likes.join(" OR ")
                ),
                &binds,
            )?
            .iter()
            .map(|r| r.get_index(0))
            .collect()
        })?
    } else {
        Vec::new()
    };

    let mut ordered = Vec::new();
    for raw in raw_queues {
        if let Some(prefix) = raw.strip_suffix('*') {
            let mut rest = Vec::new();
            for q in prefix_candidates.drain(..) {
                if q.starts_with(prefix) {
                    if !paused.contains(&q) && !ordered.contains(&q) {
                        ordered.push(q);
                    }
                } else {
                    rest.push(q);
                }
            }
            prefix_candidates = rest;
        } else if !paused.contains(raw) && !ordered.contains(raw) {
            ordered.push(raw.clone());
        }
    }

    Ok(if ordered.is_empty() { ResolvedQueues::None } else { ResolvedQueues::Exact(ordered) })
}

fn sanitize_like(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        if matches!(ch, '!' | '%' | '_') {
            out.push('!');
        }
        out.push(ch);
    }
    out
}

// ---------------------------------------------------------------------------
// Process registry (`nails_job_processes`)
// ---------------------------------------------------------------------------

pub(crate) fn register_process(kind: &str, name: &str, supervisor_id: Option<i64>, metadata: serde_json::Value) -> Result<i64> {
    ensure_table()?;
    let now = crate::now();
    let pid = std::process::id() as i64;
    let hostname = std::env::var("HOSTNAME").or_else(|_| std::env::var("HOST")).ok();
    with_connection(|c| {
        c.query_row(
            "INSERT INTO nails_job_processes (kind, name, supervisor_id, pid, hostname, metadata, last_heartbeat_at, created_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)
             RETURNING id",
            &[
                kind.to_value(),
                name.to_value(),
                supervisor_id.to_value(),
                pid.to_value(),
                hostname.to_value(),
                metadata.to_string().to_value(),
                now.to_value(),
                now.to_value(),
            ],
        )
    })
}

pub(crate) fn heartbeat_processes(ids: &[i64]) {
    if ids.is_empty() {
        return;
    }
    let now = crate::now();
    let _ = with_connection(|c| {
        for &id in ids {
            match c.execute("UPDATE nails_job_processes SET last_heartbeat_at = ? WHERE id = ?", &[now.to_value(), id.to_value()]) {
                Ok(0) => crate::log(format!("[NailsQueue] Process registration {id} disappeared before heartbeat (pruned externally)")),
                Ok(_) => {}
                Err(e) => crate::log(format!("[NailsQueue] Failed to heartbeat process {id}: {e}")),
            }
        }
        Ok(())
    });
}

pub(crate) fn deregister_processes(ids: &[i64]) {
    if ids.is_empty() {
        return;
    }
    let _ = with_connection(|c| {
        for &id in ids {
            let _ = c.execute("DELETE FROM nails_job_processes WHERE id = ?", &[id.to_value()]);
        }
        Ok(())
    });
}

// ---------------------------------------------------------------------------
// Supervisor (`spawn_supervisor` & `run_supervisor`)
// ---------------------------------------------------------------------------

/// Handle to a running multi-pool supervisor (worker pools + maintenance +
/// recurring scheduler + process registry).
pub struct SupervisorHandle {
    stopping: Arc<AtomicBool>,
    workers: Vec<WorkerHandle>,
    aux_threads: Vec<Option<JoinHandle<()>>>,
    aux_done_rx: Receiver<usize>,
    process_ids: Vec<i64>,
    shutdown_timeout: Duration,
}

impl SupervisorHandle {
    pub fn stop_flag(&self) -> Arc<AtomicBool> {
        self.stopping.clone()
    }

    pub fn shutdown(mut self) {
        self.stopping.store(true, Ordering::Release);
        let deadline = Instant::now() + self.shutdown_timeout;

        for worker in self.workers {
            let remaining = deadline.saturating_duration_since(Instant::now());
            worker.shutdown_with_timeout(remaining);
        }

        let mut remaining_aux = self.aux_threads.len();
        while remaining_aux > 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            match self.aux_done_rx.recv_timeout(left) {
                Ok(idx) => {
                    remaining_aux -= 1;
                    if let Some(h) = self.aux_threads[idx].take() {
                        let _ = h.join();
                    }
                }
                Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected) => break,
            }
        }

        deregister_processes(&self.process_ids);
    }
}

/// Spawns a coordinated multi-pool supervisor with process registration,
/// isolated process heartbeats, maintenance (concurrency expiry, stalled batches,
/// dead process pruning, finished-job cleanup), and recurring task scheduling.
pub fn spawn_supervisor(config: SupervisorConfig) -> Result<SupervisorHandle> {
    ensure_table()?;
    let stopping = Arc::new(AtomicBool::new(false));
    let mut process_ids = Vec::new();
    let should_run_scheduler = config.run_scheduler && (!config.recurring_tasks.is_empty() || config.scheduler.dynamic_tasks_enabled);

    struct RegisteredPlans {
        workers: Vec<(WorkerConfig, i64)>,
        scheduler_proc_id: Option<i64>,
    }

    // Register all process rows BEFORE spawning any threads so a DB failure mid-startup
    // cleans up prior registrations and never leaves detached running worker threads.
    let register_all = || -> Result<RegisteredPlans> {
        let sup_name = format!("supervisor-{}-{}", std::process::id(), &uuid_v4()[..8]);
        let sup_id = register_process("Supervisor", &sup_name, None, serde_json::json!({ "pools": config.workers.len(), "scheduler": config.run_scheduler }))?;
        process_ids.push(sup_id);

        let mut worker_plans = Vec::new();
        if config.run_workers {
            for (idx, wcfg) in config.workers.into_iter().enumerate() {
                let wname = format!("worker-{idx}-{}-{}", std::process::id(), &uuid_v4()[..8]);
                let qlist = if wcfg.queues.is_empty() { vec!["*".to_string()] } else { wcfg.queues.clone() };
                let proc_id = register_process(
                    "Worker",
                    &wname,
                    Some(sup_id),
                    serde_json::json!({ "queues": qlist, "threads": wcfg.threads, "pool_size": wcfg.threads }),
                )?;
                process_ids.push(proc_id);
                worker_plans.push((wcfg, proc_id));
            }
        }

        let scheduler_proc_id = if should_run_scheduler {
            let sname = format!("scheduler-{}-{}", std::process::id(), &uuid_v4()[..8]);
            let keys: Vec<&str> = config.recurring_tasks.iter().map(|t| t.key.as_str()).collect();
            let id = register_process("Scheduler", &sname, Some(sup_id), serde_json::json!({ "recurring_schedule": keys }))?;
            process_ids.push(id);
            Some(id)
        } else {
            None
        };

        Ok(RegisteredPlans { workers: worker_plans, scheduler_proc_id })
    };

    let RegisteredPlans { workers: worker_plans, scheduler_proc_id: sched_proc_id } = match register_all() {
        Ok(plans) => plans,
        Err(e) => {
            deregister_processes(&process_ids);
            return Err(e);
        }
    };

    let mut workers = Vec::with_capacity(worker_plans.len());
    for (wcfg, proc_id) in worker_plans {
        workers.push(spawn_worker_for_process(wcfg, Some(proc_id), stopping.clone()));
    }

    struct NotifyDone(usize, mpsc::Sender<usize>);
    impl Drop for NotifyDone {
        fn drop(&mut self) {
            let _ = self.1.send(self.0);
        }
    }

    let (aux_tx, aux_done_rx) = mpsc::channel();
    let mut aux_threads = Vec::new();

    // Recurring scheduler thread (if tasks are configured or dynamic tasks are enabled).
    if sched_proc_id.is_some() {
        let idx = aux_threads.len();
        let tx = aux_tx.clone();
        let flag = stopping.clone();
        let tasks = config.recurring_tasks;
        let dyn_enabled = config.scheduler.dynamic_tasks_enabled;
        let poll = config.scheduler.polling_interval;
        let handle = std::thread::Builder::new()
            .name("nails-jobs-scheduler".into())
            .spawn(move || {
                let _done = NotifyDone(idx, tx);
                scheduler_loop(tasks, dyn_enabled, poll, flag);
            })
            .expect("spawn scheduler thread");
        aux_threads.push(Some(handle));
    }

    // Dedicated process heartbeat thread (isolated from slow maintenance sweeps).
    {
        let idx = aux_threads.len();
        let tx = aux_tx.clone();
        let flag = stopping.clone();
        let ids_for_hb = process_ids.clone();
        let hb_interval = config.process_heartbeat_interval;
        let handle = std::thread::Builder::new()
            .name("nails-jobs-heartbeat".into())
            .spawn(move || {
                let _done = NotifyDone(idx, tx);
                heartbeat_loop(ids_for_hb, hb_interval, flag);
            })
            .expect("spawn heartbeat thread");
        aux_threads.push(Some(handle));
    }

    // Maintenance thread (concurrency expiry, stalled batches, dead process pruning, finished cleanup).
    if config.run_maintenance {
        let idx = aux_threads.len();
        let tx = aux_tx;
        let flag = stopping.clone();
        let disp = config.dispatcher;
        let alive_threshold = config.process_alive_threshold;
        let handle = std::thread::Builder::new()
            .name("nails-jobs-maintenance".into())
            .spawn(move || {
                let _done = NotifyDone(idx, tx);
                maintenance_loop(disp, alive_threshold, flag);
            })
            .expect("spawn maintenance thread");
        aux_threads.push(Some(handle));
    }

    Ok(SupervisorHandle { stopping, workers, aux_threads, aux_done_rx, process_ids, shutdown_timeout: config.shutdown_timeout })
}

fn heartbeat_loop(process_ids: Vec<i64>, heartbeat_interval: Duration, stopping: Arc<AtomicBool>) {
    let sleep_slice = Duration::from_millis(100);
    while !stopping.load(Ordering::Acquire) {
        let mut waited = Duration::ZERO;
        while waited < heartbeat_interval && !stopping.load(Ordering::Acquire) {
            let step = sleep_slice.min(heartbeat_interval - waited);
            std::thread::sleep(step);
            waited += step;
        }
        if !stopping.load(Ordering::Acquire) {
            heartbeat_processes(&process_ids);
        }
    }
}

fn maintenance_loop(disp: DispatcherConfig, alive_threshold: Duration, stopping: Arc<AtomicBool>) {
    let mut last_maint: Option<Instant> = None;
    let mut last_prune = Instant::now();
    let sleep_slice = Duration::from_millis(100);

    while !stopping.load(Ordering::Acquire) {
        if last_prune.elapsed() >= alive_threshold {
            let _ = prune_dead_processes(alive_threshold);
            last_prune = Instant::now();
        }
        if last_maint.is_none_or(|t| t.elapsed() >= disp.concurrency_maintenance_interval) {
            if disp.concurrency_maintenance
                && let Err(e) = maintain_concurrency(disp.batch_size)
            {
                crate::log(format!("[NailsQueue] Concurrency maintenance error: {e}"));
            }
            if disp.batch_maintenance
                && let Err(e) = Batch::sweep_stalled(disp.batch_stalled_for, disp.batch_size)
            {
                crate::log(format!("[NailsQueue] Batch sweeper error: {e}"));
            }
            if let Err(e) = clear_finished() {
                crate::log(format!("[NailsQueue] Could not clear finished jobs: {e}"));
            }
            last_maint = Some(Instant::now());
        }

        let mut waited = Duration::ZERO;
        while waited < disp.polling_interval && !stopping.load(Ordering::Acquire) {
            let step = sleep_slice.min(disp.polling_interval - waited);
            std::thread::sleep(step);
            waited += step;
        }
    }
}

/// Runs the supervisor in the foreground until `SIGINT`/`SIGTERM`, draining cleanly
/// with second-signal force exit (`nails jobs`).
pub fn run_supervisor(config: SupervisorConfig) -> Result<()> {
    let handle = spawn_supervisor(config)?;
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("tokio signal runtime");
    runtime.block_on(wait_for_shutdown_signal());
    drop(runtime);
    println!("\n- Gracefully stopping job supervisor, waiting for active jobs to finish");
    spawn_second_signal_exit();
    handle.shutdown();
    println!("- Goodbye!");
    Ok(())
}
