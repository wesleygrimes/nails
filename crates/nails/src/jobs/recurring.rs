//! Recurring scheduled tasks (`config/recurring.yml`, static + dynamic tasks,
//! `UNIQUE(task_key, run_at)` deduplication, and `RecurringCommandJob`).

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::DateTime;
use crate::db::{Row, ToValue};
use crate::error::{Error, Result};
use crate::jobs::Job;
use crate::jobs::adapter::ensure_table;
use crate::jobs::envelope::{EnqueueStatus, JobCtx};
use crate::jobs::registry::{current_registry, without_after_commit_deferral};
use crate::jobs::schedule::{Schedule, duration_until};
use crate::record::{transaction, with_connection, write_transaction};

/// Built-in job that runs named Rust commands registered with
/// [`crate::jobs::Jobs::register_command`], replacing Solid Queue's `eval`-based
/// `SolidQueue::RecurringJob`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecurringCommandJob {
    pub command: String,
}

impl Job for RecurringCommandJob {
    fn name() -> &'static str {
        "Nails::RecurringCommandJob"
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        current_registry().run_command(&self.command, ctx)
    }
}

/// Configuration for one recurring task (from `config/recurring.yml` or Rust code).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecurringTaskConfig {
    pub key: String,
    pub schedule: String,
    pub class_name: Option<String>,
    pub command: Option<String>,
    pub arguments: serde_json::Value,
    pub queue_name: Option<String>,
    pub priority: Option<i32>,
    pub description: Option<String>,
    pub is_static: bool,
}

impl RecurringTaskConfig {
    pub fn for_job<J: Job>(key: impl Into<String>, schedule: impl Into<String>, job: &J) -> Result<Self> {
        let arguments = serde_json::to_value(job).map_err(|e| Error::Other(format!("could not serialize recurring job {}: {e}", J::name())))?;
        Ok(Self {
            key: key.into(),
            schedule: schedule.into(),
            class_name: Some(J::name().to_string()),
            command: None,
            arguments,
            queue_name: None,
            priority: None,
            description: None,
            is_static: true,
        })
    }

    pub fn for_command(key: impl Into<String>, schedule: impl Into<String>, command: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            schedule: schedule.into(),
            class_name: None,
            command: Some(command.into()),
            arguments: serde_json::json!({}),
            queue_name: None,
            priority: None,
            description: None,
            is_static: true,
        }
    }

    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue_name = Some(queue.into());
        self
    }

    pub fn priority(mut self, priority: i32) -> Self {
        self.priority = Some(priority);
        self
    }

    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    /// Validates schedule syntax, class/command presence, and (against `jobs`)
    /// that the referenced job class or command is registered and `arguments`
    /// deserialize cleanly.
    pub fn validate(&self, default_tz: Option<&str>) -> Result<Schedule> {
        let parsed = Schedule::parse(&self.schedule, default_tz)?;
        if self.class_name.is_none() && self.command.is_none() {
            return Err(Error::Other(format!("recurring task '{}': either class or command must be set", self.key)));
        }
        let registry = current_registry();
        if let Some(class_name) = &self.class_name {
            registry.validate_job_json(class_name, &self.arguments)?;
        }
        if let Some(command) = &self.command
            && !registry.has_command(command)
        {
            return Err(Error::Other(format!("recurring task '{}': unregistered command '{command}' (register it with jobs.register_command)", self.key)));
        }
        Ok(parsed)
    }
}

/// Persisted recurring task row from `nails_job_recurring_tasks`.
#[derive(Debug, Clone)]
pub struct RecurringTask {
    pub id: i64,
    pub key: String,
    pub schedule: String,
    pub class_name: Option<String>,
    pub command: Option<String>,
    pub arguments: serde_json::Value,
    pub queue_name: Option<String>,
    pub priority: Option<i32>,
    pub is_static: bool,
    pub description: Option<String>,
}

impl RecurringTask {
    pub fn next_after(&self, after_utc: DateTime, default_tz: Option<&str>) -> Result<DateTime> {
        Ok(Schedule::parse(&self.schedule, default_tz)?.next_after(after_utc))
    }

    pub fn last_enqueued_at(&self) -> Result<Option<DateTime>> {
        ensure_table()?;
        with_connection(|c| c.query_row("SELECT MAX(run_at) FROM nails_job_recurring_executions WHERE task_key = ?", &[self.key.to_value()]))
    }
}

/// Loads `config/recurring.yml` for `env` (resolving YAML merge anchors `<<:`).
pub fn load_recurring_config(path: &Path, env: &str) -> Result<Vec<RecurringTaskConfig>> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let raw = std::fs::read_to_string(path)?;
    let mut doc: serde_yaml::Value = serde_yaml::from_str(&raw).map_err(|e| Error::Other(format!("invalid {}: {e}", path.display())))?;
    doc.apply_merge().map_err(|e| Error::Other(format!("invalid YAML merge in {}: {e}", path.display())))?;

    let section = match doc.as_mapping() {
        Some(map) => {
            let env_key = serde_yaml::Value::String(env.to_string());
            if let Some(env_val) = map.get(&env_key) { env_val } else { &doc }
        }
        None => return Ok(Vec::new()),
    };

    let Some(entries) = section.as_mapping() else {
        return Ok(Vec::new());
    };

    let mut tasks = Vec::new();
    for (k, v) in entries {
        let Some(key) = k.as_str() else { continue };
        let Some(cfg) = v.as_mapping() else { continue };
        let get_str = |name: &str| cfg.get(serde_yaml::Value::String(name.into())).and_then(serde_yaml::Value::as_str).map(str::to_string);
        let Some(schedule) = get_str("schedule") else {
            return Err(Error::Other(format!("recurring task '{key}' in {} is missing required 'schedule' key", path.display())));
        };
        let class_name = get_str("class");
        let command = get_str("command");
        let queue_name = get_str("queue").filter(|s| !s.is_empty());
        let priority = cfg.get(serde_yaml::Value::String("priority".into())).and_then(serde_yaml::Value::as_i64).map(|n| n as i32);
        let description = get_str("description");
        let arguments = match cfg.get(serde_yaml::Value::String("args".into())) {
            Some(val) => serde_json::to_value(val).unwrap_or_else(|_| serde_json::json!({})),
            None => serde_json::json!({}),
        };

        tasks.push(RecurringTaskConfig { key: key.to_string(), schedule, class_name, command, arguments, queue_name, priority, description, is_static: true });
    }
    Ok(tasks)
}

/// Synchronizes static recurring tasks into `nails_job_recurring_tasks`:
/// removes static keys no longer present and upserts all current static keys.
pub fn sync_static_tasks(tasks: &[RecurringTaskConfig]) -> Result<Vec<RecurringTask>> {
    ensure_table()?;
    let now = crate::now();
    transaction(|| {
        with_connection(|c| {
            if tasks.is_empty() {
                c.execute("DELETE FROM nails_job_recurring_tasks WHERE is_static = ?", &[true.to_value()])?;
            } else {
                let marks = vec!["?"; tasks.len()].join(", ");
                let mut binds = vec![true.to_value()];
                for t in tasks {
                    binds.push(t.key.to_value());
                }
                c.execute(&format!("DELETE FROM nails_job_recurring_tasks WHERE is_static = ? AND key NOT IN ({marks})"), &binds)?;
            }

            for t in tasks {
                let args = t.arguments.to_string();
                c.execute(
                    "INSERT INTO nails_job_recurring_tasks
                     (key, schedule, command, class_name, arguments, queue_name, priority, is_static, description, created_at, updated_at)
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                     ON CONFLICT (key) DO UPDATE SET
                         schedule = excluded.schedule,
                         command = excluded.command,
                         class_name = excluded.class_name,
                         arguments = excluded.arguments,
                         queue_name = excluded.queue_name,
                         priority = excluded.priority,
                         is_static = excluded.is_static,
                         description = excluded.description,
                         updated_at = excluded.updated_at",
                    &[
                        t.key.to_value(),
                        t.schedule.to_value(),
                        t.command.to_value(),
                        t.class_name.to_value(),
                        args.to_value(),
                        t.queue_name.to_value(),
                        t.priority.to_value(),
                        true.to_value(),
                        t.description.to_value(),
                        now.to_value(),
                        now.to_value(),
                    ],
                )?;
            }
            Ok(())
        })
    })?;
    list_recurring_tasks(Some(true))
}

/// Creates or updates a dynamic (`is_static = false`) recurring task at runtime.
pub fn create_dynamic_task(mut task: RecurringTaskConfig) -> Result<RecurringTask> {
    ensure_table()?;
    task.is_static = false;
    let default_tz = current_registry().configured_time_zone().map(str::to_string);
    task.validate(default_tz.as_deref())?;
    let now = crate::now();
    let args = task.arguments.to_string();
    with_connection(|c| {
        c.execute(
            "INSERT INTO nails_job_recurring_tasks
             (key, schedule, command, class_name, arguments, queue_name, priority, is_static, description, created_at, updated_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT (key) DO UPDATE SET
                 schedule = excluded.schedule,
                 command = excluded.command,
                 class_name = excluded.class_name,
                 arguments = excluded.arguments,
                 queue_name = excluded.queue_name,
                 priority = excluded.priority,
                 is_static = excluded.is_static,
                 description = excluded.description,
                 updated_at = excluded.updated_at",
            &[
                task.key.to_value(),
                task.schedule.to_value(),
                task.command.to_value(),
                task.class_name.to_value(),
                args.to_value(),
                task.queue_name.to_value(),
                task.priority.to_value(),
                false.to_value(),
                task.description.to_value(),
                now.to_value(),
                now.to_value(),
            ],
        )
    })?;
    find_recurring_task(&task.key)?.ok_or_else(|| Error::RecordNotFound(format!("recurring task '{}' not found", task.key)))
}

/// Deletes a dynamic recurring task by key (`SolidQueue::RecurringTask.delete_dynamic_task`).
pub fn delete_dynamic_task(key: &str) -> Result<bool> {
    ensure_table()?;
    let deleted = with_connection(|c| c.execute("DELETE FROM nails_job_recurring_tasks WHERE key = ? AND is_static = ?", &[key.to_value(), false.to_value()]))?;
    Ok(deleted > 0)
}

pub fn find_recurring_task(key: &str) -> Result<Option<RecurringTask>> {
    ensure_table()?;
    with_connection(|c| {
        let rows = c.query(
            "SELECT id, key, schedule, command, class_name, arguments, queue_name, priority, is_static, description
             FROM nails_job_recurring_tasks
             WHERE key = ?",
            &[key.to_value()],
        )?;
        rows.first().map(row_to_recurring_task).transpose()
    })
}

pub fn list_recurring_tasks(is_static: Option<bool>) -> Result<Vec<RecurringTask>> {
    ensure_table()?;
    with_connection(|c| {
        let rows = match is_static {
            Some(s) => c.query(
                "SELECT id, key, schedule, command, class_name, arguments, queue_name, priority, is_static, description
                 FROM nails_job_recurring_tasks
                 WHERE is_static = ?
                 ORDER BY key ASC",
                &[s.to_value()],
            )?,
            None => c.query(
                "SELECT id, key, schedule, command, class_name, arguments, queue_name, priority, is_static, description
                 FROM nails_job_recurring_tasks
                 ORDER BY key ASC",
                &[],
            )?,
        };
        rows.iter().map(row_to_recurring_task).collect()
    })
}

fn row_to_recurring_task(r: &Row) -> Result<RecurringTask> {
    let raw_args: String = r.get("arguments")?;
    let arguments = serde_json::from_str(&raw_args).unwrap_or_else(|_| serde_json::json!({}));
    Ok(RecurringTask {
        id: r.get("id")?,
        key: r.get("key")?,
        schedule: r.get("schedule")?,
        command: r.get("command")?,
        class_name: r.get("class_name")?,
        arguments,
        queue_name: r.get("queue_name")?,
        priority: r.get("priority")?,
        is_static: r.get("is_static")?,
        description: r.get("description")?,
    })
}

/// Enqueues `task` for exact slot `run_at` atomically with a `UNIQUE(task_key, run_at)`
/// deduplication record (`SolidQueue::RecurringExecution.record`).
///
/// Returns `Ok(true)` if enqueued, `Ok(false)` if another scheduler already
/// recorded `(task.key, run_at)` or if enqueue was halted/discarded.
pub fn enqueue_recurring_task(task: &RecurringTask, run_at: DateTime) -> Result<bool> {
    ensure_table()?;
    let now = crate::now();

    let result = write_transaction(|| {
        let enqueued = without_after_commit_deferral(|| {
            if let Some(class_name) = &task.class_name {
                current_registry().enqueue_from_json(class_name, task.arguments.clone(), task.queue_name.clone(), task.priority)
            } else if let Some(cmd) = &task.command {
                let mut builder = RecurringCommandJob { command: cmd.clone() }.set();
                if let Some(q) = &task.queue_name {
                    builder = builder.queue(q.clone());
                }
                if let Some(p) = task.priority {
                    builder = builder.priority(p);
                }
                builder.perform_later()
            } else {
                Err(Error::Other(format!("recurring task '{}' has neither class nor command", task.key)))
            }
        })?;

        let EnqueueStatus::Enqueued { provider_job_id } = enqueued.status else {
            return Ok(false);
        };
        let Some(job_id) = provider_job_id.and_then(|s| s.parse::<i64>().ok()) else {
            return Ok(true);
        };

        let inserted = with_connection(|c| {
            c.execute(
                "INSERT INTO nails_job_recurring_executions (job_id, task_key, run_at, created_at)
                 VALUES (?, ?, ?, ?)
                 ON CONFLICT (task_key, run_at) DO NOTHING",
                &[job_id.to_value(), task.key.to_value(), run_at.to_value(), now.to_value()],
            )
        })?;
        if inserted == 0 {
            return Err(Error::Other("recurring_already_recorded".into()));
        }
        Ok(true)
    });

    match result {
        Ok(did_enqueue) => Ok(did_enqueue),
        Err(Error::Other(ref msg)) if msg == "recurring_already_recorded" => Ok(false),
        Err(e) => Err(e),
    }
}

/// Evaluates all persisted recurring tasks against `now`, enqueueing any task
/// whose scheduled slot lands on `now` (never backfilling missed historical
/// runs, matching Solid Queue). Deduplicates via `UNIQUE(task_key, run_at)`.
/// Ideal for deterministic tests using `nails::testing::travel_to`.
pub fn tick_recurring_tasks(now: DateTime) -> Result<usize> {
    let tasks = list_recurring_tasks(None)?;
    let default_tz = current_registry().configured_time_zone().map(str::to_string);
    let mut enqueued = 0usize;
    let probe = now - chrono::TimeDelta::seconds(1);
    for task in &tasks {
        let schedule = match Schedule::parse(&task.schedule, default_tz.as_deref()) {
            Ok(s) => s,
            Err(e) => {
                crate::log(format!("[NailsQueue] Skipping invalid recurring schedule for '{}': {e}", task.key));
                continue;
            }
        };
        let slot = schedule.next_after(probe);
        if slot <= now && enqueue_recurring_task(task, slot)? {
            enqueued += 1;
        }
    }
    Ok(enqueued)
}

/// Background scheduler loop run by [`crate::jobs::supervisor::spawn_supervisor`].
pub(crate) fn scheduler_loop(static_tasks: Vec<RecurringTaskConfig>, dynamic_tasks_enabled: bool, polling_interval: Duration, stopping: Arc<AtomicBool>) {
    let default_tz = current_registry().configured_time_zone().map(str::to_string);
    let valid_static: Vec<RecurringTaskConfig> = static_tasks
        .into_iter()
        .filter(|t| match t.validate(default_tz.as_deref()) {
            Ok(_) => true,
            Err(e) => {
                crate::log(format!("[NailsQueue] Ignoring invalid static recurring task '{}': {e}", t.key));
                false
            }
        })
        .collect();

    if let Err(e) = sync_static_tasks(&valid_static) {
        crate::log(format!("[NailsQueue] Could not persist static recurring tasks: {e}"));
    }

    let mut next_runs: BTreeMap<i64, (RecurringTask, Schedule, DateTime)> = BTreeMap::new();
    let reload_tasks = |map: &mut BTreeMap<i64, (RecurringTask, Schedule, DateTime)>| {
        let loaded = if dynamic_tasks_enabled { list_recurring_tasks(None) } else { list_recurring_tasks(Some(true)) };
        let tasks = match loaded {
            Ok(t) => t,
            Err(e) => {
                crate::log(format!("[NailsQueue] Could not load recurring tasks: {e}"));
                return;
            }
        };
        let mut active_ids = Vec::with_capacity(tasks.len());
        let now = crate::now();
        for task in tasks {
            active_ids.push(task.id);
            match map.get_mut(&task.id) {
                Some((existing, sched, next)) => {
                    if existing.schedule != task.schedule
                        && let Ok(new_sched) = Schedule::parse(&task.schedule, default_tz.as_deref())
                    {
                        *next = new_sched.next_after(now);
                        *sched = new_sched;
                    }
                    // Always refresh payload fields (arguments, queue, priority, class/command).
                    *existing = task;
                }
                None => {
                    if let Ok(sched) = Schedule::parse(&task.schedule, default_tz.as_deref()) {
                        let next = sched.next_after(now);
                        map.insert(task.id, (task, sched, next));
                    }
                }
            }
        }
        map.retain(|id, _| active_ids.contains(id));
    };

    reload_tasks(&mut next_runs);
    let mut last_reload = Instant::now();
    let sleep_slice = Duration::from_millis(100);

    while !stopping.load(Ordering::Acquire) {
        if dynamic_tasks_enabled && last_reload.elapsed() >= polling_interval {
            reload_tasks(&mut next_runs);
            last_reload = Instant::now();
        }

        let now = crate::now();
        let mut earliest: Option<DateTime> = None;
        for (task, sched, run_at) in next_runs.values_mut() {
            if *run_at <= now {
                let target = *run_at;
                *run_at = sched.next_after(target);
                if let Err(e) = enqueue_recurring_task(task, target) {
                    crate::log(format!("[NailsQueue] Failed to enqueue recurring task '{}': {e}", task.key));
                }
            }
            earliest = Some(match earliest {
                Some(e) => e.min(*run_at),
                None => *run_at,
            });
        }

        let wait_cap = if dynamic_tasks_enabled { polling_interval } else { Duration::from_secs(60) };
        let wait = earliest.map(|t| duration_until(crate::now(), t).min(wait_cap)).unwrap_or(wait_cap);
        let mut waited = Duration::ZERO;
        while waited < wait && !stopping.load(Ordering::Acquire) {
            let step = sleep_slice.min(wait - waited);
            std::thread::sleep(step);
            waited += step;
        }
    }
}
