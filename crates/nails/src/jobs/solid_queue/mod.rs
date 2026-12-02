//! Solid Queue RDBMS backend for Nails Active Job (SQLite and Postgres).
//!
//! Separated cleanly from the adapter-agnostic Active Job core in [`crate::jobs`]:
//! - `schema` — catalog-checked `nails_jobs` + coordination table DDL and shared SQL predicates
//! - [`adapter`] — [`DatabaseAdapter`] enqueueing and bulk dispatch
//! - [`worker`] — polling worker pool, claim fencing, heartbeats, `work_off`, and `status`
//! - [`concurrency`] — database-backed semaphores with ID fencing (`limits_concurrency`)
//! - [`batch`] — tracked job batches with completion callbacks and sweeper
//! - [`schedule`] / [`recurring`] — cron + natural English schedules (`chrono-tz`) and deduped execution
//! - [`ops`] — queue pause/resume/clear/stats, failed-job retry/discard, job cancellation, retention, process pruning
//! - [`supervisor`] — `config/queue.yml` multi-pool supervisor, wildcard/pause queue selection, and heartbeats

pub mod adapter;
pub mod batch;
pub mod concurrency;
pub mod ops;
pub mod recurring;
pub mod schedule;
pub(crate) mod schema;
pub mod supervisor;
pub mod worker;

pub use adapter::DatabaseAdapter;
pub use batch::{Batch, BatchBuilder, BatchProgress, BatchStatus, BatchSweepResult};
pub use concurrency::{ConcurrencyLimit, DEFAULT_CONCURRENCY_DURATION, OnConflict, maintain_concurrency};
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
