//! Nails: the Rails conventions, in Rust.
//!
//! | Rails                        | Nails                                   |
//! |------------------------------|-----------------------------------------|
//! | `ApplicationRecord`          | `#[nails::model]` + [`Model`]           |
//! | `ActionController::Base`     | [`Controller`] + [`Ctx`]                |
//! | `config/routes.rb`           | `config/routes.rs` drawing [`Routes`]   |
//! | ERB views                    | `app/views/**/*.html.jinja`             |
//! | `ActiveRecord::Migration`    | `db/migrate/*.rs` using [`migration`]   |
//! | `bin/rails`                  | the `nails` CLI + [`Application::run`]  |

pub mod app;
pub mod assoc;
#[doc(hidden)]
pub mod console;
pub mod controller;
pub mod cookies;
pub mod credentials;
pub mod db;
pub mod error;
pub mod jobs;
pub mod mailer;
pub mod migration;
pub mod params;
pub mod rate_limit;
pub mod record;
pub mod routing;
pub mod secure_password;
pub mod session;
#[cfg(feature = "system-tests")]
pub mod system_testing;
pub mod testing;
pub mod token;
pub mod view;

pub use app::Application;
pub use assoc::{Association, AssociationKind, Loaded, Polymorphic};
pub use controller::{Controller, Ctx, Disposition, Request, Response};
pub use credentials::credentials;
pub use error::{Error, Result};
pub use jobs::{
    Advanceable, Attempts, Backoff, Batch, BatchBuilder, BatchProgress, BatchStatus, BatchSweepResult, Callback, ConcurrencyLimit, ContinuationConfig,
    ContinuationState, DatabaseAdapter, DispatcherConfig, EnqueueAfterCommit, EnqueueCtx, EnqueueResult, EnqueueStatus, EnqueuedJob, InlineAdapter, Job,
    JobBuilder, JobCtx, JobEnvelope, JobError, JobQuery, JobSnapshot, JobState, Jobs, NextPerform, OnConflict, OnError, PendingJob, Perform, ProcessInfo,
    Queue, QueueAdapter, QueueStats, RecordRef, RecurringCommandJob, RecurringTask, RecurringTaskConfig, RetryOutcome, RetryPolicy, Schedule, SchedulerConfig,
    Step, SupervisorConfig, SupervisorHandle, TimeZone, WorkerConfig, WorkerHandle,
};
pub use mailer::{Mail, MailerPreviews};
pub use migration::Migration;
pub use minijinja::context;
#[doc(hidden)]
pub use nails_macros::Model;
pub use nails_macros::model;
pub use params::Params;
pub use record::{Callbacks, Comparison, Errors, Grouped, Model, Numericality, Relation, ToParam, Validations, transaction};
pub use routing::{Resources, Routes};
pub use token::GeneratesTokenFor;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Timestamps are stored as UTC `datetime(6)` columns.
pub type DateTime = chrono::NaiveDateTime;
pub type Date = chrono::NaiveDate;
/// `decimal` columns: exact, like Rails' BigDecimal. JSON gets a string, `"9.99"`.
pub use rust_decimal::Decimal;

/// `Time.current`, truncated to microseconds like Rails stores it. Tests
/// can move it with [`testing::travel_to`].
pub fn now() -> DateTime {
    use chrono::{DurationRound, TimeDelta};
    let now = testing::travelled_now().unwrap_or_else(|| chrono::Utc::now().naive_utc());
    now.duration_trunc(TimeDelta::microseconds(1)).unwrap_or(now)
}

static LOG_FILE: std::sync::OnceLock<std::sync::Mutex<std::fs::File>> = std::sync::OnceLock::new();

/// Sends the log to a file instead of stdout, like `log/test.log`.
pub fn log_to_file(path: impl AsRef<std::path::Path>) {
    let path = path.as_ref();
    if let Some(dir) = path.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    if let Ok(file) = std::fs::OpenOptions::new().create(true).append(true).open(path) {
        let _ = LOG_FILE.set(std::sync::Mutex::new(file));
    }
}

/// Writes one line to the log: stdout, or the file set by [`log_to_file`].
pub fn log(line: impl AsRef<str>) {
    use std::io::Write;
    match LOG_FILE.get() {
        Some(file) => {
            let _ = writeln!(file.lock().unwrap(), "{}", line.as_ref());
        }
        None => {
            let _ = writeln!(std::io::stdout().lock(), "{}", line.as_ref());
        }
    }
}

/// `Rails::HealthController#show`, mounted at `/up` by the app template.
pub mod health {
    use crate::{Ctx, Response, Result};

    pub fn show(_c: &mut Ctx) -> Result<Response> {
        Ok(Response::html(200, "<!DOCTYPE html><html><body style=\"background-color: green\"></body></html>"))
    }
}

/// Everything a controller or model file needs: `use nails::prelude::*;`
pub mod prelude {
    pub use crate::{
        Association, Backoff, Callbacks, Comparison, Controller, Ctx, Date, DateTime, Decimal, Disposition, EnqueueCtx, EnqueuedJob, Error, Errors,
        GeneratesTokenFor, Job, JobCtx, JobError, Loaded, Mail, Model, Numericality, OnError, Params, RecordRef, Relation, Response, Result, RetryPolicy,
        Routes, ToParam, Validations, context, transaction,
    };
}

#[doc(hidden)]
pub mod __private {
    pub use serde;
    pub use serde_json;
}
