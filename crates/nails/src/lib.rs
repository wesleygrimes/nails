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
pub mod cable;
pub mod cache;
#[doc(hidden)]
pub mod console;
pub mod controller;
pub mod cookies;
pub mod credentials;
pub mod db;
pub mod error;
pub mod jobs;
pub mod mailbox;
pub mod mailer;
pub mod migration;
pub mod params;
pub mod rate_limit;
pub mod record;
pub mod routing;
pub mod secure_password;
pub mod session;
pub mod storage;
#[cfg(feature = "system-tests")]
pub mod system_testing;
pub mod testing;
pub mod token;
pub mod view;

pub use app::Application;
pub use assoc::{Association, AssociationKind, Loaded, Polymorphic};
pub use cable::{
    ActionData, Broadcastable, Cable, CableError, Channel, ChannelCtx, CommandNext, Connection, ConnectionCtx, PeriodicTimer, TurboBroadcast, TurboStreams,
    TurboStreamsChannel,
};
pub use cache::{Cache, CacheError, CacheKey, CacheOptions, FileStore, MemoryStore, NullStore, Store, StoreOptions, WriteOptions};
pub use controller::{CacheControl, CacheVisibility, Controller, Ctx, Disposition, HasCurrent, Request, Response};
pub use credentials::credentials;
pub use error::{Error, Result};
pub use jobs::{Backoff, ConcurrencyLimit, EnqueueCtx, EnqueuedJob, Job, JobCtx, JobError, Jobs, OnConflict, OnError, RecordRef, RetryPolicy};
pub use mailbox::{
    ActionMailbox, All as AllInbound, InboundEmail, InboundEmailStatus, IncinerationJob, Ingress, Mailbox, MailboxCtx, MailboxError, MailboxNext,
    RawEmailStore, Relayer, RelayerResult, RouteMatcher, Router as MailboxRouter, RoutingJob,
};
pub use mailer::{
    DeliveryMethod, DeliveryOptions, InboundMailBuilder, Mail, MailAddress, MailError, MailInterceptor, MailObserver, Mailer, MailerConfig, MailerCtx,
    MailerDefaults, MailerDeliveryJob, MailerPreviews, MessageDelivery, ParsedMail, PreviewInterceptor, email_address_with_name,
};
pub use migration::Migration;
pub use minijinja::context;
#[doc(hidden)]
pub use nails_macros::Model;
pub use nails_macros::{channel, model};
pub use params::{Params, UploadedFile};
pub use record::{
    Callbacks, CollectionCacheKey, Comparison, Errors, Grouped, Model, Numericality, OptionalRecord, Relation, ToParam, Validations, transaction,
};
pub use routing::{Resources, Routes};
pub use serde_json::json;
pub use storage::{Storage, StorageError};
pub use token::GeneratesTokenFor;
pub use view::{dom_id, dom_id_with};

/// Dynamic JSON value (re-export of `serde_json::Value`).
pub type Json = serde_json::Value;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Timestamps are stored as UTC `datetime(6)` columns.
pub type DateTime = jiff::civil::DateTime;
pub type Date = jiff::civil::Date;
/// `decimal` columns: exact, like Rails' `BigDecimal`. JSON gets a string, `"9.99"`.
pub use rust_decimal::Decimal;

/// `Time.current`, truncated to microseconds like Rails stores it. Tests
/// can move it with [`testing::travel_to`].
pub fn now() -> DateTime {
    use jiff::{RoundMode, Unit, civil::DateTimeRound, tz::Offset};
    let now = testing::travelled_now().unwrap_or_else(|| Offset::UTC.to_datetime(jiff::Timestamp::now()));
    now.round(DateTimeRound::new().smallest(Unit::Microsecond).mode(RoundMode::Trunc)).unwrap_or(now)
}

static LOG_FILE: std::sync::OnceLock<std::sync::Mutex<std::fs::File>> = std::sync::OnceLock::new();

/// Sends the log to a file instead of stdout, like `log/test.log`.
pub fn log_to_file(path: impl AsRef<std::path::Path>) {
    if LOG_FILE.get().is_some() {
        return;
    }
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

/// Everything a controller, model, or channel file needs: `use nails::prelude::*;`
pub mod prelude {
    pub use crate::{
        ActionData, ActionMailbox, Association, Backoff, Broadcastable, Cable, CableError, Cache, CacheControl, CacheError, CacheKey, CacheOptions,
        CacheVisibility, Callbacks, Channel, ChannelCtx, CollectionCacheKey, CommandNext, Comparison, ConcurrencyLimit, Connection, ConnectionCtx, Controller,
        Ctx, Date, DateTime, Decimal, DeliveryOptions, Disposition, EnqueueCtx, EnqueuedJob, Error, Errors, FileStore, GeneratesTokenFor, HasCurrent,
        InboundEmail, InboundEmailStatus, InboundMailBuilder, Ingress, Job, JobCtx, JobError, Json, Loaded, Mail, MailAddress, MailError, Mailbox, MailboxCtx,
        MailboxError, MailboxNext, Mailer, MailerConfig, MailerCtx, MailerDefaults, MemoryStore, MessageDelivery, Model, NullStore, Numericality, OnConflict,
        OnError, OptionalRecord, Params, ParsedMail, PeriodicTimer, RecordRef, Relation, Response, Result, RetryPolicy, RouteMatcher, Routes, Storage,
        StorageError, Store, StoreOptions, ToParam, TurboBroadcast, TurboStreams, UploadedFile, Validations, WriteOptions, context, dom_id, dom_id_with,
        email_address_with_name, json, transaction,
    };
}

#[doc(hidden)]
pub mod __private {
    pub use serde;
    pub use serde_json;
}
