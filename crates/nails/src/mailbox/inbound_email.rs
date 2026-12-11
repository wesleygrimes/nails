//! `ActionMailbox::InboundEmail`, `MessageId`, `Routable`, `Incineratable`, and `Incineration`.

use std::fmt;
use std::sync::Arc;

use jiff::SignedDuration;
use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};

use crate::DateTime;
use crate::db::{Dialect, Row, ToValue, Value};
use crate::error::{Error, Result};
use crate::jobs::{EnqueuedJob, Job, JobCtx, OnError};
use crate::mailbox::{DEFAULT_INCINERATION_QUEUE, DEFAULT_ROUTING_QUEUE, config, route_inbound_email};
use crate::mailer::ParsedMail;
use crate::record::with_connection;

/// `enum :status, %i[ pending processing delivered failed bounced ]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(i64)]
pub enum InboundEmailStatus {
    Pending = 0,
    Processing = 1,
    Delivered = 2,
    Failed = 3,
    Bounced = 4,
}

impl InboundEmailStatus {
    pub fn as_i64(self) -> i64 {
        self as i64
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Processing => "processing",
            Self::Delivered => "delivered",
            Self::Failed => "failed",
            Self::Bounced => "bounced",
        }
    }

    pub fn from_i64(v: i64) -> Result<Self> {
        match v {
            0 => Ok(Self::Pending),
            1 => Ok(Self::Processing),
            2 => Ok(Self::Delivered),
            3 => Ok(Self::Failed),
            4 => Ok(Self::Bounced),
            other => Err(Error::Other(format!("unknown action_mailbox_inbound_emails.status value: {other}"))),
        }
    }

    pub fn is_processed(self) -> bool {
        matches!(self, Self::Delivered | Self::Failed | Self::Bounced)
    }
}

impl fmt::Display for InboundEmailStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Pluggable storage seam for raw RFC 822 email payloads (allows swapping in
/// Active Storage once available, while defaulting to the DB `raw_email` column).
pub trait RawEmailStore: Send + Sync {
    fn store(&self, key: &str, bytes: &[u8]) -> Result<()>;
    fn download(&self, key: &str) -> Result<Vec<u8>>;
    fn delete(&self, key: &str) -> Result<()>;
}

/// Default raw email store: stores bytes directly in `action_mailbox_inbound_emails.raw_email`.
#[derive(Clone, Copy, Debug, Default)]
pub struct DatabaseRawEmailStore;

impl RawEmailStore for DatabaseRawEmailStore {
    fn store(&self, _key: &str, _bytes: &[u8]) -> Result<()> {
        Ok(())
    }

    fn download(&self, key: &str) -> Result<Vec<u8>> {
        let id: i64 = key.parse().map_err(|_| Error::Other(format!("invalid database raw_email key {key:?}")))?;
        with_connection(|c| {
            let rows = c.query("SELECT raw_email FROM action_mailbox_inbound_emails WHERE id = ?", &[id.to_value()])?;
            let Some(row) = rows.first() else {
                return Err(Error::RecordNotFound(format!("Couldn't find ActionMailbox::InboundEmail with 'id'={id}")));
            };
            match row.get::<Value>("raw_email")? {
                Value::Blob(bytes) => Ok(bytes),
                Value::Text(s) => Ok(s.into_bytes()),
                _ => Ok(Vec::new()),
            }
        })
    }

    fn delete(&self, _key: &str) -> Result<()> {
        Ok(())
    }
}

/// `ActionMailbox::InboundEmail` persisted in `action_mailbox_inbound_emails`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InboundEmail {
    pub id: i64,
    pub status: InboundEmailStatus,
    pub message_id: String,
    pub message_checksum: String,
    pub created_at: DateTime,
    pub updated_at: DateTime,
    #[serde(skip)]
    cached_source: Option<Vec<u8>>,
}

thread_local! {
    // Per connection (connections are per thread): has `action_mailbox_inbound_emails` been ensured?
    static TABLE_READY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

impl InboundEmail {
    /// Creates the `action_mailbox_inbound_emails` table and uniqueness index if missing.
    /// Memoized per thread connection and skips DDL completely when the table already exists
    /// (for example after `nails db:migrate`), avoiding Postgres prepared-statement invalidation.
    pub fn ensure_table() -> Result<()> {
        if TABLE_READY.get() {
            return Ok(());
        }
        with_connection(|c| {
            if c.table_exists("action_mailbox_inbound_emails")? {
                return Ok(());
            }
            let (pk, blob, ts) = match c.dialect() {
                Dialect::Sqlite => ("integer PRIMARY KEY AUTOINCREMENT NOT NULL", "blob", "datetime(6)"),
                Dialect::Postgres => ("bigserial PRIMARY KEY NOT NULL", "bytea", "timestamp(6)"),
            };
            c.execute_batch(&format!(
                "CREATE TABLE IF NOT EXISTS action_mailbox_inbound_emails (
                    id {pk},
                    status integer NOT NULL DEFAULT 0,
                    message_id varchar NOT NULL,
                    message_checksum varchar NOT NULL,
                    raw_email {blob},
                    created_at {ts} NOT NULL,
                    updated_at {ts} NOT NULL
                );
                CREATE UNIQUE INDEX IF NOT EXISTS index_action_mailbox_inbound_emails_on_message_id_and_message_checksum
                    ON action_mailbox_inbound_emails (message_id, message_checksum);"
            ))
        })?;
        TABLE_READY.set(true);
        Ok(())
    }

    /// `ActionMailbox::InboundEmail.create_and_extract_message_id!(source)` with default `:pending` status.
    ///
    /// Computes SHA-1 hex checksum, extracts `Message-ID` (generating a synthetic one if missing),
    /// persists the record + raw email, and schedules [`RoutingJob`] after commit.
    /// Returns `Ok(None)` if a duplicate `(message_id, message_checksum)` already exists.
    pub fn create_and_extract_message_id(source: impl AsRef<[u8]>) -> Result<Option<Self>> {
        Self::create_and_extract_message_id_with_status(source, InboundEmailStatus::Pending)
    }

    /// `ActionMailbox::InboundEmail.create_and_extract_message_id!(source, status:)`.
    pub fn create_and_extract_message_id_with_status(source: impl AsRef<[u8]>, status: InboundEmailStatus) -> Result<Option<Self>> {
        Self::ensure_table()?;
        let source_bytes = source.as_ref();
        let message_checksum = hex::encode(Sha1::digest(source_bytes));
        let message_id = extract_message_id(source_bytes).unwrap_or_else(|| generate_missing_message_id(&message_checksum));

        let cfg = config();
        let uses_custom_store = cfg.custom_store.is_some();
        let now = crate::now();
        let db_blob: Value = if uses_custom_store { Value::Null } else { Value::Blob(source_bytes.to_vec()) };
        let custom_store = cfg.custom_store;

        // Keep DB insert and external blob write atomic so a store error never leaves an orphan row.
        // ON CONFLICT DO NOTHING avoids raising a Postgres unique error that would abort an enclosing savepoint.
        let inserted = crate::record::transaction(|| {
            let rows = with_connection(|c| {
                c.query(
                    "INSERT INTO action_mailbox_inbound_emails (status, message_id, message_checksum, raw_email, created_at, updated_at)
                     VALUES (?, ?, ?, ?, ?, ?)
                     ON CONFLICT (message_id, message_checksum) DO NOTHING
                     RETURNING id",
                    &[status.as_i64().to_value(), message_id.to_value(), message_checksum.to_value(), db_blob, now.to_value(), now.to_value()],
                )
            })?;

            let Some(row) = rows.first() else {
                return Ok(None);
            };
            let id: i64 = row.get_index(0)?;

            if let Some(store) = custom_store {
                store.store(&storage_key(id, &message_checksum), source_bytes)?;
            }

            Ok(Some(id))
        })?;

        let Some(id) = inserted else {
            return Ok(None);
        };
        // Enqueue outside our inner transaction so top-level ingress requests surface enqueue
        // failures (500) instead of silently logging them inside `after_commit`, while still
        // deferring until commit when called inside an enclosing application transaction.
        if status == InboundEmailStatus::Pending {
            let routing_queue = cfg.queues.routing;
            crate::record::after_commit(move || {
                let _ = RoutingJob { inbound_email_id: id }.set().queue(routing_queue).perform_later()?;
                Ok(())
            })?;
        }
        Ok(Some(Self { id, status, message_id, message_checksum, created_at: now, updated_at: now, cached_source: Some(source_bytes.to_vec()) }))
    }

    /// `ActionMailbox::InboundEmail.find(id)`.
    pub fn find(id: i64) -> Result<Self> {
        Self::ensure_table()?;
        with_connection(|c| {
            let rows = c.query(
                "SELECT id, status, message_id, message_checksum, raw_email, created_at, updated_at
                 FROM action_mailbox_inbound_emails WHERE id = ?",
                &[id.to_value()],
            )?;
            let Some(row) = rows.first() else {
                return Err(Error::RecordNotFound(format!("Couldn't find ActionMailbox::InboundEmail with 'id'={id}")));
            };
            Self::from_row(row)
        })
    }

    /// `ActionMailbox::InboundEmail.order(created_at: :desc)`.
    pub fn order_newest() -> Result<Vec<Self>> {
        Self::ensure_table()?;
        with_connection(|c| {
            let rows = c.query(
                "SELECT id, status, message_id, message_checksum, raw_email, created_at, updated_at
                 FROM action_mailbox_inbound_emails ORDER BY created_at DESC, id DESC",
                &[],
            )?;
            rows.iter().map(Self::from_row).collect()
        })
    }

    /// `ActionMailbox::InboundEmail.count`.
    pub fn count() -> Result<i64> {
        Self::ensure_table()?;
        with_connection(|c| c.query_row("SELECT COUNT(*) FROM action_mailbox_inbound_emails", &[]))
    }

    /// `ActionMailbox::InboundEmail.last`.
    pub fn last() -> Result<Option<Self>> {
        Self::ensure_table()?;
        with_connection(|c| {
            let rows = c.query(
                "SELECT id, status, message_id, message_checksum, raw_email, created_at, updated_at
                 FROM action_mailbox_inbound_emails ORDER BY id DESC LIMIT 1",
                &[],
            )?;
            rows.first().map(Self::from_row).transpose()
        })
    }

    fn from_row(row: &Row) -> Result<Self> {
        let id: i64 = row.get("id")?;
        let status_raw: i64 = row.get("status")?;
        let status = InboundEmailStatus::from_i64(status_raw)?;
        let message_id: String = row.get("message_id")?;
        let message_checksum: String = row.get("message_checksum")?;
        let created_at: DateTime = row.get("created_at")?;
        let updated_at: DateTime = row.get("updated_at")?;
        let cached_source = match row.get::<Value>("raw_email")? {
            Value::Blob(bytes) => Some(bytes),
            Value::Text(s) => Some(s.into_bytes()),
            _ => None,
        };
        Ok(Self { id, status, message_id, message_checksum, created_at, updated_at, cached_source })
    }

    /// Reloads attributes from the database.
    pub fn reload(&mut self) -> Result<&mut Self> {
        *self = Self::find(self.id)?;
        Ok(self)
    }

    /// Raw RFC 822 source bytes (`inbound_email.source`).
    pub fn source(&self) -> Result<Vec<u8>> {
        if let Some(bytes) = &self.cached_source {
            return Ok(bytes.clone());
        }
        let cfg = config();
        if let Some(store) = cfg.custom_store {
            store.download(&storage_key(self.id, &self.message_checksum))
        } else {
            DatabaseRawEmailStore.download(&self.id.to_string())
        }
    }

    /// Raw RFC 822 source decoded lossily as UTF-8.
    pub fn source_str(&self) -> Result<String> {
        Ok(String::from_utf8_lossy(&self.source()?).into_owned())
    }

    /// Parsed [`ParsedMail`] (`inbound_email.mail`).
    pub fn mail(&self) -> Result<ParsedMail> {
        Ok(ParsedMail::from_source(&self.source()?))
    }

    pub fn is_pending(&self) -> bool {
        self.status == InboundEmailStatus::Pending
    }

    pub fn is_processing(&self) -> bool {
        self.status == InboundEmailStatus::Processing
    }

    pub fn is_delivered(&self) -> bool {
        self.status == InboundEmailStatus::Delivered
    }

    pub fn is_failed(&self) -> bool {
        self.status == InboundEmailStatus::Failed
    }

    pub fn is_bounced(&self) -> bool {
        self.status == InboundEmailStatus::Bounced
    }

    /// `inbound_email.processed?`: true when `delivered`, `failed`, or `bounced`.
    pub fn is_processed(&self) -> bool {
        self.status.is_processed()
    }

    /// Updates the status column, bumps `updated_at`, and runs `Incineratable`'s
    /// `after_update_commit` hook when status transitions to a processed state.
    pub fn update_status(&mut self, next: InboundEmailStatus) -> Result<()> {
        let changed = self.status != next;
        let now = crate::now();
        with_connection(|c| {
            c.execute(
                "UPDATE action_mailbox_inbound_emails SET status = ?, updated_at = ? WHERE id = ?",
                &[next.as_i64().to_value(), now.to_value(), self.id.to_value()],
            )
        })?;
        self.status = next;
        self.updated_at = now;

        // `Incineratable`: after_update_commit :incinerate_later, if: -> { ActionMailbox.incinerate && status_previously_changed? && processed? }
        if changed && next.is_processed() && config().incinerate {
            let email_id = self.id;
            crate::record::after_commit(move || {
                let _ = IncinerationJob::schedule_id(email_id)?;
                Ok(())
            })?;
        }
        Ok(())
    }

    pub fn pending_bang(&mut self) -> Result<()> {
        self.update_status(InboundEmailStatus::Pending)
    }

    pub fn processing_bang(&mut self) -> Result<()> {
        self.update_status(InboundEmailStatus::Processing)
    }

    pub fn delivered_bang(&mut self) -> Result<()> {
        self.update_status(InboundEmailStatus::Delivered)
    }

    pub fn failed_bang(&mut self) -> Result<()> {
        self.update_status(InboundEmailStatus::Failed)
    }

    pub fn bounced_bang(&mut self) -> Result<()> {
        self.update_status(InboundEmailStatus::Bounced)
    }

    /// `Routable#route_later`: enqueues [`RoutingJob`] for this email.
    pub fn route_later(&self) -> Result<EnqueuedJob> {
        RoutingJob { inbound_email_id: self.id }.set().queue(config().queues.routing).perform_later()
    }

    /// `Routable#route`: routes this email synchronously through the configured router.
    pub fn route(&mut self) -> Result<()> {
        route_inbound_email(self)
    }

    /// `Incineratable#incinerate_later`: schedules [`IncinerationJob`] after `incinerate_after`.
    pub fn incinerate_later(&self) -> Result<EnqueuedJob> {
        IncinerationJob::schedule(self)
    }

    /// `Incineratable#incinerate`: destroys the record if it is both processed and due
    /// (`updated_at < (now - incinerate_after).end_of_day`). Returns `true` if destroyed.
    pub fn incinerate(&mut self) -> Result<bool> {
        Incineration::new(self).run()
    }

    /// Destroys the database row and schedules external raw email deletion after commit.
    pub fn destroy(&self) -> Result<()> {
        with_connection(|c| c.execute("DELETE FROM action_mailbox_inbound_emails WHERE id = ?", &[self.id.to_value()]))?;
        self.schedule_store_delete()
    }

    fn schedule_store_delete(&self) -> Result<()> {
        if let Some(store) = config().custom_store {
            let key = storage_key(self.id, &self.message_checksum);
            crate::record::after_commit(move || store.delete(&key))?;
        }
        Ok(())
    }
}

/// `ActionMailbox::InboundEmail::Incineratable::Incineration`.
#[derive(Debug)]
pub struct Incineration<'a> {
    inbound_email: &'a InboundEmail,
}

impl<'a> Incineration<'a> {
    pub fn new(inbound_email: &'a InboundEmail) -> Self {
        Self { inbound_email }
    }

    /// Destroys the email if both `due?` and `processed?` (guarded in SQL against concurrent reroutes).
    pub fn run(self) -> Result<bool> {
        if !self.is_due() || !self.is_processed() {
            return Ok(false);
        }
        let deleted = with_connection(|c| {
            c.execute("DELETE FROM action_mailbox_inbound_emails WHERE id = ? AND status IN (2, 3, 4)", &[self.inbound_email.id.to_value()])
        })?;
        if deleted > 0 {
            self.inbound_email.schedule_store_delete()?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn is_due(&self) -> bool {
        let after = config().incinerate_after;
        let Ok(delta) = SignedDuration::try_from(after) else {
            return false;
        };
        let cutoff = crate::now() - delta;
        let end_of_day = cutoff.date().at(23, 59, 59, 999_999_000);
        self.inbound_email.updated_at < end_of_day
    }

    fn is_processed(&self) -> bool {
        self.inbound_email.is_processed()
    }
}

/// `ActionMailbox::RoutingJob`: routes an [`InboundEmail`] asynchronously.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct RoutingJob {
    pub inbound_email_id: i64,
}

impl Job for RoutingJob {
    fn queue(&self) -> &str {
        DEFAULT_ROUTING_QUEUE
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        InboundEmail::find(self.inbound_email_id)?.route()
    }
}

/// `ActionMailbox::IncinerationJob`: destroys a processed [`InboundEmail`] once
/// `ActionMailbox.incinerate_after` has elapsed. Discards on `RecordNotFound`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct IncinerationJob {
    pub inbound_email_id: i64,
}

impl IncinerationJob {
    pub fn schedule(inbound_email: &InboundEmail) -> Result<EnqueuedJob> {
        Self::schedule_id(inbound_email.id)
    }

    pub(crate) fn schedule_id(inbound_email_id: i64) -> Result<EnqueuedJob> {
        let cfg = config();
        Self { inbound_email_id }.set().queue(cfg.queues.incineration).wait(cfg.incinerate_after).perform_later()
    }
}

impl Job for IncinerationJob {
    fn queue(&self) -> &str {
        DEFAULT_INCINERATION_QUEUE
    }

    fn on_error(&self, _ctx: &JobCtx, err: &Error) -> OnError {
        if matches!(err, Error::RecordNotFound(_)) { OnError::Discard } else { OnError::Fail }
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        let _ = InboundEmail::find(self.inbound_email_id)?.incinerate()?;
        Ok(())
    }
}

fn storage_key(id: i64, checksum: &str) -> String {
    format!("{id}-{checksum}")
}

fn extract_message_id(source: &[u8]) -> Option<String> {
    ParsedMail::from_source(source).message_id().map(str::to_string)
}

fn generate_missing_message_id(message_checksum: &str) -> String {
    let host = std::env::var("HOSTNAME")
        .ok()
        .filter(|h| !h.trim().is_empty())
        .or_else(|| crate::app::current().map(|a| a.default_host.split(':').next().unwrap_or("localhost").to_string()))
        .unwrap_or_else(|| "localhost".to_string());
    let id = format!("{message_checksum}@{host}.mail");
    crate::log(format!("Message-ID couldn't be parsed or is missing. Generated a new Message-ID: {id}"));
    id
}

/// Helper to wrap a custom store cleanly into `Arc<dyn RawEmailStore>`.
pub fn raw_email_store(store: impl RawEmailStore + 'static) -> Arc<dyn RawEmailStore> {
    Arc::new(store)
}
