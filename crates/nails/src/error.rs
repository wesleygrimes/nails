use std::fmt;

use crate::record::Errors;

/// Every failure a controller action can return. The status code mapping
/// mirrors Rails' `ActionDispatch::ExceptionWrapper` defaults.
#[derive(Debug)]
pub enum Error {
    /// `ActiveRecord::RecordNotFound` -> 404
    RecordNotFound(String),
    /// `ActiveRecord::RecordInvalid` -> 422
    RecordInvalid(Errors),
    /// `ActiveRecord::StaleObjectError` -> 409: another save changed the
    /// record's `lock_version` since it was loaded.
    StaleObject(String),
    /// `ActionController::ParameterMissing` -> 400
    ParameterMissing(String),
    /// `ActionController::InvalidAuthenticityToken` -> 422
    InvalidAuthenticityToken,
    /// `AbstractController::ActionNotFound` -> 404
    ActionNotFound(String),
    /// `ActiveRecord::UnknownAttributeReference` -> 500: `order`, `pluck`
    /// and the like given something other than column names, or a write to
    /// an unknown attribute.
    UnknownAttributeReference(String),
    /// `ActiveModel::MissingAttributeError` -> 500: saving a change to a
    /// column a `select` left out.
    MissingAttribute(String),
    /// `ActiveRecord::IrreversibleOrderError` -> 500: `last` on an order it
    /// can't flip, such as `order_sql("LENGTH(title)")`.
    IrreversibleOrder(String),
    /// `ActiveRecord::DeleteRestrictionError` -> 500: destroying a record
    /// whose `dependent = restrict_with_exception` association isn't empty.
    DeleteRestriction(String),
    /// `ActionController::Redirecting::UnsafeRedirectError` -> 500
    UnsafeRedirect(String),
    /// `ActiveRecord::RecordNotUnique` -> 500: a unique index rejected the write.
    RecordNotUnique(String),
    /// `ActiveRecord::InvalidForeignKey` -> 500: a foreign key rejected the write.
    InvalidForeignKey(String),
    /// A database error (`ActiveRecord::StatementInvalid`), as the driver reported it.
    Database(String),
    Template(minijinja::Error),
    /// Active Job failures (`ActiveJob::*`).
    Job(crate::jobs::JobError),
    /// Action Cable failures (`ActionCable::*`).
    Cable(crate::cable::CableError),
    /// I18n failures (`I18n::*`).
    I18n(crate::i18n::I18nError),
    /// Active Support Cache failures (`ActiveSupport::Cache::*`).
    Cache(crate::cache::CacheError),
    /// Active Storage failures (`ActiveStorage::*`).
    Storage(crate::storage::StorageError),
    /// Action Mailer failures (`ActionMailer::*`).
    Mailer(crate::mailer::MailError),
    /// Action Mailbox failures (`ActionMailbox::*`).
    Mailbox(crate::mailbox::MailboxError),
    /// Typed application or upstream errors for `Controller::rescue_from` and `Job::on_error`.
    Custom {
        type_name: &'static str,
        error: Box<dyn std::error::Error + Send + Sync>,
    },
    Other(String),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// Wraps any typed `std::error::Error` so handlers can match it with [`Error::downcast_ref`].
    pub fn custom<E: std::error::Error + Send + Sync + 'static>(error: E) -> Self {
        Error::Custom { type_name: std::any::type_name::<E>(), error: Box::new(error) }
    }

    /// Downcasts a wrapped error to its concrete type `E` (matching [`Error::Custom`],
    /// [`Error::Job`], and [`Error::Template`]).
    pub fn downcast_ref<E: std::error::Error + 'static>(&self) -> Option<&E> {
        match self {
            Error::Custom { error, .. } => error.downcast_ref::<E>(),
            Error::Job(e) => (e as &dyn std::any::Any).downcast_ref::<E>(),
            Error::Cable(e) => (e as &dyn std::any::Any).downcast_ref::<E>(),
            Error::I18n(e) => (e as &dyn std::any::Any).downcast_ref::<E>(),
            Error::Cache(e) => (e as &dyn std::any::Any).downcast_ref::<E>(),
            Error::Storage(e) => (e as &dyn std::any::Any).downcast_ref::<E>(),
            Error::Mailer(e) => (e as &dyn std::any::Any).downcast_ref::<E>(),
            Error::Mailbox(e) => (e as &dyn std::any::Any).downcast_ref::<E>(),
            Error::Template(e) => (e as &dyn std::any::Any).downcast_ref::<E>(),
            _ => None,
        }
    }

    /// Returns `true` if this error wraps a concrete error of type `E` (equivalent
    /// to `self.downcast_ref::<E>().is_some()`).
    pub fn is<E: std::error::Error + 'static>(&self) -> bool {
        self.downcast_ref::<E>().is_some()
    }

    pub fn status(&self) -> u16 {
        match self {
            Error::RecordNotFound(_) | Error::ActionNotFound(_) => 404,
            Error::ParameterMissing(_) => 400,
            Error::RecordInvalid(_) | Error::InvalidAuthenticityToken => 422,
            Error::StaleObject(_) => 409,
            Error::Storage(e) => e.status(),
            _ => 500,
        }
    }

    /// The Rails exception class name, used by logs and the debug page.
    pub fn class_name(&self) -> &'static str {
        match self {
            Error::RecordNotFound(_) => "ActiveRecord::RecordNotFound",
            Error::RecordInvalid(_) => "ActiveRecord::RecordInvalid",
            Error::StaleObject(_) => "ActiveRecord::StaleObjectError",
            Error::ParameterMissing(_) => "ActionController::ParameterMissing",
            Error::InvalidAuthenticityToken => "ActionController::InvalidAuthenticityToken",
            Error::ActionNotFound(_) => "AbstractController::ActionNotFound",
            Error::UnknownAttributeReference(_) => "ActiveRecord::UnknownAttributeReference",
            Error::MissingAttribute(_) => "ActiveModel::MissingAttributeError",
            Error::IrreversibleOrder(_) => "ActiveRecord::IrreversibleOrderError",
            Error::DeleteRestriction(_) => "ActiveRecord::DeleteRestrictionError",
            Error::UnsafeRedirect(_) => "ActionController::Redirecting::UnsafeRedirectError",
            Error::RecordNotUnique(_) => "ActiveRecord::RecordNotUnique",
            Error::InvalidForeignKey(_) => "ActiveRecord::InvalidForeignKey",
            Error::Database(_) => "ActiveRecord::StatementInvalid",
            Error::Template(_) => "ActionView::Template::Error",
            Error::Job(e) => e.class_name(),
            Error::Cable(e) => e.class_name(),
            Error::I18n(e) => e.class_name(),
            Error::Cache(e) => e.class_name(),
            Error::Storage(e) => e.class_name(),
            Error::Mailer(e) => e.class_name(),
            Error::Mailbox(e) => e.class_name(),
            Error::Custom { type_name, .. } => type_name,
            Error::Other(_) => "RuntimeError",
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::RecordNotFound(m)
            | Error::StaleObject(m)
            | Error::ParameterMissing(m)
            | Error::ActionNotFound(m)
            | Error::UnknownAttributeReference(m)
            | Error::MissingAttribute(m)
            | Error::IrreversibleOrder(m)
            | Error::DeleteRestriction(m)
            | Error::Other(m) => f.write_str(m),
            Error::RecordInvalid(e) => {
                let msg = crate::i18n::translate("activerecord.errors.messages.record_invalid")
                    .var("errors", e.full_messages().join(", "))
                    .default_text("Validation failed: %{errors}")
                    .resolve();
                f.write_str(&msg)
            }
            Error::InvalidAuthenticityToken => f.write_str("Can't verify CSRF token authenticity."),
            Error::UnsafeRedirect(to) => write!(f, "Unsafe redirect to {to:?}, use redirect_to_external to redirect anyway."),
            Error::RecordNotUnique(e) | Error::InvalidForeignKey(e) | Error::Database(e) => write!(f, "{e}"),
            Error::Template(e) => write!(f, "{e:#}"),
            Error::Job(e) => write!(f, "{e}"),
            Error::Cable(e) => write!(f, "{e}"),
            Error::I18n(e) => write!(f, "{e}"),
            Error::Cache(e) => write!(f, "{e}"),
            Error::Storage(e) => write!(f, "{e}"),
            Error::Mailer(e) => write!(f, "{e}"),
            Error::Mailbox(e) => write!(f, "{e}"),
            Error::Custom { error, .. } => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Template(e) => Some(e),
            Error::Job(e) => Some(e),
            Error::Cable(e) => Some(e),
            Error::I18n(e) => Some(e),
            Error::Cache(e) => Some(e),
            Error::Storage(e) => Some(e),
            Error::Mailer(e) => Some(e),
            Error::Mailbox(e) => Some(e),
            Error::Custom { error, .. } => Some(error.as_ref()),
            _ => None,
        }
    }
}

impl From<crate::jobs::JobError> for Error {
    fn from(e: crate::jobs::JobError) -> Self {
        Error::Job(e)
    }
}

impl From<crate::cable::CableError> for Error {
    fn from(e: crate::cable::CableError) -> Self {
        Error::Cable(e)
    }
}

impl From<crate::i18n::I18nError> for Error {
    fn from(e: crate::i18n::I18nError) -> Self {
        Error::I18n(e)
    }
}

impl From<crate::cache::CacheError> for Error {
    fn from(e: crate::cache::CacheError) -> Self {
        Error::Cache(e)
    }
}

impl From<crate::storage::StorageError> for Error {
    fn from(e: crate::storage::StorageError) -> Self {
        Error::Storage(e)
    }
}

impl From<crate::mailer::MailError> for Error {
    fn from(e: crate::mailer::MailError) -> Self {
        Error::Mailer(e)
    }
}

impl From<crate::mailbox::MailboxError> for Error {
    fn from(e: crate::mailbox::MailboxError) -> Self {
        Error::Mailbox(e)
    }
}
impl From<minijinja::Error> for Error {
    fn from(e: minijinja::Error) -> Self {
        Error::Template(e)
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Other(e.to_string())
    }
}
