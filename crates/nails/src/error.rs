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
    Other(String),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    pub fn status(&self) -> u16 {
        match self {
            Error::RecordNotFound(_) | Error::ActionNotFound(_) => 404,
            Error::ParameterMissing(_) => 400,
            Error::RecordInvalid(_) | Error::InvalidAuthenticityToken => 422,
            Error::StaleObject(_) => 409,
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
            Error::RecordInvalid(e) => write!(f, "Validation failed: {}", e.full_messages().join(", ")),
            Error::InvalidAuthenticityToken => f.write_str("Can't verify CSRF token authenticity."),
            Error::UnsafeRedirect(to) => write!(f, "Unsafe redirect to {to:?}, use redirect_to_external to redirect anyway."),
            Error::RecordNotUnique(e) | Error::InvalidForeignKey(e) | Error::Database(e) => write!(f, "{e}"),
            Error::Template(e) => write!(f, "{e:#}"),
        }
    }
}

impl std::error::Error for Error {}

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
