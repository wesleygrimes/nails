//! Active Storage Service Provider Interface (SPI) and error types.
//!
//! Install the companion `nails-storage` crate in `app/storage/mod.rs` (or `src/lib.rs`):
//! ```ignore
//! pub fn register(storage: &mut nails::Storage) {
//!     nails_storage::install(storage);
//! }
//! ```

use std::any::Any;
use std::fmt;
use std::path::Path;
use std::sync::{Arc, RwLock};

use crate::controller::Request;
use crate::error::Result;
use crate::jobs::Jobs;
use crate::routing::Routes;

/// Active Storage error variants mirroring `ActiveStorage::*` exceptions in Rails 8.1.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageError {
    /// `ActiveStorage::Error`
    Error(String),
    /// `ActiveStorage::InvariableError`
    Invariable(String),
    /// `ActiveStorage::UnpreviewableError`
    Unpreviewable(String),
    /// `ActiveStorage::UnrepresentableError`
    Unrepresentable(String),
    /// `ActiveStorage::IntegrityError`
    Integrity(String),
    /// `ActiveStorage::FileNotFoundError`
    FileNotFound(String),
    /// `ActiveStorage::PreviewError`
    Preview(String),
    /// `ActiveStorage::InvalidKeyError`
    InvalidKey(String),
    /// `ActiveSupport::MessageVerifier::InvalidSignature`
    InvalidSignature(String),
    /// `ActiveStorage::Preview::UnprocessedError`
    Unprocessed(String),
    /// `ActiveStorage::Transformers::ImageProcessingTransformer::UnsupportedImageProcessingMethod`
    UnsupportedImageProcessingMethod(String),
    /// `ActiveStorage::Transformers::ImageProcessingTransformer::UnsupportedImageProcessingArgument`
    UnsupportedImageProcessingArgument(String),
    /// Invalid or missing storage configuration (`config/storage.yml`).
    Configuration(String),
}

impl StorageError {
    pub fn status(&self) -> u16 {
        match self {
            StorageError::FileNotFound(_) | StorageError::InvalidKey(_) | StorageError::InvalidSignature(_) => 404,
            StorageError::Integrity(_)
            | StorageError::Invariable(_)
            | StorageError::Unpreviewable(_)
            | StorageError::Unrepresentable(_)
            | StorageError::UnsupportedImageProcessingMethod(_)
            | StorageError::UnsupportedImageProcessingArgument(_) => 422,
            StorageError::Error(_) | StorageError::Preview(_) | StorageError::Unprocessed(_) | StorageError::Configuration(_) => 500,
        }
    }

    pub fn class_name(&self) -> &'static str {
        match self {
            StorageError::Error(_) | StorageError::Configuration(_) => "ActiveStorage::Error",
            StorageError::Invariable(_) => "ActiveStorage::InvariableError",
            StorageError::Unpreviewable(_) => "ActiveStorage::UnpreviewableError",
            StorageError::Unrepresentable(_) => "ActiveStorage::UnrepresentableError",
            StorageError::Integrity(_) => "ActiveStorage::IntegrityError",
            StorageError::FileNotFound(_) => "ActiveStorage::FileNotFoundError",
            StorageError::Preview(_) => "ActiveStorage::PreviewError",
            StorageError::InvalidKey(_) => "ActiveStorage::InvalidKeyError",
            StorageError::InvalidSignature(_) => "ActiveSupport::MessageVerifier::InvalidSignature",
            StorageError::Unprocessed(_) => "ActiveStorage::Preview::UnprocessedError",
            StorageError::UnsupportedImageProcessingMethod(_) => "ActiveStorage::Transformers::ImageProcessingTransformer::UnsupportedImageProcessingMethod",
            StorageError::UnsupportedImageProcessingArgument(_) => {
                "ActiveStorage::Transformers::ImageProcessingTransformer::UnsupportedImageProcessingArgument"
            }
        }
    }
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StorageError::Error(m)
            | StorageError::Invariable(m)
            | StorageError::Unpreviewable(m)
            | StorageError::Unrepresentable(m)
            | StorageError::Integrity(m)
            | StorageError::FileNotFound(m)
            | StorageError::Preview(m)
            | StorageError::InvalidKey(m)
            | StorageError::InvalidSignature(m)
            | StorageError::Unprocessed(m)
            | StorageError::UnsupportedImageProcessingMethod(m)
            | StorageError::UnsupportedImageProcessingArgument(m)
            | StorageError::Configuration(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for StorageError {}

/// Mode for generating an Active Storage URL from a view helper.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StorageRouteMode {
    /// Follow `config.resolve_model_to_route` (default: redirect).
    Default,
    /// Force `/blobs/redirect/...` or `/representations/redirect/...`.
    Redirect,
    /// Force `/blobs/proxy/...` or `/representations/proxy/...`.
    Proxy,
}

/// Service Provider Interface (SPI) implemented by `nails-storage`.
pub mod backend {
    use super::{Any, Arc, Path, Request, Result, Routes, StorageRouteMode};
    use crate::jobs::Jobs;

    /// Backend hook connecting `nails-storage` to [`crate::Application`].
    pub trait StorageBackend: Send + Sync + 'static {
        fn as_any(&self) -> &dyn Any;

        /// Configures services from `config/storage.yml` and environment defaults.
        fn configure_for_env(&self, root: &Path, env: &str, for_test: bool) -> Result<()>;

        /// Creates Active Storage tables if they do not yet exist (tests and dev boot).
        fn prepare_schema(&self) -> Result<()>;

        /// Registers Active Storage background jobs (`AnalyzeJob`, `PurgeJob`, etc.).
        fn register_jobs(&self, jobs: &mut Jobs);

        /// Draws `/rails/active_storage/...` routes onto the application router.
        fn draw_routes(&self, routes: &mut Routes);

        /// Handles CLI subcommands (`active_storage:*`, `storage:*`).
        fn run_command(&self, _command: &str, _args: &[String], _root: &Path, _env: &str) -> Option<Result<()>> {
            None
        }

        /// Sets thread-local `ActiveStorage::Current.url_options` at the start of an HTTP request.
        fn on_request_start(&self, _request: &Request) {}

        /// Clears thread-local `ActiveStorage::Current.url_options` after an HTTP request completes.
        fn on_request_end(&self) {}

        /// Returns the path for `rails_direct_uploads_path` (e.g. `"/rails/active_storage/direct_uploads"`).
        fn direct_uploads_path(&self) -> Option<String> {
            None
        }

        /// Whether `file_field(..., multiple=true)` renders a hidden empty input by default.
        fn multiple_file_field_include_hidden(&self) -> bool {
            true
        }

        /// Resolves a `MiniJinja` template value (a serialized blob, attachment, variant, or preview)
        /// into an Active Storage path. Returns `None` if `value` is not a storage object.
        fn resolve_view_path(
            &self,
            _value: &minijinja::Value,
            _mode: StorageRouteMode,
            _disposition: Option<&str>,
            _expires_in_secs: Option<u64>,
        ) -> Option<std::result::Result<String, String>> {
            None
        }
    }

    pub fn active_backend() -> Option<Arc<dyn StorageBackend>> {
        super::active_backend()
    }
}

use backend::StorageBackend;

/// Application Active Storage registry passed to [`crate::Application::storage`].
#[derive(Default)]
pub struct Storage {
    backend: Option<Arc<dyn StorageBackend>>,
}

impl Storage {
    pub fn backend(&mut self, backend: Arc<dyn StorageBackend>) -> &mut Self {
        self.backend = Some(backend);
        self
    }

    pub(crate) fn into_backend(self) -> Option<Arc<dyn StorageBackend>> {
        self.backend
    }
}

static BACKEND: RwLock<Option<Arc<dyn StorageBackend>>> = RwLock::new(None);

pub(crate) fn install_backend(backend: Option<Arc<dyn StorageBackend>>) {
    *BACKEND.write().unwrap_or_else(std::sync::PoisonError::into_inner) = backend;
}

/// Returns the installed storage backend, if any.
pub fn active_backend() -> Option<Arc<dyn StorageBackend>> {
    BACKEND.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
}

pub(crate) fn prepare_schema() -> Result<()> {
    if let Some(backend) = active_backend() {
        backend.prepare_schema()?;
    }
    Ok(())
}

pub(crate) fn register_jobs(jobs: &mut Jobs) {
    if let Some(backend) = active_backend() {
        backend.register_jobs(jobs);
    }
}

pub(crate) fn draw_routes(routes: &mut Routes) {
    if let Some(backend) = active_backend() {
        backend.draw_routes(routes);
    }
}

pub(crate) fn on_request_start(request: &Request) {
    if let Some(backend) = active_backend() {
        backend.on_request_start(request);
    }
}

pub(crate) fn on_request_end() {
    if let Some(backend) = active_backend() {
        backend.on_request_end();
    }
}

pub(crate) fn direct_uploads_path() -> Option<String> {
    active_backend().and_then(|b| b.direct_uploads_path())
}

pub(crate) fn multiple_file_field_include_hidden() -> bool {
    active_backend().is_none_or(|b| b.multiple_file_field_include_hidden())
}

pub(crate) fn resolve_view_path(
    value: &minijinja::Value,
    mode: StorageRouteMode,
    disposition: Option<&str>,
    expires_in_secs: Option<u64>,
) -> Option<std::result::Result<String, String>> {
    active_backend().and_then(|b| b.resolve_view_path(value, mode, disposition, expires_in_secs))
}
