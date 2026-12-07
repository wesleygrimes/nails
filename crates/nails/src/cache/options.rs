//! Cache store & per-operation options (`ActiveSupport::Cache::UNIVERSAL_OPTIONS`
//! and `ActiveSupport::Cache::WriteOptions`).

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use crate::DateTime;
use crate::cache::coder::{Coder, Compressor, DefaultCoder, JsonSerializer, PassthroughCoder, Serializer, ZlibCompressor};
use crate::cache::{CacheError, DEFAULT_COMPRESS_LIMIT, MAX_KEY_SIZE};
use crate::error::{Error, Result};

/// Static or dynamically computed cache namespace (`namespace: "v1"` or `namespace: -> { ... }`).
#[derive(Clone)]
pub enum Namespace {
    Static(String),
    Dynamic(Arc<dyn Fn() -> Option<String> + Send + Sync>),
}

impl Namespace {
    pub fn resolve(&self) -> Option<String> {
        match self {
            Namespace::Static(s) => (!s.is_empty()).then(|| s.clone()),
            Namespace::Dynamic(f) => f().filter(|s| !s.is_empty()),
        }
    }
}

impl fmt::Debug for Namespace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Namespace::Static(s) => write!(f, "Static({s:?})"),
            Namespace::Dynamic(_) => f.write_str("Dynamic(<fn>)"),
        }
    }
}

impl From<&str> for Namespace {
    fn from(s: &str) -> Self {
        Namespace::Static(s.to_string())
    }
}

impl From<String> for Namespace {
    fn from(s: String) -> Self {
        Namespace::Static(s)
    }
}

/// Signed duration for expiration times so negative durations passed dynamically
/// (e.g. from `expires_at` in the past or invalid `expires_in`) can be handled
/// consistently with Rails' `handle_invalid_expires_in`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ExpirationDuration(pub f64);

impl From<Duration> for ExpirationDuration {
    fn from(d: Duration) -> Self {
        Self(d.as_secs_f64())
    }
}

/// Default store-level options passed when constructing any [`crate::cache::Store`].
#[derive(Clone)]
#[allow(clippy::struct_excessive_bools)]
pub struct StoreOptions {
    pub namespace: Option<Namespace>,
    pub compress: bool,
    pub compress_threshold: usize,
    pub expires_in: Option<Duration>,
    pub race_condition_ttl: Option<Duration>,
    pub skip_nil: bool,
    pub raw: bool,
    /// `Some(n)` truncates keys longer than `n` bytes (default `Some(250)`).
    /// `None` disables key truncation (matching Rails' `max_key_size: false`).
    pub max_key_size: Option<usize>,
    pub coder: Arc<dyn Coder>,
    pub raise_on_invalid_cache_expiration_time: bool,
}

impl fmt::Debug for StoreOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoreOptions")
            .field("namespace", &self.namespace)
            .field("compress", &self.compress)
            .field("compress_threshold", &self.compress_threshold)
            .field("expires_in", &self.expires_in)
            .field("race_condition_ttl", &self.race_condition_ttl)
            .field("skip_nil", &self.skip_nil)
            .field("raw", &self.raw)
            .field("max_key_size", &self.max_key_size)
            .field("raise_on_invalid_cache_expiration_time", &self.raise_on_invalid_cache_expiration_time)
            .finish_non_exhaustive()
    }
}

impl Default for StoreOptions {
    fn default() -> Self {
        Self {
            namespace: None,
            compress: true,
            compress_threshold: DEFAULT_COMPRESS_LIMIT,
            expires_in: None,
            race_condition_ttl: None,
            skip_nil: false,
            raw: false,
            max_key_size: Some(MAX_KEY_SIZE),
            coder: Arc::new(DefaultCoder::new(Arc::new(JsonSerializer), Some(Arc::new(ZlibCompressor)))),
            raise_on_invalid_cache_expiration_time: false,
        }
    }
}

impl StoreOptions {
    pub fn new() -> Self {
        Self::default()
    }

    /// Builder that validates mutually exclusive options (`coder` vs `serializer`/`compressor`),
    /// matching `ActiveSupport::Cache::Store#validate_options`.
    pub fn builder() -> StoreOptionsBuilder {
        StoreOptionsBuilder::default()
    }

    pub fn namespace(mut self, ns: impl Into<Namespace>) -> Self {
        self.namespace = Some(ns.into());
        self
    }

    pub fn dynamic_namespace(mut self, f: impl Fn() -> Option<String> + Send + Sync + 'static) -> Self {
        self.namespace = Some(Namespace::Dynamic(Arc::new(f)));
        self
    }

    pub fn compress(mut self, enabled: bool) -> Self {
        self.compress = enabled;
        self
    }

    pub fn compress_threshold(mut self, bytes: usize) -> Self {
        self.compress_threshold = bytes;
        self
    }

    pub fn expires_in(mut self, ttl: Duration) -> Self {
        self.expires_in = Some(ttl);
        self
    }

    pub fn race_condition_ttl(mut self, ttl: Duration) -> Self {
        self.race_condition_ttl = Some(ttl);
        self
    }

    pub fn skip_nil(mut self, skip: bool) -> Self {
        self.skip_nil = skip;
        self
    }

    pub fn raw(mut self, raw: bool) -> Self {
        self.raw = raw;
        self
    }

    pub fn max_key_size(mut self, size: Option<usize>) -> Self {
        self.max_key_size = size;
        self
    }

    pub fn coder(mut self, coder: Arc<dyn Coder>) -> Self {
        self.coder = coder;
        self
    }

    /// Disables serialization/compression wrapping (`coder: nil` in Rails).
    pub fn passthrough_coder(mut self) -> Self {
        self.coder = Arc::new(PassthroughCoder);
        self
    }

    pub fn raise_on_invalid_cache_expiration_time(mut self, raise: bool) -> Self {
        self.raise_on_invalid_cache_expiration_time = raise;
        self
    }
}

#[derive(Default)]
enum ExplicitOption<T> {
    #[default]
    Unset,
    Disabled,
    Custom(T),
}

impl<T> ExplicitOption<T> {
    fn is_set(&self) -> bool {
        !matches!(self, ExplicitOption::Unset)
    }

    fn from_option(opt: Option<T>) -> Self {
        match opt {
            Some(v) => ExplicitOption::Custom(v),
            None => ExplicitOption::Disabled,
        }
    }
}

/// Validating builder for [`StoreOptions`], rejecting conflicting `coder` +
/// `serializer`/`compressor` combinations like Rails' `Store#validate_options`.
#[derive(Default)]
pub struct StoreOptionsBuilder {
    base: StoreOptions,
    explicit_coder: ExplicitOption<Arc<dyn Coder>>,
    explicit_serializer: Option<Arc<dyn Serializer>>,
    explicit_compressor: ExplicitOption<Arc<dyn Compressor>>,
}

impl StoreOptionsBuilder {
    pub fn namespace(mut self, ns: impl Into<Namespace>) -> Self {
        self.base.namespace = Some(ns.into());
        self
    }

    pub fn compress(mut self, enabled: bool) -> Self {
        self.base.compress = enabled;
        self
    }

    pub fn compress_threshold(mut self, bytes: usize) -> Self {
        self.base.compress_threshold = bytes;
        self
    }

    pub fn expires_in(mut self, ttl: Duration) -> Self {
        self.base.expires_in = Some(ttl);
        self
    }

    pub fn race_condition_ttl(mut self, ttl: Duration) -> Self {
        self.base.race_condition_ttl = Some(ttl);
        self
    }

    pub fn skip_nil(mut self, skip: bool) -> Self {
        self.base.skip_nil = skip;
        self
    }

    pub fn max_key_size(mut self, size: Option<usize>) -> Self {
        self.base.max_key_size = size;
        self
    }

    pub fn coder(mut self, coder: Option<Arc<dyn Coder>>) -> Self {
        self.explicit_coder = ExplicitOption::from_option(coder);
        self
    }

    pub fn serializer(mut self, serializer: Arc<dyn Serializer>) -> Self {
        self.explicit_serializer = Some(serializer);
        self
    }

    pub fn compressor(mut self, compressor: Option<Arc<dyn Compressor>>) -> Self {
        self.explicit_compressor = ExplicitOption::from_option(compressor);
        self
    }

    pub fn raise_on_invalid_cache_expiration_time(mut self, raise: bool) -> Self {
        self.base.raise_on_invalid_cache_expiration_time = raise;
        self
    }

    pub fn build(mut self) -> Result<StoreOptions> {
        if self.explicit_coder.is_set() && self.explicit_serializer.is_some() {
            return Err(Error::Cache(CacheError::InvalidArgument("Cannot specify :serializer and :coder options together".into())));
        }
        if self.explicit_coder.is_set() && self.explicit_compressor.is_set() {
            return Err(Error::Cache(CacheError::InvalidArgument("Cannot specify :compressor and :coder options together".into())));
        }

        match self.explicit_coder {
            ExplicitOption::Custom(c) => self.base.coder = c,
            ExplicitOption::Disabled => self.base.coder = Arc::new(PassthroughCoder),
            ExplicitOption::Unset => {
                if self.explicit_serializer.is_some() || self.explicit_compressor.is_set() {
                    let serializer = self.explicit_serializer.unwrap_or_else(|| Arc::new(JsonSerializer));
                    let compressor = match self.explicit_compressor {
                        ExplicitOption::Unset => Some(Arc::new(ZlibCompressor) as Arc<dyn Compressor>),
                        ExplicitOption::Disabled => None,
                        ExplicitOption::Custom(c) => Some(c),
                    };
                    self.base.coder = Arc::new(DefaultCoder::new(serializer, compressor));
                }
            }
        }
        Ok(self.base)
    }
}

/// Per-call options for cache operations (`read`, `write`, `fetch`, `delete`, etc.).
#[derive(Clone, Debug, Default)]
pub struct CacheOptions {
    /// Overrides the store namespace for this call (`Some(None)` clears it).
    pub namespace: Option<Option<Namespace>>,
    pub compress: Option<bool>,
    pub compress_threshold: Option<usize>,
    pub expires_in: Option<Duration>,
    /// Signed seconds override for testing or negative expiration checks.
    pub expires_in_secs: Option<f64>,
    pub expires_at: Option<DateTime>,
    pub version: Option<String>,
    pub race_condition_ttl: Option<Duration>,
    pub skip_nil: Option<bool>,
    pub force: bool,
    pub unless_exist: bool,
    pub raw: Option<bool>,
    /// Atomically delete on read when supported (`read("k", delete: true)` -> Redis `GETDEL`).
    pub delete: bool,
}

impl CacheOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn namespace(mut self, ns: impl Into<Namespace>) -> Self {
        self.namespace = Some(Some(ns.into()));
        self
    }

    pub fn without_namespace(mut self) -> Self {
        self.namespace = Some(None);
        self
    }

    pub fn compress(mut self, enabled: bool) -> Self {
        self.compress = Some(enabled);
        self
    }

    pub fn compress_threshold(mut self, bytes: usize) -> Self {
        self.compress_threshold = Some(bytes);
        self
    }

    pub fn expires_in(mut self, ttl: Duration) -> Self {
        self.expires_in = Some(ttl);
        self
    }

    /// Sets `expires_in` as a signed float in seconds (matching Ruby's numeric `expires_in`).
    pub fn expires_in_secs(mut self, secs: f64) -> Self {
        self.expires_in_secs = Some(secs);
        self
    }

    pub fn expires_at(mut self, at: DateTime) -> Self {
        self.expires_at = Some(at);
        self
    }

    pub fn version(mut self, version: impl Into<String>) -> Self {
        self.version = Some(version.into());
        self
    }

    pub fn race_condition_ttl(mut self, ttl: Duration) -> Self {
        self.race_condition_ttl = Some(ttl);
        self
    }

    pub fn skip_nil(mut self, skip: bool) -> Self {
        self.skip_nil = Some(skip);
        self
    }

    pub fn force(mut self, force: bool) -> Self {
        self.force = force;
        self
    }

    pub fn unless_exist(mut self, unless_exist: bool) -> Self {
        self.unless_exist = unless_exist;
        self
    }

    pub fn raw(mut self, raw: bool) -> Self {
        self.raw = Some(raw);
        self
    }

    /// Atomically read and delete the entry when supported (e.g. Redis `GETDEL`).
    pub fn delete(mut self, delete: bool) -> Self {
        self.delete = delete;
        self
    }
}

/// Resolved options obtained by merging store defaults with a single call's [`CacheOptions`].
#[derive(Clone, Debug)]
#[allow(clippy::struct_excessive_bools)]
pub struct MergedOptions {
    pub namespace: Option<String>,
    pub compress: bool,
    pub compress_threshold: usize,
    pub expires_in: Option<f64>,
    pub version: Option<String>,
    pub race_condition_ttl: Option<Duration>,
    pub skip_nil: bool,
    pub force: bool,
    pub unless_exist: bool,
    pub raw: bool,
    pub delete: bool,
}

impl MergedOptions {
    /// Merges store defaults (with current store namespace) and per-call options,
    /// validating `expires_in` / `expires_at` conflicts and negative expiration times.
    pub fn resolve(store: &StoreOptions, current_namespace: Option<&Namespace>, call: &CacheOptions) -> Result<Self> {
        let has_expires_in = call.expires_in.is_some() || call.expires_in_secs.is_some();
        if has_expires_in && call.expires_at.is_some() {
            return Err(Error::Cache(CacheError::InvalidArgument("Either :expires_in or :expires_at can be supplied, but not both".into())));
        }

        let mut expires_in: Option<f64> = if let Some(at) = call.expires_at {
            let now_ts = crate::cache::entry::now_timestamp();
            let at_ts = crate::cache::entry::datetime_to_timestamp(at);
            Some(at_ts - now_ts)
        } else if let Some(secs) = call.expires_in_secs {
            Some(secs)
        } else if let Some(d) = call.expires_in {
            Some(d.as_secs_f64())
        } else {
            store.expires_in.map(|d| d.as_secs_f64())
        };

        if let Some(secs) = expires_in
            && secs < 0.0
        {
            expires_in = None;
            let message = format!("Cache expiration time is invalid, cannot be negative: {secs}");
            if store.raise_on_invalid_cache_expiration_time {
                return Err(Error::Cache(CacheError::InvalidArgument(message)));
            }
            crate::log(format!("ArgumentError: {message}"));
        }

        let namespace = match &call.namespace {
            Some(Some(ns)) => ns.resolve(),
            Some(None) => None,
            None => current_namespace.and_then(Namespace::resolve),
        };

        Ok(Self {
            namespace,
            compress: call.compress.unwrap_or(store.compress),
            compress_threshold: call.compress_threshold.unwrap_or(store.compress_threshold),
            expires_in,
            version: call.version.clone(),
            race_condition_ttl: call.race_condition_ttl.or(store.race_condition_ttl),
            skip_nil: call.skip_nil.unwrap_or(store.skip_nil),
            force: call.force,
            unless_exist: call.unless_exist,
            raw: call.raw.unwrap_or(store.raw),
            delete: call.delete,
        })
    }
}

/// Dynamic write options passed into `Store::fetch_with` closures (`ActiveSupport::Cache::WriteOptions`).
///
/// Ensures conflicting `expires_in` and `expires_at` options are never set together.
#[derive(Clone, Debug, Default)]
pub struct WriteOptions {
    pub(crate) version: Option<String>,
    pub(crate) expires_in: Option<Duration>,
    pub(crate) expires_at: Option<DateTime>,
    pub(crate) version_changed: bool,
    pub(crate) expiry_changed: bool,
}

impl WriteOptions {
    pub(crate) fn from_call(call: &CacheOptions) -> Self {
        Self { version: call.version.clone(), expires_in: call.expires_in, expires_at: call.expires_at, version_changed: false, expiry_changed: false }
    }

    pub fn version(&self) -> Option<&str> {
        self.version.as_deref()
    }

    pub fn set_version(&mut self, version: impl Into<String>) {
        self.version = Some(version.into());
        self.version_changed = true;
    }

    pub fn expires_in(&self) -> Option<Duration> {
        self.expires_in
    }

    /// Sets `expires_in` and clears any previous `expires_at`.
    pub fn set_expires_in(&mut self, ttl: Duration) {
        self.expires_at = None;
        self.expires_in = Some(ttl);
        self.expiry_changed = true;
    }

    pub fn expires_at(&self) -> Option<DateTime> {
        self.expires_at
    }

    /// Sets `expires_at` and clears any previous `expires_in`.
    pub fn set_expires_at(&mut self, at: DateTime) {
        self.expires_in = None;
        self.expires_at = Some(at);
        self.expiry_changed = true;
    }

    pub(crate) fn apply_to(&self, call: &mut CacheOptions) {
        if self.version_changed {
            call.version.clone_from(&self.version);
        }
        if self.expiry_changed {
            call.expires_in = self.expires_in;
            call.expires_in_secs = None;
            call.expires_at = self.expires_at;
        }
    }
}
