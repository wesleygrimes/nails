//! Shared `r2d2` connection pooling and failsafe error handling for `nails-cache` stores.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use nails::error::{Error, Result};

/// Strips credentials (`user:pass@`) from a URL or server address before logging or diagnostics.
pub(crate) fn redact_url(raw: &str) -> String {
    let has_scheme = raw.contains("://");
    let parse_input = if has_scheme { raw.to_string() } else { format!("memcache://{raw}") };
    if let Ok(mut parsed) = url::Url::parse(&parse_input) {
        if !parsed.username().is_empty() || parsed.password().is_some() {
            let _ = parsed.set_username("");
            let _ = parsed.set_password(None);
        }
        let s: String = parsed.into();
        if has_scheme {
            return s;
        }
        return s.strip_prefix("memcache://").unwrap_or(&s).to_string();
    }
    if let Some((scheme, rest)) = raw.split_once("://")
        && let Some((_, after_at)) = rest.rsplit_once('@')
    {
        return format!("{scheme}://{after_at}");
    }
    if let Some((_, after_at)) = raw.rsplit_once('@') {
        return after_at.to_string();
    }
    raw.to_string()
}

/// Inserts a unique redacted map key for `stats()` output, disambiguating collisions with `#2`, `#3`, etc.
pub(crate) fn unique_redacted_key<V>(map: &BTreeMap<String, V>, raw: &str) -> String {
    let base = redact_url(raw);
    if !map.contains_key(&base) {
        return base;
    }
    let mut n = 2usize;
    loop {
        let candidate = format!("{base}#{n}");
        if !map.contains_key(&candidate) {
            return candidate;
        }
        n += 1;
    }
}

/// Default connection pool size (`ActiveSupport::Cache::Store::DEFAULT_POOL_OPTIONS`).
pub const DEFAULT_POOL_SIZE: usize = 5;
/// Default pool checkout timeout (5s).
pub const DEFAULT_POOL_TIMEOUT: Duration = Duration::from_secs(5);
/// Default socket connect/read/write timeout (1s).
pub const DEFAULT_SOCKET_TIMEOUT: Duration = Duration::from_secs(1);

/// Shared pool and socket timeout settings used by `MemCacheConfig` and `RedisCacheConfig`.
#[derive(Clone, Debug)]
pub struct PoolConfig {
    pub pool_size: usize,
    pub pool_timeout: Duration,
    pub connect_timeout: Duration,
    pub read_timeout: Duration,
    pub write_timeout: Duration,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            pool_size: DEFAULT_POOL_SIZE,
            pool_timeout: DEFAULT_POOL_TIMEOUT,
            connect_timeout: DEFAULT_SOCKET_TIMEOUT,
            read_timeout: DEFAULT_SOCKET_TIMEOUT,
            write_timeout: DEFAULT_SOCKET_TIMEOUT,
        }
    }
}

/// Builds a lazy `r2d2::Pool` (`build_unchecked`) so store construction succeeds
/// even if the remote cache server is temporarily unreachable at boot.
pub(crate) fn build_r2d2_pool<M: r2d2::ManageConnection>(manager: M, pool_size: usize, pool_timeout: Duration, test_on_check_out: bool) -> r2d2::Pool<M> {
    let max_size = u32::try_from(pool_size.max(1)).unwrap_or(u32::MAX);
    r2d2::Pool::builder().max_size(max_size).min_idle(Some(0)).connection_timeout(pool_timeout).test_on_check_out(test_on_check_out).build_unchecked(manager)
}

// ---------------------------------------------------------------------------
// Failsafe error handling (`FailureSafetyBehavior` / `FailureRaisingBehavior`)
// ---------------------------------------------------------------------------

/// Callback invoked when a cache store catches a transient backend error.
///
/// Return `Ok(())` to swallow the error and return the failsafe fallback, or
/// return `Err(...)` to propagate the failure to the caller.
pub type ErrorHandler = Arc<dyn Fn(&str, &Error, &str) -> Result<()> + Send + Sync>;

/// Default error handler matching `SolidCache::Store::Failsafe::DEFAULT_ERROR_HANDLER`.
pub fn default_error_handler() -> ErrorHandler {
    default_store_error_handler("SolidCacheStore")
}

/// Default error handler for a named store (`SolidCacheStore`, `RedisCacheStore`, `MemCacheStore`).
pub fn default_store_error_handler(store_label: &'static str) -> ErrorHandler {
    Arc::new(move |method, err, returning| {
        nails::log(format!("{store_label}: {method} failed, returned {returning}: {}: {err}", err.class_name()));
        Ok(())
    })
}

/// Error handler that always re-raises the underlying error (`FailureRaisingBehavior`).
pub fn raising_error_handler() -> ErrorHandler {
    Arc::new(|_method, err, _returning| Err(Error::Other(err.to_string())))
}

/// Returns `true` if `err` looks like a transient database error (locks, timeouts,
/// deadlocks, or dropped connections).
pub fn is_transient_db_error(err: &Error) -> bool {
    let Error::Database(msg) = err else {
        return false;
    };
    let lower = msg.to_ascii_lowercase();
    [
        "database is locked",
        "database table is locked",
        "busy",
        "deadlock",
        "lock wait timeout",
        "lock timeout",
        "statement timeout",
        "canceling statement",
        "query canceled",
        "connection refused",
        "connection reset",
        "connection closed",
        "connection not established",
        "server closed the connection",
        "timed out",
        "adapter timeout",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
}

/// Runs `op`, passing transient DB errors to `handler` and returning `fallback`
/// unless `handler` returns `Err`. Non-transient errors propagate unchanged.
pub fn failsafe<T>(method: &str, fallback_desc: &str, fallback: T, handler: Option<&ErrorHandler>, op: impl FnOnce() -> Result<T>) -> Result<T> {
    match op() {
        Ok(v) => Ok(v),
        Err(err) if is_transient_db_error(&err) => {
            if let Some(h) = handler {
                h(method, &err, fallback_desc)?;
            }
            Ok(fallback)
        }
        Err(err) => Err(err),
    }
}

/// Runs `op`, passing any error to `handler` and returning `fallback` unless
/// `handler` returns `Err` (used by `RedisCacheStore` and `MemCacheStore`).
pub fn failsafe_any<T>(method: &str, fallback_desc: &str, fallback: T, handler: Option<&ErrorHandler>, op: impl FnOnce() -> Result<T>) -> Result<T> {
    match op() {
        Ok(v) => Ok(v),
        Err(err) => {
            if let Some(h) = handler {
                h(method, &err, fallback_desc)?;
            }
            Ok(fallback)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[test]
    fn swallows_or_reraises_transient_errors() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_c = calls.clone();
        let handler: ErrorHandler = Arc::new(move |_m, _e, _r| {
            calls_c.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });

        let val = failsafe("read_entry", "None", None::<Vec<u8>>, Some(&handler), || Err(Error::Database("database is locked".into()))).unwrap();
        assert!(val.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let reraised = failsafe("read_entry", "None", None::<Vec<u8>>, Some(&raising_error_handler()), || Err(Error::Database("database is locked".into())));
        assert!(reraised.is_err());

        let hard = failsafe("read_entry", "None", None::<Vec<u8>>, Some(&handler), || Err(Error::Database("no such table: foo".into())));
        assert!(hard.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn redacts_credentials_and_disambiguates_stats_keys() {
        assert_eq!(redact_url("redis://alice:s3cr3t@127.0.0.1:6379/0"), "redis://127.0.0.1:6379/0");
        assert_eq!(redact_url("redis://:onlypass@127.0.0.1:6379/1"), "redis://127.0.0.1:6379/1");
        assert_eq!(redact_url("memcache://alice:s3cr3t@10.0.0.1:11211"), "memcache://10.0.0.1:11211");
        assert_eq!(redact_url("alice:s3cr3t@10.0.0.1:11211"), "10.0.0.1:11211");
        assert_eq!(redact_url("127.0.0.1:11211"), "127.0.0.1:11211");
        assert!(!redact_url("redis://alice:s3cr3t@bad host:notaport").contains("s3cr3t"));

        let mut map = BTreeMap::new();
        let k1 = unique_redacted_key(&map, "redis://u1:p1@127.0.0.1:6379/0");
        assert_eq!(k1, "redis://127.0.0.1:6379/0");
        map.insert(k1, 1usize);
        let k2 = unique_redacted_key(&map, "redis://u2:p2@127.0.0.1:6379/0");
        assert_eq!(k2, "redis://127.0.0.1:6379/0#2");
    }
}
