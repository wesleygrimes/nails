//! Shared connection pooling and failsafe error handling for `nails-cache` stores.

use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use nails::cache::CacheError;
use nails::error::{Error, Result};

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

struct PoolInner<C> {
    idle: Vec<C>,
    checked_out: usize,
    down_until: Option<Instant>,
}

/// Generic bounded blocking connection pool with optional dead-node cooldown.
pub(crate) struct ConnPool<C> {
    label: String,
    max_size: usize,
    pool_timeout: Duration,
    down_retry_delay: Option<Duration>,
    inner: Mutex<PoolInner<C>>,
    available: Condvar,
}

impl<C> ConnPool<C> {
    pub(crate) fn new(label: String, max_size: usize, pool_timeout: Duration, down_retry_delay: Option<Duration>) -> Self {
        Self {
            label,
            max_size: max_size.max(1),
            pool_timeout,
            down_retry_delay,
            inner: Mutex::new(PoolInner { idle: Vec::new(), checked_out: 0, down_until: None }),
            available: Condvar::new(),
        }
    }

    pub(crate) fn is_down(&self) -> bool {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        match inner.down_until {
            Some(until) if Instant::now() < until => true,
            Some(_) => {
                inner.down_until = None;
                false
            }
            None => false,
        }
    }

    pub(crate) fn mark_down(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.idle.clear();
        if let Some(delay) = self.down_retry_delay {
            inner.down_until = Some(Instant::now() + delay);
        }
    }

    /// Checks out a connection (or dials one via `connect`), runs `op`, and returns
    /// healthy connections to the pool while dropping broken ones.
    pub(crate) fn with_conn<T>(
        &self,
        connect: impl FnOnce() -> Result<C>,
        op: impl FnOnce(&mut C) -> Result<T>,
        is_fatal_err: impl Fn(&Error) -> bool,
    ) -> Result<T> {
        let mut conn = self.checkout(connect)?;
        let outcome = op(&mut conn);
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.checked_out = inner.checked_out.saturating_sub(1);
        match &outcome {
            Ok(_) => {
                inner.down_until = None;
                inner.idle.push(conn);
            }
            Err(err) if is_fatal_err(err) => {
                if let Some(delay) = self.down_retry_delay {
                    inner.down_until = Some(Instant::now() + delay);
                }
            }
            Err(_) => inner.idle.push(conn),
        }
        self.available.notify_one();
        outcome
    }

    fn checkout(&self, connect: impl FnOnce() -> Result<C>) -> Result<C> {
        let deadline = Instant::now() + self.pool_timeout;
        let mut inner = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        loop {
            if let Some(conn) = inner.idle.pop() {
                inner.checked_out += 1;
                return Ok(conn);
            }
            if inner.checked_out < self.max_size {
                inner.checked_out += 1;
                drop(inner);
                match connect() {
                    Ok(conn) => return Ok(conn),
                    Err(err) => {
                        let mut guard = self.inner.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                        guard.checked_out = guard.checked_out.saturating_sub(1);
                        self.available.notify_one();
                        drop(guard);
                        self.mark_down();
                        return Err(err);
                    }
                }
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(Error::Cache(CacheError::Store(format!("connection pool timed out for {}", self.label))));
            }
            let (guard, timeout_res) = self.available.wait_timeout(inner, deadline - now).unwrap_or_else(std::sync::PoisonError::into_inner);
            inner = guard;
            if timeout_res.timed_out() && inner.idle.is_empty() && inner.checked_out >= self.max_size {
                return Err(Error::Cache(CacheError::Store(format!("connection pool timed out for {}", self.label))));
            }
        }
    }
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
}
