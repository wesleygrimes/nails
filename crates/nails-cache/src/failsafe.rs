//! Failsafe error handling shared across `SolidCacheStore`, `RedisCacheStore`,
//! and `MemCacheStore`.
//!
//! Returning `Ok(())` from an [`ErrorHandler`] swallows the error and returns the
//! failsafe fallback (`FailureSafetyBehavior`). Returning `Err(err)` propagates
//! the error to the caller (`FailureRaisingBehavior`).

use std::sync::Arc;

use nails::error::{Error, Result};

/// Callback invoked when a cache store catches a transient backend error
/// (`error_handler:` option on `SolidCache::Store` / `RedisCacheStore` / `MemCacheStore`).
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

/// Returns `true` if `err` looks like a transient database error matching Rails'
/// `TRANSIENT_ACTIVE_RECORD_ERRORS` (timeouts, deadlocks, lock waits, connection
/// failures, or query cancellations).
pub fn is_transient_db_error(err: &Error) -> bool {
    let msg = match err {
        Error::Database(m) => m.as_str(),
        _ => return false,
    };
    let lower = msg.to_ascii_lowercase();
    lower.contains("database is locked")
        || lower.contains("database table is locked")
        || lower.contains("busy")
        || lower.contains("deadlock")
        || lower.contains("lock wait timeout")
        || lower.contains("lock timeout")
        || lower.contains("statement timeout")
        || lower.contains("canceling statement")
        || lower.contains("query canceled")
        || lower.contains("connection refused")
        || lower.contains("connection reset")
        || lower.contains("connection closed")
        || lower.contains("connection not established")
        || lower.contains("server closed the connection")
        || lower.contains("timed out")
        || lower.contains("adapter timeout")
}

/// Runs `op`, passing transient DB errors to `error_handler` and returning `fallback`
/// unless `error_handler` returns `Err`. Non-transient errors propagate unchanged.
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

/// Runs `op`, passing any error to `error_handler` and returning `fallback` unless
/// `error_handler` returns `Err` (used by `RedisCacheStore` and `MemCacheStore`).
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
