//! Transient database error handling (`SolidCache::Store::Failsafe`).

use std::sync::Arc;

use nails::error::{Error, Result};

/// Callback invoked when Solid Cache swallows a transient database error
/// (`error_handler:` option on `SolidCache::Store`).
pub type ErrorHandler = Arc<dyn Fn(&str, &Error, &str) + Send + Sync>;

/// Default error handler matching `SolidCache::Store::Failsafe::DEFAULT_ERROR_HANDLER`.
pub fn default_error_handler() -> ErrorHandler {
    Arc::new(|method, err, returning| {
        nails::log(format!("SolidCacheStore: {method} failed, returned {returning}: {}: {err}", err.class_name()));
    })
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

/// Runs `op`, swallowing transient DB errors via `error_handler` and returning `fallback`.
/// Non-transient errors propagate unchanged.
pub fn failsafe<T>(method: &str, fallback_desc: &str, fallback: T, handler: Option<&ErrorHandler>, op: impl FnOnce() -> Result<T>) -> Result<T> {
    match op() {
        Ok(v) => Ok(v),
        Err(err) if is_transient_db_error(&err) => {
            if let Some(h) = handler {
                h(method, &err, fallback_desc);
            }
            Ok(fallback)
        }
        Err(err) => Err(err),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[test]
    fn swallows_transient_errors_and_propagates_others() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_c = calls.clone();
        let handler: ErrorHandler = Arc::new(move |_m, _e, _r| {
            calls_c.fetch_add(1, Ordering::SeqCst);
        });

        let val = failsafe("read_entry", "None", None::<Vec<u8>>, Some(&handler), || Err(Error::Database("database is locked".into()))).unwrap();
        assert!(val.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let hard = failsafe("read_entry", "None", None::<Vec<u8>>, Some(&handler), || Err(Error::Database("no such table: foo".into())));
        assert!(hard.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
