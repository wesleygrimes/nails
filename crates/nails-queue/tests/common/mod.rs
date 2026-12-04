use std::sync::{Mutex, Once};

use tempfile::TempDir;

// Each integration test executable shares one database across its worker threads.
static DIRECTORY: Mutex<Option<TempDir>> = Mutex::new(None);
static SETUP: Once = Once::new();

pub fn setup_database(name: &str, initialize: impl FnOnce()) {
    SETUP.call_once(|| {
        let dir = tempfile::tempdir().expect("create queue test directory");
        nails::record::establish_connection(dir.path().join(name));
        // Rust does not drop statics. Register cleanup before running suite-specific setup.
        // SAFETY: the callback has the required C ABI and remains valid for the process lifetime.
        assert_eq!(unsafe { libc::atexit(cleanup) }, 0, "register queue test cleanup");
        *DIRECTORY.lock().unwrap() = Some(dir);
        initialize();
    });
}

extern "C" fn cleanup() {
    drop(DIRECTORY.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take());
}
