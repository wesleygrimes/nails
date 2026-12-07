//! Bounded single-thread background executor (`SolidCache::Store::Execution`).
//!
//! Mirrors `Concurrent::FixedThreadPool.new(1, max_queue: 100, fallback_policy: :discard)`:
//! tasks beyond the 100-item bounded queue are silently dropped so background
//! expiration never backpressures application writes.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread::{self, JoinHandle};

use nails::error::Result;

use crate::failsafe::ErrorHandler;

/// Maximum queued background tasks (`max_queue: 100`).
pub const MAX_BACKGROUND_QUEUE: usize = 100;

type BgTask = Box<dyn FnOnce() -> Result<()> + Send + 'static>;

struct DrainState {
    in_flight: Mutex<usize>,
    idle: Condvar,
}

/// Bounded single-worker background executor for Solid Cache expiry tasks.
pub(crate) struct BackgroundExecutor {
    tx: Mutex<Option<mpsc::SyncSender<BgTask>>>,
    thread: Mutex<Option<JoinHandle<()>>>,
    drain: Arc<DrainState>,
    scheduled_count: AtomicUsize,
}

impl BackgroundExecutor {
    pub(crate) fn new(error_handler: Option<ErrorHandler>) -> Self {
        let (tx, rx) = mpsc::sync_channel::<BgTask>(MAX_BACKGROUND_QUEUE);
        let drain = Arc::new(DrainState { in_flight: Mutex::new(0), idle: Condvar::new() });
        let drain_bg = drain.clone();

        let handle = thread::Builder::new()
            .name("solid_cache_bg".into())
            .spawn(move || {
                while let Ok(task) = rx.recv() {
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(task));
                    match result {
                        Ok(Ok(())) => {}
                        Ok(Err(err)) => {
                            if let Some(ref handler) = error_handler {
                                let _ = handler("async", &err, "None");
                            }
                        }
                        Err(_) => {
                            if let Some(ref handler) = error_handler {
                                let err = nails::error::Error::Other("Solid Cache background task panicked".into());
                                let _ = handler("async", &err, "None");
                            }
                        }
                    }

                    let mut count = drain_bg.in_flight.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    *count = count.saturating_sub(1);
                    if *count == 0 {
                        drain_bg.idle.notify_all();
                    }
                }
            })
            .expect("spawn solid_cache_bg thread");

        Self { tx: Mutex::new(Some(tx)), thread: Mutex::new(Some(handle)), drain, scheduled_count: AtomicUsize::new(0) }
    }

    /// Enqueues a task if the queue has room; discards if full (`fallback_policy: :discard`).
    pub(crate) fn execute(&self, task: impl FnOnce() -> Result<()> + Send + 'static) -> bool {
        let tx_guard = self.tx.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(tx) = tx_guard.as_ref() else {
            return false;
        };

        let mut in_flight = self.drain.in_flight.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        match tx.try_send(Box::new(task)) {
            Ok(()) => {
                *in_flight += 1;
                self.scheduled_count.fetch_add(1, Ordering::Relaxed);
                true
            }
            Err(_) => false,
        }
    }

    /// Total number of background tasks successfully scheduled (useful for tests).
    pub(crate) fn scheduled_task_count(&self) -> usize {
        self.scheduled_count.load(Ordering::Relaxed)
    }

    /// Blocks until all currently queued/running background tasks complete.
    pub(crate) fn wait_for_idle(&self) {
        let mut count = self.drain.in_flight.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        while *count > 0 {
            count = self.drain.idle.wait(count).unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// Closes the queue and joins the background worker thread.
    pub(crate) fn shutdown(&self) {
        self.tx.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
        if let Some(handle) = self.thread.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() {
            let _ = handle.join();
        }
    }
}

impl Drop for BackgroundExecutor {
    fn drop(&mut self) {
        self.shutdown();
    }
}
