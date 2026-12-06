//! Batched writer thread (`SolidCable::BatchedBroadcaster`) that groups
//! concurrent broadcasts into multi-row `INSERT`s and dispatches proportional
//! background trims on a bounded 1-thread pool (`max_queue: 100`, discard on full).

use std::sync::{Arc, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use nails::cable::CableError;
use nails::error::{Error, Result};

use crate::config::SolidCableConfig;
use crate::encryption::{LazyEncryptor, PayloadEncryptor};
use crate::message;
use crate::trimming::trim_batches;

/// Matches Solid Cable's `Concurrent::FixedThreadPool.new(1, max_queue: 100, fallback_policy: :discard)`.
const MAX_TRIM_QUEUE: usize = 100;

/// Hook invoked whenever the writer or trimmer encounters an error (defaults to `nails::log`).
pub type ErrorReporter = Arc<dyn Fn(Error) + Send + Sync>;

/// Optional custom flush/trim hooks used by unit tests to inspect batching
/// without hitting a database.
type FlushFn = Arc<dyn Fn(&[(String, String)]) -> Result<()> + Send + Sync>;
type TrimFn = Arc<dyn Fn() -> Result<()> + Send + Sync>;

/// Coalesces concurrent `broadcast` calls into multi-row SQL inserts
/// (`SolidCable::BatchedBroadcaster`).
pub struct BatchedBroadcaster {
    tx: Mutex<Option<mpsc::Sender<(String, String)>>>,
    writer: Mutex<Option<JoinHandle<()>>>,
    trimmer: Mutex<Option<JoinHandle<()>>>,
}

impl BatchedBroadcaster {
    /// Starts a new batched broadcaster thread using `config` and optional `encryptor`.
    pub fn new(config: SolidCableConfig, encryptor: Option<PayloadEncryptor>) -> Self {
        let cfg = config.normalized();
        let db_for_flush = cfg.database.clone();
        let flush: FlushFn = Arc::new(move |batch| message::broadcast_batch(db_for_flush.as_ref(), batch, encryptor.as_ref()));
        Self::from_config_with_flush(cfg, flush)
    }

    pub(crate) fn new_lazy(config: SolidCableConfig, encryptor: LazyEncryptor) -> Self {
        let cfg = config.normalized();
        let db_for_flush = cfg.database.clone();
        let flush: FlushFn = Arc::new(move |batch| {
            let enc = encryptor.get()?;
            message::broadcast_batch(db_for_flush.as_ref(), batch, enc)
        });
        Self::from_config_with_flush(cfg, flush)
    }

    fn from_config_with_flush(cfg: SolidCableConfig, flush: FlushFn) -> Self {
        let db_for_trim = cfg.database.clone();
        let retention = cfg.message_retention;
        let trim_batch_size = cfg.trim_batch_size;
        let use_skip_locked = cfg.use_skip_locked;
        let trim: TrimFn = Arc::new(move || {
            let _ = message::trim(db_for_trim.as_ref(), retention, trim_batch_size, use_skip_locked)?;
            Ok(())
        });

        let reporter: ErrorReporter = Arc::new(|err| nails::log(format!("SolidCable writer error: {err}")));
        Self::with_hooks(cfg.writer_batch_size, cfg.writer_batch_delay, cfg.autotrim, cfg.trim_batch_size, flush, trim, reporter)
    }

    /// Starts a batched broadcaster with custom flush/trim/error hooks (for tests).
    pub fn with_hooks(
        batch_size: usize,
        batch_delay: Duration,
        autotrim: bool,
        trim_batch_size: usize,
        flush: FlushFn,
        trim: TrimFn,
        on_error: ErrorReporter,
    ) -> Self {
        let batch_size = batch_size.max(1);
        let (tx, rx) = mpsc::channel::<(String, String)>();
        let (trim_tx, trim_rx) = mpsc::sync_channel::<()>(MAX_TRIM_QUEUE);

        // Background single-thread trimmer with max queue 100 and discard-on-full fallback.
        let trim_err = on_error.clone();
        let trimmer_handle = thread::Builder::new()
            .name("solid_cable_trimmer".into())
            .spawn(move || {
                while trim_rx.recv().is_ok() {
                    if let Err(err) = trim() {
                        trim_err(err);
                    }
                }
            })
            .expect("spawn solid_cable_trimmer thread");

        let writer_handle = thread::Builder::new()
            .name("solid_cable_writer".into())
            .spawn(move || {
                while let Ok(first) = rx.recv() {
                    let mut batch = Vec::with_capacity(batch_size);
                    batch.push(first);
                    let deadline = Instant::now() + batch_delay;

                    // Drain immediately available items, then wait up to `deadline`.
                    while batch.len() < batch_size {
                        match rx.try_recv() {
                            Ok(msg) => batch.push(msg),
                            Err(mpsc::TryRecvError::Disconnected) => break,
                            Err(mpsc::TryRecvError::Empty) => {
                                let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                                    break;
                                };
                                if remaining.is_zero() {
                                    break;
                                }
                                match rx.recv_timeout(remaining) {
                                    Ok(msg) => batch.push(msg),
                                    Err(_) => break,
                                }
                            }
                        }
                    }

                    match flush(&batch) {
                        Ok(()) => {
                            if autotrim {
                                for _ in 0..trim_batches(batch.len(), trim_batch_size) {
                                    // Bounded queue of 100 with discard-on-full fallback.
                                    let _ = trim_tx.try_send(());
                                }
                            }
                        }
                        Err(err) => on_error(err),
                    }
                }
                // Dropping `trim_tx` signals the trimmer to finish queued trims and exit.
                drop(trim_tx);
            })
            .expect("spawn solid_cable_writer thread");

        Self { tx: Mutex::new(Some(tx)), writer: Mutex::new(Some(writer_handle)), trimmer: Mutex::new(Some(trimmer_handle)) }
    }

    /// Enqueues `(channel, payload)` for batched persistence. Returns
    /// [`CableError::Stopped`] if the writer has already been shut down.
    pub fn broadcast(&self, channel: impl Into<String>, payload: impl Into<String>) -> Result<()> {
        let guard = self.tx.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(tx) = guard.as_ref() else {
            return Err(Error::Cable(CableError::Stopped("Solid Cable writer has stopped".into())));
        };
        tx.send((channel.into(), payload.into())).map_err(|_| Error::Cable(CableError::Stopped("Solid Cable writer has stopped".into())))
    }

    /// Closes the writer queue. When `wait` is `true`, blocks until all accepted
    /// batches and queued background trims complete; when `false`, detaches the
    /// threads and returns immediately so `Drop` will not block while they drain.
    pub fn shutdown(&self, wait: bool) {
        let _ = self.tx.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
        let writer = self.writer.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
        let trimmer = self.trimmer.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
        if !wait {
            // Dropping JoinHandles detaches the background threads cleanly without blocking.
            return;
        }
        if let Some(h) = writer {
            let _ = h.join();
        }
        if let Some(h) = trimmer {
            let _ = h.join();
        }
    }
}

impl Drop for BatchedBroadcaster {
    fn drop(&mut self) {
        self.shutdown(true);
    }
}
