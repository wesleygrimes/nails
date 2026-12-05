//! Solid Cable [`SubscriptionAdapter`] (`ActionCable::SubscriptionAdapter::SolidCable`)
//! with polling listener, per-channel high-water tracking, reconnect retries,
//! channel prefixing, and batched or inline broadcasting.

use std::any::Any;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};

use nails::cable::backend::{MessageCallback, SubscriberMap, SubscriptionAdapter, SubscriptionId, SuccessCallback};
use nails::error::{Error, Result};

use crate::broadcaster::BatchedBroadcaster;
use crate::config::SolidCableConfig;
use crate::encryption::LazyEncryptor;
use crate::message::{self, BroadcastRow};
use crate::runtime::{CallbackDispatcher, DeadGuard, prefixed, wait_interruptible};
use crate::trimming::trim_batches;

/// Database-backed Action Cable subscription adapter (`SolidCable`).
///
/// Stores broadcasts in `solid_cable_messages` (SQLite or PostgreSQL) and runs
/// a lightweight polling listener thread to fan messages out to local subscribers.
pub struct SolidCableAdapter {
    config: SolidCableConfig,
    encryptor: LazyEncryptor,
    broadcaster: Mutex<Option<Arc<BatchedBroadcaster>>>,
    listener: Mutex<Option<Arc<Listener>>>,
}

impl SolidCableAdapter {
    pub fn new(config: SolidCableConfig) -> Result<Self> {
        let config = config.normalized();
        let encryptor = LazyEncryptor::new(config.encrypt, config.encryption_key);
        Ok(Self { config, encryptor, broadcaster: Mutex::new(None), listener: Mutex::new(None) })
    }

    pub fn config(&self) -> &SolidCableConfig {
        &self.config
    }

    fn prefixed(&self, channel: &str) -> String {
        prefixed(self.config.channel_prefix.as_deref(), channel)
    }

    fn get_or_start_broadcaster(&self) -> Arc<BatchedBroadcaster> {
        let mut guard = self.broadcaster.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.get_or_insert_with(|| Arc::new(BatchedBroadcaster::new_lazy(self.config.clone(), self.encryptor.clone()))).clone()
    }

    fn get_or_start_listener(&self) -> Arc<Listener> {
        let mut guard = self.listener.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let listener = guard.get_or_insert_with(|| Arc::new(Listener::start(self.config.clone(), self.encryptor.clone()))).clone();
        drop(guard);
        listener.ensure_running();
        listener
    }

    /// Shuts down the broadcaster (waiting for pending batches to flush) and
    /// stops the polling listener thread.
    pub fn shutdown_and_wait(&self) {
        if let Some(b) = self.broadcaster.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() {
            b.shutdown(true);
        }
        if let Some(l) = self.listener.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() {
            l.shutdown();
        }
    }
}

impl SubscriptionAdapter for SolidCableAdapter {
    fn name(&self) -> &'static str {
        "solid_cable"
    }

    fn broadcast(&self, channel: &str, payload: &str) -> Result<()> {
        let channel = self.prefixed(channel);
        if self.config.inline_broadcasts {
            let enc = self.encryptor.get()?;
            message::broadcast(self.config.database.as_ref(), &channel, payload, enc)?;
            if self.config.autotrim {
                let batches = trim_batches(1, self.config.trim_batch_size);
                for _ in 0..batches {
                    let _ =
                        message::trim(self.config.database.as_ref(), self.config.message_retention, self.config.trim_batch_size, self.config.use_skip_locked)?;
                }
            }
            Ok(())
        } else {
            self.get_or_start_broadcaster().broadcast(channel, payload)
        }
    }

    fn subscribe(&self, channel: &str, callback: MessageCallback, on_success: Option<SuccessCallback>) -> SubscriptionId {
        let channel = self.prefixed(channel);
        self.get_or_start_listener().add_subscriber(&channel, callback, on_success)
    }

    fn unsubscribe(&self, channel: &str, id: SubscriptionId) {
        let channel = self.prefixed(channel);
        if let Some(listener) = self.listener.lock().unwrap_or_else(std::sync::PoisonError::into_inner).as_ref().cloned() {
            listener.remove_subscriber(&channel, id);
        }
    }

    fn shutdown(&self) {
        self.shutdown_and_wait();
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl Drop for SolidCableAdapter {
    fn drop(&mut self) {
        self.shutdown_and_wait();
    }
}

// ---------------------------------------------------------------------------
// Polling Listener (`ActionCable::SubscriptionAdapter::SolidCable::Listener`)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct PolledChannels {
    /// Maps `channel_hash -> Some(last_seen_id)` once initialized, or `None` if
    /// the initial `last_message_id` query failed and awaits listener recovery.
    watermarks: HashMap<i64, Option<i64>>,
    /// Deferred `on_success` callbacks waiting for a `None` watermark to initialize.
    pending_acks: HashMap<i64, Vec<(SubscriptionId, SuccessCallback)>>,
}

struct Listener {
    subscribers: Arc<SubscriberMap>,
    channels: Arc<Mutex<PolledChannels>>,
    stop: Arc<(Mutex<bool>, Condvar)>,
    dead: Arc<AtomicBool>,
    config: SolidCableConfig,
    encryptor: LazyEncryptor,
    dispatcher: CallbackDispatcher,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl Listener {
    fn start(config: SolidCableConfig, encryptor: LazyEncryptor) -> Self {
        let subscribers = Arc::new(SubscriberMap::new());
        let dispatcher = CallbackDispatcher::start("solid_cable_dispatch", subscribers.clone());

        let listener = Self {
            subscribers,
            channels: Arc::new(Mutex::new(PolledChannels::default())),
            stop: Arc::new((Mutex::new(false), Condvar::new())),
            dead: Arc::new(AtomicBool::new(true)),
            config,
            encryptor,
            dispatcher,
            thread: Mutex::new(None),
        };
        listener.ensure_running();
        listener
    }

    /// Spawns (or restarts) the polling thread if it exited after exhausting
    /// reconnect retries, preserving all registered subscribers and channel
    /// high-water marks.
    fn ensure_running(&self) {
        if !self.dead.load(Ordering::Acquire) {
            return;
        }
        let mut handle_guard = self.thread.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if *self.stop.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner) {
            return;
        }
        if !self.dead.load(Ordering::Acquire) && handle_guard.is_some() {
            return;
        }
        if let Some(old) = handle_guard.take() {
            let _ = old.join();
        }

        self.dead.store(false, Ordering::Release);
        let dispatch = self.dispatcher.handle();
        let chans_bg = self.channels.clone();
        let stop_bg = self.stop.clone();
        let dead_bg = self.dead.clone();
        let cfg_bg = self.config.clone();
        let enc_bg = self.encryptor.clone();

        let handle = thread::Builder::new()
            .name("solid_cable_listener".into())
            .spawn(move || {
                let _dead_guard = DeadGuard(dead_bg);
                let mut reconnect_attempt: usize = 0;

                loop {
                    if *stop_bg.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner) {
                        break;
                    }

                    let has_channels = !chans_bg.lock().unwrap_or_else(std::sync::PoisonError::into_inner).watermarks.is_empty();
                    if has_channels {
                        match poll_once(cfg_bg.database.as_ref(), &enc_bg, &chans_bg, dispatch.as_ref()) {
                            Ok(()) => {
                                reconnect_attempt = 0;
                            }
                            Err(err) => {
                                let steady_floor = cfg_bg.polling_interval.max(std::time::Duration::from_millis(100));
                                if is_retryable_db_error(&err)
                                    && let Some(delay) = crate::runtime::next_reconnect_delay(&cfg_bg.reconnect_attempts, reconnect_attempt, steady_floor)
                                {
                                    reconnect_attempt = reconnect_attempt.saturating_add(1);
                                    if reconnect_attempt <= cfg_bg.reconnect_attempts.len() || reconnect_attempt.is_multiple_of(10) {
                                        nails::log(format!("SolidCable listener error: {err}. Retrying (attempt {reconnect_attempt})..."));
                                    }
                                    if !delay.is_zero() && wait_interruptible(&stop_bg, delay) {
                                        break;
                                    }
                                    continue;
                                }
                                nails::log(format!("SolidCable listener error: {err}"));
                                if is_retryable_db_error(&err) {
                                    break;
                                }
                            }
                        }
                    }

                    if wait_interruptible(&stop_bg, cfg_bg.polling_interval) {
                        break;
                    }
                }
            })
            .expect("spawn solid_cable_listener thread");

        *handle_guard = Some(handle);
    }

    fn add_subscriber(&self, channel: &str, callback: MessageCallback, on_success: Option<SuccessCallback>) -> SubscriptionId {
        let hash = message::channel_hash_for(channel);
        // Query initial watermark OUTSIDE both `SubscriberMap` and `PolledChannels` locks
        // so slow DB I/O never stalls broadcasts or other channel registrations.
        // If the DB errors, store `None` (never `0`) so the listener initializes it on recovery.
        let already_initialized = self.channels.lock().unwrap_or_else(std::sync::PoisonError::into_inner).watermarks.get(&hash).is_some_and(Option::is_some);
        let queried_watermark = if already_initialized { None } else { message::last_message_id(self.config.database.as_ref()).ok() };

        let channels = self.channels.clone();
        let mut on_success = on_success;
        let mut ready_cbs: Vec<SuccessCallback> = Vec::new();
        let id = self.subscribers.add_subscriber_hooked(channel, callback, |sub_id, is_new| {
            let mut state = channels.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut became_initialized = false;
            if is_new {
                state.watermarks.insert(hash, queried_watermark);
            } else if let Some(wm) = queried_watermark
                && state.watermarks.get(&hash).is_some_and(Option::is_none)
            {
                state.watermarks.insert(hash, Some(wm));
                became_initialized = true;
            }
            if became_initialized && let Some(cbs) = state.pending_acks.remove(&hash) {
                ready_cbs.extend(cbs.into_iter().map(|(_, cb)| cb));
            }
            let initialized = state.watermarks.get(&hash).is_some_and(Option::is_some);
            if let Some(cb) = on_success.take() {
                if initialized {
                    ready_cbs.push(cb);
                } else {
                    state.pending_acks.entry(hash).or_default().push((sub_id, cb));
                }
            }
        });
        for cb in ready_cbs {
            cb();
        }
        id
    }

    fn remove_subscriber(&self, channel: &str, id: SubscriptionId) {
        let hash = message::channel_hash_for(channel);
        // Drop pruned callbacks outside the lock so callbacks never run under `channels`.
        let mut pruned: Vec<SuccessCallback> = Vec::new();
        {
            let mut state = self.channels.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(list) = state.pending_acks.get_mut(&hash) {
                let mut kept = Vec::with_capacity(list.len());
                for (sub_id, cb) in list.drain(..) {
                    if sub_id == id {
                        pruned.push(cb);
                    } else {
                        kept.push((sub_id, cb));
                    }
                }
                if kept.is_empty() {
                    state.pending_acks.remove(&hash);
                } else {
                    *list = kept;
                }
            }
        }
        let channels = self.channels.clone();
        self.subscribers.remove_subscriber_with(channel, id, |ch| {
            let h = message::channel_hash_for(ch);
            let mut state = channels.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            state.watermarks.remove(&h);
            if let Some(cbs) = state.pending_acks.remove(&h) {
                pruned.extend(cbs.into_iter().map(|(_, cb)| cb));
            }
        });
        drop(pruned);
    }

    fn shutdown(&self) {
        {
            let (lock, cv) = &*self.stop;
            *lock.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = true;
            cv.notify_all();
        }
        if let Some(handle) = self.thread.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() {
            let _ = handle.join();
        }
        self.dispatcher.shutdown();
    }
}

fn initialize_pending_watermarks(
    db: Option<&nails::db::Config>,
    channels: &Arc<Mutex<PolledChannels>>,
    dispatch: Option<&crate::runtime::DispatchHandle>,
) -> Result<()> {
    let pending_hashes: Vec<i64> = {
        let state = channels.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.watermarks.iter().filter_map(|(&h, wm)| wm.is_none().then_some(h)).collect()
    };
    if pending_hashes.is_empty() {
        return Ok(());
    }
    let current_max = message::last_message_id(db)?;
    let mut ready_cbs: Vec<SuccessCallback> = Vec::new();
    {
        let mut state = channels.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        for h in pending_hashes {
            if let Some(slot) = state.watermarks.get_mut(&h)
                && slot.is_none()
            {
                *slot = Some(current_max);
            }
            if let Some(cbs) = state.pending_acks.remove(&h) {
                ready_cbs.extend(cbs.into_iter().map(|(_, cb)| cb));
            }
        }
    }
    for cb in ready_cbs {
        if let Some(d) = dispatch {
            d.on_success(cb);
        } else {
            cb();
        }
    }
    Ok(())
}

fn poll_once(
    db: Option<&nails::db::Config>,
    encryptor: &LazyEncryptor,
    channels: &Arc<Mutex<PolledChannels>>,
    dispatch: Option<&crate::runtime::DispatchHandle>,
) -> Result<()> {
    poll_once_with_chunk_hook(db, encryptor, channels, dispatch, message::SELECT_HASH_CHUNK_SIZE, |_| {})
}

/// Polls subscribed channels in independent chunks of `chunk_size`, computing each
/// chunk's `query_since` from its own watermarks and advancing only that chunk's
/// watermarks to that chunk's `max_seen_id`. This prevents a concurrent write
/// between chunk queries from advancing an earlier chunk's watermark past unseen rows.
fn poll_once_with_chunk_hook(
    db: Option<&nails::db::Config>,
    encryptor: &LazyEncryptor,
    channels: &Arc<Mutex<PolledChannels>>,
    dispatch: Option<&crate::runtime::DispatchHandle>,
    chunk_size: usize,
    mut after_chunk: impl FnMut(usize),
) -> Result<()> {
    initialize_pending_watermarks(db, channels, dispatch)?;
    let enc = encryptor.get()?;

    let mut initialized: Vec<(i64, i64)> = {
        let state = channels.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.watermarks.iter().filter_map(|(&h, wm)| wm.map(|id| (h, id))).collect()
    };
    if initialized.is_empty() {
        return Ok(());
    }
    initialized.sort_unstable_by_key(|&(h, _)| h);

    for (chunk_idx, chunk) in initialized.chunks(chunk_size.max(1)).enumerate() {
        let chunk_keys: Vec<i64> = chunk.iter().map(|&(h, _)| h).collect();
        let chunk_since: i64 = chunk.iter().map(|&(_, wm)| wm).min().unwrap_or(0);
        let rows = message::broadcastable_tolerant(db, &chunk_keys, chunk_since, enc)?;
        let mut chunk_max_id = chunk_since;
        for row in rows {
            match row {
                BroadcastRow::Message(msg) => {
                    chunk_max_id = chunk_max_id.max(msg.id);
                    let should_deliver = {
                        let mut state = channels.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                        if let Some(Some(channel_last_id)) = state.watermarks.get_mut(&msg.channel_hash) {
                            if *channel_last_id >= msg.id {
                                false
                            } else {
                                *channel_last_id = msg.id;
                                true
                            }
                        } else {
                            false
                        }
                    };
                    if should_deliver && let Some(d) = dispatch {
                        d.broadcast(msg.channel, msg.payload);
                    }
                }
                BroadcastRow::DecodeError { id, error } => {
                    chunk_max_id = chunk_max_id.max(id);
                    nails::log(format!("SolidCable failed to decode message {id}: {error}"));
                }
            }
        }
        if chunk_max_id > chunk_since {
            let mut state = channels.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            for key in &chunk_keys {
                if let Some(Some(wm)) = state.watermarks.get_mut(key) {
                    *wm = (*wm).max(chunk_max_id);
                }
            }
        }
        after_chunk(chunk_idx);
    }
    Ok(())
}

fn is_retryable_db_error(err: &Error) -> bool {
    matches!(err, Error::Database(_))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    #[test]
    fn poll_once_does_not_skip_channel_subscribed_between_chunks_or_concurrent_writes() {
        let dir = tempfile::tempdir().unwrap();
        let db = nails::db::Config::Sqlite(dir.path().join("cursor.sqlite3"));
        crate::schema::ensure_table(Some(&db)).unwrap();

        let hash_a = message::channel_hash_for("chan_a");
        let hash_b = message::channel_hash_for("chan_b");
        // Ensure deterministic chunk ordering: `first_chan` is in chunk 0, `second_chan` is in chunk 1.
        let (first_chan, second_chan) = if hash_a < hash_b { ("chan_a", "chan_b") } else { ("chan_b", "chan_a") };
        let channels = Arc::new(Mutex::new(PolledChannels {
            watermarks: HashMap::from([(message::channel_hash_for(first_chan), Some(0)), (message::channel_hash_for(second_chan), Some(0))]),
            pending_acks: HashMap::new(),
        }));
        let enc = LazyEncryptor::new(false, None);

        let subs = Arc::new(SubscriberMap::new());
        let (tx, rx) = mpsc::channel();
        let tx_first = tx.clone();
        subs.add_subscriber(
            first_chan,
            Arc::new(move |m| {
                let _ = tx_first.send((first_chan, m.to_string()));
            }),
            None,
        );
        subs.add_subscriber(
            second_chan,
            Arc::new(move |m| {
                let _ = tx.send((second_chan, m.to_string()));
            }),
            None,
        );
        let dispatcher = CallbackDispatcher::start("test_cursor_dispatch", subs);
        let dispatch = dispatcher.handle();

        // Simulate concurrent writes interleaved AFTER chunk 0 finishes querying and BEFORE chunk 1 queries:
        // chunk 0 misses msg 1 for `first_chan`, chunk 1 returns msg 2 for `second_chan`.
        let db_hook = db.clone();
        poll_once_with_chunk_hook(Some(&db), &enc, &channels, dispatch.as_ref(), 1, move |chunk_idx| {
            if chunk_idx == 0 {
                message::broadcast_batch(Some(&db_hook), &[(first_chan.into(), "msg_first_1".into()), (second_chan.into(), "msg_second_2".into())], None)
                    .unwrap();
            }
        })
        .unwrap();

        assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), (second_chan, "msg_second_2".to_string()));

        // Next poll MUST still deliver `msg_first_1` (chunk 1's ID 2 must NOT have advanced chunk 0's watermark)
        // and MUST NOT duplicate `msg_second_2`.
        poll_once_with_chunk_hook(Some(&db), &enc, &channels, dispatch.as_ref(), 1, |_| {}).unwrap();
        assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), (first_chan, "msg_first_1".to_string()));
        assert!(rx.recv_timeout(Duration::from_millis(50)).is_err(), "second_chan message must not be delivered twice");

        drop(dispatch);
        dispatcher.shutdown();
    }

    #[test]
    fn pending_watermark_recovers_without_replaying_retained_history() {
        let dir = tempfile::tempdir().unwrap();
        let db = nails::db::Config::Sqlite(dir.path().join("recover.sqlite3"));
        crate::schema::ensure_table(Some(&db)).unwrap();

        // Pre-existing retained history written before subscription.
        message::broadcast(Some(&db), "history_room", r#"{"old":1}"#, None).unwrap();

        let hash = message::channel_hash_for("history_room");
        let (ack_tx, ack_rx) = mpsc::channel();
        let channels = Arc::new(Mutex::new(PolledChannels {
            watermarks: HashMap::from([(hash, None)]),
            pending_acks: HashMap::from([(
                hash,
                vec![(
                    SubscriptionId::next(),
                    Box::new(move || {
                        let _ = ack_tx.send(());
                    }) as SuccessCallback,
                )],
            )]),
        }));
        let enc = LazyEncryptor::new(false, None);
        let subs = Arc::new(SubscriberMap::new());
        let (msg_tx, msg_rx) = mpsc::channel();
        subs.add_subscriber(
            "history_room",
            Arc::new(move |m| {
                let _ = msg_tx.send(m.to_string());
            }),
            None,
        );
        let dispatcher = CallbackDispatcher::start("test_recover_dispatch", subs);
        let dispatch = dispatcher.handle();

        // Recovery initializes watermark to current DB max (1), fires pending ack, and does NOT replay old history.
        poll_once(Some(&db), &enc, &channels, dispatch.as_ref()).unwrap();
        ack_rx.recv_timeout(Duration::from_secs(2)).expect("pending ack should fire on recovery");
        assert!(msg_rx.recv_timeout(Duration::from_millis(50)).is_err(), "pre-existing history must not be replayed");

        // Subsequent new broadcast IS delivered.
        message::broadcast(Some(&db), "history_room", r#"{"new":2}"#, None).unwrap();
        poll_once(Some(&db), &enc, &channels, dispatch.as_ref()).unwrap();
        assert_eq!(msg_rx.recv_timeout(Duration::from_secs(2)).unwrap(), r#"{"new":2}"#);

        drop(dispatch);
        dispatcher.shutdown();
    }

    #[test]
    fn second_subscriber_initializing_watermark_flushes_first_subscribers_pending_ack() {
        let dir = tempfile::tempdir().unwrap();
        let db = nails::db::Config::Sqlite(dir.path().join("second_sub.sqlite3"));
        crate::schema::ensure_table(Some(&db)).unwrap();

        let mut cfg = SolidCableConfig::new();
        cfg.database(db).polling_interval(Duration::from_secs(60)).autotrim(false);
        let listener = Listener::start(cfg, LazyEncryptor::new(false, None));

        // Seed subscriber A with a failed (`None`) watermark and a pending ack, as if the DB had a transient error.
        let hash = message::channel_hash_for("recover_room");
        let (ack_a_tx, ack_a_rx) = mpsc::channel();
        let sub_a = listener.subscribers.add_subscriber("recover_room", Arc::new(|_| {}), None);
        {
            let mut state = listener.channels.lock().unwrap();
            state.watermarks.insert(hash, None);
            state.pending_acks.insert(
                hash,
                vec![(
                    sub_a,
                    Box::new(move || {
                        let _ = ack_a_tx.send(());
                    }),
                )],
            );
        }

        // Subscriber B joins after the DB recovers and initializes the watermark before the polling thread runs.
        let (ack_b_tx, ack_b_rx) = mpsc::channel();
        let sub_b = listener.add_subscriber(
            "recover_room",
            Arc::new(|_| {}),
            Some(Box::new(move || {
                let _ = ack_b_tx.send(());
            })),
        );

        ack_a_rx.recv_timeout(Duration::from_secs(1)).expect("subscriber A's pending ack must be flushed when subscriber B initializes the watermark");
        ack_b_rx.recv_timeout(Duration::from_secs(1)).expect("subscriber B's ack must also fire");

        listener.remove_subscriber("recover_room", sub_a);
        listener.remove_subscriber("recover_room", sub_b);
        listener.shutdown();
    }
}
