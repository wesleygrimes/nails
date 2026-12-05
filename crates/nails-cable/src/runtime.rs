//! Shared internal concurrency primitives for `nails-cable` adapters:
//! channel prefixing, panic-isolated async callback dispatch, interruptible
//! sleeps, listener liveness tracking, dedicated synchronous broadcast threads,
//! and the generic command-driven `CommandListener` shared by Postgres and Redis.

#[cfg(any(feature = "postgres", feature = "redis"))]
use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

#[cfg(any(feature = "postgres", feature = "redis"))]
use nails::cable::CableError;
#[cfg(any(feature = "postgres", feature = "redis"))]
use nails::cable::backend::{MessageCallback, SubscriptionId};
use nails::cable::backend::{SubscriberMap, SuccessCallback};
#[cfg(any(feature = "postgres", feature = "redis"))]
use nails::error::{Error, Result};

/// Default timeout for synchronous pub/sub broadcast calls (Postgres/Redis).
pub const DEFAULT_BROADCAST_TIMEOUT: Duration = Duration::from_secs(10);

/// Default reconnect backoff schedule for Postgres and Redis pub/sub listeners:
/// immediate first retry (matching Rails), then exponential backoff spanning ~29s
/// so brief restarts and Redis Sentinel failovers recover without losing subscribers.
pub(crate) fn default_reconnect_attempts() -> Vec<Duration> {
    vec![
        Duration::ZERO,
        Duration::from_millis(100),
        Duration::from_millis(500),
        Duration::from_secs(1),
        Duration::from_secs(2),
        Duration::from_secs(5),
        Duration::from_secs(10),
        Duration::from_secs(10),
    ]
}

/// Returns the next reconnect delay (or `None` when `attempts` is empty, opting
/// out of retries). Once `attempt` reaches the end of the schedule, repeats the
/// final delay floored at `steady_floor` so zero-delay schedules never busy-spin.
pub(crate) fn next_reconnect_delay(attempts: &[Duration], attempt: usize, steady_floor: Duration) -> Option<Duration> {
    let last = *attempts.last()?;
    if attempt < attempts.len() { Some(attempts[attempt]) } else { Some(last.max(steady_floor)) }
}

/// Prepends `"{prefix}:"` to `channel` when `prefix` is non-empty.
pub(crate) fn prefixed(prefix: Option<&str>, channel: &str) -> String {
    match prefix {
        Some(p) if !p.is_empty() => format!("{p}:{channel}"),
        _ => channel.to_string(),
    }
}

/// Marks a listener thread as exited whenever its scope unwinds or returns.
pub(crate) struct DeadGuard(pub(crate) Arc<AtomicBool>);

impl Drop for DeadGuard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// Sleeps up to `duration`, returning `true` early if stop was signaled.
pub(crate) fn wait_interruptible(stop: &(Mutex<bool>, Condvar), duration: Duration) -> bool {
    let (lock, cv) = stop;
    let guard = lock.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if *guard {
        return true;
    }
    let (guard, _) = cv.wait_timeout(guard, duration).unwrap_or_else(std::sync::PoisonError::into_inner);
    *guard
}

enum DispatchMsg {
    Broadcast(String, String),
    OnSuccess(SuccessCallback),
}

/// Dedicated panic-isolated thread that delivers pub/sub messages and deferred
/// `on_success` callbacks off the listener/polling thread.
pub(crate) struct CallbackDispatcher {
    tx: Mutex<Option<mpsc::Sender<DispatchMsg>>>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

#[derive(Clone)]
pub(crate) struct DispatchHandle {
    tx: mpsc::Sender<DispatchMsg>,
}

impl DispatchHandle {
    pub(crate) fn broadcast(&self, channel: String, payload: String) {
        let _ = self.tx.send(DispatchMsg::Broadcast(channel, payload));
    }

    pub(crate) fn on_success(&self, cb: SuccessCallback) {
        let _ = self.tx.send(DispatchMsg::OnSuccess(cb));
    }
}

impl CallbackDispatcher {
    pub(crate) fn start(thread_name: &'static str, subscribers: Arc<SubscriberMap>) -> Self {
        let (tx, rx) = mpsc::channel::<DispatchMsg>();
        let handle = thread::Builder::new()
            .name(thread_name.into())
            .spawn(move || {
                while let Ok(msg) = rx.recv() {
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match msg {
                        DispatchMsg::Broadcast(chan, payload) => subscribers.broadcast(&chan, &payload),
                        DispatchMsg::OnSuccess(cb) => cb(),
                    }));
                }
            })
            .expect("spawn cable callback dispatcher thread");
        Self { tx: Mutex::new(Some(tx)), thread: Mutex::new(Some(handle)) }
    }

    pub(crate) fn handle(&self) -> Option<DispatchHandle> {
        self.tx.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone().map(|tx| DispatchHandle { tx })
    }

    pub(crate) fn shutdown(&self) {
        let _ = self.tx.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
        if let Some(handle) = self.thread.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() {
            let _ = handle.join();
        }
    }
}

#[cfg(any(feature = "postgres", feature = "redis"))]
struct BroadcastReq {
    channel: String,
    payload: String,
    deadline: std::time::Instant,
    reply: mpsc::Sender<Result<()>>,
}

/// Dedicated OS thread owning a persistent backend connection for synchronous
/// request-reply broadcasts (safe from both plain OS threads and Tokio runtime threads).
#[cfg(any(feature = "postgres", feature = "redis"))]
pub(crate) struct RequestBroadcaster {
    stopped_msg: &'static str,
    timeout: Duration,
    tx: Mutex<Option<mpsc::Sender<BroadcastReq>>>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

#[cfg(any(feature = "postgres", feature = "redis"))]
impl RequestBroadcaster {
    pub(crate) fn start<S, F>(thread_name: &'static str, stopped_msg: &'static str, timeout: Duration, mut state: S, mut handle_req: F) -> Self
    where
        S: Send + 'static,
        F: FnMut(&mut S, &str, &str) -> Result<()> + Send + 'static,
    {
        let (tx, rx) = mpsc::channel::<BroadcastReq>();
        let handle = thread::Builder::new()
            .name(thread_name.into())
            .spawn(move || {
                while let Ok(req) = rx.recv() {
                    if std::time::Instant::now() >= req.deadline {
                        let _ =
                            req.reply.send(Err(Error::Cable(CableError::Adapter(format!("Action Cable broadcast timed out after {}ms", timeout.as_millis())))));
                        continue;
                    }
                    let res = handle_req(&mut state, &req.channel, &req.payload);
                    let _ = req.reply.send(res);
                }
            })
            .expect("spawn cable broadcaster thread");
        Self { stopped_msg, timeout, tx: Mutex::new(Some(tx)), thread: Mutex::new(Some(handle)) }
    }

    pub(crate) fn broadcast(&self, channel: String, payload: String) -> Result<()> {
        let tx = self
            .tx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .ok_or_else(|| Error::Cable(CableError::Stopped(self.stopped_msg.into())))?;
        let (reply_tx, reply_rx) = mpsc::channel();
        let deadline = std::time::Instant::now() + self.timeout;
        tx.send(BroadcastReq { channel, payload, deadline, reply: reply_tx }).map_err(|_| Error::Cable(CableError::Stopped(self.stopped_msg.into())))?;
        match reply_rx.recv_timeout(self.timeout) {
            Ok(res) => res,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                Err(Error::Cable(CableError::Adapter(format!("Action Cable broadcast timed out after {}ms", self.timeout.as_millis()))))
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(Error::Cable(CableError::Stopped(self.stopped_msg.into()))),
        }
    }

    pub(crate) fn shutdown(&self) {
        let _ = self.tx.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
        if let Some(handle) = self.thread.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() {
            let _ = handle.join();
        }
    }
}

#[cfg(any(feature = "postgres", feature = "redis"))]
pub(crate) enum ListenerCmd {
    Subscribe(String),
    Unsubscribe(String),
    Shutdown,
}

#[cfg(any(feature = "postgres", feature = "redis"))]
#[derive(Default)]
pub(crate) struct ListenerChannels {
    active: BTreeSet<String>,
    confirmed: BTreeSet<String>,
    pending_acks: HashMap<String, Vec<(SubscriptionId, SuccessCallback)>>,
}

#[cfg(any(feature = "postgres", feature = "redis"))]
pub(crate) struct ListenerSessionCtx<'a> {
    pub(crate) channels: &'a Arc<Mutex<ListenerChannels>>,
    pub(crate) cmd_rx: &'a Arc<Mutex<mpsc::Receiver<ListenerCmd>>>,
    pub(crate) dispatch: Option<&'a DispatchHandle>,
    pub(crate) stop: &'a Arc<(Mutex<bool>, Condvar)>,
    pub(crate) reconnect_attempt: &'a mut usize,
}

#[cfg(any(feature = "postgres", feature = "redis"))]
impl ListenerSessionCtx<'_> {
    pub(crate) fn is_stopped(&self) -> bool {
        *self.stop.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn snapshot_active_channels(&self) -> Vec<String> {
        self.channels.lock().unwrap_or_else(std::sync::PoisonError::into_inner).active.iter().cloned().collect()
    }

    /// Marks `channel` as acknowledged by the backend and dispatches any
    /// pending `on_success` callbacks (works both on initial subscribe and after reconnect).
    pub(crate) fn ack_subscribed(&self, channel: &str) {
        let callbacks = {
            let mut state = self.channels.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.active.contains(channel) {
                state.confirmed.insert(channel.to_string());
            }
            state.pending_acks.remove(channel)
        };
        if let Some(cbs) = callbacks
            && let Some(d) = self.dispatch
        {
            for (_, cb) in cbs {
                d.on_success(cb);
            }
        }
    }

    /// Removes a channel whose backend `LISTEN`/`SUBSCRIBE` was refused on a healthy
    /// connection so it does not poison replay or starve other channels on reconnect.
    /// Drops any discarded pending callbacks outside the lock.
    pub(crate) fn reject_channel(&self, channel: &str, err: &Error) {
        nails::log(format!("ActionCable refused subscription to channel {channel:?}: {err}"));
        let discarded = {
            let mut state = self.channels.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            state.active.remove(channel);
            state.confirmed.remove(channel);
            state.pending_acks.remove(channel)
        };
        drop(discarded);
    }

    pub(crate) fn try_recv_cmd(&self) -> std::result::Result<ListenerCmd, mpsc::TryRecvError> {
        self.cmd_rx.lock().unwrap_or_else(std::sync::PoisonError::into_inner).try_recv()
    }
}

#[cfg(any(feature = "postgres", feature = "redis"))]
type SessionFn = Arc<dyn Fn(&mut ListenerSessionCtx<'_>) -> Result<()> + Send + Sync>;

/// Generic pub/sub listener managing subscriber registration, active channel
/// tracking, command queueing, reconnect backoff, dead-thread recovery, and
/// async callback dispatch (shared by `PostgresAdapter` and `RedisAdapter`).
#[cfg(any(feature = "postgres", feature = "redis"))]
pub(crate) struct CommandListener {
    listener_thread_name: &'static str,
    label: &'static str,
    reconnect_attempts: Vec<Duration>,
    run_session: SessionFn,
    subscribers: Arc<SubscriberMap>,
    channels: Arc<Mutex<ListenerChannels>>,
    cmd_tx: Mutex<Option<mpsc::Sender<ListenerCmd>>>,
    cmd_rx: Arc<Mutex<mpsc::Receiver<ListenerCmd>>>,
    dispatcher: CallbackDispatcher,
    stop: Arc<(Mutex<bool>, Condvar)>,
    dead: Arc<AtomicBool>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

#[cfg(any(feature = "postgres", feature = "redis"))]
impl CommandListener {
    pub(crate) fn start(
        listener_thread_name: &'static str,
        dispatch_thread_name: &'static str,
        label: &'static str,
        reconnect_attempts: Vec<Duration>,
        run_session: impl Fn(&mut ListenerSessionCtx<'_>) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        let subscribers = Arc::new(SubscriberMap::new());
        let (cmd_tx, cmd_rx) = mpsc::channel::<ListenerCmd>();
        let dispatcher = CallbackDispatcher::start(dispatch_thread_name, subscribers.clone());

        let listener = Self {
            listener_thread_name,
            label,
            reconnect_attempts,
            run_session: Arc::new(run_session),
            subscribers,
            channels: Arc::new(Mutex::new(ListenerChannels::default())),
            cmd_tx: Mutex::new(Some(cmd_tx)),
            cmd_rx: Arc::new(Mutex::new(cmd_rx)),
            dispatcher,
            stop: Arc::new((Mutex::new(false), Condvar::new())),
            dead: Arc::new(AtomicBool::new(true)),
            thread: Mutex::new(None),
        };
        listener.ensure_running();
        listener
    }

    pub(crate) fn ensure_running(&self) {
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
        let channels_bg = self.channels.clone();
        let cmd_rx_bg = self.cmd_rx.clone();
        let dispatch = self.dispatcher.handle();
        let stop_bg = self.stop.clone();
        let dead_bg = self.dead.clone();
        let attempts = self.reconnect_attempts.clone();
        let run_session = self.run_session.clone();
        let label = self.label;

        let handle = thread::Builder::new()
            .name(self.listener_thread_name.into())
            .spawn(move || {
                let _dead_guard = DeadGuard(dead_bg);
                let mut reconnect_attempt: usize = 0;

                loop {
                    if *stop_bg.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner) {
                        break;
                    }

                    let mut ctx = ListenerSessionCtx {
                        channels: &channels_bg,
                        cmd_rx: &cmd_rx_bg,
                        dispatch: dispatch.as_ref(),
                        stop: &stop_bg,
                        reconnect_attempt: &mut reconnect_attempt,
                    };
                    match run_session(&mut ctx) {
                        Ok(()) => break,
                        Err(err) => {
                            channels_bg.lock().unwrap_or_else(std::sync::PoisonError::into_inner).confirmed.clear();
                            if *stop_bg.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner) {
                                break;
                            }
                            if let Some(delay) = next_reconnect_delay(&attempts, reconnect_attempt, Duration::from_secs(1)) {
                                reconnect_attempt = reconnect_attempt.saturating_add(1);
                                if reconnect_attempt <= attempts.len() || reconnect_attempt.is_multiple_of(10) {
                                    nails::log(format!("{label} listener error: {err}. Trying to reconnect (attempt {reconnect_attempt})..."));
                                }
                                if !delay.is_zero() && wait_interruptible(&stop_bg, delay) {
                                    break;
                                }
                                continue;
                            }
                            nails::log(format!("{label} listener failed (reconnect disabled): {err}"));
                            break;
                        }
                    }
                }
            })
            .expect("spawn cable listener thread");

        *handle_guard = Some(handle);
    }

    pub(crate) fn add_subscriber(&self, channel: &str, callback: MessageCallback, on_success: Option<SuccessCallback>) -> SubscriptionId {
        let channels = self.channels.clone();
        let cmd_tx = self.cmd_tx.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
        let dispatch = self.dispatcher.handle();
        let ch_owned = channel.to_string();
        let mut on_success = on_success;
        self.subscribers.add_subscriber_hooked(channel, callback, |id, is_new| {
            let mut immediate_cb = None;
            let need_subscribe = {
                let mut state = channels.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                let was_active = state.active.contains(&ch_owned);
                let activate = is_new || !was_active;
                if activate {
                    state.active.insert(ch_owned.clone());
                    state.confirmed.remove(&ch_owned);
                }
                if let Some(cb) = on_success.take() {
                    if cmd_tx.is_some() && !state.confirmed.contains(&ch_owned) {
                        state.pending_acks.entry(ch_owned.clone()).or_default().push((id, cb));
                    } else {
                        immediate_cb = Some(cb);
                    }
                }
                activate
            };
            if need_subscribe && let Some(tx) = &cmd_tx {
                let _ = tx.send(ListenerCmd::Subscribe(ch_owned));
            }
            if let Some(cb) = immediate_cb {
                if let Some(d) = &dispatch {
                    d.on_success(cb);
                } else {
                    cb();
                }
            }
        })
    }

    pub(crate) fn remove_subscriber(&self, channel: &str, id: SubscriptionId) {
        let channels = self.channels.clone();
        let cmd_tx = self.cmd_tx.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
        // Prune this subscriber's pending confirmation even if other subscribers remain,
        // dropping discarded callbacks outside the `channels` lock.
        let mut discarded: Vec<SuccessCallback> = Vec::new();
        {
            let mut state = channels.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(list) = state.pending_acks.get_mut(channel) {
                let mut kept = Vec::with_capacity(list.len());
                for (sub_id, cb) in list.drain(..) {
                    if sub_id == id {
                        discarded.push(cb);
                    } else {
                        kept.push((sub_id, cb));
                    }
                }
                if kept.is_empty() {
                    state.pending_acks.remove(channel);
                } else {
                    *list = kept;
                }
            }
        }
        self.subscribers.remove_subscriber_with(channel, id, |ch| {
            let removed = {
                let mut state = channels.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                state.active.remove(ch);
                state.confirmed.remove(ch);
                state.pending_acks.remove(ch)
            };
            if let Some(cbs) = removed {
                discarded.extend(cbs.into_iter().map(|(_, cb)| cb));
            }
            if let Some(tx) = &cmd_tx {
                let _ = tx.send(ListenerCmd::Unsubscribe(ch.to_string()));
            }
        });
        drop(discarded);
    }

    pub(crate) fn shutdown(&self) {
        {
            let (lock, cv) = &*self.stop;
            *lock.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = true;
            cv.notify_all();
        }
        if let Some(tx) = self.cmd_tx.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() {
            let _ = tx.send(ListenerCmd::Shutdown);
        }
        if let Some(handle) = self.thread.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() {
            let _ = handle.join();
        }
        self.dispatcher.shutdown();
    }
}

#[cfg(all(test, any(feature = "postgres", feature = "redis")))]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn command_listener_preserves_on_success_across_failed_subscribe_and_reconnect() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_bg = attempts.clone();

        let listener = CommandListener::start("test_listener", "test_dispatch", "Test", vec![Duration::from_millis(5)], move |ctx| {
            let n = attempts_bg.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                // Consume the Subscribe command and fail BEFORE acknowledging it.
                loop {
                    if ctx.is_stopped() {
                        return Ok(());
                    }
                    match ctx.try_recv_cmd() {
                        Ok(ListenerCmd::Subscribe(_)) => return Err(Error::Other("transient backend error".into())),
                        Ok(ListenerCmd::Shutdown) => return Ok(()),
                        _ => thread::sleep(Duration::from_millis(2)),
                    }
                }
            }
            // Reconnect session restores active channels and acknowledges pending callbacks.
            for ch in ctx.snapshot_active_channels() {
                ctx.ack_subscribed(&ch);
            }
            while !ctx.is_stopped() {
                if matches!(ctx.try_recv_cmd(), Ok(ListenerCmd::Shutdown)) {
                    break;
                }
                thread::sleep(Duration::from_millis(5));
            }
            Ok(())
        });

        let (tx, rx) = mpsc::channel();
        listener.add_subscriber(
            "room:1",
            Arc::new(|_| {}),
            Some(Box::new(move || {
                let _ = tx.send(());
            })),
        );
        rx.recv_timeout(Duration::from_secs(2)).expect("on_success must fire after reconnect restores channel");
        listener.shutdown();
    }

    #[test]
    fn second_subscriber_waits_until_backend_acknowledges_and_cancelled_waiter_is_pruned() {
        let (gate_tx, gate_rx) = mpsc::channel::<()>();
        let gate_rx = Arc::new(Mutex::new(gate_rx));
        let listener = CommandListener::start("test_wait_listener", "test_wait_dispatch", "Test", vec![], move |ctx| {
            loop {
                if ctx.is_stopped() {
                    return Ok(());
                }
                match ctx.try_recv_cmd() {
                    Ok(ListenerCmd::Subscribe(ch)) => {
                        // Hold ack until test releases the gate.
                        let _ = gate_rx.lock().unwrap().recv_timeout(Duration::from_secs(2));
                        ctx.ack_subscribed(&ch);
                    }
                    Ok(ListenerCmd::Shutdown) => return Ok(()),
                    _ => thread::sleep(Duration::from_millis(2)),
                }
            }
        });

        let (tx1, rx1) = mpsc::channel();
        let (tx2, rx2) = mpsc::channel();
        let (tx3, rx3) = mpsc::channel();
        let _s1 = listener.add_subscriber(
            "chat:1",
            Arc::new(|_| {}),
            Some(Box::new(move || {
                let _ = tx1.send(());
            })),
        );
        let _s2 = listener.add_subscriber(
            "chat:1",
            Arc::new(|_| {}),
            Some(Box::new(move || {
                let _ = tx2.send(());
            })),
        );
        let s3 = listener.add_subscriber(
            "chat:1",
            Arc::new(|_| {}),
            Some(Box::new(move || {
                let _ = tx3.send(());
            })),
        );
        listener.remove_subscriber("chat:1", s3);

        // Neither subscriber should be confirmed before the backend acknowledges.
        assert!(rx1.recv_timeout(Duration::from_millis(40)).is_err());
        assert!(rx2.recv_timeout(Duration::from_millis(40)).is_err());

        gate_tx.send(()).unwrap();
        rx1.recv_timeout(Duration::from_secs(2)).expect("first subscriber confirmed");
        rx2.recv_timeout(Duration::from_secs(2)).expect("second subscriber confirmed");
        assert!(rx3.recv_timeout(Duration::from_millis(50)).is_err(), "removed waiter must not fire");

        // Subsequent subscriber after channel is confirmed fires immediately.
        let (tx4, rx4) = mpsc::channel();
        let _s4 = listener.add_subscriber(
            "chat:1",
            Arc::new(|_| {}),
            Some(Box::new(move || {
                let _ = tx4.send(());
            })),
        );
        rx4.recv_timeout(Duration::from_secs(2)).expect("already-confirmed channel confirms immediately");

        listener.shutdown();
    }

    #[test]
    fn next_reconnect_delay_clamps_with_steady_floor_and_respects_empty_opt_out() {
        assert_eq!(next_reconnect_delay(&[], 0, Duration::from_secs(1)), None);
        assert_eq!(next_reconnect_delay(&[Duration::ZERO], 0, Duration::from_secs(1)), Some(Duration::ZERO));
        assert_eq!(next_reconnect_delay(&[Duration::ZERO], 1, Duration::from_secs(1)), Some(Duration::from_secs(1)));
        assert_eq!(next_reconnect_delay(&[Duration::from_millis(50), Duration::from_secs(5)], 99, Duration::from_secs(1)), Some(Duration::from_secs(5)));
    }

    #[test]
    fn request_broadcaster_skips_expired_queued_requests() {
        let (gate_tx, gate_rx) = mpsc::channel::<()>();
        let executed = Arc::new(Mutex::new(Vec::<String>::new()));
        let exec_bg = executed.clone();

        let broadcaster = Arc::new(RequestBroadcaster::start("test_rb", "stopped", Duration::from_millis(40), gate_rx, move |rx, ch, payload| {
            if payload == "block" {
                let _ = rx.recv_timeout(Duration::from_secs(2));
            }
            exec_bg.lock().unwrap().push(format!("{ch}:{payload}"));
            Ok(())
        }));

        // Block the worker with the first request.
        let b1 = broadcaster.clone();
        let t1 = thread::spawn(move || b1.broadcast("c".into(), "block".into()));
        thread::sleep(Duration::from_millis(10));

        // Second request times out while queued behind the blocked first request.
        let err = broadcaster.broadcast("c".into(), "stale".into()).unwrap_err().to_string();
        assert!(err.contains("timed out"), "unexpected error: {err}");

        // Release the worker; `stale` must be skipped rather than published late.
        gate_tx.send(()).unwrap();
        let _ = t1.join();
        broadcaster.broadcast("c".into(), "fresh".into()).unwrap();
        broadcaster.shutdown();

        let seen = executed.lock().unwrap().clone();
        assert!(seen.contains(&"c:block".to_string()));
        assert!(seen.contains(&"c:fresh".to_string()));
        assert!(!seen.contains(&"c:stale".to_string()), "expired request must not execute late: {seen:?}");
    }
}
