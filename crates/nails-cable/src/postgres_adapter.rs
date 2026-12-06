//! Native PostgreSQL `LISTEN`/`NOTIFY` [`nails::cable::SubscriptionAdapter`]
//! (`ActionCable::SubscriptionAdapter::PostgreSQL`).
//!
//! Uses a dedicated PostgreSQL connection for `LISTEN` + notification polling
//! (never pinning a request thread's connection), `SELECT pg_notify($1, $2)`
//! for broadcasts, 63-byte `NAMEDATALEN` SHA-1 hashing, `SET application_name`,
//! async callback dispatch, and automatic reconnect + `LISTEN` resubscription.

use std::time::Duration;

use nails::db::Config as DbConfig;
use sha1::{Digest, Sha1};

/// Maximum PostgreSQL identifier length (`NAMEDATALEN - 1`).
const PG_MAX_IDENTIFIER_BYTES: usize = 63;

/// PostgreSQL's maximum valid `NOTIFY` payload length in bytes (`NOTIFY_PAYLOAD_MAX_LENGTH - 1`;
/// PostgreSQL's `async.c` rejects payloads with `strlen(payload) >= 8000`).
pub const MAX_NOTIFY_PAYLOAD_BYTES: usize = 7999;

/// Computes the PostgreSQL `LISTEN`/`NOTIFY` channel identifier for `channel`,
/// matching `ActionCable::SubscriptionAdapter::PostgreSQL#channel_identifier`.
///
/// PostgreSQL silently truncates identifiers past 63 **bytes** (not chars).
/// Any channel name exceeding 63 UTF-8 bytes is hashed with SHA-1 (40 lowercase
/// hex characters) so `LISTEN` and `NOTIFY` always agree.
pub fn postgres_channel_identifier(channel: &str) -> String {
    if channel.len() > PG_MAX_IDENTIFIER_BYTES { hex::encode(Sha1::digest(channel.as_bytes())) } else { channel.to_string() }
}

/// Configuration for [`PostgresAdapter`] (`adapter: postgresql` in `config/cable.yml`).
#[derive(Clone, Debug)]
pub struct PostgresCableConfig {
    /// Dedicated PostgreSQL database config, or `None` to use Nails' primary
    /// configured PostgreSQL database (`DATABASE_URL` / `config/database.yml`).
    pub database: Option<DbConfig>,
    /// Optional prefix prepended to channel names when using `PostgresAdapter`
    /// standalone (cleared when wrapped by `CableServer`'s `ChannelPrefixAdapter`).
    pub channel_prefix: Option<String>,
    /// PostgreSQL `application_name` set on the listener connection
    /// (defaults to `ActionCable-PID-<pid>`).
    pub application_name: Option<String>,
    /// Delay schedule between listener reconnect attempts after a dropped PG connection.
    pub reconnect_attempts: Vec<Duration>,
    /// Maximum time to wait for a synchronous `pg_notify` broadcast before failing.
    pub broadcast_timeout: Duration,
}

impl Default for PostgresCableConfig {
    fn default() -> Self {
        Self {
            database: None,
            channel_prefix: None,
            application_name: None,
            reconnect_attempts: crate::runtime::default_reconnect_attempts(),
            broadcast_timeout: crate::runtime::DEFAULT_BROADCAST_TIMEOUT,
        }
    }
}

impl PostgresCableConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn database(&mut self, db: DbConfig) -> &mut Self {
        self.database = Some(db);
        self
    }

    pub fn channel_prefix(&mut self, prefix: impl Into<String>) -> &mut Self {
        self.channel_prefix = Some(prefix.into());
        self
    }

    pub fn application_name(&mut self, name: impl Into<String>) -> &mut Self {
        self.application_name = Some(name.into());
        self
    }

    pub fn reconnect_attempts(&mut self, delays: Vec<Duration>) -> &mut Self {
        self.reconnect_attempts = delays;
        self
    }

    pub fn broadcast_timeout(&mut self, timeout: Duration) -> &mut Self {
        self.broadcast_timeout = timeout;
        self
    }

    pub fn effective_application_name(&self) -> String {
        self.application_name.clone().unwrap_or_else(|| format!("ActionCable-PID-{}", std::process::id()))
    }
}

#[cfg(feature = "postgres")]
mod live {
    use std::any::Any;
    use std::sync::{Arc, Condvar, Mutex, mpsc};
    use std::time::{Duration, Instant};

    use nails::cable::CableError;
    use nails::cable::backend::{MessageCallback, SubscriptionAdapter, SubscriptionId, SuccessCallback};
    use nails::db::{Config as DbConfig, Connection, Dialect, ToValue};
    use nails::error::{Error, Result};

    use super::{MAX_NOTIFY_PAYLOAD_BYTES, PostgresCableConfig, postgres_channel_identifier};
    use crate::runtime::{CommandListener, ListenerCmd, ListenerSessionCtx, RequestBroadcaster, prefixed};

    const NOTIFY_POLL_TIMEOUT: Duration = Duration::from_millis(50);

    fn quote_pg_ident(ident: &str) -> String {
        format!("\"{}\"", ident.replace('"', "\"\""))
    }

    fn quote_pg_literal(val: &str) -> String {
        format!("'{}'", val.replace('\'', "''"))
    }

    fn resolve_pg_config(explicit: Option<&DbConfig>) -> Result<DbConfig> {
        let cfg = explicit.cloned().or_else(|| nails::record::database_config().cloned()).ok_or_else(|| {
            Error::Cable(CableError::Configuration(
                "PostgreSQL Action Cable adapter requires a PostgreSQL database (set `url:` / `connects_to:` in config/cable.yml or configure PostgreSQL in config/database.yml)".into(),
            ))
        })?;
        match &cfg {
            DbConfig::Postgres(_) => Ok(cfg),
            DbConfig::Sqlite(_) => {
                Err(Error::Cable(CableError::Adapter("The database must be PostgreSQL in order to use the PostgreSQL Action Cable adapter".into())))
            }
        }
    }

    pub(super) fn with_pg_connect_timeout(db: &DbConfig, timeout: Duration) -> DbConfig {
        let DbConfig::Postgres(conninfo) = db else {
            return db.clone();
        };
        let secs = timeout.as_secs().max(1);
        if conninfo.starts_with("postgres://") || conninfo.starts_with("postgresql://") {
            if let Ok(mut parsed) = url::Url::parse(conninfo) {
                if !parsed.query_pairs().any(|(k, _)| k == "connect_timeout") {
                    parsed.query_pairs_mut().append_pair("connect_timeout", &secs.to_string());
                }
                return DbConfig::Postgres(parsed.into());
            }
        } else if !conninfo.split_whitespace().any(|tok| tok.starts_with("connect_timeout=")) {
            return DbConfig::Postgres(format!("{conninfo} connect_timeout={secs}"));
        }
        db.clone()
    }

    /// Opens a PostgreSQL connection with a hard wall-clock deadline covering the
    /// entire TCP + SSL + startup handshake (working around `tokio-postgres`'s
    /// `connect_timeout` only bounding TCP connect, not stalled SSL negotiation).
    /// Also checks `stop` periodically so listener shutdown never hangs on a stalled peer.
    fn open_pg_connection_bounded(db_cfg: &DbConfig, timeout: Duration, stop: Option<&Arc<(Mutex<bool>, Condvar)>>) -> Result<Connection> {
        let cfg = with_pg_connect_timeout(db_cfg, timeout);
        let (tx, rx) = mpsc::channel();
        let handle = std::thread::Builder::new()
            .name("pg_cable_connect".into())
            .spawn(move || {
                let _ = tx.send(Connection::open(&cfg));
            })
            .map_err(|e| Error::Cable(CableError::Adapter(format!("failed to spawn PostgreSQL connect thread: {e}"))))?;

        let deadline = Instant::now() + timeout;
        loop {
            if let Some(s) = stop
                && *s.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
            {
                return Err(Error::Cable(CableError::Stopped("PostgreSQL Action Cable listener stopped during connect".into())));
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(Error::Database(format!("PostgreSQL connection handshake timed out after {timeout:?}")));
            }
            let slice = (deadline - now).min(Duration::from_millis(50));
            match rx.recv_timeout(slice) {
                Ok(res) => {
                    let _ = handle.join();
                    return res;
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    let _ = handle.join();
                    return Err(Error::Database("PostgreSQL connect helper exited unexpectedly".into()));
                }
            }
        }
    }

    fn send_pg_notify(config: &PostgresCableConfig, conn_slot: &mut Option<Connection>, ident: &str, payload: &str) -> Result<()> {
        let stmt_timeout_ms = config.broadcast_timeout.as_millis().clamp(1, i32::MAX as u128) as i64;
        for attempt in 0..2 {
            if conn_slot.as_ref().is_none_or(Connection::is_closed) {
                let db_cfg = resolve_pg_config(config.database.as_ref())?;
                let fresh = open_pg_connection_bounded(&db_cfg, config.broadcast_timeout, None)?;
                if fresh.dialect() != Dialect::Postgres {
                    return Err(Error::Cable(CableError::Adapter(
                        "The database must be PostgreSQL in order to use the PostgreSQL Action Cable adapter".into(),
                    )));
                }
                let _ = fresh.execute_batch(&format!("SET statement_timeout = {stmt_timeout_ms}"));
                *conn_slot = Some(fresh);
            }
            let conn = conn_slot.as_ref().expect("connection opened above");
            match conn.query("SELECT pg_notify(?, ?)", &[ident.to_value(), payload.to_value()]) {
                Ok(_) => return Ok(()),
                Err(_) if attempt == 0 => *conn_slot = None,
                Err(err) => {
                    *conn_slot = None;
                    return Err(err);
                }
            }
        }
        unreachable!()
    }

    fn is_valid_pg_channel(ident: &str) -> bool {
        !ident.is_empty() && !ident.contains('\0')
    }

    fn pg_listen_channel(conn: &Connection, ctx: &ListenerSessionCtx<'_>, ch: &str) -> Result<()> {
        if !is_valid_pg_channel(ch) {
            ctx.reject_channel(ch, &Error::Cable(CableError::Adapter("PostgreSQL channel name cannot be empty or contain NUL bytes".into())));
            return Ok(());
        }
        match conn.execute_batch(&format!("LISTEN {}", quote_pg_ident(ch))) {
            Ok(()) => {
                ctx.ack_subscribed(ch);
                Ok(())
            }
            Err(err) => {
                // Distinguish a per-channel SQL refusal on a healthy connection from a dropped connection.
                if !conn.is_closed() && conn.execute_batch("SELECT 1").is_ok() {
                    ctx.reject_channel(ch, &err);
                    Ok(())
                } else {
                    Err(err)
                }
            }
        }
    }

    fn run_pg_session(cfg: &PostgresCableConfig, ctx: &mut ListenerSessionCtx<'_>) -> Result<()> {
        let db_cfg = resolve_pg_config(cfg.database.as_ref())?;
        let conn = open_pg_connection_bounded(&db_cfg, cfg.broadcast_timeout, Some(ctx.stop))?;
        if conn.dialect() != Dialect::Postgres {
            return Err(Error::Cable(CableError::Adapter("The database must be PostgreSQL in order to use the PostgreSQL Action Cable adapter".into())));
        }

        let app_name = cfg.effective_application_name();
        conn.execute_batch(&format!("SET application_name = {}", quote_pg_literal(&app_name)))?;

        for ch in ctx.snapshot_active_channels() {
            pg_listen_channel(&conn, ctx, &ch)?;
        }
        // Only reset reconnect backoff once initial channel replay succeeds.
        *ctx.reconnect_attempt = 0;

        loop {
            if ctx.is_stopped() {
                return Ok(());
            }

            loop {
                match ctx.try_recv_cmd() {
                    Ok(ListenerCmd::Subscribe(ch)) => {
                        pg_listen_channel(&conn, ctx, &ch)?;
                    }
                    Ok(ListenerCmd::Unsubscribe(ch)) => {
                        if is_valid_pg_channel(&ch) {
                            conn.execute_batch(&format!("UNLISTEN {}", quote_pg_ident(&ch)))?;
                        }
                    }
                    Ok(ListenerCmd::Shutdown) | Err(mpsc::TryRecvError::Disconnected) => return Ok(()),
                    Err(mpsc::TryRecvError::Empty) => break,
                }
            }

            for (chan, payload) in conn.poll_notifications(NOTIFY_POLL_TIMEOUT)? {
                if let Some(d) = ctx.dispatch {
                    d.broadcast(chan, payload);
                }
            }

            if conn.is_closed() {
                return Err(Error::Database("PostgreSQL LISTEN connection closed".into()));
            }
        }
    }

    /// PostgreSQL `LISTEN`/`NOTIFY` Action Cable subscription adapter
    /// (`ActionCable::SubscriptionAdapter::PostgreSQL`).
    pub struct PostgresAdapter {
        config: PostgresCableConfig,
        broadcaster: Mutex<Option<Arc<RequestBroadcaster>>>,
        listener: Mutex<Option<Arc<CommandListener>>>,
    }

    impl PostgresAdapter {
        pub fn new(config: PostgresCableConfig) -> Result<Self> {
            let effective = config.database.clone().or_else(|| nails::record::database_config().cloned());
            if let Some(DbConfig::Sqlite(_)) = effective {
                return Err(Error::Cable(CableError::Adapter("The database must be PostgreSQL in order to use the PostgreSQL Action Cable adapter".into())));
            }
            Ok(Self { config, broadcaster: Mutex::new(None), listener: Mutex::new(None) })
        }

        pub fn config(&self) -> &PostgresCableConfig {
            &self.config
        }

        fn channel_ident(&self, channel: &str) -> String {
            postgres_channel_identifier(&prefixed(self.config.channel_prefix.as_deref(), channel))
        }

        fn get_or_start_broadcaster(&self) -> Arc<RequestBroadcaster> {
            let mut guard = self.broadcaster.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            guard
                .get_or_insert_with(|| {
                    let cfg = self.config.clone();
                    Arc::new(RequestBroadcaster::start(
                        "pg_cable_broadcaster",
                        "PostgreSQL Action Cable broadcaster has stopped",
                        cfg.broadcast_timeout,
                        None::<Connection>,
                        move |conn, ident, payload| send_pg_notify(&cfg, conn, ident, payload),
                    ))
                })
                .clone()
        }

        fn get_or_start_listener(&self) -> Arc<CommandListener> {
            let mut guard = self.listener.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let listener = guard
                .get_or_insert_with(|| {
                    let cfg = self.config.clone();
                    Arc::new(CommandListener::start(
                        "pg_cable_listener",
                        "pg_cable_dispatch",
                        "PostgreSQL Action Cable",
                        cfg.reconnect_attempts.clone(),
                        move |ctx| run_pg_session(&cfg, ctx),
                    ))
                })
                .clone();
            drop(guard);
            listener.ensure_running();
            listener
        }
    }

    impl SubscriptionAdapter for PostgresAdapter {
        fn name(&self) -> &'static str {
            "postgresql"
        }

        fn broadcast(&self, channel: &str, payload: &str) -> Result<()> {
            if payload.len() > MAX_NOTIFY_PAYLOAD_BYTES {
                return Err(Error::Cable(CableError::Adapter(format!(
                    "PostgreSQL NOTIFY payload exceeds {MAX_NOTIFY_PAYLOAD_BYTES}-byte limit ({} bytes); use solid_cable or redis for larger broadcasts",
                    payload.len()
                ))));
            }
            let ident = self.channel_ident(channel);
            if !is_valid_pg_channel(&ident) {
                return Err(Error::Cable(CableError::Adapter("PostgreSQL NOTIFY channel name cannot be empty or contain NUL bytes".into())));
            }
            self.get_or_start_broadcaster().broadcast(ident, payload.to_string())
        }

        fn subscribe(&self, channel: &str, callback: MessageCallback, on_success: Option<SuccessCallback>) -> SubscriptionId {
            let ident = self.channel_ident(channel);
            if !is_valid_pg_channel(&ident) {
                nails::log(format!("PostgreSQL Action Cable rejected invalid channel name {channel:?}"));
                return SubscriptionId::next();
            }
            self.get_or_start_listener().add_subscriber(&ident, callback, on_success)
        }

        fn unsubscribe(&self, channel: &str, id: SubscriptionId) {
            let ident = self.channel_ident(channel);
            if let Some(listener) = self.listener.lock().unwrap_or_else(std::sync::PoisonError::into_inner).as_ref().cloned() {
                listener.remove_subscriber(&ident, id);
            }
        }

        fn shutdown(&self) {
            if let Some(b) = self.broadcaster.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() {
                b.shutdown();
            }
            if let Some(listener) = self.listener.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() {
                listener.shutdown();
            }
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    impl Drop for PostgresAdapter {
        fn drop(&mut self) {
            self.shutdown();
        }
    }
}

#[cfg(feature = "postgres")]
pub use live::PostgresAdapter;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channel_identifier_keeps_short_names_and_hashes_over_63_bytes() {
        assert_eq!(postgres_channel_identifier("chat:Room:1"), "chat:Room:1");
        let exact_63 = "a".repeat(63);
        assert_eq!(postgres_channel_identifier(&exact_63), exact_63);

        // 64 ASCII bytes -> 40-char lowercase SHA-1 hex (exact parity with Ruby OpenSSL::Digest::SHA1.hexdigest)
        let over_63 = "a".repeat(64);
        let hashed = postgres_channel_identifier(&over_63);
        assert_eq!(hashed.len(), 40);
        assert_eq!(hashed, "0098ba824b5c16427bd7a1122a5a442a25ec644d");

        // Multibyte UTF-8: 32 2-byte chars = 64 bytes (> 63 bytes, even though <= 63 chars)
        let multibyte = "é".repeat(32);
        assert_eq!(multibyte.chars().count(), 32);
        assert_eq!(multibyte.len(), 64);
        assert_eq!(postgres_channel_identifier(&multibyte).len(), 40);
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn broadcast_rejects_payloads_of_8000_bytes_or_more() {
        use nails::cable::backend::SubscriptionAdapter;
        let adapter = PostgresAdapter::new(PostgresCableConfig::new()).unwrap();
        let exact_8000 = "x".repeat(MAX_NOTIFY_PAYLOAD_BYTES + 1);
        assert_eq!(exact_8000.len(), 8000);
        let err = adapter.broadcast("chat", &exact_8000).unwrap_err().to_string();
        assert!(err.contains("7999-byte limit"), "unexpected error: {err}");

        assert!(adapter.broadcast("", "ok").is_err(), "empty PG channel name must be rejected");
        assert!(adapter.broadcast("bad\0chan", "ok").is_err(), "NUL PG channel name must be rejected");
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn with_pg_connect_timeout_preserves_existing_and_injects_missing() {
        let url_db = DbConfig::Postgres("postgres://u:p@localhost:5432/app".into());
        assert_eq!(
            live::with_pg_connect_timeout(&url_db, Duration::from_millis(500)),
            DbConfig::Postgres("postgres://u:p@localhost:5432/app?connect_timeout=1".into())
        );

        let existing = DbConfig::Postgres("postgres://u:p@localhost:5432/app?connect_timeout=30".into());
        assert_eq!(live::with_pg_connect_timeout(&existing, Duration::from_secs(5)), existing);

        let kv = DbConfig::Postgres("host=localhost dbname=app".into());
        assert_eq!(live::with_pg_connect_timeout(&kv, Duration::from_secs(7)), DbConfig::Postgres("host=localhost dbname=app connect_timeout=7".into()));
    }
}
