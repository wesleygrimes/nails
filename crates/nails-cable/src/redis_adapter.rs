//! Redis pub/sub [`nails::cable::SubscriptionAdapter`] (`ActionCable::SubscriptionAdapter::Redis`).
//!
//! Supports `redis://`, `rediss://` (rustls TLS), Unix sockets (`redis+unix://`),
//! Redis Sentinel (`sentinels:`), `CLIENT SETNAME` (`id:`), `_action_cable_internal`
//! sentinel subscription, deferred `on_success` callbacks after `SUBSCRIBE` acks,
//! async callback dispatch, and automatic reconnect + resubscription.

use std::time::Duration;

/// Default Redis connection URL when omitted from `config/cable.yml`.
pub const DEFAULT_REDIS_URL: &str = "redis://127.0.0.1:6379/0";

/// Permanent internal sentinel subscription keeping the Redis pub/sub count > 0
/// while user channels come and go (matching Rails `Redis::Listener::INTERNAL_CHANNEL`).
pub const INTERNAL_CHANNEL: &str = "_action_cable_internal";

/// Configuration for [`RedisAdapter`] (`adapter: redis` in `config/cable.yml`).
#[derive(Clone, Debug)]
pub struct RedisCableConfig {
    /// Redis connection URL (`redis://`, `rediss://`, or `redis+unix://`).
    pub url: String,
    /// Optional prefix prepended to channel names when using `RedisAdapter`
    /// standalone (cleared when wrapped by `CableServer`'s `ChannelPrefixAdapter`).
    pub channel_prefix: Option<String>,
    /// Client name set via `CLIENT SETNAME` (defaults to `ActionCable-PID-<pid>`).
    pub id: Option<String>,
    /// Optional Redis Sentinel node URLs (`sentinels:` in `config/cable.yml`).
    pub sentinels: Vec<String>,
    /// Redis Sentinel master/service name (defaults to host in `url` or `"mymaster"`).
    pub sentinel_service_name: Option<String>,
    /// Delay schedule between listener reconnect attempts after a dropped Redis connection.
    pub reconnect_attempts: Vec<Duration>,
    /// Maximum time to wait for Redis connect/publish/reply before failing a broadcast.
    pub broadcast_timeout: Duration,
}

impl Default for RedisCableConfig {
    fn default() -> Self {
        Self {
            url: DEFAULT_REDIS_URL.to_string(),
            channel_prefix: None,
            id: None,
            sentinels: Vec::new(),
            sentinel_service_name: None,
            reconnect_attempts: crate::runtime::default_reconnect_attempts(),
            broadcast_timeout: crate::runtime::DEFAULT_BROADCAST_TIMEOUT,
        }
    }
}

impl RedisCableConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn url(&mut self, url: impl Into<String>) -> &mut Self {
        self.url = url.into();
        self
    }

    pub fn channel_prefix(&mut self, prefix: impl Into<String>) -> &mut Self {
        self.channel_prefix = Some(prefix.into());
        self
    }

    pub fn id(&mut self, id: impl Into<String>) -> &mut Self {
        self.id = Some(id.into());
        self
    }

    pub fn sentinels(&mut self, sentinels: Vec<String>) -> &mut Self {
        self.sentinels = sentinels;
        self
    }

    pub fn sentinel_service_name(&mut self, name: impl Into<String>) -> &mut Self {
        self.sentinel_service_name = Some(name.into());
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

    pub fn effective_id(&self) -> String {
        self.id.clone().unwrap_or_else(|| format!("ActionCable-PID-{}", std::process::id()))
    }

    pub fn effective_sentinel_service_name(&self) -> String {
        if let Some(name) = &self.sentinel_service_name
            && !name.is_empty()
        {
            return name.clone();
        }
        // Rails `config/cable.yml` Sentinel convention: `url: redis://mymaster`.
        url::Url::parse(&self.url)
            .ok()
            .and_then(|u| u.host_str().map(str::to_string))
            .filter(|h| !h.is_empty() && h != "127.0.0.1" && h != "localhost")
            .unwrap_or_else(|| "mymaster".to_string())
    }
}

#[cfg(feature = "redis")]
mod live {
    use std::any::Any;
    use std::sync::{Arc, Mutex, mpsc};
    use std::time::Duration;

    use nails::cable::CableError;
    use nails::cable::backend::{MessageCallback, SubscriptionAdapter, SubscriptionId, SuccessCallback};
    use nails::error::{Error, Result};
    use redis::{ConnectionAddr, IntoConnectionInfo, TlsMode};

    use super::{INTERNAL_CHANNEL, RedisCableConfig};
    use crate::runtime::{CommandListener, ListenerCmd, ListenerSessionCtx, RequestBroadcaster, prefixed};

    const PUBSUB_READ_TIMEOUT: Duration = Duration::from_millis(50);

    fn redis_err(err: redis::RedisError) -> Error {
        Error::Cable(CableError::Adapter(format!("Redis error: {err}")))
    }

    /// True only for deterministic per-channel Redis ACL refusals (`NOPERM`), never
    /// for transient server-wide states (`LOADING`, `READONLY`, `CLUSTERDOWN`) or I/O errors.
    fn is_per_channel_redis_refusal(err: &redis::RedisError) -> bool {
        err.code() == Some("NOPERM")
    }

    pub(super) fn sentinel_node_parts(url: &str) -> Result<(Option<TlsMode>, redis::RedisConnectionInfo)> {
        let info = url.into_connection_info().map_err(redis_err)?;
        let tls_mode = match info.addr() {
            ConnectionAddr::TcpTls { insecure: true, .. } => Some(TlsMode::Insecure),
            ConnectionAddr::TcpTls { insecure: false, .. } => Some(TlsMode::Secure),
            _ => None,
        };
        Ok((tls_mode, info.redis_settings().clone()))
    }

    /// Discovers and connects to the Sentinel master with strict connect, read, and
    /// write deadlines on both Sentinel queries and master `ROLE` verification so a
    /// stalled Sentinel can never hang listener reconnects or adapter shutdown.
    fn open_sentinel_master_connection(cfg: &RedisCableConfig) -> Result<redis::Connection> {
        let service = cfg.effective_sentinel_service_name();
        let (master_tls, master_redis_info) = sentinel_node_parts(&cfg.url)?;
        // Split the overall `broadcast_timeout` across the configured Sentinels + master
        // handshake so one blackholed Sentinel leaves budget to fail over to the next.
        let slots = (cfg.sentinels.len() as u32).saturating_add(1).max(1);
        let timeout = (cfg.broadcast_timeout / slots).max(Duration::from_millis(50)).min(cfg.broadcast_timeout);
        let mut last_err: Option<Error> = None;

        for sentinel_url in &cfg.sentinels {
            let sentinel_client = match redis::Client::open(sentinel_url.as_str()) {
                Ok(c) => c,
                Err(e) => {
                    last_err = Some(redis_err(e));
                    continue;
                }
            };
            let mut sentinel_conn = match sentinel_client.get_connection_with_timeout(timeout) {
                Ok(c) => c,
                Err(e) => {
                    last_err = Some(redis_err(e));
                    continue;
                }
            };
            let _ = sentinel_conn.set_read_timeout(Some(timeout));
            let _ = sentinel_conn.set_write_timeout(Some(timeout));

            let addr: Option<(String, u16)> = match redis::cmd("SENTINEL").arg("get-master-addr-by-name").arg(&service).query(&mut sentinel_conn) {
                Ok(res) => res,
                Err(e) => {
                    last_err = Some(redis_err(e));
                    continue;
                }
            };
            let Some((host, port)) = addr else {
                last_err = Some(Error::Cable(CableError::Adapter(format!("Redis Sentinel returned no master for service {service:?}"))));
                continue;
            };

            let master_addr = match master_tls {
                Some(TlsMode::Insecure) => ConnectionAddr::TcpTls { host, port, insecure: true, tls_params: None },
                Some(_) => ConnectionAddr::TcpTls { host, port, insecure: false, tls_params: None },
                None => ConnectionAddr::Tcp(host, port),
            };
            let master_info = match master_addr.into_connection_info() {
                Ok(info) => info.set_redis_settings(master_redis_info.clone()),
                Err(e) => {
                    last_err = Some(redis_err(e));
                    continue;
                }
            };
            let master_client = match redis::Client::open(master_info) {
                Ok(c) => c,
                Err(e) => {
                    last_err = Some(redis_err(e));
                    continue;
                }
            };
            let mut master_conn = match master_client.get_connection_with_timeout(timeout) {
                Ok(c) => c,
                Err(e) => {
                    last_err = Some(redis_err(e));
                    continue;
                }
            };
            let _ = master_conn.set_read_timeout(Some(timeout));
            let _ = master_conn.set_write_timeout(Some(timeout));

            match redis::cmd("ROLE").query::<Vec<redis::Value>>(&mut master_conn) {
                Ok(role) if matches!(role.first(), Some(redis::Value::BulkString(b)) if b.eq_ignore_ascii_case(b"master")) => {
                    return Ok(master_conn);
                }
                Ok(_) => {
                    last_err = Some(Error::Cable(CableError::Adapter(format!("Redis Sentinel node for {service:?} is not a master"))));
                }
                Err(e) => {
                    last_err = Some(redis_err(e));
                }
            }
        }

        Err(last_err.unwrap_or_else(|| Error::Cable(CableError::Adapter("No Redis Sentinels configured".into()))))
    }

    fn open_redis_connection(cfg: &RedisCableConfig) -> Result<redis::Connection> {
        let mut conn = if cfg.sentinels.is_empty() {
            let client = redis::Client::open(cfg.url.as_str()).map_err(redis_err)?;
            client.get_connection_with_timeout(cfg.broadcast_timeout).map_err(redis_err)?
        } else {
            open_sentinel_master_connection(cfg)?
        };
        let _ = conn.set_read_timeout(Some(cfg.broadcast_timeout));
        let _ = conn.set_write_timeout(Some(cfg.broadcast_timeout));
        // Best-effort CLIENT SETNAME matching Rails `id: "ActionCable-PID-<pid>"`.
        let client_id = cfg.effective_id();
        let _ = redis::cmd("CLIENT").arg("SETNAME").arg(&client_id).exec(&mut conn);
        Ok(conn)
    }

    fn publish_message(config: &RedisCableConfig, conn_slot: &mut Option<redis::Connection>, channel: &str, payload: &str) -> Result<()> {
        for attempt in 0..2 {
            if conn_slot.is_none() {
                *conn_slot = Some(open_redis_connection(config)?);
            }
            let conn = conn_slot.as_mut().expect("connection opened above");
            match redis::cmd("PUBLISH").arg(channel).arg(payload).query::<i64>(conn) {
                Ok(_) => return Ok(()),
                Err(_) if attempt == 0 => *conn_slot = None,
                Err(err) => {
                    *conn_slot = None;
                    return Err(redis_err(err));
                }
            }
        }
        unreachable!()
    }

    fn redis_subscribe_channel(pubsub: &mut redis::PubSub<'_>, ctx: &ListenerSessionCtx<'_>, ch: &str) -> Result<()> {
        match pubsub.subscribe(ch) {
            Ok(()) => {
                ctx.ack_subscribed(ch);
                Ok(())
            }
            Err(err) if is_per_channel_redis_refusal(&err) => {
                ctx.reject_channel(ch, &redis_err(err));
                Ok(())
            }
            Err(err) => Err(redis_err(err)),
        }
    }

    fn run_redis_session(cfg: &RedisCableConfig, ctx: &mut ListenerSessionCtx<'_>) -> Result<()> {
        let mut conn = open_redis_connection(cfg)?;
        let mut pubsub = conn.as_pubsub();
        pubsub.subscribe(INTERNAL_CHANNEL).map_err(redis_err)?;

        for ch in ctx.snapshot_active_channels() {
            redis_subscribe_channel(&mut pubsub, ctx, &ch)?;
        }
        // Only reset reconnect backoff once initial channel replay succeeds.
        *ctx.reconnect_attempt = 0;

        pubsub.set_read_timeout(Some(PUBSUB_READ_TIMEOUT)).map_err(redis_err)?;

        loop {
            if ctx.is_stopped() {
                return Ok(());
            }

            loop {
                match ctx.try_recv_cmd() {
                    Ok(ListenerCmd::Subscribe(ch)) => {
                        pubsub.set_read_timeout(Some(cfg.broadcast_timeout)).map_err(redis_err)?;
                        redis_subscribe_channel(&mut pubsub, ctx, &ch)?;
                        pubsub.set_read_timeout(Some(PUBSUB_READ_TIMEOUT)).map_err(redis_err)?;
                    }
                    Ok(ListenerCmd::Unsubscribe(ch)) => {
                        pubsub.set_read_timeout(Some(cfg.broadcast_timeout)).map_err(redis_err)?;
                        pubsub.unsubscribe(&ch).map_err(redis_err)?;
                        pubsub.set_read_timeout(Some(PUBSUB_READ_TIMEOUT)).map_err(redis_err)?;
                    }
                    Ok(ListenerCmd::Shutdown) | Err(mpsc::TryRecvError::Disconnected) => return Ok(()),
                    Err(mpsc::TryRecvError::Empty) => break,
                }
            }

            match pubsub.get_message() {
                Ok(msg) => {
                    let chan = msg.get_channel_name().to_string();
                    if chan == INTERNAL_CHANNEL {
                        continue;
                    }
                    let payload = match msg.get_payload::<String>() {
                        Ok(s) => s,
                        Err(_) => String::from_utf8_lossy(msg.get_payload_bytes()).into_owned(),
                    };
                    if let Some(d) = ctx.dispatch {
                        d.broadcast(chan, payload);
                    }
                }
                Err(err) if err.is_timeout() => {}
                Err(err) => return Err(redis_err(err)),
            }
        }
    }

    /// Redis pub/sub Action Cable subscription adapter
    /// (`ActionCable::SubscriptionAdapter::Redis`).
    pub struct RedisAdapter {
        config: RedisCableConfig,
        broadcaster: Mutex<Option<Arc<RequestBroadcaster>>>,
        listener: Mutex<Option<Arc<CommandListener>>>,
    }

    impl RedisAdapter {
        pub fn new(config: RedisCableConfig) -> Result<Self> {
            if config.sentinels.is_empty() {
                let _ = redis::Client::open(config.url.as_str()).map_err(redis_err)?;
            }
            Ok(Self { config, broadcaster: Mutex::new(None), listener: Mutex::new(None) })
        }

        pub fn config(&self) -> &RedisCableConfig {
            &self.config
        }

        fn prefixed(&self, channel: &str) -> String {
            prefixed(self.config.channel_prefix.as_deref(), channel)
        }

        fn get_or_start_broadcaster(&self) -> Arc<RequestBroadcaster> {
            let mut guard = self.broadcaster.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            guard
                .get_or_insert_with(|| {
                    let cfg = self.config.clone();
                    Arc::new(RequestBroadcaster::start(
                        "redis_cable_broadcaster",
                        "Redis Action Cable broadcaster has stopped",
                        cfg.broadcast_timeout,
                        None::<redis::Connection>,
                        move |conn, ch, payload| publish_message(&cfg, conn, ch, payload),
                    ))
                })
                .clone()
        }

        fn get_or_start_listener(&self) -> Arc<CommandListener> {
            let mut guard = self.listener.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let listener = guard
                .get_or_insert_with(|| {
                    let cfg = self.config.clone();
                    Arc::new(CommandListener::start("redis_cable_listener", "redis_cable_dispatch", "Redis", cfg.reconnect_attempts.clone(), move |ctx| {
                        run_redis_session(&cfg, ctx)
                    }))
                })
                .clone();
            drop(guard);
            listener.ensure_running();
            listener
        }
    }

    impl SubscriptionAdapter for RedisAdapter {
        fn name(&self) -> &'static str {
            "redis"
        }

        fn broadcast(&self, channel: &str, payload: &str) -> Result<()> {
            let channel = self.prefixed(channel);
            self.get_or_start_broadcaster().broadcast(channel, payload.to_string())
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
            if let Some(b) = self.broadcaster.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() {
                b.shutdown();
            }
            if let Some(l) = self.listener.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() {
                l.shutdown();
            }
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    impl Drop for RedisAdapter {
        fn drop(&mut self) {
            self.shutdown();
        }
    }
}

#[cfg(feature = "redis")]
pub use live::RedisAdapter;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redis_config_defaults_and_sentinel_service_name() {
        let cfg = RedisCableConfig::default();
        assert_eq!(cfg.url, DEFAULT_REDIS_URL);
        assert!(cfg.effective_id().starts_with("ActionCable-PID-"));
        assert_eq!(cfg.effective_sentinel_service_name(), "mymaster");

        let mut custom = RedisCableConfig::new();
        custom.url("redis://primary-cluster/1");
        assert_eq!(custom.effective_sentinel_service_name(), "primary-cluster");

        custom.sentinel_service_name("explicit_master");
        assert_eq!(custom.effective_sentinel_service_name(), "explicit_master");
    }

    #[cfg(feature = "redis")]
    #[test]
    fn sentinel_node_parts_preserves_tls_credentials_and_db() {
        let (tls, info) = live::sentinel_node_parts("rediss://alice:s3cr3t@mymaster/2").unwrap();
        assert_eq!(tls, Some(redis::TlsMode::Secure));
        assert_eq!(info.username(), Some("alice"));
        assert_eq!(info.password(), Some("s3cr3t"));
        assert_eq!(info.db(), 2);

        let (plain_tls, plain_info) = live::sentinel_node_parts("redis://mymaster/0").unwrap();
        assert_eq!(plain_tls, None);
        assert_eq!(plain_info.password(), None);
        assert_eq!(plain_info.db(), 0);
    }
}
