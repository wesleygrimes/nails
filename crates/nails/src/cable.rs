//! Action Cable: WebSocket connections, channels, streams, periodic timers,
//! pluggable [`SubscriptionAdapter`]s, remote disconnects, and test helpers.
//!
//! For a persistent SQLite/PostgreSQL pub/sub adapter matching Rails 8's Solid
//! Cable (with batched writes, polling listener, probabilistic autotrimming,
//! and optional payload encryption), install the companion `nails-cable` crate
//! (`nails_cable::install(cable)`).
//!
//! Adapter crate authors should import SPI traits and helpers from [`backend`].

mod adapter;
mod channel;
mod connection;
mod protocol;
mod server;
pub(crate) mod socket;
pub mod testing;
pub mod turbo;

pub use adapter::{
    AsyncAdapter, ChannelPrefixAdapter, InlineAdapter, MessageCallback, SubscriberMap, SubscriptionAdapter, SubscriptionId, SuccessCallback, TestAdapter,
};
pub use channel::{ActionData, Channel, ChannelCtx, PeriodicTimer, channel_name_from_wire, default_channel_name, format_broadcasting};
pub use connection::{Broadcastable, CommandNext, Connection, ConnectionCtx, ConnectionIdentifiers, ConnectionStats, DefaultConnection};
pub use protocol::{BEAT_INTERVAL_SECS, CableError, ClientCommand, DEFAULT_MOUNT_PATH, PROTOCOLS, disconnect_reasons, message_types};
pub use server::{
    Broadcaster, Cable, CableConfig, CableServer, DEFAULT_MAX_MESSAGE_SIZE, HealthCheckFn, LogTag, OriginMatcher, RemoteConnection, RemoteConnections,
    broadcast, broadcast_raw, install, install_server, server, shutdown,
};
pub use socket::{router, serve_on};
pub use turbo::{TURBO_STREAMS_CHANNEL, TurboBroadcast, TurboStreams, TurboStreamsChannel, signed_stream_name, verified_stream_name};

pub(crate) use server::{prepare_schema, shutdown_global};

/// Service Provider Interface (SPI) for Action Cable backend crates (such as `nails-cable`).
///
/// Application code should import from `nails::prelude::*` or `nails::cable::*`
/// rather than this module.
pub mod backend {
    pub use super::adapter::{CableBackend, MessageCallback, ResolvedAdapter, SubscriberMap, SubscriptionAdapter, SubscriptionId, SuccessCallback};
    pub use super::server::active_backend;

    /// Derives a 32-byte encryption key from `secret` and `salt` using Rails'
    /// PBKDF2-HMAC-SHA256 (1000 iterations), for encrypted pub/sub payloads.
    pub fn derive_encryption_key(secret: &[u8], salt: &str) -> [u8; 32] {
        crate::credentials::derive_key(secret, salt)
    }

    /// Encrypts `plaintext` with AES-256-GCM under a 32-byte key and AAD.
    pub fn encrypt_256(plaintext: &[u8], key: &[u8; 32], aad: &[u8]) -> String {
        crate::credentials::encrypt_256(plaintext, key, aad)
    }

    /// Decrypts a payload produced by [`encrypt_256`].
    pub fn decrypt_256(message: &str, key: &[u8; 32], aad: &[u8]) -> Option<Vec<u8>> {
        crate::credentials::decrypt_256(message, key, aad)
    }

    /// Returns a 32-byte encryption key derived from `SECRET_KEY_BASE` or the
    /// booted application's real `secret_key_base` (credentials / local secret).
    pub fn app_encryption_key(salt: &str) -> Option<[u8; 32]> {
        if let Ok(secret) = std::env::var("SECRET_KEY_BASE")
            && !secret.is_empty()
        {
            return Some(derive_encryption_key(secret.as_bytes(), salt));
        }
        crate::app::current().map(|app| derive_encryption_key(app.secret_base(), salt))
    }
}
