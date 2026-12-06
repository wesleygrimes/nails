//! Action Cable v1 JSON wire protocol constants, commands, frames, errors, and
//! log parameter filtering (mirroring `ActionCable::INTERNAL` and
//! `ActionCable::Connection::Subscriptions`).

use std::fmt;

use serde::{Deserialize, Serialize};

/// Wire message type names (`ActionCable::INTERNAL[:message_types]`).
pub mod message_types {
    pub const WELCOME: &str = "welcome";
    pub const DISCONNECT: &str = "disconnect";
    pub const PING: &str = "ping";
    pub const CONFIRMATION: &str = "confirm_subscription";
    pub const REJECTION: &str = "reject_subscription";
}

/// Disconnect reason strings (`ActionCable::INTERNAL[:disconnect_reasons]`).
pub mod disconnect_reasons {
    pub const UNAUTHORIZED: &str = "unauthorized";
    pub const INVALID_REQUEST: &str = "invalid_request";
    pub const SERVER_RESTART: &str = "server_restart";
    pub const REMOTE: &str = "remote";
}

/// Default WebSocket mount path (`ActionCable::INTERNAL[:default_mount_path]`).
pub const DEFAULT_MOUNT_PATH: &str = "/cable";

/// Negotiated WebSocket subprotocols (`ActionCable::INTERNAL[:protocols]`).
pub const PROTOCOLS: [&str; 2] = ["actioncable-v1-json", "actioncable-unsupported"];

/// Default heartbeat interval in seconds (`ActionCable::Server::Connections::BEAT_INTERVAL`).
pub const BEAT_INTERVAL_SECS: u64 = 3;

/// Action Cable errors (`ActionCable::*`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CableError {
    /// `ActionCable::Connection::Authorization::UnauthorizedError`
    Unauthorized,
    /// `ActionCable::RemoteConnections::RemoteConnection::InvalidIdentifiersError`
    InvalidIdentifiers(String),
    /// `ActionCable::Connection::Subscriptions::AlreadySubscribedError`
    AlreadySubscribed(String),
    /// `ActionCable::Connection::Subscriptions::ChannelNotFound`
    ChannelNotFound(String),
    /// `ActionCable::Connection::Subscriptions::MalformedCommandError`
    MalformedCommand(String),
    /// `ActionCable::Connection::Subscriptions::UnknownCommandError`
    UnknownCommand(String),
    /// `ActionCable::Connection::Subscriptions::UnknownSubscription`
    UnknownSubscription(String),
    /// `ActionCable::Connection::Subscriptions::MissingIdentifier`
    MissingIdentifier,
    /// Client called an action not handled by the channel.
    UnknownAction(String),
    /// Channel rejected a subscription via [`crate::cable::ChannelCtx::reject_subscription`].
    SubscriptionRejected,
    /// Serialization / deserialization failure.
    Serialization(String),
    /// Pub/sub adapter or broadcaster has been stopped (`SolidCable::BatchedBroadcaster::Stopped`).
    Stopped(String),
    /// Configuration or adapter error.
    Configuration(String),
    /// Adapter or backend I/O error.
    Adapter(String),
}

impl CableError {
    /// The Rails exception class name, for logs and debugging.
    pub fn class_name(&self) -> &'static str {
        match self {
            CableError::Unauthorized => "ActionCable::Connection::Authorization::UnauthorizedError",
            CableError::InvalidIdentifiers(_) => "ActionCable::RemoteConnections::RemoteConnection::InvalidIdentifiersError",
            CableError::AlreadySubscribed(_) => "ActionCable::Connection::Subscriptions::AlreadySubscribedError",
            CableError::ChannelNotFound(_) => "ActionCable::Connection::Subscriptions::ChannelNotFound",
            CableError::MalformedCommand(_) => "ActionCable::Connection::Subscriptions::MalformedCommandError",
            CableError::UnknownCommand(_) => "ActionCable::Connection::Subscriptions::UnknownCommandError",
            CableError::UnknownSubscription(_) => "ActionCable::Connection::Subscriptions::UnknownSubscription",
            CableError::MissingIdentifier => "ActionCable::Connection::Subscriptions::MissingIdentifier",
            CableError::UnknownAction(_) => "ActionCable::Channel::UnknownActionError",
            CableError::SubscriptionRejected => "ActionCable::Channel::SubscriptionRejected",
            CableError::Serialization(_) => "ActionCable::SerializationError",
            CableError::Stopped(_) => "ActionCable::StoppedError",
            CableError::Configuration(_) => "ActionCable::ConfigurationError",
            CableError::Adapter(_) => "ActionCable::SubscriptionAdapterError",
        }
    }
}

impl fmt::Display for CableError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CableError::Unauthorized => f.write_str("An unauthorized connection attempt was rejected"),
            CableError::InvalidIdentifiers(m) => write!(f, "Invalid connection identifiers: {m}"),
            CableError::AlreadySubscribed(id) => write!(f, "Already subscribed to {id}"),
            CableError::ChannelNotFound(ch) => write!(f, "Channel not found: {ch}"),
            CableError::MalformedCommand(cmd) => write!(f, "Malformed command: {cmd}"),
            CableError::UnknownCommand(cmd) => write!(f, "Received unrecognized command: {cmd}"),
            CableError::UnknownSubscription(id) => write!(f, "Unable to find subscription with identifier: {id}"),
            CableError::MissingIdentifier => f.write_str("Identifier is required"),
            CableError::UnknownAction(action) => write!(f, "Unable to process action: {action}"),
            CableError::SubscriptionRejected => f.write_str("Subscription was rejected"),
            CableError::Serialization(m) | CableError::Stopped(m) | CableError::Configuration(m) | CableError::Adapter(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for CableError {}

/// An incoming client WebSocket command (`subscribe`, `unsubscribe`, `message`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientCommand {
    #[serde(default)]
    pub command: String,
    #[serde(default)]
    pub identifier: Option<String>,
    #[serde(default)]
    pub data: Option<String>,
}

impl ClientCommand {
    pub fn parse(raw: &str) -> Result<Self, CableError> {
        serde_json::from_str::<Self>(raw).map_err(|e| CableError::MalformedCommand(e.to_string()))
    }
}

/// Server-to-client wire frames (JSON objects matching `@rails/actioncable`).
pub fn welcome_frame() -> serde_json::Value {
    serde_json::json!({ "type": message_types::WELCOME })
}

pub fn ping_frame(unix_secs: i64) -> serde_json::Value {
    serde_json::json!({
        "type": message_types::PING,
        "message": unix_secs,
    })
}

pub fn disconnect_frame(reason: Option<&str>, reconnect: bool) -> serde_json::Value {
    serde_json::json!({
        "type": message_types::DISCONNECT,
        "reason": reason,
        "reconnect": reconnect,
    })
}

pub fn confirm_subscription_frame(identifier: &str) -> serde_json::Value {
    serde_json::json!({
        "identifier": identifier,
        "type": message_types::CONFIRMATION,
    })
}

pub fn reject_subscription_frame(identifier: &str) -> serde_json::Value {
    serde_json::json!({
        "identifier": identifier,
        "type": message_types::REJECTION,
    })
}

pub fn message_frame(identifier: &str, message: serde_json::Value) -> serde_json::Value {
    serde_json::json!({
        "identifier": identifier,
        "message": message,
    })
}

/// Filters sensitive keys in JSON values for Action Cable logging, combining
/// Nails' global filter list with any extra keys configured on `CableConfig`.
pub(crate) fn filter_json_with(value: &mut serde_json::Value, extra: &[String]) {
    match value {
        serde_json::Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                if is_key_filtered(k, extra) {
                    *v = serde_json::Value::String("[FILTERED]".into());
                } else {
                    filter_json_with(v, extra);
                }
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                filter_json_with(item, extra);
            }
        }
        _ => {}
    }
}

fn is_key_filtered(key: &str, extra: &[String]) -> bool {
    if crate::params::is_filtered(key) {
        return true;
    }
    if extra.is_empty() {
        return false;
    }
    let lower = key.to_ascii_lowercase();
    extra.iter().any(|f| lower.contains(&f.to_ascii_lowercase()))
}

/// Filters a JSON identifier string for safe logging (mirroring `Subscriptions#filtered_identifier`).
pub(crate) fn filter_identifier(id_key: &str, extra: &[String]) -> String {
    match serde_json::from_str::<serde_json::Value>(id_key) {
        Ok(mut v @ serde_json::Value::Object(_)) => {
            filter_json_with(&mut v, extra);
            v.to_string()
        }
        _ => "[FILTERED]".into(),
    }
}

/// Filters an incoming raw WebSocket message for safe error logging
/// (mirroring `Socket#filtered_message`).
pub(crate) fn filter_raw_message(raw: &str, extra: &[String]) -> String {
    let Ok(mut val) = serde_json::from_str::<serde_json::Value>(raw) else {
        return format!("[FILTERED] ({} bytes)", raw.len());
    };
    let Some(map) = val.as_object_mut() else {
        return format!("[FILTERED] ({} bytes)", raw.len());
    };
    for key in ["identifier", "data"] {
        if let Some(s) = map.get(key).and_then(|v| v.as_str()).map(str::to_string) {
            let nested = match serde_json::from_str::<serde_json::Value>(&s) {
                Ok(v) => v,
                Err(_) => serde_json::Value::String("[FILTERED]".into()),
            };
            map.insert(key.into(), nested);
        }
    }
    filter_json_with(&mut val, extra);
    val.to_string()
}

/// Truncates a string for debug log output (mirroring Rails' `.truncate(300)`).
pub(crate) fn truncate_log(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        s.to_string()
    } else {
        let mut out: String = s.chars().take(max.saturating_sub(3)).collect();
        out.push_str("...");
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_nested_json_in_raw_messages() {
        let raw =
            r#"{"command":"message","identifier":"{\"channel\":\"AuthChannel\",\"token\":\"s3cr3t\"}","data":"{\"password\":\"hunter2\",\"note\":\"ok\"}"}"#;
        let filtered = filter_raw_message(raw, &[]);
        assert!(!filtered.contains("s3cr3t"));
        assert!(!filtered.contains("hunter2"));
        assert!(filtered.contains("[FILTERED]"));
        assert!(filtered.contains("ok"));
    }

    #[test]
    fn filters_custom_extra_keys() {
        let id = r#"{"channel":"ChatChannel","pin":"1234","room":"general"}"#;
        let filtered = filter_identifier(id, &["pin".into()]);
        assert!(!filtered.contains("1234"));
        assert!(filtered.contains("general"));
    }

    #[test]
    fn redacts_invalid_json_with_byte_count() {
        assert_eq!(filter_raw_message("not json", &[]), "[FILTERED] (8 bytes)");
    }
}
