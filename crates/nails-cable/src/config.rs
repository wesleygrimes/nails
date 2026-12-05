//! Solid Cable configuration (`SolidCable::Configuration`) and `config/cable.yml`
//! loader (supporting Rails-style durations, anchors, `connects_to`, and all
//! Solid Cable tuning options).

use std::path::Path;
use std::time::Duration;

use nails::cable::CableError;
use nails::db::Config as DbConfig;
use nails::error::{Error, Result};

use crate::redis_adapter::{DEFAULT_REDIS_URL, RedisCableConfig};

/// Default polling interval (`0.1.seconds`).
pub const DEFAULT_POLLING_INTERVAL: Duration = Duration::from_millis(100);
/// Default message retention (`1.day`).
pub const DEFAULT_MESSAGE_RETENTION: Duration = Duration::from_hours(24);
/// Default trim batch size (`100`).
pub const DEFAULT_TRIM_BATCH_SIZE: usize = 100;
/// Default writer batch size (`4`).
pub const DEFAULT_WRITER_BATCH_SIZE: usize = 4;
/// Default writer batch delay (`0.001.seconds`).
pub const DEFAULT_WRITER_BATCH_DELAY: Duration = Duration::from_millis(1);

/// Configuration for [`crate::SolidCableAdapter`] (`SolidCable::Configuration`).
#[derive(Clone, Debug)]
#[allow(clippy::struct_excessive_bools)]
pub struct SolidCableConfig {
    /// Optional dedicated database connection (`connects_to` / `database` / `url`).
    /// When `None`, uses the application's primary Nails database connection.
    pub database: Option<DbConfig>,
    /// Optional channel prefix prepended to every broadcast/subscribe channel name.
    pub channel_prefix: Option<String>,
    /// Whether to silence SQL polling logs (default: `true`).
    pub silence_polling: bool,
    /// Frequency of listener polling (default: `100ms`).
    pub polling_interval: Duration,
    /// Retention cutoff for trimming expired messages (default: `1 day`).
    pub message_retention: Duration,
    /// Automatically trim expired messages in proportion to writes (default: `true`).
    pub autotrim: bool,
    /// Maximum rows deleted per trim batch (default: `100`; values `< 2` default to `100`).
    pub trim_batch_size: usize,
    /// Use `FOR UPDATE SKIP LOCKED` when trimming on PostgreSQL (default: `true`).
    pub use_skip_locked: bool,
    /// Retry schedule on listener DB connection errors (default: `[0s]`, i.e. 1 retry).
    pub reconnect_attempts: Vec<Duration>,
    /// Maximum number of messages flushed in a single batched `INSERT` (default: `4`).
    pub writer_batch_size: usize,
    /// Maximum time the batched writer waits to accumulate a batch (default: `1ms`).
    pub writer_batch_delay: Duration,
    /// Write messages inline on the calling thread instead of batching (default: `false`).
    pub inline_broadcasts: bool,
    /// Encrypt stored message payloads with AES-256-GCM (default: `false`).
    pub encrypt: bool,
    /// Optional explicit 32-byte encryption key (when `None` and `encrypt == true`,
    /// derived from `secret_key_base` via `nails::cable::backend::app_encryption_key`).
    pub encryption_key: Option<[u8; 32]>,
}

impl Default for SolidCableConfig {
    fn default() -> Self {
        Self {
            database: None,
            channel_prefix: None,
            silence_polling: true,
            polling_interval: DEFAULT_POLLING_INTERVAL,
            message_retention: DEFAULT_MESSAGE_RETENTION,
            autotrim: true,
            trim_batch_size: DEFAULT_TRIM_BATCH_SIZE,
            use_skip_locked: true,
            reconnect_attempts: crate::runtime::default_reconnect_attempts(),
            writer_batch_size: DEFAULT_WRITER_BATCH_SIZE,
            writer_batch_delay: DEFAULT_WRITER_BATCH_DELAY,
            inline_broadcasts: false,
            encrypt: false,
            encryption_key: None,
        }
    }
}

impl SolidCableConfig {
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

    pub fn silence_polling(&mut self, silence: bool) -> &mut Self {
        self.silence_polling = silence;
        self
    }

    pub fn polling_interval(&mut self, interval: Duration) -> &mut Self {
        self.polling_interval = interval;
        self
    }

    pub fn message_retention(&mut self, retention: Duration) -> &mut Self {
        self.message_retention = retention;
        self
    }

    pub fn autotrim(&mut self, enabled: bool) -> &mut Self {
        self.autotrim = enabled;
        self
    }

    pub fn trim_batch_size(&mut self, size: usize) -> &mut Self {
        self.trim_batch_size = if size < 2 { DEFAULT_TRIM_BATCH_SIZE } else { size };
        self
    }

    pub fn use_skip_locked(&mut self, enabled: bool) -> &mut Self {
        self.use_skip_locked = enabled;
        self
    }

    pub fn reconnect_attempts(&mut self, attempts: Vec<Duration>) -> &mut Self {
        self.reconnect_attempts = attempts;
        self
    }

    pub fn reconnect_count(&mut self, count: usize) -> &mut Self {
        self.reconnect_attempts = vec![Duration::ZERO; count];
        self
    }

    pub fn writer_batch_size(&mut self, size: usize) -> &mut Self {
        self.writer_batch_size = size.max(1);
        self
    }

    pub fn writer_batch_delay(&mut self, delay: Duration) -> &mut Self {
        self.writer_batch_delay = delay;
        self
    }

    pub fn inline_broadcasts(&mut self, inline: bool) -> &mut Self {
        self.inline_broadcasts = inline;
        self
    }

    pub fn encrypt(&mut self, enabled: bool) -> &mut Self {
        self.encrypt = enabled;
        self
    }

    pub fn encryption_key(&mut self, key: [u8; 32]) -> &mut Self {
        self.encrypt = true;
        self.encryption_key = Some(key);
        self
    }

    /// Normalizes fields according to Solid Cable's invariants (`trim_batch_size < 2` -> `100`,
    /// `writer_batch_size` >= 1).
    pub(crate) fn normalized(mut self) -> Self {
        if self.trim_batch_size < 2 {
            self.trim_batch_size = DEFAULT_TRIM_BATCH_SIZE;
        }
        if self.writer_batch_size < 1 {
            self.writer_batch_size = 1;
        }
        self
    }
}

/// Parsed environment section from `config/cable.yml`.
#[derive(Clone, Debug)]
pub struct CableEnvConfig {
    pub adapter: String,
    pub channel_prefix: Option<String>,
    pub id: Option<String>,
    pub solid_cable: SolidCableConfig,
    pub redis: RedisCableConfig,
}

impl CableEnvConfig {
    /// Loads `config/cable.yml` for `env` if the file exists. Returns `Ok(None)`
    /// when `config/cable.yml` is absent or has no section for `env`.
    pub fn load_file(root: &Path, env: &str) -> Result<Option<Self>> {
        Self::load_file_with_base(root, env, SolidCableConfig::default())
    }

    /// Loads `config/cable.yml` for `env`, overlaying only fields present in YAML
    /// onto `base` so programmatic `install_with(...)` settings are preserved.
    pub fn load_file_with_base(root: &Path, env: &str, base: SolidCableConfig) -> Result<Option<Self>> {
        let path = root.join("config/cable.yml");
        if !path.exists() {
            return Ok(None);
        }
        let source = std::fs::read_to_string(&path)?;
        Self::from_yaml_with_base(root, &source, env, base).map_err(|e| Error::Cable(CableError::Configuration(format!("config/cable.yml: {e}"))))
    }

    /// Parses `config/cable.yml` YAML for `env`, applying `<<: *default` merges.
    pub fn from_yaml(root: &Path, source: &str, env: &str) -> std::result::Result<Option<Self>, String> {
        Self::from_yaml_with_base(root, source, env, SolidCableConfig::default())
    }

    /// Like [`Self::from_yaml`], starting from `base` and overriding only keys explicitly
    /// present in the YAML section.
    pub fn from_yaml_with_base(root: &Path, source: &str, env: &str, base: SolidCableConfig) -> std::result::Result<Option<Self>, String> {
        let mut doc: serde_yaml::Value = serde_yaml::from_str(source).map_err(|e| e.to_string())?;
        doc.apply_merge().map_err(|e| e.to_string())?;
        let Some(section) = doc.get(env) else {
            return Ok(None);
        };
        if section.is_null() {
            return Ok(None);
        }

        let adapter = section.get("adapter").and_then(serde_yaml::Value::as_str).unwrap_or("solid_cable").to_string();
        let yaml_prefix = section.get("channel_prefix").and_then(serde_yaml::Value::as_str).filter(|s| !s.is_empty()).map(str::to_string);
        let id =
            section.get("id").or_else(|| section.get("application_name")).and_then(serde_yaml::Value::as_str).filter(|s| !s.is_empty()).map(str::to_string);

        let mut cfg = base;
        if let Some(prefix) = yaml_prefix {
            cfg.channel_prefix = Some(prefix);
        }
        let channel_prefix = cfg.channel_prefix.clone();

        if let Some(v) = section.get("silence_polling").and_then(serde_yaml::Value::as_bool) {
            cfg.silence_polling = v;
        }
        if let Some(v) = section.get("polling_interval")
            && let Some(d) = parse_yaml_duration(v)
        {
            cfg.polling_interval = d;
        }
        if let Some(v) = section.get("message_retention")
            && let Some(d) = parse_yaml_duration(v)
        {
            cfg.message_retention = d;
        }
        if let Some(v) = section.get("autotrim").and_then(serde_yaml::Value::as_bool) {
            cfg.autotrim = v;
        }
        if let Some(v) = section.get("trim_batch_size").and_then(yaml_as_usize) {
            cfg.trim_batch_size(v);
        }
        if let Some(v) = section.get("use_skip_locked").and_then(serde_yaml::Value::as_bool) {
            cfg.use_skip_locked = v;
        }
        if let Some(v) = section.get("reconnect_attempts") {
            cfg.reconnect_attempts = parse_reconnect_attempts(v);
        }
        if let Some(v) = section.get("writer_batch_size").and_then(yaml_as_usize) {
            cfg.writer_batch_size(v);
        }
        if let Some(v) = section.get("writer_batch_delay")
            && let Some(d) = parse_yaml_duration(v)
        {
            cfg.writer_batch_delay = d;
        }
        if let Some(v) = section.get("inline_broadcasts").and_then(serde_yaml::Value::as_bool) {
            cfg.inline_broadcasts = v;
        }
        if let Some(v) = section.get("encrypt").and_then(serde_yaml::Value::as_bool) {
            cfg.encrypt = v;
        }

        let mut redis_cfg = RedisCableConfig {
            url: DEFAULT_REDIS_URL.to_string(),
            channel_prefix: channel_prefix.clone(),
            id: id.clone(),
            sentinels: Vec::new(),
            sentinel_service_name: None,
            reconnect_attempts: cfg.reconnect_attempts.clone(),
            ..RedisCableConfig::default()
        };

        if adapter == "redis" {
            redis_cfg.url = parse_redis_url(section);
            if let Some(sentinels) = section.get("sentinels").and_then(serde_yaml::Value::as_sequence) {
                redis_cfg.sentinels = sentinels.iter().filter_map(parse_sentinel_entry).collect();
            }
            redis_cfg.sentinel_service_name = section
                .get("sentinel_service_name")
                .or_else(|| section.get("name"))
                .and_then(serde_yaml::Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
        } else if let Some(url) = section.get("url").and_then(serde_yaml::Value::as_str) {
            // Optional separate database via `url`, `database`, or Rails' `connects_to`.
            cfg.database = Some(DbConfig::from_url(root, url).map_err(|e| e.to_string())?);
        } else if let Some(db_path) = section.get("database").and_then(serde_yaml::Value::as_str) {
            let path = if db_path == ":memory:" { db_path.into() } else { root.join(db_path) };
            cfg.database = Some(DbConfig::Sqlite(path));
        } else if let Some(connects_to) = section.get("connects_to")
            && let Some(db_name) = extract_connects_to_name(connects_to)
            && let Some(db_cfg) = load_named_database(root, env, &db_name)?
        {
            cfg.database = Some(db_cfg);
        }

        Ok(Some(Self { adapter, channel_prefix, id, solid_cable: cfg.normalized(), redis: redis_cfg }))
    }
}

fn parse_redis_url(section: &serde_yaml::Value) -> String {
    if let Some(url) = section.get("url").and_then(serde_yaml::Value::as_str).filter(|s| !s.is_empty()) {
        return url.to_string();
    }
    let host = section.get("host").and_then(serde_yaml::Value::as_str);
    let port = section.get("port").and_then(yaml_as_usize);
    let db = section.get("db").and_then(yaml_as_usize);
    let username = section.get("username").and_then(serde_yaml::Value::as_str);
    let password = section.get("password").and_then(serde_yaml::Value::as_str);
    let ssl = section.get("ssl").and_then(serde_yaml::Value::as_bool).unwrap_or(false);
    if host.is_some() || port.is_some() || db.is_some() || username.is_some() || password.is_some() || ssl {
        let scheme = if ssl { "rediss" } else { "redis" };
        let h = host.unwrap_or("127.0.0.1");
        let p = port.unwrap_or(6379) as u16;
        let d = db.unwrap_or(0);
        if let Ok(mut parsed) = url::Url::parse(&format!("{scheme}://{h}:{p}/{d}")) {
            if let Some(u) = username {
                let _ = parsed.set_username(u);
            }
            if let Some(pw) = password {
                let _ = parsed.set_password(Some(pw));
            }
            return parsed.into();
        }
    }
    if let Ok(env_url) = std::env::var("REDIS_URL")
        && !env_url.is_empty()
    {
        return env_url;
    }
    DEFAULT_REDIS_URL.to_string()
}

fn parse_sentinel_entry(v: &serde_yaml::Value) -> Option<String> {
    if let Some(s) = v.as_str() {
        return Some(if s.contains("://") { s.to_string() } else { format!("redis://{s}") });
    }
    let host = v.get("host").and_then(serde_yaml::Value::as_str)?;
    let port = v.get("port").and_then(yaml_as_usize).unwrap_or(26379) as u16;
    let mut parsed = url::Url::parse(&format!("redis://{host}:{port}")).ok()?;
    if let Some(pw) = v.get("password").and_then(serde_yaml::Value::as_str) {
        let _ = parsed.set_password(Some(pw));
    }
    Some(parsed.into())
}

fn extract_connects_to_name(v: &serde_yaml::Value) -> Option<String> {
    let db = v.get("database")?;
    if let Some(s) = db.as_str() {
        return Some(s.to_string());
    }
    db.get("writing").or_else(|| db.get("reading")).and_then(serde_yaml::Value::as_str).map(str::to_string)
}

/// Resolves a multi-database section like `production: { cable: { adapter: sqlite3, database: ... } }`
/// from `config/database.yml`.
fn load_named_database(root: &Path, env: &str, name: &str) -> std::result::Result<Option<DbConfig>, String> {
    let file = root.join("config/database.yml");
    if !file.exists() {
        return Ok(None);
    }
    let source = std::fs::read_to_string(&file).map_err(|e| e.to_string())?;
    let mut doc: serde_yaml::Value = serde_yaml::from_str(&source).map_err(|e| e.to_string())?;
    doc.apply_merge().map_err(|e| e.to_string())?;
    let Some(section) = doc.get(env).and_then(|e| e.get(name)) else {
        return Ok(None);
    };
    let mut wrapper = serde_yaml::Mapping::new();
    wrapper.insert(serde_yaml::Value::String(env.to_string()), section.clone());
    let serialized = serde_yaml::to_string(&serde_yaml::Value::Mapping(wrapper)).map_err(|e| e.to_string())?;
    DbConfig::from_yaml(root, &serialized, env).map(Some)
}

fn yaml_as_usize(v: &serde_yaml::Value) -> Option<usize> {
    match v {
        serde_yaml::Value::Number(n) => n.as_u64().and_then(|x| usize::try_from(x).ok()),
        serde_yaml::Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

fn parse_reconnect_attempts(v: &serde_yaml::Value) -> Vec<Duration> {
    match v {
        serde_yaml::Value::Number(n) => {
            let count = n.as_u64().unwrap_or(1) as usize;
            vec![Duration::ZERO; count]
        }
        serde_yaml::Value::Sequence(items) => items.iter().filter_map(parse_yaml_duration).collect(),
        serde_yaml::Value::String(s) => {
            if let Ok(n) = s.trim().parse::<usize>() {
                vec![Duration::ZERO; n]
            } else if let Some(d) = parse_duration(s) {
                vec![d]
            } else {
                vec![Duration::ZERO]
            }
        }
        _ => vec![Duration::ZERO],
    }
}

fn parse_yaml_duration(v: &serde_yaml::Value) -> Option<Duration> {
    match v {
        serde_yaml::Value::Number(n) => {
            let secs = n.as_f64()?;
            if secs.is_sign_negative() || !secs.is_finite() { None } else { Some(Duration::from_secs_f64(secs)) }
        }
        serde_yaml::Value::String(s) => parse_duration(s),
        _ => None,
    }
}

/// Parses a Rails-style duration string like `"0.1.seconds"`, `"1.day"`,
/// `"5.minutes"`, `"0.001.seconds"`, `"2.hours"`, `"1.week"`, or plain seconds (`"0.5"`).
pub fn parse_duration(raw: &str) -> Option<Duration> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(secs) = trimmed.parse::<f64>() {
        return (secs >= 0.0 && secs.is_finite()).then(|| Duration::from_secs_f64(secs));
    }
    let (amount_str, unit) = trimmed.rsplit_once('.')?;
    let amount: f64 = amount_str.trim().parse().ok()?;
    if amount < 0.0 || !amount.is_finite() {
        return None;
    }
    let multiplier = match unit.trim().to_ascii_lowercase().as_str() {
        "millisecond" | "milliseconds" | "ms" => 0.001,
        "second" | "seconds" | "sec" | "secs" => 1.0,
        "minute" | "minutes" | "min" | "mins" => 60.0,
        "hour" | "hours" => 3_600.0,
        "day" | "days" => 86_400.0,
        "week" | "weeks" => 604_800.0,
        _ => return None,
    };
    Some(Duration::from_secs_f64(amount * multiplier))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_rails_durations() {
        assert_eq!(parse_duration("0.1.seconds"), Some(Duration::from_millis(100)));
        assert_eq!(parse_duration("0.001.seconds"), Some(Duration::from_millis(1)));
        assert_eq!(parse_duration("1.day"), Some(Duration::from_hours(24)));
        assert_eq!(parse_duration("5.minutes"), Some(Duration::from_secs(300)));
        assert_eq!(parse_duration("2.hours"), Some(Duration::from_secs(7_200)));
        assert_eq!(parse_duration("1.week"), Some(Duration::from_hours(168)));
        assert_eq!(parse_duration("2.5"), Some(Duration::from_millis(2500)));
        assert_eq!(parse_duration("bogus"), None);
    }

    #[test]
    fn parses_cable_yml_and_defaults() {
        let yaml = "
development:
  adapter: async

test:
  adapter: test

production:
  adapter: solid_cable
  channel_prefix: myapp_prod
  polling_interval: 0.05.seconds
  message_retention: 5.minutes
  autotrim: false
  trim_batch_size: 1
  use_skip_locked: false
  reconnect_attempts: [0, 0.1.seconds, 1.second]
  writer_batch_size: 16
  writer_batch_delay: 0.002.seconds
  inline_broadcasts: true
  encrypt: true
";
        let root = Path::new("/tmp");
        let dev = CableEnvConfig::from_yaml(root, yaml, "development").unwrap().unwrap();
        assert_eq!(dev.adapter, "async");

        let prod = CableEnvConfig::from_yaml(root, yaml, "production").unwrap().unwrap();
        assert_eq!(prod.adapter, "solid_cable");
        assert_eq!(prod.channel_prefix.as_deref(), Some("myapp_prod"));
        assert_eq!(prod.solid_cable.polling_interval, Duration::from_millis(50));
        assert_eq!(prod.solid_cable.message_retention, Duration::from_secs(300));
        assert!(!prod.solid_cable.autotrim);
        // Solid Cable: trim_batch_size < 2 falls back to 100
        assert_eq!(prod.solid_cable.trim_batch_size, 100);
        assert!(!prod.solid_cable.use_skip_locked);
        assert_eq!(prod.solid_cable.reconnect_attempts, vec![Duration::ZERO, Duration::from_millis(100), Duration::from_secs(1)]);
        assert_eq!(prod.solid_cable.writer_batch_size, 16);
        assert_eq!(prod.solid_cable.writer_batch_delay, Duration::from_millis(2));
        assert!(prod.solid_cable.inline_broadcasts);
        assert!(prod.solid_cable.encrypt);
    }
}
