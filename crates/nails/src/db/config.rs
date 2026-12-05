//! `config/database.yml`: which database each environment uses.

use std::path::{Path, PathBuf};

use crate::error::{Error, Result};

/// Where to connect.
#[derive(Clone, Debug, PartialEq)]
pub enum Config {
    /// A SQLite file, or `:memory:`.
    Sqlite(PathBuf),
    /// A Postgres connection string: a `postgres://` URL or `key=value` pairs.
    Postgres(String),
}

impl Config {
    /// The config for `env`, like Rails: `DATABASE_URL` wins, then
    /// `DATABASE_PATH` (a SQLite file), then `config/database.yml`, then
    /// `storage/<env>.sqlite3`.
    pub fn load(root: &Path, env: &str) -> Result<Config> {
        if let Ok(url) = std::env::var("DATABASE_URL")
            && !url.is_empty()
        {
            return Self::from_url(root, &url);
        }
        if let Ok(path) = std::env::var("DATABASE_PATH") {
            return Ok(Config::Sqlite(PathBuf::from(path)));
        }
        Self::load_file(root, env)
    }

    /// `config/database.yml` alone, ignoring the environment variables. The
    /// test suite uses this, so a `DATABASE_URL` exported for development
    /// can never point it at a database it would wipe.
    pub fn load_file(root: &Path, env: &str) -> Result<Config> {
        let file = root.join("config/database.yml");
        if file.exists() {
            let source = std::fs::read_to_string(&file)?;
            return Self::from_yaml(root, &source, env).map_err(|e| Error::Other(format!("config/database.yml: {e}")));
        }
        Ok(Config::Sqlite(root.join(format!("storage/{env}.sqlite3"))))
    }

    /// `postgres://...`, `postgresql://...`, or `sqlite3:path`.
    pub fn from_url(root: &Path, url: &str) -> Result<Config> {
        if url.starts_with("postgres://") || url.starts_with("postgresql://") {
            Ok(Config::Postgres(url.to_string()))
        } else if let Some(path) = url.strip_prefix("sqlite3:").or_else(|| url.strip_prefix("sqlite:")) {
            Ok(Config::Sqlite(root.join(path.trim_start_matches("//"))))
        } else {
            Err(Error::Other(format!("DATABASE_URL must start with postgres://, postgresql:// or sqlite3: (got {url:?})")))
        }
    }

    pub fn from_yaml(root: &Path, source: &str, env: &str) -> std::result::Result<Config, String> {
        let mut doc: serde_yaml::Value = serde_yaml::from_str(source).map_err(|e| e.to_string())?;
        // `<<: *default`
        doc.apply_merge().map_err(|e| e.to_string())?;
        let env_section = doc.get(env).ok_or_else(|| format!("no `{env}` section"))?;
        // Support Rails 8 multi-database YAML (`production: { primary: {...}, cable: {...} }`).
        let section = if env_section.get("adapter").is_none() && env_section.get("url").is_none() {
            env_section.get("primary").unwrap_or(env_section)
        } else {
            env_section
        };
        let field = |key: &str| -> Option<String> {
            section.get(key).and_then(|v| match v {
                serde_yaml::Value::String(s) => Some(s.clone()),
                serde_yaml::Value::Number(n) => Some(n.to_string()),
                _ => None,
            })
        };
        if let Some(url) = field("url") {
            return Self::from_url(root, &url).map_err(|e| e.to_string());
        }
        let adapter = field("adapter").ok_or_else(|| format!("`{env}` has no adapter"))?;
        let database = field("database").ok_or_else(|| format!("`{env}` has no database"))?;
        match adapter.as_str() {
            "sqlite3" | "sqlite" => Ok(Config::Sqlite(if database == ":memory:" { database.into() } else { root.join(database) })),
            "postgresql" | "postgres" => {
                let mut parts = vec![format!("dbname={}", quote(&database))];
                for (key, name) in
                    [("host", "host"), ("port", "port"), ("username", "user"), ("password", "password"), ("sslmode", "sslmode"), ("sslrootcert", "sslrootcert")]
                {
                    if let Some(v) = field(key) {
                        parts.push(format!("{name}={}", quote(&v)));
                    }
                }
                Ok(Config::Postgres(parts.join(" ")))
            }
            other => Err(format!("unknown adapter {other:?} (expected sqlite3 or postgresql)")),
        }
    }

    /// How many requests may use the database at once, and so the most
    /// connections the server opens: `NAILS_MAX_THREADS`, then `pool:` in
    /// `config/database.yml`, then 5, as in Rails.
    pub fn pool(root: &Path, env: &str) -> usize {
        if let Some(n) = std::env::var("NAILS_MAX_THREADS").ok().and_then(|v| v.parse().ok()).filter(|&n| n > 0) {
            return n;
        }
        std::fs::read_to_string(root.join("config/database.yml")).ok().and_then(|source| pool_from_yaml(&source, env)).unwrap_or(5)
    }

    /// The database's name, for `db:create` / `db:drop` messages.
    pub fn name(&self) -> String {
        match self {
            Config::Sqlite(path) => path.display().to_string(),
            Config::Postgres(conninfo) => {
                if let Some((_, rest)) = conninfo.split_once("://") {
                    let path = rest.split_once('/').map_or_default(|(_, p)| p);
                    return path.split('?').next().unwrap_or_default().to_string();
                }
                conninfo.split(' ').find_map(|p| p.strip_prefix("dbname=")).map_or_default(|v| v.trim_matches('\'').to_string())
            }
        }
    }

    /// What to show in logs and `db:migrate:status`, without the password.
    pub fn describe(&self) -> String {
        match self {
            Config::Sqlite(path) => path.display().to_string(),
            Config::Postgres(conninfo) => redact(conninfo),
        }
    }
}

fn pool_from_yaml(source: &str, env: &str) -> Option<usize> {
    let mut doc: serde_yaml::Value = serde_yaml::from_str(source).ok()?;
    doc.apply_merge().ok()?;
    let env_section = doc.get(env)?;
    let section =
        if env_section.get("adapter").is_none() && env_section.get("url").is_none() { env_section.get("primary").unwrap_or(env_section) } else { env_section };
    section.get("pool")?.as_u64().and_then(|n| usize::try_from(n).ok()).filter(|&n| n > 0)
}

/// Quotes a libpq `key=value` value.
fn quote(v: &str) -> String {
    format!("'{}'", v.replace('\\', "\\\\").replace('\'', "\\'"))
}

fn redact(conninfo: &str) -> String {
    if let Some(rest) = conninfo.split_once("://").map(|(_, r)| r)
        && let Some((credentials, host)) = rest.split_once('@')
    {
        let scheme = &conninfo[..conninfo.len() - rest.len()];
        let user = credentials.split(':').next().unwrap_or_default();
        return format!("{scheme}{user}@{host}");
    }
    conninfo.split(' ').filter(|p| !p.starts_with("password=")).collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    const YAML: &str = "
default: &default
  adapter: postgresql
  host: localhost
  username: wes
  pool: 10

development:
  <<: *default
  database: blog_development

test:
  adapter: sqlite3
  database: storage/test.sqlite3

production:
  url: postgres://app:secret@db.internal/blog
";

    #[test]
    fn reads_each_environment() {
        let root = Path::new("/app");
        assert_eq!(Config::from_yaml(root, YAML, "development").unwrap(), Config::Postgres("dbname='blog_development' host='localhost' user='wes'".into()));
        assert_eq!(Config::from_yaml(root, YAML, "test").unwrap(), Config::Sqlite("/app/storage/test.sqlite3".into()));
        let production = Config::from_yaml(root, YAML, "production").unwrap();
        assert_eq!(production, Config::Postgres("postgres://app:secret@db.internal/blog".into()));
        assert_eq!(production.describe(), "postgres://app@db.internal/blog");
        assert_eq!(production.name(), "blog");
        assert_eq!(Config::from_yaml(root, YAML, "development").unwrap().name(), "blog_development");
        assert!(Config::from_yaml(root, YAML, "staging").is_err());
    }

    #[test]
    fn reads_the_pool_size() {
        assert_eq!(pool_from_yaml(YAML, "development"), Some(10));
        assert_eq!(pool_from_yaml(YAML, "test"), None);
        assert_eq!(pool_from_yaml("production:\n  pool: 0\n", "production"), None);
    }

    #[test]
    fn redacts_key_value_passwords() {
        assert_eq!(Config::Postgres("dbname='x' password='p'".into()).describe(), "dbname='x'");
    }

    #[test]
    fn reads_multi_db_primary_config() {
        let multi = "
production:
  primary:
    adapter: sqlite3
    database: storage/production.sqlite3
    pool: 12
  cable:
    adapter: sqlite3
    database: storage/production_cable.sqlite3
    pool: 5
";
        let root = Path::new("/app");
        assert_eq!(Config::from_yaml(root, multi, "production").unwrap(), Config::Sqlite("/app/storage/production.sqlite3".into()));
        assert_eq!(pool_from_yaml(multi, "production"), Some(12));
    }
}
