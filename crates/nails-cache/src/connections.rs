//! Shard connection routing (`SolidCache::Connections::Unmanaged`, `Single`, `Sharded`).

use std::collections::BTreeMap;

use nails::cache::CacheError;
use nails::db::{Config as DbConfig, Connection};
use nails::error::{Error, Result};

use crate::configuration::ConnectionConfig;
use crate::maglev_hash::MaglevHash;
use crate::schema::with_cache_connection;

/// Manages database shard routing for [`crate::SolidCacheStore`].
#[derive(Clone, Debug)]
pub enum Connections {
    /// Uses Nails' primary database connection directly.
    Unmanaged,
    /// Uses a single dedicated database shard.
    Single { name: String, db: DbConfig },
    /// Uses multiple database shards routed by [`MaglevHash`].
    Sharded { names: Vec<String>, dbs: BTreeMap<String, DbConfig>, consistent_hash: MaglevHash },
}

impl Connections {
    /// Builds [`Connections`] from [`ConnectionConfig`] and optional subset `shard_options`
    /// (port of `SolidCache::Connections.from_config`).
    pub fn from_config(config: &ConnectionConfig, shard_options: Option<&[String]>) -> Result<Self> {
        let has_options = shard_options.is_some_and(|s| !s.is_empty());
        if !has_options && !config.is_sharded() {
            return Ok(Connections::Unmanaged);
        }

        let configured_keys = config.shard_keys();
        let names: Vec<String> = match shard_options {
            Some(explicit) if !explicit.is_empty() => explicit.to_vec(),
            _ => configured_keys.clone(),
        };

        let unknown: Vec<&str> = names.iter().filter(|n| !configured_keys.contains(n)).map(String::as_str).collect();
        if !unknown.is_empty() {
            let label = if unknown.len() == 1 { "shard" } else { "shards" };
            return Err(Error::Cache(CacheError::InvalidArgument(format!("Unknown {label}: {}", unknown.join(", ")))));
        }

        if names.len() == 1 {
            let name = names.into_iter().next().expect("1 shard");
            let db = config.db_for(&name).expect("validated shard").clone();
            Ok(Connections::Single { name, db })
        } else {
            let mut dbs = BTreeMap::new();
            for name in &names {
                dbs.insert(name.clone(), config.db_for(name).expect("validated shard").clone());
            }
            let consistent_hash = MaglevHash::new(names.iter().cloned())?;
            Ok(Connections::Sharded { names, dbs, consistent_hash })
        }
    }

    pub fn count(&self) -> usize {
        match self {
            Connections::Unmanaged | Connections::Single { .. } => 1,
            Connections::Sharded { names, .. } => names.len(),
        }
    }

    pub fn names(&self) -> Vec<String> {
        match self {
            Connections::Unmanaged => vec!["default".to_string()],
            Connections::Single { name, .. } => vec![name.clone()],
            Connections::Sharded { names, .. } => names.clone(),
        }
    }

    /// Returns the shard name responsible for `key`.
    pub fn shard_for(&self, key: &[u8]) -> &str {
        match self {
            Connections::Unmanaged => "default",
            Connections::Single { name, .. } => name.as_str(),
            Connections::Sharded { consistent_hash, .. } => consistent_hash.node(key),
        }
    }

    /// Returns the `DbConfig` for `shard`, or `None` for the primary database.
    pub fn db_for(&self, shard: &str) -> Option<&DbConfig> {
        match self {
            Connections::Unmanaged => None,
            Connections::Single { db, .. } => Some(db),
            Connections::Sharded { dbs, .. } => dbs.get(shard),
        }
    }

    /// Executes `f` against the connection for `shard`.
    pub fn with<T>(&self, shard: &str, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        with_cache_connection(self.db_for(shard), f)
    }

    /// Executes `f` against the shard connection responsible for `key`, passing `(shard_name, conn)`.
    pub fn with_connection_for<T>(&self, key: &[u8], f: impl FnOnce(&str, &Connection) -> Result<T>) -> Result<T> {
        let shard = self.shard_for(key);
        self.with(shard, |conn| f(shard, conn))
    }

    /// Executes `f` once for each shard, passing `(shard_name, conn)`.
    pub fn with_each<T>(&self, mut f: impl FnMut(&str, &Connection) -> Result<T>) -> Result<Vec<(String, T)>> {
        let mut results = Vec::with_capacity(self.count());
        for name in self.names() {
            let val = self.with(&name, |conn| f(&name, conn))?;
            results.push((name, val));
        }
        Ok(results)
    }

    /// Groups items by their assigned shard name (`Connections#assign`).
    pub fn assign<I>(&self, items: Vec<I>, key_fn: impl Fn(&I) -> &[u8]) -> BTreeMap<String, Vec<I>> {
        let mut grouped: BTreeMap<String, Vec<I>> = BTreeMap::new();
        for item in items {
            let shard = self.shard_for(key_fn(&item)).to_string();
            grouped.entry(shard).or_default().push(item);
        }
        grouped
    }

    /// Ensures the `solid_cache_entries` table exists on every configured shard.
    pub fn ensure_tables(&self) -> Result<()> {
        for name in self.names() {
            crate::schema::ensure_table(self.db_for(&name))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_unknown_shards() {
        let mut map = BTreeMap::new();
        map.insert("shard1".into(), DbConfig::Sqlite(":memory:".into()));
        map.insert("shard2".into(), DbConfig::Sqlite(":memory:".into()));
        let cfg = ConnectionConfig::Sharded(map);

        assert!(Connections::from_config(&cfg, Some(&["shard1".into()])).is_ok());
        let err = Connections::from_config(&cfg, Some(&["shard3".into()])).unwrap_err();
        assert!(err.to_string().contains("Unknown shard: shard3"));
    }
}
