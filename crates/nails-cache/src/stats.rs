//! Cache statistics (`SolidCache::Store::Stats`).

use std::collections::BTreeMap;
use std::time::Duration;

use nails::db::Connection;
use nails::error::Result;

use crate::connections::Connections;
use crate::entry;

/// Per-shard statistics returned inside [`SolidCacheStats`].
#[derive(Clone, Debug, PartialEq)]
pub struct ShardStats {
    pub max_age: Option<Duration>,
    pub oldest_age: Option<Duration>,
    pub max_entries: Option<i64>,
    pub entries: i64,
}

/// Top-level statistics returned by [`crate::SolidCacheStore::stats`].
#[derive(Clone, Debug, PartialEq)]
pub struct SolidCacheStats {
    pub connections: usize,
    pub connection_stats: BTreeMap<String, ShardStats>,
}

pub(crate) fn collect_stats(connections: &Connections, max_age: Option<Duration>, max_entries: Option<i64>) -> Result<SolidCacheStats> {
    let per_shard = connections.with_each(|_shard, conn| shard_stats(conn, max_age, max_entries))?;
    let mut connection_stats = BTreeMap::new();
    for (name, stats) in per_shard {
        connection_stats.insert(name, stats);
    }
    Ok(SolidCacheStats { connections: connections.count(), connection_stats })
}

fn shard_stats(conn: &Connection, max_age: Option<Duration>, max_entries: Option<i64>) -> Result<ShardStats> {
    let oldest = entry::oldest_created_at(conn)?;
    let oldest_age = oldest.map(|dt| {
        let diff = nails::now() - dt;
        diff.to_std().unwrap_or(Duration::ZERO)
    });
    let entries = entry::id_range(conn)?;
    Ok(ShardStats { max_age, oldest_age, max_entries, entries })
}
