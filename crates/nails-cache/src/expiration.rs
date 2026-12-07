//! FIFO entry expiration (`SolidCache::Entry::Expiration`, `SolidCache::Store::Expiry`,
//! and `SolidCache::ExpiryJob`).

use std::time::Duration;

use chrono::TimeDelta;
use nails::DateTime;
use nails::db::{Connection, ToValue};
use nails::error::Result;
use nails::jobs::{Job, JobCtx};
use rand::RngExt;
use rand::seq::SliceRandom;
use serde::{Deserialize, Serialize};

use crate::connections::Connections;
use crate::encryption::LazyEncryptor;
use crate::entry;
use crate::size;

/// For every write, Solid Cache attempts to delete `EXPIRY_MULTIPLIER` times as many
/// records so there is downward pressure on cache size while expired data exists.
pub const EXPIRY_MULTIPLIER: usize = 2;

/// Options controlling a single expiration pass.
#[derive(Clone, Copy, Debug)]
pub struct ExpiryLimits {
    pub max_age: Option<Duration>,
    pub max_entries: Option<i64>,
    pub max_size: Option<i64>,
    pub size_estimate_samples: usize,
}

/// Expires up to `count` entries from `conn` if the cache exceeds `max_entries` or
/// `max_size`, or if entries are older than `max_age` (`SolidCache::Entry.expire`).
pub fn expire(conn: &Connection, count: usize, limits: ExpiryLimits, encryptor: &LazyEncryptor) -> Result<usize> {
    if count == 0 {
        return Ok(0);
    }
    let ids = expiry_candidate_ids(conn, count, limits, encryptor)?;
    if ids.is_empty() {
        return Ok(0);
    }
    entry::delete_ids(conn, &ids)
}

fn cache_full(conn: &Connection, limits: ExpiryLimits, encryptor: &LazyEncryptor) -> Result<bool> {
    if let Some(max_entries) = limits.max_entries
        && max_entries < entry::id_range(conn)?
    {
        return Ok(true);
    }
    if let Some(max_size) = limits.max_size
        && max_size < size::estimated_size(conn, limits.size_estimate_samples, encryptor)?
    {
        return Ok(true);
    }
    Ok(false)
}

fn expiry_candidate_ids(conn: &Connection, count: usize, limits: ExpiryLimits, encryptor: &LazyEncryptor) -> Result<Vec<i64>> {
    let full = cache_full(conn, limits, encryptor)?;
    if !full && limits.max_age.is_none() {
        return Ok(Vec::new());
    }

    // Retrieve 3x as many candidate IDs and randomly sample `count` of them to
    // reduce lock/deletion overlap across concurrent expiry operations.
    let retrieve_count = (count.saturating_mul(3)) as i64;

    let mut candidate_ids: Vec<i64> = if full {
        let rows = conn.query("SELECT id FROM solid_cache_entries ORDER BY id ASC LIMIT ?", &[retrieve_count.to_value()])?;
        rows.iter().map(|r| r.get_index::<i64>(0)).collect::<Result<Vec<_>>>()?
    } else {
        let max_age = limits.max_age.expect("checked above");
        let delta = TimeDelta::from_std(max_age).unwrap_or_default();
        let min_created_at: DateTime = nails::now() - delta;

        // Records ordered by `id` are in `created_at` order, avoiding a `created_at` index.
        let rows = conn.query("SELECT id, created_at FROM solid_cache_entries ORDER BY id ASC LIMIT ?", &[retrieve_count.to_value()])?;
        let mut expired = Vec::new();
        for row in rows {
            let id: i64 = row.get_index(0)?;
            let created_at: DateTime = row.get_index(1)?;
            if created_at < min_created_at {
                expired.push(id);
            }
        }
        expired
    };

    if candidate_ids.len() <= count {
        return Ok(candidate_ids);
    }

    let mut rng = rand::rng();
    candidate_ids.shuffle(&mut rng);
    candidate_ids.truncate(count);
    Ok(candidate_ids)
}

/// Computes the number of expiry batches to schedule for `writes` writes
/// (`SolidCache::Store::Expiry#expiry_batches`).
pub fn expiry_batches(writes: usize, expiry_batch_size: usize) -> usize {
    let mut rng = rand::rng();
    expiry_batches_with_sample(writes, expiry_batch_size, rng.random::<f64>())
}

/// Deterministic version of [`expiry_batches`] taking a `[0.0, 1.0)` random sample.
pub fn expiry_batches_with_sample(writes: usize, expiry_batch_size: usize, sample: f64) -> usize {
    let batch_size = expiry_batch_size.max(1) as f64;
    let expires_per_write = (1.0 / batch_size) * (EXPIRY_MULTIPLIER as f64);
    let expected = (writes as f64) * expires_per_write;
    let mut batches = expected.floor() as usize;
    let overflow_batch_chance = expected - (batches as f64);
    if sample < overflow_batch_chance {
        batches += 1;
    }
    batches
}

/// Active Job task enqueued when `expiry_method == ExpiryMethod::Job`
/// (`SolidCache::ExpiryJob`).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExpiryJob {
    pub count: usize,
    pub shard: Option<String>,
    pub max_age_secs: Option<u64>,
    pub max_entries: Option<i64>,
    pub max_size: Option<i64>,
}

impl Job for ExpiryJob {
    fn name() -> &'static str {
        "SolidCache::ExpiryJob"
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        let cfg = crate::active_config();
        let connections = Connections::from_config(&cfg.connections, cfg.shards.as_deref())?;
        let encryptor = LazyEncryptor::new(cfg.encrypt, cfg.encryption_key);
        let limits = ExpiryLimits {
            max_age: self.max_age_secs.map(Duration::from_secs),
            max_entries: self.max_entries,
            max_size: self.max_size,
            size_estimate_samples: cfg.size_estimate_samples,
        };
        let shard_name = self.shard.as_deref().unwrap_or("default");
        connections.with(shard_name, |conn| {
            let _ = expire(conn, self.count, limits, &encryptor)?;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expiry_batches_matches_solid_cache_math() {
        // expiry_batch_size = 3 -> expires_per_write = 2/3 = 0.6667
        assert_eq!(expiry_batches_with_sample(1, 3, 0.0), 1);
        assert_eq!(expiry_batches_with_sample(1, 3, 0.5), 1);
        assert_eq!(expiry_batches_with_sample(1, 3, 0.7), 0);

        // expiry_batch_size = 20 -> expires_per_write = 0.1
        // 8 writes -> expected 0.8 -> 1 when sample < 0.8
        assert_eq!(expiry_batches_with_sample(8, 20, 0.25), 1);
        // 24 writes -> expected 2.4 -> 3 when sample < 0.4, 2 otherwise
        assert_eq!(expiry_batches_with_sample(24, 20, 0.24), 3);
        assert_eq!(expiry_batches_with_sample(24, 20, 0.5), 2);

        // expiry_batch_size = 6 -> expires_per_write = 1/3 = 0.3333
        assert_eq!(expiry_batches_with_sample(1, 6, 0.417), 0);
        assert_eq!(expiry_batches_with_sample(1, 6, 0.33), 1);
    }
}
