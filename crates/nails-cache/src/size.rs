//! Outlier-aware and moving-average cache byte-size estimation
//! (`SolidCache::Entry::Size::Estimate` and `MovingAverageEstimate`).
//!
//! Direct port of `app/models/solid_cache/entry/size/estimate.rb` and
//! `moving_average_estimate.rb`.

use nails::db::{Connection, ToValue};
use nails::error::Result;
use rand::RngExt;

use crate::encryption::LazyEncryptor;
use crate::entry::{self, KEY_HASH_MAX, KEY_HASH_MIN};

/// Key under which moving-average size estimates are persisted in the cache itself.
pub const ESTIMATES_KEY: &[u8] = b"__solid_cache_entry_size_moving_average_estimates";
pub const MAX_RETAINED_ESTIMATES: usize = 50;
pub const TARGET_SAMPLED_FRACTION: f64 = 0.0005;

/// Single-pass size estimate combining the `N` largest outlier rows with a
/// random `key_hash` range sample of the remaining rows (`SolidCache::Entry::Size::Estimate`).
#[derive(Clone, Debug)]
pub struct Estimate {
    samples: usize,
    max_records: i64,
    outliers_size: i64,
    outliers_count: i64,
    outliers_cutoff: Option<i64>,
    sampled_fraction: f64,
    non_outlier_estimated_size: i64,
}

impl Estimate {
    pub fn compute(conn: &Connection, samples: usize) -> Result<Self> {
        let mut rng = rand::rng();
        Self::compute_with_rng(conn, samples, &mut rng)
    }

    pub fn compute_with_rng<R: rand::Rng + ?Sized>(conn: &Connection, samples: usize, rng: &mut R) -> Result<Self> {
        let max_records = entry::id_range(conn)?;

        let rows = conn.query(
            "SELECT SUM(byte_size), COUNT(*), MIN(byte_size) FROM (SELECT byte_size FROM solid_cache_entries ORDER BY byte_size DESC LIMIT ?) AS largest_byte_sizes",
            &[(samples as i64).to_value()],
        )?;

        let (outliers_size, outliers_count, outliers_cutoff) = if let Some(row) = rows.first() {
            let sum: Option<i64> = row.get_index(0)?;
            let count: i64 = row.get_index(1)?;
            let min: Option<i64> = row.get_index(2)?;
            match sum {
                Some(s) => (s, count, min),
                None => (0, 0, None),
            }
        } else {
            (0, 0, None)
        };

        let sampled_fraction = if max_records <= samples as i64 { 0.0 } else { (samples as f64 / (max_records - samples as i64) as f64).min(1.0) };

        let non_outlier_estimated_size = if sampled_fraction == 0.0 {
            0
        } else if let Some(cutoff) = outliers_cutoff {
            let (range_start, range_end) = sample_range(sampled_fraction, rng);
            let sample_sum: Option<i64> = conn.query_row(
                "SELECT SUM(byte_size) FROM solid_cache_entries WHERE key_hash >= ? AND key_hash <= ? AND byte_size <= ?",
                &[range_start.to_value(), range_end.to_value(), cutoff.to_value()],
            )?;
            let sampled_non_outlier_size = sample_sum.unwrap_or(0);
            (sampled_non_outlier_size as f64 / sampled_fraction).round() as i64
        } else {
            0
        };

        Ok(Self { samples, max_records, outliers_size, outliers_count, outliers_cutoff, sampled_fraction, non_outlier_estimated_size })
    }

    pub fn samples(&self) -> usize {
        self.samples
    }

    pub fn max_records(&self) -> i64 {
        self.max_records
    }

    pub fn size(&self) -> i64 {
        self.outliers_size + self.non_outlier_estimated_size
    }

    pub fn is_exact(&self) -> bool {
        self.outliers_count < self.samples as i64 || (self.sampled_fraction - 1.0).abs() < f64::EPSILON
    }

    pub fn outliers_cutoff(&self) -> Option<i64> {
        self.outliers_cutoff
    }
}

/// Moving-average cache size estimate persisted under [`ESTIMATES_KEY`]
/// (`SolidCache::Entry::Size::MovingAverageEstimate`).
#[derive(Clone, Debug)]
pub struct MovingAverageEstimate {
    samples: usize,
    estimate: Estimate,
    size: i64,
}

impl MovingAverageEstimate {
    pub fn compute(conn: &Connection, samples: usize, encryptor: &LazyEncryptor) -> Result<Self> {
        let mut rng = rand::rng();
        Self::compute_with_rng(conn, samples, encryptor, &mut rng)
    }

    pub fn compute_with_rng<R: rand::Rng + ?Sized>(conn: &Connection, samples: usize, encryptor: &LazyEncryptor, rng: &mut R) -> Result<Self> {
        let estimate = Estimate::compute_with_rng(conn, samples, rng)?;
        let retained = retained_estimates(estimate.max_records(), samples);

        let mut values = previous_values(conn, encryptor)?;
        values.push(estimate.size());
        if values.len() > retained {
            let drain_count = values.len() - retained;
            values.drain(..drain_count);
        }

        let sum: i128 = values.iter().map(|&v| i128::from(v)).sum();
        let size = (sum as f64 / values.len() as f64).round() as i64;
        write_values(conn, &values, encryptor)?;

        Ok(Self { samples, estimate, size })
    }

    pub fn samples(&self) -> usize {
        self.samples
    }

    pub fn size(&self) -> i64 {
        self.size
    }

    pub fn is_exact(&self) -> bool {
        self.estimate.is_exact()
    }
}

/// Convenience wrapper matching `SolidCache::Entry.estimated_size(samples:)`.
pub fn estimated_size(conn: &Connection, samples: usize, encryptor: &LazyEncryptor) -> Result<i64> {
    Ok(MovingAverageEstimate::compute(conn, samples, encryptor)?.size())
}

fn previous_values(conn: &Connection, encryptor: &LazyEncryptor) -> Result<Vec<i64>> {
    let Some(bytes) = entry::read(conn, ESTIMATES_KEY, encryptor)? else {
        return Ok(Vec::new());
    };
    let text = String::from_utf8_lossy(&bytes);
    if text.is_empty() {
        return Ok(Vec::new());
    }
    Ok(text.split('|').filter_map(|part| part.trim().parse::<i64>().ok()).collect())
}

fn write_values(conn: &Connection, values: &[i64], encryptor: &LazyEncryptor) -> Result<()> {
    let joined = values.iter().map(ToString::to_string).collect::<Vec<_>>().join("|");
    entry::write(conn, ESTIMATES_KEY, joined.as_bytes(), encryptor)
}

fn retained_estimates(max_records: i64, samples: usize) -> usize {
    let samples = samples.max(1) as i64;
    let for_fraction = ((max_records / samples) as f64 * TARGET_SAMPLED_FRACTION).floor().max(0.0) as usize + 1;
    for_fraction.min(MAX_RETAINED_ESTIMATES)
}

fn sample_range<R: rand::Rng + ?Sized>(sampled_fraction: f64, rng: &mut R) -> (i64, i64) {
    if (sampled_fraction - 1.0).abs() < f64::EPSILON || sampled_fraction >= 1.0 {
        return (KEY_HASH_MIN, KEY_HASH_MAX);
    }
    let full_span = u128::from(u64::MAX);
    let range_size = ((full_span as f64) * sampled_fraction) as u128;
    let max_offset = full_span.saturating_sub(range_size);
    let offset = if max_offset == 0 { 0 } else { rng.random_range(0..=(max_offset as u64)) };
    let start = (i128::from(KEY_HASH_MIN) + i128::from(offset)) as i64;
    let end = (i128::from(start) + (range_size as i128)).min(i128::from(KEY_HASH_MAX)) as i64;
    (start, end)
}
