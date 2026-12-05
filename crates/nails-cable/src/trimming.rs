//! Probabilistic message trimming (`SolidCable::Trimming`) and the standalone
//! [`TrimJob`] (`SolidCable::TrimJob < ActiveJob::Base`).

use nails::error::Result;
use nails::jobs::{Job, JobCtx};
use rand::RngExt;
use serde::{Deserialize, Serialize};

use crate::active_config;
use crate::message;

/// For every write performed, Solid Cable attempts to delete `TRIM_MULTIPLIER`
/// times as many expired rows so downward pressure keeps the table bounded.
pub const TRIM_MULTIPLIER: usize = 2;

/// Computes how many trim batches to run for `count` newly written messages
/// (`SolidCable::Trimming#trim_batches`).
pub fn trim_batches(count: usize, trim_batch_size: usize) -> usize {
    let batch_size = trim_batch_size.max(2) as f64;
    let trims_per_write = (1.0 / batch_size) * (TRIM_MULTIPLIER as f64);
    let total = (count as f64) * trims_per_write;
    let mut batches = total.floor() as usize;
    let overflow_chance = total - (batches as f64);
    if overflow_chance > 0.0 && rand::rng().random::<f64>() < overflow_chance {
        batches += 1;
    }
    batches
}

/// Active Job task that deletes one batch of expired rows from `solid_cable_messages`
/// (`SolidCable::TrimJob`).
///
/// Useful when `autotrim: false` and trimming is scheduled out of band (for
/// example via `nails-queue` recurring schedules or `TrimJob::default().perform_later()`).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TrimJob {
    pub trim_batch_size: Option<usize>,
}

impl TrimJob {
    pub fn with_batch_size(size: usize) -> Self {
        Self { trim_batch_size: Some(size) }
    }
}

impl Job for TrimJob {
    fn name() -> &'static str {
        "SolidCable::TrimJob"
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        let cfg = active_config();
        let batch_size = self.trim_batch_size.unwrap_or(cfg.trim_batch_size);
        let _ = message::trim(cfg.database.as_ref(), cfg.message_retention, batch_size, cfg.use_skip_locked)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_trim_batches_when_integer_multiple() {
        // count = 2, trim_batch_size = 2 => 2 * (1/2 * 2) = 2.0 exactly
        assert_eq!(trim_batches(2, 2), 2);
        // count = 1, trim_batch_size = 2 => 1 * (1/2 * 2) = 1.0 exactly
        assert_eq!(trim_batches(1, 2), 1);
        assert_eq!(trim_batches(0, 100), 0);
    }
}
