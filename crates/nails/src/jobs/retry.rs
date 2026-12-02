//! Retry, discard, and backoff policies (`ActiveJob::Exceptions`).

use std::time::Duration;

/// Rails' default jitter factor (15%).
pub const DEFAULT_JITTER: f64 = 0.15;

/// Rails' default fixed retry delay (`wait: 3.seconds`).
pub const DEFAULT_RETRY_WAIT: Duration = Duration::from_secs(3);

/// Cap computed retry delays at 30 days so `Attempts::Unlimited` + polynomial
/// or exponential backoff can never overflow `i64` / `chrono::TimeDelta`.
const MAX_RETRY_DELAY_SECS: f64 = 30.0 * 86_400.0;

/// What to do when `Job::perform` returns an `Err`.
#[derive(Debug, Clone, PartialEq)]
pub enum OnError {
    /// Leave the job failed (`failed_at` set) and run `after_discard`.
    Fail,
    /// Quietly discard the job (not marked failed) and run `after_discard`.
    Discard,
    /// Reschedule according to [`RetryPolicy`] (or fail + `after_discard` once exhausted).
    Retry(RetryPolicy),
}

impl OnError {
    pub fn discard() -> Self {
        OnError::Discard
    }

    pub fn fail() -> Self {
        OnError::Fail
    }

    /// Retry up to `attempts` total executions with `wait` backoff.
    pub fn retry(wait: Backoff, attempts: u32) -> Self {
        OnError::Retry(RetryPolicy::new(wait, Attempts::Max(attempts)))
    }

    /// Retry with Rails' `:polynomially_longer` backoff (`attempts^4 + jitter + 2s`).
    pub fn retry_polynomial(attempts: u32) -> Self {
        Self::retry(Backoff::polynomial(), attempts)
    }

    /// Retry with a fixed delay plus Rails' default 15% jitter.
    pub fn retry_fixed(delay: Duration, attempts: u32) -> Self {
        Self::retry(Backoff::fixed(delay), attempts)
    }
}

/// Configuration for `OnError::Retry` (replaces Rails' `retry_on` options).
#[derive(Debug, Clone, PartialEq)]
pub struct RetryPolicy {
    /// Counter key in `exception_executions`, like Rails' per-`retry_on` counters.
    pub bucket: &'static str,
    pub wait: Backoff,
    pub attempts: Attempts,
    pub queue: Option<String>,
    pub priority: Option<i32>,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self { bucket: "default", wait: Backoff::fixed(DEFAULT_RETRY_WAIT), attempts: Attempts::Max(5), queue: None, priority: None }
    }
}

impl RetryPolicy {
    pub fn new(wait: Backoff, attempts: Attempts) -> Self {
        Self { wait, attempts, ..Self::default() }
    }

    pub fn bucket(mut self, bucket: &'static str) -> Self {
        self.bucket = bucket;
        self
    }

    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = Some(queue.into());
        self
    }

    pub fn priority(mut self, priority: i32) -> Self {
        self.priority = Some(priority);
        self
    }

    pub fn unlimited(mut self) -> Self {
        self.attempts = Attempts::Unlimited;
        self
    }

    pub fn into_action(self) -> OnError {
        OnError::Retry(self)
    }
}

/// Maximum attempts for a [`RetryPolicy`] (including the initial attempt, like Rails).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Attempts {
    Max(u32),
    Unlimited,
}

impl Attempts {
    /// Returns whether another retry is allowed after `bucket_executions` failures.
    pub fn allows_retry(self, bucket_executions: u32) -> bool {
        match self {
            Attempts::Unlimited => true,
            Attempts::Max(max) => bucket_executions < max,
        }
    }
}

/// Backoff delay strategy with optional random jitter.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Backoff {
    /// Fixed delay plus random jitter in `[0, delay * jitter)`.
    Fixed { delay: Duration, jitter: f64 },
    /// Rails' `:polynomially_longer`: `(executions^4) + rand * (executions^4) * jitter + 2s`.
    Polynomial { jitter: f64 },
    /// `base * 2^(executions - 1)`, capped at `max`, plus random jitter.
    Exponential { base: Duration, max: Duration, jitter: f64 },
    /// Exact delay with no jitter.
    Custom(Duration),
}

impl Backoff {
    pub fn fixed(delay: Duration) -> Self {
        Backoff::Fixed { delay, jitter: DEFAULT_JITTER }
    }

    pub fn polynomial() -> Self {
        Backoff::Polynomial { jitter: DEFAULT_JITTER }
    }

    pub fn exponential(base: Duration, max: Duration) -> Self {
        Backoff::Exponential { base, max, jitter: DEFAULT_JITTER }
    }

    pub fn with_jitter(self, jitter: f64) -> Self {
        let jitter = jitter.max(0.0);
        match self {
            Backoff::Fixed { delay, .. } => Backoff::Fixed { delay, jitter },
            Backoff::Polynomial { .. } => Backoff::Polynomial { jitter },
            Backoff::Exponential { base, max, .. } => Backoff::Exponential { base, max, jitter },
            Backoff::Custom(d) => Backoff::Custom(d),
        }
    }

    /// Computes the retry delay for `executions` (1-based) using a random jitter
    /// draw in `[0.0, 1.0)`. Never overflows even with `Attempts::Unlimited`.
    pub fn compute(&self, executions: u32) -> Duration {
        let r = random_unit_f64();
        self.compute_with_random(executions, r)
    }

    /// Deterministic delay calculation for testing, with `rand_unit` in `[0.0, 1.0)`.
    pub fn compute_with_random(&self, executions: u32, rand_unit: f64) -> Duration {
        let r = rand_unit.clamp(0.0, 1.0);
        let secs = match *self {
            Backoff::Fixed { delay, jitter } => {
                let base = delay.as_secs_f64();
                base + jitter_amount(base, jitter, r)
            }
            Backoff::Polynomial { jitter } => {
                let n = executions.max(1) as u64;
                let base = n.saturating_pow(4).min(MAX_RETRY_DELAY_SECS as u64) as f64;
                base + jitter_amount(base, jitter, r) + 2.0
            }
            Backoff::Exponential { base, max, jitter } => {
                let exp = executions.saturating_sub(1).min(30);
                let factor = (1u64 << exp) as f64;
                let raw = (base.as_secs_f64() * factor).min(max.as_secs_f64());
                raw + jitter_amount(raw, jitter, r)
            }
            Backoff::Custom(delay) => delay.as_secs_f64(),
        };
        let clamped = if secs.is_finite() { secs.clamp(0.0, MAX_RETRY_DELAY_SECS) } else { MAX_RETRY_DELAY_SECS };
        Duration::from_secs_f64(clamped)
    }
}

fn jitter_amount(delay: f64, jitter: f64, rand_unit: f64) -> f64 {
    if jitter <= 0.0 || !jitter.is_finite() { 0.0 } else { rand_unit * delay * jitter }
}

fn random_unit_f64() -> f64 {
    let mut bytes = [0u8; 8];
    rand::fill(&mut bytes);
    let bits = u64::from_le_bytes(bytes) >> 11;
    (bits as f64) / ((1u64 << 53) as f64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn polynomial_backoff_matches_rails_and_saturates() {
        let b = Backoff::polynomial();
        assert_eq!(b.compute_with_random(1, 0.0), Duration::from_secs(3));
        assert_eq!(b.compute_with_random(2, 0.0), Duration::from_secs(18));
        assert_eq!(b.compute_with_random(3, 0.0), Duration::from_secs(83));
        // With 15% jitter at r = 1.0: 16 + 2.4 + 2 = 20.4s
        let with_jitter = b.compute_with_random(2, 1.0);
        assert!((with_jitter.as_secs_f64() - 20.4).abs() < 1e-6);
        // Huge execution count must saturate cleanly without overflow panic
        let huge = b.compute_with_random(u32::MAX, 1.0);
        assert_eq!(huge, Duration::from_secs_f64(MAX_RETRY_DELAY_SECS));
    }
}
