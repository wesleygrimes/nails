//! Adapter-agnostic concurrency limit configuration (`Job::concurrency`).
//!
//! Backends such as `nails-queue` enforce these limits using database-backed
//! semaphores; external queue adapters can map them to their own locking primitives.

use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Default semaphore hold duration (`SolidQueue::ConcurrencyControls::DEFAULT_CONCURRENCY_DURATION`).
pub const DEFAULT_CONCURRENCY_DURATION: Duration = Duration::from_secs(180);

/// Behavior when a job's concurrency limit has no free slot (`limits_concurrency(..., on_conflict:)`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnConflict {
    /// Block the job until a slot opens or `duration` expires (`:block`, default).
    #[default]
    Block,
    /// Silently discard the job instead of enqueueing or retrying it (`:discard`).
    Discard,
}

impl OnConflict {
    pub fn as_str(self) -> &'static str {
        match self {
            OnConflict::Block => "block",
            OnConflict::Discard => "discard",
        }
    }

    pub fn parse(raw: Option<&str>) -> Self {
        match raw {
            Some("discard") => OnConflict::Discard,
            _ => OnConflict::Block,
        }
    }
}

/// Per-job concurrency limit returned by [`crate::jobs::Job::concurrency`]
/// (`limits_concurrency(key:, to:, duration:, group:, on_conflict:)`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConcurrencyLimit {
    pub key: String,
    pub group: Option<String>,
    pub limit: u32,
    pub duration: Duration,
    pub on_conflict: OnConflict,
}

impl ConcurrencyLimit {
    pub fn new(key: impl Into<String>) -> Self {
        Self { key: key.into(), group: None, limit: 1, duration: DEFAULT_CONCURRENCY_DURATION, on_conflict: OnConflict::Block }
    }

    pub fn group(mut self, group: impl Into<String>) -> Self {
        self.group = Some(group.into());
        self
    }

    pub fn limit(mut self, to: u32) -> Self {
        self.limit = to.max(1);
        self
    }

    pub fn duration(mut self, duration: Duration) -> Self {
        self.duration = if duration.is_zero() { Duration::from_secs(1) } else { duration };
        self
    }

    pub fn on_conflict(mut self, on_conflict: OnConflict) -> Self {
        self.on_conflict = on_conflict;
        self
    }

    /// Namespaced semaphore key matching Solid Queue's `group/key` (defaulting
    /// `group` to the job's wire class name).
    pub fn full_key(&self, default_group: &str) -> String {
        let group = self.group.as_deref().unwrap_or(default_group);
        if self.key.is_empty() { group.to_string() } else { format!("{group}/{}", self.key) }
    }
}
