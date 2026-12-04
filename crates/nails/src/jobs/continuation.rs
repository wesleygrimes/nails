//! Resumable multi-step jobs (`ActiveJob::Continuable` / `ActiveJob::Continuation`).

use std::time::{Duration, Instant};

use chrono::NaiveDate;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::jobs::envelope::JobError;

/// Per-job continuation settings, mirroring `ActiveJob::Continuable` class attributes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContinuationConfig {
    /// Maximum times the job may be resumed (`None` = unlimited, Rails default).
    pub max_resumptions: Option<u32>,
    /// Delay before re-executing a resumed job (default: 5 seconds, Rails default).
    pub resume_wait: Duration,
    /// Optional queue override on resume.
    pub resume_queue: Option<String>,
    /// Optional priority override on resume.
    pub resume_priority: Option<i32>,
    /// Automatically resume when a non-continuation error occurs after progress
    /// was made in this execution (default: `true`, Rails default).
    pub resume_errors_after_advancing: bool,
}

impl Default for ContinuationConfig {
    fn default() -> Self {
        Self { max_resumptions: None, resume_wait: Duration::from_secs(5), resume_queue: None, resume_priority: None, resume_errors_after_advancing: true }
    }
}

/// Persisted continuation progress stored inside `JobEnvelope::continuation`.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct ContinuationState {
    #[serde(default)]
    pub completed: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<(String, serde_json::Value)>,
}

/// Cursor types that support [`Step::advance`] / [`Step::advance_from`] (Rails' `succ`).
pub trait Advanceable: Sized {
    fn next_cursor(&self) -> Option<Self>;
}

impl Advanceable for i32 {
    fn next_cursor(&self) -> Option<Self> {
        self.checked_add(1)
    }
}

impl Advanceable for i64 {
    fn next_cursor(&self) -> Option<Self> {
        self.checked_add(1)
    }
}

impl Advanceable for u32 {
    fn next_cursor(&self) -> Option<Self> {
        self.checked_add(1)
    }
}

impl Advanceable for u64 {
    fn next_cursor(&self) -> Option<Self> {
        self.checked_add(1)
    }
}

impl Advanceable for usize {
    fn next_cursor(&self) -> Option<Self> {
        self.checked_add(1)
    }
}

impl Advanceable for NaiveDate {
    fn next_cursor(&self) -> Option<Self> {
        self.succ_opt()
    }
}

impl<T: Advanceable> Advanceable for Option<T> {
    fn next_cursor(&self) -> Option<Self> {
        self.as_ref().and_then(|v| v.next_cursor().map(Some))
    }
}

type CheckpointFn<'a> = &'a dyn Fn(&ContinuationState) -> Result<()>;

/// Handle passed to a `ctx.step*` closure (`ActiveJob::Continuation::Step`).
pub struct Step<'a, C> {
    name: String,
    initial_cursor: C,
    cursor: C,
    resumed: bool,
    completed: &'a [String],
    check_stop: CheckpointFn<'a>,
}

impl<C: Serialize + PartialEq> Step<'_, C> {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn cursor(&self) -> &C {
        &self.cursor
    }

    pub fn is_resumed(&self) -> bool {
        self.resumed
    }

    pub fn is_advanced(&self) -> bool {
        self.cursor != self.initial_cursor
    }

    /// Updates the cursor and performs a cooperative checkpoint.
    pub fn set(&mut self, cursor: C) -> Result<()> {
        self.cursor = cursor;
        self.checkpoint()
    }

    /// Checks for open transactions and worker stop signals without changing the cursor.
    pub fn checkpoint(&self) -> Result<()> {
        if crate::record::has_open_transaction() {
            return Err(Error::Job(JobError::Checkpoint("Cannot checkpoint job with open transactions".into())));
        }
        let serialized = serde_json::to_value(&self.cursor)
            .map_err(|e| Error::Job(JobError::Serialization(format!("could not serialize cursor for step '{}': {e}", self.name))))?;
        let state = ContinuationState { completed: self.completed.to_vec(), current: Some((self.name.clone(), serialized)) };
        (self.check_stop)(&state)
    }
}

impl<C: Advanceable + Serialize + PartialEq> Step<'_, C> {
    /// Advances the cursor by one (`succ`) and checkpoints.
    pub fn advance(&mut self) -> Result<()> {
        let next = self.cursor.next_cursor().ok_or_else(|| Error::Job(JobError::InvalidStep(format!("cannot advance cursor for step '{}'", self.name))))?;
        self.set(next)
    }

    /// Advances the cursor from `from` (e.g. `record.id` when iterating non-contiguous IDs)
    /// and checkpoints.
    pub fn advance_from(&mut self, from: C) -> Result<()> {
        let next = from.next_cursor().ok_or_else(|| Error::Job(JobError::InvalidStep(format!("cannot advance cursor for step '{}'", self.name))))?;
        self.set(next)
    }
}

/// Internal runtime state tracking a single job execution's steps and validation.
pub(crate) struct ContinuationRunner {
    completed: Vec<String>,
    current: Option<(String, serde_json::Value)>,
    encountered: Vec<String>,
    advanced: bool,
    running_step: bool,
    isolating: bool,
    job_class: String,
    job_id: String,
}

impl ContinuationRunner {
    pub(crate) fn new(state: ContinuationState, job_class: String, job_id: String) -> Self {
        Self {
            completed: state.completed,
            current: state.current,
            encountered: Vec::new(),
            advanced: false,
            running_step: false,
            isolating: false,
            job_class,
            job_id,
        }
    }

    pub(crate) fn is_started(&self) -> bool {
        !self.completed.is_empty() || self.current.is_some()
    }

    pub(crate) fn is_advanced(&self) -> bool {
        self.advanced
    }

    pub(crate) fn state(&self) -> ContinuationState {
        ContinuationState { completed: self.completed.clone(), current: self.current.clone() }
    }

    pub(crate) fn description(&self) -> String {
        if let Some((name, cursor)) = &self.current {
            format!("at '{name}', cursor '{cursor}'")
        } else if let Some(last) = self.completed.last() {
            format!("after '{last}'")
        } else {
            "not started".into()
        }
    }

    fn validate_step(&self, name: &str) -> Result<()> {
        if self.encountered.iter().any(|s| s == name) {
            return Err(Error::Job(JobError::InvalidStep(format!("Step '{name}' has already been encountered"))));
        }
        if self.running_step {
            let cur = self.current.as_ref().map_or("unknown", |(n, _)| n.as_str());
            return Err(Error::Job(JobError::InvalidStep(format!("Step '{name}' is nested inside step '{cur}'"))));
        }
        if let Some((cur, _)) = &self.current
            && cur != name
            && !self.completed.iter().any(|s| s == name)
        {
            return Err(Error::Job(JobError::InvalidStep(format!("Step '{name}' found, expected to resume from '{cur}'"))));
        }
        if self.completed.len() > self.encountered.len() && self.completed[self.encountered.len()] != name {
            return Err(Error::Job(JobError::InvalidStep(format!("Step '{name}' found, expected to see '{}'", self.completed[self.encountered.len()]))));
        }
        Ok(())
    }

    pub(crate) fn run_step<C, F>(&mut self, name: &str, start: C, isolated: bool, check_stop: CheckpointFn<'_>, f: F) -> Result<()>
    where
        C: Serialize + DeserializeOwned + PartialEq + 'static,
        F: FnOnce(&mut Step<'_, C>) -> Result<()>,
    {
        self.validate_step(name)?;
        self.encountered.push(name.to_string());

        if self.completed.iter().any(|s| s == name) {
            crate::log(format!("[ActiveJob] [{}] [{}] Step '{name}' skipped {}", self.job_class, self.job_id, self.job_class));
            return Ok(());
        }

        self.isolating |= isolated;
        if self.isolating && self.advanced {
            if crate::record::has_open_transaction() {
                return Err(Error::Job(JobError::Checkpoint("Cannot checkpoint job with open transactions".into())));
            }
            crate::log(format!(
                "[ActiveJob] [{}] [{}] Interrupted {} (Job ID: {}) {} (isolating)",
                self.job_class,
                self.job_id,
                self.job_class,
                self.job_id,
                self.description()
            ));
            return Err(Error::Job(JobError::Interrupted { reason: "isolating".into() }));
        }

        let (initial_cursor, initial_clone, start_json, resumed) = match &self.current {
            Some((cur_name, raw)) if cur_name == name => {
                let decoded: C = serde_json::from_value(raw.clone())
                    .map_err(|e| Error::Job(JobError::Deserialization(format!("could not deserialize cursor for step '{name}': {e}"))))?;
                let initial_clone: C = serde_json::from_value(raw.clone())
                    .map_err(|e| Error::Job(JobError::Deserialization(format!("could not deserialize cursor for step '{name}': {e}"))))?;
                (decoded, initial_clone, raw.clone(), true)
            }
            _ => {
                let serialized = serde_json::to_value(&start)
                    .map_err(|e| Error::Job(JobError::Serialization(format!("could not serialize start cursor for step '{name}': {e}"))))?;
                let initial_clone: C = serde_json::from_value(serialized.clone())
                    .map_err(|e| Error::Job(JobError::Deserialization(format!("could not deserialize start cursor for step '{name}': {e}"))))?;
                self.current = Some((name.to_string(), serialized.clone()));
                (start, initial_clone, serialized, false)
            }
        };

        if resumed {
            crate::log(format!(
                "[ActiveJob] [{}] [{}] Step '{name}' resumed from cursor '{start_json}' for {} (Job ID: {})",
                self.job_class, self.job_id, self.job_class, self.job_id
            ));
        } else {
            crate::log(format!("[ActiveJob] [{}] [{}] Step '{name}' started for {} (Job ID: {})", self.job_class, self.job_id, self.job_class, self.job_id));
        }

        struct RunningGuard<'a>(&'a mut bool);
        impl Drop for RunningGuard<'_> {
            fn drop(&mut self) {
                *self.0 = false;
            }
        }

        self.running_step = true;
        let running_guard = RunningGuard(&mut self.running_step);
        let started = Instant::now();
        let mut step = Step { name: name.to_string(), initial_cursor: initial_clone, cursor: initial_cursor, resumed, completed: &self.completed, check_stop };
        let outcome = f(&mut step);
        drop(running_guard);

        let step_advanced = step.is_advanced();
        let elapsed = started.elapsed().as_secs_f64() * 1000.0;

        match outcome {
            Ok(()) => {
                self.completed.push(name.to_string());
                self.current = None;
                self.advanced = true;
                crate::log(format!(
                    "[ActiveJob] [{}] [{}] Step '{name}' completed for {} (Job ID: {}) in {elapsed:.1}ms",
                    self.job_class, self.job_id, self.job_class, self.job_id
                ));
                Ok(())
            }
            Err(Error::Job(JobError::Interrupted { reason })) => {
                self.advanced |= step_advanced;
                let final_cursor_json = serde_json::to_value(&step.cursor)
                    .map_err(|e| Error::Job(JobError::Serialization(format!("could not serialize cursor for step '{name}': {e}"))))?;
                self.current = Some((name.to_string(), final_cursor_json.clone()));
                crate::log(format!(
                    "[ActiveJob] [{}] [{}] Step '{name}' interrupted at cursor '{final_cursor_json}' for {} (Job ID: {}) in {elapsed:.1}ms",
                    self.job_class, self.job_id, self.job_class, self.job_id
                ));
                crate::log(format!(
                    "[ActiveJob] [{}] [{}] Interrupted {} (Job ID: {}) {} ({reason})",
                    self.job_class,
                    self.job_id,
                    self.job_class,
                    self.job_id,
                    self.description()
                ));
                Err(Error::Job(JobError::Interrupted { reason }))
            }
            Err(e) => {
                self.advanced |= step_advanced;
                let final_cursor_json = serde_json::to_value(&step.cursor)
                    .map_err(|se| Error::Job(JobError::Serialization(format!("could not serialize cursor for step '{name}': {se}"))))?;
                self.current = Some((name.to_string(), final_cursor_json.clone()));
                crate::log(format!(
                    "[ActiveJob] [{}] [{}] Error during step '{name}' at cursor '{final_cursor_json}' for {} (Job ID: {}) in {elapsed:.1}ms: {} ({e})",
                    self.job_class,
                    self.job_id,
                    self.job_class,
                    self.job_id,
                    e.class_name()
                ));
                Err(e)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn never_stop(_: &ContinuationState) -> Result<()> {
        Ok(())
    }

    #[test]
    fn advanceable_primitives_dates_and_options() {
        assert_eq!(0i32.next_cursor(), Some(1));
        assert_eq!(i32::MAX.next_cursor(), None);
        assert_eq!(41i64.next_cursor(), Some(42));
        assert_eq!(i64::MAX.next_cursor(), None);
        assert_eq!(0u32.next_cursor(), Some(1));
        assert_eq!(u32::MAX.next_cursor(), None);
        assert_eq!(9u64.next_cursor(), Some(10));
        assert_eq!(u64::MAX.next_cursor(), None);
        assert_eq!(0usize.next_cursor(), Some(1));
        assert_eq!(usize::MAX.next_cursor(), None);

        let d = NaiveDate::from_ymd_opt(2026, 7, 6).unwrap();
        assert_eq!(d.next_cursor(), NaiveDate::from_ymd_opt(2026, 7, 7));
        assert_eq!(NaiveDate::MAX.next_cursor(), None);

        assert_eq!(None::<i64>.next_cursor(), None);
        assert_eq!(Some(10i64).next_cursor(), Some(Some(11)));
        assert_eq!(Some(i64::MAX).next_cursor(), None);
    }

    #[test]
    fn nested_step_validation_returns_invalid_step() {
        let mut runner = ContinuationRunner::new(ContinuationState::default(), "NestedJob".into(), "job-1".into());
        runner.running_step = true;
        runner.current = Some(("outer_step".into(), serde_json::Value::Null));

        let err = runner.run_step("inner_step", (), false, &never_stop, |_| Ok(())).unwrap_err();
        assert!(
            matches!(&err, Error::Job(JobError::InvalidStep(msg)) if msg == "Step 'inner_step' is nested inside step 'outer_step'"),
            "unexpected error: {err:?}"
        );
    }

    #[test]
    fn all_four_validations_return_invalid_step() {
        // 1. Duplicate step name
        let mut runner = ContinuationRunner::new(ContinuationState::default(), "DupJob".into(), "job-1".into());
        runner.run_step("dup", (), false, &never_stop, |_| Ok(())).unwrap();
        let err = runner.run_step("dup", (), false, &never_stop, |_| Ok(())).unwrap_err();
        assert!(matches!(&err, Error::Job(JobError::InvalidStep(m)) if m == "Step 'dup' has already been encountered"));

        // 2. Nested step (running_step = true)
        let mut runner = ContinuationRunner::new(ContinuationState::default(), "NestedJob".into(), "job-2".into());
        runner.running_step = true;
        runner.current = Some(("outer".into(), serde_json::Value::Null));
        let err = runner.run_step("inner", (), false, &never_stop, |_| Ok(())).unwrap_err();
        assert!(matches!(&err, Error::Job(JobError::InvalidStep(m)) if m == "Step 'inner' is nested inside step 'outer'"));

        // 3. Unexpected resume step
        let state = ContinuationState { completed: vec![], current: Some(("iterating".into(), serde_json::json!(2))) };
        let mut runner = ContinuationRunner::new(state, "ResumeJob".into(), "job-3".into());
        let err = runner.run_step("unexpected", (), false, &never_stop, |_| Ok(())).unwrap_err();
        assert!(matches!(&err, Error::Job(JobError::InvalidStep(m)) if m == "Step 'unexpected' found, expected to resume from 'iterating'"));

        // 4. Unexpected completed step order
        let state = ContinuationState { completed: vec!["one".into(), "two".into(), "three".into()], current: None };
        let mut runner = ContinuationRunner::new(state, "OrderJob".into(), "job-4".into());
        runner.run_step("one", (), false, &never_stop, |_| Ok(())).unwrap();
        runner.run_step("two", (), false, &never_stop, |_| Ok(())).unwrap();
        let err = runner.run_step("two_and_a_half", (), false, &never_stop, |_| Ok(())).unwrap_err();
        assert!(matches!(&err, Error::Job(JobError::InvalidStep(m)) if m == "Step 'two_and_a_half' found, expected to see 'three'"));
    }

    #[test]
    fn bad_persisted_cursor_returns_deserialization_error() {
        let state = ContinuationState { completed: vec![], current: Some(("scan".into(), serde_json::json!("not-an-int"))) };
        let mut runner = ContinuationRunner::new(state, "ScanJob".into(), "job-5".into());
        let err = runner.run_step("scan", 0i64, false, &never_stop, |_| Ok(())).unwrap_err();
        assert!(matches!(err, Error::Job(JobError::Deserialization(_))), "expected Deserialization error, got {err:?}");
        assert!(!runner.running_step, "running_step must remain false after deserialization failure");
    }

    #[test]
    fn error_after_step_set_persists_latest_cursor_and_marks_advanced() {
        let mut runner = ContinuationRunner::new(ContinuationState::default(), "ErrJob".into(), "job-6".into());
        let err = runner
            .run_step("work", 0i64, false, &never_stop, |step| {
                assert!(!step.is_resumed());
                assert!(!step.is_advanced());
                step.set(7)?;
                assert!(step.is_advanced());
                Err(Error::Other("transient boom".into()))
            })
            .unwrap_err();
        assert!(matches!(err, Error::Other(_)));
        assert!(runner.is_advanced());
        assert_eq!(runner.state().current, Some(("work".into(), serde_json::json!(7))));
        assert_eq!(runner.description(), "at 'work', cursor '7'");
    }

    #[test]
    // `Step::advance` as a path is not general enough over the step's lifetime; the closure is required.
    #[allow(clippy::redundant_closure_for_method_calls)]
    fn advance_overflow_returns_invalid_step() {
        let mut runner = ContinuationRunner::new(ContinuationState::default(), "OverflowJob".into(), "job-7".into());
        let err = runner.run_step("edge", i32::MAX, false, &never_stop, |step| step.advance()).unwrap_err();
        assert!(matches!(err, Error::Job(JobError::InvalidStep(_))), "expected InvalidStep, got {err:?}");
    }

    #[test]
    fn state_json_round_trip() {
        let empty = ContinuationState::default();
        assert_eq!(serde_json::to_value(&empty).unwrap(), serde_json::json!({ "completed": [] }));
        assert_eq!(serde_json::from_value::<ContinuationState>(serde_json::json!({})).unwrap(), empty);

        let mid = ContinuationState { completed: vec!["a".into()], current: Some(("b".into(), serde_json::json!([1, 2]))) };
        let json = serde_json::to_string(&mid).unwrap();
        assert_eq!(serde_json::from_str::<ContinuationState>(&json).unwrap(), mid);
    }
}
