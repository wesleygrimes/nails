//! Comprehensive integration tests for Nails Active Job Continuations
//! (`ActiveJob::Continuable`, `Continuation`, `Step`, and `Validation`).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use chrono::NaiveDate;
use nails::Jobs;
use nails::db::ToValue;
use nails::jobs::backend::{ExecutionOutcome, execute_envelope};
use nails::jobs::{Attempts, ContinuationConfig, ContinuationState, JobEnvelope};
use nails::prelude::*;
use nails::record::with_connection;
use nails::testing::travel;
use nails_queue::work_off;
use serde::{Deserialize, Serialize};
use tempfile::TempDir;

// ---------------------------------------------------------------------------
// Shared test harness (process-global DB & job registry, per-run event log)
// ---------------------------------------------------------------------------

static INIT: OnceLock<TempDir> = OnceLock::new();
static DB_LOCK: Mutex<()> = Mutex::new(());
static RUN_SEQ: AtomicUsize = AtomicUsize::new(1);
static EVENTS: OnceLock<Mutex<BTreeMap<usize, Vec<String>>>> = OnceLock::new();
static DISCARDED: OnceLock<Mutex<BTreeMap<usize, Vec<String>>>> = OnceLock::new();

fn next_run() -> usize {
    RUN_SEQ.fetch_add(1, Ordering::SeqCst)
}

fn record_event(run: usize, event: impl Into<String>) {
    EVENTS.get_or_init(Default::default).lock().unwrap().entry(run).or_default().push(event.into());
}

fn events(run: usize) -> Vec<String> {
    EVENTS.get_or_init(Default::default).lock().unwrap().get(&run).cloned().unwrap_or_default()
}

fn record_discard(run: usize, class_and_msg: impl Into<String>) {
    DISCARDED.get_or_init(Default::default).lock().unwrap().entry(run).or_default().push(class_and_msg.into());
}

fn discards(run: usize) -> Vec<String> {
    DISCARDED.get_or_init(Default::default).lock().unwrap().get(&run).cloned().unwrap_or_default()
}

fn setup() {
    INIT.get_or_init(|| {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db = tmp.path().join("continuations.sqlite3");
        nails::record::establish_connection(&db);
        let mut jobs = Jobs::default();
        nails_queue::install(&mut jobs);
        jobs.register::<LinearJob>()
            .register::<RangeCursorJob>()
            .register::<SparseIdCursorJob>()
            .register::<NestedCursorJob>()
            .register::<CursorlessCheckpointJob>()
            .register::<StatefulAttributesJob>()
            .register::<IsolatedStepsJob>()
            .register::<ResumeOnErrorJob>()
            .register::<NoResumeOnErrorJob>()
            .register::<LimitedResumesJob>()
            .register::<TxCheckpointJob>()
            .register::<TxAdvanceJob>()
            .register::<TxBetweenStepsJob>()
            .register::<DuplicateStepJob>()
            .register::<ChangedOrderJob>()
            .register::<WrongResumeStepJob>()
            .register::<BadCursorJob>()
            .register::<DateCursorJob>()
            .register::<OptionCursorJob>()
            .register::<PlainRetryStateRestoreJob>()
            .register::<PreStepInterruptJob>();
        nails::jobs::install(jobs);
        tmp
    });
}

fn make_envelope<J: Job>(job: &J) -> JobEnvelope {
    JobEnvelope {
        job_id: format!("job-{}", next_run()),
        provider_job_id: None,
        job_class: J::name().to_string(),
        queue_name: job.queue().to_string(),
        priority: job.priority().unwrap_or(0),
        arguments: serde_json::to_value(job).expect("serialize job"),
        executions: 0,
        reclaims: 0,
        exception_executions: BTreeMap::new(),
        enqueued_at: Some(nails::now()),
        scheduled_at: None,
        continuation: None,
        resumptions: 0,
        metadata: BTreeMap::new(),
        concurrency_key: None,
        concurrency_limit: None,
        concurrency_duration_secs: None,
        concurrency_on_conflict: None,
        extensions: BTreeMap::new(),
    }
}

type StopPredicate = Arc<dyn Fn(Option<&JobEnvelope>) -> Option<String> + Send + Sync>;

fn stop_after_step(step_name: &'static str, reason: &'static str) -> StopPredicate {
    Arc::new(move |env: Option<&JobEnvelope>| {
        let cont = env?.continuation.as_ref()?;
        if cont.current.is_none() && cont.completed.last().map(String::as_str) == Some(step_name) { Some(reason.into()) } else { None }
    })
}

fn stop_during_step(step_name: &'static str, cursor: serde_json::Value, reason: &'static str) -> StopPredicate {
    Arc::new(move |env: Option<&JobEnvelope>| {
        let cont = env?.continuation.as_ref()?;
        match &cont.current {
            Some((name, cur)) if name == step_name && *cur == cursor => Some(reason.into()),
            _ => None,
        }
    })
}

fn db_job_state(id: i64) -> (i64, i64, bool, bool, Option<String>) {
    with_connection(|c| {
        let rows =
            c.query("SELECT attempts, resumptions, finished_at IS NOT NULL, failed_at IS NOT NULL, last_error FROM nails_jobs WHERE id = ?", &[id.to_value()])?;
        Ok((rows[0].get_index(0)?, rows[0].get_index(1)?, rows[0].get_index(2)?, rows[0].get_index(3)?, rows[0].get_index(4)?))
    })
    .unwrap()
}

// ---------------------------------------------------------------------------
// 1 & 2: Multi-step linear job & interrupting between steps
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct LinearJob {
    run: usize,
}

impl Job for LinearJob {
    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        record_event(self.run, format!("perform(resumptions={})", ctx.resumptions));
        ctx.step("step_one", |step| {
            record_event(self.run, format!("step_one(resumed={})", step.is_resumed()));
            Ok(())
        })?;
        ctx.step("step_two", |step| {
            record_event(self.run, format!("step_two(resumed={})", step.is_resumed()));
            Ok(())
        })?;
        ctx.step("step_three", |step| {
            record_event(self.run, format!("step_three(resumed={})", step.is_resumed()));
            Ok(())
        })?;
        Ok(())
    }
}

#[test]
fn multi_step_job_runs_to_completion_in_one_execution() {
    setup();
    let _guard = DB_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let run = next_run();

    let id: i64 = LinearJob { run }.perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();
    assert_eq!(work_off().unwrap(), 1);
    assert_eq!(db_job_state(id), (1, 0, true, false, None));
    assert_eq!(events(run), vec!["perform(resumptions=0)", "step_one(resumed=false)", "step_two(resumed=false)", "step_three(resumed=false)"]);
}

#[test]
fn interrupting_between_steps_skips_completed_and_does_not_checkpoint_first_or_after_last() {
    setup();
    let run = next_run();
    let env = make_envelope(&LinearJob { run });

    // Interrupt after step_one -> step_two & step_three must NOT run yet.
    let outcome = execute_envelope(env, "Test", Some(stop_after_step("step_one", "stopping")));
    let env2 = match outcome {
        ExecutionOutcome::Rescheduled { envelope, is_resume, .. } => {
            assert!(is_resume);
            assert_eq!(envelope.continuation, Some(ContinuationState { completed: vec!["step_one".into()], current: None }));
            assert_eq!(envelope.resumptions, 0);
            envelope
        }
        other => panic!("expected Rescheduled, got {other:?}"),
    };
    assert_eq!(events(run), vec!["perform(resumptions=0)", "step_one(resumed=false)"]);

    // On resume, even if a stopping predicate always fires, the FIRST executed step
    // (step_two, since step_one is skipped) must NOT auto-checkpoint before running;
    // the auto-checkpoint fires BEFORE step_three instead!
    let always_stop: StopPredicate = Arc::new(|_| Some("stopping".into()));
    let outcome2 = execute_envelope(env2, "Test", Some(always_stop));
    let env3 = match outcome2 {
        ExecutionOutcome::Rescheduled { envelope, is_resume, .. } => {
            assert!(is_resume);
            assert_eq!(envelope.continuation, Some(ContinuationState { completed: vec!["step_one".into(), "step_two".into()], current: None }));
            assert_eq!(envelope.resumptions, 1);
            envelope
        }
        other => panic!("expected Rescheduled before step_three, got {other:?}"),
    };
    assert_eq!(events(run), vec!["perform(resumptions=0)", "step_one(resumed=false)", "perform(resumptions=1)", "step_two(resumed=false)"]);

    // Final execution: even if stopping fires after step_three, there is no checkpoint after the last step.
    let outcome3 = execute_envelope(env3, "Test", Some(stop_after_step("step_three", "stopping")));
    assert!(matches!(outcome3, ExecutionOutcome::Finished { .. }), "expected Finished, got {outcome3:?}");
    assert_eq!(
        events(run),
        vec![
            "perform(resumptions=0)",
            "step_one(resumed=false)",
            "perform(resumptions=1)",
            "step_two(resumed=false)",
            "perform(resumptions=2)",
            "step_three(resumed=false)",
        ]
    );
}

// ---------------------------------------------------------------------------
// 3: Mid-step cursors: step_from + advance(), advance_from(), set(), checkpoint()
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct RangeCursorJob {
    run: usize,
    total: i64,
}

impl Job for RangeCursorJob {
    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        ctx.step_from("iterate", 0i64, |step| {
            record_event(self.run, format!("enter(cursor={},resumed={},advanced={})", step.cursor(), step.is_resumed(), step.is_advanced()));
            let start = *step.cursor();
            for i in start..self.total {
                record_event(self.run, format!("item:{i}"));
                step.advance()?;
                assert!(step.is_advanced());
            }
            Ok(())
        })
    }
}

#[test]
fn interrupt_mid_step_with_advance_resumes_from_exact_cursor() {
    setup();
    let run = next_run();
    let env = make_envelope(&RangeCursorJob { run, total: 5 });

    // Interrupt right after item 2 advances cursor to 3.
    let outcome = execute_envelope(env, "Test", Some(stop_during_step("iterate", serde_json::json!(3), "stopping")));
    let env2 = match outcome {
        ExecutionOutcome::Rescheduled { envelope, is_resume, .. } => {
            assert!(is_resume);
            assert_eq!(envelope.continuation, Some(ContinuationState { completed: vec![], current: Some(("iterate".into(), serde_json::json!(3))) }));
            envelope
        }
        other => panic!("expected Rescheduled, got {other:?}"),
    };
    assert_eq!(events(run), vec!["enter(cursor=0,resumed=false,advanced=false)", "item:0", "item:1", "item:2"]);

    // Resume and finish items 3 and 4.
    let outcome2 = execute_envelope(env2, "Test", None);
    assert!(matches!(outcome2, ExecutionOutcome::Finished { .. }));
    assert_eq!(
        events(run),
        vec!["enter(cursor=0,resumed=false,advanced=false)", "item:0", "item:1", "item:2", "enter(cursor=3,resumed=true,advanced=false)", "item:3", "item:4",]
    );
}

#[derive(Serialize, Deserialize)]
struct SparseIdCursorJob {
    run: usize,
    ids: Vec<i64>,
}

impl Job for SparseIdCursorJob {
    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        ctx.step_advancing("rename", 0i64, |step| {
            let mut sorted = self.ids.clone();
            sorted.sort();
            let start = *step.cursor();
            record_event(self.run, format!("start={start},resumed={}", step.is_resumed()));
            for id in sorted.into_iter().filter(|&id| id >= start) {
                record_event(self.run, format!("id:{id}"));
                step.advance_from(id)?;
            }
            Ok(())
        })
    }
}

#[test]
fn interrupt_mid_step_with_advance_from_non_contiguous_ids() {
    setup();
    let run = next_run();
    let env = make_envelope(&SparseIdCursorJob { run, ids: vec![123, 432, 6565, 3243, 234, 13, 22] });

    // Interrupt after record 432 advances cursor to 433.
    let outcome = execute_envelope(env, "Test", Some(stop_during_step("rename", serde_json::json!(433), "stopping")));
    let env2 = match outcome {
        ExecutionOutcome::Rescheduled { envelope, .. } => {
            assert_eq!(envelope.continuation, Some(ContinuationState { completed: vec![], current: Some(("rename".into(), serde_json::json!(433))) }));
            envelope
        }
        other => panic!("expected Rescheduled, got {other:?}"),
    };
    assert_eq!(events(run), vec!["start=0,resumed=false", "id:13", "id:22", "id:123", "id:234", "id:432"]);

    let outcome2 = execute_envelope(env2, "Test", None);
    assert!(matches!(outcome2, ExecutionOutcome::Finished { .. }));
    assert_eq!(events(run), vec!["start=0,resumed=false", "id:13", "id:22", "id:123", "id:234", "id:432", "start=433,resumed=true", "id:3243", "id:6565"]);
}

#[derive(Serialize, Deserialize)]
struct NestedCursorJob {
    run: usize,
    buckets: Vec<Vec<String>>,
}

impl Job for NestedCursorJob {
    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        ctx.step_from("nested", [0usize, 0usize], |step| {
            record_event(self.run, format!("resume={}:{:?}", step.is_resumed(), step.cursor()));
            loop {
                let [outer, inner] = *step.cursor();
                if outer >= self.buckets.len() {
                    break;
                }
                if inner >= self.buckets[outer].len() {
                    step.set([outer + 1, 0])?;
                    continue;
                }
                record_event(self.run, self.buckets[outer][inner].clone());
                step.set([outer, inner + 1])?;
            }
            Ok(())
        })
    }
}

#[test]
fn interrupt_mid_step_with_set_composite_cursor() {
    setup();
    let run = next_run();
    let env =
        make_envelope(&NestedCursorJob { run, buckets: vec![vec!["a0".into(), "a1".into(), "a2".into()], vec!["b0".into()], vec!["c0".into(), "c1".into()]] });

    let outcome = execute_envelope(env, "Test", Some(stop_during_step("nested", serde_json::json!([0, 2]), "stopping")));
    let env2 = match outcome {
        ExecutionOutcome::Rescheduled { envelope, .. } => envelope,
        other => panic!("expected Rescheduled, got {other:?}"),
    };
    assert_eq!(events(run), vec!["resume=false:[0, 0]", "a0", "a1"]);

    let outcome2 = execute_envelope(env2, "Test", None);
    assert!(matches!(outcome2, ExecutionOutcome::Finished { .. }));
    assert_eq!(events(run), vec!["resume=false:[0, 0]", "a0", "a1", "resume=true:[0, 2]", "a2", "b0", "c0", "c1"]);
}

static CURSORLESS_REMAINING: OnceLock<Mutex<BTreeMap<usize, Vec<String>>>> = OnceLock::new();

#[derive(Serialize, Deserialize)]
struct CursorlessCheckpointJob {
    run: usize,
}

impl Job for CursorlessCheckpointJob {
    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        ctx.step("delete", |step| {
            record_event(self.run, format!("delete(resumed={})", step.is_resumed()));
            loop {
                let next = {
                    let mut map = CURSORLESS_REMAINING.get_or_init(Default::default).lock().unwrap();
                    let list = map.entry(self.run).or_default();
                    if list.is_empty() { None } else { Some(list.remove(0)) }
                };
                let Some(item) = next else { break };
                record_event(self.run, format!("deleted:{item}"));
                step.checkpoint()?;
            }
            Ok(())
        })
    }
}

#[test]
fn cursorless_step_interrupts_and_resumes_via_checkpoint() {
    setup();
    let run = next_run();
    CURSORLESS_REMAINING.get_or_init(Default::default).lock().unwrap().insert(run, vec!["x".into(), "y".into(), "z".into()]);

    let env = make_envelope(&CursorlessCheckpointJob { run });
    let outcome = execute_envelope(env, "Test", Some(stop_during_step("delete", serde_json::Value::Null, "stopping")));
    let env2 = match outcome {
        ExecutionOutcome::Rescheduled { envelope, .. } => envelope,
        other => panic!("expected Rescheduled, got {other:?}"),
    };
    assert_eq!(events(run), vec!["delete(resumed=false)", "deleted:x"]);

    let outcome2 = execute_envelope(env2, "Test", None);
    assert!(matches!(outcome2, ExecutionOutcome::Finished { .. }));
    assert_eq!(events(run), vec!["delete(resumed=false)", "deleted:x", "delete(resumed=true)", "deleted:y", "deleted:z"]);
}

// ---------------------------------------------------------------------------
// 4: Persisting mutated `&mut self` fields across resumptions
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct StatefulAttributesJob {
    run: usize,
    accumulated: Vec<String>,
    checksum: u64,
}

impl Job for StatefulAttributesJob {
    fn continuation_config() -> ContinuationConfig {
        ContinuationConfig { resume_wait: Duration::from_secs(1), ..Default::default() }
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        ctx.step("gather", |_| {
            self.accumulated.push("alpha".into());
            self.checksum += 10;
            Ok(())
        })?;
        // Isolated step forces a full DB serialize -> reschedule -> deserialize round-trip!
        ctx.step_isolated("transform", (), |_| {
            self.accumulated.push("beta".into());
            self.checksum += 20;
            Ok(())
        })?;
        ctx.step("finalize", |_| {
            record_event(self.run, format!("{:?}:{}", self.accumulated, self.checksum));
            Ok(())
        })?;
        record_event(self.run, format!("final_resumptions={}", ctx.resumptions));
        Ok(())
    }
}

#[test]
fn mutated_self_fields_persist_across_db_resumptions() {
    setup();
    let _guard = DB_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let run = next_run();

    let id: i64 =
        StatefulAttributesJob { run, accumulated: vec!["init".into()], checksum: 1 }.perform_later().unwrap().provider_job_id().unwrap().parse().unwrap();

    // Execution 1: runs `gather`, isolates before `transform`.
    assert_eq!(work_off().unwrap(), 1);
    assert_eq!(db_job_state(id), (1, 0, false, false, Some("Job interrupted (isolating)".into())));

    // Execution 2: skips `gather`, runs `transform` with persisted `accumulated`/`checksum`, isolates before `finalize`.
    travel(Duration::from_secs(2), || assert_eq!(work_off().unwrap(), 1));
    assert_eq!(db_job_state(id), (2, 1, false, false, Some("Job interrupted (isolating)".into())));

    // Execution 3: skips `gather` & `transform`, runs `finalize` seeing mutations from both earlier steps!
    travel(Duration::from_secs(4), || assert_eq!(work_off().unwrap(), 1));
    let (attempts, _resumptions, finished, failed, _) = db_job_state(id);
    assert_eq!((attempts, finished, failed), (3, true, false));
    assert_eq!(events(run), vec!["[\"init\", \"alpha\", \"beta\"]:31", "final_resumptions=2"]);
}

// ---------------------------------------------------------------------------
// 5: step_isolated
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct IsolatedStepsJob {
    run: usize,
    isolated: Vec<String>,
}

impl Job for IsolatedStepsJob {
    fn continuation_config() -> ContinuationConfig {
        ContinuationConfig { resume_wait: Duration::from_secs(1), ..Default::default() }
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        for name in ["step_one", "step_two", "step_three", "step_four"] {
            if self.isolated.iter().any(|s| s == name) {
                ctx.step_isolated(name, (), |_| {
                    record_event(self.run, name);
                    Ok(())
                })?;
            } else {
                ctx.step(name, |_| {
                    record_event(self.run, name);
                    Ok(())
                })?;
            }
        }
        Ok(())
    }
}

#[test]
fn step_isolated_runs_middle_step_in_its_own_execution() {
    setup();
    let run = next_run();
    let env = make_envelope(&IsolatedStepsJob { run, isolated: vec!["step_three".into()] });

    // Run 1: step_one + step_two, interrupts with "isolating" before step_three.
    let env2 = match execute_envelope(env, "Test", None) {
        ExecutionOutcome::Rescheduled { envelope, last_error, is_resume, .. } => {
            assert!(is_resume);
            assert_eq!(last_error.as_deref(), Some("Job interrupted (isolating)"));
            envelope
        }
        other => panic!("expected Rescheduled, got {other:?}"),
    };
    assert_eq!(events(run), vec!["step_one", "step_two"]);

    // Run 2: step_three runs alone, interrupts with "isolating" before step_four.
    let env3 = match execute_envelope(env2, "Test", None) {
        ExecutionOutcome::Rescheduled { envelope, last_error, is_resume, .. } => {
            assert!(is_resume);
            assert_eq!(last_error.as_deref(), Some("Job interrupted (isolating)"));
            envelope
        }
        other => panic!("expected Rescheduled, got {other:?}"),
    };
    assert_eq!(events(run), vec!["step_one", "step_two", "step_three"]);

    // Run 3: step_four runs and finishes.
    assert!(matches!(execute_envelope(env3, "Test", None), ExecutionOutcome::Finished { .. }));
    assert_eq!(events(run), vec!["step_one", "step_two", "step_three", "step_four"]);
}

#[test]
fn step_isolated_initial_and_final_steps_run_separately() {
    setup();
    let run = next_run();
    let env = make_envelope(&IsolatedStepsJob { run, isolated: vec!["step_one".into(), "step_four".into()] });

    // Run 1: step_one alone (interrupts before step_two).
    let env2 = match execute_envelope(env, "Test", None) {
        ExecutionOutcome::Rescheduled { envelope, .. } => envelope,
        other => panic!("expected Rescheduled after step_one, got {other:?}"),
    };
    assert_eq!(events(run), vec!["step_one"]);

    // Run 2: step_two + step_three (interrupts before step_four).
    let env3 = match execute_envelope(env2, "Test", None) {
        ExecutionOutcome::Rescheduled { envelope, .. } => envelope,
        other => panic!("expected Rescheduled before step_four, got {other:?}"),
    };
    assert_eq!(events(run), vec!["step_one", "step_two", "step_three"]);

    // Run 3: step_four alone, finishes cleanly.
    assert!(matches!(execute_envelope(env3, "Test", None), ExecutionOutcome::Finished { .. }));
    assert_eq!(events(run), vec!["step_one", "step_two", "step_three", "step_four"]);
}

// ---------------------------------------------------------------------------
// 6: resume_errors_after_advancing (true vs false)
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct ResumeOnErrorJob {
    run: usize,
    fail_at: Option<i64>,
    always_fail_at: Option<i64>,
}

impl Job for ResumeOnErrorJob {
    fn after_discard(&self, _ctx: &JobCtx, err: &Error) {
        record_discard(self.run, format!("{}: {err}", err.class_name()));
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        ctx.step_from("work", 0i64, |step| {
            let start = *step.cursor();
            for i in start..5 {
                if self.always_fail_at == Some(i) {
                    return Err(Error::Other(format!("persistent error at {i}")));
                }
                if self.fail_at == Some(i) && !step.is_resumed() {
                    return Err(Error::Other(format!("transient error at {i}")));
                }
                record_event(self.run, format!("done:{i}"));
                step.advance()?;
            }
            Ok(())
        })
    }
}

#[test]
fn resume_errors_after_advancing_true_resumes_once_then_fails_if_no_progress() {
    setup();

    // Case A: advances to cursor 2, hits transient error -> resumes from cursor 2 and finishes.
    let run = next_run();
    let env = make_envelope(&ResumeOnErrorJob { run, fail_at: Some(2), always_fail_at: None });
    let env2 = match execute_envelope(env, "Test", None) {
        ExecutionOutcome::Rescheduled { envelope, is_resume, last_error, .. } => {
            assert!(is_resume);
            assert_eq!(last_error.as_deref(), Some("transient error at 2"));
            assert_eq!(envelope.continuation, Some(ContinuationState { completed: vec![], current: Some(("work".into(), serde_json::json!(2))) }));
            envelope
        }
        other => panic!("expected Rescheduled after advancing, got {other:?}"),
    };
    assert_eq!(events(run), vec!["done:0", "done:1"]);
    assert!(matches!(execute_envelope(env2, "Test", None), ExecutionOutcome::Finished { .. }));
    assert_eq!(events(run), vec!["done:0", "done:1", "done:2", "done:3", "done:4"]);

    // Case B: persistent error at 2 -> resumes once after advancing 0->2, then on resumed execution
    // fails IMMEDIATELY at 2 without advancing -> must NOT auto-resume a second time!
    let run2 = next_run();
    let env = make_envelope(&ResumeOnErrorJob { run: run2, fail_at: None, always_fail_at: Some(2) });
    let env2 = match execute_envelope(env, "Test", None) {
        ExecutionOutcome::Rescheduled { envelope, is_resume, .. } => {
            assert!(is_resume);
            envelope
        }
        other => panic!("expected first error after advance to resume, got {other:?}"),
    };
    match execute_envelope(env2, "Test", None) {
        ExecutionOutcome::Failed { error, .. } => assert_eq!(error, "persistent error at 2"),
        other => panic!("expected Failed when no progress on second attempt, got {other:?}"),
    }
    assert_eq!(discards(run2).len(), 1);
}

#[derive(Serialize, Deserialize)]
struct NoResumeOnErrorJob {
    run: usize,
    discard_error: bool,
}

impl Job for NoResumeOnErrorJob {
    fn continuation_config() -> ContinuationConfig {
        ContinuationConfig { resume_errors_after_advancing: false, ..Default::default() }
    }

    fn on_error(&self, _ctx: &JobCtx, _err: &Error) -> OnError {
        if self.discard_error { OnError::Discard } else { OnError::Fail }
    }

    fn after_discard(&self, _ctx: &JobCtx, err: &Error) {
        record_discard(self.run, format!("{}: {err}", err.class_name()));
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        ctx.step_from("work", 0i64, |step| {
            step.set(3)?;
            Err(Error::Other("boom".into()))
        })
    }
}

#[test]
fn resume_errors_after_advancing_false_routes_to_on_error_and_fails() {
    setup();

    let run = next_run();
    let env = make_envelope(&NoResumeOnErrorJob { run, discard_error: false });
    match execute_envelope(env, "Test", None) {
        ExecutionOutcome::Failed { error, .. } => assert_eq!(error, "boom"),
        other => panic!("expected Failed, got {other:?}"),
    }
    assert_eq!(discards(run).len(), 1);

    let run2 = next_run();
    let env = make_envelope(&NoResumeOnErrorJob { run: run2, discard_error: true });
    match execute_envelope(env, "Test", None) {
        ExecutionOutcome::Discarded { error, .. } => assert_eq!(error, "boom"),
        other => panic!("expected Discarded via on_error, got {other:?}"),
    }
    assert_eq!(discards(run2).len(), 1);
}

// ---------------------------------------------------------------------------
// 7: max_resumptions + resume_wait / resume_queue / resume_priority
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct LimitedResumesJob {
    run: usize,
}

impl Job for LimitedResumesJob {
    fn continuation_config() -> ContinuationConfig {
        ContinuationConfig {
            max_resumptions: Some(2),
            resume_wait: Duration::from_secs(8),
            resume_queue: Some("resumed_q".into()),
            resume_priority: Some(-5),
            resume_errors_after_advancing: true,
        }
    }

    fn after_discard(&self, _ctx: &JobCtx, err: &Error) {
        record_discard(self.run, format!("{}: {err}", err.class_name()));
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        ctx.step_from("iterate", 0i64, |step| {
            let start = *step.cursor();
            for _ in start..10 {
                step.advance()?;
            }
            Ok(())
        })
    }
}

#[test]
fn max_resumptions_enforced_with_resume_limit_error_and_after_discard() {
    setup();
    let run = next_run();
    let env = make_envelope(&LimitedResumesJob { run });

    // Resumption 1 (resumptions 0 < 2 -> allowed)
    let before = nails::now();
    let env2 = match execute_envelope(env, "Test", Some(stop_during_step("iterate", serde_json::json!(1), "stopping"))) {
        ExecutionOutcome::Rescheduled { envelope, scheduled_at, is_resume, .. } => {
            assert!(is_resume);
            assert_eq!(envelope.queue_name, "resumed_q");
            assert_eq!(envelope.priority, -5);
            assert!(scheduled_at >= before + chrono::TimeDelta::seconds(7));
            envelope
        }
        other => panic!("expected 1st reschedule, got {other:?}"),
    };

    // Resumption 2 (resumptions 1 < 2 -> allowed)
    let env3 = match execute_envelope(env2, "Test", Some(stop_during_step("iterate", serde_json::json!(2), "stopping"))) {
        ExecutionOutcome::Rescheduled { envelope, is_resume, .. } => {
            assert!(is_resume);
            assert_eq!(envelope.resumptions, 1);
            envelope
        }
        other => panic!("expected 2nd reschedule, got {other:?}"),
    };

    // Resumption 3 (resumptions 2 >= 2 -> ResumeLimitError + after_discard)
    match execute_envelope(env3, "Test", Some(stop_during_step("iterate", serde_json::json!(3), "stopping"))) {
        ExecutionOutcome::Failed { error, .. } => assert_eq!(error, "Job was resumed a maximum of 2 times"),
        other => panic!("expected Failed with ResumeLimit, got {other:?}"),
    }
    assert_eq!(discards(run), vec!["ActiveJob::Continuation::ResumeLimitError: Job was resumed a maximum of 2 times"]);
}

// ---------------------------------------------------------------------------
// 8: Open-transaction guard (CheckpointError, checked BEFORE stopping, never resumed)
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct TxCheckpointJob {
    run: usize,
}

impl Job for TxCheckpointJob {
    fn after_discard(&self, _ctx: &JobCtx, err: &Error) {
        record_discard(self.run, format!("{}: {err}", err.class_name()));
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        ctx.step("work", |step| nails::transaction(|| step.checkpoint()))
    }
}

#[derive(Serialize, Deserialize)]
struct TxAdvanceJob {
    run: usize,
}

impl Job for TxAdvanceJob {
    fn after_discard(&self, _ctx: &JobCtx, err: &Error) {
        record_discard(self.run, format!("{}: {err}", err.class_name()));
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        ctx.step_from("work", 0i64, |step| {
            // Advance once outside tx so `advanced` is true; CheckpointError must STILL never auto-resume!
            step.advance()?;
            nails::transaction(|| step.advance())
        })
    }
}

#[derive(Serialize, Deserialize)]
struct TxBetweenStepsJob {
    run: usize,
}

impl Job for TxBetweenStepsJob {
    fn after_discard(&self, _ctx: &JobCtx, err: &Error) {
        record_discard(self.run, format!("{}: {err}", err.class_name()));
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        ctx.step("first", |_| Ok(()))?;
        nails::transaction(|| ctx.step("second", |_| Ok(())))
    }
}

#[test]
fn open_transaction_guard_fails_immediately_before_stopping_and_never_resumes() {
    setup();
    let _guard = DB_LOCK.lock().unwrap_or_else(|e| e.into_inner());

    // 1. step.checkpoint() inside nails::transaction
    let run1 = next_run();
    let stop_called = Arc::new(AtomicBool::new(false));
    let stop_called_clone = stop_called.clone();
    let spy_stop: StopPredicate = Arc::new(move |_| {
        stop_called_clone.store(true, Ordering::SeqCst);
        Some("stopping".into())
    });
    match execute_envelope(make_envelope(&TxCheckpointJob { run: run1 }), "Test", Some(spy_stop)) {
        ExecutionOutcome::Failed { error, .. } => assert_eq!(error, "Cannot checkpoint job with open transactions"),
        other => panic!("expected Checkpoint failure, got {other:?}"),
    }
    assert!(!stop_called.load(Ordering::SeqCst), "open-transaction guard must run BEFORE stopping signal");
    assert_eq!(discards(run1), vec!["ActiveJob::Continuation::CheckpointError: Cannot checkpoint job with open transactions"]);

    // 2. step.advance() inside nails::transaction after earlier progress (must NOT auto-resume!)
    let run2 = next_run();
    match execute_envelope(make_envelope(&TxAdvanceJob { run: run2 }), "Test", None) {
        ExecutionOutcome::Failed { error, .. } => assert_eq!(error, "Cannot checkpoint job with open transactions"),
        other => panic!("expected Checkpoint failure without auto-resume, got {other:?}"),
    }
    assert_eq!(discards(run2), vec!["ActiveJob::Continuation::CheckpointError: Cannot checkpoint job with open transactions"]);

    // 3. Auto-checkpoint before second step inside nails::transaction
    let run3 = next_run();
    match execute_envelope(make_envelope(&TxBetweenStepsJob { run: run3 }), "Test", None) {
        ExecutionOutcome::Failed { error, .. } => assert_eq!(error, "Cannot checkpoint job with open transactions"),
        other => panic!("expected Checkpoint failure between steps, got {other:?}"),
    }
    assert_eq!(discards(run3), vec!["ActiveJob::Continuation::CheckpointError: Cannot checkpoint job with open transactions"]);
}

// ---------------------------------------------------------------------------
// 9: Step validations returning JobError::InvalidStep (never auto-resumed)
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct DuplicateStepJob {
    run: usize,
}

impl Job for DuplicateStepJob {
    fn after_discard(&self, _ctx: &JobCtx, err: &Error) {
        record_discard(self.run, format!("{}: {err}", err.class_name()));
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        ctx.step("duplicate", |_| Ok(()))?;
        ctx.step("duplicate", |_| Ok(()))
    }
}

#[derive(Serialize, Deserialize)]
struct ChangedOrderJob {
    run: usize,
}

impl Job for ChangedOrderJob {
    fn after_discard(&self, _ctx: &JobCtx, err: &Error) {
        record_discard(self.run, format!("{}: {err}", err.class_name()));
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        if ctx.resumptions > 0 {
            ctx.step("step_one", |_| Ok(()))?;
            ctx.step("step_two", |_| Ok(()))?;
            ctx.step("step_two_and_a_half", |_| Ok(()))?;
            ctx.step("step_three", |_| Ok(()))
        } else {
            ctx.step("step_one", |_| Ok(()))?;
            ctx.step("step_two", |_| Ok(()))?;
            ctx.step("step_three", |_| Ok(()))?;
            ctx.step("step_four", |_| Ok(()))
        }
    }
}

#[derive(Serialize, Deserialize)]
struct WrongResumeStepJob {
    run: usize,
}

impl Job for WrongResumeStepJob {
    fn after_discard(&self, _ctx: &JobCtx, err: &Error) {
        record_discard(self.run, format!("{}: {err}", err.class_name()));
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        if ctx.resumptions > 0 {
            ctx.step("unexpected", |_| Ok(()))
        } else {
            ctx.step_from("iterating", 0i64, |step| {
                for _ in 0..4 {
                    step.advance()?;
                }
                Ok(())
            })
        }
    }
}

#[test]
fn step_validations_fail_with_invalid_step_and_never_auto_resume() {
    setup();

    // 1. Duplicate step name (note step 1 already completed so `advanced == true`, must still NOT auto-resume)
    let run1 = next_run();
    match execute_envelope(make_envelope(&DuplicateStepJob { run: run1 }), "Test", None) {
        ExecutionOutcome::Failed { error, .. } => assert_eq!(error, "Step 'duplicate' has already been encountered"),
        other => panic!("expected InvalidStep failure, got {other:?}"),
    }
    assert_eq!(discards(run1), vec!["ActiveJob::Continuation::InvalidStepError: Step 'duplicate' has already been encountered"]);

    // 2. Unexpected completed step order on resumption
    let run2 = next_run();
    let env2 = match execute_envelope(make_envelope(&ChangedOrderJob { run: run2 }), "Test", Some(stop_after_step("step_three", "stopping"))) {
        ExecutionOutcome::Rescheduled { envelope, .. } => envelope,
        other => panic!("expected Rescheduled after step_three, got {other:?}"),
    };
    match execute_envelope(env2, "Test", None) {
        ExecutionOutcome::Failed { error, .. } => assert_eq!(error, "Step 'step_two_and_a_half' found, expected to see 'step_three'"),
        other => panic!("expected InvalidStep failure for changed order, got {other:?}"),
    }
    assert_eq!(discards(run2), vec!["ActiveJob::Continuation::InvalidStepError: Step 'step_two_and_a_half' found, expected to see 'step_three'"]);

    // 3. Unexpected resume step name
    let run3 = next_run();
    let env3 =
        match execute_envelope(make_envelope(&WrongResumeStepJob { run: run3 }), "Test", Some(stop_during_step("iterating", serde_json::json!(2), "stopping")))
        {
            ExecutionOutcome::Rescheduled { envelope, .. } => envelope,
            other => panic!("expected Rescheduled during iterating, got {other:?}"),
        };
    match execute_envelope(env3, "Test", None) {
        ExecutionOutcome::Failed { error, .. } => assert_eq!(error, "Step 'unexpected' found, expected to resume from 'iterating'"),
        other => panic!("expected InvalidStep failure for wrong resume step, got {other:?}"),
    }
    assert_eq!(discards(run3), vec!["ActiveJob::Continuation::InvalidStepError: Step 'unexpected' found, expected to resume from 'iterating'"]);
}

// ---------------------------------------------------------------------------
// 10: Cursor deserialization error handling
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct BadCursorJob {
    run: usize,
}

impl Job for BadCursorJob {
    fn on_error(&self, _ctx: &JobCtx, err: &Error) -> OnError {
        if matches!(err, Error::Job(JobError::Deserialization(_))) { OnError::Discard } else { OnError::Fail }
    }

    fn after_discard(&self, _ctx: &JobCtx, err: &Error) {
        record_discard(self.run, format!("{}: {err}", err.class_name()));
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        ctx.step_from("scan", 0i64, |_| Ok(()))
    }
}

#[test]
fn corrupted_persisted_cursor_returns_deserialization_error_cleanly() {
    setup();
    let run = next_run();
    let mut env = make_envelope(&BadCursorJob { run });
    env.continuation = Some(ContinuationState { completed: vec![], current: Some(("scan".into(), serde_json::json!("not-an-integer"))) });

    match execute_envelope(env, "Test", None) {
        ExecutionOutcome::Discarded { error, .. } => assert!(error.contains("could not deserialize cursor for step 'scan'"), "{error}"),
        other => panic!("expected clean Deserialization discard, got {other:?}"),
    }
    assert_eq!(discards(run).len(), 1);
    assert!(discards(run)[0].starts_with("ActiveJob::DeserializationError:"));
}

// ---------------------------------------------------------------------------
// 11: Advanceable with NaiveDate, integers, and Option<i64>
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct DateCursorJob {
    run: usize,
    from: NaiveDate,
    to: NaiveDate,
}

impl Job for DateCursorJob {
    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        ctx.step_advancing("iterate_dates", self.from, |step| {
            let mut cur = *step.cursor();
            while cur <= self.to {
                record_event(self.run, cur.to_string());
                step.advance()?;
                cur = *step.cursor();
            }
            Ok(())
        })
    }
}

#[test]
fn advanceable_naive_date_interrupts_and_resumes_cleanly() {
    setup();
    let run = next_run();
    let from = NaiveDate::from_ymd_opt(2026, 7, 6).unwrap();
    let to = NaiveDate::from_ymd_opt(2026, 7, 9).unwrap();
    let env = make_envelope(&DateCursorJob { run, from, to });

    let env2 = match execute_envelope(env, "Test", Some(stop_during_step("iterate_dates", serde_json::json!("2026-07-08"), "stopping"))) {
        ExecutionOutcome::Rescheduled { envelope, .. } => envelope,
        other => panic!("expected Rescheduled at 2026-07-08, got {other:?}"),
    };
    assert_eq!(events(run), vec!["2026-07-06", "2026-07-07"]);

    assert!(matches!(execute_envelope(env2, "Test", None), ExecutionOutcome::Finished { .. }));
    assert_eq!(events(run), vec!["2026-07-06", "2026-07-07", "2026-07-08", "2026-07-09"]);
}

#[derive(Serialize, Deserialize)]
struct OptionCursorJob {
    run: usize,
    ids: Vec<i64>,
}

impl Job for OptionCursorJob {
    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        ctx.step_advancing("scan_opt", None::<i64>, |step| {
            let start = step.cursor().unwrap_or(i64::MIN);
            for &id in &self.ids {
                if id < start {
                    continue;
                }
                record_event(self.run, format!("opt:{id}"));
                step.advance_from(Some(id))?;
            }
            Ok(())
        })
    }
}

#[test]
fn advanceable_option_cursor_starts_from_none_and_resumes() {
    setup();
    let run = next_run();
    let env = make_envelope(&OptionCursorJob { run, ids: vec![10, 20, 30, 40] });

    let env2 = match execute_envelope(env, "Test", Some(stop_during_step("scan_opt", serde_json::json!(21), "stopping"))) {
        ExecutionOutcome::Rescheduled { envelope, .. } => envelope,
        other => panic!("expected Rescheduled at 21, got {other:?}"),
    };
    assert_eq!(events(run), vec!["opt:10", "opt:20"]);

    assert!(matches!(execute_envelope(env2, "Test", None), ExecutionOutcome::Finished { .. }));
    assert_eq!(events(run), vec!["opt:10", "opt:20", "opt:30", "opt:40"]);
}

// ---------------------------------------------------------------------------
// 11: Plain OnError::Retry restores original continuation alongside original arguments,
//     and pre-step ctx.interrupt(...) counts toward max_resumptions
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct PlainRetryStateRestoreJob {
    run: usize,
    stage: String,
    fail_once: bool,
}

impl Job for PlainRetryStateRestoreJob {
    fn continuation_config() -> ContinuationConfig {
        ContinuationConfig { resume_errors_after_advancing: false, ..Default::default() }
    }

    fn on_error(&self, _ctx: &JobCtx, _err: &Error) -> OnError {
        RetryPolicy::new(Backoff::Custom(Duration::from_secs(1)), Attempts::Max(3)).into_action()
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        let run = self.run;
        let executions = ctx.executions;
        ctx.step("one", |_| {
            self.stage = "after_one".into();
            record_event(run, format!("one:{}", self.stage));
            Ok(())
        })?;
        ctx.step("two", |_| {
            record_event(run, format!("two:{}", self.stage));
            if self.fail_once && executions == 1 {
                return Err(Error::Other("transient in two".into()));
            }
            Ok(())
        })
    }
}

#[test]
fn plain_retry_restores_both_original_arguments_and_original_continuation() {
    setup();
    let run = next_run();
    let env = make_envelope(&PlainRetryStateRestoreJob { run, stage: "initial".into(), fail_once: true });

    // Attempt 1 completes step "one" (mutating self.stage), then errors in step "two".
    // Because resume_errors_after_advancing is false, plain OnError::Retry must
    // restore BOTH original arguments AND original continuation (None) so step "one"
    // runs again rather than being skipped while self.stage was reverted to "initial".
    let env2 = match execute_envelope(env, "Test", None) {
        ExecutionOutcome::Rescheduled { envelope, is_resume, .. } => {
            assert!(!is_resume);
            assert_eq!(envelope.arguments["stage"], "initial");
            assert!(envelope.continuation.is_none(), "plain retry must restore original continuation");
            envelope
        }
        other => panic!("expected plain retry Rescheduled, got {other:?}"),
    };

    assert!(matches!(execute_envelope(env2, "Test", None), ExecutionOutcome::Finished { .. }));
    assert_eq!(events(run), vec!["one:after_one", "two:after_one", "one:after_one", "two:after_one"]);
}

#[derive(Serialize, Deserialize)]
struct PreStepInterruptJob {
    run: usize,
}

impl Job for PreStepInterruptJob {
    fn continuation_config() -> ContinuationConfig {
        ContinuationConfig { max_resumptions: Some(2), resume_wait: Duration::from_secs(1), ..Default::default() }
    }

    fn after_discard(&self, _ctx: &JobCtx, err: &Error) {
        record_discard(self.run, format!("{}: {err}", err.class_name()));
    }

    fn perform(&mut self, ctx: &mut JobCtx) -> Result<()> {
        record_event(self.run, format!("pre_step:resumptions={}", ctx.resumptions));
        Err(ctx.interrupt("waiting for precondition"))
    }
}

#[test]
fn pre_step_interrupt_counts_toward_max_resumptions() {
    setup();
    let run = next_run();
    let env = make_envelope(&PreStepInterruptJob { run });

    // Attempt 1 -> rescheduled (resumptions = 0, continuation = Some(empty))
    let env2 = match execute_envelope(env, "Test", None) {
        ExecutionOutcome::Rescheduled { envelope, is_resume, .. } => {
            assert!(is_resume);
            assert_eq!(envelope.resumptions, 0);
            assert!(envelope.continuation.is_some());
            envelope
        }
        other => panic!("expected 1st Rescheduled, got {other:?}"),
    };

    // Attempt 2 -> rescheduled (resumptions incremented to 1 because envelope.continuation.is_some())
    let env3 = match execute_envelope(env2, "Test", None) {
        ExecutionOutcome::Rescheduled { envelope, is_resume, .. } => {
            assert!(is_resume);
            assert_eq!(envelope.resumptions, 1);
            envelope
        }
        other => panic!("expected 2nd Rescheduled, got {other:?}"),
    };

    // Attempt 3 -> resumptions becomes 2 >= max_resumptions(2) -> ResumeLimitError
    match execute_envelope(env3, "Test", None) {
        ExecutionOutcome::Failed { error, .. } => assert_eq!(error, "Job was resumed a maximum of 2 times"),
        other => panic!("expected Failed with ResumeLimitError, got {other:?}"),
    }
    assert_eq!(events(run), vec!["pre_step:resumptions=0", "pre_step:resumptions=1", "pre_step:resumptions=2"]);
    assert_eq!(discards(run), vec!["ActiveJob::Continuation::ResumeLimitError: Job was resumed a maximum of 2 times"]);
}
