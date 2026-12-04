//! `nails-queue` integration test against a real Postgres server. Runs only
//! with the `postgres` feature and `NAILS_TEST_DATABASE_URL` set:
//!
//!     NAILS_TEST_DATABASE_URL=postgres://postgres@127.0.0.1:5432/nails_queue_test \
//!         cargo test -p nails-queue --features postgres --test postgres
#![cfg(feature = "postgres")]

use nails::db::{Config, ToValue, Value};
use nails::prelude::*;
use nails::record::with_connection;
use nails_queue::{Batch, BatchStatus, ConcurrencyLimit, Queue, RecurringTaskConfig, clear_finished, enqueue_recurring_task, sync_static_tasks, work_off};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct PgWorkJob {
    id: i64,
}

static PG_WORK_LOG: std::sync::Mutex<Vec<i64>> = std::sync::Mutex::new(Vec::new());
static PG_BARRIER: std::sync::OnceLock<std::sync::Barrier> = std::sync::OnceLock::new();

impl Job for PgWorkJob {
    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        PG_WORK_LOG.lock().unwrap().push(self.id);
        if let Some(b) = PG_BARRIER.get() {
            b.wait();
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct PgSolidJob {
    id: i64,
    key: Option<String>,
}

impl Job for PgSolidJob {
    fn concurrency(&self) -> Option<ConcurrencyLimit> {
        self.key.as_ref().map(|k| ConcurrencyLimit::new(k).limit(1))
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        Ok(())
    }
}

#[test]
fn postgres_queue_end_to_end() {
    let Ok(url) = std::env::var("NAILS_TEST_DATABASE_URL") else {
        eprintln!("skipping postgres queue test: NAILS_TEST_DATABASE_URL is not set");
        return;
    };
    let config = Config::Postgres(url);
    nails::db::drop_database(&config).unwrap();
    nails::db::create_database(&config).unwrap();
    nails::record::establish(config);

    let mut jobs = nails::Jobs::default();
    nails_queue::install(&mut jobs).register::<PgWorkJob>().register::<PgSolidJob>();
    nails::jobs::install(jobs);

    // 1. Legacy 11-column Postgres nails_jobs table upgrades cleanly with both partial indexes.
    std::thread::spawn(|| {
        with_connection(|c| {
            c.execute_batch(
                "DROP TABLE IF EXISTS nails_jobs CASCADE;
                 CREATE TABLE nails_jobs (
                     id bigserial PRIMARY KEY,
                     queue varchar NOT NULL,
                     class_name varchar NOT NULL,
                     arguments text NOT NULL,
                     attempts integer NOT NULL DEFAULT 0,
                     scheduled_at timestamp(6) NOT NULL,
                     claimed_at timestamp(6),
                     finished_at timestamp(6),
                     failed_at timestamp(6),
                     last_error text,
                     created_at timestamp(6) NOT NULL
                 );
                 CREATE INDEX index_nails_jobs_for_polling ON nails_jobs (queue, scheduled_at, id);",
            )?;
            Ok(())
        })
        .unwrap();

        PgWorkJob { id: 10 }.perform_later().unwrap();

        let cols = with_connection(|c| c.columns("nails_jobs")).unwrap();
        for expected in ["job_id", "priority", "claim_generation", "reclaims", "exception_executions", "continuation", "resumptions", "metadata"] {
            assert!(cols.iter().any(|c| c == expected), "missing upgraded Postgres column {expected}; cols={cols:?}");
        }
        let indexes: Vec<String> = with_connection(|c| {
            c.query("SELECT indexname FROM pg_indexes WHERE schemaname = current_schema() AND tablename = 'nails_jobs'", &[])?
                .iter()
                .map(|r| r.get_index(0))
                .collect()
        })
        .unwrap();
        assert!(!indexes.iter().any(|i| i == "index_nails_jobs_for_polling"), "legacy index should be dropped; indexes={indexes:?}");
        assert!(indexes.iter().any(|i| i == "index_nails_jobs_for_polling_v3"), "v3 queue index should exist; indexes={indexes:?}");
        assert!(indexes.iter().any(|i| i == "index_nails_jobs_for_polling_all_v3"), "v3 all-queues index should exist; indexes={indexes:?}");
    })
    .join()
    .unwrap();

    // 2. FOR UPDATE SKIP LOCKED lets two concurrent workers claim distinct jobs without overlap.
    with_connection(|c| c.execute("DELETE FROM nails_jobs", &[])).unwrap();
    PG_WORK_LOG.lock().unwrap().clear();
    let _ = PG_BARRIER.set(std::sync::Barrier::new(2));
    PgWorkJob { id: 1 }.perform_later().unwrap();
    PgWorkJob { id: 2 }.perform_later().unwrap();

    std::thread::scope(|s| {
        let w1 = s.spawn(|| work_off().unwrap());
        let w2 = s.spawn(|| work_off().unwrap());
        assert_eq!(w1.join().unwrap() + w2.join().unwrap(), 2);
    });
    let mut ran = PG_WORK_LOG.lock().unwrap().clone();
    ran.sort_unstable();
    assert_eq!(ran, vec![1, 2], "both jobs must run exactly once across competing Postgres workers");

    // 3. In-transaction enqueue commits and rolls back atomically on Postgres.
    with_connection(|c| c.execute("DELETE FROM nails_jobs", &[])).unwrap();
    let _ = transaction(|| -> Result<()> {
        PgWorkJob { id: 99 }.perform_later()?;
        Err(Error::Other("rollback job".into()))
    });
    let after_rollback: i64 = with_connection(|c| c.query_row("SELECT COUNT(*) FROM nails_jobs", &[])).unwrap();
    assert_eq!(after_rollback, 0);

    transaction(|| -> Result<()> {
        PgWorkJob { id: 100 }.perform_later()?;
        Ok(())
    })
    .unwrap();
    let after_commit: i64 = with_connection(|c| c.query_row("SELECT COUNT(*) FROM nails_jobs", &[])).unwrap();
    assert_eq!(after_commit, 1);

    // 4. Semaphores, batches (including try_finish + callback), recurring dedupe, and queue pauses on Postgres.
    with_connection(|c| c.execute("DELETE FROM nails_jobs", &[])).unwrap();
    let batch = Batch::builder()
        .description("pg batch")
        .metadata(serde_json::json!({ "env": "pg" }))
        .on_finish(PgSolidJob { id: 299, key: None })
        .unwrap()
        .enqueue(|_| {
            PgSolidJob { id: 201, key: Some("pg-lock".into()) }.perform_later()?;
            PgSolidJob { id: 202, key: Some("pg-lock".into()) }.perform_later()?;
            Ok(())
        })
        .unwrap();
    assert_eq!(batch.progress().unwrap().total, 2);

    Queue::pause("default").unwrap();
    assert_eq!(work_off().unwrap(), 0, "paused queue must skip claiming on Postgres");
    Queue::resume("default").unwrap();

    assert_eq!(work_off().unwrap(), 3);
    assert_eq!(batch.reload().unwrap().status(), BatchStatus::Completed);

    let task_cfg = RecurringTaskConfig::for_job("pg_tick", "every 5 minutes", &PgSolidJob { id: 300, key: None }).unwrap();
    let persisted = sync_static_tasks(&[task_cfg]).unwrap();
    let run_at = nails::now();
    assert!(enqueue_recurring_task(&persisted[0], run_at).unwrap());
    assert!(!enqueue_recurring_task(&persisted[0], run_at).unwrap(), "duplicate Postgres recurring execution must dedupe");

    // 5. Clearing finished jobs keeps recent and failed ones.
    clear_finished().unwrap();
    with_connection(|c| c.execute("DELETE FROM nails_jobs", &[])).unwrap();
    let old = (nails::now() - std::time::Duration::from_hours(48)).to_value();
    let now = nails::now().to_value();
    for (finished, failed) in [(&old, &Value::Null), (&now, &Value::Null), (&Value::Null, &old)] {
        let sql = "INSERT INTO nails_jobs (queue, class_name, arguments, scheduled_at, finished_at, failed_at, created_at) VALUES ('default', 'CountJob', '{}', ?, ?, ?, ?)";
        with_connection(|c| c.execute(sql, &[old.clone(), finished.clone(), failed.clone(), old.clone()])).unwrap();
    }
    assert_eq!(clear_finished().unwrap(), 1);
    let left: i64 = with_connection(|c| c.query_row("SELECT COUNT(*) FROM nails_jobs", &[])).unwrap();
    assert_eq!(left, 2);
}
