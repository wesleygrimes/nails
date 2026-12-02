//! The record layer against a real Postgres server. Runs only with the
//! `postgres` feature and `NAILS_TEST_DATABASE_URL` set, for example:
//!
//!     NAILS_TEST_DATABASE_URL=postgres://postgres@127.0.0.1:5432/nails_test \
//!         cargo test -p nails --features postgres --test postgres
//!
//! The database is dropped and recreated. One test fn because the
//! connection config is process-global.
#![cfg(feature = "postgres")]

use nails::db::{Config, Dialect, ToValue, Value};
use nails::migration::{self, Migration, Schema};
use nails::prelude::*;
use nails::record::with_connection;
use serde::{Deserialize, Serialize};

#[nails::model]
#[derive(Debug, Clone, Default)]
#[has_many(Comment, dependent = destroy)]
#[has_many(Tagging)]
#[has_many(Tag, through = Tagging)]
pub struct Post {
    pub id: i64,
    pub title: String,
    pub published: bool,
    pub rating: f64,
    pub price: Decimal,
    pub views: i64,
    pub publish_on: Option<Date>,
    pub created_at: DateTime,
    pub updated_at: DateTime,
}

impl Validations for Post {
    fn validate(&self, errors: &mut Errors) {
        errors.validates_presence_of("title", &self.title);
        errors.validates_uniqueness_of(self, "title", &self.title);
    }
}

#[nails::model]
#[derive(Debug, Clone, Default)]
pub struct Comment {
    pub id: i64,
    #[belongs_to(Post)]
    pub post_id: i64,
    pub body: String,
    pub created_at: DateTime,
    pub updated_at: DateTime,
}

impl Validations for Comment {}

#[nails::model]
#[derive(Debug, Clone, Default)]
pub struct Tag {
    pub id: i64,
    pub name: String,
}

impl Validations for Tag {}

#[nails::model]
#[derive(Debug, Clone, Default)]
pub struct Tagging {
    pub id: i64,
    #[belongs_to(Post)]
    pub post_id: i64,
    #[belongs_to(Tag)]
    pub tag_id: i64,
}

impl Validations for Tagging {}

fn create_posts(m: &mut Schema) {
    m.create_table("posts", |t| {
        t.string("title").not_null();
        t.boolean("published").not_null().default("0");
        t.decimal("rating").not_null().default("0");
        t.decimal("price").precision(10).scale(2).not_null().default("0");
        t.integer("views").not_null().default("0");
        t.date("publish_on");
        t.timestamps();
    });
    m.add_index("posts", &["title"], true);
}

fn create_comments(m: &mut Schema) {
    m.create_table("comments", |t| {
        t.references("post");
        t.text("body");
        t.timestamps();
    });
}

fn create_tags(m: &mut Schema) {
    m.create_table("tags", |t| {
        t.string("name");
    });
    m.create_table("taggings", |t| {
        t.references("post");
        t.references("tag");
    });
}

fn migrations() -> Vec<Migration> {
    vec![
        Migration::new("1", "CreatePosts", create_posts),
        Migration::new("2", "CreateComments", create_comments),
        Migration::new("3", "CreateTags", create_tags),
    ]
}

fn params(pairs: &[(&str, &str)]) -> Params {
    Params::from_pairs(pairs)
}

#[test]
fn postgres() {
    let Ok(url) = std::env::var("NAILS_TEST_DATABASE_URL") else {
        eprintln!("skipping: set NAILS_TEST_DATABASE_URL to run the Postgres tests");
        return;
    };
    let config = Config::Postgres(url);
    nails::db::drop_database(&config).unwrap();
    assert!(nails::db::create_database(&config).unwrap());
    assert!(!nails::db::create_database(&config).unwrap(), "already exists");
    nails::record::establish(config);
    assert_eq!(with_connection(|c| Ok(c.dialect())).unwrap(), Dialect::Postgres);

    // Servers booting together each migrate; the advisory lock makes the
    // others wait, then find nothing pending.
    std::thread::scope(|s| {
        let runs: Vec<_> = (0..4).map(|_| s.spawn(|| migration::migrate(&migrations()))).collect();
        for run in runs {
            run.join().unwrap().unwrap();
        }
    });
    assert_eq!(migration::applied_versions().unwrap(), ["1", "2", "3"]);
    let columns = with_connection(|c| c.columns("posts")).unwrap();
    assert_eq!(columns, ["id", "title", "published", "rating", "price", "views", "publish_on", "created_at", "updated_at"]);

    // Types round-trip: bool, numeric, integer into int4, date, timestamps.
    let day = Date::from_ymd_opt(2026, 12, 25).unwrap();
    let mut post =
        Post::create(&params(&[("title", "Hello"), ("published", "1"), ("rating", "4.25"), ("price", "0.1"), ("views", "7"), ("publish_on", "2026-12-25")]))
            .unwrap();
    post.price += "0.2".parse::<Decimal>().unwrap();
    post.save().unwrap();
    assert_eq!(Post::find(post.id).unwrap().price.to_string(), "0.30", "exact, at the column's scale");
    assert!(post.id > 0);
    let found = Post::find(post.id).unwrap();
    assert!(found.published);
    assert_eq!((found.rating, found.views, found.publish_on), (4.25, 7, Some(day)));
    assert_eq!(found.created_at, post.created_at, "microsecond timestamps survive");
    assert_eq!(Post::where_eq("published", true).count().unwrap(), 1);
    assert_eq!(Post::where_("views > ? AND title LIKE ?", &[&5, &"Hel%"]).count().unwrap(), 1);

    // Validations that query, and the unique index behind them.
    let duplicate = Post::create(&params(&[("title", "Hello")]));
    assert!(matches!(duplicate, Err(Error::RecordInvalid(_))));
    let raw = with_connection(|c| {
        c.execute("INSERT INTO posts (title, created_at, updated_at) VALUES (?, ?, ?)", &["Hello".to_value(), nails::now().to_value(), nails::now().to_value()])
    });
    assert!(matches!(raw, Err(Error::RecordNotUnique(ref m)) if m.contains("unique")), "{raw:?}");
    let orphan = with_connection(|c| {
        c.execute(
            "INSERT INTO comments (post_id, created_at, updated_at) VALUES (?, ?, ?)",
            &[999_999.to_value(), nails::now().to_value(), nails::now().to_value()],
        )
    });
    assert!(matches!(orphan, Err(Error::InvalidForeignKey(_))), "{orphan:?}");

    // The statement cache keeps the 1000 most recent, closing the rest on the server.
    let prepared = with_connection(|c| {
        for i in 0..1010 {
            c.query(&format!("SELECT {i}"), &[])?;
        }
        c.query_row::<i64>("SELECT COUNT(*) FROM pg_prepared_statements", &[])
    });
    assert_eq!(prepared.unwrap(), 1000);

    // Updates and associations.
    post.update(&params(&[("views", "8")])).unwrap();
    assert_eq!(post.reload().unwrap().views, 8);
    let comment = post.comments().create(&params(&[("body", "First")])).unwrap();
    assert_eq!(comment.post().unwrap().id, post.id);
    let mut rust = Tag { name: "rust".into(), ..Default::default() };
    post.add_tag(&mut rust).unwrap();
    assert_eq!(post.tag_ids().unwrap(), [rust.id]);
    let posts = Post::query().includes(Post::COMMENTS).includes(Post::TAGS).load_included().unwrap();
    assert_eq!((posts[0].many(Post::COMMENTS).len(), posts[0].many(Post::TAGS).len()), (1, 1));

    // A failing transaction rolls back, and the connection stays usable.
    let failed: Result<()> = transaction(|| {
        Post::create(&params(&[("title", "Doomed")]))?;
        Err(Error::Other("nope".into()))
    });
    assert!(failed.is_err());
    assert_eq!(Post::where_eq("title", "Doomed").count().unwrap(), 0);
    let nested: Result<()> = transaction(|| {
        Post::create(&params(&[("title", "Outer")]))?;
        let _ = transaction(|| -> Result<()> {
            Post::create(&params(&[("title", "Inner")]))?;
            Err(Error::Other("inner only".into()))
        });
        Ok(())
    });
    nested.unwrap();
    assert_eq!((Post::where_eq("title", "Outer").count().unwrap(), Post::where_eq("title", "Inner").count().unwrap()), (1, 0));

    // first orders by id even after an update moves the row; count honors limit.
    post.update(&params(&[("views", "9")])).unwrap();
    assert_eq!(Post::query().first().unwrap().unwrap().id, post.id);
    assert_eq!(Post::query().last().unwrap().unwrap().title, "Outer");
    assert_eq!((Post::count().unwrap(), Post::limit(1).count().unwrap(), Post::query().offset(1).count().unwrap()), (2, 1, 1));

    // Aggregates: SUM and AVG of integers come back as NUMERIC.
    let posts = || Post::query();
    assert_eq!((posts().sum::<i64>("views").unwrap(), posts().average("views").unwrap(), posts().maximum::<i64>("views").unwrap()), (9, Some(4.5), Some(9)));
    Post::where_eq("title", "Outer").update_all(&[("price", &Decimal::new(1, 2))]).unwrap();
    assert_eq!(posts().sum::<Decimal>("price").unwrap().to_string(), "0.31");
    assert_eq!(posts().group("published").count::<bool>().unwrap().into_iter().collect::<Vec<_>>(), [(false, 1), (true, 1)]);
    assert_eq!(posts().group("published").average::<bool, f64>("views").unwrap().into_iter().collect::<Vec<_>>(), [(false, 0.0), (true, 9.0)]);

    // with_lock holds a row lock: another connection can't take it.
    let mut outer = Post::find_by("title", "Outer").unwrap().unwrap();
    outer
        .with_lock(|p| {
            let sql = "SELECT id FROM posts WHERE id = ? FOR UPDATE NOWAIT";
            let id = p.id;
            let blocked = std::thread::scope(|s| s.spawn(|| with_connection(|c| c.query(sql, &[id.to_value()])).is_err()).join().unwrap());
            assert!(blocked);
            p.update(&params(&[("views", "9")]))
        })
        .unwrap();

    // Foreign keys are enforced, but deferrable for fixtures.
    let orphan = with_connection(|c| {
        c.execute(
            "INSERT INTO comments (post_id, body, created_at, updated_at) VALUES (?, ?, ?, ?)",
            &[999.to_value(), "x".to_value(), nails::now().to_value(), nails::now().to_value()],
        )
    });
    assert!(orphan.is_err());
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().to_path_buf();
    std::fs::write(dir.join("comments.yml"), "later:\n  post: fixture_post\n  body: before its post\n").unwrap();
    std::fs::write(dir.join("posts.yml"), "fixture_post:\n  title: From a fixture\n").unwrap();
    nails::testing::load_fixtures(&dir).unwrap();
    assert_eq!(nails::testing::fixture::<Comment>("later").post().unwrap().title, "From a fixture");
    std::fs::write(dir.join("comments.yml"), "broken:\n  post: nobody\n  body: x\n").unwrap();
    std::fs::remove_file(dir.join("posts.yml")).unwrap();
    assert!(nails::testing::load_fixtures(&dir).is_err(), "a dangling reference fails when checks resume");
    assert_eq!(Comment::where_eq("body", "x").count().unwrap(), 0, "and nothing from that load is kept");

    // dependent: destroy, delete_all, ids.
    let before = Comment::count().unwrap();
    Post::find(post.id).unwrap().destroy().unwrap_err(); // taggings still point at it
    Tagging::query().delete_all().unwrap();
    Post::find(post.id).unwrap().destroy().unwrap();
    assert_eq!(Comment::count().unwrap(), before - 1);

    // upsert_all: one INSERT ... ON CONFLICT DO UPDATE, filling timestamps.
    let rows: [&[(&str, &dyn ToValue)]; 2] = [&[("title", &"Outer"), ("views", &3)], &[("title", &"Upserted"), ("views", &1)]];
    assert_eq!(Post::upsert_all(&rows, &["title"]).unwrap(), 2);
    assert_eq!(Post::order("title").where_("title IN ('Outer', 'Upserted')", &[]).pluck::<i64>("views").unwrap(), [3, 1]);

    // The rate limit upsert.
    let minute = std::time::Duration::from_secs(60);
    assert_eq!(nails::rate_limit::hit("sessions#create:1.2.3.4", minute).unwrap(), 1);
    assert_eq!(nails::rate_limit::hit("sessions#create:1.2.3.4", minute).unwrap(), 2);

    // Active Job on Postgres: legacy 11-column upgrade + dual partial indexes,
    // FOR UPDATE SKIP LOCKED competing claims, claim_generation fencing, and tx atomicity.
    test_postgres_active_job();

    // Clearing finished jobs keeps recent and failed ones.
    nails::jobs::clear_finished().unwrap();
    let old = (nails::now() - std::time::Duration::from_secs(2 * 86_400)).to_value();
    let now = nails::now().to_value();
    for (finished, failed) in [(&old, &Value::Null), (&now, &Value::Null), (&Value::Null, &old)] {
        let sql = "INSERT INTO nails_jobs (queue, class_name, arguments, scheduled_at, finished_at, failed_at, created_at) VALUES ('default', 'CountJob', '{}', ?, ?, ?, ?)";
        with_connection(|c| c.execute(sql, &[old.clone(), finished.clone(), failed.clone(), old.clone()])).unwrap();
    }
    assert_eq!(nails::jobs::clear_finished().unwrap(), 1);
    let left: i64 = with_connection(|c| c.query_row("SELECT COUNT(*) FROM nails_jobs", &[])).unwrap();
    assert_eq!(left, 2);

    // Rollback and the schema dump.
    migration::rollback(&migrations(), 1).unwrap();
    assert!(!with_connection(|c| c.table_exists("taggings")).unwrap());
    let schema = tmp.path().join("schema.sql");
    migration::dump_schema(&schema).unwrap();
    let dump = std::fs::read_to_string(&schema).unwrap();
    assert!(dump.contains("CREATE TABLE public.posts"), "{dump}");
    assert!(dump.contains("price numeric(10,2) DEFAULT 0 NOT NULL"), "{dump}");
    assert!(dump.contains("-- Schema version: 2"));
}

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

fn test_postgres_active_job() {
    let mut jobs = nails::Jobs::default();
    jobs.register::<PgWorkJob>();
    nails::jobs::install(jobs);

    // 1. Legacy 11-column Postgres nails_jobs table upgrades cleanly with both partial indexes.
    std::thread::spawn(|| {
        with_connection(|c| {
            c.execute_batch(
                "DROP TABLE IF EXISTS nails_jobs;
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
        let w1 = s.spawn(|| nails::jobs::work_off().unwrap());
        let w2 = s.spawn(|| nails::jobs::work_off().unwrap());
        assert_eq!(w1.join().unwrap() + w2.join().unwrap(), 2);
    });
    let mut ran = PG_WORK_LOG.lock().unwrap().clone();
    ran.sort();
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

    // 4. Solid Queue semaphores, batches (including try_finish + callback), recurring dedupe, and queue pauses on Postgres.
    #[derive(serde::Serialize, serde::Deserialize)]
    struct PgSolidJob {
        id: i64,
        key: Option<String>,
    }
    impl nails::jobs::Job for PgSolidJob {
        fn concurrency(&self) -> Option<nails::jobs::ConcurrencyLimit> {
            self.key.as_ref().map(|k| nails::jobs::ConcurrencyLimit::new(k).limit(1))
        }
        fn perform(&mut self, _ctx: &mut nails::jobs::JobCtx) -> Result<()> {
            Ok(())
        }
    }
    let mut pg_sq_jobs = nails::jobs::Jobs::default();
    pg_sq_jobs.register::<PgWorkJob>().register::<PgSolidJob>();
    nails::jobs::install(pg_sq_jobs);

    with_connection(|c| c.execute("DELETE FROM nails_jobs", &[])).unwrap();
    let batch = nails::jobs::Batch::builder()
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

    nails::jobs::Queue::pause("default").unwrap();
    assert_eq!(nails::jobs::work_off().unwrap(), 0, "paused queue must skip claiming on Postgres");
    nails::jobs::Queue::resume("default").unwrap();

    // Work off both concurrency-limited batch jobs (exercising FOR UPDATE, release, SKIP LOCKED unblock_one,
    // and try_finish READ COMMITTED second-statement check + on_finish callback).
    assert_eq!(nails::jobs::work_off().unwrap(), 3);
    assert_eq!(batch.reload().unwrap().status(), nails::jobs::BatchStatus::Completed);

    let task_cfg = nails::jobs::RecurringTaskConfig::for_job("pg_tick", "every 5 minutes", &PgSolidJob { id: 300, key: None }).unwrap();
    let persisted = nails::jobs::sync_static_tasks(&[task_cfg]).unwrap();
    let run_at = nails::now();
    assert!(nails::jobs::enqueue_recurring_task(&persisted[0], run_at).unwrap());
    assert!(!nails::jobs::enqueue_recurring_task(&persisted[0], run_at).unwrap(), "duplicate Postgres recurring execution must dedupe");

    with_connection(|c| {
        for table in [
            "nails_job_recurring_executions",
            "nails_job_recurring_tasks",
            "nails_job_batch_executions",
            "nails_job_batches",
            "nails_job_semaphores",
            "nails_job_pauses",
            "nails_jobs",
        ] {
            c.execute(&format!("DELETE FROM {table}"), &[])?;
        }
        Ok(())
    })
    .unwrap();
}
