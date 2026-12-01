//! ActiveRecord behavior against a real SQLite file: associations,
//! callbacks, validations and transactions. One test fn because the
//! connection is process-global.

use nails::db::ToValue;
use nails::migration::{self, Migration, Schema};
use nails::prelude::*;
use nails::record::with_connection;
use nails::testing::assert_queries_count;

thread_local! {
    static TITLE_CHANGES: std::cell::Cell<(bool, bool)> = const { std::cell::Cell::new((false, false)) };
    static COMMITTED: std::cell::RefCell<Vec<i64>> = const { std::cell::RefCell::new(Vec::new()) };
}

#[nails::model]
#[derive(Debug, Clone, Default)]
#[nails(callbacks)]
#[has_many(Comment, dependent = destroy)]
pub struct Post {
    pub id: i64,
    pub title: String,
    pub slug: String,
    pub created_at: DateTime,
    pub updated_at: DateTime,
}

impl Validations for Post {
    fn validate(&self, errors: &mut Errors) {
        errors.validates_presence_of("title", &self.title);
    }
}

impl Callbacks for Post {
    fn before_save(&mut self) -> Result<()> {
        TITLE_CHANGES.set((self.will_save_change_to("title"), false));
        self.slug = self.title.to_lowercase().replace(' ', "-");
        Ok(())
    }

    fn after_save(&self) -> Result<()> {
        TITLE_CHANGES.set((TITLE_CHANGES.get().0, self.saved_change_to("title")));
        Ok(())
    }

    fn before_destroy(&self) -> Result<()> {
        if self.title == "locked" {
            return Err(Error::Other("Failed to destroy Post with id=locked".into()));
        }
        Ok(())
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
pub struct Event {
    pub id: i64,
    pub seats: i64,
    pub starts_on: Date,
    pub capacity: Option<i64>,
}

impl Validations for Event {}

#[nails::model]
#[derive(Debug, Clone, Default)]
pub struct Account {
    pub id: i64,
    pub balance: i64,
    pub lock_version: i64,
    pub updated_at: DateTime,
}

impl Validations for Account {}

#[nails::model]
#[derive(Debug, Clone, Default)]
pub struct Product {
    pub id: i64,
    pub price: Decimal,
}

impl Validations for Product {}

#[nails::model]
#[derive(Debug, Clone, Default)]
#[nails(callbacks, enum(status = ["draft", "published"]))]
pub struct Article {
    pub id: i64,
    pub status: String,
    pub views: i64,
    pub featured: bool,
    pub updated_at: DateTime,
}

impl Validations for Article {}

impl Callbacks for Article {
    fn after_commit(&self) -> Result<()> {
        COMMITTED.with_borrow_mut(|c| c.push(self.views));
        Ok(())
    }
}

fn create_posts(m: &mut Schema) {
    m.create_table("posts", |t| {
        t.string("title");
        t.string("slug");
        t.timestamps();
    });
    m.create_table("products", |t| {
        t.decimal("price").precision(10).scale(2);
    });
}

fn create_comments(m: &mut Schema) {
    m.create_table("comments", |t| {
        t.references("post");
        t.text("body");
        t.timestamps();
    });
}

fn add_replies(m: &mut Schema) {
    m.add_column("comments", "rating", "integer");
    m.add_index("comments", &["body"], false);
    m.create_table("replies", |t| {
        t.references("comment");
    });
}

fn remove_from_comments(m: &mut Schema) {
    m.remove_column("comments", "rating", Some("integer"));
    m.remove_column("comments", "body", Some("text"));
    m.remove_column("comments", "post_id", Some("references"));
}

fn params(pairs: &[(&str, &str)]) -> Params {
    Params::from_pairs(pairs)
}

#[test]
fn active_record() {
    let db = std::env::temp_dir().join(format!("nails_records_{}.sqlite3", std::process::id()));
    let _ = std::fs::remove_file(&db);
    nails::record::establish_connection(&db);
    migration::migrate(&[Migration::new("1", "CreatePosts", create_posts), Migration::new("2", "CreateComments", create_comments)]).unwrap();

    // before_save callback
    let post = Post::create(&params(&[("title", "Hello World")])).unwrap();
    assert_eq!(post.slug, "hello-world");
    assert!(post.created_at > DateTime::default());

    // validations still run first
    assert!(matches!(Post::create(&params(&[("title", " ")])), Err(Error::RecordInvalid(_))));

    // input that doesn't type-cast fails validation instead of saving a default
    with_connection(|c| c.execute("CREATE TABLE events (id INTEGER PRIMARY KEY, seats INTEGER, starts_on DATE, capacity INTEGER)", &[])).unwrap();
    let mut event = Event::new(&params(&[("seats", "abc"), ("starts_on", "2026-13-45"), ("capacity", "lots")]));
    match event.save() {
        Err(Error::RecordInvalid(e)) => assert_eq!(e.full_messages(), vec!["Capacity is not a number", "Seats is not a number", "Starts on is invalid"]),
        other => panic!("expected RecordInvalid, got {other:?}"),
    }
    assert_eq!(Event::count().unwrap(), 0);
    assert!(!serde_json::to_string(&event).unwrap().contains("abc"));
    let raw = minijinja::Value::from_serialize(&event).get_attr("__nails_raw").unwrap();
    assert_eq!(raw.get_attr("seats").unwrap().to_string(), "abc");
    event.update(&params(&[("seats", "12"), ("starts_on", "2026-12-01"), ("capacity", "40")])).unwrap();
    assert_eq!((event.seats, event.starts_on.to_string(), event.capacity), (12, "2026-12-01".into(), Some(40)));
    event.update(&params(&[("capacity", " ")])).unwrap();
    assert_eq!(event.reload().unwrap().capacity, None);

    // partial writes: a no-op save runs no UPDATE, and each copy writes only its own change
    let mut copy = Event::find(event.id).unwrap();
    assert!(!copy.changed());
    assert_queries_count(0, || copy.save().unwrap());
    copy.seats = 20;
    event.capacity = Some(50);
    assert_eq!((copy.changed_attributes(), event.changed_attributes()), (vec!["seats"], vec!["capacity"]));
    copy.save().unwrap();
    event.save().unwrap();
    assert!(!event.changed() && event.saved_changes() == ["capacity"]);
    let reloaded = event.reload().unwrap();
    assert_eq!((reloaded.seats, reloaded.capacity), (20, Some(50)));

    // updated_at only moves when something changed; callbacks see the changes
    let mut post = post.reload().unwrap();
    let stamp = post.updated_at;
    assert_queries_count(0, || post.save().unwrap());
    assert_eq!((post.updated_at, TITLE_CHANGES.get()), (stamp, (false, false)));
    post.title = "Hello Again".into();
    post.save().unwrap();
    assert!(post.updated_at > stamp);
    assert_eq!((TITLE_CHANGES.get(), post.saved_changes()), ((true, true), &["title", "slug", "updated_at"][..]));
    post.title = "Hello World".into();
    post.save().unwrap();

    // optimistic locking: the second of two edits to one version fails
    with_connection(|c| {
        c.execute("CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER, lock_version INTEGER NOT NULL DEFAULT 0, updated_at TEXT)", &[])
    })
    .unwrap();
    let mut first = Account::create(&params(&[("balance", "10")])).unwrap();
    let mut second = Account::find(first.id).unwrap();
    first.balance = 20;
    first.save().unwrap();
    second.balance = 30;
    let stale = second.clone();
    assert!(matches!(second.save(), Err(Error::StaleObject(_))));
    assert_eq!((second.lock_version, second.updated_at, second.changed_attributes()), (0, stale.updated_at, vec!["balance"]));
    assert_eq!((first.lock_version, second.reload().unwrap().balance), (1, 20));
    assert!(matches!(second.destroy(), Err(Error::StaleObject(_))));
    first.with_lock(|a| a.update(&params(&[("balance", "25")]))).unwrap();
    assert_eq!(first.lock_version, 2);
    first.destroy().unwrap();

    // decimal columns are exact: 0.1 + 0.2 comes back as 0.3
    let schema = with_connection(|c| c.query_row::<String>("SELECT sql FROM sqlite_master WHERE name = 'products'", &[])).unwrap();
    assert!(schema.contains("\"price\" decimal(10,2)"), "{schema}");
    let mut product = Product::create(&params(&[("price", "0.1")])).unwrap();
    product.price += "0.2".parse::<Decimal>().unwrap();
    product.save().unwrap();
    assert_eq!(product.reload().unwrap().price.to_string(), "0.3");
    assert_eq!(serde_json::to_value(&product).unwrap()["price"], "0.3");
    assert_eq!(Product::query().sum::<Decimal>("price").unwrap().to_string(), "0.3");
    match Product::create(&params(&[("price", "9.99 USD")])) {
        Err(Error::RecordInvalid(e)) => assert_eq!(e.full_messages(), vec!["Price is not a number"]),
        other => panic!("expected RecordInvalid, got {other:?}"),
    }

    // constraint violations come back typed, like RecordNotUnique / InvalidForeignKey
    with_connection(|c| c.execute("CREATE UNIQUE INDEX index_events_on_seats ON events (seats)", &[])).unwrap();
    let duplicate = with_connection(|c| c.execute("INSERT INTO events (seats) VALUES (20)", &[]));
    assert!(matches!(duplicate, Err(Error::RecordNotUnique(_))), "{duplicate:?}");
    let orphan = with_connection(|c| c.execute("INSERT INTO comments (post_id, created_at, updated_at) VALUES (999, '', '')", &[]));
    assert!(matches!(orphan, Err(Error::InvalidForeignKey(_))), "{orphan:?}");

    // enum: predicates, setters, scopes and an inclusion check, stored as text
    with_connection(|c| c.execute("CREATE TABLE articles (id INTEGER PRIMARY KEY, status TEXT, views INTEGER, featured BOOLEAN, updated_at TEXT)", &[]))
        .unwrap();
    assert!(matches!(Article::create(&params(&[("status", "archived")])), Err(Error::RecordInvalid(_))));
    let mut article = Article::create(&params(&[("status", "draft"), ("views", "1")])).unwrap();
    assert!(article.is_draft() && !article.is_published() && Article::STATUSES == ["draft", "published"]);
    article.set_published();
    article.save().unwrap();
    assert_eq!((Article::published().count().unwrap(), Article::draft().count().unwrap()), (1, 0));

    // after_commit waits for the outermost commit and is dropped on rollback
    COMMITTED.take();
    let rolled_back: Result<()> = nails::transaction(|| {
        article.update(&params(&[("views", "2")]))?;
        Err(Error::Other("boom".into()))
    });
    assert!(rolled_back.is_err() && COMMITTED.take().is_empty());
    nails::transaction(|| {
        article.update(&params(&[("views", "3")]))?;
        let _ = nails::transaction(|| -> Result<()> {
            Article::create(&params(&[("status", "draft"), ("views", "99")]))?;
            Err(Error::Other("inner".into()))
        });
        assert!(COMMITTED.with_borrow(Vec::is_empty));
        Ok(())
    })
    .unwrap();
    assert_eq!(COMMITTED.take(), [3]);

    // update_columns, increment and touch skip validations and callbacks
    let stamp = article.updated_at;
    article.update_column("status", "bogus").unwrap();
    let mut other = Article::find(article.id).unwrap();
    article.increment("views", 2).unwrap();
    other.increment("views", 1).unwrap();
    assert_eq!((article.views, article.changed(), COMMITTED.take().len()), (5, false, 0));
    let reloaded = article.reload().unwrap();
    assert_eq!((reloaded.status.as_str(), reloaded.views, reloaded.updated_at), ("bogus", 6, stamp));
    assert!(article.update_column("nope", 1).is_err() && Article::update_all(&[("views = 0 --", &1)]).is_err());
    article.update_column("status", "draft").unwrap();
    article.toggle("featured").unwrap();
    assert!(article.featured && article.updated_at > stamp && Article::find(article.id).unwrap().featured);
    let stamp = article.updated_at;
    article.touch().unwrap();
    assert!(article.updated_at > stamp && !article.changed());

    // update_all and aggregates
    Article::create(&params(&[("status", "published"), ("views", "10")])).unwrap();
    Article::create(&params(&[("status", "published"), ("views", "20")])).unwrap();
    assert_eq!(Article::where_eq("status", "draft").update_all(&[("views", &4)]).unwrap(), 1);
    let articles = || Article::query();
    assert_eq!((articles().sum::<i64>("views").unwrap(), articles().average("views").unwrap()), (34, Some(34.0 / 3.0)));
    assert_eq!((articles().minimum::<i64>("views").unwrap(), articles().maximum::<i64>("articles.views").unwrap()), (Some(4), Some(20)));
    assert_eq!((articles().none().sum::<i64>("views").unwrap(), articles().none().maximum::<i64>("views").unwrap()), (0, None));
    assert_eq!(articles().order("views DESC").limit(2).sum::<i64>("views").unwrap(), 30);
    assert_eq!(articles().distinct().pluck::<String>("status").unwrap().len(), 2);
    let by_status = articles().group("status").count::<String>().unwrap();
    assert_eq!(by_status.into_iter().collect::<Vec<_>>(), [("draft".into(), 1), ("published".into(), 2)]);
    assert_eq!(
        articles().group("status").having("COUNT(*) > ?", &[&1]).sum::<String, i64>("views").unwrap().into_iter().collect::<Vec<_>>(),
        [("published".into(), 30)]
    );
    assert!(articles().sum::<i64>("views + 1").is_err());

    // has_many build/create stamps the foreign key; belongs_to reads back
    let comment = post.comments().create(&params(&[("body", "First!")])).unwrap();
    assert_eq!(comment.post_id, post.id);
    assert_eq!(comment.post().unwrap().title, "Hello World");
    assert_eq!(post.comments().count().unwrap(), 1);
    assert_eq!(post.comments().build(&params(&[])).post_id, post.id);

    // belongs_to is required by default: "Post must exist"
    match Comment::create(&params(&[("post_id", "999"), ("body", "orphan")])) {
        Err(Error::RecordInvalid(e)) => assert_eq!(e.full_messages(), vec!["Post must exist"]),
        other => panic!("expected RecordInvalid, got {other:?}"),
    }

    // dependent: :destroy
    post.destroy().unwrap();
    assert_eq!(Comment::count().unwrap(), 0);
    assert_eq!(Post::count().unwrap(), 0);

    // before_destroy can abort, and the rollback keeps the children
    let locked = Post::create(&params(&[("title", "locked")])).unwrap();
    locked.comments().create(&params(&[("body", "keep me")])).unwrap();
    assert!(locked.destroy().is_err());
    assert!(Post::exists(locked.id).unwrap());
    assert_eq!(Comment::count().unwrap(), 1);

    // transactions roll back on error, and nest via savepoints
    let result: Result<()> = nails::transaction(|| {
        Post::create(&params(&[("title", "rolled back")]))?;
        Err(Error::Other("boom".into()))
    });
    assert!(result.is_err());
    assert!(Post::find_by("title", "rolled back").unwrap().is_none());

    nails::transaction(|| {
        Post::create(&params(&[("title", "outer")]))?;
        let _ = nails::transaction(|| -> Result<()> {
            Post::create(&params(&[("title", "inner")]))?;
            Err(Error::Other("inner fails".into()))
        });
        Ok(())
    })
    .unwrap();
    assert!(Post::find_by("title", "outer").unwrap().is_some());
    assert!(Post::find_by("title", "inner").unwrap().is_none());

    // a panic rolls back and closes the transaction, so later writes commit
    let panicked = std::panic::catch_unwind(|| {
        nails::transaction(|| -> Result<()> {
            Post::create(&params(&[("title", "panicked")]))?;
            panic!("boom")
        })
    });
    assert!(panicked.is_err());
    assert_eq!(nails::record::with_connection(|c| Ok(c.transaction_depth())).unwrap(), 0);
    assert!(Post::find_by("title", "panicked").unwrap().is_none());
    Post::create(&params(&[("title", "after panic")])).unwrap();
    assert!(Post::find_by("title", "after panic").unwrap().is_some());

    // remove_column on SQLite: plain, indexed, and a reference whose table
    // another table points at; the rest of the row survives.
    let migrations = [
        Migration::new("1", "CreatePosts", create_posts),
        Migration::new("2", "CreateComments", create_comments),
        Migration::new("3", "AddReplies", add_replies),
        Migration::new("4", "RemoveFromComments", remove_from_comments),
    ];
    migration::migrate(&migrations[..3]).unwrap();
    let kept = Comment::all().unwrap().remove(0);
    with_connection(|c| c.execute("INSERT INTO replies (comment_id) VALUES (?)", &[kept.id.to_value()])).unwrap();
    let deleted = locked.comments().create(&params(&[("body", "deleted")])).unwrap();
    deleted.destroy().unwrap();
    migration::migrate(&migrations).unwrap();
    let next_id = with_connection(|c| c.query_row::<i64>("INSERT INTO comments (created_at, updated_at) VALUES ('', '') RETURNING id", &[])).unwrap();
    assert_eq!(next_id, deleted.id + 1);
    let schema = |sql: &str| with_connection(|c| c.query(sql, &[])).unwrap().len();
    assert_eq!(with_connection(|c| c.columns("comments")).unwrap(), ["id", "created_at", "updated_at"]);
    assert_eq!(schema("PRAGMA index_list(comments)"), 0);
    assert_eq!(schema("PRAGMA foreign_key_list(comments)"), 0);
    let row = with_connection(|c| c.query("SELECT id, created_at FROM comments", &[])).unwrap().remove(0);
    assert_eq!((row.get::<i64>("id").unwrap(), row.get::<DateTime>("created_at").unwrap()), (kept.id, kept.created_at));
    assert_eq!(with_connection(|c| c.query_row::<i64>("SELECT COUNT(*) FROM replies", &[])).unwrap(), 1);

    migration::rollback(&migrations, 1).unwrap();
    assert_eq!(with_connection(|c| c.columns("comments")).unwrap(), ["id", "created_at", "updated_at", "post_id", "body", "rating"]);
    assert_eq!(schema("PRAGMA index_list(comments)"), 1);
    assert_eq!(schema("PRAGMA foreign_key_list(comments)"), 1);

    let _ = std::fs::remove_file(&db);
}

#[test]
fn validations() {
    let mut errors = Errors::default();
    errors.validates_numericality_of("age", &"abc".to_string(), Numericality::default());
    errors.validates_numericality_of("age", &"1.5".to_string(), Numericality { only_integer: true, ..Default::default() });
    errors.validates_numericality_of("age", &0_i64, Numericality { greater_than: Some(0.0), less_than_or_equal_to: Some(-1.0), ..Default::default() });
    errors.validates_numericality_of("age", &Some(18_i64), Numericality { only_integer: true, greater_than_or_equal_to: Some(18.0), ..Default::default() });
    errors.add("age", "is not a number");
    assert_eq!(errors.on("age"), vec!["is not a number", "must be an integer", "must be greater than 0", "must be less than or equal to -1"]);
    errors.validates_numericality_of("price", &Decimal::new(999, 2), Numericality { greater_than: Some(10.0), ..Default::default() });
    errors.validates_numericality_of("price", &Decimal::new(1000, 2), Numericality { only_integer: true, ..Default::default() });
    assert_eq!(errors.on("price"), vec!["must be greater than 10"]);

    let mut errors = Errors::default();
    let starts_at = DateTime::default();
    errors.validates_comparison_of("ends_at", &starts_at, Comparison { greater_than: Some(starts_at), ..Default::default() });
    errors.validates_comparison_of("score", &1.5, Comparison { equal_to: Some(2.5), other_than: Some(1.5), ..Default::default() });
    assert_eq!(errors.on("ends_at"), vec![format!("must be greater than {starts_at}")]);
    assert_eq!(errors.on("score"), vec!["must be equal to 2.5", "must be other than 1.5"]);

    let mut errors = Errors::default();
    errors.validates_inclusion_of("status", &"draft".to_string(), &["draft", "published"]);
    errors.validates_inclusion_of("status", &"archived".to_string(), &["draft", "published"]);
    errors.validates_exclusion_of("subdomain", &"www".to_string(), &["www", "admin"]);
    errors.validates_exclusion_of("subdomain", &"blog".to_string(), &["www", "admin"]);
    errors.validates_confirmation_of("password", "secret", None);
    errors.validates_confirmation_of("password", "secret", Some("secret"));
    errors.validates_confirmation_of("password", "secret", Some("typo"));
    errors.validates_acceptance_of("terms_of_service", true);
    errors.validates_acceptance_of("terms_of_service", false);
    assert_eq!(
        errors.full_messages(),
        vec![
            "Status is not included in the list",
            "Subdomain is reserved",
            "Password confirmation doesn't match Password",
            "Terms of service must be accepted"
        ]
    );
}
