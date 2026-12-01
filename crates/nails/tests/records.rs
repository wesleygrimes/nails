//! ActiveRecord behavior against a real SQLite file: associations,
//! callbacks, validations and transactions. One test fn because the
//! connection is process-global.

use nails::migration::{self, Migration, Schema};
use nails::prelude::*;

#[derive(Model, Debug, Clone, Default)]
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
        self.slug = self.title.to_lowercase().replace(' ', "-");
        Ok(())
    }

    fn before_destroy(&self) -> Result<()> {
        if self.title == "locked" {
            return Err(Error::Other("Failed to destroy Post with id=locked".into()));
        }
        Ok(())
    }
}

#[derive(Model, Debug, Clone, Default)]
pub struct Comment {
    pub id: i64,
    #[belongs_to(Post)]
    pub post_id: i64,
    pub body: String,
    pub created_at: DateTime,
    pub updated_at: DateTime,
}

impl Validations for Comment {}

fn create_posts(m: &mut Schema) {
    m.create_table("posts", |t| {
        t.string("title");
        t.string("slug");
        t.timestamps();
    });
}

fn create_comments(m: &mut Schema) {
    m.create_table("comments", |t| {
        t.references("post");
        t.text("body");
        t.timestamps();
    });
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

    let _ = std::fs::remove_file(&db);
}
