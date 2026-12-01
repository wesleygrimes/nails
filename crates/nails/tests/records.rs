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

    let _ = std::fs::remove_file(&db);
}

#[test]
fn validations() {
    let mut errors = Errors::default();
    errors.validates_numericality_of("age", &"abc".to_string(), Numericality::default());
    errors.validates_numericality_of("age", &"1.5".to_string(), Numericality { only_integer: true, ..Default::default() });
    errors.validates_numericality_of("age", &0_i64, Numericality { greater_than: Some(0.0), less_than_or_equal_to: Some(-1.0), ..Default::default() });
    errors.validates_numericality_of("age", &Some(18_i64), Numericality { only_integer: true, greater_than_or_equal_to: Some(18.0), ..Default::default() });
    assert_eq!(errors.on("age"), vec!["is not a number", "must be an integer", "must be greater than 0", "must be less than or equal to -1"]);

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
