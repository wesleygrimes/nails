//! `has_one`, `has_many` :through, `belongs_to`, dependent options, ordered
//! associations, eager loading with includes, select and `default_order`.

use nails::migration::{self, Migration, Schema};
use nails::prelude::*;
use nails::testing::assert_queries_count;

#[nails::model]
#[derive(Debug, Clone, Default)]
#[has_one(Profile, dependent = destroy)]
#[has_many(Post, dependent = restrict_with_error)]
#[has_many(Comment, through = Post)]
#[has_one(Attachment, through = Profile)]
pub struct User {
    pub id: i64,
    pub name: String,
}
impl Validations for User {}

#[nails::model]
#[derive(Debug, Clone, Default)]
#[has_many(Attachment, dependent = nullify)]
pub struct Profile {
    pub id: i64,
    #[belongs_to(User)]
    pub user_id: i64,
    pub bio: String,
}
impl Validations for Profile {}

#[nails::model]
#[derive(Debug, Clone, Default)]
#[has_many(Comment, order = "id DESC", dependent = restrict_with_exception)]
#[has_many(Tag, through = Tagging, order = "id DESC", dependent = destroy)]
pub struct Post {
    pub id: i64,
    #[belongs_to(User)]
    pub user_id: i64,
    pub title: String,
}
impl Validations for Post {}

#[nails::model]
#[derive(Debug, Clone, Default)]
pub struct Comment {
    pub id: i64,
    #[belongs_to(Post)]
    pub post_id: i64,
    pub body: String,
}
impl Validations for Comment {}

#[nails::model]
#[derive(Debug, Clone, Default)]
#[nails(default_order = "name")]
#[has_many(Tagging, dependent = delete_all)]
#[has_many(Attachment, as = attachable, dependent = nullify)]
pub struct Tag {
    pub id: i64,
    pub name: String,
}
impl Validations for Tag {}

#[nails::model]
#[derive(Debug, Clone, Default)]
#[nails(callbacks)]
pub struct Tagging {
    pub id: i64,
    #[belongs_to(Post)]
    pub post_id: i64,
    #[belongs_to(Tag)]
    pub tag_id: i64,
}
impl Validations for Tagging {}
impl Callbacks for Tagging {
    fn before_destroy(&self) -> Result<()> {
        Err(Error::Other("delete_all ran callbacks".into()))
    }
}

#[nails::model]
#[derive(Debug, Clone, Default)]
pub struct Attachment {
    pub id: i64,
    pub profile_id: Option<i64>,
    pub attachable_id: Option<i64>,
    pub attachable_type: Option<String>,
}
impl Validations for Attachment {}

#[nails::model]
#[derive(Debug, Clone, Default)]
pub struct Note {
    pub id: i64,
    #[belongs_to(polymorphic, optional)]
    pub notable_id: i64,
    pub notable_type: String,
}
impl Validations for Note {}

#[nails::model]
#[derive(Debug, Clone, Default)]
#[has_many(Topic)]
pub struct Forum {
    pub id: i64,
    pub name: String,
    pub topics_count: i64,
    pub created_at: DateTime,
    pub updated_at: DateTime,
}
impl Validations for Forum {}

#[nails::model]
#[derive(Debug, Clone, Default)]
pub struct Topic {
    pub id: i64,
    #[belongs_to(Forum, counter_cache, touch)]
    pub forum_id: i64,
    pub title: String,
}
impl Validations for Topic {}

#[nails::model]
#[derive(Debug, Clone, Default)]
#[nails(default_order = "id; DROP TABLE posts")]
pub struct Draft {
    pub id: i64,
    pub name: String,
}
impl Validations for Draft {}

fn schema(m: &mut Schema) {
    m.create_table("users", |t| {
        t.string("name");
    });
    m.create_table("profiles", |t| {
        t.references("user");
        t.text("bio");
    });
    m.create_table("posts", |t| {
        t.references("user");
        t.string("title");
    });
    m.create_table("comments", |t| {
        t.references("post");
        t.text("body");
    });
    m.create_table("tags", |t| {
        t.string("name");
    });
    m.create_table("taggings", |t| {
        t.references("post");
        t.references("tag");
    });
    m.create_table("notes", |t| {
        t.references_polymorphic("notable");
    });
    m.create_table("forums", |t| {
        t.string("name");
        t.integer("topics_count").not_null().default("0");
        t.timestamps();
        t.index(&["name"], true);
    });
    m.create_table("topics", |t| {
        t.references("forum");
        t.string("title");
    });
    m.create_table("attachments", |t| {
        t.references("profile").null = true;
        t.bigint("attachable_id");
        t.string("attachable_type");
    });
}

fn p(pairs: &[(&str, &str)]) -> Params {
    Params::from_pairs(pairs)
}

#[test]
fn associations_and_includes() {
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("queries.sqlite3");
    nails::record::establish_connection(&db);
    migration::migrate(&[Migration::new("1", "Schema", schema)]).unwrap();

    // has_one with build/create and dependent destroy
    let ada = User::create(&p(&[("name", "Ada")])).unwrap();
    assert!(ada.profile().unwrap().is_none());
    assert_eq!(ada.build_profile(&p(&[("bio", "x")])).user_id, ada.id);
    ada.create_profile(&p(&[("bio", "Mathematician")])).unwrap();
    assert_eq!(ada.profile().unwrap().unwrap().bio, "Mathematician");

    // has_many :through
    let rust = Tag::create(&p(&[("name", "rust")])).unwrap();
    let rails = Tag::create(&p(&[("name", "rails")])).unwrap();
    let mut posts = vec![];
    for (i, title) in ["One", "Two", "Three"].iter().enumerate() {
        let post = ada.posts().create(&p(&[("title", title)])).unwrap();
        for _ in 0..i {
            post.comments().create(&p(&[("body", "hi")])).unwrap();
        }
        Tagging::create(&p(&[("post_id", &post.id.to_string()), ("tag_id", &rust.id.to_string())])).unwrap();
        if i == 2 {
            Tagging::create(&p(&[("post_id", &post.id.to_string()), ("tag_id", &rails.id.to_string())])).unwrap();
        }
        posts.push(post);
    }
    let names: Vec<String> = posts[2].tags().order("tags.name").load().unwrap().into_iter().map(|t| t.name).collect();
    assert_eq!(names, ["rails", "rust"]);
    assert_eq!(posts[0].tags().count().unwrap(), 1);
    assert_eq!(Post::query().where_in("id", &[posts[0].id, posts[2].id]).count().unwrap(), 2);
    assert_eq!(Post::query().where_in("id", &[]).count().unwrap(), 0);

    // default_order applies unless a query has its own; unscoped and group skip it
    assert_eq!(Tag::pluck::<String>("name").unwrap(), ["rails", "rust"]);
    assert_eq!(
        (Tag::order("id").pluck::<String>("name").unwrap(), Tag::query().last().unwrap().unwrap().name),
        (vec!["rust".to_string(), "rails".into()], "rust".into())
    );
    assert!(!Tag::unscoped().to_sql().contains("ORDER BY") && Tag::query().to_sql().ends_with("ORDER BY \"tags\".\"name\""));
    assert_eq!(Tag::query().group("name").count::<String>().unwrap().len(), 2);
    assert!(matches!(Draft::query().load(), Err(Error::UnknownAttributeReference(_))));

    // a column name can't break out of its quotes
    assert!(User::where_eq("name\" = \"name\" OR \"name", "nobody").count().is_err());

    // order takes column names only; order_sql is the raw escape hatch
    let titles = |rel: Relation<Post>| rel.load().unwrap().into_iter().map(|p| p.title).collect::<Vec<_>>();
    assert_eq!(titles(Post::order("title")), ["One", "Three", "Two"]);
    assert_eq!(titles(Post::order("title DESC, id")), ["Two", "Three", "One"]);
    assert_eq!(titles(Post::order("posts.id desc nulls last")), ["Three", "Two", "One"]);
    assert_eq!(titles(Post::order("\"posts\".\"id\" ASC")), ["One", "Two", "Three"]);
    assert_eq!(titles(Post::order_sql("LENGTH(title), id")), ["One", "Two", "Three"]);
    for bad in ["id; DROP TABLE posts", "(SELECT 1)", "id--", "LENGTH(title)", "a.b.c", "id DESC DESC", ""] {
        assert!(matches!(Post::order(bad).load(), Err(Error::UnknownAttributeReference(_))), "{bad}");
        assert!(Post::order(bad).count().is_err(), "{bad}");
    }
    assert_eq!(Post::count().unwrap(), 3);

    // count honors limit/offset; first and last order by id unless told otherwise
    assert_eq!((Post::limit(2).count().unwrap(), Post::limit(5).offset(2).count().unwrap()), (2, 1));
    let title = |post: Result<Option<Post>>| post.unwrap().unwrap().title;
    assert_eq!((title(Post::query().first()), title(Post::query().last())), ("One".into(), "Three".into()));
    assert_eq!((title(Post::order("title").last()), title(Post::order("title DESC, id").last())), ("Two".into(), "One".into()));
    assert_eq!(title(Post::limit(2).last()), "Two");
    assert_eq!((titles(Post::order("id").offset(1)), Post::query().offset(1).count().unwrap()), (vec!["Two".to_string(), "Three".into()], 2));
    assert!(matches!(Post::order_sql("LENGTH(title)").last(), Err(Error::IrreversibleOrder(_))));
    assert!(Post::where_eq("title", "Two").exists().unwrap() && !Post::where_eq("title", "Four").exists().unwrap());

    // includes: 1 query for posts + 1 per association, however many posts
    let loaded =
        assert_queries_count(4, || Post::query().order("id").includes(Post::COMMENTS).includes(Post::TAGS).includes(Post::USER).load_included().unwrap());
    let loaded = assert_queries_count(0, || loaded);
    assert_eq!(loaded.iter().map(|p| p.many(Post::COMMENTS).len()).collect::<Vec<_>>(), [0, 1, 2]);
    assert_eq!(loaded.iter().map(|p| p.many(Post::TAGS).len()).collect::<Vec<_>>(), [1, 1, 2]);
    assert!(loaded.iter().all(|p| p.one(Post::USER).map(|u| u.name.as_str()) == Some("Ada")));
    assert_eq!(loaded[0].title, "One", "Loaded derefs to the record");
    let comment_ids = posts[2].comment_ids().unwrap();
    assert!(comment_ids[0] > comment_ids[1], "has_many order applies to post.comments()");
    assert_eq!(loaded[2].many(Post::COMMENTS).iter().map(|c| c.id).collect::<Vec<_>>(), comment_ids, "and to includes");
    assert_eq!(posts[2].tag_ids().unwrap(), [rails.id, rust.id], "an unqualified order isn't ambiguous across the join");
    assert_queries_count(1, || Post::where_eq("title", "Four").includes(Post::USER).includes(Post::COMMENTS).load_included().unwrap());

    // has_many and has_one through a has_many: one JOIN, and preloadable
    let attachment = ada.profile().unwrap().unwrap().attachments().create(&p(&[])).unwrap();
    assert_eq!((ada.comments().count().unwrap(), ada.attachment().unwrap().map(|a| a.id)), (3, Some(attachment.id)));
    let users = assert_queries_count(3, || User::query().includes(User::COMMENTS).includes(User::ATTACHMENT).load_included().unwrap());
    assert_eq!((users[0].many(User::COMMENTS).len(), users[0].one(User::ATTACHMENT).map(|a| a.id)), (3, Some(attachment.id)));
    assert!(ada.add_comment(&mut Comment::default()).is_err(), "only a join table can be added to");

    // templates see post.comments / post.user as plain fields
    let json = serde_json::to_value(&loaded[2]).unwrap();
    assert_eq!(json["title"], "Three");
    assert_eq!(json["comments"].as_array().unwrap().len(), 2);
    assert_eq!(json["user"]["name"], "Ada");

    // has_one preload, and belongs_to back to the owner
    let users = User::query().includes(User::PROFILE).load_included().unwrap();
    assert_eq!(users[0].one(User::PROFILE).unwrap().bio, "Mathematician");
    let profiles = Profile::query().includes(Profile::USER).load_included().unwrap();
    assert_eq!(profiles[0].one(Profile::USER).unwrap().name, "Ada");

    // polymorphic belongs_to: 1 query for notes + 1 per target type present
    let targets: [(&str, i64); 4] = [("Post", posts[0].id), ("Tag", rails.id), ("User", ada.id), ("Post", 9999)];
    for (type_name, id) in targets {
        Note::create(&p(&[("notable_type", type_name), ("notable_id", &id.to_string())])).unwrap();
    }
    let notes = assert_queries_count(3, || Note::query().order("id").includes(Note::NOTABLE.of::<Post>().of::<Tag>().of::<Profile>()).load_included().unwrap());
    assert_eq!(notes[0].polymorphic::<Post>(Note::NOTABLE).unwrap().title, "One");
    assert!(notes[0].polymorphic::<Tag>(Note::NOTABLE).is_none());
    assert_eq!(notes[1].polymorphic::<Tag>(Note::NOTABLE).unwrap().name, "rails");
    assert!(notes[2].polymorphic::<User>(Note::NOTABLE).is_none(), "User wasn't named");
    assert!(notes[3].polymorphic::<Post>(Note::NOTABLE).is_none());
    let json = serde_json::to_value(&notes).unwrap();
    assert_eq!(json[1]["notable"]["name"], "rails");
    assert!(json[2]["notable"].is_null());

    // dependent destroy on has_one
    let grace = User::create(&p(&[("name", "Grace")])).unwrap();
    grace.create_profile(&p(&[("bio", "Admiral")])).unwrap();
    grace.destroy().unwrap();
    assert_eq!(Profile::count().unwrap(), 1);

    // pluck, pick, none, or, where_not, distinct, find_by!
    assert_eq!(Post::order("id").pluck::<String>("title").unwrap(), ["One", "Two", "Three"]);
    assert_eq!(Post::order("id").pluck2::<i64, String>("id", "posts.title").unwrap()[0], (posts[0].id, "One".into()));
    assert_eq!(Post::order("title DESC").pick::<String>("title").unwrap().as_deref(), Some("Two"));
    for bad in ["title; DROP TABLE posts", "LENGTH(title)", "a.b.c", ""] {
        assert!(matches!(Post::pluck::<String>(bad), Err(Error::UnknownAttributeReference(_))), "{bad}");
    }
    assert_eq!((Post::none().count().unwrap(), Post::where_not("title", "One").count().unwrap()), (0, 2));
    assert_eq!(titles(Post::where_eq("title", "One").or(Post::where_eq("title", "Three")).order("id")), ["One", "Three"]);
    let commented = || Post::query().joins("INNER JOIN comments ON comments.post_id = posts.id");
    assert_eq!((commented().count().unwrap(), commented().distinct().count().unwrap(), commented().distinct().pluck::<i64>("id").unwrap().len()), (3, 2, 2));
    assert_eq!(Post::find_by("title", "One").unwrap().or_not_found().unwrap().id, posts[0].id);
    let missing = Post::find_by("title", "Nope").unwrap();
    assert!(missing.is_none());
    assert!(matches!(missing.or_not_found(), Err(Error::RecordNotFound(message)) if message == "Couldn't find Post"));
    assert_eq!(Comment::query().group("post_id").count::<i64>().unwrap().into_values().collect::<Vec<_>>(), [1, 2]);
    let by_user = || Post::query().group("user_id");
    let average = posts.iter().map(|p| p.id).sum::<i64>() as f64 / 3.0;
    assert_eq!(
        (by_user().minimum::<i64, String>("title").unwrap()[&ada.id].as_str(), by_user().maximum::<i64, String>("title").unwrap()[&ada.id].as_str()),
        ("One", "Two")
    );
    assert_eq!(by_user().average::<i64, f64>("id").unwrap()[&ada.id], average);
    assert!(by_user().maximum::<i64, i64>("id; --").is_err());

    // find_or_create_by through an association keeps its scope
    assert_eq!(ada.posts().find_or_create_by(&[("title", &"One")]).unwrap().id, posts[0].id);
    let four = ada.posts().find_or_create_by(&[("title", &"Four")]).unwrap();
    assert!(four.is_persisted() && four.user_id == ada.id);
    assert!(Post::find_or_initialize_by(&[("title", &"Five")]).unwrap().is_new_record());

    // find_each / in_batches walk ids in batches, one query per batch
    let mut seen = vec![];
    assert_queries_count(3, || {
        Post::find_each(2, |p| {
            seen.push(p.title);
            Ok(())
        })
        .unwrap();
    });
    assert_eq!(seen, ["One", "Two", "Three", "Four"]);
    let mut sizes = vec![];
    Post::where_not("title", "One")
        .find_in_batches(2, |b| {
            sizes.push(b.len());
            Ok(())
        })
        .unwrap();
    assert_eq!(sizes, [2, 1]);
    let mut titles = vec![];
    Post::query()
        .select(&["title"])
        .find_each(2, |p| {
            titles.push(p.title);
            Ok(())
        })
        .unwrap();
    assert_eq!(titles, ["One", "Two", "Three", "Four"], "a select without id still pages by id");
    Post::query().in_batches(3, |batch| batch.update_all(&[("title", &"Renamed")]).map(|_| ())).unwrap();
    assert_eq!(Post::where_eq("title", "Renamed").count().unwrap(), 4);

    // restrict_with_error / restrict_with_exception refuse and roll back
    assert_eq!(ada.destroy().unwrap_err().to_string(), "Validation failed: Cannot delete record because dependent posts exist");
    assert!(ada.profile().unwrap().is_some(), "the profile destroy rolled back");
    assert!(matches!(posts[2].destroy(), Err(Error::DeleteRestriction(m)) if m == "Cannot delete record because of dependent comments"));

    // delete_all skips callbacks; nullify clears the id, and the type for `as`
    let profile = ada.profile().unwrap().unwrap();
    let mut attachment = profile.attachments().create(&p(&[])).unwrap();
    rails.add_attachment(&mut attachment).unwrap();
    rails.destroy().unwrap();
    let attachment = Attachment::find(attachment.id).unwrap();
    assert_eq!((Tagging::count().unwrap(), attachment.attachable_id, attachment.attachable_type, attachment.profile_id), (3, None, None, Some(profile.id)));
    profile.destroy().unwrap();
    assert_eq!(Attachment::find(attachment.id).unwrap().profile_id, None);

    // through + destroy deletes the join records, not the targets
    posts[0].destroy().unwrap();
    assert_eq!((Tagging::count().unwrap(), Tag::count().unwrap()), (2, 1));

    // insert_all skips duplicates and fills timestamps; upsert_all updates on unique_by
    assert_eq!(Forum::insert_all(&[&[("name", &"rust")], &[("name", &"rails")], &[("name", &"rust")]]).unwrap(), 2);
    assert_eq!(Forum::upsert_all(&[&[("name", &"rust"), ("topics_count", &7)], &[("name", &"go"), ("topics_count", &0)]], &["name"]).unwrap(), 2);
    assert_eq!(Forum::order("name").pluck2::<String, i64>("name", "topics_count").unwrap(), [("go".into(), 0), ("rails".into(), 0), ("rust".into(), 7)]);
    assert!(Forum::find_by("name", "go").unwrap().unwrap().created_at > DateTime::default());
    assert!(Forum::insert_all(&[&[("name; --", &"x")]]).is_err() && Forum::upsert_all(&[&[("name", &"x")]], &["nope"]).is_err());
    assert!(Forum::insert_all(&[&[("name", &"a")], &[("topics_count", &1)]]).is_err());

    // select: partial records save only the columns they loaded
    let mut partial = Forum::select(&["id", "name"]).where_eq("name", "rust").take().unwrap().unwrap();
    assert_eq!((partial.name.as_str(), partial.topics_count), ("rust", 0));
    partial.name = "rust-lang".into();
    partial.save().unwrap();
    assert_eq!(Forum::find(partial.id).unwrap().topics_count, 7);
    partial.name = "rust".into();
    partial.save().unwrap();
    partial.topics_count = 1;
    assert!(matches!(partial.save(), Err(Error::MissingAttribute(_))));
    assert!(matches!(Forum::select(&["name"]).take().unwrap().unwrap().save(), Err(Error::MissingAttribute(_))), "without an id");
    assert!(matches!(Forum::select(&["name; --"]).load(), Err(Error::UnknownAttributeReference(_))));

    // counter_cache and touch: create, move to another forum, destroy, reset
    let forum = |name: &str| Forum::find_by("name", name).unwrap().unwrap();
    let (rust, rails) = (forum("rust"), forum("rails"));
    Forum::update_all(&[("updated_at", &DateTime::default())]).unwrap();
    let mut topic = Topic::create(&p(&[("forum_id", &rust.id.to_string()), ("title", "Hi")])).unwrap();
    assert_eq!(forum("rust").topics_count, 8);
    assert!(forum("rust").updated_at > DateTime::default() && forum("rails").updated_at == DateTime::default());
    topic.update(&p(&[("forum_id", &rails.id.to_string())])).unwrap();
    assert_eq!((forum("rust").topics_count, forum("rails").topics_count), (7, 1));
    assert!(forum("rails").updated_at > DateTime::default());
    let mut unloaded = Topic::default();
    (unloaded.id, unloaded.forum_id) = (topic.id, rails.id);
    unloaded.save().unwrap();
    assert_eq!(forum("rails").topics_count, 1, "no known original forum, so no counter change");
    topic.destroy().unwrap();
    assert_eq!(forum("rails").topics_count, 0);
    Forum::reset_counters(rust.id, Forum::TOPICS).unwrap();
    assert_eq!(forum("rust").topics_count, 0);

    // where_eq / where_not with None emit IS NULL / IS NOT NULL
    let mut null_att = Attachment::default();
    null_att.save().unwrap();
    let mut typed_att = Attachment { attachable_type: Some("Post".into()), ..Default::default() };
    typed_att.save().unwrap();
    assert!(Attachment::where_eq("attachable_type", None::<String>).load().unwrap().iter().any(|a| a.id == null_att.id));
    assert!(!Attachment::where_eq("attachable_type", None::<String>).load().unwrap().iter().any(|a| a.id == typed_att.id));
    assert!(Attachment::where_not("attachable_type", None::<String>).load().unwrap().iter().any(|a| a.id == typed_att.id));
    assert!(!Attachment::where_not("attachable_type", None::<String>).load().unwrap().iter().any(|a| a.id == null_att.id));

    // empty update_all / update_counters are no-ops
    assert_eq!(Forum::update_all(&[]).unwrap(), 0);
    assert_eq!(Forum::update_counters(rust.id, &[]).unwrap(), 0);

    // Loaded<M> serializes preloaded associations lazily so view metadata is preserved
    let mut u = User { name: "Ada".into(), ..Default::default() };
    u.save().unwrap();
    let mut post = Post { user_id: u.id, title: "Hello".into(), ..Default::default() };
    post.save().unwrap();
    let mut comment = Comment { post_id: post.id, body: "Nice".into(), ..Default::default() };
    comment.save().unwrap();
    let loaded = Post::where_eq("id", post.id).includes(Post::COMMENTS).load_included().unwrap();
    let view_val = minijinja::Value::from_serialize(&loaded[0]);
    let first_comment = view_val.get_attr("comments").unwrap().get_item(&minijinja::Value::from(0)).unwrap();
    assert_eq!(first_comment.get_attr("__nails_model").unwrap().as_str(), Some("comment"));

    // without_foreign_keys restores PRAGMA foreign_keys = ON even on panic
    let panicked = std::panic::catch_unwind(|| nails::record::with_connection(|c| c.without_foreign_keys(|| -> Result<()> { panic!("boom") })));
    assert!(panicked.is_err());
    let fk_enabled: i64 = nails::record::with_connection(|c| c.query_row("PRAGMA foreign_keys", &[])).unwrap();
    assert_eq!(fk_enabled, 1);
}
