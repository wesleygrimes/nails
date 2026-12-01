# Nails

Nails brings Rails conventions to Rust. You get the same app layout, the same
generators, the same REST routes and the same scaffold output. Under the hood
it uses axum and tokio for HTTP, SQLite or Postgres for the database and minijinja for
templates. Your own code stays synchronous, like Rails: models and controllers
are plain functions with no `.await`. Views are `.html.jinja` files.

If you know Rails, most of what you need is in the [Rails → Nails](#rails--nails)
tables below.

## Quick start

You need a Rust toolchain. Install the CLI from a checkout of this repo:

```sh
git clone https://github.com/wesleygrimes/nails
cd nails
cargo install --path crates/nails-cli
```

Generated apps depend on the `nails` crate by path, pointing at this checkout,
so keep it where it is. Set `NAILS_PATH` to use a different copy.

Then make an app:

```sh
nails new blog
cd blog
nails generate scaffold Post title:string body:text published:boolean
nails db:migrate
nails server        # http://localhost:3000/posts
```

`nails server` compiles the app, then rebuilds and restarts it when a `.rs`
file changes. Compile errors show up in the browser. Run `nails` with no
arguments to list every command.

## What `nails new` makes

The same layout as a Rails app, with Rust files where Rails has Ruby. Here it
is after `nails g scaffold Post title:string`:

```text
blog/
├── Cargo.toml
├── app/
│   ├── controllers/
│   │   ├── mod.rs
│   │   └── posts_controller.rs
│   ├── jobs/mod.rs
│   ├── mailers/mod.rs
│   ├── models/
│   │   ├── mod.rs
│   │   └── post.rs
│   └── views/
│       ├── layouts/
│       │   ├── application.html.jinja
│       │   ├── mailer.html.jinja
│       │   └── mailer.text.jinja
│       └── posts/
│           ├── _form.html.jinja
│           ├── _post.html.jinja
│           ├── _post.json.jinja
│           ├── edit.html.jinja
│           ├── index.html.jinja
│           ├── index.json.jinja
│           ├── new.html.jinja
│           ├── show.html.jinja
│           └── show.json.jinja
├── config/
│   ├── credentials.yml.enc
│   ├── database.yml
│   ├── master.key           # git-ignored
│   └── routes.rs
├── db/
│   ├── migrate/
│   │   ├── 20261201195110_create_posts.rs
│   │   └── mod.rs           # rewritten by the generators
│   ├── schema.sql           # written by db:migrate
│   └── seeds.rs
├── public/                  # 404.html, 500.html, robots.txt, assets/
├── src/
│   ├── lib.rs               # the Application: routes, migrations, jobs
│   └── main.rs              # the binary behind `nails server`, `db:*`, ...
├── test/
│   ├── controllers/posts_controller_test.rs
│   ├── fixtures/posts.yml
│   ├── models/post_test.rs
│   ├── main.rs
│   └── test_helper.rs
├── log/  storage/  tmp/
└── README.md
```

## A short tour

The code below is what the generators write, plus a few lines added by hand.

### Models

A model is a struct with `#[derive(Model)]`. The table is the plural of the
struct name. Associations are attributes; validations go in `Validations`.

```rust
use nails::prelude::*;

#[derive(Model, Debug, Clone, Default)]
#[has_many(Comment, dependent = destroy)]
pub struct Post {
    pub id: i64,
    pub title: String,
    pub body: String,
    pub published: bool,
    pub created_at: DateTime,
    pub updated_at: DateTime,
}

impl Validations for Post {
    fn validate(&self, errors: &mut Errors) {
        errors.validates_presence_of("title", &self.title);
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
```

That gives you `post.comments()`, `comment.post()`, `Post::find(id)`,
`Post::where_eq("title", "x").order("created_at DESC").load()` and the rest.

### Controllers

Controllers implement `Controller`. This is the scaffold's `create`:

```rust
fn create(c: &mut Ctx) -> Result<Response> {
    let mut post = Post::new(&post_params(c)?);

    match post.save() {
        Ok(()) => c.respond_to(
            |c| {
                c.flash("notice", "Post was successfully created.");
                c.redirect_to(c.path_for("post", &post))
            },
            |c| Ok(c.render_status("show", 201, context! { post })?.location(&c.url_for("post", &post))),
        ),
        Err(Error::RecordInvalid(errors)) => c.respond_to(
            |c| c.render_status("new", 422, context! { post, errors }),
            |c| c.render_json(422, &errors.as_json()),
        ),
        Err(e) => Err(e),
    }
}

// Only allow a list of trusted parameters through.
fn post_params(c: &Ctx) -> Result<Params> {
    c.params().expect("post", &["title", "body", "published"])
}
```

Routes live in `config/routes.rs`:

```rust
pub fn draw(r: &mut Routes) {
    r.resources::<PostsController>("posts");
    r.get("/up", nails::health::show).as_("nails_health_check");
}
```

### Views

Views are Jinja templates in `app/views`. Rails helpers keep their names and
use Jinja call syntax. This is the scaffold's `index.html.jinja`:

```jinja
<p style="color: green">{{ notice }}</p>

{{ content_for("title", "Posts") }}

<h1>Posts</h1>

<div id="posts">
  {% for post in posts %}
    {% include "posts/_post.html.jinja" %}
    <p>
      {{ link_to("Show this post", post_path(post)) }}
    </p>
  {% endfor %}
</div>

{{ link_to("New post", new_post_path()) }}
```

### Databases

Apps use SQLite by default, with the databases in `storage/<env>.sqlite3`.
For Postgres, pass `-d postgresql` (or `--database=postgresql`), as in Rails:

```sh
nails new blog -d postgresql
cd blog
nails db:create     # blog_development
```

That turns on the `postgres` feature in `Cargo.toml` and writes a
`config/database.yml` for a server on localhost:

```yaml
default: &default
  adapter: postgresql
  host: localhost

development:
  <<: *default
  database: blog_development

test:
  <<: *default
  database: blog_test
```

Add `username`, `password` or `port` there if your server needs them. Every
app gets a `config/database.yml`; a SQLite app's says `adapter: sqlite3`.
`DATABASE_URL` overrides the file, for example in production, and
`nails dbconsole` opens `psql` or `sqlite3` on whichever database the app
would use.

On Postgres, migrations create `bigserial` ids, `bigint` references,
`timestamp(6)` and `numeric` columns, and `db/schema.sql` comes from
`pg_dump`, like Rails' `structure.sql`.

With a Postgres `test:` database, `nails test` recreates it on each run
(its name must contain "test"), loads the fixtures once, and rolls each test
back, like Rails' transactional tests. `DATABASE_URL` is ignored there, so it
can't point the suite at another database.

### Tests

`nails test` runs `test/`. Each test gets its own database, loaded with the
YAML fixtures in `test/fixtures` and rolled back at the end. The scaffold
writes integration tests like this one:

```rust
#[test]
fn should_create_post() {
    let (mut t, post) = setup();
    assert_difference(|| Post::count().unwrap(), 1, || {
        t.post(&t.path("posts"), &[("post[title]", post.title.clone()), ("post[body]", post.body.clone()), ("post[published]", post.published.to_string())]);
    });
    t.assert_redirected_to(&t.path_for("post", &Post::last().unwrap().unwrap()));
}
```

System tests drive headless Chrome. `nails g system_test posts` creates
`test/system/posts_test.rs`, and `nails test:system` runs it:

```rust
#[test]
fn creating_a_post() {
    let t = browser();
    t.visit(&t.path("posts"));
    t.click_on("New post");

    t.fill_in("Title", "Hello");
    t.click_on("Create Post");

    t.assert_text("Post was successfully created.");
}
```

A failing system test saves a screenshot to `tmp/screenshots/`.

## Rails → Nails

### Active Record

| Rails | Nails |
|---|---|
| `class Post < ApplicationRecord` | `#[derive(Model)] struct Post` |
| `validates :title, presence: true` | `errors.validates_presence_of("title", &self.title)` |
| `Post.find(params.expect(:id))` | `Post::find(c.params().id()?)` |
| `Post.where(title: "x").order(...)` | `Post::where_eq("title", "x").order("...").load()` |
| `Post.where(id: [1, 2])`, `joins(...)` | `.where_in("id", &[1, 2])`, `.joins("INNER JOIN ...")` |
| `Post.where(...).ids`, `delete_all`, `destroy_all` | same names on `Relation` |
| `before_save :set_slug` | `#[nails(callbacks)]` + `impl Callbacks { fn before_save }` |
| `ActiveRecord::Base.transaction { }` | `nails::transaction(\|\| { ... })` (nests via savepoints) |
| `ActiveRecord::Base.connection.select_all(sql)` | `nails::record::with_connection(\|c\| c.query(sql, &[id.to_value()]))` |

### Associations

| Rails | Nails |
|---|---|
| `has_many :comments, dependent: :destroy` | `#[has_many(Comment, dependent = destroy)]` on the struct |
| `belongs_to :post` | `#[belongs_to(Post)] pub post_id: i64` |
| `has_one :profile, dependent: :destroy` | `#[has_one(Profile, dependent = destroy)]` → `profile()`, `create_profile` |
| `has_many :tags, through: :taggings` | `#[has_many(Tag, through = Tagging)]` → `post.tags()` |
| `post.comments.create(params)` | `post.comments().create(&params)?` |
| `post.comments << comment`, `post.comment_ids` | `post.add_comment(&mut comment)?`, `post.comment_ids()?` |
| `post.tags << tag`, `post.tags.delete(tag)` | `post.add_tag(&mut tag)?`, `post.remove_tag(&tag)?` (join records only) |
| `post.tag_ids = [1, 2]` | `post.set_tag_ids(&[1, 2])?` (in a transaction) |
| `Post.includes(:comments, :user)` | `Post::query().includes(Post::COMMENTS).includes(Post::USER).load_included()?` |
| `post.comments` (preloaded) | `post.many(Post::COMMENTS)`; `{{ post.comments }}` in templates |
| `belongs_to :commentable, polymorphic: true` | `#[belongs_to(polymorphic)] commentable_id` + `commentable_type: String` → `comment.commentable::<Post>()?` (`None` for another type), `set_commentable(&post)` |
| `has_many :comments, as: :commentable` | `#[has_many(Comment, as = commentable)]` (also `has_one`, `dependent = destroy`, `includes`) |
| `g model Comment commentable:references{polymorphic}` | same; `t.references_polymorphic("commentable")` in the migration |
| fixtures: `commentable: one (Post)` | same |

### Controllers, routes and views

| Rails | Nails |
|---|---|
| `resources :posts` | `r.resources::<PostsController>("posts")` |
| `root "posts#index"` | `r.root(PostsController::index)` |
| `params.expect(post: [:title])` | `c.params().expect("post", &["title"])` |
| `before_action :authenticate, only: [:edit]` | `fn before_action(c)` + `c.action_in(&["edit"])` |
| `redirect_to @post, notice: "..."` | `c.flash("notice", "..."); c.redirect_to(c.path_for("post", &post))` |
| `render :new, status: :unprocessable_entity` | `c.render_status("new", 422, context! { post, errors })` |
| `respond_to { \|format\| format.json { } }` | `c.respond_to(\|c\| html..., \|c\| json...)` |
| `render json: @post.errors, status: 422` | `c.render_json(422, &errors.as_json())` |
| `cookies.signed[:user_id]`, `cookies.encrypted[:token]` | `c.cookies.signed("user_id")`, `c.cookies.encrypted("token")` |
| `app/views/posts/index.html.erb` | `app/views/posts/index.html.jinja` |
| `index.json.jbuilder` | `index.json.jinja` (values auto JSON-encoded) |
| `<%= yield %>` / `content_for :title` | `{{ yield }}` / `{{ content_for("title", "...") }}` |
| `link_to`, `button_to`, `form_with` | same names, Jinja call syntax |
| `rails new --api` | `nails new --api` (no sessions, CSRF or views) |
| `rails new -d postgresql` | `nails new -d postgresql` |

### Jobs and mail

| Rails | Nails |
|---|---|
| `CleanupJob.perform_later(post)` | `CleanupJob { post_id }.perform_later()?` |
| `set(wait: 1.hour).perform_later` | `.perform_later_in(Duration::from_secs(3600))` |
| Solid Queue / `bin/jobs` | `nails_jobs` SQLite table / `nails jobs` (in-server in development) |
| `UserMailer.with(user:).welcome.deliver_later` | `UserMailer::welcome(&user).deliver_later()?` |
| letter_opener / `ActionMailer::Base.deliveries` | `/nails/mails` in development / `nails::mailer::deliveries()` in test |

### Testing

| Rails | Nails |
|---|---|
| `bin/rails test` | `nails test` (each test: own in-memory DB, rolled back) |
| `test/fixtures/posts.yml`, `posts(:one)` | same YAML, `fixture::<Post>("one")` (same ids as Rails) |
| `get posts_url; assert_response :success` | `t.get(&t.path("posts")); t.assert_response("success")` |
| `assert_select "h1", "Posts"`, `count: 2` | `t.assert_select_text("h1", "Posts")`, `t.assert_select_count("li", 2)` |
| `assert_difference("Post.count") { }` | `assert_difference(\|\| Post::count().unwrap(), 1, \|\| { ... })` |
| `assert_queries_count(2) { }` | `assert_queries_count(2, \|\| { ... })` |
| `assert_enqueued_jobs`, `assert_emails` | same names, plus `perform_enqueued_jobs()` |
| `bin/rails test:system` | `nails test:system` (headless Chrome; fixtures reloaded per test, one test at a time) |
| `bin/rails g system_test posts` | `nails g system_test posts` (the first adds test/system and the `system-tests` feature) |
| `visit posts_url; click_on "New post"` | `t.visit(&t.path("posts")); t.click_on("New post")` |
| `fill_in "Title", with: "Hi"`, `check`, `select` | `t.fill_in("Title", "Hi")`, `t.check(..)`, `t.select(option, from)` |
| `assert_text`, `assert_selector`, `assert_current_path` | same names, retried for 5s; a failure saves `tmp/screenshots/*.png` |

### Command line

| Rails | Nails |
|---|---|
| `bin/rails server` (code reloading) | `nails server`: rebuilds and restarts on `.rs` changes; compile errors show in the browser |
| `bin/rails db:migrate`, `routes`, `s` | `nails db:migrate`, `nails routes`, `nails s` |
| `bin/rails runner "Post.count"` | `nails runner 'Post::count()?'` |
| `bin/rails generate script backfill` | `nails g script backfill` → `nails runner script/backfill.rs` |
| `bin/rails console` | `nails console` (one expression per line, no saved variables) |
| `bin/rails dbconsole` | `nails dbconsole` (psql or sqlite3) |
| `config/credentials.yml.enc` + `master.key` | same files (AES-128-GCM; YAML payload, not Rails-interchangeable) |
| `bin/rails credentials:edit -e production` | `nails credentials:edit -e production` |
| `Rails.application.credentials.dig(:aws, :key)` | `nails::credentials().get("aws.key")` |

Generators: `scaffold`, `model`, `migration`, `controller`, `job`, `mailer`,
`script` and `system_test`. Field types: `string`, `text`, `integer`, `float`,
`decimal`, `boolean`, `date`, `datetime` and `references`.

## How Nails compares

**[Loco](https://loco.rs)** is also a Rails-inspired Rust framework, with a
CLI, generators, workers and mailers. The differences:

- Loco app code is async. In Nails, models and controllers are plain
  synchronous functions, like Rails.
- Loco uses SeaORM, with entity files and SeaORM's query API. Nails has its
  own Active Record layer: `Post::find`, `has_many`, `through`, polymorphic
  associations, callbacks and `includes`.
- Loco is shaped by Rails but has its own layout and names. Nails copies Rails
  as closely as Rust allows: the same app layout, generators, `db:` tasks,
  fixtures, `assert_select`, system tests, credentials, `console` and
  `dbconsole`.
- Loco is older, with releases and a community. Nails is new.

**[Rust on Nails](https://rust-on-nails.com)** has a similar name but is a
guide and starter template for a full-stack Rust architecture (axum, Postgres,
typed SQL, migrations, deployment). It isn't a framework and has no
generators or ORM. You assemble the pieces yourself. The two projects aren't
related.

## Workspace layout

```text
nails/
├── crates/
│   ├── nails/                  # the framework
│   │   ├── src/
│   │   │   ├── app.rs          # Application, boot, the HTTP server, db:* commands
│   │   │   ├── record.rs       # Active Record: Model, Relation, validations, transactions
│   │   │   ├── assoc.rs        # associations and includes
│   │   │   ├── db.rs           # Value, Row, Connection (SQLite and Postgres)
│   │   │   ├── db/             # config/database.yml, the Postgres backend
│   │   │   ├── migration.rs    # migration DSL, schema_migrations, schema dump
│   │   │   ├── controller.rs   # Controller, Ctx, respond_to, filters
│   │   │   ├── routing.rs      # resources and path helpers
│   │   │   ├── view.rs         # minijinja views and helpers
│   │   │   ├── session.rs  cookies.rs  credentials.rs  params.rs
│   │   │   ├── jobs.rs  mailer.rs
│   │   │   ├── testing.rs      # IntegrationTest, fixtures, assertions
│   │   │   └── system_testing* # SystemTest and a small Chrome DevTools client
│   │   └── tests/              # records, queries, jobs, postgres
│   ├── nails-macros/           # #[derive(Model)]
│   └── nails-cli/              # the `nails` command
│       └── src/                # new, generate, dev server, runner, credentials, templates
├── .github/                    # CI, issue and PR templates
├── CONTRIBUTING.md
└── README.md
```

## Not built yet

- `includes` on a polymorphic `belongs_to`
- Removing a reference column (SQLite needs a table rebuild)
- Action Cable and Active Storage
- A console that keeps variables between lines
- Kamal deploys
- MySQL

## Working on Nails

```sh
cargo test --workspace                    # framework, macros and CLI
cargo test -p nails --features system-tests   # adds the headless Chrome code

# Against a real Postgres (the database is dropped and recreated):
NAILS_TEST_DATABASE_URL=postgres://postgres@localhost/nails_test \
  cargo test -p nails --features postgres --test postgres
```

System tests look for Chrome on the usual paths. Set `CHROME_PATH` to point at
a different binary.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in Nails by you, as defined in the Apache-2.0 license, shall be
dual licensed as above, without any additional terms or conditions.
