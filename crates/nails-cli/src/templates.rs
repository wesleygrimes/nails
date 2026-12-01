//! File templates for `nails new` and the generators. Placeholders are
//! `__UPPERCASE__` so they never collide with Jinja's `{{ }}`.

pub mod app {
    pub const CARGO_TOML: &str = r##"[package]
name = "__APP__"
version = "0.1.0"
edition = "2024"

[dependencies]
nails = { path = "__NAILS_PATH__" }
serde = { version = "1", features = ["derive"] }

# `nails test` runs the suite in test/, like Rails' test directory.
[[test]]
name = "test"
path = "test/main.rs"

# Keeps this app out of any enclosing Cargo workspace.
[workspace]
"##;

    pub const README: &str = r##"# __TITLE__

A [Nails](https://github.com/) __VERSION__ application.

    nails db:create      # create the database (config/database.yml)
    nails db:migrate     # run migrations
    nails db:prepare     # both of the above
    nails server         # http://localhost:3000
    nails routes         # list routes
    nails test           # cargo test
"##;

    pub const DATABASE_YML_SQLITE: &str = r##"# SQLite. The database files live in storage/.
#
# DATABASE_URL overrides this file, e.g. postgres://user:pass@host/db or
# sqlite3:storage/other.sqlite3.
default: &default
  adapter: sqlite3

development:
  <<: *default
  database: storage/development.sqlite3

test:
  <<: *default
  database: storage/test.sqlite3

production:
  <<: *default
  database: storage/production.sqlite3
"##;

    pub const DATABASE_YML_POSTGRES: &str = r##"# PostgreSQL. Create the databases with `nails db:create`.
#
# Add username, password and port here if your server needs them. In
# production, set DATABASE_URL (postgres://user:pass@host/db); it overrides
# this file.
default: &default
  adapter: postgresql
  host: localhost

development:
  <<: *default
  database: __APP___development

# Dropped and recreated by `nails test`; its name must contain "test".
test:
  <<: *default
  database: __APP___test
"##;

    pub const GITIGNORE: &str = r##"/target
/config/master.key
/config/credentials/*.key
/log/*
!/log/.keep
/tmp/*
!/tmp/.keep
/storage/*
!/storage/.keep
"##;

    pub const MAIN_RS: &str = r##"// This is `bin/rails`: `nails server`, `nails db:migrate` etc. run this binary.

fn main() {
    __APP__::application().run();
}
"##;

    pub const LIB_RS: &str = r##"// This is config/application.rb: the app's code, compiled as a library so the
// binary and the test suite share it.

#[path = "../app/mod.rs"]
pub mod app;
#[path = "../config/routes.rs"]
pub mod routes;
#[path = "../db/migrate/mod.rs"]
pub mod migrate;
#[path = "../db/seeds.rs"]
pub mod seeds;

pub fn application() -> nails::Application {
    nails::Application::new("__APP__")
        .routes(routes::draw)
        .jobs(app::jobs::register)
        .migrations(migrate::all())
        .seeds(seeds::run)
}
"##;

    pub const TEST_MAIN: &str = r##"// The test suite, run with `nails test`. Every file under test/ is a module.
mod controllers;
mod models;
mod test_helper;
"##;

    pub const TEST_HELPER: &str = r##"// Shared setup for every test, like test/test_helper.rb.
#![allow(dead_code, unused_imports)]

pub use __APP__::app::models::*;
pub use nails::prelude::*;
pub use nails::testing::*;

/// An integration session (`ActionDispatch::IntegrationTest`). Its database
/// changes roll back when it drops.
pub fn app() -> IntegrationTest {
    IntegrationTest::new(__APP__::application)
}

/// For model tests (`ActiveSupport::TestCase`): `let _db = setup();`
pub fn setup() -> TestTransaction {
    nails::testing::setup(__APP__::application)
}
"##;

    pub const SYSTEM_TEST_MAIN: &str = r##"// System tests, run with `nails test:system`. Each drives headless Chrome
// against the app on a random port, one test at a time.
mod application_system_test_case;
"##;

    pub const APPLICATION_SYSTEM_TEST_CASE: &str = r##"// Shared setup for system tests, like test/application_system_test_case.rb.
#![allow(dead_code, unused_imports)]

pub use __APP__::app::models::*;
pub use nails::prelude::*;
pub use nails::system_testing::*;
pub use nails::testing::{assert_difference, assert_no_difference, deliveries, fixture, fixture_id};

/// A browser session (`ApplicationSystemTestCase`) on a fresh copy of the
/// fixtures. A failing test saves a screenshot to tmp/screenshots/.
pub fn browser() -> SystemTest {
    SystemTest::new(__APP__::application)
}
"##;

    pub const TEST_MODELS_MOD: &str = "// Model tests are added here by `nails generate`.\n";

    pub const TEST_CONTROLLERS_MOD: &str = "// Controller tests are added here by `nails generate`.\n";

    pub const APP_MOD: &str = "pub mod controllers;\npub mod jobs;\npub mod mailers;\npub mod models;\n";

    pub const JOBS_MOD: &str = r##"// Jobs are added here by `nails generate job`. Workers only run jobs
// registered below.
use nails::Jobs;

#[allow(unused_variables)]
pub fn register(j: &mut Jobs) {
}
"##;

    pub const MAILERS_MOD: &str = "// Mailers are added here by `nails generate mailer`.\n";

    pub const MAILER_LAYOUT_HTML: &str = r##"<!DOCTYPE html>
<html>
  <head>
    <meta http-equiv="Content-Type" content="text/html; charset=utf-8">
    <style>
      /* Email styles need to be inline */
    </style>
  </head>

  <body>
    {{ yield }}
  </body>
</html>
"##;

    pub const MAILER_LAYOUT_TEXT: &str = "{{ yield }}\n";

    pub const CONTROLLERS_MOD: &str = "// Controllers are added here by `nails generate`.\n";

    pub const MODELS_MOD: &str = "// Models are added here by `nails generate`.\n";

    pub const LAYOUT: &str = r##"<!DOCTYPE html>
<html>
  <head>
    <title>{{ content_for("title") or "__TITLE__" }}</title>
    <meta name="viewport" content="width=device-width,initial-scale=1">
    <meta name="apple-mobile-web-app-capable" content="yes">
    <meta name="application-name" content="__TITLE__">
    <meta name="mobile-web-app-capable" content="yes">
    {{ csrf_meta_tags() }}
    {{ content_for("head") or "" }}

    <link rel="stylesheet" href="/assets/application.css" data-turbo-track="reload">
    <script type="importmap" data-turbo-track="reload">
      { "imports": { "@hotwired/turbo": "https://cdn.jsdelivr.net/npm/@hotwired/turbo@8.0.12/+esm" } }
    </script>
    <script type="module" src="/assets/application.js"></script>
  </head>

  <body>
    {{ yield }}
  </body>
</html>
"##;

    pub const ROUTES: &str = r##"use nails::Routes;
#[allow(unused_imports)]
use crate::app::controllers::*;

pub fn draw(r: &mut Routes) {
    // Define your application routes per the DSL in the Nails routing docs.

    // Reveal health status on /up that returns 200 if the app boots with no
    // exceptions, otherwise 500. Can be used by load balancers and uptime
    // monitors to verify that the app is live.
    r.get("/up", nails::health::show).as_("nails_health_check");

    // Defines the root path route ("/")
    // r.root(PostsController::index);
}
"##;

    pub const MIGRATE_MOD: &str = r##"// This file is regenerated by `nails generate`. It lists every migration in
// db/migrate in version order.
use nails::Migration;

pub fn all() -> Vec<Migration> {
    vec![]
}
"##;

    pub const SEEDS: &str = r##"// This file should ensure the existence of records required to run the
// application in every environment (production, development, test). The code
// here should be idempotent so that it can be executed at any point in every
// environment. The data can then be loaded with `nails db:seed` (or created
// alongside the database with `nails db:prepare`).
//
// Example:
//
//     for name in ["Action", "Comedy", "Drama", "Horror"] {
//         if MovieGenre::find_by("name", name)?.is_none() {
//             MovieGenre::create(&nails::Params::from_pairs(&[("name", name)]))?;
//         }
//     }

pub fn run() -> nails::Result<()> {
    Ok(())
}
"##;

    pub const APPLICATION_CSS: &str = r##"/*
 * This is a manifest file that'll be served at /assets/application.css.
 * Nails serves everything in public/ as-is, like Propshaft does in Rails 8.
 */
"##;

    pub const APPLICATION_JS: &str = r##"// Configure your import map in app/views/layouts/application.html.jinja
import "@hotwired/turbo"
"##;

    pub const ERROR_PAGE: &str = r##"<!doctype html>
<html lang="en">
  <head>
    <title>__TITLE__ (__CODE__)</title>
    <meta charset="utf-8">
    <meta name="viewport" content="initial-scale=1, width=device-width">
    <meta name="robots" content="noindex, nofollow">
    <style>
      body { font-family: system-ui, sans-serif; display: grid; place-items: center; min-height: 100vh; margin: 0; color: #261b23; }
      main { max-width: 32rem; padding: 2rem; }
      h1 { font-size: 4rem; margin: 0; color: #c52f24; }
    </style>
  </head>
  <body>
    <main>
      <h1>__CODE__</h1>
      <p><strong>__MESSAGE__</strong></p>
    </main>
  </body>
</html>
"##;

    pub const ROBOTS: &str = "# See https://www.robotstxt.org/robotstxt.html for documentation on how to use the robots.txt file\n";
}

pub mod scaffold {
    pub const SYSTEM_TEST: &str = r##"use crate::application_system_test_case::*;

// #[test]
// fn visiting_the_index() {
//     let t = browser();
//     t.visit(&t.path("__PLURAL__"));
//
//     t.assert_selector_with_text("h1", "__HUMAN_PLURAL__");
// }
"##;

    pub const MODEL: &str = r##"use nails::prelude::*;

// Every model is in scope, like Rails autoloading.
#[allow(unused_imports)]
use super::*;

#[derive(Model, Debug, Clone, Default)]
pub struct __CLASS__ {
    pub id: i64,
__FIELDS__    pub created_at: DateTime,
    pub updated_at: DateTime,
}

impl Validations for __CLASS__ {
    // fn validate(&self, errors: &mut Errors) {
    //     errors.validates_presence_of("title", &self.title);
    // }
}
"##;

    pub const MIGRATION: &str = r##"use nails::migration::*;

pub fn change(m: &mut Schema) {
__BODY__}
"##;

    pub const CONTROLLER: &str = r##"use nails::prelude::*;

use crate::app::models::__CLASS__;

pub struct __PLURAL_CLASS__Controller;

impl Controller for __PLURAL_CLASS__Controller {
    // GET /__PLURAL__
    fn index(c: &mut Ctx) -> Result<Response> {
        let __PLURAL__ = __CLASS__::all()?;
        c.render(context! { __PLURAL__ })
    }

    // GET /__PLURAL__/1
    fn show(c: &mut Ctx) -> Result<Response> {
        let __SINGULAR__ = set___SINGULAR__(c)?;
        c.render(context! { __SINGULAR__ })
    }

    // GET /__PLURAL__/new
    fn new(c: &mut Ctx) -> Result<Response> {
        let __SINGULAR__ = __CLASS__::default();
        c.render(context! { __SINGULAR__ })
    }

    // GET /__PLURAL__/1/edit
    fn edit(c: &mut Ctx) -> Result<Response> {
        let __SINGULAR__ = set___SINGULAR__(c)?;
        c.render(context! { __SINGULAR__ })
    }

    // POST /__PLURAL__ or /__PLURAL__.json
    fn create(c: &mut Ctx) -> Result<Response> {
        let mut __SINGULAR__ = __CLASS__::new(&__SINGULAR___params(c)?);

        match __SINGULAR__.save() {
            Ok(()) => c.respond_to(
                |c| {
                    c.flash("notice", "__HUMAN__ was successfully created.");
                    c.redirect_to(c.path_for("__SINGULAR__", &__SINGULAR__))
                },
                |c| Ok(c.render_status("show", 201, context! { __SINGULAR__ })?.location(&c.url_for("__SINGULAR__", &__SINGULAR__))),
            ),
            Err(Error::RecordInvalid(errors)) => c.respond_to(
                |c| c.render_status("new", 422, context! { __SINGULAR__, errors }),
                |c| c.render_json(422, &errors.as_json()),
            ),
            Err(e) => Err(e),
        }
    }

    // PATCH/PUT /__PLURAL__/1 or /__PLURAL__/1.json
    fn update(c: &mut Ctx) -> Result<Response> {
        let mut __SINGULAR__ = set___SINGULAR__(c)?;

        match __SINGULAR__.update(&__SINGULAR___params(c)?) {
            Ok(()) => c.respond_to(
                |c| {
                    c.flash("notice", "__HUMAN__ was successfully updated.");
                    c.redirect_to_status(c.path_for("__SINGULAR__", &__SINGULAR__), 303)
                },
                |c| Ok(c.render_status("show", 200, context! { __SINGULAR__ })?.location(&c.url_for("__SINGULAR__", &__SINGULAR__))),
            ),
            Err(Error::RecordInvalid(errors)) => c.respond_to(
                |c| c.render_status("edit", 422, context! { __SINGULAR__, errors }),
                |c| c.render_json(422, &errors.as_json()),
            ),
            Err(e) => Err(e),
        }
    }

    // DELETE /__PLURAL__/1 or /__PLURAL__/1.json
    fn destroy(c: &mut Ctx) -> Result<Response> {
        let __SINGULAR__ = set___SINGULAR__(c)?;
        __SINGULAR__.destroy()?;

        c.respond_to(
            |c| {
                c.flash("notice", "__HUMAN__ was successfully destroyed.");
                c.redirect_to_status(c.path("__PLURAL__"), 303)
            },
            |c| c.head(204),
        )
    }
}

// Use callbacks to share common setup or constraints between actions.
fn set___SINGULAR__(c: &Ctx) -> Result<__CLASS__> {
    __CLASS__::find(c.params().id()?)
}

// Only allow a list of trusted parameters through.
fn __SINGULAR___params(c: &Ctx) -> Result<Params> {
    c.params().expect("__SINGULAR__", &[__PERMIT__])
}
"##;

    pub const INDEX: &str = r##"<p style="color: green">{{ notice }}</p>

{{ content_for("title", "__HUMAN_PLURAL__") }}

<h1>__HUMAN_PLURAL__</h1>

<div id="__PLURAL__">
  {% for __SINGULAR__ in __PLURAL__ %}
    {% include "__PLURAL__/___SINGULAR__.html.jinja" %}
    <p>
      {{ link_to("Show this __HUMAN_LOWER__", __SINGULAR___path(__SINGULAR__)) }}
    </p>
  {% endfor %}
</div>

{{ link_to("New __HUMAN_LOWER__", new___SINGULAR___path()) }}
"##;

    pub const PARTIAL: &str = r##"<div id="__SINGULAR___{{ __SINGULAR__.id }}">
__ATTRIBUTES__</div>
"##;

    pub const SHOW: &str = r##"<p style="color: green">{{ notice }}</p>

{% include "__PLURAL__/___SINGULAR__.html.jinja" %}

<div>
  {{ link_to("Edit this __HUMAN_LOWER__", edit___SINGULAR___path(__SINGULAR__)) }} |
  {{ link_to("Back to __HUMAN_PLURAL_LOWER__", __PLURAL___path()) }}

  {{ button_to("Destroy this __HUMAN_LOWER__", __SINGULAR___path(__SINGULAR__), method="delete") }}
</div>
"##;

    pub const NEW: &str = r##"{{ content_for("title", "New __HUMAN_LOWER__") }}

<h1>New __HUMAN_LOWER__</h1>

{% include "__PLURAL__/_form.html.jinja" %}

<br>

<div>
  {{ link_to("Back to __HUMAN_PLURAL_LOWER__", __PLURAL___path()) }}
</div>
"##;

    pub const EDIT: &str = r##"{{ content_for("title", "Editing __HUMAN_LOWER__") }}

<h1>Editing __HUMAN_LOWER__</h1>

{% include "__PLURAL__/_form.html.jinja" %}

<br>

<div>
  {{ link_to("Show this __HUMAN_LOWER__", __SINGULAR___path(__SINGULAR__)) }} |
  {{ link_to("Back to __HUMAN_PLURAL_LOWER__", __PLURAL___path()) }}
</div>
"##;

    pub const FORM: &str = r##"{{ form_with(model=__SINGULAR__, scope="__SINGULAR__") }}
  {% if errors and errors.any %}
    <div style="color: red">
      <h2>{{ pluralize(errors.count, "error") }} prohibited this __HUMAN_LOWER__ from being saved:</h2>

      <ul>
        {% for message in errors.full_messages %}
          <li>{{ message }}</li>
        {% endfor %}
      </ul>
    </div>
  {% endif %}

__FIELDS__  <div>
    {{ submit() }}
  </div>
{{ end_form() }}
"##;

    pub const API_CONTROLLER: &str = r##"use nails::prelude::*;

use crate::app::models::__CLASS__;

pub struct __PLURAL_CLASS__Controller;

impl Controller for __PLURAL_CLASS__Controller {
    // GET /__PLURAL__
    fn index(c: &mut Ctx) -> Result<Response> {
        let __PLURAL__ = __CLASS__::all()?;
        c.render_json(200, &__PLURAL__)
    }

    // GET /__PLURAL__/1
    fn show(c: &mut Ctx) -> Result<Response> {
        let __SINGULAR__ = set___SINGULAR__(c)?;
        c.render_json(200, &__SINGULAR__)
    }

    // POST /__PLURAL__
    fn create(c: &mut Ctx) -> Result<Response> {
        let mut __SINGULAR__ = __CLASS__::new(&__SINGULAR___params(c)?);

        match __SINGULAR__.save() {
            Ok(()) => Ok(c.render_json(201, &__SINGULAR__)?.location(&c.url_for("__SINGULAR__", &__SINGULAR__))),
            Err(Error::RecordInvalid(errors)) => c.render_json(422, &errors.as_json()),
            Err(e) => Err(e),
        }
    }

    // PATCH/PUT /__PLURAL__/1
    fn update(c: &mut Ctx) -> Result<Response> {
        let mut __SINGULAR__ = set___SINGULAR__(c)?;

        match __SINGULAR__.update(&__SINGULAR___params(c)?) {
            Ok(()) => c.render_json(200, &__SINGULAR__),
            Err(Error::RecordInvalid(errors)) => c.render_json(422, &errors.as_json()),
            Err(e) => Err(e),
        }
    }

    // DELETE /__PLURAL__/1
    fn destroy(c: &mut Ctx) -> Result<Response> {
        set___SINGULAR__(c)?.destroy()?;
        c.head(204)
    }
}

// Use callbacks to share common setup or constraints between actions.
fn set___SINGULAR__(c: &Ctx) -> Result<__CLASS__> {
    __CLASS__::find(c.params().id()?)
}

// Only allow a list of trusted parameters through.
fn __SINGULAR___params(c: &Ctx) -> Result<Params> {
    c.params().expect("__SINGULAR__", &[__PERMIT__])
}
"##;

    pub const INDEX_JSON: &str = r##"[{% for __SINGULAR__ in __PLURAL__ %}
{% include "__PLURAL__/___SINGULAR__.json.jinja" %}{% if not loop.last %},{% endif %}
{% endfor %}]
"##;

    pub const SHOW_JSON: &str = r##"{% include "__PLURAL__/___SINGULAR__.json.jinja" %}
"##;

    pub const PARTIAL_JSON: &str = r##"{
  "id": {{ __SINGULAR__.id }},
__ATTRIBUTES__  "created_at": {{ __SINGULAR__.created_at }},
  "updated_at": {{ __SINGULAR__.updated_at }},
  "url": {{ __SINGULAR___url(__SINGULAR__, format="json") }}
}"##;

    pub const JOB: &str = r##"use nails::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub struct __CLASS__Job {
    // The job's arguments, stored as JSON: `pub post_id: i64,`
}

impl Job for __CLASS__Job {
    // queue_as :default
    fn queue() -> &'static str {
        "default"
    }

    fn perform(&self) -> Result<()> {
        // Do something later
        Ok(())
    }
}
"##;

    pub const MAILER: &str = r##"use nails::prelude::*;

pub struct __CLASS__Mailer;

impl __CLASS__Mailer {
__ACTIONS__}
"##;

    pub const FIXTURE: &str = r##"# Read about fixtures at https://api.rubyonrails.org/classes/ActiveRecord/FixtureSet.html
# Load one in a test with `fixture::<__CLASS__>("one")`.

one:
__FIELDS__
two:
__FIELDS__"##;

    pub const MODEL_TEST: &str = r##"#[allow(unused_imports)]
use crate::test_helper::*;

// #[test]
// fn the_truth() {
//     let _db = setup();
//     assert!(true);
// }
"##;

    pub const CONTROLLER_TEST: &str = r##"use crate::test_helper::*;

fn setup() -> (IntegrationTest, __CLASS__) {
    (app(), fixture::<__CLASS__>("one"))
}

#[test]
fn should_get_index() {
    let (mut t, _) = setup();
    t.get(&t.path("__PLURAL__"));
    t.assert_response("success");
}

#[test]
fn should_get_new() {
    let (mut t, _) = setup();
    t.get(&t.path("new___SINGULAR__"));
    t.assert_response("success");
}

#[test]
fn should_create___SINGULAR__() {
    let (mut t, __SINGULAR__) = setup();
    assert_difference(|| __CLASS__::count().unwrap(), 1, || {
        t.post(&t.path("__PLURAL__"), &[__PARAMS__]);
    });
    t.assert_redirected_to(&t.path_for("__SINGULAR__", &__CLASS__::last().unwrap().unwrap()));
}

#[test]
fn should_show___SINGULAR__() {
    let (mut t, __SINGULAR__) = setup();
    t.get(&t.path_for("__SINGULAR__", &__SINGULAR__));
    t.assert_response("success");
}

#[test]
fn should_get_edit() {
    let (mut t, __SINGULAR__) = setup();
    t.get(&t.path_for("edit___SINGULAR__", &__SINGULAR__));
    t.assert_response("success");
}

#[test]
fn should_update___SINGULAR__() {
    let (mut t, __SINGULAR__) = setup();
    t.patch(&t.path_for("__SINGULAR__", &__SINGULAR__), &[__PARAMS__]);
    t.assert_redirected_to(&t.path_for("__SINGULAR__", &__SINGULAR__));
}

#[test]
fn should_destroy___SINGULAR__() {
    let (mut t, __SINGULAR__) = setup();
    assert_difference(|| __CLASS__::count().unwrap(), -1, || {
        t.delete(&t.path_for("__SINGULAR__", &__SINGULAR__));
    });
    t.assert_redirected_to(&t.path("__PLURAL__"));
}
"##;

    pub const API_CONTROLLER_TEST: &str = r##"use crate::test_helper::*;

fn setup() -> (IntegrationTest, __CLASS__) {
    (app(), fixture::<__CLASS__>("one"))
}

#[test]
fn should_get_index() {
    let (mut t, _) = setup();
    t.get_json(&t.path("__PLURAL__"));
    t.assert_response("success");
}

#[test]
fn should_create___SINGULAR__() {
    let (mut t, __SINGULAR__) = setup();
    assert_difference(|| __CLASS__::count().unwrap(), 1, || {
        t.post_json(&t.path("__PLURAL__"), json!({ "__SINGULAR__": { __JSON__ } }));
    });
    t.assert_response("created");
}

#[test]
fn should_show___SINGULAR__() {
    let (mut t, __SINGULAR__) = setup();
    t.get_json(&t.path_for("__SINGULAR__", &__SINGULAR__));
    t.assert_response("success");
}

#[test]
fn should_update___SINGULAR__() {
    let (mut t, __SINGULAR__) = setup();
    t.patch_json(&t.path_for("__SINGULAR__", &__SINGULAR__), json!({ "__SINGULAR__": { __JSON__ } }));
    t.assert_response("success");
}

#[test]
fn should_destroy___SINGULAR__() {
    let (mut t, __SINGULAR__) = setup();
    assert_difference(|| __CLASS__::count().unwrap(), -1, || {
        t.delete_json(&t.path_for("__SINGULAR__", &__SINGULAR__));
    });
    t.assert_response("no_content");
}
"##;

    pub const PLAIN_CONTROLLER: &str = r##"use nails::prelude::*;

pub struct __PLURAL_CLASS__Controller;

impl __PLURAL_CLASS__Controller {
__ACTIONS__}
"##;
}
