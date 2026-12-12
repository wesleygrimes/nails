//! File templates for `nails new` and the generators. Placeholders are
//! `__UPPERCASE__` so they never collide with Jinja's `{{ }}`.

pub mod app {
    pub const CARGO_TOML: &str = r##"[package]
name = "__APP__"
version = "0.1.0"
edition = "2024"

[dependencies]
nails = { package = "nails-framework", path = "__NAILS_PATH__" }
nails-cable = { package = "nails-framework-cable", path = "__NAILS_CABLE_PATH__" }
nails-cache = { package = "nails-framework-cache", path = "__NAILS_CACHE_PATH__" }
nails-queue = { package = "nails-framework-queue", path = "__NAILS_QUEUE_PATH__" }
nails-storage = { package = "nails-framework-storage", path = "__NAILS_STORAGE_PATH__" }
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

    pub const EN_YML: &str = r##"# Files in the config/locales directory are used for internationalization and
# are automatically loaded by Nails. If you want to use locales other than
# English, add the necessary files in this directory.
#
# To use the locales, use `nails::i18n::t`:
#
#     nails::i18n::t("hello")
#
# In views, use the `t` helper:
#
#     {{ t("hello") }}
#
# To use a different locale, switch it with `nails::i18n::with_locale` or `c.set_locale`:
#
#     c.set_locale("es")?;
#
# This would use the information in config/locales/es.yml.

en:
  hello: "Hello world"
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
        .cable(app::channels::register)
        .cache(nails_cache::install)
        .storage(nails_storage::install)
        .migrations(migrate::all())
        .seeds(seeds::run)
}
"##;

    pub const TEST_MAIN: &str = r##"// The test suite, run with `nails test`. Every file under test/ is a module.
mod channels;
mod controllers;
mod jobs;
mod models;
mod test_helper;
"##;

    pub const TEST_HELPER: &str = r##"// Shared setup for every test, like test/test_helper.rb.
#![allow(dead_code, unused_imports)]

pub use __APP__::app::channels::*;
pub use __APP__::app::jobs::*;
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

    pub const TEST_CHANNELS_MOD: &str = "// Channel tests are added here by `nails generate channel`.\n";

    pub const TEST_JOBS_MOD: &str = "// Job tests are added here by `nails generate job`.\n";

    pub const APP_MOD: &str = "pub mod channels;\npub mod controllers;\npub mod jobs;\npub mod mailers;\npub mod models;\n";

    pub const CHANNELS_MOD: &str = r##"// Action Cable connection and channels. Channels are added here by
// `nails generate channel`.
use nails::prelude::*;

#[derive(Default)]
pub struct ApplicationConnection;

impl Connection for ApplicationConnection {
    fn connect(&mut self, _ctx: &mut ConnectionCtx) -> Result<()> {
        Ok(())
    }
}

pub fn register(c: &mut Cable) {
    nails_cable::install(c);
    c.connection::<ApplicationConnection>();
}
"##;

    pub const CABLE_YML: &str = r##"development:
  adapter: async

test:
  adapter: test

production:
  adapter: solid_cable
  polling_interval: 0.1.seconds
  message_retention: 1.day
  writer_batch_size: 4
  writer_batch_delay: 0.001.seconds
  # Other production adapters (enable matching Cargo features on `nails-cable`):
  #   adapter: postgresql   # requires `features = ["postgres"]` (8 KB NOTIFY limit)
  #   adapter: redis        # requires `features = ["redis"]` (reads REDIS_URL when `url:` is omitted)
"##;

    pub const CABLE_YML_POSTGRES: &str = r##"development:
  adapter: async

test:
  adapter: test

production:
  adapter: postgresql
  # Uses config/database.yml / DATABASE_URL by default (8 KB NOTIFY payload limit).
  # Set `url:` or `connects_to:` to use a dedicated PostgreSQL connection.
"##;

    pub const CABLE_YML_REDIS: &str = r##"development:
  adapter: async

test:
  adapter: test

production:
  adapter: redis
  # Reads REDIS_URL from the environment when `url:` is omitted (defaults to redis://127.0.0.1:6379/0).
  channel_prefix: __APP___production
"##;

    pub const CACHE_YML: &str = r##"default: &default
  store_options:
    # Cap age of oldest cache entry to fulfill retention policies
    # max_age: 60.days
    max_size: 256.megabytes

development:
  adapter: memory_store
  # Toggle development caching on/off with `nails dev:cache` (creates tmp/caching-dev.txt).
  dev_cache: true

test:
  adapter: null_store

production:
  <<: *default
  adapter: solid_cache
  store_options:
    max_size: 256.megabytes
    namespace: __APP___production
  # Other production adapters:
  #   adapter: redis      # requires `features = ["redis"]` on `nails-cache` (reads REDIS_URL)
  #   adapter: memcache   # reads MEMCACHE_SERVERS or `servers:`
"##;

    pub const CACHE_YML_REDIS: &str = r##"development:
  adapter: memory_store
  # Toggle development caching on/off with `nails dev:cache` (creates tmp/caching-dev.txt).
  dev_cache: true

test:
  adapter: null_store

production:
  adapter: redis
  # Reads REDIS_URL from the environment when `url:` is omitted (defaults to redis://127.0.0.1:6379/0).
  namespace: __APP___production
"##;

    pub const CACHE_YML_MEMCACHE: &str = r##"development:
  adapter: memory_store
  # Toggle development caching on/off with `nails dev:cache` (creates tmp/caching-dev.txt).
  dev_cache: true

test:
  adapter: null_store

production:
  adapter: memcache
  # Reads MEMCACHE_SERVERS from the environment when `servers:` is omitted (defaults to 127.0.0.1:11211).
  namespace: __APP___production
"##;

    pub const JOBS_MOD: &str = r##"// Jobs are added here by `nails generate job`. Workers only run jobs
// registered below.
use nails::Jobs;

pub fn register(j: &mut Jobs) {
    nails_queue::install(j);
}
"##;

    pub const MAILERS_MOD: &str = r##"// Mailers are added here by `nails generate mailer`. Workers only deliver
// deferred mailer jobs registered below.
use nails::mailer::MailerConfig;

#[allow(unused_variables)]
pub fn register(m: &mut MailerConfig) {
}
"##;

    pub const PREVIEWS_MOD: &str = r##"// Mailer previews, browsable at /nails/mailers in development. Added here
// by `nails generate mailer`.
use nails::MailerPreviews;

#[allow(unused_variables)]
pub fn register(p: &mut MailerPreviews) {
}
"##;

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

    pub const MAILBOXES_MOD: &str = r##"use nails::ActionMailbox;

pub mod application_mailbox;

pub fn register(m: &mut ActionMailbox) {
    application_mailbox::configure(m);
}
"##;

    pub const APPLICATION_MAILBOX: &str = r##"#[allow(unused_imports)]
use nails::prelude::*;

#[allow(unused_imports)]
use super::*;

#[allow(unused_variables)]
pub fn configure(m: &mut ActionMailbox) {
    // Configure the ingress used to receive inbound emails in production:
    // m.ingress(Ingress::Relay);
    //
    // Route incoming emails to mailboxes:
    // m.routing_regex::<SupportMailbox>(r"(?i)^support@");
}
"##;

    pub const TEST_MAILBOXES_MOD: &str = "// Mailbox tests are added here by `nails generate mailbox`.\n";

    pub const CREATE_ACTION_MAILBOX_TABLES: &str = r##"    m.create_table("action_mailbox_inbound_emails", |t| {
        t.integer("status").default("0").not_null();
        t.string("message_id").not_null();
        t.string("message_checksum").not_null();
        t.binary("raw_email");
        t.timestamps();
        t.index(&["message_id", "message_checksum"], true);
    });
"##;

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
    {{ action_cable_meta_tag() }}
    {{ content_for("head") or "" }}

    <link rel="stylesheet" href="/assets/application.css" data-turbo-track="reload">
    <script type="importmap" data-turbo-track="reload">
      {
        "imports": {
          "@hotwired/turbo": "https://cdn.jsdelivr.net/npm/@hotwired/turbo@8.0.12/+esm",
          "@rails/actioncable": "https://cdn.jsdelivr.net/npm/@rails/actioncable@8.0.100/+esm"
        }
      }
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

    pub const STORAGE_YML: &str = r##"test:
  service: Disk
  root: tmp/storage

local:
  service: Disk
  root: storage

# Enable `features = ["s3"]` on `nails-storage` to use S3 or S3-compatible services:
# amazon:
#   service: S3
#   region: us-east-1
#   bucket: your-bucket-name
#   # access_key_id / secret_access_key default to AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY
#
# Enable `features = ["gcs"]` on `nails-storage` to use Google Cloud Storage:
# google:
#   service: GCS
#   project: your-project
#   bucket: your-bucket-name
#   credentials: config/gcs.json
#
# mirror:
#   service: Mirror
#   primary: local
#   mirrors:
#     - amazon
"##;

    pub const APPLICATION_JS: &str = r##"// Configure your import map in app/views/layouts/application.html.jinja
import "@hotwired/turbo"
import "./activestorage.js"
import "./channels/index.js"
"##;

    pub const ACTIVESTORAGE_JS: &str = r##"// Active Storage Direct Uploads for Nails (Rails 8.1 compatible)
let nextUploadId = 0;

function getMetaValue(name) {
  const el = document.head?.querySelector(`meta[name="${name}"]`);
  return el?.getAttribute("content") ?? undefined;
}

function dispatchEvent(element, type, detail = {}) {
  const event = new CustomEvent(type, { bubbles: true, cancelable: true, detail });
  element.dispatchEvent(event);
  return event;
}

// Pure-JS RFC 1321 MD5 returning Base64 (matching SparkMD5 / ActiveStorage::FileChecksum).
function md5Base64(bytes) {
  const s = [
    7,12,17,22,7,12,17,22,7,12,17,22,7,12,17,22,
    5,9,14,20,5,9,14,20,5,9,14,20,5,9,14,20,
    4,11,16,23,4,11,16,23,4,11,16,23,4,11,16,23,
    6,10,15,21,6,10,15,21,6,10,15,21,6,10,15,21,
  ];
  const K = new Uint32Array(64);
  for (let i = 0; i < 64; i++) K[i] = Math.floor(Math.abs(Math.sin(i + 1)) * 0x100000000) >>> 0;
  const origLen = bytes.length;
  const padLen = ((origLen + 8) >> 6) * 64 + 64;
  const buf = new Uint8Array(padLen);
  buf.set(bytes);
  buf[origLen] = 0x80;
  const view = new DataView(buf.buffer);
  const bitLenLo = (origLen * 8) >>> 0;
  const bitLenHi = Math.floor((origLen * 8) / 0x100000000) >>> 0;
  view.setUint32(padLen - 8, bitLenLo, true);
  view.setUint32(padLen - 4, bitLenHi, true);
  let a0 = 0x67452301, b0 = 0xefcdab89, c0 = 0x98badcfe, d0 = 0x10325476;
  for (let offset = 0; offset < padLen; offset += 64) {
    const M = new Uint32Array(16);
    for (let j = 0; j < 16; j++) M[j] = view.getUint32(offset + j * 4, true);
    let A = a0, B = b0, C = c0, D = d0;
    for (let i = 0; i < 64; i++) {
      let F, g;
      if (i < 16) { F = (B & C) | (~B & D); g = i; }
      else if (i < 32) { F = (D & B) | (~D & C); g = (5 * i + 1) % 16; }
      else if (i < 48) { F = B ^ C ^ D; g = (3 * i + 5) % 16; }
      else { F = C ^ (B | ~D); g = (7 * i) % 16; }
      F = (F + A + K[i] + M[g]) >>> 0;
      A = D; D = C; C = B;
      B = (B + ((F << s[i]) | (F >>> (32 - s[i])))) >>> 0;
    }
    a0 = (a0 + A) >>> 0; b0 = (b0 + B) >>> 0; c0 = (c0 + C) >>> 0; d0 = (d0 + D) >>> 0;
  }
  const out = new Uint8Array(16);
  const outView = new DataView(out.buffer);
  outView.setUint32(0, a0, true); outView.setUint32(4, b0, true);
  outView.setUint32(8, c0, true); outView.setUint32(12, d0, true);
  return btoa(String.fromCharCode(...out));
}

async function computeChecksum(file, algorithm = "md5") {
  const buf = await file.arrayBuffer();
  const bytes = new Uint8Array(buf);
  if (algorithm.toLowerCase() === "sha256") {
    const digest = await crypto.subtle.digest("SHA-256", bytes);
    return `sha256:${btoa(String.fromCharCode(...new Uint8Array(digest)))}`;
  }
  return md5Base64(bytes);
}

export class DirectUpload {
  constructor(file, url, delegate = null, customHeaders = {}, checksumAlgorithm = "md5") {
    this.id = ++nextUploadId;
    this.file = file;
    this.url = url;
    this.delegate = delegate;
    this.customHeaders = customHeaders;
    this.checksumAlgorithm = checksumAlgorithm;
  }

  create(callback) {
    computeChecksum(this.file, this.checksumAlgorithm)
      .then((checksum) => this._createBlob(checksum, callback))
      .catch((err) => callback(err));
  }

  _createBlob(checksum, callback) {
    const xhr = new XMLHttpRequest();
    xhr.open("POST", this.url, true);
    xhr.responseType = "json";
    xhr.setRequestHeader("Content-Type", "application/json");
    xhr.setRequestHeader("Accept", "application/json");
    xhr.setRequestHeader("X-Requested-With", "XMLHttpRequest");
    const csrf = getMetaValue("csrf-token");
    if (csrf) xhr.setRequestHeader("X-CSRF-Token", csrf);
    for (const [k, v] of Object.entries(this.customHeaders)) xhr.setRequestHeader(k, v);
    this.delegate?.directUploadWillCreateBlobWithXHR?.(xhr);

    xhr.addEventListener("load", () => {
      if (xhr.status >= 200 && xhr.status < 300) {
        const blob = xhr.response;
        this._storeFile(blob, callback);
      } else {
        callback(new Error(`Error creating Blob for "${this.file.name}". Status: ${xhr.status}`));
      }
    });
    xhr.addEventListener("error", () => callback(new Error(`Network error creating Blob for "${this.file.name}"`)));
    xhr.send(JSON.stringify({
      blob: {
        filename: this.file.name,
        content_type: this.file.type || "application/octet-stream",
        byte_size: this.file.size,
        checksum,
      },
    }));
  }

  _storeFile(blob, callback) {
    const { url, headers } = blob.direct_upload;
    const xhr = new XMLHttpRequest();
    xhr.open("PUT", url, true);
    for (const [k, v] of Object.entries(headers || {})) xhr.setRequestHeader(k, v);
    this.delegate?.directUploadWillStoreFileWithXHR?.(xhr);
    xhr.addEventListener("load", () => {
      if (xhr.status >= 200 && xhr.status < 300) {
        const result = { ...blob };
        delete result.direct_upload;
        callback(null, result);
      } else {
        callback(new Error(`Error storing "${this.file.name}". Status: ${xhr.status}`));
      }
    });
    xhr.addEventListener("error", () => callback(new Error(`Network error storing "${this.file.name}"`)));
    xhr.send(this.file.slice());
  }
}

let started = false;

export function start() {
  if (started) return;
  started = true;
  document.addEventListener("submit", handleFormSubmit);
}

function handleFormSubmit(event) {
  const form = event.target;
  if (!(form instanceof HTMLFormElement)) return;
  if (form.hasAttribute("data-direct-uploads-processing")) {
    event.preventDefault();
    return;
  }
  const inputs = [...form.querySelectorAll("input[type=file][data-direct-upload-url]:not([disabled])")]
    .filter((input) => input.files && input.files.length > 0);
  if (inputs.length === 0) return;

  const submitter = event.submitter || null;
  event.preventDefault();
  form.setAttribute("data-direct-uploads-processing", "");
  dispatchEvent(form, "direct-uploads:start");

  const uploads = [];
  for (const input of inputs) {
    const url = input.dataset.directUploadUrl;
    const algorithm = input.dataset.directUploadChecksumAlgorithm || "md5";
    for (const file of input.files) {
      uploads.push({ input, file, url, algorithm });
    }
    input.disabled = true;
  }

  const createdInputs = [];
  const runNext = (index) => {
    if (index >= uploads.length) {
      form.removeAttribute("data-direct-uploads-processing");
      dispatchEvent(form, "direct-uploads:end");
      if (typeof form.requestSubmit === "function") {
        if (submitter && submitter.form === form && !submitter.disabled) {
          form.requestSubmit(submitter);
        } else {
          form.requestSubmit();
        }
      } else {
        form.submit();
      }
      return;
    }
    const { input, file, url, algorithm } = uploads[index];
    const delegate = {
      directUploadWillCreateBlobWithXHR(xhr) {
        dispatchEvent(input, "direct-upload:before-blob-request", { id: upload.id, file, xhr });
      },
      directUploadWillStoreFileWithXHR(xhr) {
        dispatchEvent(input, "direct-upload:before-storage-request", { id: upload.id, file, xhr });
        xhr.upload.addEventListener("progress", (e) => {
          const progress = e.lengthComputable ? (e.loaded / e.total) * 100 : 0;
          dispatchEvent(input, "direct-upload:progress", { id: upload.id, file, progress });
        });
      },
    };
    const upload = new DirectUpload(file, url, delegate, {}, algorithm);
    dispatchEvent(input, "direct-upload:initialize", { id: upload.id, file });
    dispatchEvent(input, "direct-upload:start", { id: upload.id, file });

    upload.create((error, blob) => {
      if (error) {
        dispatchEvent(input, "direct-upload:error", { id: upload.id, file, error: error.message });
        dispatchEvent(input, "direct-upload:end", { id: upload.id, file });
        for (const hidden of createdInputs) hidden.remove();
        createdInputs.length = 0;
        for (const i of inputs) i.disabled = false;
        form.removeAttribute("data-direct-uploads-processing");
        dispatchEvent(form, "direct-uploads:end");
      } else {
        const hidden = document.createElement("input");
        hidden.type = "hidden";
        hidden.name = input.name;
        hidden.value = blob.attachable_sgid || blob.signed_id;
        input.insertAdjacentElement("beforebegin", hidden);
        createdInputs.push(hidden);
        dispatchEvent(input, "direct-upload:end", { id: upload.id, file });
        runNext(index + 1);
      }
    });
  };

  runNext(0);
}

if (typeof document !== "undefined") {
  start();
}
"##;

    pub const CHANNELS_INDEX_JS: &str = r##"// Nails Action Cable client channels (imported by public/assets/application.js).
import "./consumer.js"
"##;

    pub const CHANNELS_CONSUMER_JS: &str = r##"// Shared WebSocket consumer and `<turbo-cable-stream-source>` custom element.
import { createConsumer } from "@rails/actioncable"
import * as Turbo from "@hotwired/turbo"

const consumer = createConsumer()

if (!customElements.get("turbo-cable-stream-source")) {
  class TurboCableStreamSource extends HTMLElement {
    connectedCallback() {
      Turbo.connectStreamSource(this)
      const channel = this.getAttribute("channel") || "Turbo::StreamsChannel"
      const signed = this.getAttribute("signed-stream-name")
      if (!signed) return
      this.subscription = consumer.subscriptions.create(
        { channel, signed_stream_name: signed },
        {
          connected: () => this.setAttribute("connected", ""),
          disconnected: () => this.removeAttribute("connected"),
          received: (data) => this.dispatchEvent(new MessageEvent("message", { data })),
        }
      )
    }

    disconnectedCallback() {
      Turbo.disconnectStreamSource(this)
      if (this.subscription) {
        this.subscription.unsubscribe()
        this.subscription = null
      }
    }
  }
  customElements.define("turbo-cable-stream-source", TurboCableStreamSource)
}

export default consumer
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

    pub const SCAFFOLD_SYSTEM_TEST: &str = r##"use crate::application_system_test_case::*;

fn setup() -> (SystemTest, __CLASS__) {
    (browser(), fixture::<__CLASS__>("one"))
}

#[test]
fn visiting_the_index() {
    let (t, _) = setup();
    t.visit(&t.path("__PLURAL__"));
    t.assert_selector_with_text("h1", "__HUMAN_PLURAL__");
}

#[test]
fn should_create___SINGULAR__() {
    let (t, __SINGULAR__) = setup();
    t.visit(&t.path("__PLURAL__"));
    t.click_on("New __HUMAN_LOWER__");

__FIELDS__    t.click_on("Create __HUMAN__");

    t.assert_text("__HUMAN__ was successfully created");
    t.click_on("Back to __HUMAN_PLURAL_LOWER__");
}

#[test]
fn should_update___SINGULAR__() {
    let (t, __SINGULAR__) = setup();
    t.visit(&t.path_for("__SINGULAR__", &__SINGULAR__));
    t.click_on("Edit this __HUMAN_LOWER__");

__FIELDS__    t.click_on("Update __HUMAN__");

    t.assert_text("__HUMAN__ was successfully updated");
    t.click_on("Back to __HUMAN_PLURAL_LOWER__");
}

#[test]
fn should_destroy___SINGULAR__() {
    let (t, __SINGULAR__) = setup();
    t.visit(&t.path_for("__SINGULAR__", &__SINGULAR__));
    t.click_on("Destroy this __HUMAN_LOWER__");

    t.assert_text("__HUMAN__ was successfully destroyed");
}
"##;

    pub const MODEL: &str = r##"use nails::prelude::*;

// Every model is in scope, like Rails autoloading.
#[allow(unused_imports)]
use super::*;

#[nails::model]
#[derive(Debug, Clone, Default)]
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

    pub const PARTIAL: &str = r##"<div id="{{ dom_id(__SINGULAR__) }}">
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
    // The job's arguments, stored as JSON: `pub post: RecordRef<Post>,`
}

impl Job for __CLASS__Job {
    // queue_as :__QUEUE__
    fn queue(&self) -> &str {
        "__QUEUE__"
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        // Do something later
        Ok(())
    }

    // fn on_error(&self, _ctx: &JobCtx, err: &Error) -> OnError {
    //     match err {
    //         Error::RecordNotFound(_) => OnError::Discard,
    //         _ => OnError::retry_polynomial(5),
    //     }
    // }
}
"##;

    pub const MAILER: &str = r##"use nails::prelude::*;

#[derive(Default)]
pub struct __CLASS__Mailer;

#[nails::mailer]
impl __CLASS__Mailer {
__ACTIONS__}
"##;

    pub const MAILER_PREVIEW: &str = r##"__IMPORTS__
// Preview all emails at http://localhost:3000/nails/mailers/__FILE__
pub fn register(p: &mut MailerPreviews) {
__ADDS__}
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

    pub const JOB_TEST: &str = r##"use crate::test_helper::*;

#[test]
fn enqueues_and_performs() {
    let _db = setup();
    assert_enqueued_jobs(1, || __CLASS__Job {}.perform_later().unwrap());
    assert_eq!(perform_enqueued_jobs(), 1);
}
"##;

    pub const CHANNEL: &str = r##"use nails::prelude::*;

#[derive(Default)]
pub struct __CLASS__Channel;

// Public methods with an action signature in this block are callable over the WebSocket.
#[nails::channel]
impl __CLASS__Channel {
    fn subscribed(&mut self, _ctx: &mut ChannelCtx) -> Result<()> {
        // ctx.stream_from("some_channel")?;
        Ok(())
    }

    fn unsubscribed(&mut self, _ctx: &mut ChannelCtx) {
        // Any cleanup needed when channel is unsubscribed
    }
__ACTIONS__}
"##;

    pub const CHANNEL_TEST: &str = r##"use crate::test_helper::*;

#[test]
fn subscribes() {
    let _db = setup();
    let mut channel = ChannelTest::<__CLASS__Channel>::new();
    channel.subscribe_empty();
    channel.assert_confirmed();
}
"##;

    pub const CHANNEL_JS: &str = r##"import consumer from "./consumer.js"

consumer.subscriptions.create("__CLASS__Channel", {
  connected() {},
  disconnected() {},
  received(data) {},__JS_ACTIONS__
})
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

    pub const MAILBOX: &str = r##"use nails::prelude::*;

#[derive(Default)]
pub struct __CLASS__Mailbox;

impl Mailbox for __CLASS__Mailbox {
    fn process(&mut self, _ctx: &mut MailboxCtx<'_>) -> Result<()> {
        Ok(())
    }
}
"##;

    pub const MAILBOX_TEST: &str = r##"use crate::test_helper::*;

#[test]
fn receive_mail() {
    let _db = setup();
    let email = MailboxTest::<__CLASS__Mailbox>::process_mail(
        InboundMailBuilder::new()
            .to("\"someone\" <someone@example.com>")
            .from("\"else\" <else@example.com>")
            .subject("Hello world!")
            .body("Hello?"),
    )
    .unwrap();
    assert!(email.is_delivered());
}
"##;
}

pub mod authentication {
    pub const CREATE_USERS: &str = r##"    m.create_table("users", |t| {
        t.string("email_address").not_null();
        t.string("password_digest").not_null();
        t.timestamps();
    });
    m.add_index("users", &["email_address"], true);
"##;

    pub const CREATE_SESSIONS: &str = r##"    m.create_table("sessions", |t| {
        t.references("user");
        t.string("ip_address");
        t.string("user_agent");
        t.timestamps();
    });
"##;

    pub const USER: &str = r##"use nails::prelude::*;

// Every model is in scope, like Rails autoloading.
#[allow(unused_imports)]
use super::*;

#[nails::model]
#[derive(Debug, Clone, Default)]
#[nails(has_secure_password, callbacks)]
#[has_many(Session, dependent = destroy)]
pub struct User {
    pub id: i64,
    pub email_address: String,
    pub password_digest: String,
    #[nails(skip)]
    pub password: Option<String>,
    #[nails(skip)]
    pub password_confirmation: Option<String>,
    pub created_at: DateTime,
    pub updated_at: DateTime,
}

impl User {
    // normalizes :email_address, with: ->(e) { e.strip.downcase }
    pub fn normalize_email_address(email_address: &str) -> String {
        email_address.trim().to_lowercase()
    }
}

impl Validations for User {
    fn validate(&self, errors: &mut Errors) {
        errors.validates_presence_of("email_address", &self.email_address);
        errors.validates_uniqueness_of(self, "email_address", self.email_address.as_str());
    }
}

impl Callbacks for User {
    fn before_validation(&mut self) -> Result<()> {
        self.email_address = User::normalize_email_address(&self.email_address);
        Ok(())
    }
}
"##;

    pub const SESSION: &str = r##"use nails::prelude::*;

// Every model is in scope, like Rails autoloading.
#[allow(unused_imports)]
use super::*;

#[nails::model]
#[derive(Debug, Clone, Default)]
pub struct Session {
    pub id: i64,
    #[belongs_to(User)]
    pub user_id: i64,
    pub ip_address: String,
    pub user_agent: String,
    pub created_at: DateTime,
    pub updated_at: DateTime,
}

impl Validations for Session {}
"##;

    pub const CURRENT: &str = r##"use nails::prelude::*;

// Every model is in scope, like Rails autoloading.
#[allow(unused_imports)]
use super::*;

/// Who is signed in for this request or Action Cable connection, like Rails'
/// `Current`. Set by app/controllers/authentication.rs and app/channels/mod.rs.
#[derive(Debug, Clone)]
pub struct Current {
    pub session: Session,
    pub user: User,
}

impl Current {
    /// `Current.session` (works in controllers, connections, and channels)
    pub fn session<C: HasCurrent + ?Sized>(c: &C) -> Option<&Session> {
        c.current::<Current>().map(|current| &current.session)
    }

    /// `Current.user` (works in controllers, connections, and channels)
    pub fn user<C: HasCurrent + ?Sized>(c: &C) -> Option<&User> {
        c.current::<Current>().map(|current| &current.user)
    }
}
"##;

    pub const DEFAULT_CONNECTION_IMPL: &str = r##"impl Connection for ApplicationConnection {
    fn connect(&mut self, _ctx: &mut ConnectionCtx) -> Result<()> {
        Ok(())
    }
}"##;

    pub const AUTH_CONNECTION_IMPL: &str = r##"impl Connection for ApplicationConnection {
    fn identifiers() -> &'static [&'static str] {
        &["current_user"]
    }

    fn connect(&mut self, ctx: &mut ConnectionCtx) -> Result<()> {
        let Some(id) = ctx.cookies.signed("session_id").and_then(|id| id.parse::<i64>().ok()) else {
            return Err(ctx.reject_unauthorized_connection());
        };
        let Some(session) = crate::app::models::Session::find_by("id", id)? else {
            return Err(ctx.reject_unauthorized_connection());
        };
        let user = match session.user() {
            Ok(user) => user,
            Err(Error::RecordNotFound(_)) => return Err(ctx.reject_unauthorized_connection()),
            Err(err) => return Err(err),
        };
        ctx.identify("current_user", &user);
        ctx.set_current(crate::app::models::Current { session, user });
        Ok(())
    }
}"##;

    pub const CONNECTION_TEST: &str = r##"use crate::test_helper::*;

#[test]
fn connects_with_session_cookie() {
    let _db = setup();
    let user = fixture::<User>("one");
    let session = user.sessions().create(&Params::new()).unwrap();

    let mut conn = ConnectionTest::<ApplicationConnection>::new();
    conn.signed_cookie("session_id", session.id.to_string());
    conn.connect().unwrap();

    assert_eq!(conn.connection_identifier(), format!("User:{}", user.id));
    assert_eq!(Current::user(conn.ctx()).map(|u| u.id), Some(user.id));
}

#[test]
fn rejects_without_session_cookie() {
    let _db = setup();
    let mut conn = ConnectionTest::<ApplicationConnection>::new();
    conn.assert_reject_connection();
}
"##;

    pub const CONCERN: &str = r##"// Sign-in for controllers, like Rails' Authentication concern. Protect a
// controller by calling `require_authentication` from its `before_action`:
//
//     fn before_action(c: &mut Ctx) -> Result<Option<Response>> {
//         require_authentication(c)
//     }
//
// and use `allow_unauthenticated_access` for actions anyone may see.
use nails::prelude::*;

use crate::app::models::{Current, Session, User};

/// `before_action :require_authentication`: redirects to the sign-in page
/// unless the request carries a valid session cookie.
pub fn require_authentication(c: &mut Ctx) -> Result<Option<Response>> {
    if resume_session(c)? {
        return Ok(None);
    }
    request_authentication(c).map(Some)
}

/// `allow_unauthenticated_access`: loads the session if there is one, but
/// never redirects.
pub fn allow_unauthenticated_access(c: &mut Ctx) -> Result<Option<Response>> {
    resume_session(c)?;
    Ok(None)
}

/// `authenticated?`
pub fn authenticated(c: &mut Ctx) -> Result<bool> {
    resume_session(c)
}

fn resume_session(c: &mut Ctx) -> Result<bool> {
    if c.current::<Current>().is_some() {
        return Ok(true);
    }
    let Some(session) = find_session_by_cookie(c)? else {
        return Ok(false);
    };
    let user = session.user()?;
    c.set_current(Current { session, user });
    Ok(true)
}

fn find_session_by_cookie(c: &Ctx) -> Result<Option<Session>> {
    match c.cookies.signed("session_id").and_then(|id| id.parse::<i64>().ok()) {
        Some(id) => Session::find_by("id", id),
        None => Ok(None),
    }
}

// Only GETs are remembered: a form post can't be replayed after sign-in.
fn request_authentication(c: &mut Ctx) -> Result<Response> {
    if c.request.is_get() {
        let return_to = match c.request.query_string.as_str() {
            "" => c.request.path.clone(),
            query => format!("{}?{query}", c.request.path),
        };
        c.session.insert("return_to_after_authenticating", return_to);
    }
    c.redirect_to(c.path("new_session"))
}

/// Where to send someone who just signed in: the page that sent them to
/// sign in, or the root.
pub fn after_authentication_url(c: &mut Ctx) -> String {
    c.session.remove("return_to_after_authenticating").filter(|to| c.url_from(to).is_some()).unwrap_or_else(|| "/".into())
}

/// Signs `user` in with a new `Session` record and a signed, permanent,
/// httponly `session_id` cookie. The cookie session is reset first, so
/// nothing set before sign-in (such as a planted CSRF token) carries over.
pub fn start_new_session_for(c: &mut Ctx, user: &User) -> Result<()> {
    c.session.reset();
    let user_agent = c.request.header("user-agent").unwrap_or_default().to_string();
    let session = user.sessions().create(&Params::from_pairs(&[("user_agent", user_agent.as_str()), ("ip_address", c.request.remote_ip.as_str())]))?;
    c.cookies.set_signed_permanent("session_id", &session.id.to_string());
    c.set_current(Current { session, user: user.clone() });
    Ok(())
}

/// Signs out: deletes the `Session` record and the cookie.
pub fn terminate_session(c: &mut Ctx) -> Result<()> {
    if let Some(session) = Current::session(c) {
        session.destroy()?;
    }
    c.cookies.delete("session_id");
    Ok(())
}
"##;

    pub const SESSIONS_CONTROLLER: &str = r##"use nails::prelude::*;

use crate::app::controllers::authentication::*;
use std::time::Duration;

use crate::app::models::User;

pub struct SessionsController;

impl Controller for SessionsController {
    fn before_action(c: &mut Ctx) -> Result<Option<Response>> {
        if c.action_in(&["create"]) && c.rate_limit(10, Duration::from_secs(3 * 60))?.is_some() {
            c.flash("alert", "Try again later.");
            return c.redirect_to(c.path("new_session")).map(Some);
        }
        if c.action_in(&["new", "create"]) { allow_unauthenticated_access(c) } else { require_authentication(c) }
    }

    // GET /session/new
    fn new(c: &mut Ctx) -> Result<Response> {
        c.render(context! {})
    }

    // POST /session
    fn create(c: &mut Ctx) -> Result<Response> {
        let email_address = User::normalize_email_address(c.params().get("email_address").unwrap_or_default());
        let password = c.params().get("password").unwrap_or_default().to_string();

        match User::authenticate_by("email_address", email_address, &password)? {
            Some(user) => {
                let return_to = after_authentication_url(c);
                start_new_session_for(c, &user)?;
                c.redirect_to(return_to)
            }
            None => {
                c.flash("alert", "Try another email address or password.");
                c.redirect_to(c.path("new_session"))
            }
        }
    }

    // DELETE /session
    fn destroy(c: &mut Ctx) -> Result<Response> {
        terminate_session(c)?;
        c.redirect_to_status(c.path("new_session"), 303)
    }
}
"##;

    pub const NEW_SESSION: &str = r##"{{ content_for("title", "Sign in") }}

{% if alert %}<div style="color: red">{{ alert }}</div>{% endif %}
{% if notice %}<div style="color: green">{{ notice }}</div>{% endif %}

<h1>Sign in</h1>

{{ form_with(url=session_path()) }}
  <div>
    {{ email_field("email_address", required=true, autofocus=true, autocomplete="username", placeholder="Enter your email address", value=params.email_address) }}
  </div>

  <div>
    {{ password_field("password", required=true, autocomplete="current-password", placeholder="Enter your password", maxlength=72) }}
  </div>

  <div>
    {{ submit("Sign in") }}
  </div>
{{ end_form() }}

<br>

{{ link_to("Forgot password?", new_password_path()) }}
"##;

    pub const USERS_FIXTURE: &str = r##"# Every fixture user signs in with the password "password".

one:
  email_address: one@example.com
  password_digest: "$2b$04$XTANtVk4r5SKVAwkxazb0ugwj.g32haAwNITSXOaLpPM/mnf9zRTC"

two:
  email_address: two@example.com
  password_digest: "$2b$04$XTANtVk4r5SKVAwkxazb0ugwj.g32haAwNITSXOaLpPM/mnf9zRTC"
"##;

    pub const USER_TEST: &str = r##"use crate::test_helper::*;

#[test]
fn downcases_and_strips_email_address() {
    let _db = setup();
    let mut user = User::new(&Params::from_pairs(&[("email_address", " DOWNCASED@EXAMPLE.COM "), ("password", "secret")]));
    user.save().unwrap();
    assert_eq!(user.email_address, "downcased@example.com");
}

#[test]
fn authenticates_with_the_right_password() {
    let _db = setup();
    let user = fixture::<User>("one");
    assert!(user.authenticate("password"));
    assert!(!user.authenticate("wrong"));
}
"##;

    pub const SESSIONS_CONTROLLER_TEST: &str = r##"use crate::test_helper::*;

fn sign_in(t: &mut IntegrationTest, user: &User, password: &str) {
    t.post(&t.path("session"), &[("email_address", user.email_address.clone()), ("password", password.to_string())]);
}

#[test]
fn should_get_new() {
    let mut t = app();
    t.get(&t.path("new_session"));
    t.assert_response("success");
}

#[test]
fn should_sign_in_with_valid_credentials() {
    let mut t = app();
    let user = fixture::<User>("one");
    assert_difference(|| Session::count().unwrap(), 1, || sign_in(&mut t, &user, "password"));
    t.assert_redirected_to("/");
    assert!(t.signed_cookie("session_id").is_some());
}

#[test]
fn should_not_sign_in_with_a_wrong_password() {
    let mut t = app();
    let user = fixture::<User>("one");
    assert_no_difference(|| Session::count().unwrap(), || sign_in(&mut t, &user, "wrong"));
    t.assert_redirected_to(&t.path("new_session"));
}

#[test]
fn should_rate_limit_sign_in() {
    let mut t = app();
    let user = fixture::<User>("one");
    for _ in 0..10 {
        sign_in(&mut t, &user, "wrong");
    }
    sign_in(&mut t, &user, "password");
    t.assert_redirected_to(&t.path("new_session"));
    t.follow_redirect();
    t.assert_body_includes("Try again later.");
}

#[test]
fn should_sign_out() {
    let mut t = app();
    sign_in_as(&mut t, &fixture::<User>("one"));
    assert_difference(|| Session::count().unwrap(), -1, || {
        t.delete(&t.path("session"));
    });
    t.assert_redirected_to(&t.path("new_session"));
    assert_eq!(t.signed_cookie("session_id"), None);
}

#[test]
fn should_require_sign_in_to_sign_out() {
    let mut t = app();
    t.delete(&t.path("session"));
    t.assert_redirected_to(&t.path("new_session"));
}
"##;

    pub const PASSWORDS_CONTROLLER: &str = r##"use nails::prelude::*;
use std::time::Duration;

use crate::app::controllers::authentication::*;
use crate::app::mailers::PasswordsMailer;
use crate::app::models::User;

pub struct PasswordsController;

impl Controller for PasswordsController {
    fn before_action(c: &mut Ctx) -> Result<Option<Response>> {
        if c.action_in(&["create"]) && c.rate_limit(10, Duration::from_secs(3 * 60))?.is_some() {
            c.flash("alert", "Try again later.");
            return c.redirect_to(c.path("new_password")).map(Some);
        }
        allow_unauthenticated_access(c)
    }

    // GET /passwords/new
    fn new(c: &mut Ctx) -> Result<Response> {
        c.render(context! {})
    }

    // POST /passwords
    fn create(c: &mut Ctx) -> Result<Response> {
        let email_address = User::normalize_email_address(c.params().get("email_address").unwrap_or_default());
        if let Some(user) = User::find_by("email_address", email_address)? {
            PasswordsMailer::reset(&user).deliver_later()?;
        }
        c.flash("notice", "Password reset instructions sent (if user with that email address exists).");
        c.redirect_to(c.path("new_session"))
    }

    // GET /passwords/:token/edit
    fn edit(c: &mut Ctx) -> Result<Response> {
        let token = c.params().get("token").unwrap_or_default().to_string();
        if User::find_by_password_reset_token(&token)?.is_none() {
            return invalid_token(c);
        }
        c.render(context! { token })
    }

    // PATCH/PUT /passwords/:token
    fn update(c: &mut Ctx) -> Result<Response> {
        let token = c.params().get("token").unwrap_or_default().to_string();
        let Some(mut user) = User::find_by_password_reset_token(&token)? else {
            return invalid_token(c);
        };
        if c.params().get("password").unwrap_or_default().is_empty() {
            c.flash("alert", "Password can't be blank.");
            return c.redirect_to(c.path_for("edit_password", &token));
        }
        match user.update(&c.params().permit(&["password", "password_confirmation"])) {
            Ok(()) => {
                user.sessions().destroy_all()?;
                c.flash("notice", "Password has been reset.");
                c.redirect_to(c.path("new_session"))
            }
            Err(Error::RecordInvalid(_)) => {
                c.flash("alert", "Passwords did not match.");
                c.redirect_to(c.path_for("edit_password", &token))
            }
            Err(e) => Err(e),
        }
    }
}

fn invalid_token(c: &mut Ctx) -> Result<Response> {
    c.flash("alert", "Password reset link is invalid or has expired.");
    c.redirect_to(c.path("new_password"))
}
"##;

    pub const NEW_PASSWORD: &str = r##"{{ content_for("title", "Forgot your password?") }}

{% if alert %}<div style="color: red">{{ alert }}</div>{% endif %}

<h1>Forgot your password?</h1>

{{ form_with(url=passwords_path()) }}
  <div>
    {{ email_field("email_address", required=true, autofocus=true, autocomplete="username", placeholder="Enter your email address", value=params.email_address) }}
  </div>

  <div>
    {{ submit("Email reset instructions") }}
  </div>
{{ end_form() }}
"##;

    pub const EDIT_PASSWORD: &str = r##"{{ content_for("title", "Update your password") }}

{% if alert %}<div style="color: red">{{ alert }}</div>{% endif %}

<h1>Update your password</h1>

{{ form_with(url=password_path(token), method="put") }}
  <div>
    {{ password_field("password", required=true, autocomplete="new-password", placeholder="Enter new password", maxlength=72) }}
  </div>

  <div>
    {{ password_field("password_confirmation", required=true, autocomplete="new-password", placeholder="Repeat new password", maxlength=72) }}
  </div>

  <div>
    {{ submit("Save") }}
  </div>
{{ end_form() }}
"##;

    pub const PASSWORDS_MAILER: &str = r##"use nails::prelude::*;

use crate::app::models::User;

pub struct PasswordsMailer;

impl PasswordsMailer {
    pub fn reset(user: &User) -> Mail {
        let token = user.password_reset_token();
        Mail::new("passwords_mailer/reset").to(&user.email_address).subject("Reset your password").with(context! { token })
    }
}
"##;

    pub const RESET_HTML: &str = r##"<p>
  You can reset your password within the next 15 minutes on
  {{ link_to("this password reset page", edit_password_url(token)) }}.
</p>
"##;

    pub const RESET_TEXT: &str = r##"You can reset your password within the next 15 minutes on this password reset page:
{{ edit_password_url(token) }}
"##;

    pub const SESSION_TEST_HELPER: &str = r##"// Signs users in and out of integration tests without the sign-in form,
// like Rails' test/test_helpers/session_test_helper.rb.
#![allow(dead_code)]

use crate::test_helper::*;

/// Signs `user` in with a new `Session` and its signed `session_id` cookie.
pub fn sign_in_as(t: &mut IntegrationTest, user: &User) {
    let session = user.sessions().create(&Params::new()).unwrap();
    t.set_signed_cookie("session_id", &session.id.to_string());
}

/// Deletes the signed-in `Session` and its cookie.
pub fn sign_out(t: &mut IntegrationTest) {
    if let Some(id) = t.signed_cookie("session_id").and_then(|id| id.parse::<i64>().ok()) {
        Session::find(id).unwrap().destroy().unwrap();
    }
    t.delete_cookie("session_id");
}
"##;

    pub const PASSWORDS_CONTROLLER_TEST: &str = r##"use crate::test_helper::*;

fn reset_password(t: &mut IntegrationTest, token: &str, password: &str, confirmation: &str) {
    t.put(&t.path_for("password", &token), &[("password", password.to_string()), ("password_confirmation", confirmation.to_string())]);
}

#[test]
fn should_get_new() {
    let mut t = app();
    t.get(&t.path("new_password"));
    t.assert_response("success");
}

#[test]
fn should_email_reset_instructions() {
    let mut t = app();
    let user = fixture::<User>("one");
    assert_enqueued_jobs(1, || {
        t.post(&t.path("passwords"), &[("email_address", user.email_address.clone())]);
    });
    t.assert_redirected_to(&t.path("new_session"));

    perform_enqueued_jobs();
    let mail = deliveries().pop().expect("a reset email");
    assert_eq!(mail.to, [user.email_address]);
    assert_eq!(mail.subject, "Reset your password");
    assert!(mail.text.unwrap().contains("/passwords/"));
}

#[test]
fn should_respond_the_same_for_an_unknown_email_address() {
    let mut t = app();
    assert_no_enqueued_jobs(|| {
        t.post(&t.path("passwords"), &[("email_address", "missing@example.com".to_string())]);
    });
    t.assert_redirected_to(&t.path("new_session"));
}

#[test]
fn should_get_edit_with_a_valid_token() {
    let mut t = app();
    let token = fixture::<User>("one").password_reset_token();
    t.get(&t.path_for("edit_password", &token));
    t.assert_response("success");
}

#[test]
fn should_reject_an_expired_token() {
    let mut t = app();
    let token = fixture::<User>("one").password_reset_token();
    travel(std::time::Duration::from_secs(16 * 60), || {
        t.get(&t.path_for("edit_password", &token));
    });
    t.assert_redirected_to(&t.path("new_password"));
}

#[test]
fn should_reject_an_invalid_token() {
    let mut t = app();
    t.get(&t.path_for("edit_password", &"invalid"));
    t.assert_redirected_to(&t.path("new_password"));
}

#[test]
fn should_reset_the_password_and_sign_out_everywhere() {
    let mut t = app();
    let user = fixture::<User>("one");
    user.sessions().create(&Params::new()).unwrap();
    let token = user.password_reset_token();

    reset_password(&mut t, &token, "new password", "new password");
    t.assert_redirected_to(&t.path("new_session"));
    assert!(User::find(user.id).unwrap().authenticate("new password"));
    assert_eq!(user.sessions().count().unwrap(), 0);

    reset_password(&mut t, &token, "another password", "another password");
    t.assert_redirected_to(&t.path("new_password"));
}

#[test]
fn should_not_reset_with_mismatched_passwords() {
    let mut t = app();
    let user = fixture::<User>("one");
    let token = user.password_reset_token();
    reset_password(&mut t, &token, "new password", "different");
    t.assert_redirected_to(&t.path_for("edit_password", &token));
    assert!(User::find(user.id).unwrap().authenticate("password"));
}

#[test]
fn should_not_reset_to_a_blank_password() {
    let mut t = app();
    let user = fixture::<User>("one");
    user.sessions().create(&Params::new()).unwrap();
    let token = user.password_reset_token();
    reset_password(&mut t, &token, "", "");
    t.assert_redirected_to(&t.path_for("edit_password", &token));
    assert_eq!(user.sessions().count().unwrap(), 1);
}

#[test]
fn should_rate_limit_reset_requests() {
    let mut t = app();
    for _ in 0..11 {
        t.post(&t.path("passwords"), &[("email_address", "missing@example.com".to_string())]);
    }
    t.assert_redirected_to(&t.path("new_password"));
    t.follow_redirect();
    t.assert_body_includes("Try again later.");
}
"##;
}
