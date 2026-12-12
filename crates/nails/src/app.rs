//! `Rails.application`: boot, the HTTP server, the request lifecycle and the
//! `bin/rails` commands an app's `main` dispatches to.

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use axum::extract::{ConnectInfo, FromRequestParts, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;

use crate::cable::Cable;
use crate::cache::Cache;
use crate::controller::{Ctx, Request, Response};
use crate::error::Error;
use crate::jobs::Jobs;
use crate::migration::{self, Migration};
use crate::params::Params;
use crate::routing::Routes;
use crate::session::Session;
use crate::storage::Storage;
use crate::view::h;

pub struct AppState {
    pub name: String,
    pub root: PathBuf,
    pub env: String,
    pub routes: Routes,
    /// `config.api_only = true`: no sessions, cookies, CSRF or layouts.
    pub api_only: bool,
    /// `default_url_options[:host]` for mailers: `APP_HOST`, else `localhost:3000`.
    pub default_host: String,
    /// `default_url_options[:protocol]` for mailers: `APP_PROTOCOL`, else `https` under `force_ssl`.
    pub default_protocol: String,
    /// `config.force_ssl`: on in production unless `NAILS_FORCE_SSL=0`.
    pub force_ssl: bool,
    /// Derived from `secret_key_base`, like Rails' key generator.
    /// Lazily derived on first use when a command booted without `serving = true`.
    cookie_keys: OnceLock<([u8; 32], [u8; 32])>,
    /// For `generates_token_for`. Derived on first use when the command
    /// didn't need `secret_key_base` at boot.
    token_key: OnceLock<[u8; 32]>,
    /// For Turbo Streams signed stream names. Derived on first use from `secret_base`.
    turbo_stream_key: OnceLock<[u8; 32]>,
    /// Raw `secret_key_base` bytes, resolved lazily when needed by non-serving commands
    /// (such as `console`, `runner`, or encrypted Solid Cable payloads).
    secret_base: OnceLock<Vec<u8>>,
}

impl AppState {
    pub(crate) fn minimal() -> Arc<Self> {
        let mut ephemeral = [0u8; 32];
        rand::fill(&mut ephemeral);
        Arc::new(Self {
            name: "nails".into(),
            root: std::env::current_dir().unwrap_or_default(),
            env: "test".into(),
            routes: Routes::new(),
            api_only: false,
            default_host: "localhost:3000".into(),
            default_protocol: "http".into(),
            force_ssl: false,
            cookie_keys: OnceLock::from(cookie_keys(&ephemeral)),
            token_key: OnceLock::from(token_key(&ephemeral)),
            turbo_stream_key: OnceLock::from(turbo_stream_key(&ephemeral)),
            secret_base: OnceLock::from(ephemeral.to_vec()),
        })
    }

    pub(crate) fn session_cookie_name(&self) -> String {
        format!("_{}_session", self.name)
    }

    pub(crate) fn secret_base(&self) -> &[u8] {
        self.secret_base.get_or_init(|| secret_key_base(&self.root, &self.env))
    }

    pub(crate) fn cookie_encryption_key(&self) -> [u8; 32] {
        self.cookie_keys.get_or_init(|| cookie_keys(self.secret_base())).0
    }

    pub(crate) fn cookie_signing_key(&self) -> [u8; 32] {
        self.cookie_keys.get_or_init(|| cookie_keys(self.secret_base())).1
    }

    pub(crate) fn token_key(&self) -> [u8; 32] {
        *self.token_key.get_or_init(|| token_key(self.secret_base()))
    }

    pub(crate) fn turbo_stream_key(&self) -> [u8; 32] {
        *self.turbo_stream_key.get_or_init(|| turbo_stream_key(self.secret_base()))
    }

    /// Derives a 32-byte key from `secret_key_base` and `salt`, matching Rails'
    /// `ActiveSupport::KeyGenerator` (`app.message_verifier(salt)`).
    pub fn derive_key(&self, salt: &str) -> [u8; 32] {
        crate::credentials::derive_key(self.secret_base(), salt)
    }
}

fn token_key(secret: &[u8]) -> [u8; 32] {
    crate::credentials::derive_key(secret, "generates_token_for")
}

fn turbo_stream_key(secret: &[u8]) -> [u8; 32] {
    crate::credentials::derive_key(secret, "turbo_streams")
}

fn cookie_keys(secret: &[u8]) -> ([u8; 32], [u8; 32]) {
    (crate::credentials::derive_key(secret, "authenticated encrypted cookie"), crate::credentials::derive_key(secret, "signed cookie"))
}

static CURRENT: OnceLock<Arc<AppState>> = OnceLock::new();

/// Runs requests on at most `pool` threads, each keeping its own database
/// connection, so the pool size caps the connections. It's separate from
/// the server's runtime so static files and other blocking I/O don't queue
/// behind slow requests.
static REQUEST_RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();

/// How long an idle request thread keeps its database connection open before
/// exiting: 5 minutes, matching Rails' connection pool `idle_timeout` instead
/// of Tokio's 10-second blocking-thread default.
const REQUEST_THREAD_KEEP_ALIVE: Duration = Duration::from_secs(300);

fn build_request_runtime(pool: usize) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .max_blocking_threads(pool)
        .thread_keep_alive(REQUEST_THREAD_KEEP_ALIVE)
        .enable_all()
        .build()
        .expect("tokio runtime")
}

/// `Rails.application`, once booted.
pub fn current() -> Option<&'static Arc<AppState>> {
    CURRENT.get()
}

/// The application, configured in `src/main.rs`.
pub struct Application {
    name: String,
    routes: Routes,
    migrations: Vec<Migration>,
    seeds: Option<fn() -> crate::Result<()>>,
    jobs: Option<fn(&mut Jobs)>,
    cable: Option<fn(&mut Cable)>,
    i18n: Option<fn(&mut crate::i18n::I18n)>,
    cache: Option<fn(&mut Cache)>,
    storage: Option<fn(&mut Storage)>,
    mailer: Option<fn(&mut crate::mailer::MailerConfig)>,
    mailer_previews: Option<fn(&mut crate::mailer::MailerPreviews)>,
    mailbox: Option<fn(&mut crate::mailbox::ActionMailbox)>,
    api_only: bool,
}

impl Application {
    pub fn new(name: &str) -> Self {
        Self {
            name: name.to_string(),
            routes: Routes::new(),
            migrations: vec![],
            seeds: None,
            jobs: None,
            cable: None,
            i18n: None,
            cache: None,
            storage: None,
            mailer: None,
            mailer_previews: None,
            mailbox: None,
            api_only: false,
        }
    }

    /// `Rails.application.routes.draw do ... end`
    pub fn routes(mut self, draw: fn(&mut Routes)) -> Self {
        draw(&mut self.routes);
        self
    }

    pub fn migrations(mut self, migrations: Vec<Migration>) -> Self {
        self.migrations = migrations;
        self
    }

    /// `config.api_only = true`, set by `nails new --api`.
    pub fn api_only(mut self) -> Self {
        self.api_only = true;
        self
    }

    /// `db/seeds.rb`
    pub fn seeds(mut self, seeds: fn() -> crate::Result<()>) -> Self {
        self.seeds = Some(seeds);
        self
    }

    /// The job classes workers may run: `app/jobs/mod.rs`'s `register`.
    pub fn jobs(mut self, register: fn(&mut Jobs)) -> Self {
        self.jobs = Some(register);
        self
    }

    /// Action Cable connection, channels, and subscription adapter: `app/channels/mod.rs`'s `register`.
    pub fn cable(mut self, register: fn(&mut Cable)) -> Self {
        self.cable = Some(register);
        self
    }

    /// `config.i18n`: default locale, available locales, fallbacks, and load paths.
    pub fn i18n(mut self, configure: fn(&mut crate::i18n::I18n)) -> Self {
        self.i18n = Some(configure);
        self
    }

    /// Cache store and backend configuration (`config.cache_store`).
    pub fn cache(mut self, register: fn(&mut Cache)) -> Self {
        self.cache = Some(register);
        self
    }

    /// Active Storage services, analyzers, previewers, and routes: `nails_storage::install`.
    pub fn storage(mut self, register: fn(&mut Storage)) -> Self {
        self.storage = Some(register);
        self
    }

    /// Action Mailer configuration (registered mailers, delivery methods, defaults,
    /// interceptors, observers, and preview interceptors).
    pub fn mailer(mut self, configure: fn(&mut crate::mailer::MailerConfig)) -> Self {
        self.mailer = Some(configure);
        self
    }

    /// `test/mailers/previews`: browsable at `/nails/mailers` and `/rails/mailers` in development.
    pub fn mailer_previews(mut self, register: fn(&mut crate::mailer::MailerPreviews)) -> Self {
        self.mailer_previews = Some(register);
        self
    }

    /// Action Mailbox ingress, routing, incineration, and storage configuration:
    /// `app/mailboxes/mod.rs`'s `register`.
    pub fn mailbox(mut self, configure: fn(&mut crate::mailbox::ActionMailbox)) -> Self {
        self.mailbox = Some(configure);
        self
    }

    fn install_storage(&mut self, root: &Path, env: &str, for_test: bool) {
        let mut storage = Storage::default();
        if let Some(register) = self.storage {
            register(&mut storage);
        }
        let backend = storage.into_backend();
        if let Some(ref backend) = backend {
            backend.configure_for_env(root, env, for_test).unwrap_or_else(|e| panic!("configuring Active Storage: {e}"));
        }
        crate::storage::install_backend(backend);
        crate::storage::draw_routes(&mut self.routes);
    }
    fn install_registries(&self, root: &Path, env: &str, for_test: bool) {
        let mut i18n = crate::i18n::I18n::default();
        if let Some(configure) = self.i18n {
            configure(&mut i18n);
        }
        if let Err(e) = crate::i18n::install(i18n, root, env) {
            crate::log(format!("configuring I18n failed: {e}"));
        }

        let mut jobs = Jobs::default();
        crate::storage::register_jobs(&mut jobs);
        if let Some(register) = self.jobs {
            register(&mut jobs);
        }
        if for_test && !jobs.has_explicit_adapter() {
            jobs.adapter(Arc::new(crate::jobs::TestAdapter::new()));
        }

        let mut cache = Cache::default();
        if let Some(register) = self.cache {
            register(&mut cache);
        }
        cache.register_jobs(&mut jobs);
        crate::jobs::install(jobs);

        let mut cable = Cable::default();
        if let Some(register) = self.cable {
            register(&mut cable);
        } else {
            // Only auto-mount `/cable` when the application opted into Action Cable
            // via `.cable(...)`, so existing apps aren't surprised by a shadowed route.
            cable.mount_path(None::<String>);
        }
        let cable_server = cable.build_for_env(root, env, for_test).unwrap_or_else(|e| panic!("configuring Action Cable: {e}"));
        crate::cable::install_server(cable_server);

        crate::cache::install(cache, root, env, for_test).unwrap_or_else(|e| panic!("configuring Cache: {e}"));

        let mut mailer = crate::mailer::MailerConfig::default();
        if let Some(configure) = self.mailer {
            configure(&mut mailer);
        }
        mailer.install();
        let mut previews = crate::mailer::MailerPreviews::default();
        if let Some(register) = self.mailer_previews {
            register(&mut previews);
        }
        crate::mailer::install_previews(previews);

        let mut mailbox = crate::mailbox::ActionMailbox::default();
        if let Some(configure) = self.mailbox {
            configure(&mut mailbox);
            mailbox.install();
        } else {
            mailbox.install_disabled();
        }
    }

    /// Boots the app for the test suite: an in-memory database per thread
    /// (schema + fixtures loaded on connect), logging to `log/test.log`.
    pub(crate) fn boot_for_test(mut self) -> Arc<AppState> {
        let root = std::env::current_dir().expect("current directory");
        crate::log_to_file(root.join("log/test.log"));
        self.install_storage(&root, "test", true);
        self.install_registries(&root, "test", true);
        let config = crate::db::Config::load_file(&root, "test").unwrap_or_else(|e| panic!("{e}"));
        if let crate::db::Config::Postgres(_) = config {
            // One shared database: schema and fixtures load once and are
            // committed; each test then runs inside a transaction that rolls back.
            recreate_test_database(&config, &self.migrations);
            crate::testing::load_fixtures(&root.join("test/fixtures")).unwrap_or_else(|e| panic!("loading fixtures: {e}"));
            return self.test_state(root);
        }
        crate::record::establish_connection(":memory:");
        let migrations = self.migrations.clone();
        let fixtures = root.join("test/fixtures");
        crate::record::on_connect(move || {
            migration::migrate(&migrations)?;
            crate::jobs::prepare_schema()?;
            crate::cable::prepare_schema()?;
            crate::cache::prepare_schema()?;
            crate::storage::prepare_schema()?;
            crate::mailbox::prepare_schema()?;
            crate::rate_limit::ensure_table()?;
            crate::testing::load_fixtures(&fixtures)
        });
        self.test_state(root)
    }

    /// Boots the app for system tests: the browser's requests run on server
    /// threads, so they share a file database (`tmp/system_test.sqlite3`),
    /// created fresh each run. Fixtures load per test, not per connection.
    #[cfg(feature = "system-tests")]
    pub(crate) fn boot_for_system_test(mut self) -> Arc<AppState> {
        let root = std::env::current_dir().expect("current directory");
        crate::log_to_file(root.join("log/test.log"));
        self.install_storage(&root, "test", true);
        self.install_registries(&root, "test", true);
        let config = crate::db::Config::load_file(&root, "test").unwrap_or_else(|e| panic!("{e}"));
        if let crate::db::Config::Postgres(_) = config {
            recreate_test_database(&config, &self.migrations);
            return self.test_state(root);
        }
        let db = root.join("tmp/system_test.sqlite3");
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", db.display()));
        }
        crate::record::establish_connection(&db);
        migration::migrate(&self.migrations)
            .and_then(|()| crate::jobs::prepare_schema())
            .and_then(|()| crate::cable::prepare_schema())
            .and_then(|()| crate::cache::prepare_schema())
            .and_then(|()| crate::storage::prepare_schema())
            .and_then(|()| crate::mailbox::prepare_schema())
            .and_then(|()| crate::rate_limit::ensure_table())
            .expect("load schema into the system test database");
        self.test_state(root)
    }

    fn test_state(self, root: PathBuf) -> Arc<AppState> {
        let state = Arc::new(AppState {
            name: self.name.clone(),
            cookie_keys: OnceLock::from(cookie_keys(b"test-secret")),
            token_key: OnceLock::from(token_key(b"test-secret")),
            turbo_stream_key: OnceLock::from(turbo_stream_key(b"test-secret")),
            secret_base: OnceLock::from(b"test-secret".to_vec()),
            root,
            env: "test".into(),
            routes: self.routes,
            api_only: self.api_only,
            default_host: "www.example.com".into(),
            default_protocol: "http".into(),
            force_ssl: false,
        });
        let _ = CURRENT.set(state.clone());
        CURRENT.get().cloned().unwrap_or(state)
    }

    /// Connects the database, installs jobs/cable and sets `Rails.application`.
    fn prepare(&mut self, serving: bool, port: &str) -> (Arc<AppState>, crate::db::Config) {
        let root = std::env::current_dir().expect("current directory");
        let env = std::env::var("NAILS_ENV").unwrap_or_else(|_| "development".into());
        let db = crate::db::Config::load(&root, &env).unwrap_or_else(|e| {
            eprintln!("{e}");
            std::process::exit(1);
        });
        crate::record::establish(db.clone());

        self.install_storage(&root, &env, false);

        let secret = if serving { secret_key_base(&root, &env) } else { vec![] };
        let force_ssl = std::env::var("NAILS_FORCE_SSL").map_or(env == "production", |v| v == "1");
        let state = Arc::new(AppState {
            name: self.name.clone(),
            cookie_keys: if serving { OnceLock::from(cookie_keys(&secret)) } else { OnceLock::new() },
            token_key: if serving { OnceLock::from(token_key(&secret)) } else { OnceLock::new() },
            turbo_stream_key: if serving { OnceLock::from(turbo_stream_key(&secret)) } else { OnceLock::new() },
            secret_base: if serving { OnceLock::from(secret) } else { OnceLock::new() },
            root: root.clone(),
            env: env.clone(),
            routes: std::mem::take(&mut self.routes),
            api_only: self.api_only,
            default_host: std::env::var("APP_HOST").unwrap_or_else(|_| format!("localhost:{port}")),
            default_protocol: default_protocol(std::env::var("APP_PROTOCOL").ok(), force_ssl),
            force_ssl,
        });
        // Publish AppState before installing registries so backends (like encrypted
        // Solid Cable) can access `app::current()` and its secret_key_base.
        let _ = CURRENT.set(state.clone());
        let state = CURRENT.get().cloned().unwrap_or(state);

        self.install_registries(&root, &env, false);
        if serving {
            let _ = crate::jobs::prepare_schema();
            let _ = crate::cable::prepare_schema();
            let _ = crate::cache::prepare_schema();
            let _ = crate::storage::prepare_schema();
        }

        (state, db)
    }

    /// Boots the app without running a command, for scripts and the console
    /// (`bin/rails runner`): models, mailers, jobs, Action Cable and cache work afterwards.
    pub fn boot(mut self) -> Arc<AppState> {
        let state = self.prepare(false, "3000").0;
        let _ = crate::cable::prepare_schema();
        let _ = crate::cache::prepare_schema();
        let _ = crate::storage::prepare_schema();
        state
    }

    /// Parses the command line, like `bin/rails`.
    pub fn run(mut self) {
        let args: Vec<String> = std::env::args().skip(1).collect();
        let command = args.first().map_or("server", String::as_str);
        if matches!(command, "action_mailbox:ingress:exim" | "action_mailbox:ingress:postfix" | "action_mailbox:ingress:qmail") {
            let url = env_or_arg(&args, "URL");
            let password = env_or_arg(&args, "INGRESS_PASSWORD");
            let mut source = Vec::new();
            if let Err(err) = std::io::Read::read_to_end(&mut std::io::stdin(), &mut source) {
                let code = match command {
                    "action_mailbox:ingress:exim" => 75,
                    "action_mailbox:ingress:qmail" => 111,
                    _ => 1,
                };
                if command == "action_mailbox:ingress:postfix" {
                    print!("4.0.0 Error reading inbound email from stdin: {err}");
                } else {
                    print!("Error reading inbound email from stdin: {err}");
                }
                std::process::exit(code);
            }
            let (msg, code) = crate::mailbox::run_ingress_command(command, url.as_deref(), password.as_deref(), &source);
            print!("{msg}");
            std::process::exit(code);
        }
        let serving = matches!(command, "server" | "s");
        let port = flag(&args, &["-p", "--port"]).or_else(|| std::env::var("PORT").ok()).unwrap_or_else(|| "3000".into());
        let (state, db) = self.prepare(serving, &port);
        let root = state.root.clone();
        let env = state.env.clone();

        let result = match command {
            "server" | "s" => {
                let bind = flag(&args, &["-b", "--binding"]).unwrap_or_else(|| "127.0.0.1".into());
                serve(state, &bind, &port);
                Ok(())
            }
            cmd if cmd == "jobs" || cmd.starts_with("jobs:") => {
                let _ = crate::cable::prepare_schema();
                let _ = crate::cache::prepare_schema();
                match crate::jobs::backend::active_backend().and_then(|b| b.run_command(cmd, &args, &root, &env)) {
                    Some(res) => res,
                    None => Err(Error::Other(format!(
                        "command '{cmd}' requires a queue backend (add `nails-framework-queue` and call `nails_queue::install(jobs)` in `app/jobs/mod.rs`)"
                    ))),
                }
            }
            cmd if cmd == "cable" || cmd.starts_with("cable:") => {
                match crate::cable::backend::active_backend().and_then(|b| b.run_command(cmd, &args, &root, &env)) {
                    Some(res) => res,
                    None => Err(Error::Other(format!(
                        "command '{cmd}' requires a cable backend (add `nails-framework-cable` and call `nails_cable::install(cable)` in `app/channels/mod.rs`)"
                    ))),
                }
            }
            cmd if cmd == "cache" || cmd.starts_with("cache:") => {
                let _ = crate::cache::prepare_schema();
                match crate::cache::backend::active_backend().and_then(|b| b.run_command(cmd, &args, &root, &env)) {
                    Some(res) => res,
                    None => Err(Error::Other(format!(
                        "command '{cmd}' requires a cache backend (add `nails-framework-cache` and call `nails_cache::install(cache)` in `.cache(...)`)"
                    ))),
                }
            }
            cmd if cmd == "storage" || cmd.starts_with("storage:") || cmd.starts_with("active_storage:") => {
                match crate::storage::backend::active_backend().and_then(|b| b.run_command(cmd, &args, &root, &env)) {
                    Some(res) => res,
                    None => Err(Error::Other(format!(
                        "command '{cmd}' requires a storage backend (add `nails-framework-storage` and call `nails_storage::install(storage)`)"
                    ))),
                }
            }
            "db:migrate" => migration::migrate(&self.migrations).and_then(|()| migration::dump_schema(&root.join("db/schema.sql"))),
            "db:rollback" => {
                let steps = step_arg(&args);
                migration::rollback(&self.migrations, steps).and_then(|()| migration::dump_schema(&root.join("db/schema.sql")))
            }
            "db:migrate:status" => migration::status(&self.migrations),
            "db:schema:dump" => migration::dump_schema(&root.join("db/schema.sql")),
            "db:seed" => self.seeds.map_or(Ok(()), |s| s()),
            "db:create" => with_test_database(&env, db, crate::db::Config::load(&root, "test").ok()).iter().try_for_each(|db| {
                let verb = if crate::db::create_database(db)? { "Created" } else { "Database already exists:" };
                println!("{verb} database '{}'", db.name());
                Ok(())
            }),
            "db:prepare" | "db:setup" => crate::db::create_database(&db)
                .and_then(|_| migration::migrate(&self.migrations))
                .and_then(|()| migration::dump_schema(&root.join("db/schema.sql")))
                .and_then(|()| self.seeds.map_or(Ok(()), |s| s())),
            "db:drop" => with_test_database(&env, db, crate::db::Config::load(&root, "test").ok()).iter().try_for_each(|db| {
                let verb = if crate::db::drop_database(db)? { "Dropped" } else { "Database does not exist:" };
                println!("{verb} database '{}'", db.name());
                Ok(())
            }),
            "routes" => {
                print!("{}", state.routes.table());
                Ok(())
            }
            other => {
                eprintln!(
                    "Unrecognized command \"{other}\"\n\nCommands: server, jobs, jobs:check, jobs:status, jobs:work_off, jobs:clear, jobs:retry, jobs:pause, jobs:resume, cable:status, cable:trim, cache:status, cache:clear, cache:expire, db:migrate, db:rollback, db:migrate:status, db:schema:dump, db:seed, db:create, db:prepare, db:drop, routes"
                );
                std::process::exit(1);
            }
        };
        if !serving {
            crate::cable::shutdown_global();
            crate::cache::shutdown_global();
        }
        if let Err(e) = result {
            eprintln!("nails aborted!\n{}: {e}", e.class_name());
            std::process::exit(1);
        }
    }
}

fn serve(state: Arc<AppState>, bind: &str, port: &str) {
    let addr: SocketAddr = format!("{bind}:{port}").parse().expect("valid bind address");
    let env = state.env.clone();

    println!("=> Booting Nails");
    println!("=> Nails {} application starting in {env} http://{addr}", crate::VERSION);
    println!("=> Run `nails server --help` for more startup options");

    // Like SOLID_QUEUE_IN_PUMA: run the full job supervisor (worker pools,
    // recurring scheduler, concurrency/batch maintenance, and heartbeats)
    // inside the server in development, or anywhere NAILS_JOBS_IN_SERVER=1.
    let in_server = std::env::var("NAILS_JOBS_IN_SERVER").map_or(env == "development", |v| v == "1");
    let supervisor = if in_server {
        if let Some(backend) = crate::jobs::backend::active_backend() {
            match backend.spawn_in_server(&state.root, &env) {
                Ok(handle) => {
                    if handle.is_some() {
                        println!("* Job supervisor running in-process");
                    }
                    handle
                }
                Err(e) => {
                    eprintln!("* Failed to start in-process job supervisor: {e}");
                    std::process::exit(1);
                }
            }
        } else {
            None
        }
    } else {
        None
    };

    let pool = crate::db::Config::pool(&state.root, &env);
    println!("* Max threads: {pool}");
    let _ = REQUEST_RUNTIME.set(build_request_runtime(pool));

    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("tokio runtime");
    runtime.block_on(async move {
        let app = axum::Router::new().fallback(handle).with_state(state);
        let listener = match tokio::net::TcpListener::bind(addr).await {
            Ok(l) => l,
            Err(e) => {
                eprintln!("Address already in use or unavailable - bind(2) for \"{addr}\": {e}");
                std::process::exit(1);
            }
        };
        println!("* Listening on http://{addr}");
        println!("Use Ctrl-C to stop");
        let shutdown = async {
            crate::jobs::backend::wait_for_shutdown_signal().await;
            println!("\n- Gracefully stopping, waiting for requests to finish");
        };
        axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>()).with_graceful_shutdown(shutdown).await.expect("server");
    });
    crate::jobs::backend::spawn_second_signal_exit();
    // Close WebSockets first so in-flight callbacks finish enqueuing jobs, then drain
    // active in-process jobs, then run a final Cable flush so any Solid Cable broadcasts
    // enqueued by draining jobs are persisted before exit.
    crate::cable::shutdown_global();
    drop(runtime);
    if let Some(supervisor) = supervisor {
        supervisor.shutdown();
        crate::cable::shutdown_global();
    }
    crate::cache::shutdown_global();
    println!("- Goodbye!");
}

/// The databases `db:create` and `db:drop` act on: in development, the test
/// database too, as in Rails. `DATABASE_URL` makes both configs the same, so
/// it then acts on the current one alone.
fn with_test_database(env: &str, db: crate::db::Config, test: Option<crate::db::Config>) -> Vec<crate::db::Config> {
    let test = test.filter(|t| env == "development" && *t != db && *t != crate::db::Config::Sqlite(":memory:".into()));
    std::iter::once(db).chain(test).collect()
}

/// Drops and recreates the test database, then loads the schema, like
/// `bin/rails db:test:prepare`. Refuses any database whose name doesn't say
/// "test", since it is about to be dropped.
fn recreate_test_database(config: &crate::db::Config, migrations: &[Migration]) {
    let name = config.name();
    assert!(
        name.contains("test"),
        "refusing to drop database {name:?} for the test suite: the `test` database in config/database.yml must have \"test\" in its name"
    );
    crate::db::drop_database(config).and_then(|_| crate::db::create_database(config)).unwrap_or_else(|e| panic!("recreating the test database: {e}"));
    crate::record::establish(config.clone());
    migration::migrate(migrations)
        .and_then(|()| crate::jobs::prepare_schema())
        .and_then(|()| crate::cable::prepare_schema())
        .and_then(|()| crate::cache::prepare_schema())
        .and_then(|()| crate::storage::prepare_schema())
        .and_then(|()| crate::mailbox::prepare_schema())
        .and_then(|()| crate::rate_limit::ensure_table())
        .unwrap_or_else(|e| panic!("loading the schema: {e}"));
}

/// Serves the app on a random local port from a background thread, for
/// system tests. Runs until the test process exits.
#[cfg(feature = "system-tests")]
pub(crate) fn spawn_test_server(state: Arc<AppState>) -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind the system test server");
    let addr = listener.local_addr().expect("system test server address");
    listener.set_nonblocking(true).expect("non-blocking listener");
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("tokio runtime");
        runtime.block_on(async move {
            let listener = tokio::net::TcpListener::from_std(listener).expect("tokio listener");
            let app = axum::Router::new().fallback(handle).with_state(state);
            let _ = axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>()).await;
        });
    });
    addr
}

fn flag(args: &[String], names: &[&str]) -> Option<String> {
    for (i, arg) in args.iter().enumerate() {
        if names.contains(&arg.as_str()) {
            return args.get(i + 1).cloned();
        }
        for name in names {
            if let Some(rest) = arg.strip_prefix(name).and_then(|r| r.strip_prefix('=')) {
                return Some(rest.to_string());
            }
        }
    }
    None
}

fn step_arg(args: &[String]) -> usize {
    args.iter().find_map(|a| a.strip_prefix("STEP=")).map(str::to_string).or_else(|| std::env::var("STEP").ok()).and_then(|s| s.parse().ok()).unwrap_or(1)
}

fn env_or_arg(args: &[String], key: &str) -> Option<String> {
    let prefix = format!("{key}=");
    args.iter().find_map(|a| a.strip_prefix(&prefix)).map(str::to_string).or_else(|| std::env::var(key).ok())
}

/// Rails' lookup: `SECRET_KEY_BASE`, then `tmp/local_secret.txt` in
/// development and test, then `secret_key_base` from the credentials.
fn secret_key_base(root: &Path, env: &str) -> Vec<u8> {
    if let Ok(s) = std::env::var("SECRET_KEY_BASE") {
        return s.into_bytes();
    }
    if env != "development" && env != "test" {
        let from_credentials =
            crate::credentials::read(root, env).ok().flatten().and_then(|y| crate::credentials::Credentials::parse(&y).ok()).and_then(|c| c.secret_key_base());
        return if let Some(s) = from_credentials {
            s.into_bytes()
        } else {
            eprintln!("Missing `secret_key_base` for '{env}' environment, set this string with `nails credentials:edit`");
            std::process::exit(1);
        };
    }
    let path = root.join("tmp/local_secret.txt");
    if let Ok(s) = std::fs::read_to_string(&path) {
        return s.trim().as_bytes().to_vec();
    }
    let mut bytes = [0u8; 64];
    rand::fill(&mut bytes);
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    let _ = std::fs::create_dir_all(root.join("tmp"));
    let _ = std::fs::write(&path, &hex);
    hex.into_bytes()
}

async fn handle(State(app): State<Arc<AppState>>, ConnectInfo(addr): ConnectInfo<SocketAddr>, req: axum::extract::Request) -> axum::response::Response {
    let (mut parts, body) = req.into_parts();
    let request = Request {
        method: parts.method.to_string(),
        path: parts.uri.path().to_string(),
        query_string: parts.uri.query().unwrap_or("").to_string(),
        headers: parts.headers.iter().map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_string())).collect(),
        body: vec![],
        remote_ip: crate::controller::remote_ip(
            addr.ip(),
            &parts.headers.get_all("x-forwarded-for").iter().filter_map(|v| v.to_str().ok()).collect::<Vec<_>>().join(","),
        ),
        trusted_proxy: crate::controller::trusted_proxy(addr.ip()),
    };

    let cable_server = crate::cable::server();
    let is_cable_health = cable_server.config().health_check_path.as_deref() == Some(request.path.as_str());
    let is_cable_mount = cable_server.config().mount_path.as_deref() == Some(request.path.as_str());
    if is_cable_health || is_cable_mount {
        if app.force_ssl && !request.is_ssl() && !is_cable_health {
            return to_axum(&app, redirect_to_https(&app, &request));
        }
        let ws = axum::extract::ws::WebSocketUpgrade::from_request_parts(&mut parts, &app).await;
        return crate::cable::socket::handle_cable_request(app, cable_server, request, ws);
    }

    // Plain HTTP requests fall through to `dispatch`, which redirects them.
    if request.is_get()
        && (!app.force_ssl || request.is_ssl())
        && let Some(resp) = serve_static(&app.root, app.env == "production", &parts).await
    {
        return resp;
    }

    let limit = std::env::var("NAILS_MAX_BODY_BYTES").ok().and_then(|v| v.parse().ok()).unwrap_or(16 * 1024 * 1024);
    let body = match axum::body::to_bytes(body, limit).await {
        Ok(body) => body,
        Err(e) => {
            let status = body_error_status(&e);
            crate::log(format!("\nRejected {} \"{}\" for {}: {status} ({e})", request.method, request.path, request.remote_ip));
            return (status, axum::response::Html(format!("<h1>{status}</h1>"))).into_response();
        }
    };

    let work = {
        let app = app.clone();
        move || dispatch(app, request, body.to_vec())
    };
    let worker = match REQUEST_RUNTIME.get() {
        Some(requests) => requests.spawn_blocking(work),
        None => tokio::task::spawn_blocking(work),
    };
    let response = worker.await.unwrap_or_else(|e| {
        crate::log(format!("Worker panicked: {e}"));
        Response::html(500, "<h1>500 Internal Server Error</h1>")
    });

    to_axum(&app, response)
}

pub(crate) fn to_axum(app: &AppState, mut response: Response) -> axum::response::Response {
    let mut headers = axum::http::HeaderMap::new();
    for (k, v) in &response.headers {
        let (Ok(name), Ok(value)) = (axum::http::HeaderName::try_from(k), axum::http::HeaderValue::try_from(v)) else {
            crate::log(format!("Invalid response header {k:?}, responding with 500"));
            let page = if app.env == "development" {
                format!("<h1>500 Internal Server Error</h1><p>Invalid response header {}</p>", h(&format!("{k:?}")))
            } else {
                std::fs::read_to_string(app.root.join("public/500.html")).unwrap_or_else(|_| "<h1>500 Internal Server Error</h1>".into())
            };
            return (StatusCode::INTERNAL_SERVER_ERROR, axum::response::Html(page)).into_response();
        };
        headers.append(name, value);
    }
    let body = if let Some(stream) = response.take_stream() {
        let (tx, rx) = tokio::sync::mpsc::channel::<std::result::Result<axum::body::Bytes, std::io::Error>>(4);
        let work = move || {
            let mut send = |chunk: Vec<u8>| tx.blocking_send(Ok(axum::body::Bytes::from(chunk))).map_err(|_| Error::Other("client disconnected".into()));
            if let Err(err) = stream(&mut send) {
                let _ = tx.blocking_send(Err(std::io::Error::other(err.to_string())));
            }
        };
        match REQUEST_RUNTIME.get() {
            Some(requests) => {
                requests.spawn_blocking(work);
            }
            None => {
                tokio::task::spawn_blocking(work);
            }
        }
        axum::body::Body::from_stream(futures_util::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|item| (item, rx)) }))
    } else {
        axum::body::Body::from(response.body)
    };
    let mut resp = axum::response::Response::new(body);
    *resp.status_mut() = StatusCode::from_u16(response.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    *resp.headers_mut() = headers;
    resp
}

fn body_error_status(e: &axum::Error) -> StatusCode {
    let mut source = std::error::Error::source(e);
    while let Some(err) = source {
        if err.is::<http_body_util::LengthLimitError>() {
            return StatusCode::PAYLOAD_TOO_LARGE;
        }
        source = err.source();
    }
    StatusCode::BAD_REQUEST
}

/// Serves a file from `public/` with `ETags`, `Last-Modified`, ranges and
/// precompressed `.br`/`.gz` variants. Returns `None` when no file matches so
/// the request falls through to routing.
async fn serve_static(root: &Path, production: bool, parts: &axum::http::request::Parts) -> Option<axum::response::Response> {
    use tower::ServiceExt;

    let path = parts.uri.path();
    if path.contains("..") {
        return None;
    }
    let mut file = root.join("public").join(path.trim_start_matches('/'));
    if file.is_dir() {
        file = file.join("index.html");
    }
    if !file.is_file() {
        return None;
    }

    let mut req = axum::http::Request::new(axum::body::Body::empty());
    *req.method_mut() = parts.method.clone();
    *req.uri_mut() = parts.uri.clone();
    *req.headers_mut() = parts.headers.clone();
    let service = tower_http::services::ServeFile::new(file).precompressed_br().precompressed_gzip();
    let Ok(resp) = service.oneshot(req).await;
    if resp.status() == axum::http::StatusCode::NOT_FOUND {
        return None;
    }
    let mut resp = resp.map(axum::body::Body::new);
    let headers = resp.headers_mut();
    if let Some(with_charset) = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .filter(|t| t.starts_with("text/") && !t.contains(';'))
        .and_then(|t| format!("{t}; charset=utf-8").parse().ok())
    {
        headers.insert(axum::http::header::CONTENT_TYPE, with_charset);
    }
    if production && path.starts_with("/assets/") && is_digested(path) {
        headers.insert(axum::http::header::CACHE_CONTROL, axum::http::HeaderValue::from_static("public, max-age=31536000, immutable"));
    }
    Some(resp)
}

/// Whether a file name carries a content digest, like `application-1a2b3c4d.css`.
/// Only these are safe to cache forever, since a change gives them a new name.
fn is_digested(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path);
    let stem = name.split('.').next().unwrap_or(name);
    stem.rsplit_once('-').is_some_and(|(_, digest)| digest.len() >= 8 && digest.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// The full request lifecycle, run on a blocking worker thread.
///
/// Wraps each request in `Rails.cache.with_local_cache` and
/// `ActiveRecord::Base.cache` (matching Rails' `LocalCache::Middleware` and
/// `ActiveRecord::QueryCache`).
pub(crate) fn dispatch(app: Arc<AppState>, request: Request, body: Vec<u8>) -> Response {
    let cache = crate::cache::store();
    cache.with_local_cache(|| {
        crate::record::cache(|| {
            if !app.force_ssl {
                return process(app, request, body);
            }
            if !request.is_ssl() {
                if is_health_check(&app, &request) {
                    return process(app, request, body);
                }
                return redirect_to_https(&app, &request);
            }
            let mut response = process(app, request, body);
            response.headers.push(("strict-transport-security".into(), "max-age=63072000; includeSubDomains".into()));
            for (name, value) in &mut response.headers {
                if name == "set-cookie" && !value.split(';').any(|attr| attr.trim().eq_ignore_ascii_case("secure")) {
                    value.push_str("; secure");
                }
            }
            response
        })
    })
}

/// Load balancers probe `nails::health::show` over plain HTTP, so it must not redirect.
fn is_health_check(app: &AppState, request: &Request) -> bool {
    request.is_get() && app.routes.recognize("GET", &request.path).is_some_and(|(route, _)| route.controller_class == "Nails::HealthController")
}

fn default_protocol(configured: Option<String>, force_ssl: bool) -> String {
    configured.unwrap_or_else(|| if force_ssl { "https" } else { "http" }.into())
}

/// `ActionDispatch::SSL`: 301 for GET and HEAD, 308 otherwise so the method and body survive.
fn redirect_to_https(app: &AppState, request: &Request) -> Response {
    let host = request.host().unwrap_or_else(|| crate::controller::without_port(&app.default_host));
    let query = if request.query_string.is_empty() { String::new() } else { format!("?{}", request.query_string) };
    let status = if request.is_get() { 301 } else { 308 };
    Response::redirect(&format!("https://{host}{}{query}", request.path), status)
}

fn process(app: Arc<AppState>, mut request: Request, body: Vec<u8>) -> Response {
    crate::i18n::reload_if_stale();
    let _locale_guard = crate::i18n::reset_guard();

    struct StorageCurrentGuard;
    impl Drop for StorageCurrentGuard {
        fn drop(&mut self) {
            crate::storage::on_request_end();
        }
    }
    crate::storage::on_request_start(&request);
    let _storage_guard = StorageCurrentGuard;
    let started = Instant::now();
    crate::log(format!(
        "\nStarted {} \"{}{}\" for {} at {}",
        request.method,
        request.path,
        if request.query_string.is_empty() { String::new() } else { format!("?{}", request.query_string) },
        request.remote_ip,
        jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S %z")
    ));

    if let Some(resp) = crate::mailbox::handle_ingress_request(&request, &body) {
        crate::log(format!("Completed {} {} in {}ms", resp.status, status_text(resp.status), started.elapsed().as_millis()));
        return resp;
    }

    let mut params = Params::new();
    params.parse_urlencoded(request.query_string.as_bytes());
    let content_type = request.header("content-type").unwrap_or("").to_string();
    let mut json_keys = vec![];
    if content_type.starts_with("application/x-www-form-urlencoded") {
        params.parse_urlencoded(&body);
    } else if content_type.to_ascii_lowercase().starts_with("multipart/form-data") {
        params.parse_multipart(&content_type, &body);
    } else if content_type.starts_with("application/json") && !body.is_empty() {
        match serde_json::from_slice::<serde_json::Value>(&body) {
            Ok(serde_json::Value::Object(map)) => {
                json_keys = map.keys().cloned().collect();
                flatten_json("", &serde_json::Value::Object(map), &mut params);
            }
            Ok(_) => {}
            Err(e) => {
                crate::log(format!("Error occurred while parsing request parameters: {e}"));
                return Response::new(400, "application/json; charset=utf-8", r#"{"status":400,"error":"Bad Request"}"#);
            }
        }
    }
    request.body = body;

    // Rails' Rack::MethodOverride: <input name="_method" value="patch">
    let mut verb = request.method.clone();
    if verb == "POST"
        && let Some(m) = params.get("_method")
    {
        verb = m.to_uppercase();
    }

    if crate::mailbox::is_conductor_path(&request.path) {
        let cookies = crate::cookies::Cookies::new(request.cookie_header().as_deref(), app.cookie_signing_key(), app.cookie_encryption_key());
        let mut session =
            if app.api_only { Session::default() } else { Session::load_from_cookies(&cookies, &app.session_cookie_name(), &app.cookie_encryption_key()) };
        if let Some(mut resp) = crate::mailbox::handle_conductor_request(&app.env, app.api_only, &request, &params, &request.body, &mut session) {
            if !app.api_only && session.changed() {
                resp.headers.push(("set-cookie".into(), session.to_cookie(&app.session_cookie_name(), &app.cookie_encryption_key())));
            }
            crate::log(format!("Completed {} {} in {}ms", resp.status, status_text(resp.status), started.elapsed().as_millis()));
            return resp;
        }
    }

    if let Some(resp) = crate::mailer::handle_request(&app.env, &app.root, &request.path, &params) {
        crate::log(format!("Completed {} {} in {}ms", resp.status, status_text(resp.status), started.elapsed().as_millis()));
        return resp;
    }

    if percent_encoding::percent_decode_str(&request.path).decode_utf8().is_err() {
        crate::log("ActionController::BadRequest (Invalid path parameters: Invalid encoding)");
        return Response::text(400, "Bad Request");
    }

    let default_format = if app.api_only || request.header("accept").is_some_and(|a| a.contains("application/json")) { "json" } else { "html" };
    let Some(matched) = app.routes.recognize_with_format(&verb, &request.path) else {
        let format = crate::routing::split_format(&request.path).map_or(default_format, |(_, ext)| ext);
        let resp = if request.path == "/" && !app.routes.all().iter().any(|r| r.pattern == "/") {
            Response::html(200, welcome_page())
        } else {
            crate::log(format!("\nActionController::RoutingError (No route matches [{verb}] \"{}\"):", request.path));
            if format == "json" {
                let body = serde_json::json!({ "status": 404, "error": "Not Found", "exception": format!("No route matches [{verb}] \"{}\"", request.path) });
                Response::new(404, "application/json; charset=utf-8", body.to_string())
            } else {
                routing_error(&app, &verb, &request.path)
            }
        };
        crate::log(format!("Completed {} {} in {}ms", resp.status, status_text(resp.status), started.elapsed().as_millis()));
        return resp;
    };
    let (route, path_params) = (matched.route, matched.params);
    let format = matched.format.unwrap_or_else(|| default_format.to_string());
    for (k, v) in path_params {
        params.insert(k, v);
    }
    if format != "html" {
        params.insert("format", format.clone());
    }
    let wrapper = cruet::to_singular(route.controller.rsplit('/').next().unwrap_or_default());
    if !json_keys.is_empty() && !json_keys.contains(&wrapper) {
        params.wrap(&wrapper, &json_keys);
    }

    let cookies = crate::cookies::Cookies::new(request.cookie_header().as_deref(), app.cookie_signing_key(), app.cookie_encryption_key());
    let mut session =
        if app.api_only { Session::default() } else { Session::load_from_cookies(&cookies, &app.session_cookie_name(), &app.cookie_encryption_key()) };
    let flash_now: BTreeMap<String, String> = session.remove("_flash").and_then(|f| serde_json::from_str(&f).ok()).unwrap_or_default();

    let accepts = if format == "json" {
        "JSON"
    } else if request.header("accept").is_some_and(|a| a.contains("turbo-stream")) {
        "TURBO_STREAM"
    } else {
        "HTML"
    };
    if !route.controller_class.is_empty() {
        crate::log(format!("Processing by {}#{} as {accepts}", route.controller_class, route.action));
    }
    if params.iter().any(|(k, _)| k != "authenticity_token" && k != "_method") {
        crate::log(format!("  Parameters: {}", params.inspect()));
    }

    let mut ctx = Ctx {
        request,
        params,
        session,
        cookies,
        flash_now,
        flash_next: BTreeMap::new(),
        controller_name: route.controller.clone(),
        controller_class: route.controller_class.clone(),
        action_name: route.action.clone(),
        format,
        app: app.clone(),
        log_lines: vec![],
        current: HashMap::new(),
        validators: vec![],
        default_url_options: BTreeMap::new(),
        cache_control: None,
        fragment_cache_keys: vec![],
        skip_session: false,
    };

    // protect_from_forgery with: :exception
    // Like Rails, forgery protection is off in the test environment.
    let result = if !app.api_only
        && app.env != "test"
        && !route.skip_csrf
        && !ctx.request.is_get()
        && !ctx.session.verify_csrf(ctx.params.get("authenticity_token").or(ctx.request.header("x-csrf-token")))
    {
        Err(Error::InvalidAuthenticityToken)
    } else {
        (route.handler)(&mut ctx)
    };

    for line in std::mem::take(&mut ctx.log_lines) {
        crate::log(line);
    }

    let mut response = match result {
        Ok(mut r) => {
            if (200..300).contains(&r.status) || r.status == 304 {
                r.headers.extend(std::mem::take(&mut ctx.validators));
            }
            if let Some(cc) = ctx.cache_control.take() {
                let restrictive = cc == "no-cache" || cc == "no-store";
                if (restrictive || (200..400).contains(&r.status)) && !r.headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("cache-control")) {
                    r.headers.push(("cache-control".into(), cc));
                }
            }
            r
        }
        Err(e) => {
            crate::log(format!("\n{} ({e}):", e.class_name()));
            error_response(&app, &ctx, &e)
        }
    };

    if !ctx.flash_next.is_empty() {
        let json = serde_json::to_string(&ctx.flash_next).unwrap_or_default();
        ctx.session.insert("_flash", json);
    }
    if !app.api_only && !ctx.skip_session && ctx.session.changed() {
        response.headers.push(("set-cookie".into(), ctx.session.to_cookie(&app.session_cookie_name(), &app.cookie_encryption_key())));
    }
    for cookie in std::mem::take(&mut ctx.cookies.outgoing) {
        response.headers.push(("set-cookie".into(), cookie));
    }

    if ctx.request.method == "HEAD" {
        response.body.clear();
        let _ = response.take_stream();
    }
    crate::log(format!("Completed {} {} in {}ms", response.status, status_text(response.status), started.elapsed().as_millis()));
    response
}

pub fn status_text(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        206 => "Partial Content",
        301 => "Moved Permanently",
        302 => "Found",
        303 => "See Other",
        304 => "Not Modified",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        409 => "Conflict",
        416 => "Range Not Satisfiable",
        422 => "Unprocessable Content",
        500 => "Internal Server Error",
        _ => "",
    }
}

const PAGE_STYLE: &str = "body{font-family:system-ui,sans-serif;margin:0;color:#333}header{background:#c52f24;color:#fff;padding:1.2rem 2rem}h1{margin:0;font-size:1.6rem}main{padding:1rem 2rem}pre{background:#f4f4f4;padding:1rem;overflow:auto;white-space:pre-wrap}table{border-collapse:collapse}td,th{padding:.3rem .8rem;text-align:left;border-bottom:1px solid #eee;font-family:monospace}";

/// The development exception page, or `public/<status>.html` in production.
fn error_response(app: &AppState, ctx: &Ctx, e: &Error) -> Response {
    let status = e.status();
    // Rails renders exceptions as JSON for API apps and JSON requests.
    if app.api_only || ctx.wants_json() {
        let mut body = serde_json::json!({ "status": status, "error": status_text(status) });
        if app.env == "development" {
            body["exception"] = serde_json::Value::String(format!("#<{}: {e}>", e.class_name()));
        }
        if let Error::RecordInvalid(errors) = e {
            body = serde_json::to_value(errors.as_json()).unwrap_or_default();
        }
        return Response::new(status, "application/json; charset=utf-8", body.to_string());
    }
    if app.env != "development" {
        let page =
            std::fs::read_to_string(app.root.join(format!("public/{status}.html"))).unwrap_or_else(|_| format!("<h1>{status} {}</h1>", status_text(status)));
        return Response::html(status, page);
    }
    let html = format!(
        "<!DOCTYPE html><html><head><title>Action Controller: Exception caught</title><style>{PAGE_STYLE}</style></head><body><header><h1>{} in {}#{}</h1></header><main><pre>{}</pre><h2>Request</h2><p><b>Parameters:</b></p><pre>{}</pre></main></body></html>",
        e.class_name(),
        ctx.controller_class,
        ctx.action_name,
        h(&e.to_string()),
        h(&ctx.params.inspect()),
    );
    Response::html(status, html)
}

fn routing_error(app: &AppState, verb: &str, path: &str) -> Response {
    if app.env != "development" {
        let page = std::fs::read_to_string(app.root.join("public/404.html")).unwrap_or_else(|_| "<h1>404 Not Found</h1>".into());
        return Response::html(404, page);
    }
    let rows: String = app
        .routes
        .all()
        .iter()
        .map(|r| {
            format!(
                "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
                r.name.clone().map_or_default(|n| format!("{n}_path")),
                r.verb,
                h(&r.pattern),
                h(&r.endpoint())
            )
        })
        .collect();
    let html = format!(
        "<!DOCTYPE html><html><head><title>Action Controller: Exception caught</title><style>{PAGE_STYLE}</style></head><body><header><h1>Routing Error</h1></header><main><p>No route matches [{verb}] \"{}\"</p><h2>Routes</h2><p>Routes match in priority from top to bottom</p><table><tr><th>Helper</th><th>HTTP Verb</th><th>Path</th><th>Controller#Action</th></tr>{rows}</table></main></body></html>",
        h(path)
    );
    Response::html(404, html)
}

fn welcome_page() -> String {
    format!(
        "<!DOCTYPE html><html><head><title>Nails {0}</title><style>body{{margin:0;height:100vh;display:grid;place-items:center;font-family:system-ui,sans-serif;background:#f0e7e9;color:#261b23}}main{{text-align:center}}h1{{font-size:3rem;margin:.2em 0}}.logo{{font-size:5rem}}p{{color:#5a4a55}}</style></head><body><main><div class=\"logo\">🔩</div><h1>Yay! You're on Nails!</h1><p><b>Nails version:</b> {0} &nbsp; <b>Rust version:</b> {1}</p><p>Get started: <code>nails generate scaffold Post title:string body:text</code></p></main></body></html>",
        crate::VERSION,
        option_env!("CARGO_PKG_RUST_VERSION").filter(|s| !s.is_empty()).unwrap_or("stable")
    )
}

/// Flattens a JSON body into Rails-style keys: `{"post": {"title": "x"}}` -> `post[title]`,
/// `{"tags": ["a"]}` -> `tags[]` like a form, `[{"name": "a"}]` -> `items[0][name]`.
pub(crate) fn flatten_json(prefix: &str, value: &serde_json::Value, params: &mut Params) {
    use serde_json::Value as J;
    match value {
        J::Object(map) => {
            for (k, v) in map {
                let key = if prefix.is_empty() { k.clone() } else { format!("{prefix}[{k}]") };
                flatten_json(&key, v, params);
            }
        }
        J::Array(items) if items.is_empty() => params.insert_empty_array(format!("{prefix}[]")),
        J::Array(items) => {
            for (i, v) in items.iter().enumerate() {
                let key = if v.is_object() || v.is_array() { format!("{prefix}[{i}]") } else { format!("{prefix}[]") };
                flatten_json(&key, v, params);
            }
        }
        J::String(s) => params.insert(prefix, s.clone()),
        J::Null => params.insert(prefix, ""),
        other => params.insert(prefix, other.to_string()),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn db_create_includes_the_test_database_in_development() {
        use crate::db::Config;
        let dev = Config::Postgres("dbname='blog_development'".into());
        let test = Config::Postgres("dbname='blog_test'".into());
        assert_eq!(with_test_database("development", dev.clone(), Some(test.clone())), vec![dev.clone(), test.clone()]);
        assert_eq!(with_test_database("production", dev.clone(), Some(test)), vec![dev.clone()]);
        assert_eq!(with_test_database("development", dev.clone(), Some(dev.clone())), vec![dev.clone()]);
        assert_eq!(with_test_database("development", dev.clone(), Some(Config::Sqlite(":memory:".into()))), vec![dev.clone()]);
        assert_eq!(with_test_database("development", dev.clone(), None), vec![dev]);
    }

    fn request(method: &str, headers: &[(&str, &str)]) -> Request {
        Request {
            method: method.into(),
            path: "/login".into(),
            query_string: "next=%2F".into(),
            headers: headers.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
            body: vec![],
            remote_ip: "127.0.0.1".into(),
            trusted_proxy: true,
        }
    }

    pub(crate) fn app(env: &str, routes: Routes) -> AppState {
        AppState {
            name: "blog".into(),
            root: PathBuf::new(),
            env: env.into(),
            routes,
            api_only: false,
            default_host: "localhost:3000".into(),
            default_protocol: "http".into(),
            force_ssl: false,
            cookie_keys: OnceLock::from(cookie_keys(b"secret")),
            token_key: OnceLock::from(token_key(b"secret")),
            turbo_stream_key: OnceLock::from(turbo_stream_key(b"secret")),
            secret_base: OnceLock::from(b"secret".to_vec()),
        }
    }

    struct PostsController;

    impl PostsController {
        fn form(c: &mut Ctx) -> crate::Result<Response> {
            Ok(Response::text(200, c.csrf_token()))
        }

        fn create(c: &mut Ctx) -> crate::Result<Response> {
            c.flash("notice", "Created");
            c.redirect_to("/posts")
        }

        fn index(c: &mut Ctx) -> crate::Result<Response> {
            Ok(Response::text(200, c.flash_messages().get("notice").cloned().unwrap_or_default()))
        }

        fn echo(c: &mut Ctx) -> crate::Result<Response> {
            Response::json(200, c.params())
        }

        fn fail(c: &mut Ctx) -> crate::Result<Response> {
            if c.params().get("id") == Some("invalid") {
                let mut errors = crate::Errors::default();
                errors.add("title", "can't be blank");
                return Err(Error::RecordInvalid(errors));
            }
            Err(Error::RecordNotFound("Couldn't find Post".into()))
        }
    }

    fn routes() -> Routes {
        let mut routes = Routes::new();
        routes.get("/posts/new", PostsController::form);
        routes.get("/posts", PostsController::index);
        routes.post("/posts", PostsController::create);
        routes.get("/posts/:id", PostsController::echo);
        routes.patch("/posts/:id", PostsController::echo);
        routes.get("/errors/:id", PostsController::fail);
        routes.get("/back", |c: &mut Ctx| c.redirect_back("/posts"));
        routes
    }

    fn pipeline(env: &str) -> Arc<AppState> {
        Arc::new(app(env, routes()))
    }

    fn call(app: &Arc<AppState>, method: &str, path: &str, headers: &[(&str, &str)], body: &str) -> Response {
        let headers = headers.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        dispatch(app.clone(), Request { method: method.into(), path: path.into(), headers, ..Request::default() }, body.into())
    }

    fn session_cookie(response: &Response) -> String {
        let (_, value) = response.headers.iter().find(|(k, _)| k == "set-cookie").expect("session cookie");
        value.split(';').next().unwrap_or_default().to_string()
    }

    fn body(response: &Response) -> String {
        String::from_utf8(response.body.clone()).unwrap()
    }

    fn json(response: &Response) -> serde_json::Value {
        serde_json::from_slice(&response.body).unwrap()
    }

    #[test]
    fn csrf_is_enforced_on_non_get_requests_outside_test_and_api_apps() {
        let production = pipeline("production");
        assert_eq!(call(&production, "POST", "/posts", &[], "").status, 422);
        let form = call(&production, "GET", "/posts/new", &[], "");
        let (cookie, token) = (session_cookie(&form), body(&form));
        assert_eq!(call(&production, "POST", "/posts", &[("cookie", &cookie), ("x-csrf-token", &token)], "").status, 302);

        assert_eq!(call(&pipeline("test"), "POST", "/posts", &[], "").status, 302);
        let api = Arc::new(AppState { api_only: true, ..app("production", routes()) });
        assert_eq!(call(&api, "POST", "/posts", &[], "").status, 302);
    }

    #[test]
    fn method_override_turns_a_form_post_into_a_patch() {
        let response = call(&pipeline("test"), "POST", "/posts/1", &[("content-type", "application/x-www-form-urlencoded")], "_method=patch");
        assert_eq!(json(&response)["id"], "1");
    }

    #[test]
    fn json_bodies_are_flattened_and_wrapped_under_the_controller_name() {
        let app = pipeline("test");
        let headers = [("content-type", "application/json")];
        let params = json(&call(&app, "PATCH", "/posts/1", &headers, r#"{"title":"Hi","tags":["a","b"]}"#));
        assert_eq!((&params["title"], &params["post[title]"]), (&"Hi".into(), &"Hi".into()));
        assert_eq!(params["post[tags][]"], serde_json::json!(["a", "b"]));
        let params = json(&call(&app, "PATCH", "/posts/1", &headers, r#"{"tags":[]}"#));
        assert_eq!(params["post[tags][]"], serde_json::json!([]));
        let params = json(&call(&app, "PATCH", "/posts/1", &headers, r#"{"post":{"title":"Hi"}}"#));
        assert_eq!((&params["post[title]"], &params["post[post][title]"]), (&"Hi".into(), &serde_json::Value::Null));
    }

    #[test]
    fn json_and_form_arrays_arrive_the_same_way() {
        let app = pipeline("test");
        let from_json = json(&call(&app, "PATCH", "/posts/1", &[("content-type", "application/json")], r#"{"post":{"tag_ids":["1","2"]}}"#));
        let form =
            call(&app, "PATCH", "/posts/1", &[("content-type", "application/x-www-form-urlencoded")], "post%5Btag_ids%5D%5B%5D=1&post%5Btag_ids%5D%5B%5D=2");
        assert_eq!(from_json["post[tag_ids][]"], serde_json::json!(["1", "2"]));
        assert_eq!(json(&form)["post[tag_ids][]"], from_json["post[tag_ids][]"]);
    }

    #[test]
    fn json_format_comes_from_the_path_extension_or_accept_header() {
        let app = pipeline("test");
        let by_extension = json(&call(&app, "GET", "/posts/1.json", &[], ""));
        assert_eq!((&by_extension["id"], &by_extension["format"]), (&"1".into(), &"json".into()));
        assert_eq!(json(&call(&app, "GET", "/posts/1", &[("accept", "application/json")], ""))["format"], "json");
        assert_eq!(json(&call(&app, "GET", "/posts/1", &[], ""))["format"], serde_json::Value::Null);
    }

    #[test]
    fn dots_in_literal_param_and_glob_paths_are_preserved() {
        let mut routes = Routes::new();
        routes.get("/feed.xml", PostsController::echo);
        routes.get("/users/:username", PostsController::echo);
        routes.get("/files/*path", PostsController::echo);
        let app = Arc::new(app("test", routes));

        assert_eq!(call(&app, "GET", "/feed.xml", &[], "").status, 200);
        let user = json(&call(&app, "GET", "/users/alice.smith", &[], ""));
        assert_eq!((&user["username"], &user["format"]), (&"alice.smith".into(), &serde_json::Value::Null));
        let file = json(&call(&app, "GET", "/files/images/logo.png", &[], ""));
        assert_eq!((&file["path"], &file["format"]), (&"images/logo.png".into(), &serde_json::Value::Null));
        assert_eq!(call(&app, "GET", "/missing.json", &[], "").status, 404);
        assert_eq!(json(&call(&app, "GET", "/missing.json", &[], ""))["error"], "Not Found");
    }

    #[test]
    fn flash_survives_exactly_one_redirect() {
        let app = pipeline("test");
        let created = call(&app, "POST", "/posts", &[], "");
        let shown = call(&app, "GET", "/posts", &[("cookie", &session_cookie(&created))], "");
        assert_eq!(body(&shown), "Created");
        assert_eq!(body(&call(&app, "GET", "/posts", &[("cookie", &session_cookie(&shown))], "")), "");
    }

    #[test]
    fn redirect_back_ignores_a_referer_from_another_host() {
        let app = pipeline("test");
        let location = |referer: &str| {
            let response = call(&app, "GET", "/back", &[("host", "example.com"), ("referer", referer)], "");
            response.headers.into_iter().find(|(k, _)| k == "location").map(|(_, v)| v)
        };
        assert_eq!(location("https://evil.com/phish").as_deref(), Some("/posts"));
        assert_eq!(location("https://example.com/posts/1").as_deref(), Some("https://example.com/posts/1"));
    }

    #[test]
    fn errors_render_as_json_for_json_requests() {
        let app = pipeline("test");
        let invalid = call(&app, "GET", "/errors/invalid.json", &[], "");
        assert_eq!((invalid.status, json(&invalid)), (422, serde_json::json!({ "title": ["can't be blank"] })));
        let missing = call(&app, "GET", "/errors/1", &[("accept", "application/json")], "");
        assert_eq!((missing.status, json(&missing)), (404, serde_json::json!({ "status": 404, "error": "Not Found" })));
    }

    #[test]
    fn errors_show_the_exception_in_development_and_public_pages_in_production() {
        let development = call(&pipeline("development"), "GET", "/errors/1", &[], "");
        assert_eq!(development.status, 404);
        assert!(body(&development).contains("ActiveRecord::RecordNotFound in PostsController#fail"));

        let root = std::env::temp_dir().join(format!("nails-error-pages-{}", std::process::id()));
        std::fs::create_dir_all(root.join("public")).unwrap();
        std::fs::write(root.join("public/404.html"), "<p>gone</p>").unwrap();
        let production = Arc::new(AppState { root: root.clone(), ..app("production", routes()) });
        assert_eq!(body(&call(&production, "GET", "/errors/1", &[], "")), "<p>gone</p>");
        std::fs::remove_dir_all(&root).unwrap();
        assert_eq!(body(&call(&production, "GET", "/errors/1", &[], "")), "<h1>404 Not Found</h1>");
    }

    #[test]
    fn force_ssl_redirects_http_and_secures_https_responses() {
        let mut routes = Routes::new();
        routes.get("/login", |c: &mut Ctx| {
            c.session.insert("user_id", "1");
            c.cookies.set("theme", "dark");
            Ok(Response::text(200, "ok"))
        });
        routes.get("/up", crate::health::show);
        let app = Arc::new(AppState { force_ssl: true, ..app("production", routes) });
        let header = |r: &Response, name: &str| r.headers.iter().find(|(k, _)| k == name).map(|(_, v)| v.clone());

        let get = dispatch(app.clone(), request("GET", &[("host", "example.com:80")]), vec![]);
        assert_eq!(get.status, 301);
        assert_eq!(header(&get, "location").as_deref(), Some("https://example.com/login?next=%2F"));
        assert_eq!(dispatch(app.clone(), request("POST", &[("host", "example.com")]), vec![]).status, 308);
        let health = dispatch(app.clone(), Request { path: "/up".into(), ..request("GET", &[("host", "example.com")]) }, vec![]);
        assert_eq!(health.status, 200);

        let https = dispatch(app.clone(), request("GET", &[("host", "example.com"), ("x-forwarded-proto", "https")]), vec![]);
        assert_eq!(https.status, 200);
        assert_eq!(header(&https, "strict-transport-security").as_deref(), Some("max-age=63072000; includeSubDomains"));
        let cookies: Vec<_> = https.headers.iter().filter(|(k, _)| k == "set-cookie").map(|(_, v)| v).collect();
        assert_eq!(cookies.len(), 2);
        assert!(cookies.iter().all(|c| c.ends_with("; secure")));

        let spoofed = dispatch(
            app,
            Request {
                trusted_proxy: false,
                remote_ip: "203.0.113.7".into(),
                ..request("GET", &[("host", "example.com"), ("x-forwarded-host", "evil.com"), ("x-forwarded-proto", "https")])
            },
            vec![],
        );
        assert_eq!(spoofed.status, 301);
        assert_eq!(header(&spoofed, "location").as_deref(), Some("https://example.com/login?next=%2F"));
    }

    #[test]
    fn redirect_routes_are_301s_with_interpolated_params() {
        let mut routes = Routes::new();
        routes.get_redirect("/old", "/new");
        routes.get_redirect("/docs/*path", "/guides/%{path}");
        let app = Arc::new(app("test", routes));
        let location = |path: &str| {
            let response = call(&app, "GET", path, &[], "");
            assert_eq!(response.status, 301);
            response.headers.iter().find(|(k, _)| k == "location").map(|(_, v)| v.clone()).unwrap()
        };
        assert_eq!(location("/old"), "/new");
        assert_eq!(location("/docs/a/b%0Ac"), "/guides/a/b%0Ac");
    }

    #[test]
    fn urls_use_the_forwarded_protocol_and_mailers_follow_force_ssl() {
        let mut routes = Routes::new();
        routes.get("/posts/:id", |c: &mut Ctx| Ok(Response::text(200, c.url_for("post", &1)))).as_("post");
        let app = Arc::new(app("production", routes));
        let url = |headers: &[(&str, &str)]| body(&dispatch(app.clone(), Request { path: "/posts/1".into(), ..request("GET", headers) }, vec![]));
        assert_eq!(url(&[("host", "example.com:8080")]), "http://example.com:8080/posts/1");
        assert_eq!(url(&[("host", "10.0.0.2"), ("x-forwarded-host", "example.com"), ("x-forwarded-proto", "https")]), "https://example.com/posts/1");

        assert_eq!(default_protocol(None, true), "https");
        assert_eq!(default_protocol(None, false), "http");
        assert_eq!(default_protocol(Some("http".into()), true), "http");
    }

    #[tokio::test]
    async fn body_errors_are_413_over_the_limit_and_400_otherwise() {
        let too_big = axum::body::to_bytes(axum::body::Body::from("hello"), 2).await.unwrap_err();
        assert_eq!(body_error_status(&too_big), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(body_error_status(&axum::Error::new(std::io::Error::other("connection reset"))), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn serves_public_files_with_validators_and_asset_caching() {
        let root = std::env::temp_dir().join(format!("nails-static-{}", std::process::id()));
        std::fs::create_dir_all(root.join("public/assets")).unwrap();
        std::fs::write(root.join("public/assets/app-1a2b3c4d.css"), "body{}").unwrap();
        std::fs::write(root.join("public/assets/application.css"), "body{}").unwrap();
        let parts = |path: &str, headers: &[(&str, &str)]| {
            let mut req = axum::http::Request::get(path);
            for (k, v) in headers {
                req = req.header(*k, *v);
            }
            req.body(()).unwrap().into_parts().0
        };

        let resp = serve_static(&root, true, &parts("/assets/app-1a2b3c4d.css", &[])).await.unwrap();
        assert_eq!(resp.status(), 200);
        assert_eq!(resp.headers()["content-type"], "text/css; charset=utf-8");
        assert_eq!(resp.headers()["cache-control"], "public, max-age=31536000, immutable");
        let etag = resp.headers()["etag"].to_str().unwrap().to_string();

        let cached = serve_static(&root, true, &parts("/assets/app-1a2b3c4d.css", &[("if-none-match", &etag)])).await.unwrap();
        assert_eq!(cached.status(), 304);

        let plain = serve_static(&root, true, &parts("/assets/application.css", &[])).await.unwrap();
        assert!(!plain.headers().contains_key("cache-control"));
        let dev = serve_static(&root, false, &parts("/assets/app-1a2b3c4d.css", &[])).await.unwrap();
        assert!(!dev.headers().contains_key("cache-control"));
        assert!(serve_static(&root, true, &parts("/missing.txt", &[])).await.is_none());
        std::fs::remove_dir_all(root).unwrap();
    }

    fn header<'a>(response: &'a Response, name: &str) -> Option<&'a str> {
        response.headers.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
    }

    #[test]
    fn send_data_names_the_download_and_guesses_its_type() {
        let mut routes = Routes::new();
        routes.get("/export", |c: &mut Ctx| c.send_data("a,b", Some("résumé 1.csv"), None, crate::Disposition::Attachment));
        routes.get("/raw", |c: &mut Ctx| c.send_data("x", None, Some("image/png"), crate::Disposition::Inline));
        let app = Arc::new(app("test", routes));
        let export = call(&app, "GET", "/export", &[], "");
        assert_eq!(header(&export, "content-type"), Some("text/csv"));
        assert_eq!(header(&export, "content-disposition"), Some("attachment; filename=\"r%3Fsum%3F 1.csv\"; filename*=UTF-8''r%C3%A9sum%C3%A9%201.csv"));
        let raw = call(&app, "GET", "/raw", &[], "");
        assert_eq!((header(&raw, "content-type"), header(&raw, "content-disposition")), (Some("image/png"), Some("inline")));
    }

    #[test]
    fn fresh_when_answers_a_matching_conditional_get_with_304() {
        let mut routes = Routes::new();
        let updated_at = jiff::civil::date(2026, 1, 2).at(3, 4, 5, 0);
        let show = move |c: &mut Ctx| Ok(c.fresh_when(Some("posts/1-20260102"), Some(updated_at)).unwrap_or_else(|| Response::text(200, "post")));
        routes.get("/posts/:id", show);
        routes.patch("/posts/:id", show);
        routes.get("/stale/:id", move |c: &mut Ctx| if c.is_stale(Some("posts/1-20260102"), None) { Ok(Response::text(200, "post")) } else { c.head(304) });
        let app = Arc::new(app("test", routes));

        let first = call(&app, "GET", "/posts/1", &[], "");
        let etag = header(&first, "etag").unwrap().to_string();
        assert!(etag.starts_with("W/\"") && etag.len() == 36);
        assert_eq!(header(&first, "last-modified"), Some("Fri, 02 Jan 2026 03:04:05 GMT"));
        let cached = call(&app, "HEAD", "/posts/1", &[("if-none-match", &etag)], "");
        assert_eq!((cached.status, header(&cached, "etag")), (304, Some(etag.as_str())));
        assert_eq!((header(&cached, "content-type"), cached.body.len()), (None, 0));
        let headed = call(&app, "GET", "/stale/1", &[("if-none-match", &etag)], "");
        assert_eq!((headed.status, header(&headed, "content-type"), header(&headed, "etag")), (304, None, Some(etag.as_str())));
        assert_eq!(call(&app, "GET", "/posts/1", &[("if-modified-since", "Sat, 03 Jan 2026 00:00:00 GMT")], "").status, 304);
        assert_eq!(call(&app, "GET", "/posts/1", &[("if-modified-since", "Thu, 01 Jan 2026 00:00:00 GMT")], "").status, 200);
        assert_eq!(call(&app, "GET", "/posts/1", &[("if-none-match", "W/\"other\"")], "").status, 200);
        assert_eq!(call(&app, "PATCH", "/posts/1", &[("if-none-match", &etag)], "").status, 200);
    }

    #[test]
    fn http_cache_control_helpers_set_expected_headers() {
        let mut routes = Routes::new();
        routes.get("/public", |c: &mut Ctx| {
            c.expires_in(
                Duration::from_secs(300),
                crate::CacheControl::public()
                    .s_maxage(Duration::from_secs(600))
                    .must_revalidate(true)
                    .stale_while_revalidate(Duration::from_secs(60))
                    .stale_if_error(Duration::from_secs(3600)),
            );
            Ok(Response::text(200, "public"))
        });
        routes.get("/now", |c: &mut Ctx| {
            c.expires_now();
            Ok(Response::text(200, "fresh"))
        });
        routes.get("/now_422", |c: &mut Ctx| {
            c.expires_now();
            Ok(Response::text(422, "invalid"))
        });
        routes.get("/no_store_302", |c: &mut Ctx| {
            c.expires_in(Duration::from_secs(60), crate::CacheControl::NoStore);
            c.redirect_to("/now")
        });
        routes.get("/forever", |c: &mut Ctx| {
            c.http_cache_forever(true);
            Ok(Response::text(200, "immutable"))
        });
        routes.get("/combined", |c: &mut Ctx| {
            c.expires_in_public(Duration::from_secs(120));
            Ok(c.fresh_when(Some("combined/v1"), None).unwrap_or_else(|| Response::text(200, "body")))
        });

        let app = Arc::new(app("test", routes));
        let pub_resp = call(&app, "GET", "/public", &[], "");
        assert_eq!(
            header(&pub_resp, "cache-control"),
            Some("max-age=300, public, s-maxage=600, must-revalidate, stale-while-revalidate=60, stale-if-error=3600")
        );
        let now_resp = call(&app, "GET", "/now", &[], "");
        assert_eq!(header(&now_resp, "cache-control"), Some("no-cache"));
        let now_422 = call(&app, "GET", "/now_422", &[], "");
        assert_eq!(header(&now_422, "cache-control"), Some("no-cache"));
        let no_store_302 = call(&app, "GET", "/no_store_302", &[], "");
        assert_eq!(header(&no_store_302, "cache-control"), Some("no-store"));
        let forever_resp = call(&app, "GET", "/forever", &[], "");
        assert_eq!(header(&forever_resp, "cache-control"), Some("max-age=3155695200, public, immutable"));

        let first = call(&app, "GET", "/combined", &[], "");
        let etag = header(&first, "etag").unwrap().to_string();
        assert_eq!(header(&first, "cache-control"), Some("max-age=120, public"));
        let not_modified = call(&app, "GET", "/combined", &[("if-none-match", &etag)], "");
        assert_eq!(not_modified.status, 304);
        assert_eq!(header(&not_modified, "cache-control"), Some("max-age=120, public"));

        // Controller fragment helpers (`fragment_cache_key`, `write_fragment`, `read_fragment`, `fragment_exist`, `expire_fragment`).
        let _guard = CABLE_TEST_LOCK.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let prev = crate::cache::store();
        crate::cache::install_store(crate::cache::MemoryStore::new());
        let mut frag_routes = Routes::new();
        frag_routes.get("/frag", |c: &mut Ctx| {
            c.fragment_cache_key("v1");
            assert_eq!(c.combined_fragment_cache_key("sidebar"), "views/v1/sidebar");
            assert!(!c.fragment_exist("sidebar")?);
            c.write_fragment("sidebar", "<aside>nav</aside>")?;
            assert!(c.fragment_exist("sidebar")?);
            let hit = c.read_fragment("sidebar")?.unwrap();
            assert!(c.expire_fragment("sidebar")?);
            assert!(!c.fragment_exist("sidebar")?);
            Ok(Response::html(200, hit))
        });
        let frag_app = Arc::new(self::app("test", frag_routes));
        let frag_resp = call(&frag_app, "GET", "/frag", &[], "");
        assert_eq!((frag_resp.status, body(&frag_resp)), (200, "<aside>nav</aside>".into()));
        crate::cache::install_store(prev);
    }

    #[test]
    fn rescue_from_turns_a_controller_error_into_a_response() {
        struct NotesController;
        impl crate::Controller for NotesController {
            fn show(c: &mut Ctx) -> crate::Result<Response> {
                match c.params().get("id") {
                    Some("1") => Err(Error::RecordNotFound("Couldn't find Note".into())),
                    _ => Err(Error::Other("boom".into())),
                }
            }
            fn rescue_from(_c: &mut Ctx, error: Error) -> crate::Result<Response> {
                match error {
                    Error::RecordNotFound(_) => Ok(Response::html(404, "<p>No such note</p>")),
                    error => Err(error),
                }
            }
        }
        let mut routes = Routes::new();
        routes.resources_only::<NotesController>("notes", &["show"]);
        let app = Arc::new(app("production", routes));
        let missing = call(&app, "GET", "/notes/1", &[], "");
        assert_eq!((missing.status, body(&missing)), (404, "<p>No such note</p>".into()));
        assert_eq!(call(&app, "GET", "/notes/2", &[], "").status, 500);
    }

    #[test]
    fn invalid_response_headers_become_a_500() {
        let app = app("development", routes());
        let bad = Response::new(302, "text/plain", vec![]).header("location", "/x\r\nSet-Cookie: a=b");
        let resp = to_axum(&app, bad);
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);

        let ok = to_axum(&app, Response::html(201, "<p>hi</p>"));
        assert_eq!(ok.status(), StatusCode::CREATED);
        assert_eq!(ok.headers()["content-type"], "text/html; charset=utf-8");
    }

    #[test]
    fn streaming_response_delivers_chunks_through_to_axum() {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let app = app("test", routes());
        let streamed = Response::stream(200, "application/octet-stream", |send| {
            send(b"chunk-1-".to_vec())?;
            send(b"chunk-2".to_vec())
        });
        assert!(streamed.is_streaming());
        let axum_resp = rt.block_on(async { to_axum(&app, streamed) });
        assert_eq!(axum_resp.status(), StatusCode::OK);
        let bytes = rt.block_on(axum::body::to_bytes(axum_resp.into_body(), 1024)).unwrap();
        assert_eq!(bytes.as_ref(), b"chunk-1-chunk-2");
    }

    #[test]
    fn request_runtime_reuses_worker_threads_across_requests() {
        assert_eq!(REQUEST_THREAD_KEEP_ALIVE, Duration::from_secs(300));
        let runtime = build_request_runtime(1);
        let first = runtime.block_on(runtime.spawn_blocking(|| std::thread::current().id())).unwrap();
        let second = runtime.block_on(runtime.spawn_blocking(|| std::thread::current().id())).unwrap();
        assert_eq!(first, second);
    }

    /// Serializes lib unit tests that mutate or read the process-global cable server.
    pub(crate) static CABLE_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn cable_mount_is_opt_in_and_respects_force_ssl() {
        let _guard = CABLE_TEST_LOCK.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let addr: SocketAddr = "127.0.0.1:4000".parse().unwrap();

        // 1. An app that never opted into `.cable(...)` leaves mount_path unset so
        //    normal routes at `/cable` still work.
        let mut custom_routes = Routes::new();
        custom_routes.get("/cable", |_c: &mut Ctx| Ok(Response::text(200, "custom-route")));
        let app_no_cable = Application::new("no_cable");
        app_no_cable.install_registries(Path::new("."), "test", true);
        assert_eq!(crate::cable::server().config().mount_path, None);

        let state_no_cable = Arc::new(app("test", custom_routes));
        let req = axum::http::Request::builder().method("GET").uri("/cable").body(axum::body::Body::empty()).unwrap();
        let resp = rt.block_on(handle(State(state_no_cable), ConnectInfo(addr), req));
        assert_eq!(resp.status(), StatusCode::OK);

        // 2. When cable IS mounted and `force_ssl` is enabled, plain HTTP `/cable`
        //    redirects to HTTPS while the health check path remains 200 OK.
        let mut cable = crate::cable::Cable::new();
        cable.mount_path(Some("/cable")).health_check_path("/cable/health");
        crate::cable::install_server(cable.build());

        let ssl_state = Arc::new(AppState { force_ssl: true, default_host: "example.com".into(), ..app("production", routes()) });
        let req_ws = axum::http::Request::builder()
            .method("GET")
            .uri("/cable")
            .header("host", "example.com")
            .header("upgrade", "websocket")
            .header("connection", "Upgrade")
            .body(axum::body::Body::empty())
            .unwrap();
        let resp_ws = rt.block_on(handle(State(ssl_state.clone()), ConnectInfo(addr), req_ws));
        assert_eq!(resp_ws.status(), StatusCode::MOVED_PERMANENTLY);
        assert_eq!(resp_ws.headers()["location"], "https://example.com/cable");

        let req_health =
            axum::http::Request::builder().method("GET").uri("/cable/health").header("host", "example.com").body(axum::body::Body::empty()).unwrap();
        let resp_health = rt.block_on(handle(State(ssl_state), ConnectInfo(addr), req_health));
        assert_eq!(resp_health.status(), StatusCode::OK);

        // Restore the default `/cable` server so later lib tests observe default config.
        crate::cable::install_server(crate::cable::Cable::new().build());
    }

    #[test]
    fn lazy_cookie_keys_use_real_secret_and_minimal_uses_random_keys() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("tmp")).unwrap();
        std::fs::write(dir.path().join("tmp/local_secret.txt"), "real-local-secret\n").unwrap();

        let unserved = AppState {
            root: dir.path().to_path_buf(),
            env: "development".into(),
            cookie_keys: OnceLock::new(),
            token_key: OnceLock::new(),
            turbo_stream_key: OnceLock::new(),
            secret_base: OnceLock::new(),
            ..app("development", routes())
        };
        let (expected_enc, expected_sign) = cookie_keys(b"real-local-secret");
        let (empty_enc, empty_sign) = cookie_keys(b"");
        assert_eq!(unserved.cookie_encryption_key(), expected_enc);
        assert_eq!(unserved.cookie_signing_key(), expected_sign);
        assert_ne!(unserved.cookie_encryption_key(), empty_enc);
        assert_ne!(unserved.cookie_signing_key(), empty_sign);

        let m1 = AppState::minimal();
        let m2 = AppState::minimal();
        let (_, hardcoded_sign) = cookie_keys(b"test-secret");
        assert_ne!(m1.cookie_signing_key(), hardcoded_sign);
        assert_ne!(m1.cookie_signing_key(), m2.cookie_signing_key());
    }
}
