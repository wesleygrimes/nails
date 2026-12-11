//! The `nails` command: `nails new`, `nails generate`, and everything else
//! forwarded to the app binary (`cargo run -- <command>`), like `bin/rails`.

mod credentials;
mod dev;
mod generate;
mod new;
mod runner;
mod templates;

use std::path::{Path, PathBuf};
use std::process::{Command, exit};

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

const USAGE: &str = "Usage:
  nails new APP_PATH [--api] [-d DATABASE] [--cable ADAPTER] [--cache ADAPTER]
                                             Create a new Nails application

Inside an application:
  nails generate GENERATOR [args] (g)        scaffold, model, controller, migration,
                                             job NAME [--queue QUEUE], channel NAME [action ...],
                                             mailer, mailbox NAME, action_mailbox:install
  nails server [-p PORT] [-b IP]   (s)       Start the server (rebuilds on change in development;
                                             --no-reload to skip)
  nails console                    (c)       Evaluate Rust expressions against the app
  nails runner 'CODE' | script/X.rs  (r)     Run code or a script with the app booted
  nails dbconsole                  (db)      Open psql or sqlite3 on the database
  nails credentials:edit [-e ENV]            Edit encrypted credentials in $EDITOR
  nails credentials:show [-e ENV]            Print the decrypted credentials
  nails db:migrate                           Run pending migrations
  nails db:rollback [STEP=n]                 Revert the last migration(s)
  nails db:migrate:status                    Show migration status
  nails db:seed | db:prepare | db:drop       Seed, set up, or drop the database
  nails routes                               List all routes
  nails jobs [--queues a,b] [--threads N]    Run a background job worker
  nails jobs:status | jobs:work_off          Show queue counts / run due jobs once
  nails jobs:clear                           Delete finished jobs older than a day
  nails cable:status | cable:trim            Show Solid Cable counts / trim expired messages
  nails dev:cache                            Toggle development caching (tmp/caching-dev.txt)
  nails cache:status | cache:expire          Show cache stats / expire Solid Cache entries
  nails cache:clear                          Clear the cache store (all namespaces, except namespaced Redis)
  nails active_storage:install               Generate Active Storage tables migration
  nails storage:status                       Show Active Storage service and table counts
  nails action_mailbox:ingress:exim|postfix|qmail
                                             Relay inbound RFC 822 mail from stdin to Relay ingress
  nails test                                 Run the test suite (except system tests)
  nails test:system                          Run the system tests in test/system (headless Chrome)
  nails version (-v)                         Show the Nails version";

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(command) = args.first() else {
        println!("{USAGE}");
        return;
    };
    let rest = &args[1..];
    let result = match command.as_str() {
        "new" => new::run(rest),
        "generate" | "g" => app_root().and_then(|root| generate::run(&root, rest)),
        "version" | "-v" | "--version" => {
            println!("Nails {VERSION}");
            Ok(())
        }
        "help" | "-h" | "--help" => {
            println!("{USAGE}");
            Ok(())
        }
        "test" | "t" => app_root().map(|root| cargo(&root, &["test", "--test", "test"], rest)),
        "test:system" => app_root().and_then(|root| {
            if !root.join("test/system/main.rs").exists() {
                return Err("No system tests yet. Create one with `nails g system_test NAME`.".into());
            }
            cargo(&root, &["test", "--test", "system"], rest);
            Ok(())
        }),
        "server" | "s" => app_root().and_then(|root| {
            let production = std::env::var("NAILS_ENV").is_ok_and(|e| e != "development");
            if production || rest.iter().any(|a| a == "--no-reload") {
                let args: Vec<String> = args.iter().filter(|a| *a != "--no-reload").cloned().collect();
                cargo(&root, &["run", "--quiet", "--"], &args);
            }
            dev::server(&root, &args)
        }),
        "credentials:edit" => app_root().and_then(|root| credentials::edit(&root, rest)),
        "credentials:show" => app_root().and_then(|root| credentials::show(&root, rest)),
        "dev:cache" => app_root().and_then(|root| toggle_dev_cache(&root)),
        "console" | "c" => app_root().and_then(|root| runner::console(&root)),
        "runner" | "r" => app_root().and_then(|root| runner::runner(&root, rest)),
        "dbconsole" | "db" => app_root().and_then(|root| runner::dbconsole(&root)),
        "routes" | "jobs" => app_root().map(|root| cargo(&root, &["run", "--quiet", "--"], &args)),
        c if c.starts_with("db:")
            || c.starts_with("jobs:")
            || c.starts_with("cable:")
            || c.starts_with("cache:")
            || c.starts_with("active_storage:")
            || c.starts_with("storage:")
            || c.starts_with("action_mailbox:") =>
        {
            app_root().map(|root| cargo(&root, &["run", "--quiet", "--"], &args))
        }
        other => Err(format!("Unrecognized command \"{other}\"\n\n{USAGE}")),
    };
    if let Err(e) = result {
        eprintln!("{e}");
        exit(1);
    }
}

/// `bin/rails dev:cache`: toggles `tmp/caching-dev.txt` to enable or disable caching in development.
fn toggle_dev_cache(root: &Path) -> Result<(), String> {
    let marker = root.join("tmp/caching-dev.txt");
    if marker.exists() {
        std::fs::remove_file(&marker).map_err(|e| format!("Could not remove {}: {e}", marker.display()))?;
        println!("Development mode is no longer being cached.");
    } else {
        let tmp_dir = root.join("tmp");
        std::fs::create_dir_all(&tmp_dir).map_err(|e| format!("Could not create {}: {e}", tmp_dir.display()))?;
        std::fs::write(&marker, "").map_err(|e| format!("Could not create {}: {e}", marker.display()))?;
        println!("Development mode is now being cached.");
    }
    Ok(())
}

/// Walks up from the current directory to the app root (has `config/routes.rs`).
fn app_root() -> Result<PathBuf, String> {
    let mut dir = std::env::current_dir().map_err(|e| e.to_string())?;
    loop {
        if dir.join("config/routes.rs").exists() && dir.join("Cargo.toml").exists() {
            return Ok(dir);
        }
        if !dir.pop() {
            return Err("Not inside a Nails application. Run `nails new APP_PATH` to create one.".into());
        }
    }
}

/// Runs cargo in the app and exits with its status.
fn cargo(root: &Path, cargo_args: &[&str], app_args: &[String]) {
    let status = Command::new("cargo").args(cargo_args).args(app_args).current_dir(root).status().unwrap_or_else(|e| {
        eprintln!("Could not run cargo: {e}");
        exit(1)
    });
    exit(status.code().unwrap_or(1));
}

/// The app's crate name, from Cargo.toml.
pub fn package_name(root: &Path) -> Result<String, String> {
    let cargo = std::fs::read_to_string(root.join("Cargo.toml")).map_err(|e| e.to_string())?;
    cargo.lines().find_map(|l| l.strip_prefix("name = ").map(|v| v.trim_matches('"').replace('-', "_"))).ok_or_else(|| "Cargo.toml has no package name".into())
}

/// Where the `nails` crate lives, for the generated app's Cargo.toml.
pub fn framework_path() -> PathBuf {
    std::env::var("NAILS_PATH").map_or_else(|_| Path::new(env!("CARGO_MANIFEST_DIR")).join("../nails").canonicalize().expect("nails crate path"), PathBuf::from)
}

/// Where the `nails-queue` crate lives, for the generated app's Cargo.toml.
pub fn queue_crate_path() -> PathBuf {
    std::env::var("NAILS_QUEUE_PATH").map_or_else(
        |_| {
            let sibling = framework_path().parent().map(|p| p.join("nails-queue"));
            if let Some(p) = sibling
                && p.exists()
            {
                return p;
            }
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../nails-queue").canonicalize().expect("nails-queue crate path")
        },
        PathBuf::from,
    )
}

/// Where the `nails-cable` crate lives, for the generated app's Cargo.toml.
pub fn cable_crate_path() -> PathBuf {
    std::env::var("NAILS_CABLE_PATH").map_or_else(
        |_| {
            let sibling = framework_path().parent().map(|p| p.join("nails-cable"));
            if let Some(p) = sibling
                && p.exists()
            {
                return p;
            }
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../nails-cable").canonicalize().expect("nails-cable crate path")
        },
        PathBuf::from,
    )
}

/// Where the `nails-cache` crate lives, for the generated app's Cargo.toml.
pub fn cache_crate_path() -> PathBuf {
    std::env::var("NAILS_CACHE_PATH").map_or_else(
        |_| {
            let sibling = framework_path().parent().map(|p| p.join("nails-cache"));
            if let Some(p) = sibling
                && p.exists()
            {
                return p;
            }
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../nails-cache").canonicalize().expect("nails-cache crate path")
        },
        PathBuf::from,
    )
}

/// Where the `nails-storage` crate lives, for the generated app's Cargo.toml.
pub fn storage_crate_path() -> PathBuf {
    std::env::var("NAILS_STORAGE_PATH").map_or_else(
        |_| {
            let sibling = framework_path().parent().map(|p| p.join("nails-storage"));
            if let Some(p) = sibling
                && p.exists()
            {
                return p;
            }
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../nails-storage").canonicalize().expect("nails-storage crate path")
        },
        PathBuf::from,
    )
}
/// Writes a file, printing Rails' `create` line. Never overwrites.
pub fn create_file(root: &Path, rel: &str, contents: &str) -> Result<(), String> {
    let path = root.join(rel);
    if path.exists() {
        println!("      \x1b[1;34midentical\x1b[0m  {rel}");
        return Ok(());
    }
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    }
    std::fs::write(&path, contents).map_err(|e| format!("{rel}: {e}"))?;
    println!("      \x1b[1;32mcreate\x1b[0m  {rel}");
    Ok(())
}

/// Appends a line to a file unless it is already there.
pub fn append_line(root: &Path, rel: &str, line: &str) -> Result<(), String> {
    let path = root.join(rel);
    let current = std::fs::read_to_string(&path).unwrap_or_default();
    if current.lines().any(|l| l.trim() == line.trim()) {
        return Ok(());
    }
    let sep = if current.is_empty() || current.ends_with('\n') { "" } else { "\n" };
    std::fs::write(&path, format!("{current}{sep}{line}\n")).map_err(|e| format!("{rel}: {e}"))
}
