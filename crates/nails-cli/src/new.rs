//! `nails new APP_PATH`

use std::path::PathBuf;
use std::process::Command;

use crate::templates::app as t;
use crate::{cable_crate_path, cache_crate_path, create_file, framework_path, queue_crate_path, storage_crate_path};

/// The databases `nails new -d` accepts.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Database {
    Sqlite,
    Postgres,
}

/// The Action Cable adapters `nails new --cable` accepts.
#[derive(Clone, Copy, Debug, PartialEq)]
enum CableAdapter {
    SolidCable,
    Postgres,
    Redis,
}

/// The Cache adapters `nails new --cache` accepts.
#[derive(Clone, Copy, Debug, PartialEq)]
enum CacheAdapter {
    SolidCache,
    Redis,
    MemCache,
}

const NEW_USAGE: &str = "Usage: nails new APP_PATH [--api] [-d sqlite3|postgresql] [--cable solid_cable|postgresql|redis] [--cache solid_cache|redis|memcache]";

/// Splits `nails new` arguments into the app path, database, cable adapter, and cache adapter.
fn parse(args: &[String]) -> Result<(String, Database, CableAdapter, CacheAdapter), String> {
    let mut path = None;
    let mut database = "sqlite3".to_string();
    let mut cable = "solid_cable".to_string();
    let mut cache = "solid_cache".to_string();
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg == "-d" || arg == "--database" {
            database.clone_from(iter.next().ok_or(NEW_USAGE)?);
        } else if let Some(value) = arg.strip_prefix("--database=") {
            database = value.to_string();
        } else if arg == "--cable" {
            cable.clone_from(iter.next().ok_or(NEW_USAGE)?);
        } else if let Some(value) = arg.strip_prefix("--cable=") {
            cable = value.to_string();
        } else if arg == "--cache" {
            cache.clone_from(iter.next().ok_or(NEW_USAGE)?);
        } else if let Some(value) = arg.strip_prefix("--cache=") {
            cache = value.to_string();
        } else if !arg.starts_with('-') && path.is_none() {
            path = Some(arg.clone());
        }
    }
    let path = path.ok_or(NEW_USAGE)?;
    let database = match database.as_str() {
        "sqlite3" | "sqlite" => Database::Sqlite,
        "postgresql" | "postgres" => Database::Postgres,
        other => return Err(format!("Invalid value for --database option. Supported for preconfiguration are: sqlite3, postgresql (got {other:?}).")),
    };
    let cable = match cable.as_str() {
        "solid_cable" | "solid" => CableAdapter::SolidCable,
        "postgresql" | "postgres" => CableAdapter::Postgres,
        "redis" => CableAdapter::Redis,
        other => return Err(format!("Invalid value for --cable option. Supported are: solid_cable, postgresql, redis (got {other:?}).")),
    };
    let cache = match cache.as_str() {
        "solid_cache" | "solid" => CacheAdapter::SolidCache,
        "redis" | "redis_cache_store" => CacheAdapter::Redis,
        "memcache" | "memcached" | "mem_cache_store" => CacheAdapter::MemCache,
        other => return Err(format!("Invalid value for --cache option. Supported are: solid_cache, redis, memcache (got {other:?}).")),
    };
    Ok((path, database, cable, cache))
}

/// `config/database.yml`, as `rails new` writes it for each adapter.
fn database_yml(name: &str, database: Database) -> String {
    match database {
        Database::Sqlite => crate::templates::app::DATABASE_YML_SQLITE.to_string(),
        Database::Postgres => crate::templates::app::DATABASE_YML_POSTGRES.replace("__APP__", name),
    }
}

fn cable_yml(name: &str, cable: CableAdapter) -> String {
    match cable {
        CableAdapter::SolidCable => crate::templates::app::CABLE_YML.to_string(),
        CableAdapter::Postgres => crate::templates::app::CABLE_YML_POSTGRES.to_string(),
        CableAdapter::Redis => crate::templates::app::CABLE_YML_REDIS.replace("__APP__", name),
    }
}

fn cache_yml(name: &str, cache: CacheAdapter) -> String {
    match cache {
        CacheAdapter::SolidCache => crate::templates::app::CACHE_YML.replace("__APP__", name),
        CacheAdapter::Redis => crate::templates::app::CACHE_YML_REDIS.replace("__APP__", name),
        CacheAdapter::MemCache => crate::templates::app::CACHE_YML_MEMCACHE.replace("__APP__", name),
    }
}

pub fn run(args: &[String]) -> Result<(), String> {
    let (path, database, cable, cache) = parse(args)?;
    let path = path.as_str();
    let root = PathBuf::from(path);
    if root.join("Cargo.toml").exists() {
        return Err(format!(
            "Can't initialize a new Nails application within the directory of another, please change to a non-Nails directory first.\n({path} already has a Cargo.toml)"
        ));
    }
    let dir = root.file_name().and_then(|n| n.to_str()).ok_or("invalid app path")?;
    let name: String = dir.chars().map(|c| if c.is_ascii_alphanumeric() { c.to_ascii_lowercase() } else { '_' }).collect();
    let title = cruet::to_class_case(&name);
    let nails = framework_path();
    let nails_queue = queue_crate_path();
    let nails_cable = cable_crate_path();
    let nails_cache = cache_crate_path();
    let nails_storage = storage_crate_path();
    let api = args.iter().any(|a| a == "--api");

    let fill = |s: &str| {
        s.replace("__APP__", &name)
            .replace("__TITLE__", &title)
            .replace("__NAILS_PATH__", &nails.display().to_string())
            .replace("__NAILS_QUEUE_PATH__", &nails_queue.display().to_string())
            .replace("__NAILS_CABLE_PATH__", &nails_cable.display().to_string())
            .replace("__NAILS_CACHE_PATH__", &nails_cache.display().to_string())
            .replace("__NAILS_STORAGE_PATH__", &nails_storage.display().to_string())
            .replace("__VERSION__", crate::VERSION)
    };

    let files: &[(&str, &str)] = &[
        ("Cargo.toml", t::CARGO_TOML),
        ("README.md", t::README),
        (".gitignore", t::GITIGNORE),
        ("src/main.rs", t::MAIN_RS),
        ("src/lib.rs", t::LIB_RS),
        ("test/main.rs", t::TEST_MAIN),
        ("test/test_helper.rs", t::TEST_HELPER),
        ("test/models/mod.rs", t::TEST_MODELS_MOD),
        ("test/controllers/mod.rs", t::TEST_CONTROLLERS_MOD),
        ("test/channels/mod.rs", t::TEST_CHANNELS_MOD),
        ("test/jobs/mod.rs", t::TEST_JOBS_MOD),
        ("test/fixtures/.keep", ""),
        ("test/fixtures/files/.keep", ""),
        ("app/mod.rs", t::APP_MOD),
        ("app/channels/mod.rs", t::CHANNELS_MOD),
        ("app/controllers/mod.rs", t::CONTROLLERS_MOD),
        ("app/models/mod.rs", t::MODELS_MOD),
        ("app/jobs/mod.rs", t::JOBS_MOD),
        ("app/mailers/mod.rs", t::MAILERS_MOD),
        ("app/views/layouts/mailer.html.jinja", t::MAILER_LAYOUT_HTML),
        ("app/views/layouts/mailer.text.jinja", t::MAILER_LAYOUT_TEXT),
        ("app/views/layouts/application.html.jinja", t::LAYOUT),
        ("config/locales/en.yml", t::EN_YML),
        ("config/routes.rs", t::ROUTES),
        ("config/storage.yml", t::STORAGE_YML),
        ("db/migrate/mod.rs", t::MIGRATE_MOD),
        ("db/seeds.rs", t::SEEDS),
        ("public/assets/application.css", t::APPLICATION_CSS),
        ("public/assets/application.js", t::APPLICATION_JS),
        ("public/assets/activestorage.js", t::ACTIVESTORAGE_JS),
        ("public/assets/channels/index.js", t::CHANNELS_INDEX_JS),
        ("public/assets/channels/consumer.js", t::CHANNELS_CONSUMER_JS),
        ("public/robots.txt", t::ROBOTS),
        ("storage/.keep", ""),
        ("tmp/.keep", ""),
        ("log/.keep", ""),
    ];
    // API apps skip the layout and front-end assets, like `rails new --api`.
    let html_only = [
        "app/views/layouts/application.html.jinja",
        "public/assets/application.css",
        "public/assets/application.js",
        "public/assets/activestorage.js",
        "public/assets/channels/index.js",
        "public/assets/channels/consumer.js",
    ];
    let needs_pg = database == Database::Postgres || cable == CableAdapter::Postgres;
    let mut cable_features: Vec<&str> = Vec::new();
    if needs_pg {
        cable_features.push("\"postgres\"");
    }
    if cable == CableAdapter::Redis {
        cable_features.push("\"redis\"");
    }
    let mut cache_features: Vec<&str> = Vec::new();
    if needs_pg {
        cache_features.push("\"postgres\"");
    }
    if cache == CacheAdapter::Redis {
        cache_features.push("\"redis\"");
    }
    for (rel, contents) in files {
        if api && html_only.contains(rel) {
            continue;
        }
        let mut contents = contents.to_string();
        if *rel == "Cargo.toml" {
            if needs_pg {
                contents = contents.replace(
                    "nails = { package = \"nails-framework\", path = \"__NAILS_PATH__\" }",
                    "nails = { package = \"nails-framework\", path = \"__NAILS_PATH__\", features = [\"postgres\"] }",
                );
                contents = contents.replace(
                    "nails-storage = { package = \"nails-framework-storage\", path = \"__NAILS_STORAGE_PATH__\" }",
                    "nails-storage = { package = \"nails-framework-storage\", path = \"__NAILS_STORAGE_PATH__\", features = [\"postgres\"] }",
                );
            }
            if !cable_features.is_empty() {
                let feats = cable_features.join(", ");
                contents = contents.replace(
                    "nails-cable = { package = \"nails-framework-cable\", path = \"__NAILS_CABLE_PATH__\" }",
                    &format!("nails-cable = {{ package = \"nails-framework-cable\", path = \"__NAILS_CABLE_PATH__\", features = [{feats}] }}"),
                );
            }
            if !cache_features.is_empty() {
                let feats = cache_features.join(", ");
                contents = contents.replace(
                    "nails-cache = { package = \"nails-framework-cache\", path = \"__NAILS_CACHE_PATH__\" }",
                    &format!("nails-cache = {{ package = \"nails-framework-cache\", path = \"__NAILS_CACHE_PATH__\", features = [{feats}] }}"),
                );
            }
        } else if api && *rel == "src/lib.rs" {
            contents = contents.replace("        .seeds(seeds::run)\n", "        .seeds(seeds::run)\n        .api_only()\n");
        }
        create_file(&root, rel, &fill(&contents))?;
    }
    create_file(&root, "config/cable.yml", &cable_yml(&name, cable))?;
    create_file(&root, "config/cache.yml", &cache_yml(&name, cache))?;
    create_file(&root, "config/database.yml", &database_yml(&name, database))?;
    for (code, message) in [
        ("400", "The server cannot process the request due to a client error."),
        ("404", "The page you were looking for doesn't exist."),
        ("422", "The change you wanted was rejected."),
        ("500", "We're sorry, but something went wrong."),
    ] {
        let page = fill(t::ERROR_PAGE).replace("__CODE__", code).replace("__MESSAGE__", message);
        create_file(&root, &format!("public/{code}.html"), &page)?;
    }

    crate::credentials::init(&root, None)?;

    if !root.join(".git").exists() {
        let ok = Command::new("git").args(["init", "-q"]).current_dir(&root).status().is_ok_and(|s| s.success());
        if ok {
            println!("         \x1b[1;32mrun\x1b[0m  git init from \".\"");
        }
    }
    let postgres_note = if database == Database::Postgres { "  # Postgres must be running; config/database.yml has the connection.\n" } else { "" };
    println!(
        "\nDone! Next:\n\n  cd {path}\n{postgres_note}  nails db:create\n  nails generate scaffold Post title:string body:text\n  nails db:migrate\n  nails server\n"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn parses_the_database_cable_and_cache_options() {
        assert_eq!(parse(&args(&["blog"])).unwrap(), ("blog".into(), Database::Sqlite, CableAdapter::SolidCable, CacheAdapter::SolidCache));
        assert_eq!(
            parse(&args(&["-d", "postgresql", "blog"])).unwrap(),
            ("blog".into(), Database::Postgres, CableAdapter::SolidCable, CacheAdapter::SolidCache)
        );
        assert_eq!(
            parse(&args(&["blog", "--database=postgresql", "--cable=redis", "--cache=memcache", "--api"])).unwrap(),
            ("blog".into(), Database::Postgres, CableAdapter::Redis, CacheAdapter::MemCache)
        );
        assert_eq!(
            parse(&args(&["blog", "--database", "sqlite3", "--cable", "postgresql", "--cache", "redis"])).unwrap(),
            ("blog".into(), Database::Sqlite, CableAdapter::Postgres, CacheAdapter::Redis)
        );
        assert!(parse(&args(&["blog", "-d", "mysql"])).is_err());
        assert!(parse(&args(&["blog", "--cable", "kafka"])).is_err());
        assert!(parse(&args(&["blog", "--cache", "dynamodb"])).is_err());
        assert!(parse(&args(&["-d", "postgresql"])).is_err());
    }

    #[test]
    fn database_yml_loads_for_each_environment() {
        let root = std::path::Path::new("/app");
        let sqlite = database_yml("blog", Database::Sqlite);
        for env in ["development", "test", "production"] {
            assert_eq!(nails::db::Config::from_yaml(root, &sqlite, env).unwrap(), nails::db::Config::Sqlite(root.join(format!("storage/{env}.sqlite3"))));
        }
        let postgres = database_yml("blog", Database::Postgres);
        for env in ["development", "test"] {
            let config = nails::db::Config::from_yaml(root, &postgres, env).unwrap();
            assert_eq!(config, nails::db::Config::Postgres(format!("dbname='blog_{env}' host='localhost'")));
        }
    }

    #[test]
    fn cable_yml_templates_load_and_construct_redis_adapter() {
        let root = std::path::Path::new("/app");
        for adapter in [CableAdapter::SolidCable, CableAdapter::Postgres, CableAdapter::Redis] {
            let yml = cable_yml("blog", adapter);
            assert!(!yml.contains("<%"), "cable.yml template must not contain unevaluated ERB: {yml}");
            for env in ["development", "test", "production"] {
                let parsed = nails_cable::CableEnvConfig::from_yaml(root, &yml, env).unwrap().expect("env config");
                if adapter == CableAdapter::Redis && env == "production" {
                    assert_eq!(parsed.adapter, "redis");
                    assert_eq!(parsed.channel_prefix.as_deref(), Some("blog_production"));
                    nails_cable::RedisAdapter::new(parsed.redis).expect("valid RedisAdapter config");
                }
            }
        }
    }
    #[test]
    fn cache_yml_templates_load_and_construct_stores() {
        let root = std::path::Path::new("/app");
        for adapter in [CacheAdapter::SolidCache, CacheAdapter::Redis, CacheAdapter::MemCache] {
            let yml = cache_yml("blog", adapter);
            assert!(!yml.contains("<%"));
            for env in ["development", "test", "production"] {
                let parsed = nails_cache::CacheEnvConfig::from_yaml(root, &yml, env).unwrap().expect("env config");
                if env == "development" {
                    assert_eq!(parsed.adapter, "memory_store");
                    continue;
                }
                if env == "test" {
                    assert_eq!(parsed.adapter, "null_store");
                    continue;
                }
                match adapter {
                    CacheAdapter::SolidCache => {
                        assert_eq!(parsed.adapter, "solid_cache");
                        assert_eq!(parsed.solid_cache.max_size, Some(256 * 1024 * 1024));
                    }
                    CacheAdapter::Redis => {
                        assert_eq!(parsed.adapter, "redis");
                        nails_cache::RedisCacheStore::new(parsed.redis).expect("valid RedisCacheStore config");
                    }
                    CacheAdapter::MemCache => {
                        assert_eq!(parsed.adapter, "memcache");
                        nails_cache::MemCacheStore::new(parsed.memcache).expect("valid MemCacheStore config");
                    }
                }
            }
        }
    }

    #[test]
    fn storage_yml_template_loads_test_and_local_services() {
        let root = std::path::Path::new("/app");
        let parsed = nails_storage::parse_storage_yaml(t::STORAGE_YML, root).unwrap();
        assert_eq!(parsed["test"].service, "Disk");
        assert_eq!(parsed["local"].service, "Disk");
    }
}
