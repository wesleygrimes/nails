//! Validate a generated app's database settings before the end-to-end test creates any databases.
use std::{env, fs, path::Path};

use nails::db::Config;
use serde_yaml::Value;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [app, adapter] = args.as_slice() else { return Err("expected APP_DIRECTORY ADAPTER".into()) };
    let root = Path::new(app);
    let name = root.file_name().and_then(|v| v.to_str()).ok_or("expected an app directory")?;

    for section in ["development", "test"] {
        let config = Config::load_file(root, section)?;
        match (&config, adapter.as_str()) {
            (Config::Sqlite(_), "sqlite3") => {}
            (Config::Postgres(_), "postgresql") => assert_eq!(config.name(), format!("{name}_{section}"), "generated {section} database"),
            _ => return Err(format!("expected {adapter} in generated {section} config").into()),
        }
    }

    if adapter == "postgresql" {
        let path = root.join("config/database.yml");
        let mut yaml: Value = serde_yaml::from_str(&fs::read_to_string(&path)?)?;
        yaml.apply_merge()?;
        for (key, var) in [("port", "PGPORT"), ("username", "PGUSER"), ("password", "PGPASSWORD")] {
            if let Some(value) = env::var(var).ok().filter(|v| !v.is_empty()) {
                for section in ["development", "test"] {
                    yaml[section][key] = Value::String(value.clone());
                }
            }
        }
        fs::write(path, serde_yaml::to_string(&yaml)?)?;
    }
    Ok(())
}
