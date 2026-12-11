//! Schema management and thread-local connection handling for `solid_cache_entries`
//! (SQLite and PostgreSQL, supporting shared primary DB, single dedicated DB,
//! and multi-database sharding).

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use nails::db::{Config as DbConfig, Connection, Dialect, ToValue};
use nails::error::Result;
use nails::record::with_connection;

thread_local! {
    static DEDICATED_CONNS: RefCell<HashMap<String, Rc<Connection>>> = RefCell::new(HashMap::new());
    static READY_DBS: RefCell<HashSet<String>> = RefCell::new(HashSet::new());
}

fn db_key(db: Option<&DbConfig>) -> String {
    match db {
        None => "__primary__".to_string(),
        Some(DbConfig::Sqlite(p)) => format!("sqlite:{}", p.display()),
        Some(DbConfig::Postgres(c)) => format!("postgres:{c}"),
    }
}

/// Executes `f` against either a dedicated cache shard database or Nails'
/// primary thread-local database connection (`nails::record::with_connection`).
pub fn with_cache_connection<T>(db: Option<&DbConfig>, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    // Bypass Active Record's per-request SQL query cache without dirtying it so
    // Solid Cache writes on the primary DB do not wipe cached application queries.
    nails::record::uncached_with_dirties(false, || {
        let Some(cfg) = db else {
            return with_connection(f);
        };

        let key = db_key(Some(cfg));
        let conn = DEDICATED_CONNS.with(|cell| -> Result<Rc<Connection>> {
            let mut map = cell.borrow_mut();
            if let Some(existing) = map.get(&key)
                && (existing.transaction_depth() > 0 || !existing.is_closed())
            {
                return Ok(existing.clone());
            }
            let fresh = Rc::new(Connection::open(cfg)?);
            map.insert(key, fresh.clone());
            Ok(fresh)
        })?;

        f(&conn)
    })
}

/// Ensures `solid_cache_entries` and its three Solid Cache indexes exist.
/// Checks catalog metadata first so steady-state threads never issue DDL or
/// acquire Postgres schema locks, and caches readiness per-thread outside
/// transactions.
pub fn ensure_table(db: Option<&DbConfig>) -> Result<()> {
    let key = db_key(db);
    if READY_DBS.with(|s| s.borrow().contains(&key)) {
        return Ok(());
    }

    let in_tx = with_cache_connection(db, |c| {
        if !c.table_exists("solid_cache_entries")? {
            let ddl = match c.dialect() {
                Dialect::Sqlite => {
                    "CREATE TABLE IF NOT EXISTS solid_cache_entries (
                        id INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL,
                        key BLOB NOT NULL,
                        value BLOB NOT NULL,
                        created_at datetime(6) NOT NULL,
                        key_hash INTEGER NOT NULL,
                        byte_size INTEGER NOT NULL
                    );"
                }
                Dialect::Postgres => {
                    "CREATE TABLE IF NOT EXISTS solid_cache_entries (
                        id bigserial PRIMARY KEY,
                        key bytea NOT NULL,
                        value bytea NOT NULL,
                        created_at timestamp(6) NOT NULL,
                        key_hash bigint NOT NULL,
                        byte_size integer NOT NULL
                    );"
                }
            };
            c.execute_batch(ddl)?;
        }

        let indexes = table_indexes(c, "solid_cache_entries")?;
        for (name, sql) in [
            ("index_solid_cache_entries_on_byte_size", "CREATE INDEX IF NOT EXISTS index_solid_cache_entries_on_byte_size ON solid_cache_entries (byte_size)"),
            (
                "index_solid_cache_entries_on_key_hash_and_byte_size",
                "CREATE INDEX IF NOT EXISTS index_solid_cache_entries_on_key_hash_and_byte_size ON solid_cache_entries (key_hash, byte_size)",
            ),
            (
                "index_solid_cache_entries_on_key_hash",
                "CREATE UNIQUE INDEX IF NOT EXISTS index_solid_cache_entries_on_key_hash ON solid_cache_entries (key_hash)",
            ),
        ] {
            if !indexes.iter().any(|existing| existing == name) {
                c.execute(sql, &[])?;
            }
        }

        Ok(c.transaction_depth() > 0)
    })?;

    if !in_tx {
        READY_DBS.with(|s| {
            s.borrow_mut().insert(key);
        });
    }
    Ok(())
}

/// Clears this thread's cached schema-readiness & dedicated connection state (for tests).
pub fn reset_thread_cache() {
    READY_DBS.with(|s| s.borrow_mut().clear());
    DEDICATED_CONNS.with(|m| m.borrow_mut().clear());
}

fn table_indexes(c: &Connection, table: &str) -> Result<Vec<String>> {
    match c.dialect() {
        Dialect::Sqlite => {
            c.query("SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = ?", &[table.to_value()])?.iter().map(|r| r.get_index(0)).collect()
        }
        Dialect::Postgres => c
            .query("SELECT indexname FROM pg_indexes WHERE schemaname = current_schema() AND tablename = ?", &[table.to_value()])?
            .iter()
            .map(|r| r.get_index(0))
            .collect(),
    }
}
