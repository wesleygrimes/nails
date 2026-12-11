//! Schema management and thread-local connection handling for `solid_cable_messages`
//! (SQLite and PostgreSQL, supporting both shared primary DB and dedicated cable DB).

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

/// Executes `f` against either the configured dedicated cable database or Nails'
/// primary thread-local database connection (`nails::record::with_connection`).
pub(crate) fn with_cable_connection<T>(db: Option<&DbConfig>, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    // Solid Cable queries live pub/sub message state and must bypass the per-request
    // SQL query cache without dirtying cached application queries on the primary DB.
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

/// Ensures `solid_cable_messages` and its two indexes exist. Checks catalog
/// metadata first so steady-state threads never issue DDL or acquire Postgres
/// schema locks, and caches readiness per-thread outside transactions.
pub fn ensure_table(db: Option<&DbConfig>) -> Result<()> {
    let key = db_key(db);
    if READY_DBS.with(|s| s.borrow().contains(&key)) {
        return Ok(());
    }

    let in_tx = with_cable_connection(db, |c| {
        if !c.table_exists("solid_cable_messages")? {
            let ddl = match c.dialect() {
                Dialect::Sqlite => {
                    "CREATE TABLE IF NOT EXISTS solid_cable_messages (
                        id INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL,
                        channel BLOB NOT NULL,
                        payload BLOB NOT NULL,
                        created_at datetime(6) NOT NULL,
                        channel_hash INTEGER NOT NULL
                    );"
                }
                Dialect::Postgres => {
                    "CREATE TABLE IF NOT EXISTS solid_cable_messages (
                        id bigserial PRIMARY KEY,
                        channel bytea NOT NULL,
                        payload bytea NOT NULL,
                        created_at timestamp(6) NOT NULL,
                        channel_hash bigint NOT NULL
                    );"
                }
            };
            c.execute_batch(ddl)?;
        }

        let indexes = table_indexes(c, "solid_cable_messages")?;
        for (name, sql) in [
            (
                "index_solid_cable_messages_on_channel_hash",
                "CREATE INDEX IF NOT EXISTS index_solid_cable_messages_on_channel_hash ON solid_cable_messages (channel_hash)",
            ),
            (
                "index_solid_cable_messages_on_created_at",
                "CREATE INDEX IF NOT EXISTS index_solid_cable_messages_on_created_at ON solid_cable_messages (created_at)",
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
