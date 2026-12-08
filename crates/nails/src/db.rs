//! The database layer under `ActiveRecord`: Nails' own value, row and
//! connection types, so models, queries and app code don't depend on a
//! particular database driver.
//!
//! SQL is written with `?` placeholders. Each backend turns [`Value`]s into
//! its own parameter types and its rows back into [`Row`]s.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::thread::LocalKey;

use chrono::{NaiveDate, NaiveDateTime};
use rust_decimal::Decimal;

use crate::error::{Error, Result};

thread_local! {
    static QUERY_CACHE_DEPTH: Cell<usize> = const { Cell::new(0) };
    static QUERY_UNCACHED_DEPTH: Cell<usize> = const { Cell::new(0) };
    static LAST_QUERY_CACHED: Cell<bool> = const { Cell::new(false) };
}

pub(crate) fn query_cache_active() -> bool {
    QUERY_CACHE_DEPTH.get() > 0 && QUERY_UNCACHED_DEPTH.get() == 0
}

pub(crate) fn take_last_query_cached() -> bool {
    LAST_QUERY_CACHED.replace(false)
}

fn with_depth_guard<T>(counter: &'static LocalKey<Cell<usize>>, on_zero: Option<fn()>, f: impl FnOnce() -> T) -> T {
    counter.set(counter.get() + 1);
    struct Guard {
        counter: &'static LocalKey<Cell<usize>>,
        on_zero: Option<fn()>,
    }
    impl Drop for Guard {
        fn drop(&mut self) {
            let next = self.counter.get().saturating_sub(1);
            self.counter.set(next);
            if next == 0
                && let Some(cb) = self.on_zero
            {
                cb();
            }
        }
    }
    let _guard = Guard { counter, on_zero };
    f()
}

pub(crate) fn with_query_cache<T>(on_clear: fn(), f: impl FnOnce() -> T) -> T {
    with_depth_guard(&QUERY_CACHE_DEPTH, Some(on_clear), f)
}

pub(crate) fn with_uncached<T>(f: impl FnOnce() -> T) -> T {
    with_depth_guard(&QUERY_UNCACHED_DEPTH, None, f)
}

/// Wrapper around [`Value`] providing `Eq` + `Hash` (via `f64::to_bits`) for SQL query cache keys.
#[derive(Clone, Debug)]
struct HashValue(Value);

impl PartialEq for HashValue {
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (Value::Real(a), Value::Real(b)) => a.to_bits() == b.to_bits(),
            (a, b) => a == b,
        }
    }
}

impl Eq for HashValue {}

impl Hash for HashValue {
    fn hash<H: Hasher>(&self, state: &mut H) {
        std::mem::discriminant(&self.0).hash(state);
        match &self.0 {
            Value::Null => {}
            Value::Integer(n) => n.hash(state),
            Value::Real(f) => f.to_bits().hash(state),
            Value::Decimal(d) => d.hash(state),
            Value::Text(s) => s.hash(state),
            Value::Blob(b) => b.hash(state),
            Value::Bool(b) => b.hash(state),
            Value::DateTime(dt) => dt.hash(state),
            Value::Date(d) => d.hash(state),
        }
    }
}

type QueryCacheMap = HashMap<(String, Vec<HashValue>), Vec<Row>>;

fn is_cacheable_select(sql: &str) -> bool {
    let trimmed = sql.trim();
    if trimmed.contains(';') {
        return false;
    }
    let Some(prefix) = trimmed.get(..7) else {
        return false;
    };
    if !prefix[..6].eq_ignore_ascii_case("SELECT") || !prefix.as_bytes()[6].is_ascii_whitespace() {
        return false;
    }
    let upper = trimmed.to_ascii_uppercase();
    !upper.contains(" FOR UPDATE") && !upper.contains(" FOR SHARE") && !upper.contains("PG_ADVISORY_") && !upper.contains(" RETURNING ")
}

fn preserves_query_cache(batch_sql: &str) -> bool {
    let trimmed = batch_sql.trim();
    trimmed.eq_ignore_ascii_case("BEGIN")
        || trimmed.eq_ignore_ascii_case("BEGIN IMMEDIATE")
        || trimmed.eq_ignore_ascii_case("COMMIT")
        || trimmed.starts_with("SAVEPOINT ")
        || trimmed.starts_with("RELEASE SAVEPOINT ")
}

mod config;
#[cfg(feature = "postgres")]
mod postgres;

pub use config::Config;

/// One SQL value. Timestamps and booleans keep their type here, so a backend
/// with strict types can bind them as such.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Value {
    Null,
    Integer(i64),
    Real(f64),
    Decimal(Decimal),
    Text(String),
    Blob(Vec<u8>),
    Bool(bool),
    DateTime(NaiveDateTime),
    Date(NaiveDate),
}

/// Anything that can be bound as a query parameter: `where_("id = ?", &[&id])`.
pub trait ToValue {
    fn to_value(&self) -> Value;
}

/// Anything a column can be read into: model fields, `query_row` results.
pub trait FromValue: Sized {
    fn from_value(value: &Value) -> std::result::Result<Self, String>;
}

impl ToValue for Value {
    fn to_value(&self) -> Value {
        self.clone()
    }
}

impl<T: ToValue + ?Sized> ToValue for &T {
    fn to_value(&self) -> Value {
        (**self).to_value()
    }
}

impl<T: ToValue> ToValue for Option<T> {
    fn to_value(&self) -> Value {
        self.as_ref().map_or(Value::Null, ToValue::to_value)
    }
}

macro_rules! integer_values {
    ($($t:ty),*) => {$(
        impl ToValue for $t {
            // One macro covers usize and u64 too, which have no From<_> for i64.
            #[allow(clippy::cast_lossless)]
            fn to_value(&self) -> Value {
                Value::Integer(*self as i64)
            }
        }
        impl FromValue for $t {
            fn from_value(value: &Value) -> std::result::Result<Self, String> {
                let n = match value {
                    Value::Integer(n) => *n,
                    Value::Bool(b) => i64::from(*b),
                    Value::Text(s) => s.trim().parse().map_err(|_| format!("invalid integer {s:?}"))?,
                    other => return Err(format!("expected an integer, got {other:?}")),
                };
                <$t>::try_from(n).map_err(|_| format!("{n} is out of range for {}", stringify!($t)))
            }
        }
    )*};
}
integer_values!(i64, i32, i16, i8, u32, u16, u8, usize, u64);

impl ToValue for f64 {
    fn to_value(&self) -> Value {
        Value::Real(*self)
    }
}

impl ToValue for f32 {
    fn to_value(&self) -> Value {
        Value::Real(f64::from(*self))
    }
}

impl FromValue for f64 {
    fn from_value(value: &Value) -> std::result::Result<Self, String> {
        match value {
            Value::Real(f) => Ok(*f),
            Value::Integer(n) => Ok(*n as f64),
            Value::Decimal(d) => f64::try_from(*d).map_err(|e| e.to_string()),
            Value::Text(s) => s.trim().parse().map_err(|_| format!("invalid number {s:?}")),
            other => Err(format!("expected a number, got {other:?}")),
        }
    }
}

impl FromValue for f32 {
    fn from_value(value: &Value) -> std::result::Result<Self, String> {
        f64::from_value(value).map(|f| f as f32)
    }
}

impl ToValue for Decimal {
    fn to_value(&self) -> Value {
        Value::Decimal(*self)
    }
}

impl FromValue for Decimal {
    fn from_value(value: &Value) -> std::result::Result<Self, String> {
        match value {
            Value::Decimal(d) => Ok(*d),
            Value::Integer(n) => Ok((*n).into()),
            // f64's Display is the shortest string that reads back as the same float.
            Value::Real(f) => f.to_string().parse().map_err(|_| format!("{f} doesn't fit in a decimal")),
            Value::Text(s) => s.trim().parse().map_err(|_| format!("invalid decimal {s:?}")),
            other => Err(format!("expected a decimal, got {other:?}")),
        }
    }
}

impl ToValue for bool {
    fn to_value(&self) -> Value {
        Value::Bool(*self)
    }
}

impl FromValue for bool {
    fn from_value(value: &Value) -> std::result::Result<Self, String> {
        match value {
            Value::Bool(b) => Ok(*b),
            Value::Integer(n) => Ok(*n != 0),
            Value::Text(s) => match s.as_str() {
                "t" | "true" | "1" => Ok(true),
                "f" | "false" | "0" => Ok(false),
                _ => Err(format!("invalid boolean {s:?}")),
            },
            other => Err(format!("expected a boolean, got {other:?}")),
        }
    }
}

impl ToValue for str {
    fn to_value(&self) -> Value {
        Value::Text(self.to_string())
    }
}

impl ToValue for String {
    fn to_value(&self) -> Value {
        Value::Text(self.clone())
    }
}

impl FromValue for String {
    fn from_value(value: &Value) -> std::result::Result<Self, String> {
        match value {
            Value::Text(s) => Ok(s.clone()),
            // SQLite columns can hold any type; a number in a string column still reads.
            Value::Integer(n) => Ok(n.to_string()),
            Value::Real(f) => Ok(f.to_string()),
            Value::Decimal(d) => Ok(d.to_string()),
            Value::Bool(b) => Ok(b.to_string()),
            Value::DateTime(t) => Ok(format_datetime(t)),
            Value::Date(d) => Ok(d.format("%F").to_string()),
            other => Err(format!("expected text, got {other:?}")),
        }
    }
}

impl ToValue for [u8] {
    fn to_value(&self) -> Value {
        Value::Blob(self.to_vec())
    }
}

impl ToValue for Vec<u8> {
    fn to_value(&self) -> Value {
        Value::Blob(self.clone())
    }
}

impl FromValue for Vec<u8> {
    fn from_value(value: &Value) -> std::result::Result<Self, String> {
        match value {
            Value::Blob(b) => Ok(b.clone()),
            Value::Text(s) => Ok(s.clone().into_bytes()),
            other => Err(format!("expected binary data, got {other:?}")),
        }
    }
}

/// Quotes an SQL identifier, doubling any `"` inside it so it can't end
/// the identifier early.
pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// How timestamps are written as text (SQLite): what rusqlite used, so
/// existing databases and string comparisons keep working.
pub(crate) fn format_datetime(t: &NaiveDateTime) -> String {
    t.format("%F %T%.f").to_string()
}

impl ToValue for NaiveDateTime {
    fn to_value(&self) -> Value {
        Value::DateTime(*self)
    }
}

impl FromValue for NaiveDateTime {
    fn from_value(value: &Value) -> std::result::Result<Self, String> {
        match value {
            Value::DateTime(t) => Ok(*t),
            Value::Date(d) => Ok(d.and_hms_opt(0, 0, 0).expect("midnight")),
            Value::Text(s) => {
                let s = s.trim().trim_end_matches('Z');
                ["%F %T%.f", "%FT%T%.f", "%F %R", "%FT%R"]
                    .iter()
                    .find_map(|f| NaiveDateTime::parse_from_str(s, f).ok())
                    .ok_or_else(|| format!("invalid timestamp {s:?}"))
            }
            other => Err(format!("expected a timestamp, got {other:?}")),
        }
    }
}

impl ToValue for NaiveDate {
    fn to_value(&self) -> Value {
        Value::Date(*self)
    }
}

impl FromValue for NaiveDate {
    fn from_value(value: &Value) -> std::result::Result<Self, String> {
        match value {
            Value::Date(d) => Ok(*d),
            Value::DateTime(t) => Ok(t.date()),
            Value::Text(s) => NaiveDate::parse_from_str(s.trim().get(..10).unwrap_or(s), "%F").map_err(|_| format!("invalid date {s:?}")),
            other => Err(format!("expected a date, got {other:?}")),
        }
    }
}

impl FromValue for Value {
    fn from_value(value: &Value) -> std::result::Result<Self, String> {
        Ok(value.clone())
    }
}

impl<T: FromValue> FromValue for Option<T> {
    fn from_value(value: &Value) -> std::result::Result<Self, String> {
        match value {
            Value::Null => Ok(None),
            v => T::from_value(v).map(Some),
        }
    }
}

/// One result row. Columns are read by name (`row.get("title")`) or position.
#[derive(Clone, Debug)]
pub struct Row {
    columns: Arc<[String]>,
    values: Vec<Value>,
}

impl Row {
    pub(crate) fn new(columns: Vec<String>, values: Vec<Value>) -> Self {
        Self { columns: columns.into(), values }
    }

    pub fn get<T: FromValue>(&self, column: &str) -> Result<T> {
        let i = self.columns.iter().position(|c| c == column).ok_or_else(|| Error::Database(format!("no column named {column:?} in the result")))?;
        T::from_value(&self.values[i]).map_err(|e| Error::Database(format!("column {column:?}: {e}")))
    }

    pub fn get_index<T: FromValue>(&self, i: usize) -> Result<T> {
        let value = self.values.get(i).ok_or_else(|| Error::Database(format!("no column {i} in the result")))?;
        T::from_value(value).map_err(|e| Error::Database(format!("column {i}: {e}")))
    }

    pub fn columns(&self) -> &[String] {
        &self.columns
    }
}

/// `db:create`: makes the database if it's missing. Returns whether it did.
/// A SQLite file is created on first connect, so this only makes its folder.
pub fn create_database(config: &Config) -> Result<bool> {
    match config {
        Config::Sqlite(path) => {
            if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
                std::fs::create_dir_all(dir)?;
            }
            Ok(!path.exists())
        }
        #[cfg(feature = "postgres")]
        Config::Postgres(conninfo) => postgres::create_database(conninfo),
        #[cfg(not(feature = "postgres"))]
        Config::Postgres(_) => Connection::open(config).map(|_| false),
    }
}

/// `db:drop`. Returns whether there was a database to drop.
pub fn drop_database(config: &Config) -> Result<bool> {
    match config {
        Config::Sqlite(path) => {
            let existed = path.exists();
            for suffix in ["", "-wal", "-shm"] {
                let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
            }
            Ok(existed)
        }
        #[cfg(feature = "postgres")]
        Config::Postgres(conninfo) => postgres::drop_database(conninfo),
        #[cfg(not(feature = "postgres"))]
        Config::Postgres(_) => Connection::open(config).map(|_| false),
    }
}

/// Which SQL flavor a connection speaks, for the few statements that differ.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dialect {
    Sqlite,
    Postgres,
}

/// One database connection. Each thread opens its own on first use (see
/// `record::with_connection`).
pub struct Connection {
    backend: Backend,
    /// Open transactions: the outermost is `BEGIN` on Postgres (or `BEGIN IMMEDIATE`
    /// on SQLite when opened via `begin_immediate`), and nested ones are savepoints.
    depth: Cell<usize>,
    /// True when the outermost SQLite transaction was opened with `BEGIN IMMEDIATE`
    /// so `commit()`/`rollback()` close it with `COMMIT`/`ROLLBACK`.
    immediate_root: Cell<bool>,
    /// Per-connection SQL query cache (`ActiveRecord::QueryCache`), populated while
    /// `record::cache` is active and cleared on writes or rollbacks.
    query_cache: RefCell<QueryCacheMap>,
}

enum Backend {
    Sqlite(rusqlite::Connection),
    #[cfg(feature = "postgres")]
    Postgres(Box<postgres::Postgres>),
}

fn sqlite_error(e: rusqlite::Error) -> Error {
    use rusqlite::ffi;
    match e.sqlite_error().map(|e| e.extended_code) {
        Some(ffi::SQLITE_CONSTRAINT_UNIQUE | ffi::SQLITE_CONSTRAINT_PRIMARYKEY) => Error::RecordNotUnique(e.to_string()),
        Some(ffi::SQLITE_CONSTRAINT_FOREIGNKEY) => Error::InvalidForeignKey(e.to_string()),
        _ => Error::Database(e.to_string()),
    }
}

fn to_sqlite(value: &Value) -> rusqlite::types::Value {
    use rusqlite::types::Value as S;
    match value {
        Value::Null => S::Null,
        Value::Integer(n) => S::Integer(*n),
        Value::Real(f) => S::Real(*f),
        Value::Decimal(d) => S::Text(d.to_string()),
        Value::Text(s) => S::Text(s.clone()),
        Value::Blob(b) => S::Blob(b.clone()),
        Value::Bool(b) => S::Integer(i64::from(*b)),
        Value::DateTime(t) => S::Text(format_datetime(t)),
        Value::Date(d) => S::Text(d.format("%F").to_string()),
    }
}

fn from_sqlite(value: rusqlite::types::ValueRef<'_>) -> Value {
    use rusqlite::types::ValueRef as S;
    match value {
        S::Null => Value::Null,
        S::Integer(n) => Value::Integer(n),
        S::Real(f) => Value::Real(f),
        S::Text(t) => Value::Text(String::from_utf8_lossy(t).into_owned()),
        S::Blob(b) => Value::Blob(b.to_vec()),
    }
}

impl Connection {
    /// Connects to the database `config` describes.
    pub fn open(config: &Config) -> Result<Self> {
        match config {
            Config::Sqlite(path) => Self::open_sqlite(path),
            #[cfg(feature = "postgres")]
            Config::Postgres(conninfo) => Ok(Self {
                backend: Backend::Postgres(Box::new(postgres::Postgres::connect(conninfo)?)),
                depth: Cell::default(),
                immediate_root: Cell::default(),
                query_cache: RefCell::new(HashMap::new()),
            }),
            #[cfg(not(feature = "postgres"))]
            Config::Postgres(_) => Err(Error::Other(
                "config/database.yml uses PostgreSQL, but nails was built without it; add `features = [\"postgres\"]` to nails in Cargo.toml".into(),
            )),
        }
    }

    /// Opens a SQLite database file, or `:memory:`.
    pub(crate) fn open_sqlite(path: &std::path::Path) -> Result<Self> {
        let conn = if path.as_os_str() == ":memory:" {
            let conn = rusqlite::Connection::open_in_memory().map_err(sqlite_error)?;
            conn.execute_batch("PRAGMA foreign_keys = ON;").map_err(sqlite_error)?;
            conn
        } else {
            if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
                let _ = std::fs::create_dir_all(dir);
            }
            let conn = rusqlite::Connection::open(path).map_err(sqlite_error)?;
            conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000;").map_err(sqlite_error)?;
            conn
        };
        Ok(Self { backend: Backend::Sqlite(conn), depth: Cell::default(), immediate_root: Cell::default(), query_cache: RefCell::new(HashMap::new()) })
    }

    /// Clears any memoized `SELECT` results held on this connection.
    pub fn clear_query_cache(&self) {
        self.query_cache.borrow_mut().clear();
    }

    pub fn dialect(&self) -> Dialect {
        match &self.backend {
            Backend::Sqlite(_) => Dialect::Sqlite,
            #[cfg(feature = "postgres")]
            Backend::Postgres(_) => Dialect::Postgres,
        }
    }

    /// Runs one statement and returns the number of rows it changed.
    pub fn execute(&self, sql: &str, params: &[Value]) -> Result<usize> {
        self.clear_query_cache();
        match &self.backend {
            Backend::Sqlite(c) => {
                let mut stmt = c.prepare_cached(sql).map_err(sqlite_error)?;
                stmt.execute(rusqlite::params_from_iter(params.iter().map(to_sqlite))).map_err(sqlite_error)
            }
            #[cfg(feature = "postgres")]
            Backend::Postgres(c) => c.execute(sql, params),
        }
    }

    /// Runs several `;`-separated statements without parameters.
    pub fn execute_batch(&self, sql: &str) -> Result<()> {
        if !preserves_query_cache(sql) {
            self.clear_query_cache();
        }
        match &self.backend {
            Backend::Sqlite(c) => c.execute_batch(sql).map_err(sqlite_error),
            #[cfg(feature = "postgres")]
            Backend::Postgres(c) => c.execute_batch(sql),
        }
    }

    /// Runs a query and returns every row.
    pub fn query(&self, sql: &str, params: &[Value]) -> Result<Vec<Row>> {
        let cacheable = query_cache_active() && is_cacheable_select(sql);
        if cacheable {
            let key = (sql.to_string(), params.iter().cloned().map(HashValue).collect::<Vec<_>>());
            if let Some(hit) = self.query_cache.borrow().get(&key) {
                LAST_QUERY_CACHED.set(true);
                return Ok(hit.clone());
            }
            LAST_QUERY_CACHED.set(false);
            let rows = self.query_uncached(sql, params)?;
            self.query_cache.borrow_mut().insert(key, rows.clone());
            return Ok(rows);
        }
        LAST_QUERY_CACHED.set(false);
        if !is_cacheable_select(sql) {
            self.clear_query_cache();
        }
        self.query_uncached(sql, params)
    }

    fn query_uncached(&self, sql: &str, params: &[Value]) -> Result<Vec<Row>> {
        match &self.backend {
            Backend::Sqlite(c) => {
                let mut stmt = c.prepare_cached(sql).map_err(sqlite_error)?;
                let columns: Arc<[String]> = stmt.column_names().map(ToString::to_string).collect();
                let width = columns.len();
                let mut rows = stmt.query(rusqlite::params_from_iter(params.iter().map(to_sqlite))).map_err(sqlite_error)?;
                let mut out = vec![];
                while let Some(row) = rows.next().map_err(sqlite_error)? {
                    let values = (0..width).map(|i| row.get_ref(i).map(from_sqlite)).collect::<rusqlite::Result<Vec<_>>>().map_err(sqlite_error)?;
                    out.push(Row { columns: columns.clone(), values });
                }
                Ok(out)
            }
            #[cfg(feature = "postgres")]
            Backend::Postgres(c) => c.query(sql, params),
        }
    }

    /// The first column of the first row, such as a `COUNT(*)`.
    pub fn query_row<T: FromValue>(&self, sql: &str, params: &[Value]) -> Result<T> {
        self.query(sql, params)?.first().ok_or_else(|| Error::Database(format!("query returned no rows: {sql}")))?.get_index(0)
    }

    // -- Transactions ------------------------------------------------------

    /// Opens a transaction, or a savepoint inside the current one.
    pub fn begin(&self) -> Result<()> {
        let depth = self.depth.get();
        let sql = if depth == 0 && self.dialect() == Dialect::Postgres { "BEGIN".to_string() } else { format!("SAVEPOINT nails_{depth}") };
        self.execute_batch(&sql)?;
        if depth == 0 {
            self.immediate_root.set(false);
        }
        self.depth.set(depth + 1);
        Ok(())
    }

    /// Opens a write-intent transaction: `BEGIN IMMEDIATE` at depth 0 on SQLite
    /// (acquiring the WAL writer reservation up front under `busy_timeout`,
    /// avoiding `SQLITE_BUSY_SNAPSHOT` on read-then-write sequences), or normal
    /// `begin()` when nested or on Postgres.
    pub fn begin_immediate(&self) -> Result<()> {
        let depth = self.depth.get();
        if depth == 0 && self.dialect() == Dialect::Sqlite {
            self.execute_batch("BEGIN IMMEDIATE")?;
            self.immediate_root.set(true);
            self.depth.set(1);
            return Ok(());
        }
        self.begin()
    }

    /// Commits the innermost open transaction.
    pub fn commit(&self) -> Result<()> {
        let depth = self.depth.get().checked_sub(1).ok_or_else(|| Error::Other("commit without an open transaction".into()))?;
        let use_root_tx = depth == 0 && (self.dialect() == Dialect::Postgres || self.immediate_root.get());
        self.depth.set(depth);
        if depth == 0 {
            self.immediate_root.set(false);
        }
        let sql = if use_root_tx { "COMMIT".to_string() } else { format!("RELEASE SAVEPOINT nails_{depth}") };
        self.execute_batch(&sql)
    }

    /// Rolls back the innermost open transaction.
    pub fn rollback(&self) -> Result<()> {
        let depth = self.depth.get().checked_sub(1).ok_or_else(|| Error::Other("rollback without an open transaction".into()))?;
        let use_root_tx = depth == 0 && (self.dialect() == Dialect::Postgres || self.immediate_root.get());
        self.depth.set(depth);
        if depth == 0 {
            self.immediate_root.set(false);
        }
        let sql = if use_root_tx { "ROLLBACK".to_string() } else { format!("ROLLBACK TO SAVEPOINT nails_{depth}; RELEASE SAVEPOINT nails_{depth}") };
        self.execute_batch(&sql)
    }

    /// Whether the server dropped the connection, so it can't be used again.
    pub fn is_closed(&self) -> bool {
        match &self.backend {
            Backend::Sqlite(_) => false,
            #[cfg(feature = "postgres")]
            Backend::Postgres(c) => c.is_closed(),
        }
    }

    /// Waits up to `timeout` for PostgreSQL `LISTEN`/`NOTIFY` notifications on
    /// this connection, draining any additional already-buffered notifications.
    /// Returns an error on SQLite connections.
    #[cfg(feature = "postgres")]
    pub fn poll_notifications(&self, timeout: std::time::Duration) -> Result<Vec<(String, String)>> {
        match &self.backend {
            Backend::Postgres(c) => c.poll_notifications(timeout),
            Backend::Sqlite(_) => Err(Error::Database("LISTEN/NOTIFY requires a PostgreSQL connection".into())),
        }
    }

    /// How many transactions are open on this connection.
    pub fn transaction_depth(&self) -> usize {
        self.depth.get()
    }

    // -- Schema ------------------------------------------------------------

    pub fn table_exists(&self, table: &str) -> Result<bool> {
        match self.dialect() {
            Dialect::Sqlite => self.query_row("SELECT COUNT(*) > 0 FROM sqlite_master WHERE type = 'table' AND name = ?", &[table.to_value()]),
            Dialect::Postgres => self
                .query_row("SELECT COUNT(*) > 0 FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = ?", &[table.to_value()]),
        }
    }

    /// Every app table, without the database's own.
    pub fn tables(&self) -> Result<Vec<String>> {
        let sql = match self.dialect() {
            Dialect::Sqlite => "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
            Dialect::Postgres => {
                "SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema() AND table_type = 'BASE TABLE' ORDER BY table_name"
            }
        };
        self.query(sql, &[])?.iter().map(|r| r.get_index(0)).collect()
    }

    /// A table's column names, in order.
    pub fn columns(&self, table: &str) -> Result<Vec<String>> {
        match self.dialect() {
            Dialect::Sqlite => self.query(&format!("PRAGMA table_info(\"{table}\")"), &[])?.iter().map(|r| r.get("name")).collect(),
            Dialect::Postgres => self
                .query(
                    "SELECT column_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = ? ORDER BY ordinal_position",
                    &[table.to_value()],
                )?
                .iter()
                .map(|r| r.get_index(0))
                .collect(),
        }
    }

    /// Runs `f` with foreign key checks put off until it finishes, for
    /// loading fixtures in any order. On Postgres this relies on Nails
    /// creating foreign keys as `DEFERRABLE`.
    pub fn without_foreign_keys<T>(&self, f: impl FnOnce() -> Result<T>) -> Result<T> {
        match self.dialect() {
            Dialect::Sqlite => {
                self.execute_batch("PRAGMA foreign_keys = OFF")?;
                let result = f();
                self.execute_batch("PRAGMA foreign_keys = ON")?;
                result
            }
            Dialect::Postgres => {
                self.begin()?;
                let result = self.execute_batch("SET CONSTRAINTS ALL DEFERRED").and_then(|()| f()).and_then(|v| {
                    // Checks every deferred row now, inside the savepoint.
                    self.execute_batch("SET CONSTRAINTS ALL IMMEDIATE")?;
                    Ok(v)
                });
                match result {
                    Ok(v) => self.commit().map(|()| v),
                    Err(e) => {
                        let _ = self.rollback();
                        Err(e)
                    }
                }
            }
        }
    }

    /// `CREATE TABLE` / `CREATE INDEX` statements for `db/schema.sql`. On
    /// Postgres this comes from `pg_dump --schema-only`, like Rails'
    /// structure.sql.
    pub(crate) fn schema_statements(&self, config: &Config) -> Result<Vec<String>> {
        match (&self.backend, config) {
            (Backend::Sqlite(_), _) => self
                .query(
                    "SELECT sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY CASE type WHEN 'table' THEN 0 ELSE 1 END, name",
                    &[],
                )?
                .iter()
                .map(|r| r.get_index(0))
                .collect(),
            #[cfg(feature = "postgres")]
            (Backend::Postgres(_), Config::Postgres(conninfo)) => postgres::dump_schema(conninfo),
            #[cfg(feature = "postgres")]
            (Backend::Postgres(_), _) => Err(Error::Other("schema dump: connection and config disagree".into())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_through_sqlite() {
        let c = Connection::open_sqlite(std::path::Path::new(":memory:")).unwrap();
        c.execute_batch("CREATE TABLE t (n integer, f float, s varchar, b boolean, at datetime(6), d date, bin blob, missing varchar)").unwrap();
        let at = NaiveDate::from_ymd_opt(2026, 12, 1).unwrap().and_hms_micro_opt(13, 4, 5, 123_456).unwrap();
        let d = at.date();
        let params = [
            7i64.to_value(),
            1.5.to_value(),
            "hi".to_value(),
            true.to_value(),
            at.to_value(),
            d.to_value(),
            vec![1u8, 2].to_value(),
            None::<String>.to_value(),
        ];
        c.execute("INSERT INTO t VALUES (?, ?, ?, ?, ?, ?, ?, ?)", &params).unwrap();
        let row = &c.query("SELECT * FROM t", &[]).unwrap()[0];
        assert_eq!(row.get::<i64>("n").unwrap(), 7);
        assert_eq!(row.get::<f64>("f").unwrap(), 1.5);
        assert_eq!(row.get::<String>("s").unwrap(), "hi");
        assert!(row.get::<bool>("b").unwrap());
        assert_eq!(row.get::<NaiveDateTime>("at").unwrap(), at);
        assert_eq!(row.get::<NaiveDate>("d").unwrap(), d);
        assert_eq!(row.get::<Vec<u8>>("bin").unwrap(), [1, 2]);
        assert_eq!(row.get::<Option<String>>("missing").unwrap(), None);
        assert!(row.get::<i64>("nope").is_err());
        // Stored as rusqlite stored it, so old databases still compare correctly.
        assert_eq!(c.query_row::<String>("SELECT at FROM t", &[]).unwrap(), "2026-12-01 13:04:05.123456");
    }
}
