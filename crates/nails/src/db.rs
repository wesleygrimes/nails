//! The database layer under `ActiveRecord`: Nails' own value, row and
//! connection types, so models, queries and app code don't depend on a
//! particular database driver.
//!
//! SQL is written with `?` placeholders. Each backend turns [`Value`]s into
//! its own parameter types and its rows back into [`Row`]s.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::hash::{Hash, Hasher};
use std::num::NonZeroUsize;
use std::sync::Arc;

use jiff::civil::{Date, DateTime};
use rust_decimal::Decimal;

use crate::error::{Error, Result};

/// Thread-local SQL query cache scope state machine.
///
/// Tracks a monotonic `epoch` alongside `active_depth`, `paused_depth`, and
/// `no_dirty_depth` (`uncached(dirties: false)`). Entering/exiting an outermost
/// `cache` block or calling `invalidate` bumps `epoch`, so every [`Connection`]
/// on the thread (primary or secondary) automatically drops stale entries on
/// its next query.
#[derive(Clone, Copy, Debug)]
struct QueryCacheScope {
    epoch: u64,
    active_depth: usize,
    paused_depth: usize,
    no_dirty_depth: usize,
}

impl QueryCacheScope {
    const fn new() -> Self {
        Self { epoch: 0, active_depth: 0, paused_depth: 0, no_dirty_depth: 0 }
    }

    fn state(self) -> ScopeState {
        if self.active_depth == 0 {
            ScopeState::Inactive
        } else if self.no_dirty_depth > 0 {
            ScopeState::Paused { dirties: false }
        } else if self.paused_depth > 0 {
            ScopeState::Paused { dirties: true }
        } else {
            ScopeState::Active { epoch: self.epoch }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ScopeState {
    Inactive,
    Active { epoch: u64 },
    Paused { dirties: bool },
}

thread_local! {
    static QUERY_CACHE_SCOPE: Cell<QueryCacheScope> = const { Cell::new(QueryCacheScope::new()) };
}

fn scope_state() -> ScopeState {
    QUERY_CACHE_SCOPE.get().state()
}

fn dirty_allowed() -> bool {
    !matches!(scope_state(), ScopeState::Paused { dirties: false })
}

pub(crate) fn invalidate_query_cache_epoch() {
    let mut scope = QUERY_CACHE_SCOPE.get();
    scope.epoch = scope.epoch.wrapping_add(1);
    QUERY_CACHE_SCOPE.set(scope);
}

pub(crate) fn with_query_cache<T>(on_clear: fn(), f: impl FnOnce() -> T) -> T {
    let mut scope = QUERY_CACHE_SCOPE.get();
    if scope.active_depth == 0 {
        scope.epoch = scope.epoch.wrapping_add(1);
    }
    scope.active_depth += 1;
    QUERY_CACHE_SCOPE.set(scope);

    struct Guard(fn());
    impl Drop for Guard {
        fn drop(&mut self) {
            let mut scope = QUERY_CACHE_SCOPE.get();
            scope.active_depth = scope.active_depth.saturating_sub(1);
            if scope.active_depth == 0 {
                scope.epoch = scope.epoch.wrapping_add(1);
                QUERY_CACHE_SCOPE.set(scope);
                (self.0)();
            } else {
                QUERY_CACHE_SCOPE.set(scope);
            }
        }
    }
    let _guard = Guard(on_clear);
    f()
}

pub(crate) fn with_uncached<T>(dirties: bool, f: impl FnOnce() -> T) -> T {
    let mut scope = QUERY_CACHE_SCOPE.get();
    if dirties {
        scope.paused_depth += 1;
    } else {
        scope.no_dirty_depth += 1;
    }
    QUERY_CACHE_SCOPE.set(scope);

    struct Guard(bool);
    impl Drop for Guard {
        fn drop(&mut self) {
            let mut scope = QUERY_CACHE_SCOPE.get();
            if self.0 {
                scope.paused_depth = scope.paused_depth.saturating_sub(1);
            } else {
                scope.no_dirty_depth = scope.no_dirty_depth.saturating_sub(1);
            }
            QUERY_CACHE_SCOPE.set(scope);
        }
    }
    let _guard = Guard(dirties);
    f()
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

type QueryCacheKey = (String, Vec<HashValue>);
type QueryCacheMap = HashMap<QueryCacheKey, Vec<Row>>;

/// Maximum distinct `SELECT` result sets memoized per connection during a query-cache scope
/// (matches Rails' `ActiveRecord::ConnectionAdapters::QueryCache::DEFAULT_SIZE`).
const MAX_QUERY_CACHE_ENTRIES: usize = 100;

#[derive(Default)]
enum ConnectionQueryCache {
    #[default]
    Empty,
    Active {
        epoch: u64,
        entries: QueryCacheMap,
        order: VecDeque<QueryCacheKey>,
    },
}

impl ConnectionQueryCache {
    fn get(&mut self, epoch: u64, key: &QueryCacheKey) -> Option<Vec<Row>> {
        match self {
            Self::Active { epoch: stored, entries, .. } if *stored == epoch => entries.get(key).cloned(),
            Self::Active { .. } => {
                *self = Self::Empty;
                None
            }
            Self::Empty => None,
        }
    }

    fn insert(&mut self, epoch: u64, key: QueryCacheKey, rows: Vec<Row>) {
        match self {
            Self::Active { epoch: stored, entries, order } if *stored == epoch => {
                if !entries.contains_key(&key) {
                    if entries.len() >= MAX_QUERY_CACHE_ENTRIES
                        && let Some(oldest) = order.pop_front()
                    {
                        entries.remove(&oldest);
                    }
                    order.push_back(key.clone());
                }
                entries.insert(key, rows);
            }
            _ => {
                let mut entries = HashMap::new();
                let mut order = VecDeque::new();
                order.push_back(key.clone());
                entries.insert(key, rows);
                *self = Self::Active { epoch, entries, order };
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RootTx {
    /// Outermost `BEGIN` (Postgres) or `BEGIN IMMEDIATE` (SQLite).
    Transaction,
    /// Outermost `SAVEPOINT nails_0` (SQLite default).
    Savepoint,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum TxState {
    #[default]
    Idle,
    Open {
        root: RootTx,
        depth: NonZeroUsize,
    },
}

fn is_cacheable_select(sql: &str) -> bool {
    let trimmed = sql.trim();
    if trimmed.contains(';') {
        return false;
    }
    let normalized = trimmed.split_ascii_whitespace().collect::<Vec<_>>().join(" ").to_ascii_uppercase();
    if !normalized.starts_with("SELECT ") {
        return false;
    }
    !normalized.contains(" FOR UPDATE")
        && !normalized.contains(" FOR NO KEY UPDATE")
        && !normalized.contains(" FOR SHARE")
        && !normalized.contains(" FOR KEY SHARE")
        && !normalized.contains("PG_ADVISORY_")
        && !normalized.contains(" RETURNING ")
}

fn preserves_query_cache(batch_sql: &str) -> bool {
    let trimmed = batch_sql.trim();
    if trimmed.contains(';') {
        return false;
    }
    // `BEGIN IMMEDIATE` is intentionally excluded: acquiring SQLite's write lock may wait
    // on another writer's commit, invalidating any pre-lock cached rows.
    trimmed.eq_ignore_ascii_case("BEGIN")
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
    DateTime(DateTime),
    Date(Date),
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
            Value::Date(d) => Ok(d.to_string()),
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
pub(crate) fn format_datetime(t: &DateTime) -> String {
    t.strftime("%F %T%.f").to_string()
}

impl ToValue for DateTime {
    fn to_value(&self) -> Value {
        Value::DateTime(*self)
    }
}

impl FromValue for DateTime {
    fn from_value(value: &Value) -> std::result::Result<Self, String> {
        match value {
            Value::DateTime(t) => Ok(*t),
            Value::Date(d) => Ok(d.at(0, 0, 0, 0)),
            Value::Text(s) => {
                let s = s.trim().trim_end_matches('Z');
                s.parse::<DateTime>().ok().filter(|_| s.contains(':')).ok_or_else(|| format!("invalid timestamp {s:?}"))
            }
            other => Err(format!("expected a timestamp, got {other:?}")),
        }
    }
}

impl ToValue for Date {
    fn to_value(&self) -> Value {
        Value::Date(*self)
    }
}

impl FromValue for Date {
    fn from_value(value: &Value) -> std::result::Result<Self, String> {
        match value {
            Value::Date(d) => Ok(*d),
            Value::DateTime(t) => Ok(t.date()),
            Value::Text(s) => {
                let trimmed = s.trim();
                trimmed.get(..10).unwrap_or(trimmed).parse().map_err(|_| format!("invalid date {s:?}"))
            }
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

type RollbackHook = Box<dyn FnOnce() + Send>;

/// One database connection. Each thread opens its own on first use (see
/// `record::with_connection`).
pub struct Connection {
    backend: Backend,
    /// Open transaction state: idle or nested with its root transaction kind.
    tx: Cell<TxState>,
    /// Per-transaction-depth hooks run if that transaction (or an enclosing one) rolls back.
    rollback_hooks: RefCell<Vec<Vec<RollbackHook>>>,
    /// Per-connection SQL query cache (`ActiveRecord::QueryCache`), bound to the
    /// active thread-local query-cache epoch and cleared on writes or rollbacks.
    query_cache: RefCell<ConnectionQueryCache>,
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
        Value::Date(d) => S::Text(d.to_string()),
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
                tx: Cell::default(),
                rollback_hooks: RefCell::new(Vec::new()),
                query_cache: RefCell::new(ConnectionQueryCache::Empty),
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
        Ok(Self {
            backend: Backend::Sqlite(conn),
            tx: Cell::default(),
            rollback_hooks: RefCell::new(Vec::new()),
            query_cache: RefCell::new(ConnectionQueryCache::Empty),
        })
    }

    /// Clears any memoized `SELECT` results held on this connection.
    pub fn clear_query_cache(&self) {
        *self.query_cache.borrow_mut() = ConnectionQueryCache::Empty;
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
        if dirty_allowed() {
            self.clear_query_cache();
        }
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
        if dirty_allowed() && !preserves_query_cache(sql) {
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
        self.query_with_status(sql, params).map(|(rows, _)| rows)
    }

    /// Runs a query and returns `(rows, served_from_query_cache)`.
    pub(crate) fn query_with_status(&self, sql: &str, params: &[Value]) -> Result<(Vec<Row>, bool)> {
        let state = scope_state();
        let cacheable_sql = is_cacheable_select(sql);
        if let ScopeState::Active { epoch } = state
            && cacheable_sql
        {
            let key = (sql.to_string(), params.iter().cloned().map(HashValue).collect::<Vec<_>>());
            if let Some(hit) = self.query_cache.borrow_mut().get(epoch, &key) {
                return Ok((hit, true));
            }
            let rows = self.query_uncached(sql, params)?;
            self.query_cache.borrow_mut().insert(epoch, key, rows.clone());
            return Ok((rows, false));
        }

        if state == ScopeState::Inactive || (!cacheable_sql && dirty_allowed()) {
            self.clear_query_cache();
        }
        Ok((self.query_uncached(sql, params)?, false))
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
        self.query_row_with_status(sql, params).map(|(value, _)| value)
    }

    /// Like [`query_row`](Self::query_row), also returning whether the row came from the query cache.
    pub(crate) fn query_row_with_status<T: FromValue>(&self, sql: &str, params: &[Value]) -> Result<(T, bool)> {
        let (rows, cached) = self.query_with_status(sql, params)?;
        let value = rows.first().ok_or_else(|| Error::Database(format!("query returned no rows: {sql}")))?.get_index(0)?;
        Ok((value, cached))
    }

    // -- Transactions ------------------------------------------------------

    /// Opens a transaction, or a savepoint inside the current one.
    pub fn begin(&self) -> Result<()> {
        self.begin_with(false)
    }

    /// Opens a write-intent transaction: `BEGIN IMMEDIATE` at depth 0 on SQLite
    /// (acquiring the WAL writer reservation up front under `busy_timeout`,
    /// avoiding `SQLITE_BUSY_SNAPSHOT` on read-then-write sequences), or normal
    /// `begin()` when nested or on Postgres.
    pub fn begin_immediate(&self) -> Result<()> {
        self.begin_with(true)
    }

    fn begin_with(&self, immediate: bool) -> Result<()> {
        match self.tx.get() {
            TxState::Idle => {
                let (sql, root) = match (self.dialect(), immediate) {
                    (Dialect::Postgres, _) => ("BEGIN", RootTx::Transaction),
                    (Dialect::Sqlite, true) => ("BEGIN IMMEDIATE", RootTx::Transaction),
                    (Dialect::Sqlite, false) => ("SAVEPOINT nails_0", RootTx::Savepoint),
                };
                self.execute_batch(sql)?;
                self.tx.set(TxState::Open { root, depth: NonZeroUsize::MIN });
                self.rollback_hooks.borrow_mut().push(Vec::new());
                Ok(())
            }
            TxState::Open { root, depth } => {
                let sql = format!("SAVEPOINT nails_{}", depth.get());
                self.execute_batch(&sql)?;
                self.tx.set(TxState::Open { root, depth: depth.checked_add(1).expect("transaction depth overflow") });
                self.rollback_hooks.borrow_mut().push(Vec::new());
                Ok(())
            }
        }
    }

    /// Commits the innermost open transaction.
    pub fn commit(&self) -> Result<()> {
        self.finish_tx(true)
    }

    /// Rolls back the innermost open transaction.
    pub fn rollback(&self) -> Result<()> {
        self.finish_tx(false)
    }

    /// Registers `hook` to run if the current transaction (or an enclosing
    /// transaction that absorbs it on savepoint commit) rolls back.
    pub fn after_rollback(&self, hook: impl FnOnce() + Send + 'static) {
        if let Some(frame) = self.rollback_hooks.borrow_mut().last_mut() {
            frame.push(Box::new(hook));
        }
    }

    fn finish_tx(&self, commit: bool) -> Result<()> {
        let TxState::Open { root, depth } = self.tx.get() else {
            return Err(Error::Other(format!("{} without an open transaction", if commit { "commit" } else { "rollback" })));
        };
        let next_depth = depth.get() - 1;
        let (next_state, sql) = match NonZeroUsize::new(next_depth) {
            None => {
                let sql = match (root, commit) {
                    (RootTx::Transaction, true) => "COMMIT".to_string(),
                    (RootTx::Transaction, false) => "ROLLBACK".to_string(),
                    (RootTx::Savepoint, true) => "RELEASE SAVEPOINT nails_0".to_string(),
                    (RootTx::Savepoint, false) => "ROLLBACK TO SAVEPOINT nails_0; RELEASE SAVEPOINT nails_0".to_string(),
                };
                (TxState::Idle, sql)
            }
            Some(remaining) => {
                let sql = if commit {
                    format!("RELEASE SAVEPOINT nails_{next_depth}")
                } else {
                    format!("ROLLBACK TO SAVEPOINT nails_{next_depth}; RELEASE SAVEPOINT nails_{next_depth}")
                };
                (TxState::Open { root, depth: remaining }, sql)
            }
        };
        self.tx.set(next_state);
        let frame = self.rollback_hooks.borrow_mut().pop().unwrap_or_default();
        let res = self.execute_batch(&sql);
        if !commit || res.is_err() {
            for hook in frame {
                hook();
            }
        } else if next_depth > 0
            && let Some(parent) = self.rollback_hooks.borrow_mut().last_mut()
        {
            parent.extend(frame);
        }
        res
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
        match self.tx.get() {
            TxState::Idle => 0,
            TxState::Open { depth, .. } => depth.get(),
        }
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
                struct Guard<'a>(&'a Connection);
                impl Drop for Guard<'_> {
                    fn drop(&mut self) {
                        let _ = self.0.execute_batch("PRAGMA foreign_keys = ON");
                    }
                }
                self.execute_batch("PRAGMA foreign_keys = OFF")?;
                let guard = Guard(self);
                let result = f();
                std::mem::forget(guard);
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
        let at = jiff::civil::date(2026, 12, 1).at(13, 4, 5, 123_456_000);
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
        assert_eq!(row.get::<DateTime>("at").unwrap(), at);
        assert_eq!(row.get::<Date>("d").unwrap(), d);
        assert_eq!(row.get::<Vec<u8>>("bin").unwrap(), [1, 2]);
        assert_eq!(row.get::<Option<String>>("missing").unwrap(), None);
        assert!(row.get::<i64>("nope").is_err());
        // Stored as rusqlite stored it, so old databases still compare correctly.
        assert_eq!(c.query_row::<String>("SELECT at FROM t", &[]).unwrap(), "2026-12-01 13:04:05.123456");
    }
}
