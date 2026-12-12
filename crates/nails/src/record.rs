//! `ActiveRecord`: a connection per thread, the `Model` trait that
//! `#[nails::model]` implements, a chainable `Relation` query builder, and
//! ActiveModel-style validation errors.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt::Display;
use std::marker::PhantomData;
use std::path::Path;
use std::rc::Rc;
use std::sync::OnceLock;
use std::time::Instant;

use serde::ser::SerializeStruct;
use serde::{Serialize, Serializer};

use crate::DateTime;
use crate::assoc::{Association, AssociationKind, Loaded, Preload};
use crate::db::{Config, Connection, Dialect, FromValue, Row, ToValue, Value, quote_ident};
use crate::error::{Error, Result};
use crate::params::Params;

// ---------------------------------------------------------------------------
// Connection handling
// ---------------------------------------------------------------------------

static DATABASE: OnceLock<Config> = OnceLock::new();

thread_local! {
    static CONNECTION: RefCell<Option<Rc<Connection>>> = const { RefCell::new(None) };
}

/// `ActiveRecord::Base.establish_connection`. Called once at boot.
pub fn establish(config: Config) {
    let _ = DATABASE.set(config);
}

/// Connects to a SQLite file (or `:memory:`).
pub fn establish_connection(path: impl AsRef<Path>) {
    establish(Config::Sqlite(path.as_ref().to_path_buf()));
}

/// The database this process connects to.
pub fn database_config() -> Option<&'static Config> {
    DATABASE.get()
}

/// Whether the record a polymorphic `belongs_to` points at exists. The table
/// comes from the type by convention (`"BlogPost"` -> `blog_posts`), so a
/// model with a custom `#[nails(table = ...)]` can't be a polymorphic target.
pub fn polymorphic_record_exists(type_name: &str, id: i64) -> bool {
    if type_name.is_empty() {
        return false;
    }
    let table = cruet::to_plural(&cruet::to_snake_case(type_name));
    with_connection(|c| {
        if !c.table_exists(&table)? {
            return Ok(false);
        }
        c.query_row(&format!("SELECT COUNT(*) > 0 FROM \"{table}\" WHERE \"id\" = ?"), &[id.to_value()])
    })
    .unwrap_or(false)
}

/// Runs `f` with this thread's connection, opening it on first use. Each
/// worker thread keeps its own connection, so there is no pool to manage;
/// the server caps its worker threads instead (see `Config::pool`).
///
/// A connection the server dropped is replaced on the next call, once no
/// transaction is still unwinding on it. The query that found it dead
/// fails rather than being retried.
pub fn with_connection<T>(f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    let (conn, fresh) = CONNECTION.with(|cell| -> Result<(Rc<Connection>, bool)> {
        let mut slot = cell.borrow_mut();
        if let Some(conn) = slot.as_ref()
            && (conn.transaction_depth() > 0 || !conn.is_closed())
        {
            return Ok((conn.clone(), false));
        }
        let config = DATABASE.get().ok_or_else(|| Error::Other("No database connection established".into()))?;
        let conn = Rc::new(Connection::open(config)?);
        *slot = Some(conn.clone());
        Ok((conn, true))
    })?;
    // Runs after the slot is filled, so the hook can query through this connection.
    if fresh && let Some(hook) = ON_CONNECT.get() {
        hook()?;
    }
    f(&conn)
}

type OnConnect = Box<dyn Fn() -> Result<()> + Send + Sync>;
static ON_CONNECT: OnceLock<OnConnect> = OnceLock::new();

/// Runs once for every new connection, before its first query. The test
/// suite uses it to load the schema and fixtures into each thread's
/// in-memory database.
pub fn on_connect(hook: impl Fn() -> Result<()> + Send + Sync + 'static) {
    let _ = ON_CONNECT.set(Box::new(hook));
}

type AfterCommit = Box<dyn FnOnce() -> Result<()>>;

thread_local! {
    static OPEN_TRANSACTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static AFTER_COMMIT: RefCell<Vec<AfterCommit>> = const { RefCell::new(Vec::new()) };
    static AFTER_COMMIT_FALLIBLE: RefCell<Vec<AfterCommit>> = const { RefCell::new(Vec::new()) };
}

/// `ActiveRecord::Base.transaction { ... }`. Nests via savepoints, so a
/// failure inside an inner block only rolls back that block. A panic rolls
/// back too, so the thread's connection isn't left mid-transaction.
pub fn transaction<T>(f: impl FnOnce() -> Result<T>) -> Result<T> {
    transaction_inner(false, f)
}

/// Like [`transaction`], but starts an outermost SQLite transaction with
/// `BEGIN IMMEDIATE` so concurrent read-then-write sequences wait on
/// `busy_timeout` instead of failing with `SQLITE_BUSY_SNAPSHOT`.
pub fn write_transaction<T>(f: impl FnOnce() -> Result<T>) -> Result<T> {
    transaction_inner(true, f)
}

fn transaction_inner<T>(immediate: bool, f: impl FnOnce() -> Result<T>) -> Result<T> {
    let started = Instant::now();
    let outermost = with_connection(|c| {
        let outermost = c.transaction_depth() == 0;
        if immediate {
            c.begin_immediate()?;
        } else {
            c.begin()?;
        }
        Ok(outermost)
    })?;
    if outermost {
        log_sql("TRANSACTION", "BEGIN", &[], started);
    }
    let queued = AFTER_COMMIT.with_borrow(Vec::len);
    let queued_fallible = AFTER_COMMIT_FALLIBLE.with_borrow(Vec::len);
    OPEN_TRANSACTIONS.set(OPEN_TRANSACTIONS.get() + 1);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).unwrap_or_else(|panic| {
        OPEN_TRANSACTIONS.set(OPEN_TRANSACTIONS.get() - 1);
        AFTER_COMMIT.with_borrow_mut(|q| q.truncate(queued));
        AFTER_COMMIT_FALLIBLE.with_borrow_mut(|q| q.truncate(queued_fallible));
        let started = Instant::now();
        let _ = with_connection(super::db::Connection::rollback);
        if outermost {
            log_sql("TRANSACTION", "ROLLBACK", &[], started);
        }
        std::panic::resume_unwind(panic)
    });
    OPEN_TRANSACTIONS.set(OPEN_TRANSACTIONS.get() - 1);
    let started = Instant::now();
    let ended = match &result {
        Ok(_) => with_connection(super::db::Connection::commit),
        Err(_) => with_connection(super::db::Connection::rollback),
    };
    if result.is_err() || ended.is_err() {
        AFTER_COMMIT.with_borrow_mut(|q| q.truncate(queued));
        AFTER_COMMIT_FALLIBLE.with_borrow_mut(|q| q.truncate(queued_fallible));
    }
    ended?;
    if outermost {
        log_sql("TRANSACTION", if result.is_ok() { "COMMIT" } else { "ROLLBACK" }, &[], started);
    }
    let mut fallible_err: Option<Error> = None;
    if OPEN_TRANSACTIONS.get() == 0 {
        for callback in AFTER_COMMIT_FALLIBLE.take() {
            if let Err(e) = callback()
                && fallible_err.is_none()
            {
                fallible_err = Some(e);
            }
        }
        for callback in AFTER_COMMIT.take() {
            if let Err(e) = callback() {
                crate::log(format!("after_commit failed: {e}"));
            }
        }
    }
    if let Some(err) = fallible_err {
        return Err(err);
    }
    result
}

/// Returns whether the current thread is inside an explicit `nails::transaction`.
/// A test's own wrapping `TestTransaction` does not count, matching `after_commit`.
pub fn has_open_transaction() -> bool {
    OPEN_TRANSACTIONS.get() > 0
}

/// Runs `f` once the outermost [`transaction`] commits, or right away when
/// none is open; dropped if the transaction rolls back. Errors are logged,
/// since the data is already committed. A test's own transaction doesn't
/// count, so callbacks still run in tests, as in Rails.
pub fn after_commit(f: impl FnOnce() -> Result<()> + 'static) -> Result<()> {
    if OPEN_TRANSACTIONS.get() == 0 {
        return f();
    }
    AFTER_COMMIT.with_borrow_mut(|q| q.push(Box::new(f)));
    Ok(())
}

/// Like [`after_commit`], but propagates the first error from the outermost
/// transaction once committed (used for post-commit storage uploads).
pub fn after_commit_fallible(f: impl FnOnce() -> Result<()> + 'static) -> Result<()> {
    if OPEN_TRANSACTIONS.get() == 0 {
        return f();
    }
    AFTER_COMMIT_FALLIBLE.with_borrow_mut(|q| q.push(Box::new(f)));
    Ok(())
}

/// Converts a field or parameter into a SQL [`Value`].
pub fn to_value<T: ToValue + ?Sized>(v: &T) -> Value {
    v.to_value()
}

thread_local! {
    static QUERIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Clears any memoized SQL query results on this thread's database connections.
pub fn clear_query_cache() {
    crate::db::invalidate_query_cache_epoch();
    CONNECTION.with(|cell| {
        if let Some(conn) = cell.borrow().as_ref() {
            conn.clear_query_cache();
        }
    });
}

/// Runs `f` with the Active Record SQL query cache enabled (`ActiveRecord::Base.cache`).
///
/// Identical `SELECT` queries run inside the block reuse memoized rows until any
/// write, rollback, or the end of the outermost `cache` block clears them.
pub fn cache<T>(f: impl FnOnce() -> T) -> T {
    crate::db::with_query_cache(clear_query_cache, f)
}

/// Runs `f` bypassing the SQL query cache (`ActiveRecord::Base.uncached`),
/// without discarding entries cached by an outer [`cache`] block on read.
/// Writes inside `f` still clear the outer query cache; use
/// [`uncached_with_dirties`] with `dirties: false` for writes to internal
/// infrastructure tables (such as Solid Cache or Solid Cable).
pub fn uncached<T>(f: impl FnOnce() -> T) -> T {
    crate::db::with_uncached(true, f)
}

/// Like [`uncached`], with Rails' `dirties:` flag (`ActiveRecord::QueryCache#uncached(dirties: false)`).
/// When `dirties` is `false`, writes inside `f` do not clear an enclosing [`cache`] block.
pub fn uncached_with_dirties<T>(dirties: bool, f: impl FnOnce() -> T) -> T {
    crate::db::with_uncached(dirties, f)
}

/// SQL queries run on this thread so far (transactions excluded). Backs
/// `assert_queries_count` in tests.
pub fn query_count() -> usize {
    QUERIES.get()
}

pub(crate) fn log_sql(name: &str, sql: &str, binds: &[(String, Value)], started: Instant) {
    log_sql_with_cache(name, sql, binds, started, false);
}

fn log_sql_with_cache(name: &str, sql: &str, binds: &[(String, Value)], started: Instant, cached: bool) {
    if name != "TRANSACTION" && !cached {
        QUERIES.set(QUERIES.get() + 1);
    }
    let label = if cached { format!("CACHE {name}") } else { name.to_string() };
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    let color = match sql.split_whitespace().next().unwrap_or("") {
        "SELECT" => "34",
        "INSERT" => "32",
        "UPDATE" => "33",
        "DELETE" => "31",
        _ => "35",
    };
    let binds = if binds.is_empty() {
        String::new()
    } else {
        let shown: Vec<String> =
            binds.iter().map(|(k, v)| format!("[{k:?}, {}]", if crate::params::is_filtered(k) { "[FILTERED]".into() } else { show_value(v) })).collect();
        format!("  [{}]", shown.join(", "))
    };
    crate::log(format!("  \x1b[1;36m{label} ({ms:.1}ms)\x1b[0m  \x1b[1;{color}m{sql}\x1b[0m{binds}"));
}

fn hash_bind_value(hasher: &mut sha2::Sha256, v: &Value) {
    use sha2::Digest;

    let write_bytes = |h: &mut sha2::Sha256, tag: u8, bytes: &[u8]| {
        h.update([tag]);
        h.update((bytes.len() as u64).to_le_bytes());
        h.update(bytes);
    };
    match v {
        Value::Null => hasher.update([0]),
        Value::Integer(n) => {
            hasher.update([1]);
            hasher.update(n.to_le_bytes());
        }
        Value::Real(f) => {
            hasher.update([2]);
            hasher.update(f.to_bits().to_le_bytes());
        }
        Value::Decimal(d) => {
            hasher.update([3]);
            hasher.update(d.serialize());
        }
        Value::Text(s) => write_bytes(hasher, 4, s.as_bytes()),
        Value::Blob(b) => write_bytes(hasher, 5, b),
        Value::Bool(b) => hasher.update([6, u8::from(*b)]),
        Value::DateTime(t) => write_bytes(hasher, 7, crate::db::format_datetime(t).as_bytes()),
        Value::Date(d) => write_bytes(hasher, 8, d.to_string().as_bytes()),
    }
}

fn show_value(v: &Value) -> String {
    match v {
        Value::Null => "nil".into(),
        Value::Integer(i) => i.to_string(),
        Value::Real(f) => f.to_string(),
        Value::Decimal(d) => d.to_string(),
        Value::Text(s) if s.len() > 50 => format!("{:?}", format!("{}...", &s[..s.floor_char_boundary(50)])),
        Value::Text(s) => format!("{s:?}"),
        Value::Blob(b) => format!("<{} bytes of binary data>", b.len()),
        Value::Bool(b) => b.to_string(),
        Value::DateTime(t) => format!("{:?}", crate::db::format_datetime(t)),
        Value::Date(d) => format!("{:?}", d.to_string()),
    }
}

// ---------------------------------------------------------------------------
// Model
// ---------------------------------------------------------------------------

/// Custom validations, the `validates` section of a Rails model. Generated
/// models start with an empty impl.
pub trait Validations {
    fn validate(&self, _errors: &mut Errors) {}
}

/// Model lifecycle callbacks. Opt in with `#[nails(callbacks)]` on the
/// struct, then implement the hooks you need. Returning an error from a
/// `before_*` hook aborts the operation (Rails' `throw :abort`); errors from
/// any hook roll back the surrounding transaction.
pub trait Callbacks {
    fn before_validation(&mut self) -> Result<()> {
        Ok(())
    }
    fn before_save(&mut self) -> Result<()> {
        Ok(())
    }
    fn before_create(&mut self) -> Result<()> {
        Ok(())
    }
    fn before_update(&mut self) -> Result<()> {
        Ok(())
    }
    fn after_create(&self) -> Result<()> {
        Ok(())
    }
    fn after_update(&self) -> Result<()> {
        Ok(())
    }
    fn after_save(&self) -> Result<()> {
        Ok(())
    }
    fn before_destroy(&self) -> Result<()> {
        Ok(())
    }
    fn after_destroy(&self) -> Result<()> {
        Ok(())
    }
    /// After a save or destroy, once the outermost transaction commits (see
    /// [`after_commit`]). The place to enqueue jobs, mail, and broadcasts, so
    /// they never see a row that was rolled back.
    fn after_commit(&self) -> Result<()> {
        Ok(())
    }
    /// After a create commits (see [`Callbacks::after_commit`]).
    fn after_create_commit(&self) -> Result<()> {
        Ok(())
    }
    /// After an update commits (see [`Callbacks::after_commit`]).
    fn after_update_commit(&self) -> Result<()> {
        Ok(())
    }
    /// After a destroy commits (see [`Callbacks::after_commit`]).
    fn after_destroy_commit(&self) -> Result<()> {
        Ok(())
    }
}

/// Anything that can stand in a URL segment: `post_path(@post)`.
pub trait ToParam {
    fn to_param(&self) -> String;
}

/// Recyclable cache key and version computed for an [`Relation`] query
/// (`ActiveRecord::Relation#cache_key` / `#cache_version`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CollectionCacheKey {
    key: String,
    version: Option<String>,
}

impl crate::cache::CacheKey for CollectionCacheKey {
    fn cache_key(&self) -> String {
        self.key.clone()
    }

    fn cache_version(&self) -> Option<String> {
        self.version.clone()
    }
}

/// Default `CacheKey::cache_key` for `#[nails::model]` types (`"posts/42"` or `"posts/new"`).
#[doc(hidden)]
pub fn model_cache_key<M: Model>(record: &M) -> String {
    if record.is_new_record() { format!("{}/new", M::TABLE) } else { format!("{}/{}", M::TABLE, record.id()) }
}

/// Formats `updated_at` as a microsecond cache version when the record is persisted
/// and `updated_at` was actually loaded (not omitted by a partial `select()`).
#[doc(hidden)]
pub fn model_cache_version_from<M: Model>(record: &M, updated_at: &Value) -> Option<String> {
    if record.is_new_record() || record.dirty().missing.contains(&"updated_at") {
        return None;
    }
    match updated_at {
        Value::DateTime(dt) => Some(dt.strftime("%Y%m%d%H%M%S%6f").to_string()),
        _ => None,
    }
}

/// Default `CacheKey::cache_version` for `#[nails::model]` types (microsecond `updated_at`).
#[doc(hidden)]
pub fn model_cache_version<M: Model>(record: &M) -> Option<String> {
    let idx = M::COLUMNS.iter().position(|&c| c == "updated_at")?;
    let values = record.values();
    model_cache_version_from(record, values.get(idx)?)
}

impl<T: ToParam + ?Sized> ToParam for &T {
    fn to_param(&self) -> String {
        (**self).to_param()
    }
}

macro_rules! to_param_display {
    ($($t:ty),*) => {$( impl ToParam for $t { fn to_param(&self) -> String { self.to_string() } } )*};
}
to_param_display!(i64, i32, u32, u64, str, String);

/// Converts an optional record into a required one.
pub trait OptionalRecord<T> {
    /// Returns [`Error::RecordNotFound`] (HTTP 404) if the record is missing.
    fn or_not_found(self) -> Result<T>;
}

impl<T: Model> OptionalRecord<T> for Option<T> {
    fn or_not_found(self) -> Result<T> {
        self.ok_or_else(|| Error::RecordNotFound(format!("Couldn't find {}", T::MODEL_NAME)))
    }
}

/// The `ActiveRecord` API. Implemented by `#[nails::model]`; every query and
/// persistence method is provided.
pub trait Model: Sized + Default + Clone + Serialize + Validations + Callbacks + 'static {
    const TABLE: &'static str;
    const MODEL_NAME: &'static str;
    /// The key forms are nested under: `post` for `post[title]`.
    const PARAM_KEY: &'static str;
    /// Every column except `id`, in struct order.
    const COLUMNS: &'static [&'static str];
    /// Whether the model opted into `#[nails(callbacks)]`; without it,
    /// saves skip queuing `after_commit`.
    const HAS_CALLBACKS: bool = false;
    /// `(foreign_key, counter_column)` for each `belongs_to ..., counter_cache`.
    #[doc(hidden)]
    const COUNTER_CACHES: &'static [(&'static str, &'static str)] = &[];
    /// `#[nails(default_order = "...")]`: the order queries use when they
    /// aren't given one.
    const DEFAULT_ORDER: Option<&'static str> = None;

    fn id(&self) -> i64;
    fn set_id(&mut self, id: i64);
    fn from_row(row: &Row) -> Result<Self>;
    /// Values for `COLUMNS`, in the same order.
    fn values(&self) -> Vec<Value>;
    /// Type-casts and assigns one attribute; returns false for unknown names.
    fn assign_attribute(&mut self, name: &str, value: &str) -> bool;
    fn set_timestamps(&mut self, now: DateTime, creating: bool);
    /// Assigns one column from a SQL value.
    #[doc(hidden)]
    fn set_value(&mut self, column: &str, value: &Value) -> Result<()>;
    #[doc(hidden)]
    fn dirty(&self) -> &Dirty;
    #[doc(hidden)]
    fn dirty_mut(&mut self) -> &mut Dirty;

    /// Validations generated by the derive: `belongs_to` presence and
    /// `has_secure_password`.
    fn validate_derived(&self, _errors: &mut Errors) {}

    /// `has_many ..., dependent: :destroy`, generated by the derive.
    fn destroy_dependents(&self) -> Result<()> {
        Ok(())
    }

    /// `belongs_to ..., counter_cache: true, touch: true`, generated by the
    /// derive. Runs after the row is written or deleted.
    #[doc(hidden)]
    fn sync_belongs_to(&self, _write: Write) -> Result<()> {
        Ok(())
    }

    /// Whether this record has queued Active Storage attachment changes.
    #[doc(hidden)]
    fn has_pending_attachment_changes(&self) -> bool {
        false
    }

    /// Runs immediate analysis on pending attachment changes (`before_validation`).
    #[doc(hidden)]
    fn analyze_attachments(&mut self) -> Result<()> {
        Ok(())
    }

    /// Persists pending attachment and blob records inside the save transaction (`after_save`).
    #[doc(hidden)]
    fn save_attachments(&mut self) -> Result<()> {
        Ok(())
    }

    /// Extracts pending attachment upload work to run in `after_commit_fallible` when inside an outer transaction.
    #[doc(hidden)]
    fn take_pending_attachment_uploads(&mut self) -> Option<Box<dyn FnOnce() -> Result<()>>> {
        None
    }

    /// Uploads pending attachment bytes after the top-level save transaction commits,
    /// keeping failed uploads on the record so a subsequent `save()` can retry them.
    #[doc(hidden)]
    fn upload_pending_attachments(&mut self) -> Result<()> {
        Ok(())
    }

    /// Assigns uploaded files or signed blob IDs from `Params` onto attachment attributes.
    #[doc(hidden)]
    fn assign_uploaded_files(&mut self, _attributes: &Params) {}

    // -- Querying ----------------------------------------------------------

    fn query() -> Relation<Self> {
        Relation::new()
    }

    /// `Post.unscoped`: a query without the `default_order`.
    fn unscoped() -> Relation<Self> {
        Relation::unscoped()
    }

    /// `Post.select(:id, :title)`: loads only these columns (see [`Relation::select`]).
    fn select(columns: &[&str]) -> Relation<Self> {
        Self::query().select(columns)
    }

    /// `Post.all`
    fn all() -> Result<Vec<Self>> {
        Self::query().load()
    }

    /// `Post.where("title LIKE ?", "%rust%")`
    fn where_(condition: &str, binds: &[&dyn ToValue]) -> Relation<Self> {
        Self::query().where_(condition, binds)
    }

    /// `Post.where(title: "Hello")`
    fn where_eq(column: &str, value: impl ToValue) -> Relation<Self> {
        Self::query().where_eq(column, value)
    }

    /// `Post.where.not(title: "Hello")`
    fn where_not(column: &str, value: impl ToValue) -> Relation<Self> {
        Self::query().where_not(column, value)
    }

    /// `Post.order(created_at: :desc)` is written `Post::order("created_at DESC")`.
    fn order(order: &str) -> Relation<Self> {
        Self::query().order(order)
    }

    /// `Post.order(Arel.sql("..."))`
    fn order_sql(sql: &str) -> Relation<Self> {
        Self::query().order_sql(sql)
    }

    fn limit(n: i64) -> Relation<Self> {
        Self::query().limit(n)
    }

    /// `Post.find(id)`, raising `RecordNotFound` (404) when missing.
    fn find(id: i64) -> Result<Self> {
        Self::query().where_eq("id", id).take()?.ok_or_else(|| Error::RecordNotFound(format!("Couldn't find {} with 'id'={id}", Self::MODEL_NAME)))
    }

    /// `Post.find_by(title: "Hello")`
    fn find_by(column: &str, value: impl ToValue) -> Result<Option<Self>> {
        Self::query().where_eq(column, value).take()
    }

    fn first() -> Result<Option<Self>> {
        Self::query().first()
    }

    fn last() -> Result<Option<Self>> {
        Self::query().last()
    }

    fn count() -> Result<i64> {
        Self::query().count()
    }

    fn exists(id: i64) -> Result<bool> {
        Self::query().where_eq("id", id).exists()
    }

    /// `Post.find_or_initialize_by(title: "Hello")`
    fn find_or_initialize_by(attributes: &[(&str, &dyn ToValue)]) -> Result<Self> {
        Self::query().find_or_initialize_by(attributes)
    }

    /// `Post.find_or_create_by!(title: "Hello")`
    fn find_or_create_by(attributes: &[(&str, &dyn ToValue)]) -> Result<Self> {
        Self::query().find_or_create_by(attributes)
    }

    /// `Post.none`
    fn none() -> Relation<Self> {
        Self::query().none()
    }

    /// `Post.pluck(:title)`
    fn pluck<T: FromValue>(column: &str) -> Result<Vec<T>> {
        Self::query().pluck(column)
    }

    /// `Post.find_each(batch_size: 1000) { }`
    fn find_each(batch_size: i64, f: impl FnMut(Self) -> Result<()>) -> Result<()> {
        Self::query().find_each(batch_size, f)
    }

    /// `Post.update_all(views: 0)`
    fn update_all(updates: &[(&str, &dyn ToValue)]) -> Result<usize> {
        Self::query().update_all(updates)
    }

    /// `Post.update_counters(id, comments_count: 1)`: adds to each counter
    /// in one UPDATE, skipping validations, callbacks and `updated_at`.
    fn update_counters(id: i64, counters: &[(&str, i64)]) -> Result<usize> {
        if counters.is_empty() {
            return Ok(0);
        }
        let mut sets = vec![];
        let mut binds = vec![];
        for (column, by) in counters {
            if !Self::COLUMNS.contains(column) {
                return Err(unknown_attribute::<Self>(column));
            }
            let quoted = quote_ident(column);
            sets.push(format!("{quoted} = COALESCE({quoted}, 0) + ?"));
            binds.push((column.to_string(), Value::Integer(*by)));
        }
        Self::query().where_eq("id", id).update_set(&sets.join(", "), binds)
    }

    /// `Post.reset_counters(id, :comments)`: recounts a `has_many` into its
    /// counter cache column.
    fn reset_counters<T: Model>(id: i64, association: Association<Self, T>) -> Result<()> {
        let AssociationKind::HasMany { foreign_key } = association.kind else {
            return Err(Error::Other(format!("reset_counters needs a has_many, not {}", association.name)));
        };
        let column = T::COUNTER_CACHES.iter().find(|(fk, _)| *fk == foreign_key).map_or_else(|| format!("{}_count", association.name), |(_, c)| c.to_string());
        let count = Relation::<T>::new().where_eq(foreign_key, id).count()?;
        Self::query().where_eq("id", id).update_all(&[(&column, &count)])?;
        Ok(())
    }

    /// `Post.insert_all([...])`: one multi-row INSERT, skipping validations,
    /// callbacks and rows that hit a unique index. Every row needs the same
    /// columns; `created_at`/`updated_at` are filled in when left out.
    /// Returns the number of rows inserted.
    fn insert_all(rows: &[&[(&str, &dyn ToValue)]]) -> Result<usize> {
        insert_rows::<Self>(rows, None)
    }

    /// `Post.upsert_all([...], unique_by: :slug)`: like `insert_all`, but a
    /// row matching an existing one on the `unique_by` columns (which need a
    /// unique index) updates it instead. Returns the rows inserted or updated.
    fn upsert_all(rows: &[&[(&str, &dyn ToValue)]], unique_by: &[&str]) -> Result<usize> {
        insert_rows::<Self>(rows, Some(unique_by))
    }

    // -- Building ----------------------------------------------------------

    /// `Post.new(post_params)`
    fn new(attributes: &Params) -> Self {
        let mut record = Self::default();
        record.assign_attributes(attributes);
        record
    }

    /// `Post.create!(post_params)`: returns the saved record, or
    /// `Error::RecordInvalid` when validation fails.
    fn create(attributes: &Params) -> Result<Self> {
        let mut record = Self::new(attributes);
        record.save()?;
        Ok(record)
    }

    fn assign_attributes(&mut self, attributes: &Params) {
        for (name, value) in attributes.iter().filter(|(name, _)| !name.ends_with("[]")) {
            self.assign_attribute(name, value);
        }
        self.assign_uploaded_files(attributes);
    }

    fn is_new_record(&self) -> bool {
        self.id() == 0
    }

    fn is_persisted(&self) -> bool {
        !self.is_new_record()
    }

    /// `Post.model_name.human`: translated singular model name (`activerecord.models.<model>`).
    fn human_model_name() -> String {
        crate::i18n::human_model_name(Self::PARAM_KEY, 1)
    }

    /// `Post.model_name.human(count: n)`.
    fn human_model_name_count(count: i64) -> String {
        crate::i18n::human_model_name(Self::PARAM_KEY, count)
    }

    /// `Post.human_attribute_name("title")`: translated attribute name
    /// (`activerecord.attributes.<model>.<attr>` -> `attributes.<attr>` -> `humanize`).
    fn human_attribute_name(attribute: &str) -> String {
        crate::i18n::human_attribute_name(Some(Self::PARAM_KEY), attribute)
    }

    /// Runs validations and returns the errors (empty when valid).
    fn errors(&self) -> Errors {
        let mut errors = Errors::for_model(Self::PARAM_KEY);
        self.validate_derived(&mut errors);
        self.validate(&mut errors);
        errors
    }

    fn is_valid(&self) -> bool {
        self.errors().is_empty()
    }

    // -- Dirty tracking ----------------------------------------------------

    /// `post.changed`: the columns that differ from what was loaded or last
    /// saved (for a new record, from the defaults).
    fn changed_attributes(&self) -> Vec<&'static str> {
        let original = self.dirty().original.clone().unwrap_or_else(|| Self::default().values());
        Self::COLUMNS.iter().zip(self.values()).zip(original).filter(|((_, now), was)| now != was).map(|((c, _), _)| *c).collect()
    }

    /// `post.changed?`
    fn changed(&self) -> bool {
        !self.changed_attributes().is_empty()
    }

    /// `post.will_save_change_to_attribute?(:title)`, for `before_*` callbacks.
    fn will_save_change_to(&self, attribute: &str) -> bool {
        self.changed_attributes().contains(&attribute)
    }

    /// `post.saved_changes.keys`: the columns the last save wrote.
    fn saved_changes(&self) -> &[&'static str] {
        &self.dirty().saved_changes
    }

    /// `post.saved_change_to_title?`, for `after_*` callbacks.
    fn saved_change_to(&self, attribute: &str) -> bool {
        self.saved_changes().contains(&attribute)
    }

    /// `post.attribute_before_last_save(:title)`; `None` after a create.
    fn attribute_before_last_save(&self, attribute: &str) -> Option<Value> {
        let i = Self::COLUMNS.iter().position(|c| *c == attribute)?;
        Some(self.dirty().before_last_save.as_ref()?[i].clone())
    }

    // -- Persistence -------------------------------------------------------

    /// `post.save`: validates, stamps timestamps, then INSERTs or UPDATEs.
    /// Returns `Error::RecordInvalid(errors)` when validation fails. When the
    /// save rolls back, the record is left as it was before, so it can be
    /// retried.
    fn save(&mut self) -> Result<()> {
        self.analyze_attachments()?;
        self.before_validation()?;
        let errors = self.errors();
        if !errors.is_empty() {
            return Err(Error::RecordInvalid(errors));
        }
        self.create_or_update()
    }

    /// `save(validate: false)`: callbacks and the write, without validations.
    #[doc(hidden)]
    fn create_or_update(&mut self) -> Result<()> {
        let before = self.clone();
        let nested = OPEN_TRANSACTIONS.get() > 0;
        let result = transaction(|| {
            let creating = self.is_new_record();
            self.before_save()?;
            if creating {
                self.before_create()?;
            } else {
                self.before_update()?;
            }
            self.persist(creating)?;
            self.sync_belongs_to(if creating { Write::Create } else { Write::Update })?;
            if creating {
                self.after_create()?;
            } else {
                self.after_update()?;
            }
            self.after_save()?;
            self.save_attachments()?;
            if nested && let Some(upload) = self.take_pending_attachment_uploads() {
                after_commit_fallible(upload)?;
            }
            if Self::HAS_CALLBACKS {
                let record = self.clone();
                after_commit(move || {
                    let specific = if creating { record.after_create_commit() } else { record.after_update_commit() };
                    if let Err(err) = specific {
                        crate::log(format!("after_commit failed: {err}"));
                    }
                    record.after_commit()
                })?;
            }
            Ok(())
        });
        if result.is_err() {
            *self = before;
            return result;
        }
        if !nested {
            self.upload_pending_attachments()?;
        }
        Ok(())
    }

    /// The INSERT/UPDATE behind `save`, without validations or callbacks.
    /// An UPDATE writes only the changed columns, and is skipped (along with
    /// `updated_at`) when nothing changed. With a `lock_version` column it
    /// also checks and bumps that, returning `StaleObject` when another save
    /// got there first.
    #[doc(hidden)]
    fn persist(&mut self, creating: bool) -> Result<()> {
        let tracked = self.dirty().original.is_some();
        let missing = self.dirty().missing.clone();
        if let Some(column) = missing.iter().find(|c| **c == "id" || self.changed_attributes().contains(c)) {
            return Err(Error::MissingAttribute(format!("missing attribute '{column}' for {}", Self::MODEL_NAME)));
        }
        if !creating && tracked && !self.changed() {
            self.dirty_mut().saved_changes.clear();
            return Ok(());
        }
        self.set_timestamps(crate::now(), creating);
        let lock = if creating { None } else { lock_version(self) };
        if let Some(version) = lock {
            self.assign_attribute(LOCK_COLUMN, &(version + 1).to_string());
        }
        let changed: Vec<&'static str> = self.changed_attributes().into_iter().filter(|c| !missing.contains(c)).collect();
        let values = self.values();
        let mut binds: Vec<(String, Value)> = Self::COLUMNS
            .iter()
            .zip(values.iter())
            .filter(|(c, _)| creating || !tracked || changed.contains(c))
            .map(|(c, v)| (c.to_string(), v.clone()))
            .collect();
        let cols = binds.iter().map(|(c, _)| quote_ident(c)).collect::<Vec<_>>();
        let started = Instant::now();
        if creating {
            let placeholders = vec!["?"; cols.len()].join(", ");
            let sql = format!("INSERT INTO \"{}\" ({}) VALUES ({placeholders}) RETURNING \"id\"", Self::TABLE, cols.join(", "));
            let id: i64 = with_connection(|c| c.query_row(&sql, &bind_values(&binds)))?;
            log_sql(&format!("{} Create", Self::MODEL_NAME), &sql, &binds, started);
            self.set_id(id);
        } else {
            let sets = cols.iter().map(|c| format!("{c} = ?")).collect::<Vec<_>>().join(", ");
            let mut sql = format!("UPDATE \"{}\" SET {sets} WHERE \"{}\".\"id\" = ?", Self::TABLE, Self::TABLE);
            binds.push(("id".into(), Value::Integer(self.id())));
            if let Some(version) = lock {
                sql.push_str(&format!(" AND \"{}\".\"{LOCK_COLUMN}\" = ?", Self::TABLE));
                binds.push((LOCK_COLUMN.into(), Value::Integer(version)));
            }
            let updated = with_connection(|c| c.execute(&sql, &bind_values(&binds)))?;
            log_sql(&format!("{} Update", Self::MODEL_NAME), &sql, &binds, started);
            if lock.is_some() && updated == 0 {
                return Err(Error::StaleObject(format!("Attempted to update a stale object: {}.", Self::MODEL_NAME)));
            }
        }
        let dirty = self.dirty_mut();
        dirty.saved_changes = changed;
        dirty.before_last_save = dirty.original.replace(values);
        Ok(())
    }

    /// `post.update(post_params)`
    fn update(&mut self, attributes: &Params) -> Result<()> {
        self.assign_attributes(attributes);
        self.save()
    }

    /// `post.update_attribute(:title, "x")`: assigns and saves without
    /// validations. Callbacks still run.
    fn update_attribute(&mut self, column: &str, value: impl ToValue) -> Result<()> {
        self.set_value(column, &value.to_value())?;
        self.create_or_update()
    }

    /// `post.update_columns(views: 0)`: one UPDATE of these columns, skipping
    /// validations, callbacks and `updated_at`.
    fn update_columns(&mut self, updates: &[(&str, &dyn ToValue)]) -> Result<()> {
        if self.is_new_record() {
            return Err(Error::Other(format!("can't update columns of a new {}", Self::MODEL_NAME)));
        }
        let mut record = self.clone();
        for (column, value) in updates {
            record.set_value(column, &value.to_value())?;
        }
        Self::query().where_eq("id", self.id()).update_all(updates)?;
        *self = record;
        mark_saved(self, updates.iter().map(|(c, _)| *c));
        Ok(())
    }

    /// `post.update_column(:views, 0)`
    fn update_column(&mut self, column: &str, value: impl ToValue) -> Result<()> {
        self.update_columns(&[(column, &value)])
    }

    /// `post.increment!(:views, by)`: adds `by` in the database, so
    /// concurrent increments all count. Skips validations, callbacks and
    /// `updated_at`.
    fn increment(&mut self, column: &str, by: i64) -> Result<()> {
        if self.is_new_record() {
            return Err(Error::Other(format!("can't increment a new {}", Self::MODEL_NAME)));
        }
        let current: Option<i64> = FromValue::from_value(&column_value(self, column)?).map_err(Error::Database)?;
        let mut record = self.clone();
        record.set_value(column, &Value::Integer(current.unwrap_or(0) + by))?;
        Self::update_counters(self.id(), &[(column, by)])?;
        *self = record;
        mark_saved(self, [column]);
        Ok(())
    }

    /// `post.decrement!(:views, by)`
    fn decrement(&mut self, column: &str, by: i64) -> Result<()> {
        self.increment(column, -by)
    }

    /// `post.toggle!(:published)`: flips a boolean and saves it without
    /// validations.
    fn toggle(&mut self, column: &str) -> Result<()> {
        let current = bool::from_value(&column_value(self, column)?).map_err(Error::Database)?;
        self.update_attribute(column, !current)
    }

    /// `post.touch`: sets `updated_at` to now, skipping validations and
    /// callbacks. Does nothing without an `updated_at` column.
    fn touch(&mut self) -> Result<()> {
        if !Self::COLUMNS.contains(&"updated_at") {
            return Ok(());
        }
        self.update_column("updated_at", crate::now())
    }

    /// `post.destroy`
    fn destroy(&self) -> Result<()> {
        transaction(|| {
            self.before_destroy()?;
            self.destroy_dependents()?;
            let lock = lock_version(self);
            match delete_row(self, lock)? {
                0 if lock.is_some() => return Err(Error::StaleObject(format!("Attempted to destroy a stale object: {}.", Self::MODEL_NAME))),
                0 => {}
                _ => self.sync_belongs_to(Write::Destroy)?,
            }
            self.after_destroy()?;
            if Self::HAS_CALLBACKS {
                let record = self.clone();
                after_commit(move || {
                    if let Err(err) = record.after_destroy_commit() {
                        crate::log(format!("after_commit failed: {err}"));
                    }
                    record.after_commit()
                })?;
            }
            Ok(())
        })
    }

    /// `post.delete`: one DELETE, skipping callbacks and dependents.
    fn delete(&self) -> Result<()> {
        delete_row(self, None).map(|_| ())
    }

    fn reload(&self) -> Result<Self> {
        clear_query_cache();
        uncached(|| Self::find(self.id()))
    }

    /// `post.with_lock { }`: reloads the record with `SELECT ... FOR UPDATE`
    /// and runs `f` in a transaction, so other locking reads wait for it.
    fn with_lock<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        transaction(|| {
            let id = self.id();
            *self = Self::query()
                .where_eq("id", id)
                .lock()
                .first()?
                .ok_or_else(|| Error::RecordNotFound(format!("Couldn't find {} with 'id'={id}", Self::MODEL_NAME)))?;
            f(self)
        })
    }
}

/// `ActiveRecord::Base.locking_column`
const LOCK_COLUMN: &str = "lock_version";

fn lock_version<M: Model>(record: &M) -> Option<i64> {
    if record.dirty().missing.contains(&LOCK_COLUMN) {
        return None;
    }
    let i = M::COLUMNS.iter().position(|c| *c == LOCK_COLUMN)?;
    match record.values().swap_remove(i) {
        Value::Integer(n) => Some(n),
        _ => None,
    }
}

fn column_value<M: Model>(record: &M, column: &str) -> Result<Value> {
    let i = M::COLUMNS.iter().position(|c| *c == column).ok_or_else(|| unknown_attribute::<M>(column))?;
    Ok(record.values().swap_remove(i))
}

fn unknown_attribute<M: Model>(column: &str) -> Error {
    Error::UnknownAttributeReference(format!("unknown attribute '{column}' for {}", M::MODEL_NAME))
}

/// Records `columns` as written, so they no longer count as changed.
fn mark_saved<'a, M: Model>(record: &mut M, columns: impl IntoIterator<Item = &'a str>) {
    let values = record.values();
    if let Some(original) = record.dirty_mut().original.as_mut() {
        for column in columns {
            if let Some(i) = M::COLUMNS.iter().position(|c| *c == column) {
                original[i] = values[i].clone();
            }
        }
    }
}

/// The write `sync_belongs_to` follows.
#[doc(hidden)]
#[derive(Clone, Copy, PartialEq)]
pub enum Write {
    Create,
    Update,
    Destroy,
}

/// `belongs_to ..., counter_cache: true, touch: true`: after `record` is
/// saved or destroyed, moves its parent's counter and touches the parents it
/// left and points at. An update only moves the counter when the foreign
/// key's value before the save is known.
#[doc(hidden)]
pub fn sync_belongs_to<C: Model, P: Model>(record: &C, foreign_key: &str, counter_cache: Option<&str>, touch: bool, write: Write) -> Result<()> {
    let id = |v: Option<Value>| match v {
        Some(Value::Integer(id)) => Some(id),
        _ => None,
    };
    let current = id(Some(column_value(record, foreign_key)?));
    let (from, to) = match write {
        Write::Destroy => (current, None),
        _ if !record.saved_change_to(foreign_key) => (None, None),
        Write::Create => (None, current),
        Write::Update => match record.attribute_before_last_save(foreign_key) {
            Some(before) => (id(Some(before)), current),
            None => (None, None),
        },
    };
    if let Some(column) = counter_cache {
        for (parent, by) in [(from, -1), (to, 1)] {
            if let Some(parent) = parent {
                P::update_counters(parent, &[(column, by)])?;
            }
        }
    }
    if touch && P::COLUMNS.contains(&"updated_at") && (write == Write::Destroy || !record.saved_changes().is_empty()) {
        let mut ids: Vec<i64> = [from, current].into_iter().flatten().collect();
        ids.dedup();
        P::query().where_in("id", &ids).update_all(&[("updated_at", &crate::now())])?;
    }
    Ok(())
}

/// The INSERT behind `insert_all` and, with `unique_by`, `upsert_all`.
fn insert_rows<M: Model>(rows: &[&[(&str, &dyn ToValue)]], unique_by: Option<&[&str]>) -> Result<usize> {
    let Some(first) = rows.first() else {
        return Ok(0);
    };
    let given: Vec<&str> = first.iter().map(|(c, _)| *c).collect();
    for column in given.iter().chain(unique_by.unwrap_or_default()) {
        if *column != "id" && !M::COLUMNS.contains(column) {
            return Err(unknown_attribute::<M>(column));
        }
    }
    let stamps: Vec<&str> = ["created_at", "updated_at"].into_iter().filter(|c| M::COLUMNS.contains(c) && !given.contains(c)).collect();
    let now = crate::now().to_value();
    let mismatch = || Error::Other(format!("{} insert_all rows must all have the same columns", M::MODEL_NAME));
    let mut binds = vec![];
    for row in rows {
        if row.len() != given.len() {
            return Err(mismatch());
        }
        for column in &given {
            let (_, value) = row.iter().find(|(c, _)| c == column).ok_or_else(mismatch)?;
            binds.push((column.to_string(), value.to_value()));
        }
        binds.extend(stamps.iter().map(|c| (c.to_string(), now.clone())));
    }
    let columns: Vec<&str> = given.iter().chain(&stamps).copied().collect();
    let conflict = match unique_by {
        None => "ON CONFLICT DO NOTHING".to_string(),
        Some(keys) => {
            let target = keys.iter().map(|k| quote_ident(k)).collect::<Vec<_>>().join(", ");
            let sets: Vec<String> = columns
                .iter()
                .filter(|c| !keys.contains(c) && (**c != "created_at" || !stamps.contains(c)))
                .map(|c| format!("{0} = excluded.{0}", quote_ident(c)))
                .collect();
            if sets.is_empty() { format!("ON CONFLICT ({target}) DO NOTHING") } else { format!("ON CONFLICT ({target}) DO UPDATE SET {}", sets.join(", ")) }
        }
    };
    let row_sql = format!("({})", vec!["?"; columns.len()].join(", "));
    let sql = format!(
        "INSERT INTO {} ({}) VALUES {} {conflict}",
        quote_ident(M::TABLE),
        columns.iter().map(|c| quote_ident(c)).collect::<Vec<_>>().join(", "),
        vec![row_sql; rows.len()].join(", ")
    );
    let started = Instant::now();
    let n = with_connection(|c| c.execute(&sql, &bind_values(&binds)))?;
    log_sql(&format!("{} Bulk {}", M::MODEL_NAME, if unique_by.is_some() { "Upsert" } else { "Insert" }), &sql, &binds, started);
    Ok(n)
}

fn bind_values(binds: &[(String, Value)]) -> Vec<Value> {
    binds.iter().map(|(_, v)| v.clone()).collect()
}

fn delete_row<M: Model>(record: &M, lock: Option<i64>) -> Result<usize> {
    let mut sql = format!("DELETE FROM \"{}\" WHERE \"{}\".\"id\" = ?", M::TABLE, M::TABLE);
    let mut binds = vec![("id".to_string(), Value::Integer(record.id()))];
    if let Some(version) = lock {
        sql.push_str(&format!(" AND \"{}\".\"{LOCK_COLUMN}\" = ?", M::TABLE));
        binds.push((LOCK_COLUMN.into(), Value::Integer(version)));
    }
    let started = Instant::now();
    let n = with_connection(|c| c.execute(&sql, &bind_values(&binds)))?;
    log_sql(&format!("{} Destroy", M::MODEL_NAME), &sql, &binds, started);
    Ok(n)
}

// ---------------------------------------------------------------------------
// Relation
// ---------------------------------------------------------------------------

/// A lazy, chainable query: `Post::where_eq("published", true).order("created_at DESC").limit(10).load()`.
pub struct Relation<M> {
    wheres: Vec<String>,
    binds: Vec<(String, Value)>,
    order: Option<String>,
    unsafe_order: Option<String>,
    /// Whether `order` is the model's `default_order`.
    default_order: bool,
    select: Option<Vec<&'static str>>,
    unknown_select: Option<String>,
    limit: Option<i64>,
    offset: Option<i64>,
    /// Attributes new records built through this relation get (`post.comments.build`).
    scope: Vec<(String, String)>,
    joins: Vec<String>,
    includes: Vec<Box<dyn Preload<M>>>,
    lock: bool,
    distinct: bool,
    _model: PhantomData<M>,
}

impl<M: Model> Relation<M> {
    /// A query over every row, in the model's `default_order` if it has one.
    pub fn new() -> Self {
        let Some(order) = M::DEFAULT_ORDER else {
            return Self::unscoped();
        };
        let mut rel = Self::unscoped().order(&qualified_order(M::TABLE, order));
        rel.default_order = true;
        rel
    }

    /// A query over every row, without the model's `default_order`.
    pub fn unscoped() -> Self {
        Self {
            wheres: vec![],
            binds: vec![],
            order: None,
            unsafe_order: None,
            default_order: false,
            select: None,
            unknown_select: None,
            limit: None,
            offset: None,
            scope: vec![],
            joins: vec![],
            includes: vec![],
            lock: false,
            distinct: false,
            _model: PhantomData,
        }
    }

    pub fn where_(mut self, condition: &str, binds: &[&dyn ToValue]) -> Self {
        self.wheres.push(format!("({condition})"));
        self.binds.extend(binds.iter().map(|b| ("?".to_string(), b.to_value())));
        self
    }

    pub fn where_eq(mut self, column: &str, value: impl ToValue) -> Self {
        match value.to_value() {
            Value::Null => self.wheres.push(format!("{}.{} IS NULL", quote_ident(M::TABLE), quote_ident(column))),
            val => {
                self.wheres.push(format!("{}.{} = ?", quote_ident(M::TABLE), quote_ident(column)));
                self.binds.push((column.to_string(), val));
            }
        }
        self
    }

    /// `Post.where.not(title: "Hello")`
    pub fn where_not(mut self, column: &str, value: impl ToValue) -> Self {
        match value.to_value() {
            Value::Null => self.wheres.push(format!("{}.{} IS NOT NULL", quote_ident(M::TABLE), quote_ident(column))),
            val => {
                self.wheres.push(format!("NOT ({}.{} = ?)", quote_ident(M::TABLE), quote_ident(column)));
                self.binds.push((column.to_string(), val));
            }
        }
        self
    }

    /// `Post.where(a).or(Post.where(b))`: rows matching either relation's
    /// conditions. Only `other`'s conditions are used, not its order,
    /// limit or joins.
    pub fn or(mut self, other: Self) -> Self {
        let all = |wheres: &[String]| if wheres.is_empty() { "1=1".to_string() } else { wheres.join(" AND ") };
        self.wheres = vec![format!("(({}) OR ({}))", all(&self.wheres), all(&other.wheres))];
        self.binds.extend(other.binds);
        self
    }

    /// `Post.none`: matches no rows.
    pub fn none(mut self) -> Self {
        self.wheres.push("1=0".into());
        self
    }

    /// `Post.distinct`: `SELECT DISTINCT`, for `load`, `pluck`, `count` and
    /// the aggregates.
    pub fn distinct(mut self) -> Self {
        self.distinct = true;
        self
    }

    /// Restricts to `column = value` and stamps it onto records built from
    /// this relation. Backs the `has_many` methods.
    pub fn scoped(self, column: &str, value: i64) -> Self {
        let mut rel = self.where_eq(column, value);
        rel.scope.push((column.to_string(), value.to_string()));
        rel
    }

    /// Like [`scoped`](Self::scoped) for a text column, such as the
    /// `commentable_type` of `has_many :comments, as: :commentable`.
    pub fn scoped_text(self, column: &str, value: &str) -> Self {
        let mut rel = self.where_eq(column, value);
        rel.scope.push((column.to_string(), value.to_string()));
        rel
    }

    /// `post.comments.build(comment_params)`
    pub fn build(&self, attributes: &Params) -> M {
        let mut record = M::new(attributes);
        for (k, v) in &self.scope {
            record.assign_attribute(k, v);
        }
        record
    }

    /// `post.comments.create(comment_params)`
    pub fn create(&self, attributes: &Params) -> Result<M> {
        let mut record = self.build(attributes);
        record.save()?;
        Ok(record)
    }

    /// `find_or_initialize_by(title: "x")`: the first match, or a new
    /// unsaved record with these attributes (and the relation's scope).
    pub fn find_or_initialize_by(self, attributes: &[(&str, &dyn ToValue)]) -> Result<M> {
        let mut rel = self.conditions();
        for (column, value) in attributes {
            rel = rel.where_eq(column, value);
        }
        if let Some(found) = rel.take()? {
            return Ok(found);
        }
        let mut record = self.build(&Params::default());
        for (column, value) in attributes {
            record.set_value(column, &value.to_value())?;
        }
        Ok(record)
    }

    /// `find_or_create_by!(title: "x")`: the first match, or a record
    /// created with these attributes. `RecordInvalid` if that fails
    /// validation.
    pub fn find_or_create_by(self, attributes: &[(&str, &dyn ToValue)]) -> Result<M> {
        let mut record = self.find_or_initialize_by(attributes)?;
        if record.is_new_record() {
            record.save()?;
        }
        Ok(record)
    }

    /// Column names, each with optional `ASC`/`DESC` and `NULLS FIRST`/`LAST`:
    /// `"posts.created_at DESC, id"`. Anything else fails when the query runs,
    /// so a request param can't inject SQL; use [`order_sql`](Self::order_sql)
    /// for expressions.
    pub fn order(mut self, order: &str) -> Self {
        match safe_order(order) {
            Some(sql) => self.order = Some(sql),
            None => self.unsafe_order = Some(order.to_string()),
        }
        self.default_order = false;
        self
    }

    /// `order(Arel.sql("..."))`: raw SQL, never from user input.
    pub fn order_sql(mut self, sql: &str) -> Self {
        self.order = Some(sql.to_string());
        self.default_order = false;
        self
    }

    /// `Post.select(:id, :title)`: loads only these columns, leaving the
    /// rest at their defaults. Saving such a record writes only the loaded
    /// columns, and returns `MissingAttribute` if one left out (or `id`)
    /// is needed. Anything but column names fails when the query runs,
    /// like `order`.
    pub fn select(mut self, columns: &[&str]) -> Self {
        let known: Option<Vec<&'static str>> = columns.iter().map(|c| std::iter::once(&"id").chain(M::COLUMNS).find(|k| *k == c).copied()).collect();
        match known {
            Some(known) => self.select = Some(known),
            None => self.unknown_select = Some(columns.join(", ")),
        }
        self
    }

    pub fn limit(mut self, n: i64) -> Self {
        self.limit = Some(n);
        self
    }

    pub fn offset(mut self, n: i64) -> Self {
        self.offset = Some(n);
        self
    }

    /// `Post.where(id: [1, 2, 3])` is `Post::query().where_in("id", &[1, 2, 3])`.
    pub fn where_in(self, column: &str, ids: &[i64]) -> Self {
        let expr = format!("{}.{}", quote_ident(M::TABLE), quote_ident(column));
        self.where_in_expr(&expr, ids)
    }

    /// `IN (...)` against any SQL expression, such as a joined table's column.
    pub fn where_in_expr(mut self, expr: &str, ids: &[i64]) -> Self {
        if ids.is_empty() {
            self.wheres.push("1=0".into());
        } else {
            self.wheres.push(format!("{expr} IN ({})", vec!["?"; ids.len()].join(", ")));
            self.binds.extend(ids.iter().map(|id| (expr.trim_matches('"').rsplit("\".\"").next().unwrap_or("id").to_string(), Value::Integer(*id))));
        }
        self
    }

    /// `Post.lock`: `SELECT ... FOR UPDATE` on Postgres, so other locking
    /// reads of the rows wait until this transaction ends. SQLite locks the
    /// whole database on write instead, so there it adds nothing.
    pub fn lock(mut self) -> Self {
        self.lock = true;
        self
    }

    /// `joins("INNER JOIN ...")`, as raw SQL.
    pub fn joins(mut self, sql: &str) -> Self {
        self.joins.push(sql.to_string());
        self
    }

    /// `Post.includes(:comments)`: preload an association for every record,
    /// one query per association. Finish with `load_included()`.
    pub fn includes(mut self, association: impl Preload<M> + 'static) -> Self {
        self.includes.push(Box::new(association));
        self
    }

    /// Loads the records with their `includes` attached.
    pub fn load_included(mut self) -> Result<Vec<Loaded<M>>> {
        let preloads = std::mem::take(&mut self.includes);
        let records = self.load()?;
        crate::assoc::attach(records, &preloads)
    }

    fn check(&self) -> Result<()> {
        if let Some(columns) = &self.unknown_select {
            return Err(Error::UnknownAttributeReference(format!("select({columns:?}) names a column {} doesn't have", M::MODEL_NAME)));
        }
        match &self.unsafe_order {
            Some(o) => Err(Error::UnknownAttributeReference(format!(
                "Dangerous query method called with non-attribute argument: {o:?}. Use order_sql for known-safe SQL."
            ))),
            None => Ok(()),
        }
    }

    fn where_sql(&self) -> String {
        if self.wheres.is_empty() { String::new() } else { format!(" WHERE {}", self.wheres.join(" AND ")) }
    }

    fn sql_from(&self) -> String {
        let joins: String = self.joins.iter().map(|j| format!(" {j}")).collect();
        format!(" FROM \"{}\"{joins}{}", M::TABLE, self.where_sql())
    }

    pub fn to_sql(&self) -> String {
        let table = quote_ident(M::TABLE);
        match &self.select {
            Some(columns) => self.select_sql(&columns.iter().map(|c| format!("{table}.{}", quote_ident(c))).collect::<Vec<_>>().join(", ")),
            None => self.select_sql(&format!("{table}.*")),
        }
    }

    /// `Post.where(...).cache_key`: stable query key (`"posts/query-<digest>"`)
    /// without hitting the database, matching Rails' `collection_cache_versioning`.
    pub fn cache_key(&self) -> Result<String> {
        use sha2::{Digest, Sha256};

        self.check()?;
        let mut hasher = Sha256::new();
        let sql = self.to_sql();
        hasher.update((sql.len() as u64).to_le_bytes());
        hasher.update(sql.as_bytes());
        hasher.update((self.binds.len() as u64).to_le_bytes());
        for (col, val) in &self.binds {
            hasher.update((col.len() as u64).to_le_bytes());
            hasher.update(col.as_bytes());
            hash_bind_value(&mut hasher, val);
        }
        let digest = hex::encode(&hasher.finalize()[..16]);
        Ok(format!("{}/query-{digest}", M::TABLE))
    }

    /// `Post.where(...).cache_version`: computes `"<count>-<max_updated_at>"`
    /// (or `"<count>"` when empty or the model has no `updated_at` column) in one
    /// aggregate query without loading rows.
    pub fn cache_version(&self) -> Result<Option<String>> {
        self.check()?;
        let has_updated_at = M::COLUMNS.contains(&"updated_at");
        let table = quote_ident(M::TABLE);
        let values = bind_values(&self.binds);
        let started = Instant::now();

        let sql = if self.limit.is_none() && self.offset.is_none() && !self.distinct {
            let select = if has_updated_at { format!("COUNT(*), MAX({table}.\"updated_at\")") } else { "COUNT(*)".to_string() };
            format!("SELECT {select}{}", self.sql_from())
        } else {
            let select = if has_updated_at { "COUNT(*), MAX(\"__nails_sub\".\"updated_at\")" } else { "COUNT(*)" };
            // Select full row columns under `DISTINCT` so tied timestamps do not collapse
            // distinct records and PostgreSQL `ORDER BY` stays valid. Drop `ORDER BY` when
            // unpaginated, matching `Relation::count`.
            let inner_select = if self.distinct {
                format!("{table}.*")
            } else if has_updated_at {
                format!("{table}.\"updated_at\"")
            } else {
                "1 AS one".to_string()
            };
            let inner = if self.limit.is_none() && self.offset.is_none() {
                let distinct = if self.distinct { "DISTINCT " } else { "" };
                format!("SELECT {distinct}{inner_select}{}", self.sql_from())
            } else {
                self.select_sql(&inner_select)
            };
            format!("SELECT {select} FROM ({inner}) AS \"__nails_sub\"")
        };
        let (rows, cached) = with_connection(|c| c.query_with_status(&sql, &values))?;
        log_sql_with_cache(&format!("{} Cache Version", M::MODEL_NAME), &sql, &self.binds, started, cached);
        let Some(row) = rows.first() else {
            return Ok(Some("0".to_string()));
        };
        let count: i64 = row.get_index(0)?;
        if count == 0 || !has_updated_at {
            return Ok(Some(count.to_string()));
        }
        let max_updated: Option<DateTime> = row.get_index(1)?;
        Ok(Some(match max_updated {
            Some(dt) => format!("{count}-{}", dt.strftime("%Y%m%d%H%M%S%6f")),
            None => count.to_string(),
        }))
    }

    /// `Post.where(...).cache_key_with_version`: `"<table>/query-<digest>-<version>"`.
    pub fn cache_key_with_version(&self) -> Result<String> {
        let key = self.cache_key()?;
        Ok(match self.cache_version()? {
            Some(version) => format!("{key}-{version}"),
            None => key,
        })
    }

    /// Computes a recyclable [`CollectionCacheKey`] (implementing [`crate::CacheKey`])
    /// that can be passed directly to `nails::cache::fetch(&key, ...)`.
    pub fn to_cache_key(&self) -> Result<CollectionCacheKey> {
        Ok(CollectionCacheKey { key: self.cache_key()?, version: self.cache_version()? })
    }

    fn select_sql(&self, select: &str) -> String {
        let distinct = if self.distinct { "DISTINCT " } else { "" };
        format!("SELECT {distinct}{select}{}{}", self.sql_from(), self.tail())
    }

    /// ORDER BY, LIMIT and OFFSET.
    fn tail(&self) -> String {
        let mut sql = String::new();
        if let Some(o) = &self.order {
            sql.push_str(&format!(" ORDER BY {o}"));
        }
        if let Some(l) = self.limit {
            sql.push_str(&format!(" LIMIT {l}"));
        }
        if let Some(o) = self.offset {
            if self.limit.is_none() && matches!(database_config(), Some(Config::Sqlite(_))) {
                sql.push_str(" LIMIT -1");
            }
            sql.push_str(&format!(" OFFSET {o}"));
        }
        sql
    }

    pub fn load(self) -> Result<Vec<M>> {
        self.check()?;
        let mut sql = self.to_sql();
        let started = Instant::now();
        let values: Vec<Value> = self.binds.iter().map(|(_, v)| v.clone()).collect();
        let (rows, cached) = with_connection(|c| {
            if self.lock && c.dialect() == Dialect::Postgres {
                sql.push_str(" FOR UPDATE");
            }
            let (raw, cached) = if self.lock { uncached(|| c.query_with_status(&sql, &values))? } else { c.query_with_status(&sql, &values)? };
            let records = raw.iter().map(|row| self.record(row)).collect::<Result<Vec<M>>>()?;
            Ok((records, cached))
        })?;
        log_sql_with_cache(&format!("{} Load", M::MODEL_NAME), &sql, &self.binds, started, cached);
        Ok(rows)
    }

    fn record(&self, row: &Row) -> Result<M> {
        let Some(selected) = &self.select else {
            return M::from_row(row);
        };
        let mut record = M::default();
        for (i, column) in selected.iter().enumerate() {
            let value: Value = row.get_index(i)?;
            if *column == "id" {
                record.set_id(i64::from_value(&value).map_err(Error::Database)?);
            } else {
                record.set_value(column, &value)?;
            }
        }
        let missing = std::iter::once(&"id").chain(M::COLUMNS).filter(|c| !selected.contains(c)).copied().collect();
        *record.dirty_mut() = Dirty { missing, ..Dirty::loaded(record.values()) };
        Ok(record)
    }

    /// Loads records with the value of `owner_expr` alongside each, for
    /// grouping preloaded associations by owner.
    pub(crate) fn load_pairs(self, owner_expr: &str) -> Result<Vec<(i64, M)>> {
        self.check()?;
        let sql = self.select_sql(&format!("\"{}\".*, {owner_expr} AS \"__nails_owner\"", M::TABLE));
        let started = Instant::now();
        let values: Vec<Value> = self.binds.iter().map(|(_, v)| v.clone()).collect();
        let (rows, cached) = with_connection(|c| {
            let (raw, cached) = c.query_with_status(&sql, &values)?;
            let pairs = raw.iter().map(|r| Ok((r.get("__nails_owner")?, M::from_row(r)?))).collect::<Result<Vec<_>>>()?;
            Ok((pairs, cached))
        })?;
        log_sql_with_cache(&format!("{} Load", M::MODEL_NAME), &sql, &self.binds, started, cached);
        Ok(rows)
    }

    /// `Post.where(...).ids`
    pub fn ids(self) -> Result<Vec<i64>> {
        self.pluck("id")
    }

    /// `Post.pluck(:title)`: one column, without loading records. Takes a
    /// column name, optionally `table.column`, like `order`.
    pub fn pluck<T: FromValue>(self, column: &str) -> Result<Vec<T>> {
        let column = column_sql::<M>(column)?;
        self.select_rows(&column)?.iter().map(|r| r.get_index(0)).collect()
    }

    /// `Post.pluck(:id, :title)`, for two columns.
    pub fn pluck2<A: FromValue, B: FromValue>(self, a: &str, b: &str) -> Result<Vec<(A, B)>> {
        let select = format!("{}, {}", column_sql::<M>(a)?, column_sql::<M>(b)?);
        self.select_rows(&select)?.iter().map(|r| Ok((r.get_index(0)?, r.get_index(1)?))).collect()
    }

    /// `Post.pick(:title)`: the column from the first row matched.
    pub fn pick<T: FromValue>(self, column: &str) -> Result<Option<T>> {
        Ok(self.limit(1).pluck(column)?.into_iter().next())
    }

    fn select_rows(&self, select: &str) -> Result<Vec<Row>> {
        self.check()?;
        let sql = self.select_sql(select);
        let started = Instant::now();
        let (rows, cached) = with_connection(|c| c.query_with_status(&sql, &bind_values(&self.binds)))?;
        log_sql_with_cache(&format!("{} Pluck", M::MODEL_NAME), &sql, &self.binds, started, cached);
        Ok(rows)
    }

    /// `Post.where(...).update_all(views: 0)`: one UPDATE, skipping
    /// validations, callbacks and `updated_at`. Returns the number of rows
    /// updated.
    pub fn update_all(self, updates: &[(&str, &dyn ToValue)]) -> Result<usize> {
        if updates.is_empty() {
            return Ok(0);
        }
        let mut sets = vec![];
        let mut binds = vec![];
        for (column, value) in updates {
            if !M::COLUMNS.contains(column) {
                return Err(unknown_attribute::<M>(column));
            }
            sets.push(format!("{} = ?", quote_ident(column)));
            binds.push((column.to_string(), value.to_value()));
        }
        self.update_set(&sets.join(", "), binds)
    }

    fn update_set(self, sets: &str, mut binds: Vec<(String, Value)>) -> Result<usize> {
        self.check()?;
        let sql = format!("UPDATE \"{0}\" SET {sets} WHERE \"id\" IN ({1})", M::TABLE, self.select_sql(&format!("\"{}\".\"id\"", M::TABLE)));
        binds.extend(self.binds);
        let started = Instant::now();
        let n = with_connection(|c| c.execute(&sql, &bind_values(&binds)))?;
        log_sql(&format!("{} Update All", M::MODEL_NAME), &sql, &binds, started);
        Ok(n)
    }

    /// `find_each`: calls `f` with each record, loading `batch_size` at a
    /// time (see [`find_in_batches`](Self::find_in_batches)).
    pub fn find_each(self, batch_size: i64, mut f: impl FnMut(M) -> Result<()>) -> Result<()> {
        self.find_in_batches(batch_size, |batch| batch.into_iter().try_for_each(&mut f))
    }

    /// `find_in_batches`: loads `batch_size` records at a time in id order,
    /// each batch starting after the last id of the one before, so rows
    /// added or deleted meanwhile don't shift it. Order and limit are
    /// ignored.
    pub fn find_in_batches(self, batch_size: i64, f: impl FnMut(Vec<M>) -> Result<()>) -> Result<()> {
        self.each_batch(batch_size, Self::load, M::id, f)
    }

    /// `in_batches`: like `find_in_batches`, but yields a relation over each
    /// batch's ids, for `update_all` or `delete_all` in chunks.
    pub fn in_batches(self, batch_size: i64, mut f: impl FnMut(Relation<M>) -> Result<()>) -> Result<()> {
        self.each_batch(batch_size, Self::ids, |id| *id, |ids| f(Self::new().where_in("id", &ids)))
    }

    fn each_batch<T>(
        mut self,
        size: i64,
        load: impl Fn(Self) -> Result<Vec<T>>,
        id: impl Fn(&T) -> i64,
        mut f: impl FnMut(Vec<T>) -> Result<()>,
    ) -> Result<()> {
        self.check()?;
        // Each batch starts after the last id, so without it every batch would restart at 0.
        if let Some(select) = self.select.as_mut().filter(|s| !s.contains(&"id")) {
            select.insert(0, "id");
        }
        let column = format!("{}.\"id\"", quote_ident(M::TABLE));
        let mut after = None;
        loop {
            let mut rel = self.conditions().order_sql(&format!("{column} ASC")).limit(size);
            if let Some(after) = after {
                rel = rel.where_(&format!("{column} > ?"), &[&after]);
            }
            let batch = uncached(|| load(rel))?;
            let Some(last) = batch.last() else { return Ok(()) };
            after = Some(id(last));
            let done = (batch.len() as i64) < size;
            f(batch)?;
            if done {
                return Ok(());
            }
        }
    }

    /// A copy with this relation's conditions and joins only.
    fn conditions(&self) -> Self {
        Self {
            wheres: self.wheres.clone(),
            binds: self.binds.clone(),
            joins: self.joins.clone(),
            distinct: self.distinct,
            select: self.select.clone(),
            unknown_select: self.unknown_select.clone(),
            ..Self::unscoped()
        }
    }

    /// `Post.sum(:views)`: 0 when nothing matches.
    pub fn sum<T: FromValue>(self, column: &str) -> Result<T> {
        match self.calculate("Sum", "SUM", column)? {
            Value::Null => aggregate_value(Value::Integer(0)),
            total => aggregate_value(total),
        }
    }

    /// `Post.average(:rating)`: `None` when nothing matches.
    pub fn average(self, column: &str) -> Result<Option<f64>> {
        aggregate_value(self.calculate("Average", "AVG", column)?)
    }

    /// `Post.minimum(:views)`
    pub fn minimum<T: FromValue>(self, column: &str) -> Result<Option<T>> {
        aggregate_value(self.calculate("Minimum", "MIN", column)?)
    }

    /// `Post.maximum(:views)`
    pub fn maximum<T: FromValue>(self, column: &str) -> Result<Option<T>> {
        aggregate_value(self.calculate("Maximum", "MAX", column)?)
    }

    /// With a limit or offset, aggregates a subquery so `limit(10).sum` adds up at most 10 rows.
    fn calculate(self, name: &str, function: &str, column: &str) -> Result<Value> {
        self.check()?;
        let column = column_sql::<M>(column)?;
        let sql = if self.limit.is_some() || self.offset.is_some() {
            format!("SELECT {function}(v) FROM ({}) subquery_for_{}", self.select_sql(&format!("{column} AS v")), name.to_lowercase())
        } else {
            let distinct = if self.distinct { "DISTINCT " } else { "" };
            format!("SELECT {function}({distinct}{column}){}", self.sql_from())
        };
        let started = Instant::now();
        let (value, cached) = with_connection(|c| c.query_row_with_status(&sql, &bind_values(&self.binds)))?;
        log_sql_with_cache(&format!("{} {name}", M::MODEL_NAME), &sql, &self.binds, started, cached);
        Ok(value)
    }

    /// `Post.group(:status)`, for an aggregate per group. A `default_order`
    /// doesn't apply, since it would have to be grouped too.
    pub fn group(mut self, column: &str) -> Grouped<M> {
        if self.default_order {
            self.order = None;
        }
        Grouped { relation: self, column: column.to_string(), having: vec![], binds: vec![] }
    }

    /// `delete_all`: one DELETE, skipping callbacks and dependents. Returns
    /// the number of rows deleted.
    pub fn delete_all(self) -> Result<usize> {
        self.check()?;
        let sql = format!("DELETE FROM \"{0}\" WHERE \"id\" IN ({1})", M::TABLE, self.select_sql(&format!("\"{}\".\"id\"", M::TABLE)));
        let started = Instant::now();
        let values: Vec<Value> = self.binds.iter().map(|(_, v)| v.clone()).collect();
        let n = with_connection(|c| c.execute(&sql, &values))?;
        log_sql(&format!("{} Delete All", M::MODEL_NAME), &sql, &self.binds, started);
        Ok(n)
    }

    /// `destroy_all`: loads and destroys each record, running callbacks.
    pub fn destroy_all(self) -> Result<Vec<M>> {
        let records = self.load()?;
        for record in &records {
            record.destroy()?;
        }
        Ok(records)
    }

    /// Orders by primary key when no order is set, like Rails.
    fn ordered(self) -> Self {
        if self.order.is_some() {
            return self;
        }
        let id = format!("{}.\"id\" ASC", quote_ident(M::TABLE));
        self.order_sql(&id)
    }

    pub fn first(self) -> Result<Option<M>> {
        self.ordered().take()
    }

    /// A record in whatever order the database returns, with no implicit order.
    pub fn take(self) -> Result<Option<M>> {
        let rel = if self.limit.is_none() { self.limit(1) } else { self };
        Ok(rel.load()?.into_iter().next())
    }

    /// The first record in reverse order. With a limit or offset, loads them
    /// and takes the last, as Rails does.
    pub fn last(mut self) -> Result<Option<M>> {
        if self.limit.is_some() || self.offset.is_some() {
            return Ok(self.ordered().load()?.pop());
        }
        self.order = Some(match &self.order {
            None => format!("{}.\"id\" DESC", quote_ident(M::TABLE)),
            Some(o) => reverse_order(o).ok_or_else(|| Error::IrreversibleOrder(format!("Order {o:?} cannot be reversed automatically")))?,
        });
        self.first()
    }

    /// With a limit or offset, counts a subquery so `limit(10).count` is at
    /// most 10. With `distinct`, counts distinct rows.
    pub fn count(mut self) -> Result<i64> {
        self.check()?;
        let sql = if self.limit.is_some() || self.offset.is_some() || self.distinct {
            self.order = None;
            let select = if self.distinct { format!("\"{}\".*", M::TABLE) } else { "1 AS one".into() };
            format!("SELECT COUNT(*) FROM ({}) subquery_for_count", self.select_sql(&select))
        } else {
            format!("SELECT COUNT(*){}", self.sql_from())
        };
        let started = Instant::now();
        let values: Vec<Value> = self.binds.iter().map(|(_, v)| v.clone()).collect();
        let (n, cached) = with_connection(|c| c.query_row_with_status(&sql, &values))?;
        log_sql_with_cache(&format!("{} Count", M::MODEL_NAME), &sql, &self.binds, started, cached);
        Ok(n)
    }

    pub fn exists(self) -> Result<bool> {
        self.check()?;
        let mut rel = self.limit(1);
        rel.order = None;
        let sql = rel.select_sql("1 AS one");
        let started = Instant::now();
        let values: Vec<Value> = rel.binds.iter().map(|(_, v)| v.clone()).collect();
        let (found, cached) = with_connection(|c| {
            let (rows, cached) = c.query_with_status(&sql, &values)?;
            Ok((!rows.is_empty(), cached))
        })?;
        log_sql_with_cache(&format!("{} Exists?", M::MODEL_NAME), &sql, &rel.binds, started, cached);
        Ok(found)
    }
}

/// `Post.group(:status)`: aggregates per value of a column, keyed by it.
pub struct Grouped<M> {
    relation: Relation<M>,
    column: String,
    having: Vec<String>,
    binds: Vec<(String, Value)>,
}

impl<M: Model> Grouped<M> {
    /// `having("COUNT(*) > ?", 1)`
    pub fn having(mut self, condition: &str, binds: &[&dyn ToValue]) -> Self {
        self.having.push(format!("({condition})"));
        self.binds.extend(binds.iter().map(|b| ("?".to_string(), b.to_value())));
        self
    }

    /// `Post.group(:status).count` -> `{"draft" => 2, "published" => 5}`
    pub fn count<K: FromValue + Ord>(self) -> Result<BTreeMap<K, i64>> {
        self.calculate("Count", "COUNT(*)")
    }

    /// `Post.group(:status).sum(:views)`
    pub fn sum<K: FromValue + Ord, T: FromValue>(self, column: &str) -> Result<BTreeMap<K, T>> {
        let column = column_sql::<M>(column)?;
        self.calculate("Sum", &format!("SUM({column})"))
    }

    /// `Post.group(:status).average(:rating)`: `T` is `f64` or `Decimal`,
    /// or an `Option` of one when a group's values can all be NULL.
    pub fn average<K: FromValue + Ord, T: FromValue>(self, column: &str) -> Result<BTreeMap<K, T>> {
        let column = column_sql::<M>(column)?;
        self.calculate("Average", &format!("AVG({column})"))
    }

    /// `Post.group(:status).minimum(:views)`
    pub fn minimum<K: FromValue + Ord, T: FromValue>(self, column: &str) -> Result<BTreeMap<K, T>> {
        let column = column_sql::<M>(column)?;
        self.calculate("Minimum", &format!("MIN({column})"))
    }

    /// `Post.group(:status).maximum(:views)`
    pub fn maximum<K: FromValue + Ord, T: FromValue>(self, column: &str) -> Result<BTreeMap<K, T>> {
        let column = column_sql::<M>(column)?;
        self.calculate("Maximum", &format!("MAX({column})"))
    }

    fn calculate<K: FromValue + Ord, T: FromValue>(self, name: &str, aggregate: &str) -> Result<BTreeMap<K, T>> {
        let rel = self.relation;
        rel.check()?;
        let group = column_sql::<M>(&self.column)?;
        let having = if self.having.is_empty() { String::new() } else { format!(" HAVING {}", self.having.join(" AND ")) };
        let sql = format!("SELECT {group}, {aggregate}{} GROUP BY {group}{having}{}", rel.sql_from(), rel.tail());
        let binds: Vec<(String, Value)> = rel.binds.into_iter().chain(self.binds).collect();
        let started = Instant::now();
        let (rows, cached) = with_connection(|c| c.query_with_status(&sql, &bind_values(&binds)))?;
        log_sql_with_cache(&format!("{} {name}", M::MODEL_NAME), &sql, &binds, started, cached);
        rows.iter().map(|r| Ok((r.get_index(0)?, aggregate_value(r.get_index(1)?)?))).collect()
    }
}

/// Reads an aggregate. Postgres returns SUM and AVG of integers as NUMERIC,
/// which arrives as a decimal, so a whole one also reads as an integer.
fn aggregate_value<T: FromValue>(value: Value) -> Result<T> {
    T::from_value(&value)
        .or_else(|e| match value {
            Value::Real(f) if f.fract() == 0.0 => T::from_value(&Value::Integer(f as i64)),
            Value::Decimal(d) if d.fract().is_zero() => T::from_value(&Value::Integer(i64::try_from(d).map_err(|_| e)?)),
            _ => Err(e),
        })
        .map_err(Error::Database)
}

/// A column name, optionally `table.column`, quoted. A bare name is
/// qualified with the model's table.
fn column_sql<M: Model>(column: &str) -> Result<String> {
    let parts = column.trim().split('.').map(order_ident).collect::<Option<Vec<_>>>();
    match parts.as_deref() {
        Some([column]) => Ok(format!("{}.{column}", quote_ident(M::TABLE))),
        Some([table, column]) => Ok(format!("{table}.{column}")),
        _ => Err(Error::UnknownAttributeReference(format!("{column:?} is not a column name"))),
    }
}

/// Qualifies each bare column name in `order` with `table`, so a join can't
/// make it ambiguous.
pub(crate) fn qualified_order(table: &str, order: &str) -> String {
    let table = quote_ident(table);
    let terms: Vec<String> = order
        .split(',')
        .map(str::trim)
        .map(|term| if term.split_whitespace().next().is_some_and(|c| !c.contains('.')) { format!("{table}.{term}") } else { term.to_string() })
        .collect();
    terms.join(", ")
}

/// Flips each term of an order `safe_order` accepts; `None` for anything else.
fn reverse_order(order: &str) -> Option<String> {
    let terms = safe_order(order)?
        .split(", ")
        .map(|term| {
            let mut words: Vec<&str> = term.split(' ').collect();
            if !matches!(words.get(1), Some(&("ASC" | "DESC"))) {
                words.insert(1, "ASC");
            }
            let flipped: Vec<&str> = words
                .into_iter()
                .map(|w| match w {
                    "ASC" => "DESC",
                    "DESC" => "ASC",
                    "FIRST" => "LAST",
                    "LAST" => "FIRST",
                    w => w,
                })
                .collect();
            flipped.join(" ")
        })
        .collect::<Vec<_>>();
    Some(terms.join(", "))
}

fn safe_order(order: &str) -> Option<String> {
    let terms = order
        .split(',')
        .map(|term| {
            let mut words = term.split_whitespace();
            let parts: Vec<&str> = words.next()?.split('.').collect();
            if parts.len() > 2 {
                return None;
            }
            let column = parts.iter().map(|p| order_ident(p)).collect::<Option<Vec<_>>>()?.join(".");
            let rest: Vec<String> = words.map(str::to_ascii_uppercase).collect();
            match rest.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
                [] => Some(column),
                ["ASC" | "DESC"] | ["NULLS", "FIRST" | "LAST"] | ["ASC" | "DESC", "NULLS", "FIRST" | "LAST"] => Some(format!("{column} {}", rest.join(" "))),
                _ => None,
            }
        })
        .collect::<Option<Vec<_>>>()?;
    Some(terms.join(", "))
}

fn order_ident(part: &str) -> Option<String> {
    let name = part.strip_prefix('"').and_then(|p| p.strip_suffix('"')).unwrap_or(part);
    let mut chars = name.chars();
    let valid = chars.next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_') && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    valid.then(|| quote_ident(name))
}

impl<M: Model> Default for Relation<M> {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CastError {
    Key(&'static str),
    Message(&'static str),
}

/// Form input that failed to type-cast, by attribute, kept so validation can
/// reject it and forms can show it again (Rails' `*_before_type_cast`).
/// `#[nails::model]` adds one to every model.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RawAttributes(BTreeMap<String, (String, CastError)>);

impl RawAttributes {
    /// Assigns `value` cast to `T`; when it doesn't cast, resets the
    /// attribute and keeps the raw input.
    pub fn cast<T: crate::params::FromParam + Default>(&mut self, attribute: &mut T, name: &str, value: &str) {
        if let Some(v) = T::from_param(value) {
            *attribute = v;
            self.0.remove(name);
        } else {
            *attribute = T::default();
            let err = if let Some(key) = T::INVALID_KEY {
                CastError::Key(key)
            } else if T::INVALID != crate::params::DEFAULT_FROM_PARAM_INVALID {
                CastError::Message(T::INVALID)
            } else {
                CastError::Key("invalid")
            };
            self.0.insert(name.to_string(), (value.to_string(), err));
        }
    }

    pub fn validate(&self, errors: &mut Errors) {
        for (name, (_, err)) in &self.0 {
            match err {
                CastError::Key(key) => errors.add_key(name, key, &[]),
                CastError::Message(message) => errors.add(name, *message),
            }
        }
    }

    /// Serialized into templates only, so it never reaches a `.json` response.
    pub fn for_forms(&self) -> Option<&Self> {
        (!self.0.is_empty() && serializing_for_view()).then_some(self)
    }
}

/// True while a model is being turned into a template value, so it can add
/// the hidden fields view helpers read (`dom_id` reads `__nails_model`).
#[doc(hidden)]
pub fn serializing_for_view() -> bool {
    minijinja::value::serializing_for_value()
}

impl Serialize for RawAttributes {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_map(self.0.iter().map(|(name, (raw, _))| (name, raw)))
    }
}

/// Column values as last loaded or saved, which `changed_attributes`
/// compares against, and the columns the last save wrote. `#[nails::model]`
/// adds one to every model. It never affects a record's equality.
#[derive(Clone, Debug, Default)]
pub struct Dirty {
    pub(crate) original: Option<Vec<Value>>,
    saved_changes: Vec<&'static str>,
    before_last_save: Option<Vec<Value>>,
    /// Columns a `select` left out, which saves refuse to write.
    missing: Vec<&'static str>,
}

impl Dirty {
    pub fn loaded(values: Vec<Value>) -> Self {
        Self { original: Some(values), ..Self::default() }
    }
}

impl PartialEq for Dirty {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

// ---------------------------------------------------------------------------
// Validation errors
// ---------------------------------------------------------------------------

/// `ActiveModel::Errors`. In templates it exposes `count`, `full_messages`
/// and `messages` (a map of attribute -> list of messages).
#[derive(Clone, Debug, Default)]
pub struct Errors {
    model_key: Option<&'static str>,
    entries: Vec<(String, String)>,
}

impl Errors {
    /// Creates an error collection scoped to `model_key` (for example `"post"`),
    /// enabling `activerecord.errors.models.<model>` and `activerecord.attributes.<model>` lookups.
    pub fn for_model(model_key: &'static str) -> Self {
        Self { model_key: Some(model_key), entries: Vec::new() }
    }

    /// Adds a message, unless the attribute already has the same one.
    pub fn add(&mut self, attribute: &str, message: impl Into<String>) {
        let entry = (attribute.to_string(), message.into());
        if !self.entries.contains(&entry) {
            self.entries.push(entry);
        }
    }

    /// `ActiveModel::Errors#generate_message`: resolves `error_type` through
    /// Rails' 5-level lookup chain:
    /// 1. `activerecord.errors.models.<model>.attributes.<attr>.<type>`
    /// 2. `activerecord.errors.models.<model>.<type>`
    /// 3. `activerecord.errors.messages.<type>`
    /// 4. `errors.attributes.<attr>.<type>`
    /// 5. `errors.messages.<type>`
    pub fn generate_message(&self, attribute: &str, error_type: &str, vars: &[(&str, crate::i18n::ArgValue)]) -> String {
        let mut keys = Vec::with_capacity(5);
        if let Some(model) = self.model_key {
            keys.push(format!("activerecord.errors.models.{model}.attributes.{attribute}.{error_type}"));
            keys.push(format!("activerecord.errors.models.{model}.{error_type}"));
        }
        keys.push(format!("activerecord.errors.messages.{error_type}"));
        keys.push(format!("errors.attributes.{attribute}.{error_type}"));
        keys.push(format!("errors.messages.{error_type}"));

        let model_human = self.model_key.map_or_else(String::new, |m| crate::i18n::human_model_name(m, 1));
        let attr_human = crate::i18n::human_attribute_name(self.model_key, attribute);
        let mut builder = crate::i18n::translate(keys.remove(0)).default_keys(keys).var("model", model_human).var("attribute", attr_human);
        for (k, v) in vars {
            builder = builder.var(*k, v.clone());
        }
        builder.resolve()
    }

    /// Translates `error_type` via [`Errors::generate_message`] and adds it to `attribute`.
    pub fn add_key(&mut self, attribute: &str, error_type: &str, vars: &[(&str, crate::i18n::ArgValue)]) {
        let message = self.generate_message(attribute, error_type, vars);
        self.add(attribute, message);
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn any(&self) -> bool {
        !self.is_empty()
    }

    pub fn count(&self) -> usize {
        self.entries.len()
    }

    /// Messages for one attribute: `post.errors[:title]`.
    pub fn on(&self, attribute: &str) -> Vec<&str> {
        self.entries.iter().filter(|(a, _)| a == attribute).map(|(_, m)| m.as_str()).collect()
    }

    /// `render json: @post.errors` -> `{"title": ["can't be blank"]}`
    pub fn as_json(&self) -> BTreeMap<String, Vec<String>> {
        let mut map: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (a, m) in &self.entries {
            map.entry(a.clone()).or_default().push(m.clone());
        }
        map
    }

    pub fn full_messages(&self) -> Vec<String> {
        let customize = crate::i18n::customize_full_message();
        self.entries
            .iter()
            .map(|(attr, msg)| {
                if attr == "base" {
                    return msg.clone();
                }
                let attr_name = crate::i18n::human_attribute_name(self.model_key, attr);
                let mut keys = Vec::new();
                if customize && let Some(model) = self.model_key {
                    keys.push(format!("activerecord.errors.models.{model}.attributes.{attr}.format"));
                    keys.push(format!("activerecord.errors.models.{model}.format"));
                }
                keys.push("errors.format".into());
                crate::i18n::translate(keys.remove(0))
                    .default_keys(keys)
                    .default_text("%{attribute} %{message}")
                    .var("attribute", attr_name)
                    .var("message", msg)
                    .resolve()
            })
            .collect()
    }

    /// `validates :title, presence: true`
    pub fn validates_presence_of(&mut self, attribute: &str, value: &impl Blank) {
        if value.is_blank() {
            self.add_key(attribute, "blank", &[]);
        }
    }

    /// `validates :title, length: { minimum:, maximum: }`
    pub fn validates_length_of(&mut self, attribute: &str, value: &str, minimum: Option<usize>, maximum: Option<usize>) {
        let len = value.chars().count();
        if let Some(min) = minimum.filter(|min| len < *min) {
            self.add_key(attribute, "too_short", &[("count", min.into())]);
        }
        if let Some(max) = maximum.filter(|max| len > *max) {
            self.add_key(attribute, "too_long", &[("count", max.into())]);
        }
    }

    /// `validates :email, format: { with: ... }`, as a predicate.
    pub fn validates_format_of(&mut self, attribute: &str, valid: bool) {
        if !valid {
            self.add_key(attribute, "invalid", &[]);
        }
    }

    /// `validates :slug, uniqueness: true`. A failed lookup is logged and
    /// added as an error, so the save fails instead of letting a duplicate in.
    pub fn validates_uniqueness_of<M: Model>(&mut self, record: &M, attribute: &str, value: impl ToValue) {
        match M::where_eq(attribute, value).where_("id != ?", &[&record.id()]).exists() {
            Ok(false) => {}
            Ok(true) => self.add_key(attribute, "taken", &[]),
            Err(e) => {
                crate::log(format!("Uniqueness check on {}.{attribute} failed: {e}", M::MODEL_NAME));
                self.add(attribute, "could not be validated");
            }
        }
    }

    /// `validates :age, numericality: { only_integer: true, greater_than: 0 }`
    pub fn validates_numericality_of(&mut self, attribute: &str, value: &impl Numeric, options: Numericality) {
        let Some(number) = value.to_number() else {
            self.add_key(attribute, "not_a_number", &[]);
            return;
        };
        if options.only_integer && !value.is_integer() {
            self.add_key(attribute, "not_an_integer", &[]);
            return;
        }
        let bounds = Comparison {
            greater_than: options.greater_than,
            greater_than_or_equal_to: options.greater_than_or_equal_to,
            less_than: options.less_than,
            less_than_or_equal_to: options.less_than_or_equal_to,
            equal_to: options.equal_to,
            other_than: options.other_than,
        };
        self.validates_comparison_with(attribute, &number, bounds, |count| (*count).into());
    }

    /// `validates :ends_at, comparison: { greater_than: starts_at }`
    pub fn validates_comparison_of<T: PartialOrd + Display>(&mut self, attribute: &str, value: &T, options: Comparison<T>) {
        self.validates_comparison_with(attribute, value, options, |count| count.to_string().into());
    }

    fn validates_comparison_with<T: PartialOrd>(
        &mut self,
        attribute: &str,
        value: &T,
        options: Comparison<T>,
        mut to_arg: impl FnMut(&T) -> crate::i18n::ArgValue,
    ) {
        if let Some(count) = options.greater_than.filter(|count| value <= count) {
            self.add_key(attribute, "greater_than", &[("count", to_arg(&count))]);
        }
        if let Some(count) = options.greater_than_or_equal_to.filter(|count| value < count) {
            self.add_key(attribute, "greater_than_or_equal_to", &[("count", to_arg(&count))]);
        }
        if let Some(count) = options.less_than.filter(|count| value >= count) {
            self.add_key(attribute, "less_than", &[("count", to_arg(&count))]);
        }
        if let Some(count) = options.less_than_or_equal_to.filter(|count| value > count) {
            self.add_key(attribute, "less_than_or_equal_to", &[("count", to_arg(&count))]);
        }
        if let Some(count) = options.equal_to.filter(|count| value != count) {
            self.add_key(attribute, "equal_to", &[("count", to_arg(&count))]);
        }
        if let Some(count) = options.other_than.filter(|count| value == count) {
            self.add_key(attribute, "other_than", &[("count", to_arg(&count))]);
        }
    }

    /// `validates :status, inclusion: { in: %w[draft published] }`
    pub fn validates_inclusion_of<T: PartialEq<U> + ?Sized, U>(&mut self, attribute: &str, value: &T, list: &[U]) {
        if !list.iter().any(|item| value == item) {
            self.add_key(attribute, "inclusion", &[]);
        }
    }

    /// `validates :subdomain, exclusion: { in: %w[www admin] }`
    pub fn validates_exclusion_of<T: PartialEq<U> + ?Sized, U>(&mut self, attribute: &str, value: &T, list: &[U]) {
        if list.iter().any(|item| value == item) {
            self.add_key(attribute, "exclusion", &[]);
        }
    }

    /// `validates :password, confirmation: true`. Like Rails, the error goes
    /// on `password_confirmation`, and a `None` confirmation is skipped.
    pub fn validates_confirmation_of(&mut self, attribute: &str, value: &str, confirmation: Option<&str>) {
        if confirmation.is_some_and(|c| c != value) {
            let attr_human = crate::i18n::human_attribute_name(self.model_key, attribute);
            self.add_key(&format!("{attribute}_confirmation"), "confirmation", &[("attribute", attr_human.into())]);
        }
    }

    /// `validates :terms_of_service, acceptance: true`, as a predicate.
    pub fn validates_acceptance_of(&mut self, attribute: &str, accepted: bool) {
        if !accepted {
            self.add_key(attribute, "accepted", &[]);
        }
    }
}

/// Options for `validates_numericality_of`.
#[derive(Clone, Debug, Default)]
pub struct Numericality {
    pub only_integer: bool,
    pub greater_than: Option<f64>,
    pub greater_than_or_equal_to: Option<f64>,
    pub less_than: Option<f64>,
    pub less_than_or_equal_to: Option<f64>,
    pub equal_to: Option<f64>,
    pub other_than: Option<f64>,
}

/// Options for `validates_comparison_of`.
#[derive(Clone, Debug)]
pub struct Comparison<T> {
    pub greater_than: Option<T>,
    pub greater_than_or_equal_to: Option<T>,
    pub less_than: Option<T>,
    pub less_than_or_equal_to: Option<T>,
    pub equal_to: Option<T>,
    pub other_than: Option<T>,
}

impl<T> Default for Comparison<T> {
    fn default() -> Self {
        Self { greater_than: None, greater_than_or_equal_to: None, less_than: None, less_than_or_equal_to: None, equal_to: None, other_than: None }
    }
}

/// A value `validates_numericality_of` can check: a number, or text that
/// parses as one.
pub trait Numeric {
    fn to_number(&self) -> Option<f64>;
    fn is_integer(&self) -> bool;
}

impl Numeric for str {
    fn to_number(&self) -> Option<f64> {
        self.trim().parse::<f64>().ok().filter(|n| n.is_finite())
    }

    fn is_integer(&self) -> bool {
        self.trim().parse::<i64>().is_ok()
    }
}

impl Numeric for String {
    fn to_number(&self) -> Option<f64> {
        self.as_str().to_number()
    }

    fn is_integer(&self) -> bool {
        self.as_str().is_integer()
    }
}

impl Numeric for f64 {
    fn to_number(&self) -> Option<f64> {
        Some(*self).filter(|n| n.is_finite())
    }

    fn is_integer(&self) -> bool {
        self.fract() == 0.0
    }
}

impl Numeric for rust_decimal::Decimal {
    fn to_number(&self) -> Option<f64> {
        f64::try_from(*self).ok()
    }

    fn is_integer(&self) -> bool {
        self.fract().is_zero()
    }
}

impl Numeric for i64 {
    fn to_number(&self) -> Option<f64> {
        Some(*self as f64)
    }

    fn is_integer(&self) -> bool {
        true
    }
}

impl Numeric for i32 {
    fn to_number(&self) -> Option<f64> {
        Some(f64::from(*self))
    }

    fn is_integer(&self) -> bool {
        true
    }
}

impl<T: Numeric> Numeric for Option<T> {
    fn to_number(&self) -> Option<f64> {
        self.as_ref().and_then(Numeric::to_number)
    }

    fn is_integer(&self) -> bool {
        self.as_ref().is_some_and(Numeric::is_integer)
    }
}

impl Serialize for Errors {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut messages: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for (a, m) in &self.entries {
            messages.entry(a.as_str()).or_default().push(m.as_str());
        }
        let mut s = serializer.serialize_struct("Errors", 4)?;
        s.serialize_field("count", &self.count())?;
        s.serialize_field("any", &self.any())?;
        s.serialize_field("full_messages", &self.full_messages())?;
        s.serialize_field("messages", &messages)?;
        s.end()
    }
}

/// `Object#blank?`
pub trait Blank {
    fn is_blank(&self) -> bool;
}

impl Blank for str {
    fn is_blank(&self) -> bool {
        self.trim().is_empty()
    }
}

impl Blank for String {
    fn is_blank(&self) -> bool {
        self.as_str().is_blank()
    }
}

impl<T: Blank> Blank for Option<T> {
    fn is_blank(&self) -> bool {
        self.as_ref().is_none_or(Blank::is_blank)
    }
}

impl<T> Blank for Vec<T> {
    fn is_blank(&self) -> bool {
        self.is_empty()
    }
}

/// `"created_at".humanize` -> `"Created at"`, `"author_id"` -> `"Author"`.
pub fn humanize(attribute: &str) -> String {
    let base = attribute.strip_suffix("_id").unwrap_or(attribute).replace('_', " ");
    let mut chars = base.chars();
    match chars.next() {
        Some(c) => c.to_uppercase().chain(chars).collect(),
        None => String::new(),
    }
}
