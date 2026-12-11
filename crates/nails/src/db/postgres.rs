//! The PostgreSQL backend, over the synchronous `postgres` crate.
//!
//! Postgres checks parameter types strictly, so [`Param`] converts each
//! [`Value`] to the type the server expects for that placeholder (an
//! `Integer` bound to an `int4` column goes out as an `i32`, and so on).

use std::cell::RefCell;
use std::sync::Arc;

use hashlink::LruCache;
use jiff::Timestamp;
use jiff::civil::{Date, DateTime};
use jiff::tz::Offset;
use postgres::error::SqlState;
use postgres::types::{FromSql, IsNull, ToSql, Type, to_sql_checked};
use postgres::{Client, Statement};
use rust_decimal::Decimal;

use super::{FromValue, Row, Value, quote_ident};
use crate::error::{Error, Result};

mod tls;

type BoxError = Box<dyn std::error::Error + Sync + Send>;

/// Prepared statements kept per connection, like Rails' `statement_limit`.
/// Dropping an evicted `Statement` closes it on the server.
const STATEMENT_LIMIT: usize = 1000;

pub(super) struct Postgres {
    /// Always `Some` until dropped.
    client: RefCell<Option<Client>>,
    statements: RefCell<LruCache<String, Statement>>,
}

/// Closes clients on a plain thread. Connections live in thread-locals, and
/// a `Client` can't be dropped during thread-local teardown: closing it
/// runs its tokio runtime, whose own thread-locals may already be gone,
/// which aborts the process.
fn close_later(client: Client) {
    static CLOSER: std::sync::OnceLock<std::sync::Mutex<std::sync::mpsc::Sender<Client>>> = std::sync::OnceLock::new();
    let sender = CLOSER.get_or_init(|| {
        let (tx, rx) = std::sync::mpsc::channel::<Client>();
        std::thread::Builder::new()
            .name("nails-pg-closer".into())
            .spawn(move || {
                for client in rx {
                    let _ = client.close();
                }
            })
            .expect("spawn the Postgres closer thread");
        std::sync::Mutex::new(tx)
    });
    if let Ok(sender) = sender.lock() {
        // If the closer is gone the process is exiting; the OS closes the socket.
        if let Err(std::sync::mpsc::SendError(client)) = sender.send(client) {
            std::mem::forget(client);
        }
    }
}

impl Drop for Postgres {
    fn drop(&mut self) {
        if let Some(client) = self.client.get_mut().take() {
            close_later(client);
        }
    }
}

pub(super) fn error(e: postgres::Error) -> Error {
    match e.as_db_error() {
        Some(db) => {
            let message = match db.detail() {
                Some(detail) => format!("{}: {} ({detail})", db.severity(), db.message()),
                None => format!("{}: {}", db.severity(), db.message()),
            };
            match *db.code() {
                SqlState::UNIQUE_VIOLATION => Error::RecordNotUnique(message),
                SqlState::FOREIGN_KEY_VIOLATION => Error::InvalidForeignKey(message),
                _ => Error::Database(message),
            }
        }
        None => Error::Database(match std::error::Error::source(&e) {
            Some(cause) => format!("{e}: {cause}"),
            None => e.to_string(),
        }),
    }
}

/// Rewrites `?` placeholders as `$1`, `$2`, ... outside quotes, comments
/// and dollar-quoted strings. `?|` and `?&` stay jsonb operators, and `??`
/// is a literal `?` (for the jsonb `?` operator).
pub(super) fn number_placeholders(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len() + 8);
    let mut n = 0;
    let mut rest = sql;
    while let Some(ch) = rest.chars().next() {
        let len = match ch {
            '\'' | '"' => rest[1..].find(ch).map_or(rest.len(), |i| i + 2),
            '-' if rest.starts_with("--") => rest.find('\n').unwrap_or(rest.len()),
            '/' if rest.starts_with("/*") => rest.find("*/").map_or(rest.len(), |i| i + 2),
            '$' if !out.ends_with(is_ident_char) => match dollar_tag(rest) {
                Some(tag) => rest[tag.len()..].find(tag).map_or(rest.len(), |i| i + 2 * tag.len()),
                None => 1,
            },
            '?' if rest.starts_with("?|") || rest.starts_with("?&") => 2,
            '?' => {
                if rest.starts_with("??") {
                    out.push('?');
                    rest = &rest[2..];
                } else {
                    n += 1;
                    out.push_str(&format!("${n}"));
                    rest = &rest[1..];
                }
                continue;
            }
            _ => ch.len_utf8(),
        };
        out.push_str(&rest[..len]);
        rest = &rest[len..];
    }
    out
}

fn is_ident_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

/// The `$tag$` (or `$$`) opening a dollar-quoted string at the start of `s`.
fn dollar_tag(s: &str) -> Option<&str> {
    let end = s[1..].find(|c| !is_ident_char(c))? + 1;
    (s[end..].starts_with('$') && !s[1..].starts_with(|c: char| c.is_ascii_digit())).then(|| &s[..=end])
}

impl Postgres {
    pub(super) fn connect(conninfo: &str) -> Result<Self> {
        let (config, tls) = tls::config(conninfo)?;
        let client = config.connect(tls).map_err(error)?;
        Ok(Self { client: RefCell::new(Some(client)), statements: RefCell::new(LruCache::new(STATEMENT_LIMIT)) })
    }

    fn client(&self) -> std::cell::RefMut<'_, Client> {
        std::cell::RefMut::map(self.client.borrow_mut(), |c| c.as_mut().expect("open Postgres client"))
    }

    pub(super) fn is_closed(&self) -> bool {
        self.client.borrow().as_ref().is_none_or(Client::is_closed)
    }

    fn statement(&self, sql: &str) -> Result<Statement> {
        if let Some(statement) = self.statements.borrow_mut().get(sql) {
            return Ok(statement.clone());
        }
        let statement = self.client().prepare(&number_placeholders(sql)).map_err(error)?;
        self.statements.borrow_mut().insert(sql.to_string(), statement.clone());
        Ok(statement)
    }

    pub(super) fn execute(&self, sql: &str, params: &[Value]) -> Result<usize> {
        let statement = self.statement(sql)?;
        let params: Vec<Param> = params.iter().map(Param).collect();
        let refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|p| p as &(dyn ToSql + Sync)).collect();
        self.client().execute(&statement, &refs).map(|n| n as usize).map_err(error)
    }

    pub(super) fn execute_batch(&self, sql: &str) -> Result<()> {
        // Schema changes can invalidate prepared statements; transaction
        // control can't.
        let upper = sql.trim_start().to_ascii_uppercase();
        if !["BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE", "SET CONSTRAINTS"].iter().any(|k| upper.starts_with(k)) {
            self.statements.borrow_mut().clear();
        }
        self.client().batch_execute(sql).map_err(error)
    }

    pub(super) fn query(&self, sql: &str, params: &[Value]) -> Result<Vec<Row>> {
        let statement = self.statement(sql)?;
        let params: Vec<Param> = params.iter().map(Param).collect();
        let refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|p| p as &(dyn ToSql + Sync)).collect();
        let rows = self.client().query(&statement, &refs).map_err(error)?;
        let columns: Arc<[String]> = statement.columns().iter().map(|c| c.name().to_string()).collect();
        rows.iter()
            .map(|row| {
                let values = (0..columns.len()).map(|i| read(row, i)).collect::<Result<Vec<_>>>()?;
                Ok(Row { columns: columns.clone(), values })
            })
            .collect()
    }

    /// Waits up to `timeout` for at least one PostgreSQL `LISTEN`/`NOTIFY`
    /// notification, then drains any additional already-buffered notifications
    /// without blocking.
    pub(super) fn poll_notifications(&self, timeout: std::time::Duration) -> Result<Vec<(String, String)>> {
        use postgres::fallible_iterator::FallibleIterator;
        let mut client = self.client();
        let mut out = Vec::new();
        let mut notifs = client.notifications();
        let first = notifs.timeout_iter(timeout).next().map_err(error)?;
        if let Some(first) = first {
            out.push((first.channel().to_string(), first.payload().to_string()));
            let mut iter = notifs.iter();
            while let Some(next) = iter.next().map_err(error)? {
                out.push((next.channel().to_string(), next.payload().to_string()));
            }
        }
        Ok(out)
    }
}

/// Reads column `i` into a [`Value`], by its Postgres type.
fn read(row: &postgres::Row, i: usize) -> Result<Value> {
    fn get<'a, T: FromSql<'a>>(row: &'a postgres::Row, i: usize, wrap: impl FnOnce(T) -> Value) -> Result<Value> {
        let v: Option<T> = row.try_get(i).map_err(error)?;
        Ok(v.map_or(Value::Null, wrap))
    }
    let ty = row.columns()[i].type_().clone();
    match ty {
        Type::BOOL => get(row, i, Value::Bool),
        Type::INT2 => get(row, i, |n: i16| Value::Integer(n.into())),
        Type::INT4 => get(row, i, |n: i32| Value::Integer(n.into())),
        Type::INT8 => get(row, i, Value::Integer),
        Type::OID => get(row, i, |n: u32| Value::Integer(n.into())),
        Type::FLOAT4 => get(row, i, |f: f32| Value::Real(f.into())),
        Type::FLOAT8 => get(row, i, Value::Real),
        Type::NUMERIC => get(row, i, Value::Decimal),
        Type::TIMESTAMP => get(row, i, Value::DateTime),
        Type::TIMESTAMPTZ => get(row, i, |t: Timestamp| Value::DateTime(Offset::UTC.to_datetime(t))),
        Type::DATE => get(row, i, Value::Date),
        Type::BYTEA => get(row, i, Value::Blob),
        _ => get(row, i, |t: RawText| Value::Text(t.0)),
    }
}

/// Any text-like column (text, varchar, json, enums, ...) as a string.
struct RawText(String);

impl<'a> FromSql<'a> for RawText {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> std::result::Result<Self, BoxError> {
        // jsonb's binary format starts with a version byte.
        let raw = if *ty == Type::JSONB { raw.get(1..).unwrap_or_default() } else { raw };
        Ok(RawText(String::from_utf8(raw.to_vec())?))
    }

    fn accepts(_: &Type) -> bool {
        true
    }
}

/// A [`Value`] bound to a placeholder of whatever type Postgres expects.
#[derive(Debug)]
struct Param<'a>(&'a Value);

impl ToSql for Param<'_> {
    fn to_sql(&self, ty: &Type, out: &mut bytes::BytesMut) -> std::result::Result<IsNull, BoxError> {
        let v = self.0;
        if *v == Value::Null {
            return Ok(IsNull::Yes);
        }
        let convert = |e: String| -> BoxError { format!("can't bind {v:?} as {ty}: {e}").into() };
        match *ty {
            Type::BOOL => bool::from_value(v).map_err(convert)?.to_sql(ty, out),
            Type::INT2 => i16::from_value(v).map_err(convert)?.to_sql(ty, out),
            Type::INT4 => i32::from_value(v).map_err(convert)?.to_sql(ty, out),
            Type::INT8 => i64::from_value(v).map_err(convert)?.to_sql(ty, out),
            Type::OID => u32::from_value(v).map_err(convert)?.to_sql(ty, out),
            Type::FLOAT4 => f32::from_value(v).map_err(convert)?.to_sql(ty, out),
            Type::FLOAT8 => f64::from_value(v).map_err(convert)?.to_sql(ty, out),
            Type::NUMERIC => Decimal::from_value(v).map_err(convert)?.to_sql(ty, out),
            Type::TIMESTAMP => DateTime::from_value(v).map_err(convert)?.to_sql(ty, out),
            Type::TIMESTAMPTZ => Offset::UTC.to_timestamp(DateTime::from_value(v).map_err(convert)?).map_err(|e| convert(e.to_string()))?.to_sql(ty, out),
            Type::DATE => Date::from_value(v).map_err(convert)?.to_sql(ty, out),
            Type::BYTEA => Vec::<u8>::from_value(v).map_err(convert)?.to_sql(ty, out),
            Type::JSONB => {
                out.extend_from_slice(&[1]);
                out.extend_from_slice(String::from_value(v).map_err(convert)?.as_bytes());
                Ok(IsNull::No)
            }
            // text, varchar, bpchar, name, json, unknown, enums: UTF-8 bytes.
            _ => {
                out.extend_from_slice(String::from_value(v).map_err(convert)?.as_bytes());
                Ok(IsNull::No)
            }
        }
    }

    fn accepts(_: &Type) -> bool {
        true
    }

    to_sql_checked!();
}

/// `pg_dump --schema-only`, without the session settings and comments, as
/// one string per statement.
pub(super) fn dump_schema(conninfo: &str) -> Result<Vec<String>> {
    let output = std::process::Command::new("pg_dump")
        .args(["--schema-only", "--no-owner", "--no-privileges", "--no-comments", "--dbname", conninfo])
        .output()
        .map_err(|e| Error::Other(format!("couldn't run pg_dump to write db/schema.sql ({e}); is it on your PATH?")))?;
    if !output.status.success() {
        return Err(Error::Other(format!("pg_dump failed: {}", String::from_utf8_lossy(&output.stderr).trim())));
    }
    let text = String::from_utf8_lossy(&output.stdout);
    let kept: String = text
        .lines()
        .filter(|l| !(l.starts_with("--") || l.starts_with("SET ") || l.starts_with("SELECT pg_catalog.") || l.starts_with('\\')))
        .map(|l| format!("{l}\n"))
        .collect();
    Ok(kept.split(";\n").map(str::trim).filter(|s| !s.is_empty()).map(str::to_string).collect())
}

/// Connects to the server's `postgres` database to create or drop the one
/// `conninfo` names. Returns that database's name and whether it existed.
fn with_maintenance<T>(conninfo: &str, f: impl FnOnce(&mut Client, &str, bool) -> Result<T>) -> Result<T> {
    let (mut admin, tls) = tls::config(conninfo)?;
    let name = admin.get_dbname().ok_or_else(|| Error::Other("the database config has no database name".into()))?.to_string();
    admin.dbname("postgres");
    let mut client = admin.connect(tls).map_err(error)?;
    let exists = !client.query("SELECT 1 FROM pg_database WHERE datname = $1", &[&name]).map_err(error)?.is_empty();
    f(&mut client, &name, exists)
}

/// `CREATE DATABASE`, unless it exists. Returns whether it was created.
pub(super) fn create_database(conninfo: &str) -> Result<bool> {
    with_maintenance(conninfo, |client, name, exists| {
        if exists {
            return Ok(false);
        }
        client.batch_execute(&format!("CREATE DATABASE {}", quote_ident(name))).map_err(error)?;
        Ok(true)
    })
}

/// `DROP DATABASE`, if it exists. Returns whether it was dropped.
pub(super) fn drop_database(conninfo: &str) -> Result<bool> {
    with_maintenance(conninfo, |client, name, exists| {
        if !exists {
            return Ok(false);
        }
        client.batch_execute(&format!("DROP DATABASE {} WITH (FORCE)", quote_ident(name))).map_err(error)?;
        Ok(true)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_placeholders_outside_quotes() {
        assert_eq!(number_placeholders("SELECT ? WHERE a = '?' AND \"b?\" = ?"), "SELECT $1 WHERE a = '?' AND \"b?\" = $2");
    }

    #[test]
    fn leaves_comments_dollar_quotes_and_jsonb_operators_alone() {
        assert_eq!(number_placeholders("SELECT ? -- why?\nFROM t /* a? b */ WHERE x = ?"), "SELECT $1 -- why?\nFROM t /* a? b */ WHERE x = $2");
        assert_eq!(number_placeholders("SELECT $$ ? $$, $fn$ $$ ? $fn$, ?"), "SELECT $$ ? $$, $fn$ $$ ? $fn$, $1");
        assert_eq!(number_placeholders("SELECT a$b, ? WHERE c$d = ?"), "SELECT a$b, $1 WHERE c$d = $2");
        assert_eq!(number_placeholders("WHERE tags ?| ? AND tags ?& ? AND tags ?? ?"), "WHERE tags ?| $1 AND tags ?& $2 AND tags ? $3");
        assert_eq!(number_placeholders("SELECT 'it''s?', ? -- ?"), "SELECT 'it''s?', $1 -- ?");
    }
}
