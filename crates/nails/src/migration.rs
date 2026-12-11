//! `ActiveRecord::Migration`: a reversible `change` DSL, the
//! `schema_migrations` table, `db:migrate`, `db:rollback` and a schema dump.

use std::time::Instant;

use crate::db::{Config, Connection, Dialect, Row, ToValue};
use crate::error::{Error, Result};
use crate::record::with_connection;

/// One entry in `db/migrate/mod.rs`.
#[derive(Clone)]
pub struct Migration {
    pub version: &'static str,
    pub name: &'static str,
    pub change: fn(&mut Schema),
}

impl Migration {
    pub fn new(version: &'static str, name: &'static str, change: fn(&mut Schema)) -> Self {
        Self { version, name, change }
    }
}

#[derive(Clone, Debug)]
pub struct Column {
    pub name: String,
    pub sql_type: &'static str,
    pub null: bool,
    pub default: Option<String>,
    pub references: Option<String>,
    pub precision: Option<u32>,
    pub scale: Option<u32>,
}

impl Column {
    fn new(name: &str, sql_type: &'static str) -> Self {
        Self { name: name.to_string(), sql_type, null: true, default: None, references: None, precision: None, scale: None }
    }

    /// `precision: 10`: total digits a decimal column keeps.
    pub fn precision(&mut self, digits: u32) -> &mut Self {
        self.precision = Some(digits);
        self
    }

    /// `scale: 2`: digits after the decimal point. Needs a precision.
    pub fn scale(&mut self, digits: u32) -> &mut Self {
        self.scale = Some(digits);
        self
    }

    /// `null: false`
    pub fn not_null(&mut self) -> &mut Self {
        self.null = false;
        self
    }

    /// `default: ...`, given as a SQL literal: `.default("0")`, `.default("'draft'")`.
    pub fn default(&mut self, sql_literal: &str) -> &mut Self {
        self.default = Some(sql_literal.to_string());
        self
    }

    /// The column's type in `dialect`. The DSL speaks SQLite's names;
    /// Postgres gets Rails' choices (bigint keys, timestamp, bytea, ...).
    fn sql_type(&self, dialect: Dialect) -> &'static str {
        match dialect {
            Dialect::Sqlite => self.sql_type,
            Dialect::Postgres if self.references.is_some() => "bigint",
            Dialect::Postgres => match self.sql_type {
                "varchar" => "character varying",
                "datetime(6)" => "timestamp(6)",
                "decimal" => "numeric",
                "blob" => "bytea",
                other => other,
            },
        }
    }

    fn to_sql(&self, dialect: Dialect) -> String {
        let mut sql = format!("\"{}\" {}", self.name, self.sql_type(dialect));
        match (self.precision, self.scale) {
            (Some(p), Some(s)) => sql.push_str(&format!("({p},{s})")),
            (Some(p), None) => sql.push_str(&format!("({p})")),
            _ => {}
        }
        if !self.null {
            sql.push_str(" NOT NULL");
        }
        if let Some(d) = &self.default {
            // `.default("0")` on a boolean means false; Postgres wants the keyword.
            let d = match (dialect, self.sql_type, d.as_str()) {
                (Dialect::Postgres, "boolean", "0" | "'0'" | "'f'") => "false",
                (Dialect::Postgres, "boolean", "1" | "'1'" | "'t'") => "true",
                _ => d,
            };
            sql.push_str(&format!(" DEFAULT {d}"));
        }
        if let Some(table) = &self.references {
            sql.push_str(&format!(" REFERENCES \"{table}\" (\"id\")"));
            // Lets fixtures load in any order (see Connection::without_foreign_keys).
            if dialect == Dialect::Postgres {
                sql.push_str(" DEFERRABLE INITIALLY IMMEDIATE");
            }
        }
        sql
    }
}

/// The block passed to `create_table`.
#[derive(Default)]
pub struct Table {
    columns: Vec<Column>,
    indexes: Vec<(Vec<String>, bool)>,
}

macro_rules! column_types {
    ($($method:ident => $sql:literal),* $(,)?) => {$(
        pub fn $method(&mut self, name: &str) -> &mut Column {
            self.columns.push(Column::new(name, $sql));
            self.columns.last_mut().unwrap()
        }
    )*};
}

impl Table {
    column_types! {
        string => "varchar",
        text => "text",
        integer => "integer",
        bigint => "bigint",
        float => "float",
        decimal => "decimal",
        boolean => "boolean",
        date => "date",
        datetime => "datetime(6)",
        time => "time",
        binary => "blob",
        json => "json",
    }

    /// `t.timestamps`
    pub fn timestamps(&mut self) {
        self.datetime("created_at").not_null();
        self.datetime("updated_at").not_null();
    }

    /// `t.references :user, null: false, foreign_key: true`
    pub fn references(&mut self, name: &str) -> &mut Column {
        let table = cruet::to_plural(name);
        let column = format!("{name}_id");
        self.indexes.push((vec![column.clone()], false));
        self.columns.push(Column { references: Some(table), null: false, ..Column::new(&column, "integer") });
        self.columns.last_mut().unwrap()
    }

    /// `t.references :commentable, polymorphic: true`: `commentable_type` and
    /// `commentable_id`, indexed together. There is no foreign key, since the
    /// id can point at any table.
    pub fn references_polymorphic(&mut self, name: &str) {
        let (type_column, id_column) = (format!("{name}_type"), format!("{name}_id"));
        self.columns.push(Column { null: false, ..Column::new(&type_column, "varchar") });
        self.columns.push(Column { null: false, ..Column::new(&id_column, "bigint") });
        self.indexes.push((vec![type_column, id_column], false));
    }

    /// `t.references :blob, foreign_key: { to_table: :active_storage_blobs }`:
    /// a `NOT NULL` bigint foreign key with a custom column name and target table, plus an index.
    pub fn references_table(&mut self, column: &str, to_table: &str) -> &mut Column {
        self.indexes.push((vec![column.to_string()], false));
        self.columns.push(Column { references: Some(to_table.to_string()), null: false, ..Column::new(column, "bigint") });
        self.columns.last_mut().unwrap()
    }

    pub fn index(&mut self, columns: &[&str], unique: bool) {
        self.indexes.push((columns.iter().map(ToString::to_string).collect(), unique));
    }
}

#[derive(Clone, Debug)]
enum Op {
    CreateTable { name: String, columns: Vec<Column>, indexes: Vec<(Vec<String>, bool)>, if_not_exists: bool },
    DropTable { name: String },
    AddColumn { table: String, column: Column },
    RemoveColumn { table: String, column: String, definition: Option<Column> },
    RenameColumn { table: String, from: String, to: String },
    AddIndex { table: String, columns: Vec<String>, unique: bool, if_not_exists: bool },
    RemoveIndex { table: String, columns: Vec<String> },
    Execute { up: String, down: Option<String> },
}

/// What a migration's `change` function receives. Operations are recorded,
/// then replayed forwards for `db:migrate` or inverted for `db:rollback`.
#[derive(Default)]
pub struct Schema {
    ops: Vec<Op>,
}

impl Schema {
    pub fn create_table(&mut self, name: &str, f: impl FnOnce(&mut Table)) {
        let mut t = Table::default();
        f(&mut t);
        self.ops.push(Op::CreateTable { name: name.into(), columns: t.columns, indexes: t.indexes, if_not_exists: false });
    }

    /// Idempotent `create_table(..., if_not_exists: true)` (also applies `IF NOT EXISTS` to inline indexes).
    pub fn create_table_if_not_exists(&mut self, name: &str, f: impl FnOnce(&mut Table)) {
        let mut t = Table::default();
        f(&mut t);
        self.ops.push(Op::CreateTable { name: name.into(), columns: t.columns, indexes: t.indexes, if_not_exists: true });
    }

    pub fn drop_table(&mut self, name: &str) {
        self.ops.push(Op::DropTable { name: name.into() });
    }

    /// `add_column :posts, :published, :boolean`. A `references` column
    /// (`"author_id"` or `"author"`) is `add_reference`: indexed, and
    /// nullable, since SQLite can't add a NOT NULL column without a default.
    pub fn add_column(&mut self, table: &str, name: &str, kind: &str) -> &mut Column {
        self.ops.push(Op::AddColumn { table: table.into(), column: typed_column(name, kind) });
        match self.ops.last_mut() {
            Some(Op::AddColumn { column, .. }) => column,
            _ => unreachable!(),
        }
    }

    /// Reversible when the type is given, like Rails. With `"references"`
    /// it is `remove_reference`: the index and foreign key go too, and come
    /// back on rollback.
    pub fn remove_column(&mut self, table: &str, name: &str, kind: Option<&str>) {
        let definition = kind.map(|k| typed_column(name, k));
        self.ops.push(Op::RemoveColumn { table: table.into(), column: name.into(), definition });
    }

    pub fn rename_column(&mut self, table: &str, from: &str, to: &str) {
        self.ops.push(Op::RenameColumn { table: table.into(), from: from.into(), to: to.into() });
    }

    pub fn add_index(&mut self, table: &str, columns: &[&str], unique: bool) {
        self.ops.push(Op::AddIndex { table: table.into(), columns: columns.iter().map(ToString::to_string).collect(), unique, if_not_exists: false });
    }

    pub fn add_index_if_not_exists(&mut self, table: &str, columns: &[&str], unique: bool) {
        self.ops.push(Op::AddIndex { table: table.into(), columns: columns.iter().map(ToString::to_string).collect(), unique, if_not_exists: true });
    }

    pub fn remove_index(&mut self, table: &str, columns: &[&str]) {
        self.ops.push(Op::RemoveIndex { table: table.into(), columns: columns.iter().map(ToString::to_string).collect() });
    }

    /// Raw SQL. Pass `down` to keep the migration reversible.
    pub fn execute(&mut self, up: &str, down: Option<&str>) {
        self.ops.push(Op::Execute { up: up.into(), down: down.map(Into::into) });
    }
}

/// Applies a [`Schema`] builder directly to the current connection (used for
/// boot-time schema preparation without recording a migration version).
pub fn apply_schema(change: impl FnOnce(&mut Schema)) -> Result<()> {
    let mut schema = Schema::default();
    change(&mut schema);
    with_connection(|c| {
        let dialect = c.dialect();
        for op in &schema.ops {
            for sql in op.up_sql(dialect) {
                c.execute(&sql, &[])?;
            }
        }
        Ok(())
    })
}

/// One column for `add_column` / `remove_column`.
fn typed_column(name: &str, kind: &str) -> Column {
    let mut t = Table::default();
    add_typed(&mut t, name, kind);
    let mut column = t.columns.remove(0);
    if column.references.is_some() {
        column.null = true;
    }
    column
}

fn add_typed(t: &mut Table, name: &str, kind: &str) {
    match kind {
        "string" => t.string(name),
        "text" => t.text(name),
        "integer" => t.integer(name),
        "bigint" => t.bigint(name),
        "float" => t.float(name),
        "decimal" => t.decimal(name),
        "boolean" => t.boolean(name),
        "date" => t.date(name),
        "datetime" | "timestamp" => t.datetime(name),
        "time" => t.time(name),
        "binary" => t.binary(name),
        "json" => t.json(name),
        "references" | "belongs_to" => t.references(name.strip_suffix("_id").unwrap_or(name)),
        other => panic!("unknown column type `{other}` for `{name}`"),
    };
}

fn index_name(table: &str, columns: &[String]) -> String {
    format!("index_{table}_on_{}", columns.join("_and_"))
}

impl Op {
    fn describe(&self) -> String {
        match self {
            Op::CreateTable { name, .. } => format!("create_table(:{name})"),
            Op::DropTable { name } => format!("drop_table(:{name})"),
            Op::AddColumn { table, column } => format!("add_column(:{table}, :{})", column.name),
            Op::RemoveColumn { table, column, .. } => format!("remove_column(:{table}, :{column})"),
            Op::RenameColumn { table, from, to } => format!("rename_column(:{table}, :{from}, :{to})"),
            Op::AddIndex { table, columns, .. } => format!("add_index(:{table}, {columns:?})"),
            Op::RemoveIndex { table, columns } => format!("remove_index(:{table}, {columns:?})"),
            Op::Execute { up, .. } => format!("execute({up:?})"),
        }
    }

    fn up_sql(&self, dialect: Dialect) -> Vec<String> {
        match self {
            Op::CreateTable { name, columns, indexes, if_not_exists } => {
                let id = match dialect {
                    Dialect::Sqlite => "\"id\" integer PRIMARY KEY AUTOINCREMENT NOT NULL",
                    Dialect::Postgres => "\"id\" bigserial PRIMARY KEY",
                };
                let mut cols = vec![id.to_string()];
                cols.extend(columns.iter().map(|c| c.to_sql(dialect)));
                let clause = if *if_not_exists { "IF NOT EXISTS " } else { "" };
                let mut sql = vec![format!("CREATE TABLE {clause}\"{name}\" ({})", cols.join(", "))];
                for (columns, unique) in indexes {
                    sql.extend(Op::AddIndex { table: name.clone(), columns: columns.clone(), unique: *unique, if_not_exists: *if_not_exists }.up_sql(dialect));
                }
                sql
            }
            Op::DropTable { name } => vec![format!("DROP TABLE \"{name}\"")],
            Op::AddColumn { table, column } => {
                let mut sql = vec![format!("ALTER TABLE \"{table}\" ADD \"{}\" {}", column.name, column.to_sql(dialect).split_once(' ').unwrap().1)];
                if column.references.is_some() {
                    sql.extend(Op::AddIndex { table: table.clone(), columns: vec![column.name.clone()], unique: false, if_not_exists: false }.up_sql(dialect));
                }
                sql
            }
            Op::RemoveColumn { table, column, .. } => vec![format!("ALTER TABLE \"{table}\" DROP COLUMN \"{column}\"")],
            Op::RenameColumn { table, from, to } => vec![format!("ALTER TABLE \"{table}\" RENAME COLUMN \"{from}\" TO \"{to}\"")],
            Op::AddIndex { table, columns, unique, if_not_exists } => {
                let cols = columns.iter().map(|c| format!("\"{c}\"")).collect::<Vec<_>>().join(", ");
                let kind = if *unique { "UNIQUE INDEX" } else { "INDEX" };
                let clause = if *if_not_exists { "IF NOT EXISTS " } else { "" };
                vec![format!("CREATE {kind} {clause}\"{}\" ON \"{table}\" ({cols})", index_name(table, columns))]
            }
            Op::RemoveIndex { table, columns } => vec![format!("DROP INDEX \"{}\"", index_name(table, columns))],
            Op::Execute { up, .. } => vec![up.clone()],
        }
    }

    /// The inverse operation, or None when irreversible.
    fn invert(&self) -> Option<Op> {
        Some(match self {
            Op::CreateTable { name, .. } => Op::DropTable { name: name.clone() },
            Op::DropTable { .. } | Op::RemoveIndex { .. } => return None,
            Op::AddColumn { table, column } => Op::RemoveColumn { table: table.clone(), column: column.name.clone(), definition: None },
            Op::RemoveColumn { table, definition, .. } => Op::AddColumn { table: table.clone(), column: definition.clone()? },
            Op::RenameColumn { table, from, to } => Op::RenameColumn { table: table.clone(), from: to.clone(), to: from.clone() },
            Op::AddIndex { table, columns, .. } => Op::RemoveIndex { table: table.clone(), columns: columns.clone() },
            Op::Execute { down, .. } => Op::Execute { up: down.clone()?, down: None },
        })
    }
}

/// SQLite refuses `DROP COLUMN` on a column that an index or foreign key
/// uses. Its indexes are dropped first; a foreign key column needs the
/// table rebuilt, as Rails' sqlite3 adapter does. The rows go out to a copy
/// and back into the recreated table, rather than renaming a new table into
/// place, so that foreign keys pointing at this table still resolve when
/// the migration commits.
fn sqlite_remove_column(c: &Connection, table: &str, column: &str) -> Result<Vec<String>> {
    let mut sql = Vec::new();
    let mut kept_indexes = Vec::new();
    for index in c.query("SELECT name, sql FROM sqlite_master WHERE type = 'index' AND tbl_name = ? AND sql IS NOT NULL", &[table.to_value()])? {
        let name: String = index.get("name")?;
        let index_sql: String = index.get("sql")?;
        let columns: Vec<Option<String>> = c.query(&format!("PRAGMA index_info(\"{name}\")"), &[])?.iter().map(|r| r.get("name")).collect::<Result<_>>()?;
        if columns.iter().any(Option::is_none) && index_sql.contains(column) {
            return Err(Error::Other(format!("Can't remove {table}.{column}: the expression index {name} uses it. Remove the index first.")));
        }
        if columns.iter().any(|n| n.as_deref() == Some(column)) {
            sql.push(format!("DROP INDEX \"{name}\""));
        } else {
            kept_indexes.push(index_sql);
        }
    }
    let foreign_keys = c.query(&format!("PRAGMA foreign_key_list(\"{table}\")"), &[])?;
    let references = |name: &str, fk: &&Row| fk.get::<String>("from").is_ok_and(|from| from == name);
    if !foreign_keys.iter().any(|fk| references(column, &fk)) {
        sql.push(format!("ALTER TABLE \"{table}\" DROP COLUMN \"{column}\""));
        return Ok(sql);
    }

    let table_sql: String = c.query_row("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?", &[table.to_value()])?;
    let table_info = c.query(&format!("PRAGMA table_info(\"{table}\")"), &[])?;
    let unquoted = table_sql.split(['"', '\'']).step_by(2).collect::<Vec<_>>().join(" ").to_uppercase();
    let mut lost: Vec<&str> = ["CHECK", "UNIQUE", "GENERATED"]
        .into_iter()
        .filter(|keyword| unquoted.split(|ch: char| !ch.is_alphanumeric() && ch != '_').any(|word| word == *keyword))
        .collect();
    if table_info.iter().filter(|info| info.get::<i64>("pk").is_ok_and(|pk| pk > 0)).count() > 1 {
        lost.push("composite PRIMARY KEY");
    }
    if !lost.is_empty() {
        return Err(Error::Other(format!("Can't remove {table}.{column}: rebuilding {table} would drop its {} constraints.", lost.join(", "))));
    }
    let autoincrement = unquoted.contains("AUTOINCREMENT");
    let sequence = if autoincrement { c.query("SELECT seq FROM sqlite_sequence WHERE name = ?", &[table.to_value()])?.into_iter().next() } else { None };
    let mut names = Vec::new();
    let mut definitions = Vec::new();
    for info in table_info {
        let name: String = info.get("name")?;
        if name == column {
            continue;
        }
        let mut definition = format!("\"{name}\" {}", info.get::<String>("type")?);
        if info.get::<i64>("pk")? > 0 {
            definition.push_str(if autoincrement { " PRIMARY KEY AUTOINCREMENT" } else { " PRIMARY KEY" });
        }
        if info.get::<i64>("notnull")? != 0 {
            definition.push_str(" NOT NULL");
        }
        if let Some(default) = info.get::<Option<String>>("dflt_value")? {
            definition.push_str(&format!(" DEFAULT {default}"));
        }
        for fk in foreign_keys.iter().filter(|fk| references(&name, fk)) {
            definition.push_str(&format!(" REFERENCES \"{}\"", fk.get::<String>("table")?));
            if let Some(to) = fk.get::<Option<String>>("to")? {
                definition.push_str(&format!(" (\"{to}\")"));
            }
            for (clause, key) in [("ON UPDATE", "on_update"), ("ON DELETE", "on_delete")] {
                let action: String = fk.get(key)?;
                if action != "NO ACTION" {
                    definition.push_str(&format!(" {clause} {action}"));
                }
            }
        }
        names.push(format!("\"{name}\""));
        definitions.push(definition);
    }
    let (names, copy) = (names.join(", "), format!("\"{table}_copy\""));
    sql.extend([
        "PRAGMA defer_foreign_keys = ON".to_string(),
        format!("CREATE TEMPORARY TABLE {copy} AS SELECT {names} FROM \"{table}\""),
        format!("DROP TABLE \"{table}\""),
        format!("CREATE TABLE \"{table}\" ({})", definitions.join(", ")),
        format!("INSERT INTO \"{table}\" ({names}) SELECT {names} FROM {copy}"),
        format!("DROP TABLE {copy}"),
    ]);
    if let Some(row) = sequence {
        let seq: i64 = row.get("seq")?;
        sql.push(format!("DELETE FROM sqlite_sequence WHERE name = '{table}'"));
        sql.push(format!("INSERT INTO sqlite_sequence (name, seq) VALUES ('{table}', {seq})"));
    }
    sql.extend(kept_indexes);
    Ok(sql)
}

fn ensure_schema_migrations() -> Result<()> {
    with_connection(|c| {
        c.execute_batch("CREATE TABLE IF NOT EXISTS \"schema_migrations\" (\"version\" varchar NOT NULL PRIMARY KEY)")?;
        Ok(())
    })
}

pub fn applied_versions() -> Result<Vec<String>> {
    ensure_schema_migrations()?;
    with_connection(|c| c.query("SELECT version FROM schema_migrations ORDER BY version", &[])?.iter().map(|r| r.get_index(0)).collect())
}

fn banner(text: String) {
    let pad = 79usize.saturating_sub(text.len() + 1);
    crate::log(format!("{text} {}", "=".repeat(pad)));
}

fn run(migration: &Migration, direction_up: bool) -> Result<()> {
    let mut schema = Schema::default();
    (migration.change)(&mut schema);
    let ops: Vec<Op> = if direction_up {
        schema.ops
    } else {
        schema
            .ops
            .iter()
            .rev()
            .map(|op| {
                op.invert().ok_or_else(|| Error::Other(format!("ActiveRecord::IrreversibleMigration: {} cannot be reverted automatically", op.describe())))
            })
            .collect::<Result<_>>()?
    };
    let label = if direction_up { ("migrating", "migrated") } else { ("reverting", "reverted") };
    banner(format!("== {} {}: {}", migration.version, migration.name, label.0));
    let started = Instant::now();
    crate::record::transaction(|| {
        for op in &ops {
            crate::log(format!("-- {}", op.describe()));
            let t = Instant::now();
            let statements = with_connection(|c| match (op, c.dialect()) {
                (Op::RemoveColumn { table, column, .. }, Dialect::Sqlite) => sqlite_remove_column(c, table, column),
                (op, dialect) => Ok(op.up_sql(dialect)),
            })?;
            for sql in statements {
                with_connection(|c| c.execute_batch(&sql))?;
            }
            crate::log(format!("   -> {:.4}s", t.elapsed().as_secs_f64()));
        }
        with_connection(|c| {
            if direction_up {
                c.execute("INSERT INTO schema_migrations (version) VALUES (?)", &[migration.version.to_value()])?;
            } else {
                c.execute("DELETE FROM schema_migrations WHERE version = ?", &[migration.version.to_value()])?;
            }
            Ok(())
        })
    })?;
    banner(format!("== {} {}: {} ({:.4}s)", migration.version, migration.name, label.1, started.elapsed().as_secs_f64()));
    crate::log("");
    Ok(())
}

/// `bin/rails db:migrate`
pub fn migrate(migrations: &[Migration]) -> Result<()> {
    with_migration_lock(|| {
        let applied = applied_versions()?;
        let mut pending: Vec<&Migration> = migrations.iter().filter(|m| !applied.iter().any(|v| v == m.version)).collect();
        pending.sort_by_key(|m| m.version);
        for m in pending {
            run(m, true)?;
        }
        Ok(())
    })
}

/// `bin/rails db:rollback STEP=n`
pub fn rollback(migrations: &[Migration], steps: usize) -> Result<()> {
    with_migration_lock(|| {
        let applied = applied_versions()?;
        for version in applied.iter().rev().take(steps) {
            let m = migrations.iter().find(|m| m.version == version).ok_or_else(|| Error::Other(format!("No migration with version {version}")))?;
            run(m, false)?;
        }
        Ok(())
    })
}

/// Holds a lock across a whole migrate or rollback, so app servers booting
/// together don't apply the same migration twice. Postgres takes a session
/// advisory lock keyed like Rails', but waits for it rather than raising
/// `ConcurrentMigrationError`: a second container's `db:prepare` then finds
/// nothing pending instead of failing the boot. SQLite locks a file beside
/// the database; a `:memory:` database is private to its connection.
fn with_migration_lock<T>(f: impl FnOnce() -> Result<T>) -> Result<T> {
    match crate::record::database_config() {
        Some(Config::Postgres(_)) => {
            let key = with_connection(|c| {
                let key = advisory_lock_key(&c.query_row::<String>("SELECT current_database()", &[])?);
                c.execute("SELECT pg_advisory_lock(?)", &[key.to_value()])?;
                Ok(key)
            })?;
            let _lock = AdvisoryLock(key);
            f()
        }
        Some(Config::Sqlite(path)) if path.as_os_str() != ":memory:" => {
            let mut lock_path = path.clone().into_os_string();
            lock_path.push(".migrate.lock");
            let file = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(lock_path)?;
            file.lock()?;
            f()
        }
        _ => f(),
    }
}

/// Releases the advisory lock even when a migration panics, so a thread that
/// survives the panic doesn't keep the lock on its connection.
struct AdvisoryLock(i64);

impl Drop for AdvisoryLock {
    fn drop(&mut self) {
        let _ = with_connection(|c| c.execute("SELECT pg_advisory_unlock(?)", &[self.0.to_value()]));
    }
}

/// `ActiveRecord::Migrator#generate_migrator_advisory_lock_id`.
fn advisory_lock_key(database: &str) -> i64 {
    const MIGRATOR_SALT: i64 = 2_053_462_845;
    let mut crc = !0u32;
    for &byte in database.as_bytes() {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0xEDB8_8320 & (crc & 1).wrapping_neg());
        }
    }
    MIGRATOR_SALT * i64::from(!crc)
}

/// `bin/rails db:migrate:status`
pub fn status(migrations: &[Migration]) -> Result<()> {
    let applied = applied_versions()?;
    println!("\ndatabase: {}\n", crate::record::database_config().map_or_default(Config::describe));
    println!(" Status   Migration ID    Migration Name");
    println!("--------------------------------------------------");
    let mut sorted: Vec<&Migration> = migrations.iter().collect();
    sorted.sort_by_key(|m| m.version);
    for m in sorted {
        let s = if applied.iter().any(|v| v == m.version) { "  up  " } else { " down " };
        println!(" {s}    {}  {}", m.version, cruet::to_sentence_case(m.name));
    }
    println!();
    Ok(())
}

/// Writes `db/schema.sql`, the Nails equivalent of `db/schema.rb`.
pub fn dump_schema(path: &std::path::Path) -> Result<()> {
    let (tables, version) = with_connection(|c| {
        let rows = c.schema_statements(crate::record::database_config().ok_or_else(|| Error::Other("No database connection established".into()))?)?;
        let version: Option<String> = c.query_row("SELECT MAX(version) FROM schema_migrations", &[]).unwrap_or(None);
        Ok((rows, version))
    })?;
    let mut out = String::from(
        "-- This file is auto-generated from the current state of the database. Instead\n-- of editing this file, please use the migrations feature of Nails to\n-- incrementally modify your database, and then regenerate this schema definition.\n--\n",
    );
    out.push_str(&format!("-- Schema version: {}\n\n", version.unwrap_or_else(|| "0".into())));
    for sql in tables {
        out.push_str(&sql);
        out.push_str(";\n\n");
    }
    std::fs::write(path, out)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn advisory_lock_key_matches_rails() {
        assert_eq!(advisory_lock_key("nails_test"), 1_472_907_414_662_105_310);
    }
}
