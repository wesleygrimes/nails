//! What `nails console` uses to keep `let` bindings between lines. Each line
//! runs in a new process, so after a line runs every binding it touched is
//! saved as JSON, and the next line's program rebuilds it from that instead
//! of running its `let` again (which would, say, create the record twice).
//!
//! `(&&&&Binding(&x)).snapshot()` picks the first that fits: a record, a
//! `Vec` of records, or any serde value. Other bindings aren't saved, so the
//! console runs their `let` again.

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::db::{Row, Value};
use crate::{Error, Model, Result};

pub struct Binding<'a, T>(pub &'a T);

pub trait SnapshotRecord {
    fn snapshot(&self) -> Option<String>;
}

impl<M: Model> SnapshotRecord for &&&Binding<'_, M> {
    fn snapshot(&self) -> Option<String> {
        Some(format!("record\t{}", serde_json::to_string(&record_values(self.0)).ok()?))
    }
}

pub trait SnapshotRecords {
    fn snapshot(&self) -> Option<String>;
}

impl<M: Model> SnapshotRecords for &&Binding<'_, Vec<M>> {
    fn snapshot(&self) -> Option<String> {
        Some(format!("records\t{}", serde_json::to_string(&self.0.iter().map(record_values).collect::<Vec<_>>()).ok()?))
    }
}

pub trait SnapshotValue {
    fn snapshot(&self) -> Option<String>;
}

impl<T: Serialize + DeserializeOwned> SnapshotValue for &Binding<'_, T> {
    fn snapshot(&self) -> Option<String> {
        Some(format!("value\t{}", serde_json::to_string(self.0).ok()?))
    }
}

pub trait SnapshotNone {
    fn snapshot(&self) -> Option<String>;
}

impl<T> SnapshotNone for Binding<'_, T> {
    fn snapshot(&self) -> Option<String> {
        None
    }
}

/// `let p = restore_record(|| Ok(<the original expression>), json)?`: the
/// closure is never called; it only gives the binding its type.
pub fn restore_record<M: Model>(_: impl FnOnce() -> Result<M>, json: &str) -> Result<M> {
    record_from_values(parse(json)?)
}

pub fn restore_records<M: Model>(_: impl FnOnce() -> Result<Vec<M>>, json: &str) -> Result<Vec<M>> {
    parse::<Vec<Vec<Value>>>(json)?.into_iter().map(record_from_values).collect()
}

pub fn restore_value<T: DeserializeOwned>(_: impl FnOnce() -> Result<T>, json: &str) -> Result<T> {
    parse(json)
}

fn parse<T: DeserializeOwned>(json: &str) -> Result<T> {
    serde_json::from_str(json).map_err(|e| Error::Other(format!("couldn't restore a console variable: {e}")))
}

fn record_values<M: Model>(record: &M) -> Vec<Value> {
    [vec![Value::Integer(record.id())], record.values()].concat()
}

fn record_from_values<M: Model>(values: Vec<Value>) -> Result<M> {
    let columns = std::iter::once("id").chain(M::COLUMNS.iter().copied()).map(String::from).collect();
    M::from_row(&Row::new(columns, values))
}
