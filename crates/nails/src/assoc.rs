//! Association metadata and eager loading (`includes`).
//!
//! `#[nails::model]` generates one typed constant per association, such as
//! `Post::COMMENTS: Association<Post, Comment>`. Pass them to
//! `Relation::includes` to load each association in a single query instead of
//! one per record, then read them back with [`Loaded::many`] / [`Loaded::one`].
//!
//! A polymorphic `belongs_to` gets a [`Polymorphic`] constant instead, which
//! names its target types: `Comment::COMMENTABLE.of::<Post>().of::<Article>()`
//! loads each type in one query; read it back with [`Loaded::polymorphic`].

use std::any::Any;
use std::collections::HashMap;
use std::marker::PhantomData;
use std::ops::Deref;
use std::time::Instant;

use serde::{Serialize, Serializer};

use crate::db::{Value, quote_ident};
use crate::error::{Error, Result};
use crate::record::{Errors, Model, Relation, log_sql, qualified_order, with_connection};

#[derive(Clone, Copy, Debug)]
pub enum AssociationKind {
    /// `has_many :comments` (foreign key on the target)
    HasMany { foreign_key: &'static str },
    /// `has_one :profile` (foreign key on the target)
    HasOne { foreign_key: &'static str },
    /// `has_many :comments, as: :commentable` (id and type columns on the target)
    HasManyAs { foreign_key: &'static str, type_column: &'static str, type_name: &'static str },
    /// `has_one :image, as: :imageable`
    HasOneAs { foreign_key: &'static str, type_column: &'static str, type_name: &'static str },
    /// `belongs_to :post` (foreign key on the owner)
    BelongsTo { foreign_key: &'static str },
    /// `has_many :tags, through: :taggings` (both keys on the through table)
    Through { table: &'static str, owner_key: &'static str, target_key: &'static str, one: bool },
    /// `has_many :comments, through: :posts` (the target holds the through
    /// table's key)
    ThroughHasMany { table: &'static str, owner_key: &'static str, foreign_key: &'static str, one: bool },
}

/// The kind of a `through` association: over a join table when the through
/// table has the target's key (`taggings.tag_id`), else over a has_many
/// whose records the target points at (`comments.post_id`).
#[doc(hidden)]
pub const fn through(
    table: &'static str,
    columns: &[&str],
    owner_key: &'static str,
    target_key: &'static str,
    foreign_key: &'static str,
    one: bool,
) -> AssociationKind {
    let mut i = 0;
    while i < columns.len() {
        if columns[i].len() == target_key.len() {
            let (a, b) = (columns[i].as_bytes(), target_key.as_bytes());
            let mut j = 0;
            while j < a.len() && a[j] == b[j] {
                j += 1;
            }
            if j == a.len() {
                return AssociationKind::Through { table, owner_key, target_key, one };
            }
        }
        i += 1;
    }
    AssociationKind::ThroughHasMany { table, owner_key, foreign_key, one }
}

/// A typed association from `O` to `T`.
pub struct Association<O, T> {
    pub name: &'static str,
    pub kind: AssociationKind,
    order: Option<&'static str>,
    foreign_key_of: Option<fn(&O) -> i64>,
    _types: PhantomData<fn() -> (O, T)>,
}

impl<O, T> Clone for Association<O, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<O, T> Copy for Association<O, T> {}

impl<O, T> Association<O, T> {
    pub const fn new(name: &'static str, kind: AssociationKind) -> Self {
        Self { name, kind, order: None, foreign_key_of: None, _types: PhantomData }
    }

    /// `belongs_to`, reading each record's foreign key with `foreign_key_of`.
    pub const fn belongs_to(name: &'static str, foreign_key: &'static str, foreign_key_of: fn(&O) -> i64) -> Self {
        Self { name, kind: AssociationKind::BelongsTo { foreign_key }, order: None, foreign_key_of: Some(foreign_key_of), _types: PhantomData }
    }

    /// `has_many :comments, -> { order(...) }`: the order preloads use, given
    /// as column names like [`Relation::order`].
    pub const fn order(mut self, order: &'static str) -> Self {
        self.order = Some(order);
        self
    }
}

impl<O: Model, T: Model> Association<O, T> {
    /// `dependent: :nullify`: clears the foreign key (and type, for `as`) on
    /// the owner's records in one UPDATE, skipping callbacks.
    #[doc(hidden)]
    pub fn nullify(&self, owner_id: i64) -> Result<()> {
        let (sql, binds) = match self.kind {
            AssociationKind::HasMany { foreign_key } | AssociationKind::HasOne { foreign_key } => {
                let fk = quote_ident(foreign_key);
                (format!("UPDATE {} SET {fk} = NULL WHERE {fk} = ?", quote_ident(T::TABLE)), vec![(foreign_key.to_string(), Value::Integer(owner_id))])
            }
            AssociationKind::HasManyAs { foreign_key, type_column, type_name } | AssociationKind::HasOneAs { foreign_key, type_column, type_name } => {
                let (fk, tc) = (quote_ident(foreign_key), quote_ident(type_column));
                (
                    format!("UPDATE {} SET {fk} = NULL, {tc} = NULL WHERE {fk} = ? AND {tc} = ?", quote_ident(T::TABLE)),
                    vec![(foreign_key.to_string(), Value::Integer(owner_id)), (type_column.to_string(), Value::Text(type_name.to_string()))],
                )
            }
            AssociationKind::BelongsTo { .. } | AssociationKind::Through { .. } | AssociationKind::ThroughHasMany { .. } => {
                return Err(Error::Other(format!("dependent nullify isn't supported on {}", self.name)));
            }
        };
        let started = Instant::now();
        let values: Vec<Value> = binds.iter().map(|(_, v)| v.clone()).collect();
        with_connection(|c| c.execute(&sql, &values))?;
        log_sql(&format!("{} Update All", T::MODEL_NAME), &sql, &binds, started);
        Ok(())
    }

    /// Applies the association's `order`, qualifying bare column names with
    /// the target table so joins can't make them ambiguous.
    #[doc(hidden)]
    pub fn ordered(&self, relation: Relation<T>) -> Relation<T> {
        match self.order {
            Some(order) => relation.order(&qualified_order(T::TABLE, order)),
            None => relation,
        }
    }

    /// The JOIN a `through` association reads its target through, and the
    /// column there holding the owner's id.
    fn through_join(&self) -> Option<(String, String)> {
        let (table, owner_key, on) = match self.kind {
            AssociationKind::Through { table, owner_key, target_key, .. } => {
                (table, owner_key, format!("{}.\"id\" = {}.{}", quote_ident(T::TABLE), quote_ident(table), quote_ident(target_key)))
            }
            AssociationKind::ThroughHasMany { table, owner_key, foreign_key, .. } => {
                (table, owner_key, format!("{}.{} = {}.\"id\"", quote_ident(T::TABLE), quote_ident(foreign_key), quote_ident(table)))
            }
            _ => return None,
        };
        Some((format!("INNER JOIN {} ON {on}", quote_ident(table)), format!("{}.{}", quote_ident(table), quote_ident(owner_key))))
    }

    /// `post.tags()`: the targets of a `through` association.
    #[doc(hidden)]
    pub fn through_relation(&self, owner_id: i64) -> Relation<T> {
        match self.through_join() {
            Some((join, owner)) => self.ordered(Relation::new()).joins(&join).where_(&format!("{owner} = ?"), &[&owner_id]),
            None => Relation::new().none(),
        }
    }

    /// Adding and removing records only works through a join table, as in
    /// Rails.
    #[doc(hidden)]
    pub fn check_join_table(&self) -> Result<()> {
        match self.kind {
            AssociationKind::ThroughHasMany { table, .. } => {
                Err(Error::Other(format!("can't modify {} because it goes through a has_many of {table}, not a join table", self.name)))
            }
            _ => Ok(()),
        }
    }
}

/// The error destroying a record returns when its `restrict_with_error` (or,
/// with `raise`, `restrict_with_exception`) association isn't empty.
#[doc(hidden)]
pub fn delete_restriction(name: &str, one: bool, raise: bool) -> Error {
    let name = name.replace('_', " ");
    if raise {
        return Error::DeleteRestriction(format!("Cannot delete record because of dependent {name}"));
    }
    let message =
        if one { format!("Cannot delete record because a dependent {name} exists") } else { format!("Cannot delete record because dependent {name} exist") };
    let mut errors = Errors::default();
    errors.add("base", message);
    Error::RecordInvalid(errors)
}

type Slot = (Box<dyn Any + Send + Sync>, fn(&dyn Any) -> serde_json::Value);

/// Something `includes` can preload for a list of `O` records.
pub trait Preload<O> {
    fn name(&self) -> &'static str;
    /// One slot per record, in the same order as `records`.
    fn preload(&self, records: &[O]) -> Result<Vec<Slot>>;
}

fn to_json<V: Serialize>(v: &V) -> serde_json::Value {
    serde_json::to_value(v).unwrap_or_default()
}

impl<O, T> Preload<O> for Association<O, T>
where
    O: Model,
    T: Model + Send + Sync + 'static,
{
    fn name(&self) -> &'static str {
        self.name
    }

    fn preload(&self, records: &[O]) -> Result<Vec<Slot>> {
        if records.is_empty() {
            return Ok(vec![]);
        }
        let ids: Vec<i64> = records.iter().map(Model::id).collect();
        let grouped = |pairs: Vec<(i64, T)>| {
            let mut map: HashMap<i64, Vec<T>> = HashMap::new();
            for (owner, record) in pairs {
                map.entry(owner).or_default().push(record);
            }
            map
        };
        Ok(match self.kind {
            AssociationKind::HasMany { foreign_key } => {
                let column = format!("\"{}\".\"{foreign_key}\"", T::TABLE);
                let mut map = grouped(self.ordered(Relation::new()).where_in_expr(&column, &ids).load_pairs(&column)?);
                ids.iter().map(|id| many_slot(map.remove(id).unwrap_or_default())).collect()
            }
            AssociationKind::Through { one, .. } | AssociationKind::ThroughHasMany { one, .. } => {
                let (join, column) = self.through_join().unwrap_or_default();
                let mut map = grouped(self.ordered(Relation::new()).joins(&join).where_in_expr(&column, &ids).load_pairs(&column)?);
                ids.iter()
                    .map(|id| {
                        let records = map.remove(id).unwrap_or_default();
                        if one { one_slot(records.into_iter().next()) } else { many_slot(records) }
                    })
                    .collect()
            }
            AssociationKind::HasManyAs { foreign_key, type_column, type_name } => {
                let column = format!("\"{}\".\"{foreign_key}\"", T::TABLE);
                let of_type = format!("\"{}\".\"{type_column}\" = ?", T::TABLE);
                let mut map = grouped(self.ordered(Relation::new()).where_(&of_type, &[&type_name]).where_in_expr(&column, &ids).load_pairs(&column)?);
                ids.iter().map(|id| many_slot(map.remove(id).unwrap_or_default())).collect()
            }
            AssociationKind::HasOneAs { foreign_key, type_column, type_name } => {
                let column = format!("\"{}\".\"{foreign_key}\"", T::TABLE);
                let of_type = format!("\"{}\".\"{type_column}\" = ?", T::TABLE);
                let mut map = grouped(self.ordered(Relation::new()).where_(&of_type, &[&type_name]).where_in_expr(&column, &ids).load_pairs(&column)?);
                ids.iter().map(|id| one_slot(map.remove(id).and_then(|v| v.into_iter().next()))).collect()
            }
            AssociationKind::HasOne { foreign_key } => {
                let column = format!("\"{}\".\"{foreign_key}\"", T::TABLE);
                let mut map = grouped(self.ordered(Relation::new()).where_in_expr(&column, &ids).load_pairs(&column)?);
                ids.iter().map(|id| one_slot(map.remove(id).and_then(|v| v.into_iter().next()))).collect()
            }
            AssociationKind::BelongsTo { foreign_key } => {
                let key =
                    self.foreign_key_of.ok_or_else(|| Error::Other(format!("preloading {} needs Association::belongs_to to read {foreign_key}", self.name)))?;
                let keys: Vec<Option<i64>> = records.iter().map(|r| Some(key(r))).collect();
                load_targets::<T>(&keys)?.into_iter().flatten().collect()
            }
        })
    }
}

type TargetLoader = fn(&[Option<i64>]) -> Result<Vec<Option<Slot>>>;

/// A polymorphic `belongs_to` from `O`, preloading the target types named
/// with [`Polymorphic::of`].
pub struct Polymorphic<O> {
    pub name: &'static str,
    pub foreign_key: &'static str,
    pub type_column: &'static str,
    pointer: fn(&O) -> (&str, i64),
    targets: Vec<(&'static str, TargetLoader)>,
}

impl<O> Polymorphic<O> {
    /// `pointer` reads a record's type and id columns.
    pub const fn new(name: &'static str, foreign_key: &'static str, type_column: &'static str, pointer: fn(&O) -> (&str, i64)) -> Self {
        Self { name, foreign_key, type_column, pointer, targets: Vec::new() }
    }

    /// Also preload targets of type `T`.
    pub fn of<T: Model + Send + Sync + 'static>(mut self) -> Self {
        self.targets.push((T::MODEL_NAME, load_targets::<T>));
        self
    }
}

fn load_targets<T: Model + Send + Sync + 'static>(keys: &[Option<i64>]) -> Result<Vec<Option<Slot>>> {
    let mut wanted: Vec<i64> = keys.iter().flatten().copied().collect();
    wanted.sort_unstable();
    wanted.dedup();
    if wanted.is_empty() {
        return Ok(keys.iter().map(|_| None).collect());
    }
    let column = format!("{}.{}", quote_ident(T::TABLE), quote_ident("id"));
    let found: HashMap<i64, T> = Relation::<T>::new().where_in_expr(&column, &wanted).load_pairs(&column)?.into_iter().collect();
    Ok(keys.iter().map(|k| k.map(|k| one_slot(found.get(&k).cloned()))).collect())
}

impl<O: Model> Preload<O> for Polymorphic<O> {
    fn name(&self) -> &'static str {
        self.name
    }

    fn preload(&self, records: &[O]) -> Result<Vec<Slot>> {
        let pointers: Vec<(&str, i64)> = records.iter().map(self.pointer).collect();
        let mut slots: Vec<Slot> =
            records.iter().map(|_| (Box::new(()) as Box<dyn Any + Send + Sync>, null_json as fn(&dyn Any) -> serde_json::Value)).collect();
        for (type_name, load) in &self.targets {
            let keys: Vec<Option<i64>> = pointers.iter().map(|(t, id)| (t == type_name).then_some(*id)).collect();
            for (slot, loaded) in slots.iter_mut().zip(load(&keys)?) {
                if let Some(loaded) = loaded {
                    *slot = loaded;
                }
            }
        }
        Ok(slots)
    }
}

fn null_json(_: &dyn Any) -> serde_json::Value {
    serde_json::Value::Null
}

fn many_slot<T: Serialize + Send + Sync + 'static>(records: Vec<T>) -> Slot {
    fn serialize<T: Serialize + 'static>(value: &dyn Any) -> serde_json::Value {
        to_json(value.downcast_ref::<Vec<T>>().expect("association slot type"))
    }
    (Box::new(records), serialize::<T>)
}

fn one_slot<T: Serialize + Send + Sync + 'static>(record: Option<T>) -> Slot {
    fn serialize<T: Serialize + 'static>(value: &dyn Any) -> serde_json::Value {
        to_json(value.downcast_ref::<Option<T>>().expect("association slot type"))
    }
    (Box::new(record), serialize::<T>)
}

/// A record with preloaded associations. Derefs to the record, and serializes
/// as the record's fields plus one key per association, so templates can
/// write `post.comments`.
pub struct Loaded<M> {
    record: M,
    associations: Vec<(&'static str, Slot)>,
}

impl<M> Deref for Loaded<M> {
    type Target = M;
    fn deref(&self) -> &M {
        &self.record
    }
}

impl<M> Loaded<M> {
    fn slot(&self, name: &str) -> &(dyn Any + Send + Sync) {
        self.associations
            .iter()
            .find(|(n, _)| *n == name)
            .map_or_else(|| panic!("association `{name}` was not preloaded; add .includes(...) for it"), |(_, (value, _))| value.as_ref())
    }

    /// The preloaded records of a `has_many` (or `through`) association.
    pub fn many<T: 'static>(&self, association: Association<M, T>) -> &[T] {
        self.slot(association.name).downcast_ref::<Vec<T>>().map(Vec::as_slice).expect("association type mismatch")
    }

    /// The preloaded record of a `has_one` or `belongs_to` association.
    pub fn one<T: 'static>(&self, association: Association<M, T>) -> Option<&T> {
        self.slot(association.name).downcast_ref::<Option<T>>().expect("association type mismatch").as_ref()
    }

    /// The preloaded target of a polymorphic `belongs_to`, when it is a `T`;
    /// `None` when it points at another type or at nothing.
    pub fn polymorphic<T: 'static>(&self, association: Polymorphic<M>) -> Option<&T> {
        self.slot(association.name).downcast_ref::<Option<T>>().and_then(Option::as_ref)
    }

    pub fn into_record(self) -> M {
        self.record
    }
}

impl<M: Serialize> Serialize for Loaded<M> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut value = serde_json::to_value(&self.record).map_err(serde::ser::Error::custom)?;
        if let serde_json::Value::Object(map) = &mut value {
            for (name, (slot, serialize_slot)) in &self.associations {
                map.insert(name.to_string(), serialize_slot(slot.as_ref()));
            }
        }
        value.serialize(serializer)
    }
}

impl<M: std::fmt::Debug> std::fmt::Debug for Loaded<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let names: Vec<&str> = self.associations.iter().map(|(n, _)| *n).collect();
        f.debug_struct("Loaded").field("record", &self.record).field("includes", &names).finish()
    }
}

pub(crate) fn attach<M: Model>(records: Vec<M>, preloads: &[Box<dyn Preload<M>>]) -> Result<Vec<Loaded<M>>> {
    let mut slots: Vec<Vec<(&'static str, Slot)>> = records.iter().map(|_| vec![]).collect();
    for preload in preloads {
        let loaded = preload.preload(&records)?;
        if loaded.len() != records.len() {
            return Err(Error::Other(format!("preloading {} returned the wrong number of rows", preload.name())));
        }
        for (i, slot) in loaded.into_iter().enumerate() {
            slots[i].push((preload.name(), slot));
        }
    }
    Ok(records.into_iter().zip(slots).map(|(record, associations)| Loaded { record, associations }).collect())
}
