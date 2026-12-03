//! Facets: the typed metadata attached to runs, jobs and datasets.
//!
//! Every core facet of the OpenLineage specification has a struct here. Attach one with
//! `set_facet` (or `with`) on a [`Run`](crate::Run), [`Job`](crate::Job) or
//! [`Dataset`](crate::Dataset); read it back with `facet`. The marker traits make placement a
//! compile-time property: a dataset facet cannot be put on a run.
//!
//! ```
//! use rustlineage::facets::{Schema, Sql};
//! use rustlineage::{Dataset, Job};
//!
//! let job = Job::new("analytics", "daily_sales").with(Sql::new("SELECT * FROM orders"));
//! let orders = Dataset::new("postgres://db:5432", "shop.public.orders")
//!     .with(Schema::from_fields([("id", "bigint"), ("amount", "numeric(10,2)")]));
//!
//! assert_eq!(job.facet::<Sql>().unwrap().unwrap().query, "SELECT * FROM orders");
//! assert_eq!(orders.facet::<Schema>().unwrap().unwrap().fields.len(), 2);
//! ```
//!
//! Facets this crate does not know — from other producers, or your own — live in the same
//! [`Facets`] map as raw JSON and survive a round trip unchanged.

/// Declares a facet type: key, schema file version, file and `$defs` name, and where it may go.
macro_rules! facet {
    ($ty:ty, $key:literal, $version:literal, $file:literal, $def:literal, [$($marker:ident),+]) => {
        impl $crate::model::facets::Facet for $ty {
            const KEY: &'static str = $key;
            const SCHEMA_URL: &'static str = concat!(
                "https://openlineage.io/spec/facets/", $version, "/", $file, ".json#/$defs/", $def
            );
        }
        $(impl $crate::model::facets::$marker for $ty {})+
    };
}

mod dataset;
mod job;
mod run;

pub use dataset::*;
pub use job::*;
pub use run::*;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fmt;

/// A facet type: a JSON object stored under [`Facet::KEY`] and described by [`Facet::SCHEMA_URL`].
///
/// `_producer` and `_schemaURL` are not fields of the struct: the schema URL is a property of the
/// type and the producer of the program that emits the event.
pub trait Facet: Serialize + DeserializeOwned {
    /// The key the facet is stored under, e.g. `"schema"`.
    const KEY: &'static str;
    /// The versioned JSON-schema URL written to `_schemaURL`.
    const SCHEMA_URL: &'static str;
}

/// A facet that belongs on a [`Run`](crate::Run).
pub trait RunFacet: Facet {}
/// A facet that belongs on a [`Job`](crate::Job).
pub trait JobFacet: Facet {}
/// A facet that belongs on any [`Dataset`](crate::Dataset) (`facets`).
pub trait DatasetFacet: Facet {}
/// A facet that belongs on an input dataset (`inputFacets`).
pub trait InputDatasetFacet: Facet {}
/// A facet that belongs on an output dataset (`outputFacets`).
pub trait OutputDatasetFacet: Facet {}

/// A typed read found a facet under the key whose JSON does not match the type.
#[derive(Debug, thiserror::Error)]
#[error("facet `{key}` does not match its type: {source}")]
pub struct FacetError {
    /// The facet key.
    pub key: String,
    /// What did not match.
    #[source]
    pub source: serde_json::Error,
}

/// Facet key → facet JSON, in key order (stable output).
///
/// Typed access goes through [`Facets::get`] and [`Facets::set`]; raw JSON through
/// [`Facets::insert`] and [`Facets::get_raw`].
#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Facets(BTreeMap<String, Value>);

impl Facets {
    /// An empty map.
    pub fn new() -> Self {
        Self::default()
    }

    /// The typed facet under `F::KEY`: `Ok(None)` when absent or marked `_deleted`.
    pub fn get<F: Facet>(&self) -> Result<Option<F>, FacetError> {
        match self.0.get(F::KEY) {
            None => Ok(None),
            Some(value) if is_deleted(value) => Ok(None),
            Some(value) => F::deserialize(value)
                .map(Some)
                .map_err(|source| FacetError {
                    key: F::KEY.to_string(),
                    source,
                }),
        }
    }

    /// Store `facet` under `F::KEY` with its `_schemaURL`, replacing what was there.
    ///
    /// `_producer` is filled in when the event gets its producer
    /// ([`RunEvent::with_producer`](crate::RunEvent::with_producer), or the client at emit).
    pub fn set<F: Facet>(&mut self, facet: F) {
        let mut object = match serde_json::to_value(facet) {
            Ok(Value::Object(object)) => object,
            // Every facet type is a struct with string keys; the facet schema tests cover each.
            Ok(other) => unreachable!("facet `{}` serialised to {other}", F::KEY),
            Err(error) => unreachable!("facet `{}` failed to serialise: {error}", F::KEY),
        };
        object.insert("_schemaURL".into(), Value::String(F::SCHEMA_URL.into()));
        self.0.insert(F::KEY.into(), Value::Object(object));
    }

    /// Store raw JSON under `key` — for custom facets or facets from other producers.
    ///
    /// A custom facet needs `_producer` and `_schemaURL` to validate; `_producer` is filled in
    /// with the event's producer when it is missing.
    pub fn insert(&mut self, key: impl Into<String>, value: Value) -> Option<Value> {
        self.0.insert(key.into(), value)
    }

    /// The raw JSON under `key`.
    pub fn get_raw(&self, key: &str) -> Option<&Value> {
        self.0.get(key)
    }

    /// Remove and return the raw JSON under `key`.
    pub fn remove(&mut self, key: &str) -> Option<Value> {
        self.0.remove(key)
    }

    /// Whether a facet is stored under `key`.
    pub fn contains_key(&self, key: &str) -> bool {
        self.0.contains_key(key)
    }

    /// Key/JSON pairs in key order.
    pub fn iter(&self) -> impl Iterator<Item = (&String, &Value)> {
        self.0.iter()
    }

    /// Number of facets.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether there are no facets.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Set `_producer` on every facet object that has none.
    pub(crate) fn fill_producer(&mut self, producer: &str) {
        for value in self.0.values_mut() {
            if let Value::Object(object) = value {
                object
                    .entry("_producer")
                    .or_insert_with(|| Value::String(producer.to_string()));
            }
        }
    }
}

impl fmt::Debug for Facets {
    /// Values of the environment-variables facet are never printed.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut map = f.debug_map();
        for (key, value) in &self.0 {
            if key == EnvironmentVariables::KEY {
                map.entry(key, &"<redacted>");
            } else {
                map.entry(key, value);
            }
        }
        map.finish()
    }
}

impl FromIterator<(String, Value)> for Facets {
    fn from_iter<I: IntoIterator<Item = (String, Value)>>(iter: I) -> Self {
        Self(iter.into_iter().collect())
    }
}

impl IntoIterator for Facets {
    type Item = (String, Value);
    type IntoIter = std::collections::btree_map::IntoIter<String, Value>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a> IntoIterator for &'a Facets {
    type Item = (&'a String, &'a Value);
    type IntoIter = std::collections::btree_map::Iter<'a, String, Value>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

fn is_deleted(value: &Value) -> bool {
    value.get("_deleted").and_then(Value::as_bool) == Some(true)
}

pub use crate::model::Extra;

/// A tag on a run or job (`tags` facet entries).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tag {
    /// Tag key.
    pub key: String,
    /// Tag value.
    pub value: String,
    /// Where the tag came from, e.g. `"CONFIG"` or `"USER"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

impl Tag {
    /// A tag without a source.
    pub fn new(key: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            value: value.into(),
            source: None,
        }
    }
}

/// An owner of a job or dataset (`ownership` facet entries).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Owner {
    /// Owner identifier, ideally a URN such as `team:data` or `user:jdoe`.
    pub name: String,
    /// Kind of ownership, e.g. `"MAINTAINER"`.
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
}

impl Owner {
    /// An owner without a kind.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            kind: None,
        }
    }
}
