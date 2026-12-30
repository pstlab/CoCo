//! Persistence abstraction and database backend implementations for [`crate::CoCo`].
//!
//! CoCo separates in-memory rule evaluation ([`crate::kb::KnowledgeBase`]) from
//! durable storage through the [`Database`] trait. On startup,
//! [`crate::CoCo::new`] loads all persisted classes, objects, and rules from
//! the configured backend to hydrate the CLIPS environment; at runtime, schema
//! creations and state-change events emitted by the knowledge base are written
//! back asynchronously.
//!
//! When the `mongodb` Cargo feature is enabled (on by default), a production
//! implementation is provided in the `mongodb` submodule. Custom backends (such
//! as SQLite, PostgreSQL, or in-memory stores for testing) can be plugged in by
//! implementing [`Database`].
//!
//! # Implementing a Custom Backend
//!
//! ```no_run
//! use coco::{
//!     db::{Database, DatabaseError},
//!     model::{CoCoClass, CoCoDomain, CoCoObject, CoCoRule, CoCoValue, TimedValue},
//! };
//! use jiff::Timestamp;
//! use std::collections::{HashMap, HashSet};
//!
//! #[derive(Clone)]
//! struct MyDb;
//!
//! impl Database for MyDb {
//!     async fn create_class(&self, _class: &CoCoClass) -> Result<(), DatabaseError> {
//!         Ok(())
//!     }
//!     async fn get_classes(&self) -> Result<Vec<CoCoClass>, DatabaseError> {
//!         Ok(Vec::new())
//!     }
//!     async fn create_rule(&self, _rule: &CoCoRule) -> Result<(), DatabaseError> {
//!         Ok(())
//!     }
//!     async fn get_rules(&self) -> Result<Vec<CoCoRule>, DatabaseError> {
//!         Ok(Vec::new())
//!     }
//!     async fn create_domain(&self, _domain: &CoCoDomain) -> Result<(), DatabaseError> {
//!        Ok(())
//!     }
//!     async fn get_domains(&self) -> Result<Vec<CoCoDomain>, DatabaseError> {
//!        Ok(Vec::new())
//!     }
//!     async fn create_object(&self, object: &CoCoObject) -> Result<String, DatabaseError> {
//!         Ok(object.id.clone().unwrap_or_else(|| "generated-id".to_owned()))
//!     }
//!     async fn get_objects(
//!         &self,
//!         _classes: &HashMap<String, CoCoClass>,
//!     ) -> Result<Vec<CoCoObject>, DatabaseError> {
//!         Ok(Vec::new())
//!     }
//!     async fn get_values_history(
//!         &self,
//!         _object_id: &str,
//!         _object_classes: &HashSet<String>,
//!         _classes: &HashMap<String, CoCoClass>,
//!         _from: Timestamp,
//!         _to: Timestamp,
//!         _properties: Option<&HashSet<String>>,
//!     ) -> Result<HashMap<String, Vec<TimedValue>>, DatabaseError> {
//!         Ok(HashMap::new())
//!     }
//!     async fn add_class_to_object(
//!         &self,
//!         _object_id: &str,
//!         _class_name: &str,
//!     ) -> Result<(), DatabaseError> {
//!         Ok(())
//!     }
//!     async fn update_properties(
//!         &self,
//!         _object_id: &str,
//!         _properties: &HashMap<String, CoCoValue>,
//!     ) -> Result<(), DatabaseError> {
//!         Ok(())
//!     }
//!     async fn update_values(
//!         &self,
//!         _object_id: &str,
//!         _values: &HashMap<String, CoCoValue>,
//!         _timestamp: Timestamp,
//!     ) -> Result<(), DatabaseError> {
//!         Ok(())
//!     }
//! }
//! ```

use crate::model::{CoCoClass, CoCoDomain, CoCoObject, CoCoRule, CoCoValue, TimedValue};
use jiff::Timestamp;
use std::{
    collections::{HashMap, HashSet},
    error, fmt,
};

/// MongoDB-backed [`Database`] implementation.
#[cfg(feature = "mongodb")]
pub mod mongodb;

/// Asynchronous persistence interface required by [`crate::CoCo`].
///
/// Implementations must be cheaply [`Clone`]-able (typically wrapping a pooled
/// client or [`std::sync::Arc`]) and safe to share across Tokio tasks.
pub trait Database: Clone + Send + Sync + 'static {
    /// Persists a new [`CoCoClass`] definition.
    ///
    /// Implementations should return [`DatabaseError::AlreadyExists`] if a
    /// class with the same [`CoCoClass::name`] is already stored.
    fn create_class(&self, class: &CoCoClass) -> impl Future<Output = Result<(), DatabaseError>> + Send;

    /// Loads all persisted [`CoCoClass`] definitions.
    fn get_classes(&self) -> impl Future<Output = Result<Vec<CoCoClass>, DatabaseError>> + Send;

    /// Persists a new CLIPS [`CoCoRule`].
    ///
    /// Implementations should return [`DatabaseError::AlreadyExists`] if a rule
    /// with the same [`CoCoRule::name`] is already stored.
    fn create_rule(&self, rule: &CoCoRule) -> impl Future<Output = Result<(), DatabaseError>> + Send;

    /// Loads all persisted [`CoCoRule`] definitions.
    fn get_rules(&self) -> impl Future<Output = Result<Vec<CoCoRule>, DatabaseError>> + Send;

    /// Persists a new [`CoCoDomain`] definition.
    ///
    /// Implementations should return [`DatabaseError::AlreadyExists`] if a
    /// domain with the same [`CoCoDomain::name`] is already stored.
    fn create_domain(&self, domain: &CoCoDomain) -> impl Future<Output = Result<(), DatabaseError>> + Send;

    /// Loads all persisted [`CoCoDomain`] definitions.
    fn get_domains(&self) -> impl Future<Output = Result<Vec<CoCoDomain>, DatabaseError>> + Send;

    /// Persists a new [`CoCoObject`] and returns its assigned identifier.
    ///
    /// If `object.id` is `Some`, implementations should store the object under
    /// that identifier and return [`DatabaseError::AlreadyExists`] on conflict.
    /// If `object.id` is `None`, implementations must generate a unique ID
    /// (without whitespace) and return it.
    fn create_object(&self, object: &CoCoObject) -> impl Future<Output = Result<String, DatabaseError>> + Send;

    /// Loads all persisted [`CoCoObject`] instances.
    ///
    /// The `classes` registry is provided so backends storing untagged values
    /// (such as JSON or BSON) can reconstruct strongly typed [`CoCoValue`]s
    /// against each object's class hierarchy.
    fn get_objects(&self, classes: &HashMap<String, CoCoClass>) -> impl Future<Output = Result<Vec<CoCoObject>, DatabaseError>> + Send;

    /// Queries historical dynamic property values for `object_id` within the
    /// inclusive time range `[from, to]`, ordered chronologically per property.
    ///
    /// When `properties` is `Some`, only the specified property names are
    /// returned. The `object_classes` and `classes` parameters provide the
    /// schema needed to decode untagged stored values into [`CoCoValue`]s.
    fn get_values_history(&self, object_id: &str, object_classes: &HashSet<String>, classes: &HashMap<String, CoCoClass>, from: Timestamp, to: Timestamp, properties: Option<&HashSet<String>>) -> impl Future<Output = Result<HashMap<String, Vec<TimedValue>>, DatabaseError>> + Send;

    /// Appends `class_name` to the persisted class set of `object_id`.
    ///
    /// Implementations should return [`DatabaseError::NotFound`] if no object
    /// with `object_id` exists.
    fn add_class_to_object(&self, object_id: &str, class_name: &str) -> impl Future<Output = Result<(), DatabaseError>> + Send;

    /// Persists updated static `properties` for `object_id`, merging them into
    /// any previously stored static properties.
    ///
    /// Implementations should return [`DatabaseError::NotFound`] if no object
    /// with `object_id` exists.
    fn update_properties(&self, object_id: &str, properties: &HashMap<String, CoCoValue>) -> impl Future<Output = Result<(), DatabaseError>> + Send;

    /// Persists updated dynamic `values` recorded at `timestamp` for
    /// `object_id`.
    ///
    /// Backends may also append historical observations (e.g., to a time-series
    /// collection) in addition to updating the object's latest values.
    /// Implementations should return [`DatabaseError::NotFound`] if no object
    /// with `object_id` exists.
    fn update_values(&self, object_id: &str, values: &HashMap<String, CoCoValue>, timestamp: Timestamp) -> impl Future<Output = Result<(), DatabaseError>> + Send;
}

/// Errors returned by [`Database`] operations and auxiliary persistence stores.
#[derive(Debug)]
pub enum DatabaseError {
    /// Failed to establish or maintain a connection to the database backend.
    Connection(String),
    /// A read or write query failed on the database backend.
    Query(String),
    /// Failed to encode or decode a domain type to or from the storage format.
    Serialization(String),
    /// The target record could not be found.
    NotFound(String),
    /// A record with the same unique key already exists.
    AlreadyExists(String),
}

impl fmt::Display for DatabaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connection(msg) => write!(f, "Database connection error: {msg}"),
            Self::Query(msg) => write!(f, "Database query error: {msg}"),
            Self::Serialization(msg) => write!(f, "Database serialization error: {msg}"),
            Self::NotFound(msg) => write!(f, "Record not found: {msg}"),
            Self::AlreadyExists(msg) => write!(f, "Record already exists: {msg}"),
        }
    }
}

impl error::Error for DatabaseError {}
