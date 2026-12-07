use crate::model::{CoCoClass, CoCoObject, CoCoRule, CoCoValue};
use jiff::Timestamp;
use std::{collections::HashMap, error, fmt};

#[cfg(feature = "mongodb")]
pub mod mongodb;

pub trait Database: Clone + Send + Sync + 'static {
    fn create_class(&self, class: &CoCoClass) -> impl Future<Output = Result<(), DatabaseError>> + Send;
    fn get_classes(&self) -> impl Future<Output = Result<Vec<CoCoClass>, DatabaseError>> + Send;

    fn create_rule(&self, rule: &CoCoRule) -> impl Future<Output = Result<(), DatabaseError>> + Send;
    fn get_rules(&self) -> impl Future<Output = Result<Vec<CoCoRule>, DatabaseError>> + Send;

    fn create_object(&self, object: &CoCoObject) -> impl Future<Output = Result<String, DatabaseError>> + Send;
    fn get_objects(&self, classes: &HashMap<String, CoCoClass>) -> impl Future<Output = Result<Vec<CoCoObject>, DatabaseError>> + Send;

    fn add_class_to_object(&self, object_id: &str, class_name: &str) -> impl Future<Output = Result<(), DatabaseError>> + Send;
    fn update_properties(&self, object_id: &str, properties: &HashMap<String, CoCoValue>) -> impl Future<Output = Result<(), DatabaseError>> + Send;
    fn update_values(&self, object_id: &str, values: &HashMap<String, CoCoValue>, timestamp: Timestamp) -> impl Future<Output = Result<(), DatabaseError>> + Send;
}

#[derive(Debug)]
pub enum DatabaseError {
    Connection(String),
    Query(String),
    Serialization(String),
    NotFound(String),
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
