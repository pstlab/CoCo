//! Core domain types and schema-driven JSON validation for CoCo.
//!
//! This module defines the data model shared by the CLIPS knowledge base, the
//! persistence layer, external modules, and the HTTP/WebSocket API:
//!
//! - [`CoCoClass`] describes an entity type with optional multiple inheritance
//!   (`parents`), [`static_properties`](CoCoClass::static_properties) (slowly
//!   changing metadata), and [`dynamic_properties`](CoCoClass::dynamic_properties)
//!   (time-stamped observations/readings).
//! - [`CoCoProperty`] and [`CoCoPropertyKind`] specify property types, default
//!   values, numeric bounds, symbol enumerations, and object-reference targets.
//! - [`CoCoObject`] represents an entity instance belonging to one or more
//!   classes, holding its static [`CoCoValue`]s and dynamic [`TimedValue`]s.
//! - [`CoCoRule`] wraps a named CLIPS rule definition.
//! - [`object_from_json`], [`values_from_json`], and [`value_from_json`] parse
//!   and validate untrusted JSON payloads against the resolved class hierarchy.
//!
//! # Example
//!
//! ```
//! use coco::model::{CoCoClass, CoCoProperty, CoCoPropertyKind, CoCoValue, object_from_json};
//! use serde_json::json;
//! use std::collections::HashMap;
//!
//! let sensor_class = CoCoClass {
//!     name: "Sensor".to_owned(),
//!     description: Some("Generic environmental sensor".to_owned()),
//!     parents: None,
//!     static_properties: Some(HashMap::from([(
//!         "location".to_owned(),
//!         CoCoProperty {
//!             description: None,
//!             kind: CoCoPropertyKind::String { default: None },
//!         },
//!     )])),
//!     dynamic_properties: Some(HashMap::from([(
//!         "temperature".to_owned(),
//!         CoCoProperty {
//!             description: None,
//!             kind: CoCoPropertyKind::Float {
//!                 default: None,
//!                 min: Some(-50.0),
//!                 max: Some(150.0),
//!             },
//!         },
//!     )])),
//! };
//!
//! let registry = HashMap::from([(sensor_class.name.clone(), sensor_class)]);
//! let obj = object_from_json(
//!     &json!({
//!         "id": "sensor_1",
//!         "classes": ["Sensor"],
//!         "properties": { "location": "lab" },
//!         "values": {
//!             "temperature": {
//!                 "value": 22.5,
//!                 "timestamp": "2026-01-01T12:00:00Z"
//!             }
//!         }
//!     }),
//!     &registry,
//! )?;
//!
//! assert_eq!(obj.id.as_deref(), Some("sensor_1"));
//! assert_eq!(
//!     obj.properties.as_ref().and_then(|p| p.get("location")),
//!     Some(&CoCoValue::String("lab".to_owned()))
//! );
//! # Ok::<(), coco::CoCoError>(())
//! ```

use crate::CoCoError;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    fmt,
};

/// Schema definition for a class of entities in the CoCo knowledge base.
///
/// Classes support multiple inheritance through [`parents`](Self::parents).
/// Properties are split into static attributes (stored directly on the object)
/// and dynamic attributes (recorded as time-stamped observations).
///
/// # JSON Representation
///
/// ```json
/// {
///   "name": "TemperatureSensor",
///   "description": "Ambient temperature probe",
///   "parents": ["Sensor"],
///   "static_properties": {
///     "unit": { "type": "symbol", "default": "C", "allowed_values": ["C", "F", "K"] }
///   },
///   "dynamic_properties": {
///     "temperature": { "type": "float", "min": -50.0, "max": 150.0 }
///   }
/// }
/// ```
#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct CoCoClass {
    /// Unique class name (also used as the CLIPS template/class identifier).
    pub name: String,
    /// Optional human-readable description of the class.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Optional set of parent class names from which properties are inherited.
    pub parents: Option<HashSet<String>>,
    /// Static properties declared directly on this class.
    pub static_properties: Option<HashMap<String, CoCoProperty>>,
    /// Dynamic (time-stamped) properties declared directly on this class.
    pub dynamic_properties: Option<HashMap<String, CoCoProperty>>,
}

/// Declaration of a single static or dynamic property on a [`CoCoClass`].
///
/// The [`kind`](Self::kind) field is flattened during JSON serialization so
/// `"type"` and its type-specific constraints sit alongside `"description"`.
#[derive(Clone, Serialize, Deserialize, Debug, PartialEq)]
pub struct CoCoProperty {
    /// Optional human-readable description of the property.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Value type, optional default, and validation constraints.
    #[serde(flatten)]
    pub kind: CoCoPropertyKind,
}

/// Type descriptor and validation constraints for a [`CoCoProperty`].
///
/// Serializes as an internally tagged JSON object with `"type"` in kebab-case
/// (e.g., `"bool"`, `"int"`, `"float-array"`, `"object"`).
#[derive(Clone, Serialize, Deserialize, Debug, PartialEq)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum CoCoPropertyKind {
    /// Boolean scalar value.
    Bool {
        /// Optional default value used when initializing an object.
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<bool>,
    },
    /// 64-bit signed integer with optional inclusive bounds.
    Int {
        /// Optional default value.
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<i64>,
        /// Optional inclusive lower bound.
        #[serde(skip_serializing_if = "Option::is_none")]
        min: Option<i64>,
        /// Optional inclusive upper bound.
        #[serde(skip_serializing_if = "Option::is_none")]
        max: Option<i64>,
    },
    /// 64-bit floating-point number with optional inclusive bounds.
    Float {
        /// Optional default value.
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<f64>,
        /// Optional inclusive lower bound.
        #[serde(skip_serializing_if = "Option::is_none")]
        min: Option<f64>,
        /// Optional inclusive upper bound.
        #[serde(skip_serializing_if = "Option::is_none")]
        max: Option<f64>,
    },
    /// Arbitrary UTF-8 string.
    String {
        /// Optional default value.
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<String>,
    },
    /// CLIPS symbolic identifier, optionally restricted to an enumerated set.
    Symbol {
        /// Optional default symbol.
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<String>,
        /// Optional whitelist of permitted symbol names.
        #[serde(skip_serializing_if = "Option::is_none")]
        allowed_values: Option<HashSet<String>>,
    },
    /// Reference to another [`CoCoObject`] by its ID.
    Object {
        /// Optional default referenced object ID.
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<String>,
        /// Expected class name(s) of the referenced object.
        classes: Vec<String>,
    },
    /// Array of boolean values.
    BoolArray {
        /// Optional default value.
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<Vec<bool>>,
    },
    /// Array of 64-bit integers with optional per-element inclusive bounds.
    IntArray {
        /// Optional default value.
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<Vec<i64>>,
        /// Optional inclusive lower bound applied to each element.
        #[serde(skip_serializing_if = "Option::is_none")]
        min: Option<i64>,
        /// Optional inclusive upper bound applied to each element.
        #[serde(skip_serializing_if = "Option::is_none")]
        max: Option<i64>,
    },
    /// Array of 64-bit floating-point numbers with optional per-element inclusive bounds.
    FloatArray {
        /// Optional default value.
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<Vec<f64>>,
        /// Optional inclusive lower bound applied to each element.
        #[serde(skip_serializing_if = "Option::is_none")]
        min: Option<f64>,
        /// Optional inclusive upper bound applied to each element.
        #[serde(skip_serializing_if = "Option::is_none")]
        max: Option<f64>,
    },
    /// Array of UTF-8 strings.
    StringArray {
        /// Optional default value.
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<Vec<String>>,
    },
    /// Array of CLIPS symbols, optionally restricted to an enumerated set.
    SymbolArray {
        /// Optional default value.
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<Vec<String>>,
        /// Optional whitelist of permitted symbol names applied to each element.
        #[serde(skip_serializing_if = "Option::is_none")]
        allowed_values: Option<HashSet<String>>,
    },
    /// Array of references to other [`CoCoObject`]s by their IDs.
    ObjectArray {
        /// Optional default list of referenced object IDs.
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<Vec<String>>,
        /// Expected class name(s) of the referenced objects.
        classes: Vec<String>,
    },
}

impl CoCoPropertyKind {
    /// Returns the configured default value as a [`CoCoValue`], or
    /// [`CoCoValue::Null`] if no default was specified.
    pub fn default_value(&self) -> CoCoValue {
        match &self {
            CoCoPropertyKind::Bool { default, .. } => default.map_or(CoCoValue::Null, CoCoValue::Bool),
            CoCoPropertyKind::Int { default, .. } => default.map_or(CoCoValue::Null, CoCoValue::Int),
            CoCoPropertyKind::Float { default, .. } => default.map_or(CoCoValue::Null, CoCoValue::Float),
            CoCoPropertyKind::String { default, .. } => default.clone().map_or(CoCoValue::Null, CoCoValue::String),
            CoCoPropertyKind::Symbol { default, .. } => default.clone().map_or(CoCoValue::Null, CoCoValue::Symbol),
            CoCoPropertyKind::Object { default, .. } => default.clone().map_or(CoCoValue::Null, CoCoValue::Object),
            CoCoPropertyKind::BoolArray { default, .. } => default.clone().map_or(CoCoValue::Null, CoCoValue::BoolArray),
            CoCoPropertyKind::IntArray { default, .. } => default.clone().map_or(CoCoValue::Null, CoCoValue::IntArray),
            CoCoPropertyKind::FloatArray { default, .. } => default.clone().map_or(CoCoValue::Null, CoCoValue::FloatArray),
            CoCoPropertyKind::StringArray { default, .. } => default.clone().map_or(CoCoValue::Null, CoCoValue::StringArray),
            CoCoPropertyKind::SymbolArray { default, .. } => default.clone().map_or(CoCoValue::Null, CoCoValue::SymbolArray),
            CoCoPropertyKind::ObjectArray { default, .. } => default.clone().map_or(CoCoValue::Null, CoCoValue::ObjectArray),
        }
    }
}

/// A named CLIPS rule stored in the knowledge base and database.
///
/// [`fmt::Display`] formats the rule as its raw CLIPS [`content`](Self::content).
#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct CoCoRule {
    /// Unique rule name.
    pub name: String,
    /// Raw CLIPS `defrule` source definition.
    pub content: String,
}

impl fmt::Display for CoCoRule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.content)
    }
}

/// A named planning domain definition stored in the database and loaded into
/// the planning runtime.
///
/// [`fmt::Display`] formats the domain as its raw [`content`](Self::content).
#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq)]
pub struct CoCoDomain {
    /// Unique domain name.
    pub name: String,
    /// Optional human-readable description of the domain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Planner language/backend identifier (e.g., `"riddle"`, `"pddl"`).
    pub kind: String,
    /// Raw domain source definition.
    pub content: String,
    /// Optional default list of predicate/action names dispatched as CLIPS
    /// `planner-task` facts. When `None` or empty, all active plan tasks are
    /// dispatched unless overridden in `planner-create`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub predicates: Option<Vec<String>>,
}

impl fmt::Display for CoCoDomain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.content)
    }
}

/// An entity instance belonging to one or more [`CoCoClass`]es.
///
/// Because [`CoCoValue`] deserialization requires knowing the target class
/// schema, `CoCoObject` does not implement [`Deserialize`] directly; use
/// [`object_from_json`] (or [`crate::CoCo::parse_object`]) to parse JSON
/// payloads safely.
///
/// # Serialization Note
///
/// Serializing a `CoCoObject` requires [`id`](Self::id) to be `Some(...)`;
/// attempting to serialize an object whose `id` is `None` returns a
/// serialization error.
#[derive(Clone, Serialize, Debug)]
pub struct CoCoObject {
    /// Unique object identifier.
    ///
    /// May be `None` prior to insertion when the database backend is expected
    /// to generate an identifier automatically.
    #[serde(serialize_with = "serialize_id")]
    pub id: Option<String>,
    /// Set of class names this object directly belongs to (must be non-empty).
    pub classes: HashSet<String>,
    /// Current static property values keyed by property name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub properties: Option<HashMap<String, CoCoValue>>,
    /// Latest dynamic (time-stamped) property values keyed by property name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub values: Option<HashMap<String, TimedValue>>,
}

/// Typed runtime value stored for a static or dynamic property on a [`CoCoObject`].
///
/// Serializes untagged into its native JSON representation (for example,
/// `Symbol("on")` and `Object("sensor_1")` both serialize as JSON strings).
/// Use [`value_from_json`] to reconstruct a typed `CoCoValue` from JSON given a
/// [`CoCoProperty`] schema.
#[derive(Clone, Serialize, Debug, PartialEq)]
#[serde(untagged)]
pub enum CoCoValue {
    /// Absent or unset value.
    Null,
    /// Boolean scalar.
    Bool(bool),
    /// 64-bit signed integer scalar.
    Int(i64),
    /// 64-bit floating-point scalar.
    Float(f64),
    /// UTF-8 string scalar.
    String(String),
    /// CLIPS symbol scalar.
    Symbol(String),
    /// Reference to another [`CoCoObject`] ID.
    Object(String),
    /// Array of booleans.
    BoolArray(Vec<bool>),
    /// Array of 64-bit signed integers.
    IntArray(Vec<i64>),
    /// Array of 64-bit floating-point numbers.
    FloatArray(Vec<f64>),
    /// Array of UTF-8 strings.
    StringArray(Vec<String>),
    /// Array of CLIPS symbols.
    SymbolArray(Vec<String>),
    /// Array of referenced [`CoCoObject`] IDs.
    ObjectArray(Vec<String>),
}

/// A dynamic property [`CoCoValue`] paired with the [`Timestamp`] at which it
/// was recorded.
#[derive(Clone, Serialize, Debug, PartialEq)]
pub struct TimedValue {
    /// Recorded property value.
    pub value: CoCoValue,
    /// Timestamp associated with the observation (serialized as RFC 3339).
    pub timestamp: Timestamp,
}

/// Serializes `CoCoObject::id`, failing if the object has not yet been assigned an ID.
fn serialize_id<S>(id: &Option<String>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    match id {
        Some(id) => serializer.serialize_str(id),
        None => Err(serde::ser::Error::custom("CoCoObject 'id' must be set for serialization")),
    }
}

/// Parses and validates a [`CoCoObject`] from a JSON value against the known
/// `classes` registry.
///
/// # Expected JSON Shape
///
/// - `id` *(optional string or null)*: object identifier; must be non-empty and
///   contain no whitespace if present.
/// - `classes` *(required non-empty array of strings)*: class names that exist
///   in `classes`.
/// - `properties` *(optional object or null)*: map of static property names
///   declared on the resolved class hierarchy to JSON values.
/// - `values` *(optional object or null)*: map of dynamic property names to
///   `{"value": <json>, "timestamp": "<RFC 3339>"}` objects.
///
/// # Errors
///
/// Returns [`CoCoError::JsonParse`] if the JSON structure, types, or RFC 3339
/// timestamps are malformed, or [`CoCoError::InvalidValue`] if `id` is blank or
/// contains whitespace, `classes` is empty or references an unknown class, or
/// an unknown/out-of-bounds property is encountered.
pub fn object_from_json(raw: &JsonValue, classes: &HashMap<String, CoCoClass>) -> Result<CoCoObject, CoCoError> {
    let id = match raw.get("id") {
        None | Some(JsonValue::Null) => None,
        Some(JsonValue::String(s)) if s.trim().is_empty() => {
            return Err(CoCoError::InvalidValue("Field 'id' cannot be empty".to_string()));
        }
        Some(JsonValue::String(s)) if s.chars().any(char::is_whitespace) => {
            return Err(CoCoError::InvalidValue("Field 'id' cannot contain whitespace".to_string()));
        }
        Some(JsonValue::String(s)) => Some(s.clone()),
        Some(other) => return Err(CoCoError::JsonParse(format!("Expected string for 'id', got: {}", other))),
    };
    let class_names = match raw.get("classes") {
        Some(JsonValue::Array(arr)) => arr,
        Some(other) => return Err(CoCoError::JsonParse(format!("Expected array for 'classes', got: {}", other))),
        None => return Err(CoCoError::JsonParse("Missing 'classes' field".to_string())),
    };
    let mut classes_set = HashSet::new();
    for class_name in class_names {
        let Some(class_name_str) = class_name.as_str() else {
            return Err(CoCoError::JsonParse(format!("Expected string in 'classes' array, got: {}", class_name)));
        };
        classes_set.insert(class_name_str.to_string());
    }
    if classes_set.is_empty() {
        return Err(CoCoError::InvalidValue("Field 'classes' must contain at least one class".to_string()));
    }

    let hierarchy = resolve_hierarchy(&classes_set, classes)?;

    let properties = match raw.get("properties") {
        None | Some(JsonValue::Null) => None,
        Some(JsonValue::Object(props)) => {
            let mut map = HashMap::new();
            for (k, v) in props {
                let prop_def = hierarchy.iter().find_map(|c| c.static_properties.as_ref()?.get(k)).ok_or_else(|| CoCoError::InvalidValue(format!("Unknown static property '{}'", k)))?;
                map.insert(k.clone(), value_from_json(v, prop_def).map_err(|e| CoCoError::JsonParse(format!("Invalid value for property '{}': {}", k, e)))?);
            }
            Some(map)
        }
        Some(other) => return Err(CoCoError::JsonParse(format!("Expected object for 'properties', got: {}", other))),
    };

    let values = match raw.get("values") {
        None | Some(JsonValue::Null) => None,
        Some(JsonValue::Object(vals)) => {
            let mut map = HashMap::new();
            for (k, v) in vals {
                let prop_def = hierarchy.iter().find_map(|c| c.dynamic_properties.as_ref()?.get(k)).ok_or_else(|| CoCoError::InvalidValue(format!("Unknown dynamic property '{}'", k)))?;
                let value_obj = v.as_object().ok_or_else(|| CoCoError::JsonParse(format!("Expected object for dynamic property '{}', got: {}", k, v)))?;
                let (Some(value), Some(timestamp)) = (value_obj.get("value"), value_obj.get("timestamp")) else {
                    return Err(CoCoError::JsonParse(format!("Missing 'value' or 'timestamp' for dynamic property '{}'", k)));
                };
                let timestamp_str = timestamp.as_str().ok_or_else(|| CoCoError::JsonParse(format!("Expected RFC3339 string for 'timestamp' of dynamic property '{}', got: {}", k, timestamp)))?;
                let timestamp_parsed: Timestamp = timestamp_str.parse().map_err(|e| CoCoError::JsonParse(format!("Invalid 'timestamp' for dynamic property '{}': {}", k, e)))?;
                map.insert(
                    k.clone(),
                    TimedValue {
                        value: value_from_json(value, prop_def).map_err(|e| CoCoError::JsonParse(format!("Invalid value for property '{}': {}", k, e)))?,
                        timestamp: timestamp_parsed,
                    },
                );
            }
            Some(map)
        }
        Some(other) => return Err(CoCoError::JsonParse(format!("Expected object for 'values', got: {}", other))),
    };

    Ok(CoCoObject { id, classes: classes_set, properties, values })
}

/// Parses a JSON object mapping property names to values against an object's
/// class hierarchy.
///
/// Each key is resolved against both static and dynamic properties declared on
/// `object_classes` and their ancestor classes in `classes`, and validated via
/// [`value_from_json`].
///
/// # Errors
///
/// Returns [`CoCoError::JsonParse`] if `raw` is not a JSON object or any entry
/// fails type/constraint validation, or [`CoCoError::InvalidValue`] if a class
/// or property name does not exist in the hierarchy.
pub fn values_from_json(raw: &JsonValue, object_classes: &HashSet<String>, classes: &HashMap<String, CoCoClass>) -> Result<HashMap<String, CoCoValue>, CoCoError> {
    let obj = raw.as_object().ok_or_else(|| CoCoError::JsonParse(format!("Expected JSON object for values, got: {raw}")))?;
    let hierarchy = resolve_hierarchy(object_classes, classes)?;

    let mut map = HashMap::with_capacity(obj.len());
    for (k, v) in obj {
        let prop_def = hierarchy.iter().find_map(|c| c.static_properties.as_ref().and_then(|p| p.get(k)).or_else(|| c.dynamic_properties.as_ref().and_then(|p| p.get(k)))).ok_or_else(|| CoCoError::InvalidValue(format!("Unknown property '{k}'")))?;

        map.insert(k.clone(), value_from_json(v, prop_def).map_err(|e| CoCoError::JsonParse(format!("Invalid value for property '{k}': {e}")))?);
    }
    Ok(map)
}

/// Traverses the class inheritance graph breadth-first starting from `classes`,
/// returning each reachable [`CoCoClass`] once (children before ancestors).
pub(super) fn resolve_hierarchy<'a>(classes: &HashSet<String>, registry: &'a HashMap<String, CoCoClass>) -> Result<Vec<&'a CoCoClass>, CoCoError> {
    let mut result = Vec::new();
    let mut visited = HashSet::new();
    let mut queue: VecDeque<&str> = classes.iter().map(String::as_str).collect();

    while let Some(class_name) = queue.pop_front() {
        if !visited.insert(class_name) {
            continue;
        }
        let class = registry.get(class_name).ok_or_else(|| CoCoError::InvalidValue(format!("Unknown class '{}'", class_name)))?;
        result.push(class);
        if let Some(parents) = &class.parents {
            queue.extend(parents.iter().map(String::as_str));
        }
    }

    Ok(result)
}

/// Sorts `classes` in topological order so every parent appears before its
/// subclasses, treating names in `existing` as already defined.
///
/// # Errors
///
/// Returns [`CoCoError::InvalidValue`] if `classes` contains duplicate class
/// names, a self-inheriting class, a reference to a parent absent from both
/// `existing` and `classes`, or an inheritance cycle.
pub fn sort_classes_topologically(classes: Vec<CoCoClass>, existing: &HashSet<String>) -> Result<Vec<CoCoClass>, CoCoError> {
    let n = classes.len();
    let mut in_degree = vec![0usize; n];
    let mut dependents: Vec<Vec<usize>> = vec![Vec::new(); n];

    {
        let mut index_by_name: HashMap<&str, usize> = HashMap::with_capacity(n);
        for (idx, class) in classes.iter().enumerate() {
            if index_by_name.insert(class.name.as_str(), idx).is_some() {
                return Err(CoCoError::InvalidValue(format!("Duplicate class '{}'", class.name)));
            }
        }

        for (idx, class) in classes.iter().enumerate() {
            let Some(parents) = &class.parents else {
                continue;
            };
            for parent in parents {
                if parent == &class.name {
                    return Err(CoCoError::InvalidValue(format!("Class '{}' cannot inherit from itself", class.name)));
                }
                if existing.contains(parent) {
                    continue;
                }
                let Some(&parent_idx) = index_by_name.get(parent.as_str()) else {
                    return Err(CoCoError::InvalidValue(format!("Class '{}' references unknown parent '{}'", class.name, parent)));
                };
                in_degree[idx] += 1;
                dependents[parent_idx].push(idx);
            }
        }
    }

    let mut queue: VecDeque<usize> = (0..n).filter(|&i| in_degree[i] == 0).collect();
    let mut slots: Vec<Option<CoCoClass>> = classes.into_iter().map(Some).collect();
    let mut sorted = Vec::with_capacity(n);

    while let Some(idx) = queue.pop_front() {
        sorted.push(slots[idx].take().expect("class visited at most once"));
        for &dep in &dependents[idx] {
            in_degree[dep] -= 1;
            if in_degree[dep] == 0 {
                queue.push_back(dep);
            }
        }
    }

    if sorted.len() != n {
        let mut remaining: Vec<&str> = slots.iter().flatten().map(|c| c.name.as_str()).collect();
        remaining.sort_unstable();
        return Err(CoCoError::InvalidValue(format!("Cyclic class inheritance involving: {}", remaining.join(", "))));
    }

    Ok(sorted)
}

/// Converts a single JSON value into a [`CoCoValue`] according to `property`
/// and validates any type-specific constraints (numeric `min`/`max` bounds or
/// `allowed_values` symbol sets).
///
/// JSON `null` always converts to [`CoCoValue::Null`] regardless of the
/// property kind.
///
/// # Errors
///
/// Returns [`CoCoError::JsonParse`] if `raw` does not match the JSON type
/// expected by `property.kind`, or [`CoCoError::InvalidValue`] if a numeric
/// bound or symbol whitelist constraint is violated.
pub fn value_from_json(raw: &JsonValue, property: &CoCoProperty) -> Result<CoCoValue, CoCoError> {
    if raw.is_null() {
        return Ok(CoCoValue::Null);
    }
    match &property.kind {
        CoCoPropertyKind::Bool { .. } => raw.as_bool().map(CoCoValue::Bool).ok_or_else(|| CoCoError::JsonParse(format!("Expected bool, got: {}", raw))),
        CoCoPropertyKind::Int { min, max, .. } => {
            let val = raw.as_i64().ok_or_else(|| CoCoError::JsonParse(format!("Expected int, got: {}", raw)))?;
            validate_range(val, *min, *max)?;
            Ok(CoCoValue::Int(val))
        }
        CoCoPropertyKind::Float { min, max, .. } => {
            let val = raw.as_f64().ok_or_else(|| CoCoError::JsonParse(format!("Expected float, got: {}", raw)))?;
            validate_range(val, *min, *max)?;
            Ok(CoCoValue::Float(val))
        }
        CoCoPropertyKind::String { .. } => raw.as_str().map(|s| CoCoValue::String(s.to_owned())).ok_or_else(|| CoCoError::JsonParse(format!("Expected string, got: {}", raw))),
        CoCoPropertyKind::Symbol { allowed_values, .. } => {
            let s = raw.as_str().ok_or_else(|| CoCoError::JsonParse(format!("Expected symbol, got: {}", raw)))?;
            validate_symbol(s, allowed_values.as_ref())?;
            Ok(CoCoValue::Symbol(s.to_owned()))
        }
        CoCoPropertyKind::Object { .. } => raw.as_str().map(|s| CoCoValue::Object(s.to_owned())).ok_or_else(|| CoCoError::JsonParse(format!("Expected object reference, got: {}", raw))),
        CoCoPropertyKind::BoolArray { .. } => raw.as_array().and_then(|arr| arr.iter().map(JsonValue::as_bool).collect::<Option<Vec<_>>>()).map(CoCoValue::BoolArray).ok_or_else(|| CoCoError::JsonParse(format!("Expected bool array, got: {}", raw))),
        CoCoPropertyKind::IntArray { min, max, .. } => {
            let vals = raw.as_array().and_then(|arr| arr.iter().map(JsonValue::as_i64).collect::<Option<Vec<_>>>()).ok_or_else(|| CoCoError::JsonParse(format!("Expected int array, got: {}", raw)))?;
            for &v in &vals {
                validate_range(v, *min, *max)?;
            }
            Ok(CoCoValue::IntArray(vals))
        }
        CoCoPropertyKind::FloatArray { min, max, .. } => {
            let vals = raw.as_array().and_then(|arr| arr.iter().map(JsonValue::as_f64).collect::<Option<Vec<_>>>()).ok_or_else(|| CoCoError::JsonParse(format!("Expected float array, got: {}", raw)))?;
            for &v in &vals {
                validate_range(v, *min, *max)?;
            }
            Ok(CoCoValue::FloatArray(vals))
        }
        CoCoPropertyKind::StringArray { .. } => raw.as_array().and_then(|arr| arr.iter().map(|v| v.as_str().map(ToOwned::to_owned)).collect::<Option<Vec<_>>>()).map(CoCoValue::StringArray).ok_or_else(|| CoCoError::JsonParse(format!("Expected string array, got: {}", raw))),
        CoCoPropertyKind::SymbolArray { allowed_values, .. } => {
            let vals = raw.as_array().and_then(|arr| arr.iter().map(|v| v.as_str().map(ToOwned::to_owned)).collect::<Option<Vec<_>>>()).ok_or_else(|| CoCoError::JsonParse(format!("Expected symbol array, got: {}", raw)))?;
            for s in &vals {
                validate_symbol(s, allowed_values.as_ref())?;
            }
            Ok(CoCoValue::SymbolArray(vals))
        }
        CoCoPropertyKind::ObjectArray { .. } => raw.as_array().and_then(|arr| arr.iter().map(|v| v.as_str().map(ToOwned::to_owned)).collect::<Option<Vec<_>>>()).map(CoCoValue::ObjectArray).ok_or_else(|| CoCoError::JsonParse(format!("Expected object reference array, got: {}", raw))),
    }
}

/// Validates that `val` falls within the optional inclusive `[min, max]` bounds.
fn validate_range<T: PartialOrd + fmt::Display>(val: T, min: Option<T>, max: Option<T>) -> Result<(), CoCoError> {
    if let Some(min) = min
        && val < min
    {
        return Err(CoCoError::InvalidValue(format!("Value {} is less than minimum {}", val, min)));
    }
    if let Some(max) = max
        && val > max
    {
        return Err(CoCoError::InvalidValue(format!("Value {} is greater than maximum {}", val, max)));
    }
    Ok(())
}

/// Validates that `val` belongs to `allowed` when a symbol whitelist is configured.
fn validate_symbol(val: &str, allowed: Option<&HashSet<String>>) -> Result<(), CoCoError> {
    if let Some(allowed) = allowed
        && !allowed.contains(val)
    {
        return Err(CoCoError::InvalidValue(format!("Symbol '{}' is not in allowed values", val)));
    }
    Ok(())
}

impl fmt::Display for CoCoValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CoCoValue::Null => write!(f, "null"),
            CoCoValue::Bool(b) => write!(f, "{}", b),
            CoCoValue::Int(i) => write!(f, "{}", i),
            CoCoValue::Float(fl) => write!(f, "{}", fl),
            CoCoValue::String(s) => write!(f, "{:?}", s),
            CoCoValue::Symbol(s) => write!(f, "{}", s),
            CoCoValue::Object(s) => write!(f, "{}", s),
            CoCoValue::BoolArray(arr) => fmt_array(f, arr, false),
            CoCoValue::IntArray(arr) => fmt_array(f, arr, false),
            CoCoValue::FloatArray(arr) => fmt_array(f, arr, false),
            CoCoValue::StringArray(arr) => fmt_array(f, arr, true),
            CoCoValue::SymbolArray(arr) => fmt_array(f, arr, false),
            CoCoValue::ObjectArray(arr) => fmt_array(f, arr, false),
        }
    }
}

/// Formats a slice as a bracketed, comma-separated list, optionally quoting string elements.
fn fmt_array<T: fmt::Display + fmt::Debug>(f: &mut fmt::Formatter<'_>, arr: &[T], quoted: bool) -> fmt::Result {
    write!(f, "[")?;
    for (i, item) in arr.iter().enumerate() {
        if i > 0 {
            write!(f, ", ")?;
        }
        if quoted {
            write!(f, "{:?}", item)?;
        } else {
            write!(f, "{}", item)?;
        }
    }
    write!(f, "]")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample_classes() -> HashMap<String, CoCoClass> {
        let mut static_properties = HashMap::new();
        static_properties.insert(
            "count".to_string(),
            CoCoProperty {
                description: Some("A count property".to_string()),
                kind: CoCoPropertyKind::Int { default: Some(0), min: Some(0), max: Some(10) },
            },
        );
        let mut dynamic_properties = HashMap::new();
        dynamic_properties.insert("active".to_string(), CoCoProperty { description: None, kind: CoCoPropertyKind::Bool { default: None } });
        let mut classes = HashMap::new();
        classes.insert(
            "Device".to_string(),
            CoCoClass {
                name: "Device".to_string(),
                description: None,
                parents: None,
                static_properties: Some(static_properties),
                dynamic_properties: Some(dynamic_properties),
            },
        );
        classes
    }

    #[test]
    fn classes_field_errors_distinguish_missing_and_invalid_type() {
        let classes = sample_classes();

        let err = object_from_json(&json!({}), &classes).unwrap_err();
        assert!(matches!(err, CoCoError::JsonParse(msg) if msg == "Missing 'classes' field"));

        let err = object_from_json(&json!({"classes": 42}), &classes).unwrap_err();
        assert!(matches!(err, CoCoError::JsonParse(msg) if msg == "Expected array for 'classes', got: 42"));
    }

    #[test]
    fn property_errors_include_property_name() {
        let classes = sample_classes();

        let err = object_from_json(&json!({"classes": ["Device"], "properties": {"count": "bad"}}), &classes).unwrap_err();
        assert!(matches!(err, CoCoError::JsonParse(msg) if msg.contains("'count'") && msg.contains("Expected int")));

        let err = object_from_json(&json!({"classes": ["Device"], "properties": {"count": 99}}), &classes).unwrap_err();
        assert!(matches!(err, CoCoError::JsonParse(msg) if msg.contains("'count'") && msg.contains("maximum 10")));
    }

    #[test]
    fn dynamic_property_errors_include_context() {
        let classes = sample_classes();

        let err = object_from_json(&json!({"classes": ["Device"], "values": {"active": 123}}), &classes).unwrap_err();
        assert!(matches!(err, CoCoError::JsonParse(msg) if msg == "Expected object for dynamic property 'active', got: 123"));

        let err = object_from_json(&json!({"classes": ["Device"], "values": {"active": {"value": true, "timestamp": 123}}}), &classes).unwrap_err();
        assert!(matches!(err, CoCoError::JsonParse(msg) if msg.contains("'timestamp'") && msg.contains("'active'")));

        let err = object_from_json(&json!({"classes": ["Device"], "values": {"active": {"value": true, "timestamp": "not-a-date"}}}), &classes).unwrap_err();
        assert!(matches!(err, CoCoError::JsonParse(msg) if msg.contains("Invalid 'timestamp'") && msg.contains("'active'")));

        let err = object_from_json(&json!({"classes": ["Device"], "values": {"active": {"value": "nope", "timestamp": "2026-01-01T00:00:00Z"}}}), &classes).unwrap_err();
        assert!(matches!(err, CoCoError::JsonParse(msg) if msg.contains("'active'") && msg.contains("Expected bool")));
    }

    #[test]
    fn object_array_error_matches_object_reference_terminology() {
        let prop = CoCoProperty {
            description: None,
            kind: CoCoPropertyKind::ObjectArray { default: None, classes: vec!["Device".to_string()] },
        };
        let err = value_from_json(&json!([1]), &prop).unwrap_err();
        assert!(matches!(err, CoCoError::JsonParse(msg) if msg == "Expected object reference array, got: [1]"));
    }

    #[test]
    fn empty_id_and_empty_classes_are_rejected() {
        let classes = sample_classes();

        let err = object_from_json(&json!({"id": "  ", "classes": ["Device"]}), &classes).unwrap_err();
        assert!(matches!(err, CoCoError::InvalidValue(msg) if msg.contains("'id'")));

        let err = object_from_json(&json!({"classes": []}), &classes).unwrap_err();
        assert!(matches!(err, CoCoError::InvalidValue(msg) if msg.contains("'classes'")));
    }

    fn bare_class(name: &str, parents: &[&str]) -> CoCoClass {
        CoCoClass {
            name: name.to_owned(),
            description: None,
            parents: (!parents.is_empty()).then(|| parents.iter().map(|&p| p.to_owned()).collect()),
            static_properties: None,
            dynamic_properties: None,
        }
    }

    #[test]
    fn topological_sort_orders_diamond_hierarchy_and_respects_existing() {
        let input = vec![bare_class("D", &["B", "C"]), bare_class("B", &["A"]), bare_class("C", &["A"]), bare_class("A", &["External"])];
        let existing = HashSet::from(["External".to_owned()]);
        let sorted = sort_classes_topologically(input, &existing).unwrap();
        let pos = |name: &str| sorted.iter().position(|c| c.name == name).unwrap();

        assert!(pos("A") < pos("B"));
        assert!(pos("A") < pos("C"));
        assert!(pos("B") < pos("D"));
        assert!(pos("C") < pos("D"));
    }

    #[test]
    fn topological_sort_rejects_unknown_self_duplicate_and_cyclic_parents() {
        let empty = HashSet::new();

        let err = sort_classes_topologically(vec![bare_class("Child", &["Missing"])], &empty).unwrap_err();
        assert!(matches!(err, CoCoError::InvalidValue(msg) if msg.contains("unknown parent 'Missing'")));

        let err = sort_classes_topologically(vec![bare_class("A", &["A"])], &empty).unwrap_err();
        assert!(matches!(err, CoCoError::InvalidValue(msg) if msg.contains("cannot inherit from itself")));

        let err = sort_classes_topologically(vec![bare_class("A", &[]), bare_class("A", &[])], &empty).unwrap_err();
        assert!(matches!(err, CoCoError::InvalidValue(msg) if msg.contains("Duplicate class 'A'")));

        let err = sort_classes_topologically(vec![bare_class("Root", &[]), bare_class("A", &["B"]), bare_class("B", &["A"])], &empty).unwrap_err();
        assert!(matches!(err, CoCoError::InvalidValue(msg) if msg.contains("Cyclic class inheritance") && msg.contains("A, B")));
    }
}
