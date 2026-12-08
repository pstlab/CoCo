use crate::CoCoError;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    fmt,
};

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct CoCoClass {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub parents: Option<HashSet<String>>,
    pub static_properties: Option<HashMap<String, CoCoProperty>>,
    pub dynamic_properties: Option<HashMap<String, CoCoProperty>>,
}

#[derive(Clone, Serialize, Debug)]
pub struct CoCoObject {
    #[serde(serialize_with = "serialize_id")]
    pub id: Option<String>,
    pub classes: HashSet<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub properties: Option<HashMap<String, CoCoValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub values: Option<HashMap<String, TimedValue>>,
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct CoCoRule {
    pub name: String,
    pub content: String,
}

impl fmt::Display for CoCoRule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.content)
    }
}

#[derive(Clone, Serialize, Deserialize, Debug, PartialEq)]
pub struct CoCoProperty {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(flatten)]
    pub kind: CoCoPropertyKind,
}

#[derive(Clone, Serialize, Deserialize, Debug, PartialEq)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum CoCoPropertyKind {
    Bool {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<bool>,
    },
    Int {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<i64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        min: Option<i64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        max: Option<i64>,
    },
    Float {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<f64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        min: Option<f64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        max: Option<f64>,
    },
    String {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<String>,
    },
    Symbol {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        allowed_values: Option<HashSet<String>>,
    },
    Object {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<String>,
        classes: Vec<String>,
    },
    BoolArray {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<Vec<bool>>,
    },
    IntArray {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<Vec<i64>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        min: Option<i64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        max: Option<i64>,
    },
    FloatArray {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<Vec<f64>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        min: Option<f64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        max: Option<f64>,
    },
    StringArray {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<Vec<String>>,
    },
    SymbolArray {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<Vec<String>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        allowed_values: Option<HashSet<String>>,
    },
    ObjectArray {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<Vec<String>>,
        classes: Vec<String>,
    },
}

impl CoCoPropertyKind {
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

#[derive(Clone, Serialize, Debug, PartialEq)]
#[serde(untagged)]
pub enum CoCoValue {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
    Symbol(String),
    Object(String),
    BoolArray(Vec<bool>),
    IntArray(Vec<i64>),
    FloatArray(Vec<f64>),
    StringArray(Vec<String>),
    SymbolArray(Vec<String>),
    ObjectArray(Vec<String>),
}

#[derive(Clone, Serialize, Debug, PartialEq)]
pub struct TimedValue {
    pub value: CoCoValue,
    pub timestamp: Timestamp,
}

fn serialize_id<S>(id: &Option<String>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    match id {
        Some(id) => serializer.serialize_str(id),
        None => Err(serde::ser::Error::custom("CoCoObject 'id' must be set for serialization")),
    }
}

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

// Function to convert a JSON value to a CoCoValue based on the provided CoCoProperty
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

// Helper function to validate a value against optional min and max constraints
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

// Helper function to validate a symbol against an optional set of allowed values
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
}
