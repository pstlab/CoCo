use crate::CoCoError;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::{
    collections::{HashMap, HashSet},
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

#[derive(Clone, Serialize, Deserialize, Debug, PartialEq)]
#[serde(tag = "type")]
pub enum CoCoProperty {
    #[serde(rename = "bool")]
    Bool {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
    },
    #[serde(rename = "int")]
    Int {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<i64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        min: Option<i64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        max: Option<i64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
    },
    #[serde(rename = "float")]
    Float {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<f64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        min: Option<f64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        max: Option<f64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
    },
    #[serde(rename = "string")]
    String {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
    },
    #[serde(rename = "symbol")]
    Symbol {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        allowed_values: Option<HashSet<String>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
    },
    #[serde(rename = "object")]
    Object {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<String>,
        classes: Vec<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
    },
    #[serde(rename = "bool-array")]
    BoolArray {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<Vec<bool>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
    },
    #[serde(rename = "int-array")]
    IntArray {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<Vec<i64>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        min: Option<i64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        max: Option<i64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
    },
    #[serde(rename = "float-array")]
    FloatArray {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<Vec<f64>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        min: Option<f64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        max: Option<f64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
    },
    #[serde(rename = "string-array")]
    StringArray {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<Vec<String>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
    },
    #[serde(rename = "symbol-array")]
    SymbolArray {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<Vec<String>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        allowed_values: Option<HashSet<String>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
    },
    #[serde(rename = "object-array")]
    ObjectArray {
        #[serde(skip_serializing_if = "Option::is_none")]
        default: Option<Vec<String>>,
        classes: Vec<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
    },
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
    pub timestamp: DateTime<Utc>,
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
        Some(JsonValue::String(s)) => Some(s.clone()),
        Some(other) => return Err(CoCoError::JsonParseError(format!("Expected string for 'id', got: {}", other))),
    };
    let class_names = match raw.get("classes") {
        Some(JsonValue::Array(arr)) => arr,
        Some(other) => return Err(CoCoError::JsonParseError(format!("Expected array for 'classes', got: {}", other))),
        None => return Err(CoCoError::JsonParseError("Missing 'classes' field".to_string())),
    };
    let mut classes_set = HashSet::new();
    for class_name in class_names {
        if let Some(class_name_str) = class_name.as_str() {
            classes_set.insert(class_name_str.to_string());
        } else {
            return Err(CoCoError::JsonParseError(format!("Expected string in 'classes' array, got: {}", class_name)));
        }
    }

    let (static_props, dynamic_props) = resolve_properties(&classes_set, classes)?;

    let properties = match raw.get("properties") {
        None | Some(JsonValue::Null) => None,
        Some(JsonValue::Object(props)) => {
            let mut map = HashMap::new();
            for (k, v) in props {
                if let Some(prop_def) = static_props.get(k.as_str()) {
                    map.insert(k.clone(), value_from_json(v, prop_def).map_err(|e| with_property_context(e, k))?);
                } else {
                    return Err(CoCoError::InvalidValue(format!("Unknown static property '{}'", k)));
                }
            }
            Some(map)
        }
        Some(other) => return Err(CoCoError::JsonParseError(format!("Expected object for 'properties', got: {}", other))),
    };

    let values = match raw.get("values") {
        None | Some(JsonValue::Null) => None,
        Some(JsonValue::Object(vals)) => {
            let mut map = HashMap::new();
            for (k, v) in vals {
                if let Some(prop_def) = dynamic_props.get(k.as_str()) {
                    if let Some(value_obj) = v.as_object() {
                        if let (Some(value), Some(timestamp)) = (value_obj.get("value"), value_obj.get("timestamp")) {
                            let timestamp_str = timestamp.as_str().ok_or_else(|| CoCoError::JsonParseError(format!("Expected RFC3339 string for 'timestamp' of dynamic property '{}', got: {}", k, timestamp)))?;
                            let timestamp_parsed = DateTime::parse_from_rfc3339(timestamp_str).map_err(|e| CoCoError::JsonParseError(format!("Invalid RFC3339 'timestamp' for dynamic property '{}': {}", k, e)))?.with_timezone(&Utc);
                            map.insert(
                                k.clone(),
                                TimedValue {
                                    value: value_from_json(value, prop_def).map_err(|e| with_property_context(e, k))?,
                                    timestamp: timestamp_parsed,
                                },
                            );
                        } else {
                            return Err(CoCoError::JsonParseError(format!("Missing 'value' or 'timestamp' for dynamic property '{}'", k)));
                        }
                    } else {
                        return Err(CoCoError::JsonParseError(format!("Expected object for dynamic property '{}', got: {}", k, v)));
                    }
                } else {
                    return Err(CoCoError::InvalidValue(format!("Unknown dynamic property '{}'", k)));
                }
            }
            Some(map)
        }
        Some(other) => return Err(CoCoError::JsonParseError(format!("Expected object for 'values', got: {}", other))),
    };

    Ok(CoCoObject { id, classes: classes_set, properties, values })
}

fn resolve_properties<'a>(classes: &HashSet<String>, registry: &'a HashMap<String, CoCoClass>) -> Result<(HashMap<&'a str, &'a CoCoProperty>, HashMap<&'a str, &'a CoCoProperty>), CoCoError> {
    let mut static_props = HashMap::new();
    let mut dynamic_props = HashMap::new();
    let mut visited = HashSet::new();
    let mut stack: Vec<&str> = classes.iter().map(String::as_str).collect();

    while let Some(class_name) = stack.pop() {
        if !visited.insert(class_name) {
            continue;
        }
        let class = registry.get(class_name).ok_or_else(|| CoCoError::InvalidValue(format!("Unknown class '{}'", class_name)))?;

        if let Some(sp) = &class.static_properties {
            for (k, v) in sp {
                static_props.entry(k.as_str()).or_insert(v);
            }
        }
        if let Some(dp) = &class.dynamic_properties {
            for (k, v) in dp {
                dynamic_props.entry(k.as_str()).or_insert(v);
            }
        }
        if let Some(parents) = &class.parents {
            stack.extend(parents.iter().map(String::as_str));
        }
    }

    Ok((static_props, dynamic_props))
}

// Function to convert a JSON value to a CoCoValue based on the provided CoCoProperty
pub fn value_from_json(raw: &JsonValue, property: &CoCoProperty) -> Result<CoCoValue, CoCoError> {
    if raw.is_null() {
        return Ok(CoCoValue::Null);
    }
    match property {
        CoCoProperty::Bool { .. } => raw.as_bool().map(CoCoValue::Bool).ok_or_else(|| CoCoError::JsonParseError(format!("Expected bool, got: {}", raw))),
        CoCoProperty::Int { min, max, .. } => {
            let val = raw.as_i64().ok_or_else(|| CoCoError::JsonParseError(format!("Expected int, got: {}", raw)))?;
            validate_range(val, *min, *max)?;
            Ok(CoCoValue::Int(val))
        }
        CoCoProperty::Float { min, max, .. } => {
            let val = raw.as_f64().ok_or_else(|| CoCoError::JsonParseError(format!("Expected float, got: {}", raw)))?;
            validate_range(val, *min, *max)?;
            Ok(CoCoValue::Float(val))
        }
        CoCoProperty::String { .. } => raw.as_str().map(|s| CoCoValue::String(s.to_owned())).ok_or_else(|| CoCoError::JsonParseError(format!("Expected string, got: {}", raw))),
        CoCoProperty::Symbol { allowed_values, .. } => {
            let s = raw.as_str().ok_or_else(|| CoCoError::JsonParseError(format!("Expected symbol, got: {}", raw)))?;
            validate_symbol(s, allowed_values.as_ref())?;
            Ok(CoCoValue::Symbol(s.to_owned()))
        }
        CoCoProperty::Object { .. } => raw.as_str().map(|s| CoCoValue::Object(s.to_owned())).ok_or_else(|| CoCoError::JsonParseError(format!("Expected object reference, got: {}", raw))),
        CoCoProperty::BoolArray { .. } => raw.as_array().and_then(|arr| arr.iter().map(JsonValue::as_bool).collect::<Option<Vec<_>>>()).map(CoCoValue::BoolArray).ok_or_else(|| CoCoError::JsonParseError(format!("Expected bool array, got: {}", raw))),
        CoCoProperty::IntArray { min, max, .. } => {
            let vals = raw.as_array().and_then(|arr| arr.iter().map(JsonValue::as_i64).collect::<Option<Vec<_>>>()).ok_or_else(|| CoCoError::JsonParseError(format!("Expected int array, got: {}", raw)))?;
            for &v in &vals {
                validate_range(v, *min, *max)?;
            }
            Ok(CoCoValue::IntArray(vals))
        }
        CoCoProperty::FloatArray { min, max, .. } => {
            let vals = raw.as_array().and_then(|arr| arr.iter().map(JsonValue::as_f64).collect::<Option<Vec<_>>>()).ok_or_else(|| CoCoError::JsonParseError(format!("Expected float array, got: {}", raw)))?;
            for &v in &vals {
                validate_range(v, *min, *max)?;
            }
            Ok(CoCoValue::FloatArray(vals))
        }
        CoCoProperty::StringArray { .. } => raw.as_array().and_then(|arr| arr.iter().map(|v| v.as_str().map(ToOwned::to_owned)).collect::<Option<Vec<_>>>()).map(CoCoValue::StringArray).ok_or_else(|| CoCoError::JsonParseError(format!("Expected string array, got: {}", raw))),
        CoCoProperty::SymbolArray { allowed_values, .. } => {
            let vals = raw.as_array().and_then(|arr| arr.iter().map(|v| v.as_str().map(ToOwned::to_owned)).collect::<Option<Vec<_>>>()).ok_or_else(|| CoCoError::JsonParseError(format!("Expected symbol array, got: {}", raw)))?;
            for s in &vals {
                validate_symbol(s, allowed_values.as_ref())?;
            }
            Ok(CoCoValue::SymbolArray(vals))
        }
        CoCoProperty::ObjectArray { .. } => raw.as_array().and_then(|arr| arr.iter().map(|v| v.as_str().map(ToOwned::to_owned)).collect::<Option<Vec<_>>>()).map(CoCoValue::ObjectArray).ok_or_else(|| CoCoError::JsonParseError(format!("Expected object reference array, got: {}", raw))),
    }
}

fn with_property_context(err: CoCoError, prop: &str) -> CoCoError {
    match err {
        CoCoError::JsonParseError(msg) => CoCoError::JsonParseError(format!("Invalid value for property '{}': {}", prop, msg)),
        CoCoError::InvalidValue(msg) => CoCoError::InvalidValue(format!("Invalid value for property '{}': {}", prop, msg)),
    }
}

// Helper function to validate a value against optional min and max constraints
fn validate_range<T: PartialOrd + fmt::Display>(val: T, min: Option<T>, max: Option<T>) -> Result<(), CoCoError> {
    if let Some(min) = min {
        if val < min {
            return Err(CoCoError::InvalidValue(format!("Value {} is less than minimum {}", val, min)));
        }
    }
    if let Some(max) = max {
        if val > max {
            return Err(CoCoError::InvalidValue(format!("Value {} is greater than maximum {}", val, max)));
        }
    }
    Ok(())
}

// Helper function to validate a symbol against an optional set of allowed values
fn validate_symbol(val: &str, allowed: Option<&HashSet<String>>) -> Result<(), CoCoError> {
    if let Some(allowed) = allowed {
        if !allowed.contains(val) {
            return Err(CoCoError::InvalidValue(format!("Symbol '{}' is not in allowed values", val)));
        }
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
        static_properties.insert("count".to_string(), CoCoProperty::Int { default: None, min: Some(0), max: Some(10), description: None });
        let mut dynamic_properties = HashMap::new();
        dynamic_properties.insert("active".to_string(), CoCoProperty::Bool { default: None, description: None });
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
        assert!(matches!(err, CoCoError::JsonParseError(msg) if msg == "Missing 'classes' field"));

        let err = object_from_json(&json!({"classes": 42}), &classes).unwrap_err();
        assert!(matches!(err, CoCoError::JsonParseError(msg) if msg == "Expected array for 'classes', got: 42"));
    }

    #[test]
    fn property_errors_include_property_name_and_preserve_variant() {
        let classes = sample_classes();

        let err = object_from_json(&json!({"classes": ["Device"], "properties": {"count": "bad"}}), &classes).unwrap_err();
        assert!(matches!(err, CoCoError::JsonParseError(msg) if msg.contains("'count'") && msg.contains("Expected int")));

        let err = object_from_json(&json!({"classes": ["Device"], "properties": {"count": 99}}), &classes).unwrap_err();
        assert!(matches!(err, CoCoError::InvalidValue(msg) if msg.contains("'count'") && msg.contains("maximum 10")));
    }

    #[test]
    fn dynamic_property_errors_include_context() {
        let classes = sample_classes();

        let err = object_from_json(&json!({"classes": ["Device"], "values": {"active": 123}}), &classes).unwrap_err();
        assert!(matches!(err, CoCoError::JsonParseError(msg) if msg == "Expected object for dynamic property 'active', got: 123"));

        let err = object_from_json(&json!({"classes": ["Device"], "values": {"active": {"value": true, "timestamp": 123}}}), &classes).unwrap_err();
        assert!(matches!(err, CoCoError::JsonParseError(msg) if msg.contains("'timestamp'") && msg.contains("'active'")));

        let err = object_from_json(&json!({"classes": ["Device"], "values": {"active": {"value": true, "timestamp": "not-a-date"}}}), &classes).unwrap_err();
        assert!(matches!(err, CoCoError::JsonParseError(msg) if msg.contains("Invalid RFC3339 'timestamp'") && msg.contains("'active'")));

        let err = object_from_json(&json!({"classes": ["Device"], "values": {"active": {"value": "nope", "timestamp": "2026-01-01T00:00:00Z"}}}), &classes).unwrap_err();
        assert!(matches!(err, CoCoError::JsonParseError(msg) if msg.contains("'active'") && msg.contains("Expected bool")));
    }

    #[test]
    fn object_array_error_matches_object_reference_terminology() {
        let prop = CoCoProperty::ObjectArray { default: None, classes: vec!["Device".to_string()], description: None };
        let err = value_from_json(&json!([1]), &prop).unwrap_err();
        assert!(matches!(err, CoCoError::JsonParseError(msg) if msg == "Expected object reference array, got: [1]"));
    }
}
