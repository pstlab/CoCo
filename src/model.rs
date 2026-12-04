use crate::CoCoError;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::{collections::HashSet, fmt};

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

// Function to convert a JSON value to a CoCoValue based on the provided CoCoProperty
pub fn value_from_json(property: &CoCoProperty, raw: &JsonValue) -> Result<CoCoValue, CoCoError> {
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
        CoCoProperty::ObjectArray { .. } => raw.as_array().and_then(|arr| arr.iter().map(|v| v.as_str().map(ToOwned::to_owned)).collect::<Option<Vec<_>>>()).map(CoCoValue::ObjectArray).ok_or_else(|| CoCoError::JsonParseError(format!("Expected object array, got: {}", raw))),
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
