use std::{error, fmt};

pub mod db;
pub mod kb;
pub mod model;

#[derive(Clone, Debug)]
pub enum CoCoError {
    // Error parsing JSON
    JsonParseError(String),
    // Invalid value for a property
    InvalidValue(String),
}

impl fmt::Display for CoCoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CoCoError::JsonParseError(msg) => write!(f, "JSON parse error: {}", msg),
            CoCoError::InvalidValue(msg) => write!(f, "Invalid value: {}", msg),
        }
    }
}

impl error::Error for CoCoError {}
