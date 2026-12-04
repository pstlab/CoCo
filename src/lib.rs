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
