use crate::{
    CoCoError,
    model::{CoCoClass, CoCoObject, CoCoRule, CoCoValue},
};
use jiff::Timestamp;
use std::collections::HashMap;

pub trait Database: Clone + Send + Sync + 'static {
    fn create_class(&self, class: &CoCoClass) -> impl Future<Output = Result<(), CoCoError>> + Send;
    fn get_classes(&self) -> impl Future<Output = Result<Vec<CoCoClass>, CoCoError>> + Send;

    fn create_rule(&self, rule: &CoCoRule) -> impl Future<Output = Result<(), CoCoError>> + Send;
    fn get_rules(&self) -> impl Future<Output = Result<Vec<CoCoRule>, CoCoError>> + Send;

    fn create_object(&self, object: &CoCoObject) -> impl Future<Output = Result<(), CoCoError>> + Send;
    fn get_objects(&self) -> impl Future<Output = Result<Vec<CoCoObject>, CoCoError>> + Send;

    fn add_class_to_object(&self, object_id: &str, class_name: &str) -> impl Future<Output = Result<(), CoCoError>> + Send;
    fn update_properties(&self, object_id: &str, properties: &HashMap<String, CoCoValue>) -> impl Future<Output = Result<(), CoCoError>> + Send;
    fn update_values(&self, object_id: &str, values: &HashMap<String, CoCoValue>, timestamp: Timestamp) -> impl Future<Output = Result<(), CoCoError>> + Send;
}

#[derive(Debug)]
pub enum DatabaseBaseError {}
