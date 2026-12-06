use crate::kb::{KnowledgeBase, KnowledgeBaseError, KnowledgeBaseEvent};
use std::{error, fmt};

pub mod db;
pub mod kb;
pub mod model;

#[derive(Clone)]
pub struct CoCo {
    kb: KnowledgeBase,
}

impl CoCo {
    pub fn new() -> Self {
        let (kb, mut receiver) = KnowledgeBase::new();

        tokio::spawn(async move {
            while let Some(event) = receiver.recv().await {
                match event {
                    KnowledgeBaseEvent::AddedClass(object_id, class_name) => {}
                    KnowledgeBaseEvent::UpdatedProperties(object_id, properties) => {}
                    KnowledgeBaseEvent::UpdatedValues(object_id, properties, timestamp) => {}
                }
            }
        });
        Self { kb }
    }
}

#[derive(Debug)]
pub enum CoCoError {
    // Error parsing JSON
    JsonParse(String),
    // Invalid value for a property
    InvalidValue(String),
    // Error from the knowledge base
    KnowledgeBase(KnowledgeBaseError),
}

impl fmt::Display for CoCoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CoCoError::JsonParse(msg) => write!(f, "JSON parse error: {}", msg),
            CoCoError::InvalidValue(msg) => write!(f, "Invalid value: {}", msg),
            CoCoError::KnowledgeBase(err) => write!(f, "Knowledge base error: {}", err),
        }
    }
}

impl error::Error for CoCoError {}
