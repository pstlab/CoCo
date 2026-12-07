use crate::{
    db::{Database, DatabaseError},
    kb::{KnowledgeBase, KnowledgeBaseError, KnowledgeBaseEvent},
    model::CoCoClass,
};
use std::{error, fmt};
use tracing::error;

pub mod db;
pub mod kb;
pub mod model;

#[derive(Clone)]
pub struct CoCo<D> {
    kb: KnowledgeBase,
    db: D,
}

impl<D: Database> CoCo<D> {
    pub fn new(db: D) -> Self {
        let (kb, mut receiver) = KnowledgeBase::new();

        let event_db = db.clone();
        tokio::spawn(async move {
            while let Some(event) = receiver.recv().await {
                match event {
                    KnowledgeBaseEvent::AddedClass(object_id, class_name) => {
                        if let Err(e) = event_db.add_class_to_object(&object_id, &class_name).await {
                            error!("Failed to add class '{class_name}' to object '{object_id}': {e:?}");
                        }
                    }
                    KnowledgeBaseEvent::UpdatedProperties(object_id, properties) => {
                        if let Err(e) = event_db.update_properties(&object_id, &properties).await {
                            error!("Failed to update properties for object '{object_id}': {e:?}");
                        }
                    }
                    KnowledgeBaseEvent::UpdatedValues(object_id, properties, timestamp) => {
                        if let Err(e) = event_db.update_values(&object_id, &properties, timestamp).await {
                            error!("Failed to update values for object '{object_id}': {e:?}");
                        }
                    }
                }
            }
        });
        Self { kb, db }
    }

    pub async fn create_class(&self, class: CoCoClass) -> Result<(), CoCoError> {
        self.db.create_class(&class).await?;
        self.kb.create_class(class).await?;
        Ok(())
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
    // Error from the database
    Database(DatabaseError),
}

impl From<DatabaseError> for CoCoError {
    fn from(err: DatabaseError) -> Self {
        Self::Database(err)
    }
}

impl From<KnowledgeBaseError> for CoCoError {
    fn from(err: KnowledgeBaseError) -> Self {
        Self::KnowledgeBase(err)
    }
}

impl error::Error for CoCoError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::KnowledgeBase(err) => Some(err),
            _ => None,
        }
    }
}

impl fmt::Display for CoCoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CoCoError::JsonParse(msg) => write!(f, "JSON parse error: {}", msg),
            CoCoError::InvalidValue(msg) => write!(f, "Invalid value: {}", msg),
            CoCoError::KnowledgeBase(err) => write!(f, "Knowledge base error: {}", err),
            CoCoError::Database(err) => write!(f, "Database error: {:?}", err),
        }
    }
}
