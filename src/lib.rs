use crate::{
    db::{Database, DatabaseError},
    kb::{KnowledgeBase, KnowledgeBaseError, KnowledgeBaseEvent},
    model::{CoCoClass, CoCoObject, CoCoRule, CoCoValue},
};
use clips::{ClipsValue, Type, UDFContext, UdfEnv};
use jiff::Timestamp;
use serde::Serialize;
use serde_json::Value;
use std::{collections::HashMap, error, fmt};
use tokio::sync::broadcast;
use tracing::error;

pub mod db;
pub mod kb;
pub mod model;
pub mod modules;
#[cfg(feature = "server")]
pub mod server;

#[derive(Clone)]
pub struct CoCo<D> {
    kb: KnowledgeBase,
    db: D,
    event_tx: broadcast::Sender<CoCoEvent>,
}

impl<D: Database> CoCo<D> {
    pub async fn new(db: D) -> Result<Self, CoCoError> {
        let (kb, mut receiver) = KnowledgeBase::new();
        let (event_tx, _) = broadcast::channel(256);

        let classes = db.get_classes().await?;
        let mut class_map = HashMap::with_capacity(classes.len());
        for class in classes {
            class_map.insert(class.name.clone(), class.clone());
            kb.create_class(class).await?;
        }

        for object in db.get_objects(&class_map).await? {
            kb.create_object(object).await?;
        }

        for rule in db.get_rules().await? {
            kb.create_rule(rule).await?;
        }

        let event_db = db.clone();
        let broadcast_tx = event_tx.clone();
        tokio::spawn(async move {
            while let Some(event) = receiver.recv().await {
                match event {
                    KnowledgeBaseEvent::AddedClass(object_id, class_name) => {
                        if let Err(e) = event_db.add_class_to_object(&object_id, &class_name).await {
                            error!("Failed to add class '{class_name}' to object '{object_id}': {e:?}");
                        }
                        let _ = broadcast_tx.send(CoCoEvent::ClassAddedToObject { object_id, class_name });
                    }
                    KnowledgeBaseEvent::UpdatedProperties(object_id, properties) => {
                        if let Err(e) = event_db.update_properties(&object_id, &properties).await {
                            error!("Failed to update properties for object '{object_id}': {e:?}");
                        }
                        let _ = broadcast_tx.send(CoCoEvent::PropertiesUpdated { object_id, properties });
                    }
                    KnowledgeBaseEvent::UpdatedValues(object_id, values, timestamp) => {
                        if let Err(e) = event_db.update_values(&object_id, &values, timestamp).await {
                            error!("Failed to update values for object '{object_id}': {e:?}");
                        }
                        let _ = broadcast_tx.send(CoCoEvent::ValuesUpdated { object_id, values, timestamp });
                    }
                }
            }
        });

        Ok(Self { kb, db, event_tx })
    }

    pub async fn with_module<M: modules::CoCoModule<D>>(self, module: M) -> Result<Self, CoCoError> {
        module.init(self.clone()).await?;
        Ok(self)
    }

    pub fn subscribe(&self) -> broadcast::Receiver<CoCoEvent> {
        self.event_tx.subscribe()
    }

    pub async fn create_class(&self, class: CoCoClass) -> Result<(), CoCoError> {
        self.kb.create_class(class.clone()).await?;
        self.db.create_class(&class).await?;
        let _ = self.event_tx.send(CoCoEvent::ClassCreated { class });
        Ok(())
    }

    pub async fn get_classes(&self) -> Result<Vec<CoCoClass>, CoCoError> {
        Ok(self.kb.get_classes().await?)
    }

    pub async fn get_class(&self, name: String) -> Result<CoCoClass, CoCoError> {
        Ok(self.kb.get_class(name).await?)
    }

    pub async fn create_rule(&self, rule: CoCoRule) -> Result<(), CoCoError> {
        self.kb.create_rule(rule.clone()).await?;
        self.db.create_rule(&rule).await?;
        let _ = self.event_tx.send(CoCoEvent::RuleCreated { rule });
        Ok(())
    }

    pub async fn get_rules(&self) -> Result<Vec<CoCoRule>, CoCoError> {
        Ok(self.kb.get_rules().await?)
    }

    pub async fn get_rule(&self, name: String) -> Result<CoCoRule, CoCoError> {
        Ok(self.kb.get_rule(name).await?)
    }

    pub async fn parse_object(&self, raw: Value) -> Result<CoCoObject, CoCoError> {
        self.kb.parse_object(raw).await
    }

    pub async fn create_object(&self, mut object: CoCoObject) -> Result<String, CoCoError> {
        if object.id.as_deref().is_some_and(|s| s.trim().is_empty()) {
            return Err(CoCoError::InvalidValue("Object 'id' cannot be empty".to_owned()));
        }
        if object.id.as_deref().is_some_and(|s| s.chars().any(char::is_whitespace)) {
            return Err(CoCoError::InvalidValue("Object 'id' cannot contain whitespace".to_owned()));
        }
        if object.classes.is_empty() {
            return Err(CoCoError::InvalidValue("Object must belong to at least one class".to_owned()));
        }

        let id = self.db.create_object(&object).await?;
        object.id = Some(id.clone());
        let created = self.kb.create_object(object).await?;
        let _ = self.event_tx.send(CoCoEvent::ObjectCreated { object: created });
        Ok(id)
    }

    pub async fn get_objects(&self) -> Result<Vec<CoCoObject>, CoCoError> {
        Ok(self.kb.get_objects().await?)
    }

    pub async fn get_object(&self, id: String) -> Result<CoCoObject, CoCoError> {
        Ok(self.kb.get_object(id).await?)
    }

    pub async fn get_objects_by_classes(&self, class_names: Vec<String>) -> Result<Vec<CoCoObject>, CoCoError> {
        Ok(self.kb.get_objects_by_classes(class_names).await?)
    }

    pub async fn object_has_any_class(&self, object_id: String, classes: Vec<String>) -> Result<bool, CoCoError> {
        Ok(self.kb.object_has_any_class(object_id, classes).await?)
    }

    pub async fn add_class_to_object(&self, object_id: String, class_name: String) -> Result<(), CoCoError> {
        Ok(self.kb.add_class_to_object(object_id, class_name).await?)
    }

    pub async fn set_values(&self, object_id: String, properties: HashMap<String, CoCoValue>, timestamp: Option<Timestamp>) -> Result<(), CoCoError> {
        Ok(self.kb.set_values(object_id, properties, timestamp).await?)
    }

    pub async fn create_object_from_json(&self, raw: Value) -> Result<String, CoCoError> {
        let object = self.kb.parse_object(raw).await?;
        self.create_object(object).await
    }

    pub async fn set_values_from_json(&self, object_id: String, raw: Value, timestamp: Option<Timestamp>) -> Result<(), CoCoError> {
        self.kb.set_values_from_json(object_id, raw, timestamp).await
    }

    pub async fn add_udf<F>(&self, name: impl Into<String>, return_types: Vec<Type>, min_args: u16, max_args: u16, arg_types: Vec<Vec<Type>>, callback: F) -> Result<(), CoCoError>
    where
        F: Fn(&mut UdfEnv, &mut UDFContext) -> ClipsValue + Send + 'static,
    {
        self.kb.add_udf(name, return_types, min_args, max_args, arg_types, callback).await?;
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum CoCoEvent {
    ClassCreated { class: CoCoClass },
    RuleCreated { rule: CoCoRule },
    ObjectCreated { object: CoCoObject },
    ClassAddedToObject { object_id: String, class_name: String },
    PropertiesUpdated { object_id: String, properties: HashMap<String, CoCoValue> },
    ValuesUpdated { object_id: String, values: HashMap<String, CoCoValue>, timestamp: Timestamp },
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
    // Error from a module
    Module(String),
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
            Self::Database(err) => Some(err),
            _ => None,
        }
    }
}

impl fmt::Display for CoCoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CoCoError::JsonParse(msg) => write!(f, "JSON parse error: {msg}"),
            CoCoError::InvalidValue(msg) => write!(f, "Invalid value: {msg}"),
            CoCoError::KnowledgeBase(err) => write!(f, "Knowledge base error: {err}"),
            CoCoError::Module(msg) => write!(f, "Module error: {msg}"),
            CoCoError::Database(err) => write!(f, "Database error: {err}"),
        }
    }
}
