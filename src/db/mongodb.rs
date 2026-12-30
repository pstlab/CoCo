use crate::{
    db::{Database, DatabaseError},
    model::{CoCoClass, CoCoDomain, CoCoObject, CoCoRule, CoCoValue, TimedValue, object_from_json, resolve_hierarchy, value_from_json},
};
use jiff::Timestamp;
use mongodb::{
    Client, IndexModel,
    bson::{Bson, DateTime, Document, doc, oid::ObjectId, to_bson},
    error::{self, ErrorKind, WriteFailure},
    options::IndexOptions,
};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    env,
};

#[derive(Clone)]
pub struct MongoDB {
    db: mongodb::Database,
}

impl MongoDB {
    pub async fn new(name: String, connection_string: String) -> Result<Self, DatabaseError> {
        let client = Client::with_uri_str(connection_string).await.map_err(|e| DatabaseError::Connection(e.to_string()))?;
        let db = client.database(&name);

        let unique = IndexOptions::builder().unique(true).build();

        let classes_index = IndexModel::builder().keys(doc! { "name": 1 }).options(unique.clone()).build();
        db.collection::<Document>("classes").create_index(classes_index).await?;

        let rules_index = IndexModel::builder().keys(doc! { "name": 1 }).options(unique.clone()).build();
        db.collection::<Document>("rules").create_index(rules_index).await?;

        let domains_index = IndexModel::builder().keys(doc! { "name": 1 }).options(unique).build();
        db.collection::<Document>("domains").create_index(domains_index).await?;

        let object_data_index = IndexModel::builder().keys(doc! { "object_id": 1, "timestamp": -1 }).build();
        db.collection::<Document>("object_data").create_index(object_data_index).await?;

        Ok(Self { db })
    }

    pub async fn from_env() -> Result<Self, DatabaseError> {
        let name = env::var("COCO_DB_NAME").unwrap_or_else(|_| "coco".to_owned());
        let connection_string = env::var("COCO_DB_URI").unwrap_or_else(|_| {
            let host = env::var("COCO_DB_HOST").unwrap_or_else(|_| "localhost".to_owned());
            let port = env::var("COCO_DB_PORT").unwrap_or_else(|_| "27017".to_owned());
            format!("mongodb://{host}:{port}/{name}")
        });

        Self::new(name, connection_string).await
    }

    pub fn database(&self) -> &mongodb::Database {
        &self.db
    }
}

impl Database for MongoDB {
    async fn create_class(&self, class: &CoCoClass) -> Result<(), DatabaseError> {
        self.db.collection::<CoCoClass>("classes").insert_one(class).await?;
        Ok(())
    }

    async fn get_classes(&self) -> Result<Vec<CoCoClass>, DatabaseError> {
        let mut cursor = self.db.collection::<CoCoClass>("classes").find(doc! {}).await?;
        let mut classes = Vec::new();
        while cursor.advance().await? {
            classes.push(cursor.deserialize_current()?);
        }
        Ok(classes)
    }

    async fn create_rule(&self, rule: &CoCoRule) -> Result<(), DatabaseError> {
        self.db.collection::<CoCoRule>("rules").insert_one(rule).await?;
        Ok(())
    }

    async fn get_rules(&self) -> Result<Vec<CoCoRule>, DatabaseError> {
        let mut cursor = self.db.collection::<CoCoRule>("rules").find(doc! {}).await?;
        let mut rules = Vec::new();
        while cursor.advance().await? {
            rules.push(cursor.deserialize_current()?);
        }
        Ok(rules)
    }

    async fn create_domain(&self, domain: &CoCoDomain) -> Result<(), DatabaseError> {
        self.db.collection::<CoCoDomain>("domains").insert_one(domain).await?;
        Ok(())
    }

    async fn get_domains(&self) -> Result<Vec<CoCoDomain>, DatabaseError> {
        let mut cursor = self.db.collection::<CoCoDomain>("domains").find(doc! {}).await?;
        let mut domains = Vec::new();
        while cursor.advance().await? {
            domains.push(cursor.deserialize_current()?);
        }
        Ok(domains)
    }

    async fn create_object(&self, object: &CoCoObject) -> Result<String, DatabaseError> {
        let id = object.id.clone().unwrap_or_else(|| ObjectId::new().to_hex());

        let mut doc = doc! {
            "_id": &id,
            "classes": object.classes.iter().collect::<Vec<_>>(),
        };
        if let Some(props) = &object.properties {
            doc.insert("properties", to_bson(props).map_err(|e| DatabaseError::Serialization(e.to_string()))?);
        }
        if let Some(vals) = &object.values {
            doc.insert("values", to_bson(vals).map_err(|e| DatabaseError::Serialization(e.to_string()))?);
        }

        self.db.collection::<Document>("objects").insert_one(doc).await?;

        if let Some(vals) = &object.values
            && !vals.is_empty()
        {
            let mut by_ts: BTreeMap<i64, Document> = BTreeMap::new();
            for (k, tv) in vals {
                let bson_val = to_bson(&tv.value).map_err(|e| DatabaseError::Serialization(e.to_string()))?;
                by_ts.entry(tv.timestamp.as_millisecond()).or_default().insert(k, bson_val);
            }

            let history_docs: Vec<Document> = by_ts
                .into_iter()
                .map(|(ts_ms, data_doc)| {
                    doc! {
                        "object_id": &id,
                        "timestamp": DateTime::from_millis(ts_ms),
                        "values": data_doc,
                    }
                })
                .collect();

            self.db.collection::<Document>("object_data").insert_many(history_docs).await?;
        }

        Ok(id)
    }

    async fn get_objects(&self, classes: &HashMap<String, CoCoClass>) -> Result<Vec<CoCoObject>, DatabaseError> {
        let mut cursor = self.db.collection::<Document>("objects").find(doc! {}).await?;
        let mut objects = Vec::new();
        while cursor.advance().await? {
            let mut doc = cursor.deserialize_current()?;
            if let Some(id) = doc.remove("_id") {
                doc.insert("id", id);
            }
            let json = Bson::Document(doc).into_relaxed_extjson();
            let obj = object_from_json(&json, classes).map_err(|e| DatabaseError::Serialization(e.to_string()))?;
            objects.push(obj);
        }
        Ok(objects)
    }

    async fn get_values_history(&self, object_id: &str, object_classes: &HashSet<String>, classes: &HashMap<String, CoCoClass>, from: Timestamp, to: Timestamp, properties: Option<&HashSet<String>>) -> Result<HashMap<String, Vec<TimedValue>>, DatabaseError> {
        if properties.is_some_and(HashSet::is_empty) {
            return Ok(HashMap::new());
        }

        let hierarchy = resolve_hierarchy(object_classes, classes).map_err(|e| DatabaseError::Serialization(e.to_string()))?;
        let mut prop_defs = HashMap::new();
        for class in hierarchy {
            if let Some(dp) = &class.dynamic_properties {
                for (name, prop) in dp {
                    prop_defs.entry(name.as_str()).or_insert(prop);
                }
            }
        }

        let collection = self.db.collection::<Document>("object_data");
        let mut find = collection
            .find(doc! {
                "object_id": object_id,
                "timestamp": {
                    "$gte": DateTime::from_millis(from.as_millisecond()),
                    "$lte": DateTime::from_millis(to.as_millisecond()),
                },
            })
            .sort(doc! { "timestamp": 1 });

        if let Some(props) = properties {
            let mut projection = doc! { "_id": 0, "timestamp": 1 };
            for prop in props {
                projection.insert(format!("values.{prop}"), 1);
            }
            find = find.projection(projection);
        }

        let mut cursor = find.await?;
        let mut history: HashMap<String, Vec<TimedValue>> = HashMap::new();

        while cursor.advance().await? {
            let mut doc = cursor.deserialize_current()?;
            let dt = doc.get_datetime("timestamp").map_err(|e| DatabaseError::Serialization(e.to_string()))?;
            let timestamp = Timestamp::from_millisecond(dt.timestamp_millis()).map_err(|e| DatabaseError::Serialization(e.to_string()))?;

            let Some(values_bson) = doc.remove("values") else {
                continue;
            };
            let json = values_bson.into_relaxed_extjson();
            let Some(values_obj) = json.as_object() else {
                continue;
            };

            for (prop_name, raw_val) in values_obj {
                if let Some(filter) = properties
                    && !filter.contains(prop_name)
                {
                    continue;
                }
                let Some(prop_def) = prop_defs.get(prop_name.as_str()) else {
                    continue;
                };
                let value = value_from_json(raw_val, prop_def).map_err(|e| DatabaseError::Serialization(format!("Invalid historical value for property '{prop_name}': {e}")))?;
                history.entry(prop_name.clone()).or_default().push(TimedValue { value, timestamp });
            }
        }

        Ok(history)
    }

    async fn add_class_to_object(&self, object_id: &str, class_name: &str) -> Result<(), DatabaseError> {
        let res = self.db.collection::<Document>("objects").update_one(doc! { "_id": object_id }, doc! { "$addToSet": { "classes": class_name } }).await?;

        if res.matched_count == 0 {
            return Err(DatabaseError::NotFound(object_id.to_string()));
        }
        Ok(())
    }

    async fn update_properties(&self, object_id: &str, properties: &HashMap<String, CoCoValue>) -> Result<(), DatabaseError> {
        let mut set_doc = Document::new();
        for (k, v) in properties {
            let bson_val = to_bson(v).map_err(|e| DatabaseError::Serialization(e.to_string()))?;
            set_doc.insert(format!("properties.{k}"), bson_val);
        }

        let res = self.db.collection::<Document>("objects").update_one(doc! { "_id": object_id }, doc! { "$set": set_doc }).await?;

        if res.matched_count == 0 {
            return Err(DatabaseError::NotFound(object_id.to_string()));
        }
        Ok(())
    }

    async fn update_values(&self, object_id: &str, values: &HashMap<String, CoCoValue>, timestamp: Timestamp) -> Result<(), DatabaseError> {
        let ts_str = timestamp.to_string();
        let mut set_doc = Document::new();
        let mut data_doc = Document::new();

        for (k, v) in values {
            let bson_val = to_bson(v).map_err(|e| DatabaseError::Serialization(e.to_string()))?;
            set_doc.insert(format!("values.{k}"), doc! { "value": &bson_val, "timestamp": &ts_str });
            data_doc.insert(k, bson_val);
        }

        let res = self.db.collection::<Document>("objects").update_one(doc! { "_id": object_id }, doc! { "$set": set_doc }).await?;

        if res.matched_count == 0 {
            return Err(DatabaseError::NotFound(object_id.to_string()));
        }

        self.db
            .collection::<Document>("object_data")
            .insert_one(doc! {
                "object_id": object_id,
                "timestamp": DateTime::from_millis(timestamp.as_millisecond()),
                "values": data_doc,
            })
            .await?;

        Ok(())
    }
}

impl From<error::Error> for DatabaseError {
    fn from(err: error::Error) -> Self {
        match err.kind.as_ref() {
            ErrorKind::Write(WriteFailure::WriteError(we)) if we.code == 11000 => Self::AlreadyExists(we.message.clone()),
            ErrorKind::BsonDeserialization(_) | ErrorKind::BsonSerialization(_) => Self::Serialization(err.to_string()),
            ErrorKind::Io(_) | ErrorKind::ServerSelection { .. } | ErrorKind::ConnectionPoolCleared { .. } | ErrorKind::DnsResolve { .. } | ErrorKind::Authentication { .. } => Self::Connection(err.to_string()),
            _ => Self::Query(err.to_string()),
        }
    }
}
