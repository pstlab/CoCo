//! **CoCo** (*Combined deduCtiOn and abduCtiOn*) is a dual-process inspired
//! cognitive architecture built in Rust on top of the CLIPS rule engine
//! (`clips-rs`) and an asynchronous persistence layer.
//!
//! Note that the Cargo package is published as `coco-reasoner`, while the
//! library crate is imported as `coco`.
//!
//! # Architecture
//!
//! [`CoCo`] coordinates three core layers:
//!
//! - **Knowledge base ([`kb`])**: an embedded CLIPS environment managing class
//!   hierarchies, object instances, reactive rules, and user-defined functions.
//! - **Persistence ([`db`])**: a pluggable [`Database`] backend used to hydrate
//!   the knowledge base on startup and persist runtime state changes.
//! - **Event bus ([`CoCoEvent`])**: a Tokio broadcast channel publishing schema
//!   and state updates to attached [`modules`] and HTTP/WebSocket clients.
//!
//! # Cargo Features
//!
//! | Feature | Default | Description |
//! | :--- | :--- | :--- |
//! | `mongodb` | Yes | Enables the MongoDB [`Database`] backend (and auth/token stores when combined with `server`/`fcm`). |
//! | `server` | No | Enables the Axum HTTP/WebSocket server with JWT authentication and hierarchical RBAC. |
//! | `mqtt` | No | Enables the bidirectional MQTT v5 integration module (`modules::mqtt`). |
//! | `fcm` | No | Enables Firebase Cloud Messaging push notifications (`modules::fcm`, implies `server`). |
//! | `time` | No | Enables the calendarial clock and event-driven timer module (`modules::time`). |
//! | `ollama` | No | Enables local LLM tool-calling integration via Ollama (`modules::ollama`). |
//! | `cli` | No | Enables the standalone `coco-server` binary (`mongodb` + `server` + tracing subscriber). |
//!
//! # Example
//!
//! ```no_run
//! use coco::{CoCo, CoCoError, db::Database};
//! use serde_json::json;
//!
//! async fn run<D: Database>(db: D) -> Result<(), CoCoError> {
//!     let coco = CoCo::new(db).await?;
//!     let mut events = coco.subscribe();
//!
//!     let id = coco
//!         .create_object_from_json(json!({
//!             "id": "sensor_1",
//!             "classes": ["Sensor"],
//!             "properties": { "location": "lab" }
//!         }))
//!         .await?;
//!
//!     coco.set_values_from_json(id, json!({ "temperature": 23.5 }), None).await?;
//!     let _event = events.recv().await;
//!     Ok(())
//! }
//! ```

use crate::{
    db::{Database, DatabaseError},
    kb::{KnowledgeBase, KnowledgeBaseError, KnowledgeBaseEvent},
    model::{CoCoClass, CoCoDomain, CoCoObject, CoCoRule, CoCoValue, TimedValue, sort_classes_topologically},
    planner::{Planner, PlannerConfig, PlannerError, PlannerEvent, PlannerRuntime, PlannerSnapshot, PlannerSummary},
};
use clips::{ClipsValue, Type, UDFContext, UdfEnv};
use jiff::Timestamp;
use serde::Serialize;
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    error, fmt, io,
    pin::Pin,
    sync::Arc,
    time::Duration,
};
use tokio::sync::{broadcast, mpsc};
use tracing::error;

pub mod db;
pub mod kb;
pub mod model;
pub mod modules;
pub mod planner;
pub mod seed;
#[cfg(feature = "server")]
pub mod server;

type ModuleInit<D> = Box<dyn FnOnce(CoCo<D>) -> Pin<Box<dyn Future<Output = Result<(), CoCoError>> + Send>> + Send>;

/// Builder for configuring and starting a [`CoCo`] instance with attached
/// [`modules::CoCoModule`]s.
///
/// Modules are initialized in two phases so that any CLIPS templates or UDFs
/// registered during [`modules::CoCoModule::setup`] are available before
/// persisted rules are compiled from the database, while background tasks and
/// event subscriptions start in [`modules::CoCoModule::init`] once hydration
/// has completed.
pub struct CoCoBuilder<D> {
    db: D,
    kb: KnowledgeBase,
    kb_rx: mpsc::UnboundedReceiver<KnowledgeBaseEvent>,
    planners: HashMap<String, Arc<dyn Planner>>,
    planner_config: PlannerConfig,
    inits: Vec<ModuleInit<D>>,
}

impl<D: Database> CoCoBuilder<D> {
    /// Creates a new builder backed by `db` and spawns the underlying
    /// [`KnowledgeBase`] actor.
    pub fn new(db: D) -> Self {
        let (kb, kb_rx) = KnowledgeBase::new();
        Self {
            db,
            kb,
            kb_rx,
            planners: HashMap::new(),
            planner_config: PlannerConfig::default(),
            inits: Vec::new(),
        }
    }

    /// Registers a [`Planner`] backend under its [`Planner::kind`] identifier.
    ///
    /// Multiple backends (for example, `"riddle"` and `"pddl"`) can coexist in
    /// the same [`CoCo`] instance and are dispatched automatically based on
    /// [`CoCoDomain::kind`].
    pub fn with_planner<P: Planner>(mut self, planner: P) -> Self {
        self.planners.insert(planner.kind().to_owned(), Arc::new(planner));
        self
    }

    /// Sets the wall-clock tick interval for executing planner instances
    /// (default: 1 second).
    pub fn with_planner_tick_interval(mut self, interval: Duration) -> Self {
        self.planner_config.tick_interval = Some(interval);
        self
    }

    /// Disables the automatic wall-clock planner timer so execution ticks are
    /// driven explicitly via [`CoCo::tick_planners`].
    pub fn with_manual_planner_clock(mut self) -> Self {
        self.planner_config.tick_interval = None;
        self
    }

    /// Sets an optional timeout applied to each planner `solve` and `replan` call.
    pub fn with_planner_solve_timeout(mut self, timeout: Duration) -> Self {
        self.planner_config.solve_timeout = Some(timeout);
        self
    }

    /// Runs [`modules::CoCoModule::setup`] immediately against the knowledge
    /// base and schedules [`modules::CoCoModule::init`] to run after database
    /// hydration completes in [`CoCoBuilder::build`].
    pub async fn with_module<M: modules::CoCoModule<D>>(mut self, mut module: M) -> Result<Self, CoCoError> {
        module.setup(&self.kb).await?;
        self.inits.push(Box::new(move |coco| Box::pin(module.init(coco))));
        Ok(self)
    }

    /// Hydrates classes, objects, domains, and rules from the database, starts
    /// the background persistence/event loops and planner coordinator, and runs
    /// [`modules::CoCoModule::init`] for every registered module in order.
    pub async fn build(self) -> Result<CoCo<D>, CoCoError> {
        let Self { db, kb, mut kb_rx, planners, planner_config, inits } = self;
        let (event_tx, _) = broadcast::channel(256);

        // Register planner CLIPS templates & UDFs before persisted rules are compiled.
        let planner_setup = PlannerRuntime::setup_kb(&kb).await?;

        let classes = sort_classes_topologically(db.get_classes().await?, &HashSet::new())?;
        let mut class_map = HashMap::with_capacity(classes.len());
        for class in classes {
            class_map.insert(class.name.clone(), class.clone());
            kb.create_class(class).await?;
        }

        for object in db.get_objects(&class_map).await? {
            kb.create_object(object).await?;
        }

        let domains = db.get_domains().await?;

        for rule in db.get_rules().await? {
            kb.create_rule(rule).await?;
        }

        let event_db = db.clone();
        let broadcast_tx = event_tx.clone();
        tokio::spawn(async move {
            while let Some(event) = kb_rx.recv().await {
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

        let (planner, mut planner_rx) = PlannerRuntime::start(kb.clone(), planners, domains, planner_config, planner_setup);
        let planner_tx = event_tx.clone();
        tokio::spawn(async move {
            while let Some(event) = planner_rx.recv().await {
                match event {
                    PlannerEvent::Updated(planner) => {
                        let _ = planner_tx.send(CoCoEvent::PlannerUpdated { planner });
                    }
                }
            }
        });

        let coco = CoCo { kb, db, planner, event_tx };
        for init in inits {
            init(coco.clone()).await?;
        }
        Ok(coco)
    }
}
/// Main handle to a running CoCo reasoner instance.
///
/// `CoCo` wraps the asynchronous [`KnowledgeBase`] actor, the backing
/// [`Database`], and a broadcast channel for [`CoCoEvent`] notifications. It is
/// cheaply [`Clone`]-able and safe to share across tasks, modules, and HTTP
/// handlers.
#[derive(Clone)]
pub struct CoCo<D> {
    kb: KnowledgeBase,
    db: D,
    planner: PlannerRuntime,
    event_tx: broadcast::Sender<CoCoEvent>,
}

impl<D: Database> CoCo<D> {
    /// Returns a [`CoCoBuilder`] for attaching [`modules::CoCoModule`]s before
    /// hydrating persisted state from `db`.
    pub fn builder(db: D) -> CoCoBuilder<D> {
        CoCoBuilder::new(db)
    }

    /// Initializes a new [`CoCo`] instance backed by `db` with no modules
    /// attached.
    ///
    /// Shorthand for `CoCo::builder(db).build().await`. Use [`CoCo::builder`]
    /// when registering modules that define CLIPS templates or UDFs.
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::Database`] if loading initial state fails, or
    /// [`CoCoError::KnowledgeBase`] if hydrating the CLIPS environment fails.
    pub async fn new(db: D) -> Result<Self, CoCoError> {
        Self::builder(db).build().await
    }

    /// Subscribes to the live stream of [`CoCoEvent`] notifications.
    ///
    /// Slow receivers may observe [`tokio::sync::broadcast::error::RecvError::Lagged`]
    /// if more than 256 events accumulate unread.
    pub fn subscribe(&self) -> broadcast::Receiver<CoCoEvent> {
        self.event_tx.subscribe()
    }

    /// Defines a new [`CoCoClass`] in the knowledge base, persists it to the
    /// database, and broadcasts [`CoCoEvent::ClassCreated`].
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::KnowledgeBase`] if the class definition is invalid
    /// or already exists, or [`CoCoError::Database`] if persistence fails.
    pub async fn create_class(&self, class: CoCoClass) -> Result<(), CoCoError> {
        self.kb.create_class(class.clone()).await?;
        self.db.create_class(&class).await?;
        let _ = self.event_tx.send(CoCoEvent::ClassCreated { class });
        Ok(())
    }

    /// Returns all classes currently defined in the knowledge base.
    pub async fn get_classes(&self) -> Result<Vec<CoCoClass>, CoCoError> {
        Ok(self.kb.get_classes().await?)
    }

    /// Retrieves a single class definition by `name`.
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::KnowledgeBase`] if no class with `name` exists.
    pub async fn get_class(&self, name: String) -> Result<CoCoClass, CoCoError> {
        Ok(self.kb.get_class(name).await?)
    }

    /// Registers a new CLIPS [`CoCoRule`] in the knowledge base, persists it
    /// to the database, and broadcasts [`CoCoEvent::RuleCreated`].
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::KnowledgeBase`] if the rule fails to compile or
    /// already exists, or [`CoCoError::Database`] if persistence fails.
    pub async fn create_rule(&self, rule: CoCoRule) -> Result<(), CoCoError> {
        self.kb.create_rule(rule.clone()).await?;
        self.db.create_rule(&rule).await?;
        let _ = self.event_tx.send(CoCoEvent::RuleCreated { rule });
        Ok(())
    }

    /// Returns all rules currently loaded in the knowledge base.
    pub async fn get_rules(&self) -> Result<Vec<CoCoRule>, CoCoError> {
        Ok(self.kb.get_rules().await?)
    }

    /// Retrieves a single rule definition by `name`.
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::KnowledgeBase`] if no rule with `name` exists.
    pub async fn get_rule(&self, name: String) -> Result<CoCoRule, CoCoError> {
        Ok(self.kb.get_rule(name).await?)
    }

    /// Validates a new [`CoCoDomain`] against the registered [`Planner`] for
    /// its [`CoCoDomain::kind`], persists it to the database, registers it in
    /// the planning runtime, and broadcasts [`CoCoEvent::DomainCreated`].
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::InvalidValue`] if `domain.name` is empty or
    /// contains whitespace, [`CoCoError::Planner`] if no backend is registered
    /// for `domain.kind` or validation/registration fails, or
    /// [`CoCoError::Database`] if persistence fails.
    pub async fn create_domain(&self, domain: CoCoDomain) -> Result<(), CoCoError> {
        if domain.name.trim().is_empty() || domain.name.chars().any(char::is_whitespace) {
            return Err(CoCoError::InvalidValue("Domain 'name' cannot be empty or contain whitespace".to_owned()));
        }
        self.planner.validate_domain(&domain).await?;
        self.db.create_domain(&domain).await?;
        self.planner.register_domain(domain.clone()).await?;
        let _ = self.event_tx.send(CoCoEvent::DomainCreated { domain });
        Ok(())
    }

    /// Returns all planning domains currently registered in the runtime.
    pub async fn get_domains(&self) -> Result<Vec<CoCoDomain>, CoCoError> {
        Ok(self.planner.get_domains().await?)
    }

    /// Retrieves a single planning domain by `name`.
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::Planner`] (`DomainNotFound`) if no domain with
    /// `name` exists.
    pub async fn get_domain(&self, name: String) -> Result<CoCoDomain, CoCoError> {
        Ok(self.planner.get_domain(name).await?)
    }

    /// Returns summaries of all live planner instances.
    pub async fn get_planners(&self) -> Result<Vec<PlannerSummary>, CoCoError> {
        Ok(self.planner.get_planners().await?)
    }

    /// Retrieves the current state and latest JSON snapshot of the live planner
    /// instance identified by `name`.
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::Planner`] (`PlannerNotFound`) if no live planner
    /// with `name` exists.
    pub async fn get_planner(&self, name: String) -> Result<PlannerSnapshot, CoCoError> {
        Ok(self.planner.get_planner(name).await?)
    }

    /// Advances the local clock of all executing planner instances by one tick
    /// and waits until dispatching for that tick completes.
    pub async fn tick_planners(&self) -> Result<(), CoCoError> {
        Ok(self.planner.tick().await?)
    }

    /// Parses and validates a raw JSON object payload against the current class
    /// definitions without inserting it into the database or knowledge base.
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::JsonParse`] or [`CoCoError::InvalidValue`] if the
    /// payload is malformed or does not conform to the declared class schemas.
    pub async fn parse_object(&self, raw: Value) -> Result<CoCoObject, CoCoError> {
        self.kb.parse_object(raw).await
    }

    /// Persists a new [`CoCoObject`], asserts it into the knowledge base, and
    /// broadcasts [`CoCoEvent::ObjectCreated`], returning the assigned object ID.
    ///
    /// If `object.id` is `None`, the database backend generates an identifier.
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::InvalidValue`] if `object.id` is empty or contains
    /// whitespace, or if `object.classes` is empty; [`CoCoError::Database`] if
    /// persistence fails; or [`CoCoError::KnowledgeBase`] if asserting the
    /// object into CLIPS fails.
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

    /// Returns all objects currently present in the knowledge base.
    pub async fn get_objects(&self) -> Result<Vec<CoCoObject>, CoCoError> {
        Ok(self.kb.get_objects().await?)
    }

    /// Retrieves a single object by `id`.
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::KnowledgeBase`] if no object with `id` exists.
    pub async fn get_object(&self, id: String) -> Result<CoCoObject, CoCoError> {
        Ok(self.kb.get_object(id).await?)
    }

    /// Returns all objects that belong to any of `class_names` (including via
    /// class inheritance).
    pub async fn get_objects_by_classes(&self, class_names: Vec<String>) -> Result<Vec<CoCoObject>, CoCoError> {
        Ok(self.kb.get_objects_by_classes(class_names).await?)
    }

    /// Retrieves historical dynamic property values for `object_id` within the
    /// inclusive range `[from, to]`, grouped by property name and ordered
    /// chronologically.
    ///
    /// When `to` is `None`, [`Timestamp::now`] is used. When `properties` is
    /// `Some`, only the requested dynamic properties are queried and returned.
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::InvalidValue`] if `from > to` or if any requested
    /// property is not a dynamic property of `object_id`,
    /// [`CoCoError::KnowledgeBase`] if `object_id` does not exist, or
    /// [`CoCoError::Database`] if querying the backend fails.
    pub async fn get_values_history(&self, object_id: String, from: Timestamp, to: Option<Timestamp>, properties: Option<HashSet<String>>) -> Result<HashMap<String, Vec<TimedValue>>, CoCoError> {
        let to = to.unwrap_or_else(Timestamp::now);
        if from > to {
            return Err(CoCoError::InvalidValue("'from' timestamp cannot be after 'to'".to_owned()));
        }

        let object = self.kb.get_object(object_id.clone()).await?;
        let classes: HashMap<String, CoCoClass> = self.kb.get_classes().await?.into_iter().map(|c| (c.name.clone(), c)).collect();

        if let Some(ref props) = properties {
            let hierarchy = crate::model::resolve_hierarchy(&object.classes, &classes)?;
            for prop in props {
                let exists = hierarchy.iter().any(|c| c.dynamic_properties.as_ref().is_some_and(|dp| dp.contains_key(prop)));
                if !exists {
                    return Err(CoCoError::InvalidValue(format!("Unknown dynamic property '{prop}'")));
                }
            }
        }

        Ok(self.db.get_values_history(&object_id, &object.classes, &classes, from, to, properties.as_ref()).await?)
    }

    /// Checks whether the object identified by `object_id` belongs to at least
    /// one of the specified `classes` (taking class inheritance into account).
    pub async fn object_has_any_class(&self, object_id: String, classes: Vec<String>) -> Result<bool, CoCoError> {
        Ok(self.kb.object_has_any_class(object_id, classes).await?)
    }

    /// Dynamically attaches `class_name` to the object identified by `object_id`.
    ///
    /// Persistence and [`CoCoEvent::ClassAddedToObject`] broadcasting are
    /// handled asynchronously once the knowledge base processes the update.
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::KnowledgeBase`] if the object or class does not
    /// exist.
    pub async fn add_class_to_object(&self, object_id: String, class_name: String) -> Result<(), CoCoError> {
        Ok(self.kb.add_class_to_object(object_id, class_name).await?)
    }

    /// Updates static properties and/or dynamic values on `object_id` and
    /// triggers rule evaluation.
    ///
    /// When `timestamp` is `None`, the current timestamp is used for dynamic
    /// values. Persistence and [`CoCoEvent::PropertiesUpdated`] /
    /// [`CoCoEvent::ValuesUpdated`] broadcasts happen asynchronously.
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::KnowledgeBase`] if the object does not exist or a
    /// property value violates the object's class schema.
    pub async fn set_values(&self, object_id: String, properties: HashMap<String, CoCoValue>, timestamp: Option<Timestamp>) -> Result<(), CoCoError> {
        Ok(self.kb.set_values(object_id, properties, timestamp).await?)
    }

    /// Convenience wrapper combining [`CoCo::parse_object`] and
    /// [`CoCo::create_object`].
    pub async fn create_object_from_json(&self, raw: Value) -> Result<String, CoCoError> {
        let object = self.kb.parse_object(raw).await?;
        self.create_object(object).await
    }

    /// Parses a JSON map of property updates against `object_id`'s class
    /// hierarchy and applies them via [`CoCo::set_values`].
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::JsonParse`] or [`CoCoError::InvalidValue`] if the
    /// JSON payload does not match the expected property types, or
    /// [`CoCoError::KnowledgeBase`] if the object does not exist.
    pub async fn set_values_from_json(&self, object_id: String, raw: Value, timestamp: Option<Timestamp>) -> Result<(), CoCoError> {
        self.kb.set_values_from_json(object_id, raw, timestamp).await
    }

    /// Registers a custom CLIPS user-defined function (UDF) in the knowledge
    /// base.
    ///
    /// Rules can invoke the function by `name` with between `min_args` and
    /// `max_args` arguments matching `arg_types`, returning one of
    /// `return_types`. The `callback` executes synchronously on the CLIPS
    /// thread; offload blocking or asynchronous work to a Tokio runtime handle.
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::KnowledgeBase`] if CLIPS rejects the UDF
    /// registration.
    pub async fn add_udf<F>(&self, name: impl Into<String>, return_types: Vec<Type>, min_args: u16, max_args: u16, arg_types: Vec<Vec<Type>>, callback: F) -> Result<(), CoCoError>
    where
        F: Fn(&mut UdfEnv, &mut UDFContext) -> ClipsValue + Send + 'static,
    {
        self.kb.add_udf(name, return_types, min_args, max_args, arg_types, callback).await?;
        Ok(())
    }
}

/// Event emitted on [`CoCo::subscribe`] whenever the schema or runtime state
/// changes.
///
/// Serializes as an internally tagged JSON object with `"type"` in kebab-case
/// (e.g., `"class-created"`, `"values-updated"`).
#[derive(Clone, Debug, Serialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum CoCoEvent {
    /// A new class definition was added.
    ClassCreated { class: CoCoClass },
    /// A new CLIPS rule was registered.
    RuleCreated { rule: CoCoRule },
    /// A new planning domain was registered.
    DomainCreated { domain: CoCoDomain },
    /// A new object instance was created.
    ObjectCreated { object: CoCoObject },
    /// An additional class was attached to an existing object.
    ClassAddedToObject { object_id: String, class_name: String },
    /// One or more static properties of an object were updated.
    PropertiesUpdated { object_id: String, properties: HashMap<String, CoCoValue> },
    /// One or more dynamic property values of an object were recorded.
    ValuesUpdated { object_id: String, values: HashMap<String, CoCoValue>, timestamp: Timestamp },
    /// A live planner instance changed state or updated its plan snapshot.
    PlannerUpdated { planner: PlannerSnapshot },
}

/// Top-level error type returned by [`CoCo`] operations.
#[derive(Debug)]
pub enum CoCoError {
    /// Failed to parse or decode a JSON payload.
    JsonParse(String),
    /// A supplied identifier, class list, or property value failed validation.
    InvalidValue(String),
    /// An error originated from the CLIPS [`KnowledgeBase`].
    KnowledgeBase(KnowledgeBaseError),
    /// An error originated from the [`planner`] subsystem.
    Planner(PlannerError),
    /// An error originated from the [`Database`] backend.
    Database(DatabaseError),
    /// An error originated while initializing or running a [`modules::CoCoModule`].
    Module(String),
    /// An error originated from the underlying I/O layer.
    Io(io::Error),
}

impl From<KnowledgeBaseError> for CoCoError {
    fn from(err: KnowledgeBaseError) -> Self {
        Self::KnowledgeBase(err)
    }
}

impl From<PlannerError> for CoCoError {
    fn from(err: PlannerError) -> Self {
        Self::Planner(err)
    }
}

impl From<DatabaseError> for CoCoError {
    fn from(err: DatabaseError) -> Self {
        Self::Database(err)
    }
}

impl From<io::Error> for CoCoError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

impl error::Error for CoCoError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::KnowledgeBase(err) => Some(err),
            Self::Planner(err) => Some(err),
            Self::Database(err) => Some(err),
            Self::Io(err) => Some(err),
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
            CoCoError::Planner(err) => write!(f, "Planner error: {err}"),
            CoCoError::Module(msg) => write!(f, "Module error: {msg}"),
            CoCoError::Database(err) => write!(f, "Database error: {err}"),
            CoCoError::Io(err) => write!(f, "I/O error: {err}"),
        }
    }
}
