//! Embedded CLIPS knowledge-base actor for [`crate::CoCo`].
//!
//! Because a CLIPS [`Environment`] is neither [`Send`] nor [`Sync`],
//! [`KnowledgeBase`] isolates it on a dedicated blocking Tokio thread spawned by
//! [`KnowledgeBase::new`]. Callers interact with the actor through cheap,
//! cloneable handles backed by an asynchronous command channel, while state
//! mutations triggered inside CLIPS are emitted on a separate
//! [`KnowledgeBaseEvent`] channel so the persistence layer and external
//! subscribers stay synchronized.
//!
//! # CLIPS Fact Mapping
//!
//! Each [`CoCoClass`] and its properties are compiled into CLIPS `deftemplate`
//! definitions:
//!
//! - **Class membership:** `(deftemplate <Class> (slot id (type SYMBOL)))`
//! - **Static property:** `(deftemplate <Class>_<prop> (slot id (type SYMBOL)) (slot|multislot value ...))`
//! - **Dynamic property:** `(deftemplate <Class>_<prop> (slot id (type SYMBOL)) (slot|multislot value ...) (slot time (type INTEGER)))`
//!
//! Timestamps on dynamic facts are stored as Unix epoch milliseconds. Scalar
//! [`CoCoValue::Null`] values map to the CLIPS symbol `nil`, array nulls map to
//! empty multifields, and booleans map to `TRUE` / `FALSE`. Asserting an object
//! or attaching a new class automatically asserts facts for every ancestor in
//! the resolved class hierarchy.
//!
//! # Automatic Rule Execution & Built-in `set-values` UDF
//!
//! Operations that modify facts or add rules ([`KnowledgeBase::create_rule`],
//! [`KnowledgeBase::create_object`], [`KnowledgeBase::add_class_to_object`],
//! [`KnowledgeBase::set_values`], and [`KnowledgeBase::set_values_from_json`])
//! run the CLIPS agenda to completion (`env.run(-1)`).
//!
//! A built-in `set-values` user-defined function is registered automatically so
//! rules can mutate properties while keeping Rust state and
//! [`KnowledgeBaseEvent`] notifications in sync:
//!
//! ```text
//! (set-values <object-id> [<timestamp-ms>] <prop1> <val1> [<prop2> <val2> ...])
//! ```
//!
//! ```clips
//! (defrule trigger-cooling
//!     (Sensor_temperature (id ?id) (value ?t&:(> ?t 28.0)))
//!     =>
//!     (set-values ?id cooling TRUE))
//! ```
//!
//! # Example
//!
//! ```no_run
//! use coco::{
//!     kb::{KnowledgeBase, KnowledgeBaseError},
//!     model::{CoCoClass, CoCoProperty, CoCoPropertyKind},
//! };
//! use std::collections::HashMap;
//!
//! async fn setup_kb() -> Result<(), KnowledgeBaseError> {
//!     let (kb, _events) = KnowledgeBase::new();
//!
//!     kb.create_class(CoCoClass {
//!         name: "Sensor".to_owned(),
//!         description: None,
//!         parents: None,
//!         static_properties: None,
//!         dynamic_properties: Some(HashMap::from([(
//!             "temperature".to_owned(),
//!             CoCoProperty {
//!                 description: None,
//!                 kind: CoCoPropertyKind::Float { default: None, min: None, max: None },
//!             },
//!         )])),
//!     })
//!     .await?;
//!
//!     Ok(())
//! }
//! ```

use crate::CoCoError;
use crate::model::{CoCoClass, CoCoObject, CoCoProperty, CoCoPropertyKind, CoCoRule, CoCoValue, TimedValue, object_from_json, resolve_hierarchy, values_from_json};
use clips::{ClipsError, ClipsValue, Env, Environment, Fact, FactBuilder, FactModifier, Multifield, MultifieldBuilder, Type, UDFContext, UdfEnv};
use jiff::Timestamp;
use serde_json::Value;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::fmt::Write;
use std::rc::Rc;
use tokio::sync::{mpsc, oneshot};
use tracing::{error, info};

type UdfCallback = Box<dyn Fn(&mut UdfEnv, &mut UDFContext) -> ClipsValue + Send + 'static>;

/// Internal mutable state owned exclusively by the CLIPS actor thread.
struct State {
    classes: HashMap<String, CoCoClass>,
    rules: HashMap<String, CoCoRule>,
    objects: HashMap<String, CoCoObject>,

    instance_facts: HashMap<String, HashMap<String, Fact>>,
    property_facts: HashMap<(String, String, String), Fact>,
    ephemeral_facts: HashMap<String, Fact>,

    event_tx: mpsc::UnboundedSender<KnowledgeBaseEvent>,
}

impl State {
    fn new(event_tx: mpsc::UnboundedSender<KnowledgeBaseEvent>) -> Self {
        Self {
            classes: HashMap::new(),
            rules: HashMap::new(),
            objects: HashMap::new(),

            instance_facts: HashMap::new(),
            property_facts: HashMap::new(),
            ephemeral_facts: HashMap::new(),

            event_tx,
        }
    }

    fn create_class(&mut self, env: &mut Environment, class: CoCoClass) -> Result<(), KnowledgeBaseError> {
        if class.name.trim().is_empty() || class.name.chars().any(char::is_whitespace) {
            return Err(KnowledgeBaseError::InvalidInput("Class 'name' cannot be empty or contain whitespace".to_owned()));
        }
        if self.classes.contains_key(&class.name) {
            return Err(KnowledgeBaseError::ClassAlreadyExists(class.name));
        }
        if let Some(parents) = &class.parents {
            for parent in parents {
                if parent == &class.name {
                    return Err(KnowledgeBaseError::InvalidInput(format!("Class '{}' cannot inherit from itself", class.name)));
                }
                if !self.classes.contains_key(parent) {
                    return Err(KnowledgeBaseError::ClassNotFound(parent.clone()));
                }
            }
        }

        env.build(class_deftemplate(&class))?;
        if let Some(static_props) = &class.static_properties {
            for (name, prop) in static_props {
                env.build(prop_deftemplate(&class, name, prop, true))?;
            }
        }
        if let Some(dynamic_props) = &class.dynamic_properties {
            for (name, prop) in dynamic_props {
                env.build(prop_deftemplate(&class, name, prop, false))?;
            }
        }
        self.classes.insert(class.name.clone(), class);
        Ok(())
    }

    fn create_rule(&mut self, env: &mut Environment, rule: CoCoRule) -> Result<(), KnowledgeBaseError> {
        if self.rules.contains_key(&rule.name) {
            return Err(KnowledgeBaseError::RuleAlreadyExists(rule.name));
        }
        env.build(&rule.content)?;
        self.rules.insert(rule.name.clone(), rule);
        Ok(())
    }

    fn create_object(&mut self, env: &mut Environment, mut object: CoCoObject) -> Result<CoCoObject, KnowledgeBaseError> {
        let id = object.id.as_deref().filter(|s| !s.is_empty()).ok_or_else(|| KnowledgeBaseError::InvalidInput("Object must have a non-empty id".to_owned()))?.to_owned();

        if self.objects.contains_key(&id) {
            return Err(KnowledgeBaseError::ObjectAlreadyExists(id));
        }
        if object.classes.is_empty() {
            return Err(KnowledgeBaseError::InvalidInput("Object must belong to at least one class".to_owned()));
        }

        let now = Timestamp::now();
        for class in resolve_hierarchy(&object.classes, &self.classes).map_err(|e| KnowledgeBaseError::InvalidInput(e.to_string()))? {
            assert_class_facts(env, &mut self.instance_facts, &mut self.property_facts, class, &id, &mut object, now)?;
        }
        self.objects.insert(id, object.clone());
        Ok(object)
    }

    fn object_has_any_class(&self, object_id: &str, classes: &[String]) -> Result<bool, KnowledgeBaseError> {
        if !self.objects.contains_key(object_id) {
            return Err(KnowledgeBaseError::ObjectNotFound(object_id.to_owned()));
        }
        Ok(classes.iter().any(|c| self.instance_facts.get(c).is_some_and(|m| m.contains_key(object_id))))
    }

    fn add_class_to_object(&mut self, env: &mut Environment, object_id: &str, class_name: &str) -> Result<(), KnowledgeBaseError> {
        let object = self.objects.get_mut(object_id).ok_or_else(|| KnowledgeBaseError::ObjectNotFound(object_id.to_owned()))?;
        if object.classes.contains(class_name) {
            return Err(KnowledgeBaseError::InvalidInput(format!("Object '{object_id}' already belongs to class '{class_name}'")));
        }
        if !self.classes.contains_key(class_name) {
            return Err(KnowledgeBaseError::ClassNotFound(class_name.to_owned()));
        }

        let now = Timestamp::now();
        for class in resolve_hierarchy(&HashSet::from([class_name.to_string()]), &self.classes).map_err(|e| KnowledgeBaseError::InvalidInput(e.to_string()))? {
            assert_class_facts(env, &mut self.instance_facts, &mut self.property_facts, class, object_id, object, now)?;
        }
        object.classes.insert(class_name.to_string());
        let _ = self.event_tx.send(KnowledgeBaseEvent::AddedClass(object_id.to_string(), class_name.to_string()));
        Ok(())
    }

    fn set_values<E: Env>(&mut self, env: &mut E, object_id: &str, properties: &HashMap<String, CoCoValue>, timestamp: Option<Timestamp>) -> Result<(), KnowledgeBaseError> {
        let object = self.objects.get_mut(object_id).ok_or_else(|| KnowledgeBaseError::ObjectNotFound(object_id.to_owned()))?;

        let now = timestamp.unwrap_or_else(Timestamp::now);
        let mut props = HashMap::new();
        let mut vals = HashMap::new();

        for class in resolve_hierarchy(&object.classes, &self.classes).map_err(|e| KnowledgeBaseError::InvalidInput(e.to_string()))? {
            if let Some(static_props) = &class.static_properties {
                for (prop_name, prop) in static_props {
                    if let Some(value) = properties.get(prop_name) {
                        let key = (class.name.clone(), object_id.to_owned(), prop_name.clone());
                        let fact = self.property_facts.get(&key).ok_or_else(|| KnowledgeBaseError::InvalidInput(format!("Fact for property '{prop_name}' of object '{object_id}' not found")))?;
                        let mut modifier = env.fact_modifier(fact)?;
                        modifier = set_prop(modifier, &prop.kind, value, None)?;
                        let fact = modifier.modify()?;
                        object.properties.get_or_insert_with(HashMap::new).insert(prop_name.clone(), value.clone());
                        props.insert(prop_name.clone(), value.clone());
                        self.property_facts.insert(key, fact);
                    }
                }
            }
            if let Some(dynamic_props) = &class.dynamic_properties {
                for (prop_name, prop) in dynamic_props {
                    if let Some(value) = properties.get(prop_name) {
                        let key = (class.name.clone(), object_id.to_owned(), prop_name.clone());
                        let fact = self.property_facts.get(&key).ok_or_else(|| KnowledgeBaseError::InvalidInput(format!("Fact for property '{prop_name}' of object '{object_id}' not found")))?;
                        let mut modifier = env.fact_modifier(fact)?;
                        modifier = set_prop(modifier, &prop.kind, value, Some(now))?;
                        let fact = modifier.modify()?;
                        object.values.get_or_insert_with(HashMap::new).insert(prop_name.clone(), TimedValue { value: value.clone(), timestamp: now });
                        vals.insert(prop_name.clone(), value.clone());
                        self.property_facts.insert(key, fact);
                    }
                }
            }
        }

        if !props.is_empty() {
            let _ = self.event_tx.send(KnowledgeBaseEvent::UpdatedProperties(object_id.to_string(), props));
        }
        if !vals.is_empty() {
            let _ = self.event_tx.send(KnowledgeBaseEvent::UpdatedValues(object_id.to_string(), vals, now));
        }

        Ok(())
    }

    fn set_values_from_json(&mut self, env: &mut Environment, object_id: &str, raw: &Value, timestamp: Option<Timestamp>) -> Result<(), CoCoError> {
        let object = self.objects.get(object_id).ok_or_else(|| KnowledgeBaseError::ObjectNotFound(object_id.to_owned()))?;
        let properties = values_from_json(raw, &object.classes, &self.classes)?;
        self.set_values(env, object_id, &properties, timestamp)?;
        Ok(())
    }

    fn resolve_clips_values(&self, object_id: &str, raw: &HashMap<String, ClipsValue>) -> Result<HashMap<String, CoCoValue>, KnowledgeBaseError> {
        let object = self.objects.get(object_id).ok_or_else(|| KnowledgeBaseError::ObjectNotFound(object_id.to_owned()))?;

        let mut out = HashMap::with_capacity(raw.len());
        for class in resolve_hierarchy(&object.classes, &self.classes).map_err(|e| KnowledgeBaseError::InvalidInput(e.to_string()))? {
            for props in [&class.static_properties, &class.dynamic_properties].into_iter().flatten() {
                for (prop_name, prop) in props {
                    if let Some(clips_val) = raw.get(prop_name) {
                        out.insert(prop_name.clone(), clips_to_coco(&prop.kind, clips_val)?);
                    }
                }
            }
        }
        Ok(out)
    }

    fn get_objects_by_classes(&self, class_names: &[String]) -> Result<Vec<CoCoObject>, KnowledgeBaseError> {
        let mut ids = HashSet::new();
        for class_name in class_names {
            if !self.classes.contains_key(class_name) {
                return Err(KnowledgeBaseError::ClassNotFound(class_name.clone()));
            }
            if let Some(class_instances) = self.instance_facts.get(class_name) {
                ids.extend(class_instances.keys().map(String::as_str));
            }
        }
        Ok(ids.into_iter().filter_map(|id| self.objects.get(id).cloned()).collect())
    }

    fn upsert_ephemeral_fact(&mut self, env: &mut Environment, key: String, template: &str, slots: &HashMap<String, ClipsValue>) -> Result<(), KnowledgeBaseError> {
        let fact = if let Some(existing) = self.ephemeral_facts.get(&key) {
            let modifier = set_clips_slots(env.fact_modifier(existing)?, slots)?;
            modifier.modify()?
        } else {
            let builder = set_clips_slots(env.fact_builder(template)?, slots)?;
            builder.assert()?
        };
        self.ephemeral_facts.insert(key, fact);
        Ok(())
    }

    fn retract_ephemeral_fact(&mut self, env: &mut Environment, key: &str) -> bool {
        if let Some(fact) = self.ephemeral_facts.remove(key) {
            let _ = env.retract_fact(fact);
            true
        } else {
            false
        }
    }

    fn retract_ephemeral_facts_with_prefix(&mut self, env: &mut Environment, prefix: &str) -> usize {
        let keys: Vec<String> = self.ephemeral_facts.keys().filter(|k| k.starts_with(prefix)).cloned().collect();
        let mut count = 0;
        for key in keys {
            if let Some(fact) = self.ephemeral_facts.remove(&key) {
                let _ = env.retract_fact(fact);
                count += 1;
            }
        }
        count
    }
}

/// Asynchronous handle to the embedded CLIPS knowledge-base actor.
///
/// Cloning `KnowledgeBase` duplicates the underlying command sender without
/// duplicating the CLIPS environment. When all handles are dropped, the actor
/// thread exits cleanly.
#[derive(Clone)]
pub struct KnowledgeBase {
    command_tx: mpsc::UnboundedSender<KnowledgeBaseCommand>,
}

impl KnowledgeBase {
    /// Spawns a new CLIPS knowledge-base actor on Tokio's blocking thread pool.
    ///
    /// Returns the [`KnowledgeBase`] handle together with an unbounded receiver
    /// of [`KnowledgeBaseEvent`]s emitted whenever classes, properties, or
    /// dynamic values are updated (including mutations initiated by CLIPS rules
    /// via the built-in `set-values` UDF).
    ///
    /// # Panics
    ///
    /// Panics if called outside an active Tokio runtime, or if initializing the
    /// CLIPS [`Environment`] or registering the built-in `set-values` UDF fails.
    pub fn new() -> (Self, mpsc::UnboundedReceiver<KnowledgeBaseEvent>) {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (event_tx, event_rx) = mpsc::unbounded_channel();

        info!("Starting CLIPS knowledge base");
        tokio::task::spawn_blocking(move || {
            let mut env = Environment::new().expect("Failed to create CLIPS environment");
            let state = Rc::new(RefCell::new(State::new(event_tx)));

            let udf_state = Rc::clone(&state);
            env.add_udf("set-values", vec![Type::VOID], 3, u16::MAX, vec![vec![Type::SYMBOL], vec![Type::SYMBOL, Type::INTEGER]], move |env, ctx| {
                let object_id = match ctx.get_next_argument(Type::SYMBOL) {
                    Some(ClipsValue::Symbol(s)) => s,
                    _ => {
                        error!("Expected symbol for object ID argument in set-values UDF");
                        ctx.throw_error();
                        return ClipsValue::Void();
                    }
                };

                let (timestamp, mut first_prop) = match ctx.get_next_argument(Type::INTEGER | Type::SYMBOL) {
                    Some(ClipsValue::Integer(i)) => match Timestamp::from_millisecond(i) {
                        Ok(ts) => (ts, None),
                        Err(e) => {
                            error!("Invalid timestamp ({i}) in set-values UDF: {e}");
                            ctx.throw_error();
                            return ClipsValue::Void();
                        }
                    },
                    Some(ClipsValue::Symbol(prop)) => (Timestamp::now(), Some(prop)),
                    _ => {
                        error!("Expected integer (timestamp) or symbol (property name) in set-values UDF");
                        ctx.throw_error();
                        return ClipsValue::Void();
                    }
                };

                let mut raw_props: HashMap<String, ClipsValue> = HashMap::new();
                loop {
                    let prop_name = match first_prop.take() {
                        Some(p) => p,
                        None => {
                            if !ctx.has_next_argument() {
                                break;
                            }
                            match ctx.get_next_argument(Type::SYMBOL) {
                                Some(ClipsValue::Symbol(s)) => s,
                                _ => {
                                    error!("Expected symbol for property name in set-values UDF");
                                    ctx.throw_error();
                                    return ClipsValue::Void();
                                }
                            }
                        }
                    };

                    let Some(val) = ctx.get_next_argument(Type::BOOLEAN | Type::INTEGER | Type::FLOAT | Type::STRING | Type::SYMBOL | Type::MULTIFIELD) else {
                        error!("Missing value for property '{prop_name}' in set-values UDF");
                        ctx.throw_error();
                        return ClipsValue::Void();
                    };

                    raw_props.insert(prop_name, val);
                }

                if raw_props.is_empty() {
                    error!("No property/value pairs provided in set-values UDF");
                    ctx.throw_error();
                    return ClipsValue::Void();
                }

                let mut state = udf_state.borrow_mut();
                let properties = match state.resolve_clips_values(&object_id, &raw_props) {
                    Ok(p) => p,
                    Err(e) => {
                        error!("Failed to convert values for '{object_id}' in set-values UDF: {e:?}");
                        ctx.throw_error();
                        return ClipsValue::Void();
                    }
                };

                if let Err(e) = state.set_values(env, &object_id, &properties, Some(timestamp)) {
                    error!("Failed to set values for '{object_id}' in set-values UDF: {e:?}");
                    ctx.throw_error();
                }

                ClipsValue::Void()
            })
            .expect("Failed to register set-values UDF");

            while let Some(cmd) = rx.blocking_recv() {
                match cmd {
                    KnowledgeBaseCommand::CreateClass(class, reply) => {
                        let _ = reply.send(state.borrow_mut().create_class(&mut env, class));
                    }
                    KnowledgeBaseCommand::GetClasses(reply) => {
                        let _ = reply.send(state.borrow().classes.values().cloned().collect());
                    }
                    KnowledgeBaseCommand::GetClass(name, reply) => {
                        let _ = reply.send(state.borrow().classes.get(&name).ok_or(KnowledgeBaseError::ClassNotFound(name)).cloned());
                    }
                    KnowledgeBaseCommand::CreateRule(rule, reply) => {
                        let res = state.borrow_mut().create_rule(&mut env, rule);
                        if res.is_ok() {
                            let _ = env.run(-1);
                        }
                        let _ = reply.send(res);
                    }
                    KnowledgeBaseCommand::GetRules(reply) => {
                        let _ = reply.send(state.borrow().rules.values().cloned().collect());
                    }
                    KnowledgeBaseCommand::GetRule(name, reply) => {
                        let _ = reply.send(state.borrow().rules.get(&name).ok_or(KnowledgeBaseError::RuleNotFound(name)).cloned());
                    }
                    KnowledgeBaseCommand::ParseObject(raw, reply) => {
                        let _ = reply.send(object_from_json(&raw, &state.borrow().classes));
                    }
                    KnowledgeBaseCommand::CreateObject(object, reply) => {
                        let res = state.borrow_mut().create_object(&mut env, object);
                        if res.is_ok() {
                            let _ = env.run(-1);
                        }
                        let _ = reply.send(res);
                    }
                    KnowledgeBaseCommand::GetObjects(reply) => {
                        let _ = reply.send(state.borrow().objects.values().cloned().collect());
                    }
                    KnowledgeBaseCommand::GetObject(id, reply) => {
                        let _ = reply.send(state.borrow().objects.get(&id).ok_or(KnowledgeBaseError::ObjectNotFound(id)).cloned());
                    }
                    KnowledgeBaseCommand::GetObjectsByClasses(class_names, reply) => {
                        let _ = reply.send(state.borrow().get_objects_by_classes(&class_names));
                    }
                    KnowledgeBaseCommand::ObjectHasAnyClass(object_id, classes, reply) => {
                        let _ = reply.send(state.borrow().object_has_any_class(&object_id, &classes));
                    }
                    KnowledgeBaseCommand::AddClassToObject(object_id, class_name, reply) => {
                        let res = state.borrow_mut().add_class_to_object(&mut env, &object_id, &class_name);
                        if res.is_ok() {
                            let _ = env.run(-1);
                        }
                        let _ = reply.send(res);
                    }
                    KnowledgeBaseCommand::SetValues(object_id, properties, timestamp, reply) => {
                        let res = state.borrow_mut().set_values(&mut env, &object_id, &properties, timestamp);
                        if res.is_ok() {
                            let _ = env.run(-1);
                        }
                        let _ = reply.send(res);
                    }
                    KnowledgeBaseCommand::SetValuesFromJson(object_id, raw, timestamp, reply) => {
                        let res = state.borrow_mut().set_values_from_json(&mut env, &object_id, &raw, timestamp);
                        if res.is_ok() {
                            let _ = env.run(-1);
                        }
                        let _ = reply.send(res);
                    }
                    KnowledgeBaseCommand::BuildConstruct(construct, reply) => {
                        let res = env.build(&construct).map_err(KnowledgeBaseError::from);
                        if res.is_ok() {
                            let _ = env.run(-1);
                        }
                        let _ = reply.send(res);
                    }
                    KnowledgeBaseCommand::UpsertEphemeralFact { key, template, slots, reply } => {
                        let res = state.borrow_mut().upsert_ephemeral_fact(&mut env, key, &template, &slots);
                        if res.is_ok() {
                            let _ = env.run(-1);
                        }
                        let _ = reply.send(res);
                    }
                    KnowledgeBaseCommand::RetractEphemeralFact { key, reply } => {
                        let removed = state.borrow_mut().retract_ephemeral_fact(&mut env, &key);
                        if removed {
                            let _ = env.run(-1);
                        }
                        let _ = reply.send(removed);
                    }
                    KnowledgeBaseCommand::RetractEphemeralFactsWithPrefix { prefix, reply } => {
                        let removed = state.borrow_mut().retract_ephemeral_facts_with_prefix(&mut env, &prefix);
                        if removed > 0 {
                            let _ = env.run(-1);
                        }
                        let _ = reply.send(removed);
                    }
                    KnowledgeBaseCommand::PulseEphemeralFact { template, slots, reply } => {
                        let _ = reply.send(pulse_ephemeral_fact(&mut env, &template, &slots));
                    }
                    KnowledgeBaseCommand::AddUdf { name, return_types, min_args, max_args, arg_types, callback, reply } => {
                        let res = env.add_udf(&name, return_types, min_args, max_args, arg_types, move |env, ctx| callback(env, ctx)).map_err(KnowledgeBaseError::from);
                        let _ = reply.send(res);
                    }
                }
            }
        });

        (Self { command_tx: tx }, event_rx)
    }

    async fn ask<T>(&self, make_cmd: impl FnOnce(oneshot::Sender<T>) -> KnowledgeBaseCommand) -> Result<T, KnowledgeBaseError> {
        let (tx, rx) = oneshot::channel();
        self.command_tx.send(make_cmd(tx)).map_err(|_| KnowledgeBaseError::ChannelClosed)?;
        rx.await.map_err(|_| KnowledgeBaseError::ChannelClosed)
    }

    async fn ask_result<T>(&self, make_cmd: impl FnOnce(oneshot::Sender<Result<T, KnowledgeBaseError>>) -> KnowledgeBaseCommand) -> Result<T, KnowledgeBaseError> {
        self.ask(make_cmd).await?
    }

    /// Registers a [`CoCoClass`] and builds its CLIPS `deftemplate` definitions
    /// for the class itself and all declared static and dynamic properties.
    ///
    /// # Errors
    ///
    /// Returns [`KnowledgeBaseError::ClassAlreadyExists`] if a class with the
    /// same name is already defined, [`KnowledgeBaseError::ClassNotFound`] if any parent class is unknown,
    /// or [`KnowledgeBaseError::InvalidInput`] if the class name is empty or contains whitespace, or if a class inherits from itself.
    pub async fn create_class(&self, class: CoCoClass) -> Result<(), KnowledgeBaseError> {
        self.ask_result(|reply| KnowledgeBaseCommand::CreateClass(class, reply)).await
    }

    /// Returns all [`CoCoClass`] definitions currently loaded in the knowledge base.
    pub async fn get_classes(&self) -> Result<Vec<CoCoClass>, KnowledgeBaseError> {
        self.ask(KnowledgeBaseCommand::GetClasses).await
    }

    /// Retrieves a single [`CoCoClass`] by `name`.
    ///
    /// # Errors
    ///
    /// Returns [`KnowledgeBaseError::ClassNotFound`] if `name` is unknown.
    pub async fn get_class(&self, name: String) -> Result<CoCoClass, KnowledgeBaseError> {
        self.ask_result(|reply| KnowledgeBaseCommand::GetClass(name, reply)).await
    }

    /// Compiles a CLIPS [`CoCoRule`] into the environment and runs the agenda
    /// to completion.
    ///
    /// # Errors
    ///
    /// Returns [`KnowledgeBaseError::RuleAlreadyExists`] if a rule with the
    /// same name is already registered, or [`KnowledgeBaseError::ClipsError`]
    /// if CLIPS fails to parse or compile `rule.content`.
    pub async fn create_rule(&self, rule: CoCoRule) -> Result<(), KnowledgeBaseError> {
        self.ask_result(|reply| KnowledgeBaseCommand::CreateRule(rule, reply)).await
    }

    /// Returns all [`CoCoRule`] definitions currently loaded in the knowledge base.
    pub async fn get_rules(&self) -> Result<Vec<CoCoRule>, KnowledgeBaseError> {
        self.ask(KnowledgeBaseCommand::GetRules).await
    }

    /// Retrieves a single [`CoCoRule`] by `name`.
    ///
    /// # Errors
    ///
    /// Returns [`KnowledgeBaseError::RuleNotFound`] if `name` is unknown.
    pub async fn get_rule(&self, name: String) -> Result<CoCoRule, KnowledgeBaseError> {
        self.ask_result(|reply| KnowledgeBaseCommand::GetRule(name, reply)).await
    }

    /// Parses and validates a raw JSON object payload against the classes
    /// currently registered in the knowledge base without asserting any facts.
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::JsonParse`] or [`CoCoError::InvalidValue`] if the
    /// payload is malformed or violates the class schema, or
    /// [`CoCoError::KnowledgeBase`] if the actor channel is closed.
    pub async fn parse_object(&self, raw: Value) -> Result<CoCoObject, CoCoError> {
        self.ask(|reply| KnowledgeBaseCommand::ParseObject(raw, reply)).await?
    }

    /// Asserts facts for `object` (and all ancestor classes in its hierarchy),
    /// fills any missing properties with their configured defaults, runs the
    /// CLIPS agenda, and returns the materialized [`CoCoObject`].
    ///
    /// # Errors
    ///
    /// Returns [`KnowledgeBaseError::InvalidInput`] if `object.id` is missing
    /// or empty, `object.classes` is empty, or an unknown class is referenced;
    /// [`KnowledgeBaseError::ObjectAlreadyExists`] if the ID is already in use;
    /// or [`KnowledgeBaseError::ClipsError`] if asserting facts fails.
    pub async fn create_object(&self, object: CoCoObject) -> Result<CoCoObject, KnowledgeBaseError> {
        self.ask_result(|reply| KnowledgeBaseCommand::CreateObject(object, reply)).await
    }

    /// Returns all [`CoCoObject`] instances currently tracked by the knowledge base.
    pub async fn get_objects(&self) -> Result<Vec<CoCoObject>, KnowledgeBaseError> {
        self.ask(KnowledgeBaseCommand::GetObjects).await
    }

    /// Retrieves a single [`CoCoObject`] by `id`.
    ///
    /// # Errors
    ///
    /// Returns [`KnowledgeBaseError::ObjectNotFound`] if `id` does not exist.
    pub async fn get_object(&self, id: String) -> Result<CoCoObject, KnowledgeBaseError> {
        self.ask_result(|reply| KnowledgeBaseCommand::GetObject(id, reply)).await
    }

    /// Returns all objects belonging to at least one class in `class_names`
    /// (including objects inheriting from those classes).
    ///
    /// # Errors
    ///
    /// Returns [`KnowledgeBaseError::ClassNotFound`] if any entry in
    /// `class_names` is not defined.
    pub async fn get_objects_by_classes(&self, class_names: Vec<String>) -> Result<Vec<CoCoObject>, KnowledgeBaseError> {
        self.ask_result(|reply| KnowledgeBaseCommand::GetObjectsByClasses(class_names, reply)).await
    }

    /// Checks whether `object_id` is an instance of at least one class in
    /// `classes` (taking class inheritance into account).
    ///
    /// # Errors
    ///
    /// Returns [`KnowledgeBaseError::ObjectNotFound`] if `object_id` does not
    /// exist.
    pub async fn object_has_any_class(&self, object_id: String, classes: Vec<String>) -> Result<bool, KnowledgeBaseError> {
        self.ask_result(|reply| KnowledgeBaseCommand::ObjectHasAnyClass(object_id, classes, reply)).await
    }

    /// Dynamically attaches `class_name` (and any missing ancestor classes) to
    /// `object_id`, emits [`KnowledgeBaseEvent::AddedClass`], and runs the
    /// CLIPS agenda.
    ///
    /// # Errors
    ///
    /// Returns [`KnowledgeBaseError::ObjectNotFound`] if `object_id` does not
    /// exist, [`KnowledgeBaseError::ClassNotFound`] if `class_name` is unknown,
    /// or [`KnowledgeBaseError::InvalidInput`] if the object already directly
    /// belongs to `class_name`.
    pub async fn add_class_to_object(&self, object_id: String, class_name: String) -> Result<(), KnowledgeBaseError> {
        self.ask_result(|reply| KnowledgeBaseCommand::AddClassToObject(object_id, class_name, reply)).await
    }

    /// Updates static properties and/or dynamic values on `object_id`, emits
    /// [`KnowledgeBaseEvent::UpdatedProperties`] and/or
    /// [`KnowledgeBaseEvent::UpdatedValues`], and runs the CLIPS agenda.
    ///
    /// When `timestamp` is `None`, [`Timestamp::now`] is used for dynamic
    /// values.
    ///
    /// # Errors
    ///
    /// Returns [`KnowledgeBaseError::ObjectNotFound`] if `object_id` does not
    /// exist, [`KnowledgeBaseError::InvalidInput`] on a property/value type
    /// mismatch, or [`KnowledgeBaseError::ClipsError`] if modifying a CLIPS
    /// fact fails.
    pub async fn set_values(&self, object_id: String, properties: HashMap<String, CoCoValue>, timestamp: Option<Timestamp>) -> Result<(), KnowledgeBaseError> {
        self.ask_result(|reply| KnowledgeBaseCommand::SetValues(object_id, properties, timestamp, reply)).await
    }

    /// Parses a JSON object of property updates against `object_id`'s class
    /// hierarchy, applies them via [`KnowledgeBase::set_values`], and runs the
    /// CLIPS agenda.
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::JsonParse`] or [`CoCoError::InvalidValue`] if the
    /// JSON payload is invalid for the object's schema, or
    /// [`CoCoError::KnowledgeBase`] if the object does not exist or CLIPS
    /// rejects the update.
    pub async fn set_values_from_json(&self, object_id: String, raw: Value, timestamp: Option<Timestamp>) -> Result<(), CoCoError> {
        self.ask(|reply| KnowledgeBaseCommand::SetValuesFromJson(object_id, raw, timestamp, reply)).await?
    }

    /// Compiles a raw CLIPS construct (such as a `deftemplate`, `deffunction`,
    /// or internal rule) directly into the environment without persisting it,
    /// then runs the agenda to completion.
    ///
    /// Intended for [`crate::modules::CoCoModule::setup`] to declare
    /// module-owned templates before persisted rules are loaded.
    ///
    /// # Errors
    ///
    /// Returns [`KnowledgeBaseError::ClipsError`] if CLIPS rejects `construct`.
    pub async fn build_construct(&self, construct: impl Into<String>) -> Result<(), KnowledgeBaseError> {
        self.ask_result(|reply| KnowledgeBaseCommand::BuildConstruct(construct.into(), reply)).await
    }

    /// Asserts or updates an in-memory, non-persisted fact identified by `key`
    /// using `template` and `slots`, then runs the CLIPS agenda to completion.
    ///
    /// If an ephemeral fact is already registered under `key`, it is modified
    /// in place; otherwise a new fact is asserted and stored under `key` for
    /// subsequent updates or retraction via [`KnowledgeBase::retract_ephemeral_fact`]
    /// and [`KnowledgeBase::retract_ephemeral_facts_with_prefix`].
    ///
    /// Supported slot values are [`ClipsValue::Integer`], [`ClipsValue::Float`],
    /// [`ClipsValue::String`], [`ClipsValue::Symbol`], and flat
    /// [`ClipsValue::Multifield`]s containing those scalar variants. Ephemeral
    /// facts are never written to the database and do not emit
    /// [`KnowledgeBaseEvent`]s.
    ///
    /// # Errors
    ///
    /// Returns [`KnowledgeBaseError::InvalidInput`] if a slot (or multifield
    /// element) contains an unsupported [`ClipsValue`] variant,
    /// [`KnowledgeBaseError::ClipsError`] if building or modifying the fact
    /// fails (for example, unknown template or slot), or
    /// [`KnowledgeBaseError::ChannelClosed`] if the background CLIPS actor has
    /// stopped.
    pub async fn upsert_ephemeral_fact(&self, key: impl Into<String>, template: impl Into<String>, slots: HashMap<String, ClipsValue>) -> Result<(), KnowledgeBaseError> {
        self.ask_result(|reply| KnowledgeBaseCommand::UpsertEphemeralFact { key: key.into(), template: template.into(), slots, reply }).await
    }

    /// Retracts the in-memory ephemeral fact previously registered under `key`,
    /// if present, and returns whether a fact was removed.
    ///
    /// When a fact matching `key` exists, it is removed from the internal
    /// ephemeral registry, retracted from CLIPS working memory, and the agenda
    /// is run to completion (`env.run(-1)`). If no fact is registered under
    /// `key`, this method is a no-op, skips running the agenda, and returns
    /// `Ok(false)`.
    ///
    /// Retracting ephemeral facts does not modify persisted database state and
    /// does not emit [`KnowledgeBaseEvent`]s.
    ///
    /// # Errors
    ///
    /// Returns [`KnowledgeBaseError::ChannelClosed`] if the background CLIPS
    /// actor has stopped.
    pub async fn retract_ephemeral_fact(&self, key: impl Into<String>) -> Result<bool, KnowledgeBaseError> {
        self.ask(|reply| KnowledgeBaseCommand::RetractEphemeralFact { key: key.into(), reply }).await
    }

    /// Retracts all in-memory ephemeral facts whose keys start with `prefix`,
    /// returning the number of removed facts.
    ///
    /// Intended for modules that namespace related ephemeral facts under a
    /// shared key prefix (for example, `"planner-task:<name>:"`) and need to
    /// clean them up atomically in a single actor turn. If at least one fact
    /// is retracted, the CLIPS agenda is run once to completion (`env.run(-1)`)
    /// after all matching facts have been removed; if no keys match, the agenda
    /// is not run and `Ok(0)` is returned.
    ///
    /// Retracting ephemeral facts does not modify persisted database state and
    /// does not emit [`KnowledgeBaseEvent`]s.
    ///
    /// # Errors
    ///
    /// Returns [`KnowledgeBaseError::ChannelClosed`] if the background CLIPS
    /// actor has stopped.
    pub async fn retract_ephemeral_facts_with_prefix(&self, prefix: impl Into<String>) -> Result<usize, KnowledgeBaseError> {
        self.ask(|reply| KnowledgeBaseCommand::RetractEphemeralFactsWithPrefix { prefix: prefix.into(), reply }).await
    }

    /// Asserts a transient, non-persisted fact using `template` and `slots`,
    /// runs the CLIPS agenda to completion, and immediately retracts the fact.
    ///
    /// Useful for one-shot events (such as expired timers or per-tick task
    /// requests) that should trigger matching rules once without remaining in
    /// working memory or colliding with CLIPS refraction on subsequent firings.
    ///
    /// Supported slot values are [`ClipsValue::Integer`], [`ClipsValue::Float`],
    /// [`ClipsValue::String`], [`ClipsValue::Symbol`], and flat
    /// [`ClipsValue::Multifield`]s containing those scalar variants. Transient
    /// facts are never written to the database and do not emit
    /// [`KnowledgeBaseEvent`]s.
    ///
    /// # Errors
    ///
    /// Returns [`KnowledgeBaseError::InvalidInput`] if a slot (or multifield
    /// element) contains an unsupported [`ClipsValue`] variant,
    /// [`KnowledgeBaseError::ClipsError`] if asserting the fact fails, or
    /// [`KnowledgeBaseError::ChannelClosed`] if the background CLIPS actor has
    /// stopped.
    pub async fn pulse_ephemeral_fact(&self, template: impl Into<String>, slots: HashMap<String, ClipsValue>) -> Result<(), KnowledgeBaseError> {
        self.ask_result(|reply| KnowledgeBaseCommand::PulseEphemeralFact { template: template.into(), slots, reply }).await
    }

    /// Registers a custom CLIPS user-defined function (UDF) on the actor's
    /// [`Environment`].
    ///
    /// The `callback` runs synchronously on the CLIPS actor thread whenever a
    /// rule invokes `name`; avoid blocking operations inside it and offload
    /// async I/O to a captured Tokio runtime handle.
    ///
    /// # Errors
    ///
    /// Returns [`KnowledgeBaseError::ClipsError`] if CLIPS rejects the UDF
    /// signature or name.
    pub async fn add_udf<F>(&self, name: impl Into<String>, return_types: Vec<Type>, min_args: u16, max_args: u16, arg_types: Vec<Vec<Type>>, callback: F) -> Result<(), KnowledgeBaseError>
    where
        F: Fn(&mut UdfEnv, &mut UDFContext) -> ClipsValue + Send + 'static,
    {
        self.ask_result(|reply| KnowledgeBaseCommand::AddUdf {
            name: name.into(),
            return_types,
            min_args,
            max_args,
            arg_types,
            callback: Box::new(callback),
            reply,
        })
        .await
    }
}

/// Asserts the instance fact and all static/dynamic property facts for `class`
/// on `object_id` if not already asserted, populating default values on `object`.
fn assert_class_facts(env: &mut impl Env, instance_facts: &mut HashMap<String, HashMap<String, Fact>>, property_facts: &mut HashMap<(String, String, String), Fact>, class: &CoCoClass, object_id: &str, object: &mut CoCoObject, now: Timestamp) -> Result<(), KnowledgeBaseError> {
    if instance_facts.get(&class.name).is_some_and(|m| m.contains_key(object_id)) {
        return Ok(());
    }

    let fact = env.fact_builder(&class.name)?.put_symbol("id", object_id)?.assert()?;
    instance_facts.entry(class.name.clone()).or_default().insert(object_id.to_owned(), fact);

    if let Some(sp) = &class.static_properties {
        for (prop_name, prop) in sp {
            let mut fb = env.fact_builder(format!("{}_{prop_name}", class.name))?.put_symbol("id", object_id)?;
            if let Some(v) = object.properties.as_ref().and_then(|m| m.get(prop_name)) {
                fb = set_prop(fb, &prop.kind, v, None)?;
            } else {
                object.properties.get_or_insert_with(HashMap::new).insert(prop_name.clone(), prop.kind.default_value());
            }
            let fact = fb.assert()?;
            property_facts.insert((class.name.clone(), object_id.to_owned(), prop_name.clone()), fact);
        }
    }

    if let Some(dp) = &class.dynamic_properties {
        for (prop_name, prop) in dp {
            let mut fb = env.fact_builder(format!("{}_{prop_name}", class.name))?.put_symbol("id", object_id)?;
            fb = match object.values.as_ref().and_then(|m| m.get(prop_name)) {
                Some(tv) => set_prop(fb, &prop.kind, &tv.value, Some(tv.timestamp))?,
                None => {
                    object.values.get_or_insert_with(HashMap::new).insert(prop_name.clone(), TimedValue { value: prop.kind.default_value(), timestamp: now });
                    fb.put_int("time", now.as_millisecond())?
                }
            };
            let fact = fb.assert()?;
            property_facts.insert((class.name.clone(), object_id.to_owned(), prop_name.clone()), fact);
        }
    }

    Ok(())
}

/// Generates the CLIPS `deftemplate` string for a class membership fact.
fn class_deftemplate(class: &CoCoClass) -> String {
    format!("(deftemplate {} (slot id (type SYMBOL)))", class.name)
}

/// Generates the CLIPS `deftemplate` string for a static or dynamic property fact.
fn prop_deftemplate(class: &CoCoClass, name: &str, property: &CoCoProperty, is_static: bool) -> String {
    let mut def = format!("(deftemplate {}_{} (slot id (type SYMBOL))", class.name, name);

    match &property.kind {
        CoCoPropertyKind::Bool { default, .. } => {
            def.push_str(" (slot value (type SYMBOL) (allowed-symbols TRUE FALSE nil)");
            let def_val = match default {
                Some(true) => "TRUE",
                Some(false) => "FALSE",
                None => "nil",
            };
            write!(def, " (default {})", def_val).unwrap();
        }
        CoCoPropertyKind::Int { default, min, max, .. } => {
            def.push_str(" (slot value (type INTEGER SYMBOL) (allowed-symbols nil)");
            match default {
                Some(v) => write!(def, " (default {})", v).unwrap(),
                None => def.push_str(" (default nil)"),
            }
            write_int_range(&mut def, *min, *max);
        }
        CoCoPropertyKind::Float { default, min, max, .. } => {
            def.push_str(" (slot value (type FLOAT SYMBOL) (allowed-symbols nil)");
            match default {
                Some(v) => write!(def, " (default {})", fmt_float(*v)).unwrap(),
                None => def.push_str(" (default nil)"),
            }
            write_float_range(&mut def, *min, *max);
        }
        CoCoPropertyKind::String { default, .. } => {
            def.push_str(" (slot value (type STRING SYMBOL) (allowed-symbols nil)");
            match default {
                Some(v) => write!(def, " (default {:?})", v).unwrap(),
                None => def.push_str(" (default nil)"),
            }
        }
        CoCoPropertyKind::Symbol { default, allowed_values, .. } => {
            def.push_str(" (slot value (type SYMBOL)");
            if let Some(allowed) = allowed_values.as_ref().filter(|a| !a.is_empty()) {
                def.push_str(" (allowed-symbols nil");
                for v in allowed {
                    if v != "nil" {
                        write!(def, " {}", v).unwrap();
                    }
                }
                def.push(')');
            }
            match default {
                Some(v) => write!(def, " (default {})", v).unwrap(),
                None => def.push_str(" (default nil)"),
            }
        }
        CoCoPropertyKind::Object { default, .. } => {
            def.push_str(" (slot value (type SYMBOL)");
            match default {
                Some(v) => write!(def, " (default {})", v).unwrap(),
                None => def.push_str(" (default nil)"),
            }
        }
        CoCoPropertyKind::BoolArray { default, .. } => {
            def.push_str(" (multislot value (type SYMBOL) (allowed-symbols TRUE FALSE)");
            if let Some(vals) = default.as_ref().filter(|v| !v.is_empty()) {
                def.push_str(" (default");
                for &b in vals {
                    def.push_str(if b { " TRUE" } else { " FALSE" });
                }
                def.push(')');
            }
        }
        CoCoPropertyKind::IntArray { default, min, max, .. } => {
            def.push_str(" (multislot value (type INTEGER)");
            if let Some(vals) = default.as_ref().filter(|v| !v.is_empty()) {
                def.push_str(" (default");
                for v in vals {
                    write!(def, " {}", v).unwrap();
                }
                def.push(')');
            }
            write_int_range(&mut def, *min, *max);
        }
        CoCoPropertyKind::FloatArray { default, min, max, .. } => {
            def.push_str(" (multislot value (type FLOAT)");
            if let Some(vals) = default.as_ref().filter(|v| !v.is_empty()) {
                def.push_str(" (default");
                for &v in vals {
                    write!(def, " {}", fmt_float(v)).unwrap();
                }
                def.push(')');
            }
            write_float_range(&mut def, *min, *max);
        }
        CoCoPropertyKind::StringArray { default, .. } => {
            def.push_str(" (multislot value (type STRING)");
            if let Some(vals) = default.as_ref().filter(|v| !v.is_empty()) {
                def.push_str(" (default");
                for s in vals {
                    write!(def, " {:?}", s).unwrap();
                }
                def.push(')');
            }
        }
        CoCoPropertyKind::SymbolArray { default, allowed_values, .. } => {
            def.push_str(" (multislot value (type SYMBOL)");
            if let Some(allowed) = allowed_values.as_ref().filter(|a| !a.is_empty()) {
                def.push_str(" (allowed-symbols");
                for v in allowed {
                    write!(def, " {}", v).unwrap();
                }
                def.push(')');
            }
            if let Some(vals) = default.as_ref().filter(|v| !v.is_empty()) {
                def.push_str(" (default");
                for s in vals {
                    write!(def, " {}", s).unwrap();
                }
                def.push(')');
            }
        }
        CoCoPropertyKind::ObjectArray { default, .. } => {
            def.push_str(" (multislot value (type SYMBOL)");
            if let Some(vals) = default.as_ref().filter(|v| !v.is_empty()) {
                def.push_str(" (default");
                for o in vals {
                    write!(def, " {}", o).unwrap();
                }
                def.push(')');
            }
        }
    }

    def.push(')');
    if !is_static {
        def.push_str(" (slot time (type INTEGER))");
    }
    def.push(')');
    def
}

fn write_int_range(def: &mut String, min: Option<i64>, max: Option<i64>) {
    if min.is_some() || max.is_some() {
        def.push_str(" (range ");
        match min {
            Some(v) => write!(def, "{}", v).unwrap(),
            None => def.push_str("?VARIABLE"),
        }
        def.push(' ');
        match max {
            Some(v) => write!(def, "{}", v).unwrap(),
            None => def.push_str("?VARIABLE"),
        }
        def.push(')');
    }
}

fn write_float_range(def: &mut String, min: Option<f64>, max: Option<f64>) {
    if min.is_some() || max.is_some() {
        def.push_str(" (range ");
        match min {
            Some(v) => def.push_str(&fmt_float(v)),
            None => def.push_str("?VARIABLE"),
        }
        def.push(' ');
        match max {
            Some(v) => def.push_str(&fmt_float(v)),
            None => def.push_str("?VARIABLE"),
        }
        def.push(')');
    }
}

/// Formats an `f64` ensuring a decimal point so CLIPS parses it as a `FLOAT` rather than an `INTEGER`.
fn fmt_float(v: f64) -> String {
    let s = v.to_string();
    if s.contains('.') { s } else { format!("{}.0", s) }
}

/// Populates the `value` (and optional `time`) slots on a [`FactBuilder`] or [`FactModifier`].
fn set_prop<S: SlotSetter>(mut setter: S, prop_kind: &CoCoPropertyKind, value: &CoCoValue, time: Option<Timestamp>) -> Result<S, KnowledgeBaseError> {
    setter = match (prop_kind, value) {
        (CoCoPropertyKind::Bool { .. }, CoCoValue::Bool(b)) => setter.put_symbol("value", if *b { "TRUE" } else { "FALSE" })?,
        (CoCoPropertyKind::Int { .. }, CoCoValue::Int(i)) => setter.put_int("value", *i)?,
        (CoCoPropertyKind::Float { .. }, CoCoValue::Float(f)) => setter.put_float("value", *f)?,
        (CoCoPropertyKind::String { .. }, CoCoValue::String(s)) => setter.put_string("value", s)?,
        (CoCoPropertyKind::Symbol { .. }, CoCoValue::Symbol(s)) => setter.put_symbol("value", s)?,
        (CoCoPropertyKind::Object { .. }, CoCoValue::Object(o)) => setter.put_symbol("value", o)?,
        (CoCoPropertyKind::Bool { .. } | CoCoPropertyKind::Int { .. } | CoCoPropertyKind::Float { .. } | CoCoPropertyKind::String { .. } | CoCoPropertyKind::Symbol { .. } | CoCoPropertyKind::Object { .. }, CoCoValue::Null) => setter.put_symbol("value", "nil")?,

        (CoCoPropertyKind::BoolArray { .. }, CoCoValue::BoolArray(arr)) => {
            let bld = setter.multifield_builder(arr.len())?;
            let mf = arr.iter().try_fold(bld, |b, &v| b.put_symbol(if v { "TRUE" } else { "FALSE" }))?.create();
            setter.put_multifield("value", &mf)?
        }
        (CoCoPropertyKind::IntArray { .. }, CoCoValue::IntArray(arr)) => {
            let bld = setter.multifield_builder(arr.len())?;
            let mf = arr.iter().fold(bld, |b, &v| b.put_int(v)).create();
            setter.put_multifield("value", &mf)?
        }
        (CoCoPropertyKind::FloatArray { .. }, CoCoValue::FloatArray(arr)) => {
            let bld = setter.multifield_builder(arr.len())?;
            let mf = arr.iter().fold(bld, |b, &v| b.put_float(v)).create();
            setter.put_multifield("value", &mf)?
        }
        (CoCoPropertyKind::StringArray { .. }, CoCoValue::StringArray(arr)) => {
            let bld = setter.multifield_builder(arr.len())?;
            let mf = arr.iter().try_fold(bld, |b, s| b.put_string(s))?.create();
            setter.put_multifield("value", &mf)?
        }
        (CoCoPropertyKind::SymbolArray { .. }, CoCoValue::SymbolArray(arr)) | (CoCoPropertyKind::ObjectArray { .. }, CoCoValue::ObjectArray(arr)) => {
            let bld = setter.multifield_builder(arr.len())?;
            let mf = arr.iter().try_fold(bld, |b, s| b.put_symbol(s))?.create();
            setter.put_multifield("value", &mf)?
        }
        (CoCoPropertyKind::BoolArray { .. } | CoCoPropertyKind::IntArray { .. } | CoCoPropertyKind::FloatArray { .. } | CoCoPropertyKind::StringArray { .. } | CoCoPropertyKind::SymbolArray { .. } | CoCoPropertyKind::ObjectArray { .. }, CoCoValue::Null) => {
            let mf = setter.multifield_builder(0)?.create();
            setter.put_multifield("value", &mf)?
        }

        _ => return Err(KnowledgeBaseError::InvalidInput("Type mismatch between property and value".to_owned())),
    };

    if let Some(t) = time {
        setter = setter.put_int("time", t.as_millisecond())?;
    }

    Ok(setter)
}

/// Internal abstraction unifying slot assignment across [`FactBuilder`] and [`FactModifier`].
trait SlotSetter: Sized {
    fn put_int(self, slot: &str, value: i64) -> Result<Self, ClipsError>;
    fn put_float(self, slot: &str, value: f64) -> Result<Self, ClipsError>;
    fn put_string(self, slot: &str, value: &str) -> Result<Self, ClipsError>;
    fn put_symbol(self, slot: &str, value: &str) -> Result<Self, ClipsError>;
    fn put_multifield(self, slot: &str, value: &Multifield) -> Result<Self, ClipsError>;
    fn multifield_builder(&mut self, size: usize) -> Result<MultifieldBuilder<'_>, ClipsError>;
}

impl SlotSetter for FactBuilder<'_> {
    fn put_int(self, slot: &str, value: i64) -> Result<Self, ClipsError> {
        FactBuilder::put_int(self, slot, value)
    }
    fn put_float(self, slot: &str, value: f64) -> Result<Self, ClipsError> {
        FactBuilder::put_float(self, slot, value)
    }
    fn put_string(self, slot: &str, value: &str) -> Result<Self, ClipsError> {
        FactBuilder::put_string(self, slot, value)
    }
    fn put_symbol(self, slot: &str, value: &str) -> Result<Self, ClipsError> {
        FactBuilder::put_symbol(self, slot, value)
    }
    fn put_multifield(self, slot: &str, value: &Multifield) -> Result<Self, ClipsError> {
        FactBuilder::put_multifield(self, slot, value)
    }
    fn multifield_builder(&mut self, size: usize) -> Result<MultifieldBuilder<'_>, ClipsError> {
        FactBuilder::multifield_builder(self, size)
    }
}

impl SlotSetter for FactModifier<'_> {
    fn put_int(self, slot: &str, value: i64) -> Result<Self, ClipsError> {
        FactModifier::put_int(self, slot, value)
    }
    fn put_float(self, slot: &str, value: f64) -> Result<Self, ClipsError> {
        FactModifier::put_float(self, slot, value)
    }
    fn put_string(self, slot: &str, value: &str) -> Result<Self, ClipsError> {
        FactModifier::put_string(self, slot, value)
    }
    fn put_symbol(self, slot: &str, value: &str) -> Result<Self, ClipsError> {
        FactModifier::put_symbol(self, slot, value)
    }
    fn put_multifield(self, slot: &str, value: &Multifield) -> Result<Self, ClipsError> {
        FactModifier::put_multifield(self, slot, value)
    }
    fn multifield_builder(&mut self, size: usize) -> Result<MultifieldBuilder<'_>, ClipsError> {
        FactModifier::multifield_builder(self, size)
    }
}

/// Converts a [`ClipsValue`] passed from a CLIPS UDF into a typed [`CoCoValue`]
/// according to the target [`CoCoPropertyKind`].
fn clips_to_coco(kind: &CoCoPropertyKind, val: &ClipsValue) -> Result<CoCoValue, KnowledgeBaseError> {
    let mismatch = || KnowledgeBaseError::InvalidInput(format!("Type mismatch: expected {:?}, got {:?}", kind, val));

    match (kind, val) {
        (CoCoPropertyKind::Bool { .. } | CoCoPropertyKind::Int { .. } | CoCoPropertyKind::Float { .. } | CoCoPropertyKind::String { .. } | CoCoPropertyKind::Symbol { .. } | CoCoPropertyKind::Object { .. }, ClipsValue::Symbol(s)) if s == "nil" => Ok(CoCoValue::Null),

        (CoCoPropertyKind::Bool { .. }, ClipsValue::Symbol(s)) => match s.as_str() {
            "TRUE" => Ok(CoCoValue::Bool(true)),
            "FALSE" => Ok(CoCoValue::Bool(false)),
            _ => Err(mismatch()),
        },
        (CoCoPropertyKind::Int { .. }, ClipsValue::Integer(i)) => Ok(CoCoValue::Int(*i)),
        (CoCoPropertyKind::Float { .. }, ClipsValue::Float(f)) => Ok(CoCoValue::Float(*f)),
        (CoCoPropertyKind::Float { .. }, ClipsValue::Integer(i)) => Ok(CoCoValue::Float(*i as f64)),
        (CoCoPropertyKind::String { .. }, ClipsValue::String(s)) => Ok(CoCoValue::String(s.clone())),
        (CoCoPropertyKind::Symbol { .. }, ClipsValue::Symbol(s)) => Ok(CoCoValue::Symbol(s.clone())),
        (CoCoPropertyKind::Object { .. }, ClipsValue::Symbol(s)) => Ok(CoCoValue::Object(s.clone())),

        (CoCoPropertyKind::BoolArray { .. }, ClipsValue::Multifield(mf)) => mf
            .iter()
            .map(|v| match v {
                ClipsValue::Symbol(s) if s == "TRUE" => Ok(true),
                ClipsValue::Symbol(s) if s == "FALSE" => Ok(false),
                _ => Err(mismatch()),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(CoCoValue::BoolArray),
        (CoCoPropertyKind::IntArray { .. }, ClipsValue::Multifield(mf)) => mf
            .iter()
            .map(|v| match v {
                ClipsValue::Integer(i) => Ok(*i),
                _ => Err(mismatch()),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(CoCoValue::IntArray),
        (CoCoPropertyKind::FloatArray { .. }, ClipsValue::Multifield(mf)) => mf
            .iter()
            .map(|v| match v {
                ClipsValue::Float(f) => Ok(*f),
                ClipsValue::Integer(i) => Ok(*i as f64),
                _ => Err(mismatch()),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(CoCoValue::FloatArray),
        (CoCoPropertyKind::StringArray { .. }, ClipsValue::Multifield(mf)) => mf
            .iter()
            .map(|v| match v {
                ClipsValue::String(s) => Ok(s.clone()),
                _ => Err(mismatch()),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(CoCoValue::StringArray),
        (CoCoPropertyKind::SymbolArray { .. }, ClipsValue::Multifield(mf)) => mf
            .iter()
            .map(|v| match v {
                ClipsValue::Symbol(s) => Ok(s.clone()),
                _ => Err(mismatch()),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(CoCoValue::SymbolArray),
        (CoCoPropertyKind::ObjectArray { .. }, ClipsValue::Multifield(mf)) => mf
            .iter()
            .map(|v| match v {
                ClipsValue::Symbol(s) => Ok(s.clone()),
                _ => Err(mismatch()),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(CoCoValue::ObjectArray),

        _ => Err(mismatch()),
    }
}

fn set_clips_slots<S: SlotSetter>(mut setter: S, slots: &HashMap<String, ClipsValue>) -> Result<S, KnowledgeBaseError> {
    for (slot, val) in slots {
        setter = match val {
            ClipsValue::Integer(i) => setter.put_int(slot, *i)?,
            ClipsValue::Float(f) => setter.put_float(slot, *f)?,
            ClipsValue::String(s) => setter.put_string(slot, s)?,
            ClipsValue::Symbol(s) => setter.put_symbol(slot, s)?,
            ClipsValue::Multifield(items) => {
                let mut bld = setter.multifield_builder(items.len())?;
                for item in items {
                    bld = match item {
                        ClipsValue::Integer(i) => bld.put_int(*i),
                        ClipsValue::Float(f) => bld.put_float(*f),
                        ClipsValue::String(s) => bld.put_string(s)?,
                        ClipsValue::Symbol(s) => bld.put_symbol(s)?,
                        other => {
                            return Err(KnowledgeBaseError::InvalidInput(format!("Unsupported nested value in ephemeral multifield slot '{slot}': {other:?}")));
                        }
                    };
                }
                let mf = bld.create();
                setter.put_multifield(slot, &mf)?
            }
            _ => {
                return Err(KnowledgeBaseError::InvalidInput(format!("Unsupported ephemeral slot value for '{slot}': {val:?}")));
            }
        };
    }
    Ok(setter)
}

fn pulse_ephemeral_fact(env: &mut Environment, template: &str, slots: &HashMap<String, ClipsValue>) -> Result<(), KnowledgeBaseError> {
    let fact = set_clips_slots(env.fact_builder(template)?, slots)?.assert()?;
    let _ = env.run(-1);
    let _ = env.retract_fact(fact);
    Ok(())
}

/// Errors returned by [`KnowledgeBase`] operations.
#[derive(Debug)]
pub enum KnowledgeBaseError {
    /// Attempted to define a class whose name is already registered.
    ClassAlreadyExists(String),
    /// Referenced a class name that does not exist in the knowledge base.
    ClassNotFound(String),
    /// Attempted to register a rule whose name is already present.
    RuleAlreadyExists(String),
    /// Referenced a rule name that does not exist in the knowledge base.
    RuleNotFound(String),
    /// Attempted to create an object whose ID is already in use.
    ObjectAlreadyExists(String),
    /// Referenced an object ID that does not exist in the knowledge base.
    ObjectNotFound(String),
    /// A caller supplied invalid input (e.g., empty ID, duplicate class assignment, or type mismatch).
    InvalidInput(String),
    /// An underlying CLIPS engine error occurred.
    ClipsError(ClipsError),
    /// The background CLIPS actor stopped and closed its command channel.
    ChannelClosed,
}

impl From<ClipsError> for KnowledgeBaseError {
    fn from(err: ClipsError) -> Self {
        Self::ClipsError(err)
    }
}

impl std::fmt::Display for KnowledgeBaseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ClassAlreadyExists(c) => write!(f, "Class '{c}' already exists"),
            Self::ClassNotFound(c) => write!(f, "Class '{c}' not found"),
            Self::RuleAlreadyExists(r) => write!(f, "Rule '{r}' already exists"),
            Self::RuleNotFound(r) => write!(f, "Rule '{r}' not found"),
            Self::ObjectAlreadyExists(o) => write!(f, "Object '{o}' already exists"),
            Self::ObjectNotFound(o) => write!(f, "Object '{o}' not found"),
            Self::InvalidInput(msg) => write!(f, "Invalid input: {msg}"),
            Self::ClipsError(e) => write!(f, "CLIPS error: {e}"),
            Self::ChannelClosed => write!(f, "Knowledge base actor channel closed"),
        }
    }
}

impl std::error::Error for KnowledgeBaseError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ClipsError(e) => Some(e),
            _ => None,
        }
    }
}

enum KnowledgeBaseCommand {
    CreateClass(CoCoClass, oneshot::Sender<Result<(), KnowledgeBaseError>>),
    GetClasses(oneshot::Sender<Vec<CoCoClass>>),
    GetClass(String, oneshot::Sender<Result<CoCoClass, KnowledgeBaseError>>),
    CreateRule(CoCoRule, oneshot::Sender<Result<(), KnowledgeBaseError>>),
    GetRules(oneshot::Sender<Vec<CoCoRule>>),
    GetRule(String, oneshot::Sender<Result<CoCoRule, KnowledgeBaseError>>),
    ParseObject(Value, oneshot::Sender<Result<CoCoObject, CoCoError>>),
    CreateObject(CoCoObject, oneshot::Sender<Result<CoCoObject, KnowledgeBaseError>>),
    GetObjects(oneshot::Sender<Vec<CoCoObject>>),
    GetObject(String, oneshot::Sender<Result<CoCoObject, KnowledgeBaseError>>),
    GetObjectsByClasses(Vec<String>, oneshot::Sender<Result<Vec<CoCoObject>, KnowledgeBaseError>>),
    ObjectHasAnyClass(String, Vec<String>, oneshot::Sender<Result<bool, KnowledgeBaseError>>),
    AddClassToObject(String, String, oneshot::Sender<Result<(), KnowledgeBaseError>>),
    SetValues(String, HashMap<String, CoCoValue>, Option<Timestamp>, oneshot::Sender<Result<(), KnowledgeBaseError>>),
    SetValuesFromJson(String, Value, Option<Timestamp>, oneshot::Sender<Result<(), CoCoError>>),
    BuildConstruct(String, oneshot::Sender<Result<(), KnowledgeBaseError>>),
    UpsertEphemeralFact { key: String, template: String, slots: HashMap<String, ClipsValue>, reply: oneshot::Sender<Result<(), KnowledgeBaseError>> },
    RetractEphemeralFact { key: String, reply: oneshot::Sender<bool> },
    RetractEphemeralFactsWithPrefix { prefix: String, reply: oneshot::Sender<usize> },
    PulseEphemeralFact { template: String, slots: HashMap<String, ClipsValue>, reply: oneshot::Sender<Result<(), KnowledgeBaseError>> },
    AddUdf { name: String, return_types: Vec<Type>, min_args: u16, max_args: u16, arg_types: Vec<Vec<Type>>, callback: UdfCallback, reply: oneshot::Sender<Result<(), KnowledgeBaseError>> },
}

/// Asynchronous state-change event emitted by the [`KnowledgeBase`] actor.
///
/// Consumed by [`crate::CoCo`] to persist updates to the backing database and
/// broadcast [`crate::CoCoEvent`] notifications.
#[derive(Debug)]
pub enum KnowledgeBaseEvent {
    /// A class `(object_id, class_name)` was dynamically attached to an object.
    AddedClass(String, String),
    /// Static properties `(object_id, properties)` of an object were updated.
    UpdatedProperties(String, HashMap<String, CoCoValue>),
    /// Dynamic values `(object_id, values, timestamp)` of an object were updated.
    UpdatedValues(String, HashMap<String, CoCoValue>, Timestamp),
}
