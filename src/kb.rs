use crate::model::{CoCoClass, CoCoObject, CoCoProperty, CoCoPropertyKind, CoCoValue, TimedValue, resolve_hierarchy};
use clips::{ClipsError, Environment, Fact, FactBuilder, FactModifier, Multifield, MultifieldBuilder};
use jiff::Timestamp;
use std::collections::{HashMap, HashSet, hash_map::Entry};
use std::fmt::Write;
use tokio::sync::{mpsc, oneshot};

pub struct KnowledgeBase {
    classes: HashMap<String, CoCoClass>,
    objects: HashMap<String, CoCoObject>,

    instances: HashMap<(String, String), Fact>,      // class name -> object id -> fact
    values: HashMap<(String, String, String), Fact>, // class name -> object id -> property name -> fact

    env: Environment,
}

impl KnowledgeBase {
    pub(super) fn new() -> Result<Self, KnowledgeBaseError> {
        Ok(KnowledgeBase {
            classes: HashMap::new(),
            objects: HashMap::new(),

            instances: HashMap::new(),
            values: HashMap::new(),

            env: Environment::new().map_err(|e| KnowledgeBaseError::CreationError(e.to_string()))?,
        })
    }

    pub fn add_class(&mut self, class: CoCoClass) -> Result<(), KnowledgeBaseError> {
        match self.classes.entry(class.name.clone()) {
            Entry::Occupied(_) => Err(KnowledgeBaseError::AddClassError(format!("Class {} already exists", class.name))),
            Entry::Vacant(e) => {
                self.env.build(class_deftemplate(&class)).map_err(|e| KnowledgeBaseError::AddClassError(e.to_string()))?;
                if let Some(static_props) = &class.static_properties {
                    for (name, prop) in static_props {
                        self.env.build(prop_deftemplate(&class, name, prop, true)).map_err(|e| KnowledgeBaseError::AddClassError(e.to_string()))?;
                    }
                }
                if let Some(dynamic_props) = &class.dynamic_properties {
                    for (name, prop) in dynamic_props {
                        self.env.build(prop_deftemplate(&class, name, prop, false)).map_err(|e| KnowledgeBaseError::AddClassError(e.to_string()))?;
                    }
                }
                e.insert(class);
                Ok(())
            }
        }
    }

    pub fn get_class(&self, name: &str) -> Result<&CoCoClass, KnowledgeBaseError> {
        self.classes.get(name).ok_or_else(|| KnowledgeBaseError::ClassNotFound(format!("Class {} not found", name)))
    }

    pub fn add_object(&mut self, mut object: CoCoObject) -> Result<(), KnowledgeBaseError> {
        let id = object.id.as_deref().filter(|s| !s.is_empty()).ok_or_else(|| KnowledgeBaseError::AddObjectError("Object must have a non-empty id".to_owned()))?.to_owned();

        if self.objects.contains_key(&id) {
            return Err(KnowledgeBaseError::AddObjectError(format!("Object with id {} already exists", id)));
        }
        if object.classes.is_empty() {
            return Err(KnowledgeBaseError::AddObjectError("Object must belong to at least one class".to_owned()));
        }

        let now = Timestamp::now();
        for class in resolve_hierarchy(&object.classes, &self.classes).map_err(|e| KnowledgeBaseError::AddObjectError(e.to_string()))? {
            assert_class_facts(&mut self.env, &mut self.instances, &mut self.values, class, &id, &mut object, now)?;
        }
        self.objects.insert(id, object);
        Ok(())
    }

    pub fn get_object(&self, id: &str) -> Result<&CoCoObject, KnowledgeBaseError> {
        self.objects.get(id).ok_or_else(|| KnowledgeBaseError::ObjectNotFound(format!("Object with id {} not found", id)))
    }

    pub fn add_class_to_object(&mut self, object_id: &str, class_name: &str) -> Result<(), KnowledgeBaseError> {
        let object = self.objects.get_mut(object_id).ok_or_else(|| KnowledgeBaseError::ObjectNotFound(format!("Object with id {} not found", object_id)))?;
        if object.classes.contains(class_name) {
            return Err(KnowledgeBaseError::AddClassError(format!("Object with id {} already belongs to class {}", object_id, class_name)));
        }
        if !self.classes.contains_key(class_name) {
            return Err(KnowledgeBaseError::ClassNotFound(format!("Class {} not found", class_name)));
        }

        let now = Timestamp::now();
        for class in resolve_hierarchy(&HashSet::from([class_name.to_string()]), &self.classes).map_err(|e| KnowledgeBaseError::AddClassError(e.to_string()))? {
            assert_class_facts(&mut self.env, &mut self.instances, &mut self.values, class, object_id, object, now)?;
        }
        object.classes.insert(class_name.to_string());
        Ok(())
    }

    pub fn set_values(&mut self, object_id: &str, properties: &HashMap<String, CoCoValue>) -> Result<(), KnowledgeBaseError> {
        let object = self.objects.get_mut(object_id).ok_or_else(|| KnowledgeBaseError::ObjectNotFound(format!("Object with id {} not found", object_id)))?;
        let now = Timestamp::now();
        for class in resolve_hierarchy(&object.classes, &self.classes).map_err(|e| KnowledgeBaseError::SetPropertyError(e.to_string()))? {
            if let Some(static_props) = &class.static_properties {
                for (prop_name, prop) in static_props {
                    if let Some(value) = properties.get(prop_name) {
                        let key = (class.name.clone(), object_id.to_owned(), prop_name.clone());
                        let fact = self.values.get(&key).ok_or_else(|| KnowledgeBaseError::SetPropertyError(format!("Fact for property {} of object {} not found", prop_name, object_id)))?;
                        let mut modifier = self.env.fact_modifier(fact).map_err(|e| KnowledgeBaseError::SetPropertyError(e.to_string()))?;
                        modifier = set_prop(modifier, &prop.kind, value, None)?;
                        let fact = modifier.modify().map_err(|e| KnowledgeBaseError::SetPropertyError(e.to_string()))?;
                        object.properties.get_or_insert_with(HashMap::new).insert(prop_name.clone(), value.clone());
                        self.values.insert(key, fact);
                    }
                }
            }
            if let Some(dynamic_props) = &class.dynamic_properties {
                for (prop_name, prop) in dynamic_props {
                    if let Some(value) = properties.get(prop_name) {
                        let key = (class.name.clone(), object_id.to_owned(), prop_name.clone());
                        let fact = self.values.get(&key).ok_or_else(|| KnowledgeBaseError::SetPropertyError(format!("Fact for property {} of object {} not found", prop_name, object_id)))?;
                        let mut modifier = self.env.fact_modifier(fact).map_err(|e| KnowledgeBaseError::SetPropertyError(e.to_string()))?;
                        modifier = set_prop(modifier, &prop.kind, value, Some(now))?;
                        let fact = modifier.modify().map_err(|e| KnowledgeBaseError::SetPropertyError(e.to_string()))?;
                        object.values.get_or_insert_with(HashMap::new).insert(prop_name.clone(), TimedValue { value: value.clone(), timestamp: now });
                        self.values.insert(key, fact);
                    }
                }
            }
        }
        Ok(())
    }
}

pub struct AsyncKnowledgeBase {
    command_tx: mpsc::UnboundedSender<KBCommand>,
}

fn assert_class_facts(env: &mut Environment, instances: &mut HashMap<(String, String), Fact>, values: &mut HashMap<(String, String, String), Fact>, class: &CoCoClass, object_id: &str, object: &mut CoCoObject, now: Timestamp) -> Result<(), KnowledgeBaseError> {
    let instance_key = (class.name.clone(), object_id.to_owned());
    if instances.contains_key(&instance_key) {
        return Ok(());
    }

    let fact = env.fact_builder(&class.name).and_then(|fb| fb.put_symbol("id", object_id)).and_then(|fb| fb.assert()).map_err(|e| KnowledgeBaseError::AddObjectError(e.to_string()))?;
    instances.insert(instance_key, fact);

    if let Some(sp) = &class.static_properties {
        for (prop_name, prop) in sp {
            let mut fb = env.fact_builder(format!("{}_{prop_name}", class.name)).and_then(|fb| fb.put_symbol("id", object_id)).map_err(|e| KnowledgeBaseError::AddObjectError(e.to_string()))?;
            if let Some(v) = object.properties.as_ref().and_then(|m| m.get(prop_name)) {
                fb = set_prop(fb, &prop.kind, v, None)?;
            } else {
                object.properties.get_or_insert_with(HashMap::new).insert(prop_name.clone(), prop.kind.default_value());
            }
            let fact = fb.assert().map_err(|e| KnowledgeBaseError::AddObjectError(e.to_string()))?;
            values.insert((class.name.clone(), object_id.to_owned(), prop_name.clone()), fact);
        }
    }

    if let Some(dp) = &class.dynamic_properties {
        for (prop_name, prop) in dp {
            let mut fb = env.fact_builder(format!("{}_{prop_name}", class.name)).and_then(|fb| fb.put_symbol("id", object_id)).map_err(|e| KnowledgeBaseError::AddObjectError(e.to_string()))?;
            fb = match object.values.as_ref().and_then(|m| m.get(prop_name)) {
                Some(tv) => set_prop(fb, &prop.kind, &tv.value, Some(tv.timestamp))?,
                None => {
                    object.values.get_or_insert_with(HashMap::new).insert(prop_name.clone(), TimedValue { value: prop.kind.default_value(), timestamp: now });
                    fb.put_int("time", now.as_millisecond()).map_err(|e| KnowledgeBaseError::AddObjectError(e.to_string()))?
                }
            };
            let fact = fb.assert().map_err(|e| KnowledgeBaseError::AddObjectError(e.to_string()))?;
            values.insert((class.name.clone(), object_id.to_owned(), prop_name.clone()), fact);
        }
    }

    Ok(())
}

fn class_deftemplate(class: &CoCoClass) -> String {
    format!("(deftemplate {} (slot id (type SYMBOL)))", class.name)
}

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

fn fmt_float(v: f64) -> String {
    let s = v.to_string();
    if s.contains('.') { s } else { format!("{}.0", s) }
}

fn set_prop<S: SlotSetter>(mut setter: S, prop_kind: &CoCoPropertyKind, value: &CoCoValue, time: Option<Timestamp>) -> Result<S, KnowledgeBaseError> {
    let err = |msg: &'static str| move |e: ClipsError| KnowledgeBaseError::SetPropertyError(format!("{msg}: {e}"));

    setter = match (prop_kind, value) {
        (CoCoPropertyKind::Bool { .. }, CoCoValue::Bool(b)) => setter.put_symbol("value", if *b { "TRUE" } else { "FALSE" }).map_err(err("Failed to set bool value"))?,
        (CoCoPropertyKind::Int { .. }, CoCoValue::Int(i)) => setter.put_int("value", *i).map_err(err("Failed to set int value"))?,
        (CoCoPropertyKind::Float { .. }, CoCoValue::Float(f)) => setter.put_float("value", *f).map_err(err("Failed to set float value"))?,
        (CoCoPropertyKind::String { .. }, CoCoValue::String(s)) => setter.put_string("value", s).map_err(err("Failed to set string value"))?,
        (CoCoPropertyKind::Symbol { .. }, CoCoValue::Symbol(s)) => setter.put_symbol("value", s).map_err(err("Failed to set symbol value"))?,
        (CoCoPropertyKind::Object { .. }, CoCoValue::Object(o)) => setter.put_symbol("value", o).map_err(err("Failed to set object value"))?,
        (CoCoPropertyKind::Bool { .. } | CoCoPropertyKind::Int { .. } | CoCoPropertyKind::Float { .. } | CoCoPropertyKind::String { .. } | CoCoPropertyKind::Symbol { .. } | CoCoPropertyKind::Object { .. }, CoCoValue::Null) => setter.put_symbol("value", "nil").map_err(err("Failed to set null value"))?,

        (CoCoPropertyKind::BoolArray { .. }, CoCoValue::BoolArray(arr)) => {
            let bld = setter.multifield_builder(arr.len()).map_err(err("Failed to create multifield builder"))?;
            let mf = arr.iter().try_fold(bld, |b, &v| b.put_symbol(if v { "TRUE" } else { "FALSE" })).map_err(err("Failed to build bool array"))?.create();
            setter.put_multifield("value", &mf).map_err(err("Failed to set bool array value"))?
        }
        (CoCoPropertyKind::IntArray { .. }, CoCoValue::IntArray(arr)) => {
            let bld = setter.multifield_builder(arr.len()).map_err(err("Failed to create multifield builder"))?;
            let mf = arr.iter().fold(bld, |b, &v| b.put_int(v)).create();
            setter.put_multifield("value", &mf).map_err(err("Failed to set int array value"))?
        }
        (CoCoPropertyKind::FloatArray { .. }, CoCoValue::FloatArray(arr)) => {
            let bld = setter.multifield_builder(arr.len()).map_err(err("Failed to create multifield builder"))?;
            let mf = arr.iter().fold(bld, |b, &v| b.put_float(v)).create();
            setter.put_multifield("value", &mf).map_err(err("Failed to set float array value"))?
        }
        (CoCoPropertyKind::StringArray { .. }, CoCoValue::StringArray(arr)) => {
            let bld = setter.multifield_builder(arr.len()).map_err(err("Failed to create multifield builder"))?;
            let mf = arr.iter().try_fold(bld, |b, s| b.put_string(s)).map_err(err("Failed to build string array"))?.create();
            setter.put_multifield("value", &mf).map_err(err("Failed to set string array value"))?
        }
        (CoCoPropertyKind::SymbolArray { .. }, CoCoValue::SymbolArray(arr)) | (CoCoPropertyKind::ObjectArray { .. }, CoCoValue::ObjectArray(arr)) => {
            let bld = setter.multifield_builder(arr.len()).map_err(err("Failed to create multifield builder"))?;
            let mf = arr.iter().try_fold(bld, |b, s| b.put_symbol(s)).map_err(err("Failed to build symbol/object array"))?.create();
            setter.put_multifield("value", &mf).map_err(err("Failed to set symbol/object array value"))?
        }
        (CoCoPropertyKind::BoolArray { .. } | CoCoPropertyKind::IntArray { .. } | CoCoPropertyKind::FloatArray { .. } | CoCoPropertyKind::StringArray { .. } | CoCoPropertyKind::SymbolArray { .. } | CoCoPropertyKind::ObjectArray { .. }, CoCoValue::Null) => {
            let mf = setter.multifield_builder(0).map_err(err("Failed to create empty multifield builder"))?.create();
            setter.put_multifield("value", &mf).map_err(err("Failed to set empty array value"))?
        }

        _ => return Err(KnowledgeBaseError::SetPropertyError("Type mismatch between property and value".to_owned())),
    };

    if let Some(t) = time {
        setter = setter.put_int("time", t.as_millisecond()).map_err(err("Failed to set time value"))?;
    }

    Ok(setter)
}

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

#[derive(Debug)]
pub enum KnowledgeBaseError {
    // Error creating the knowledge base
    CreationError(String),
    // Error adding a class to the knowledge base
    AddClassError(String),
    // Class not found in the knowledge base
    ClassNotFound(String),
    // Error adding an object to the knowledge base
    AddObjectError(String),
    // Object not found in the knowledge base
    ObjectNotFound(String),
    // Error setting a property value in the knowledge base
    SetPropertyError(String),
}

enum KBCommand {
    GetClasses(oneshot::Sender<Result<Vec<CoCoClass>, KnowledgeBaseError>>),
    GetClass(String, oneshot::Sender<Result<CoCoClass, KnowledgeBaseError>>),
    CreateClass(CoCoClass, oneshot::Sender<Result<(), KnowledgeBaseError>>),
}
