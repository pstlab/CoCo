use crate::model::{CoCoClass, CoCoObject, CoCoProperty, CoCoValue, TimedValue, resolve_hierarchy};
use chrono::{DateTime, Utc};
use clips::{ClipsError, Environment, Fact, FactBuilder, FactModifier, Multifield, MultifieldBuilder};
use std::collections::{HashMap, hash_map::Entry};
use std::fmt::Write;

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

    pub fn add_object(&mut self, object: CoCoObject) -> Result<(), KnowledgeBaseError> {
        let id = object.id.as_deref().filter(|s| !s.is_empty()).ok_or_else(|| KnowledgeBaseError::AddObjectError("Object must have a non-empty id".to_owned()))?.to_owned();
        if self.objects.contains_key(&id) {
            return Err(KnowledgeBaseError::AddObjectError(format!("Object with id {} already exists", id)));
        }
        if object.classes.is_empty() {
            return Err(KnowledgeBaseError::AddObjectError("Object must belong to at least one class".to_owned()));
        }
        let hierarchy = resolve_hierarchy(&object.classes, &self.classes).map_err(|e| KnowledgeBaseError::AddObjectError(e.to_string()))?;
        let static_entries: Vec<(&str, &str, &CoCoProperty, &CoCoValue)> = match &object.properties {
            Some(props) => props.iter().map(|(k, v)| hierarchy.iter().find_map(|c| c.static_properties.as_ref()?.get(k).map(|p| (c.name.as_str(), k.as_str(), p, v))).ok_or_else(|| KnowledgeBaseError::AddObjectError(format!("Unknown static property '{}'", k)))).collect::<Result<_, _>>()?,
            None => Vec::new(),
        };
        let dynamic_entries: Vec<(&str, &str, &CoCoProperty, &TimedValue)> = match &object.values {
            Some(vals) => vals.iter().map(|(k, tv)| hierarchy.iter().find_map(|c| c.dynamic_properties.as_ref()?.get(k).map(|p| (c.name.as_str(), k.as_str(), p, tv))).ok_or_else(|| KnowledgeBaseError::AddObjectError(format!("Unknown dynamic property '{}'", k)))).collect::<Result<_, _>>()?,
            None => Vec::new(),
        };

        for class in &hierarchy {
            let fact = self.env.fact_builder(&class.name).and_then(|fb| fb.put_symbol("id", &id)).and_then(|fb| fb.assert()).map_err(|e| KnowledgeBaseError::AddObjectError(e.to_string()))?;
            self.instances.insert((class.name.clone(), id.clone()), fact);
        }
        for (class_name, prop_name, prop, val) in static_entries {
            let fb = self.env.fact_builder(format!("{class_name}_{prop_name}")).and_then(|fb| fb.put_symbol("id", &id)).map_err(|e| KnowledgeBaseError::AddObjectError(e.to_string()))?;
            let fact = set_prop(fb, prop, val, None)?.assert().map_err(|e| KnowledgeBaseError::AddObjectError(e.to_string()))?;
            self.values.insert((class_name.to_owned(), id.clone(), prop_name.to_owned()), fact);
        }
        for (class_name, prop_name, prop, tv) in dynamic_entries {
            let fb = self.env.fact_builder(format!("{class_name}_{prop_name}")).and_then(|fb| fb.put_symbol("id", &id)).map_err(|e| KnowledgeBaseError::AddObjectError(e.to_string()))?;
            let fact = set_prop(fb, prop, &tv.value, Some(tv.timestamp))?.assert().map_err(|e| KnowledgeBaseError::AddObjectError(e.to_string()))?;
            self.values.insert((class_name.to_owned(), id.clone(), prop_name.to_owned()), fact);
        }

        self.objects.insert(id, object);
        Ok(())
    }
}

fn class_deftemplate(class: &CoCoClass) -> String {
    format!("(deftemplate {} (slot id (type SYMBOL)))", class.name)
}

fn prop_deftemplate(class: &CoCoClass, name: &str, property: &CoCoProperty, is_static: bool) -> String {
    let mut def = format!("(deftemplate {}_{} (slot id (type SYMBOL))", class.name, name);

    match property {
        CoCoProperty::Bool { default, .. } => {
            def.push_str(" (slot value (type SYMBOL) (allowed-symbols TRUE FALSE nil)");
            let def_val = match default {
                Some(true) => "TRUE",
                Some(false) => "FALSE",
                None => "nil",
            };
            write!(def, " (default {})", def_val).unwrap();
        }
        CoCoProperty::Int { default, min, max, .. } => {
            def.push_str(" (slot value (type INTEGER SYMBOL) (allowed-symbols nil)");
            match default {
                Some(v) => write!(def, " (default {})", v).unwrap(),
                None => def.push_str(" (default nil)"),
            }
            write_int_range(&mut def, *min, *max);
        }
        CoCoProperty::Float { default, min, max, .. } => {
            def.push_str(" (slot value (type FLOAT SYMBOL) (allowed-symbols nil)");
            match default {
                Some(v) => write!(def, " (default {})", fmt_float(*v)).unwrap(),
                None => def.push_str(" (default nil)"),
            }
            write_float_range(&mut def, *min, *max);
        }
        CoCoProperty::String { default, .. } => {
            def.push_str(" (slot value (type STRING SYMBOL) (allowed-symbols nil)");
            match default {
                Some(v) => write!(def, " (default {:?})", v).unwrap(),
                None => def.push_str(" (default nil)"),
            }
        }
        CoCoProperty::Symbol { default, allowed_values, .. } => {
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
        CoCoProperty::Object { default, .. } => {
            def.push_str(" (slot value (type SYMBOL)");
            match default {
                Some(v) => write!(def, " (default {})", v).unwrap(),
                None => def.push_str(" (default nil)"),
            }
        }
        CoCoProperty::BoolArray { default, .. } => {
            def.push_str(" (multislot value (type SYMBOL) (allowed-symbols TRUE FALSE)");
            if let Some(vals) = default.as_ref().filter(|v| !v.is_empty()) {
                def.push_str(" (default");
                for &b in vals {
                    def.push_str(if b { " TRUE" } else { " FALSE" });
                }
                def.push(')');
            }
        }
        CoCoProperty::IntArray { default, min, max, .. } => {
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
        CoCoProperty::FloatArray { default, min, max, .. } => {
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
        CoCoProperty::StringArray { default, .. } => {
            def.push_str(" (multislot value (type STRING)");
            if let Some(vals) = default.as_ref().filter(|v| !v.is_empty()) {
                def.push_str(" (default");
                for s in vals {
                    write!(def, " {:?}", s).unwrap();
                }
                def.push(')');
            }
        }
        CoCoProperty::SymbolArray { default, allowed_values, .. } => {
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
        CoCoProperty::ObjectArray { default, .. } => {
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

fn set_prop<S: SlotSetter>(mut setter: S, property: &CoCoProperty, value: &CoCoValue, time: Option<DateTime<Utc>>) -> Result<S, KnowledgeBaseError> {
    let err = |msg: &'static str| move |e: ClipsError| KnowledgeBaseError::SetPropertyError(format!("{msg}: {e}"));

    setter = match (property, value) {
        (CoCoProperty::Bool { .. }, CoCoValue::Bool(b)) => setter.put_symbol("value", if *b { "TRUE" } else { "FALSE" }).map_err(err("Failed to set bool value"))?,
        (CoCoProperty::Int { .. }, CoCoValue::Int(i)) => setter.put_int("value", *i).map_err(err("Failed to set int value"))?,
        (CoCoProperty::Float { .. }, CoCoValue::Float(f)) => setter.put_float("value", *f).map_err(err("Failed to set float value"))?,
        (CoCoProperty::String { .. }, CoCoValue::String(s)) => setter.put_string("value", s).map_err(err("Failed to set string value"))?,
        (CoCoProperty::Symbol { .. }, CoCoValue::Symbol(s)) => setter.put_symbol("value", s).map_err(err("Failed to set symbol value"))?,
        (CoCoProperty::Object { .. }, CoCoValue::Object(o)) => setter.put_symbol("value", o).map_err(err("Failed to set object value"))?,
        (CoCoProperty::Bool { .. } | CoCoProperty::Int { .. } | CoCoProperty::Float { .. } | CoCoProperty::String { .. } | CoCoProperty::Symbol { .. } | CoCoProperty::Object { .. }, CoCoValue::Null) => setter.put_symbol("value", "nil").map_err(err("Failed to set null value"))?,

        (CoCoProperty::BoolArray { .. }, CoCoValue::BoolArray(arr)) => {
            let bld = setter.multifield_builder(arr.len()).map_err(err("Failed to create multifield builder"))?;
            let mf = arr.iter().try_fold(bld, |b, &v| b.put_symbol(if v { "TRUE" } else { "FALSE" })).map_err(err("Failed to build bool array"))?.create();
            setter.put_multifield("value", &mf).map_err(err("Failed to set bool array value"))?
        }
        (CoCoProperty::IntArray { .. }, CoCoValue::IntArray(arr)) => {
            let bld = setter.multifield_builder(arr.len()).map_err(err("Failed to create multifield builder"))?;
            let mf = arr.iter().fold(bld, |b, &v| b.put_int(v)).create();
            setter.put_multifield("value", &mf).map_err(err("Failed to set int array value"))?
        }
        (CoCoProperty::FloatArray { .. }, CoCoValue::FloatArray(arr)) => {
            let bld = setter.multifield_builder(arr.len()).map_err(err("Failed to create multifield builder"))?;
            let mf = arr.iter().fold(bld, |b, &v| b.put_float(v)).create();
            setter.put_multifield("value", &mf).map_err(err("Failed to set float array value"))?
        }
        (CoCoProperty::StringArray { .. }, CoCoValue::StringArray(arr)) => {
            let bld = setter.multifield_builder(arr.len()).map_err(err("Failed to create multifield builder"))?;
            let mf = arr.iter().try_fold(bld, |b, s| b.put_string(s)).map_err(err("Failed to build string array"))?.create();
            setter.put_multifield("value", &mf).map_err(err("Failed to set string array value"))?
        }
        (CoCoProperty::SymbolArray { .. }, CoCoValue::SymbolArray(arr)) | (CoCoProperty::ObjectArray { .. }, CoCoValue::ObjectArray(arr)) => {
            let bld = setter.multifield_builder(arr.len()).map_err(err("Failed to create multifield builder"))?;
            let mf = arr.iter().try_fold(bld, |b, s| b.put_symbol(s)).map_err(err("Failed to build symbol/object array"))?.create();
            setter.put_multifield("value", &mf).map_err(err("Failed to set symbol/object array value"))?
        }
        (CoCoProperty::BoolArray { .. } | CoCoProperty::IntArray { .. } | CoCoProperty::FloatArray { .. } | CoCoProperty::StringArray { .. } | CoCoProperty::SymbolArray { .. } | CoCoProperty::ObjectArray { .. }, CoCoValue::Null) => {
            let mf = setter.multifield_builder(0).map_err(err("Failed to create empty multifield builder"))?.create();
            setter.put_multifield("value", &mf).map_err(err("Failed to set empty array value"))?
        }

        _ => return Err(KnowledgeBaseError::SetPropertyError("Type mismatch between property and value".to_owned())),
    };

    if let Some(t) = time {
        setter = setter.put_int("time", t.timestamp()).map_err(err("Failed to set time value"))?;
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
    // Error adding an object to the knowledge base
    AddObjectError(String),
    // Error setting a property value in the knowledge base
    SetPropertyError(String),
}
