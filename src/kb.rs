use crate::model::{CoCoClass, CoCoObject, CoCoProperty};
use clips::{Environment, Fact};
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

#[derive(Debug)]
pub enum KnowledgeBaseError {
    // Error creating the knowledge base
    CreationError(String),
    // Error adding a class to the knowledge base
    AddClassError(String),
}
