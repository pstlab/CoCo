use crate::model::{CoCoClass, CoCoObject, CoCoProperty, CoCoPropertyKind, CoCoValue, TimedValue, resolve_hierarchy};
use clips::{ClipsError, ClipsValue, Environment, Fact, FactBuilder, FactModifier, Multifield, MultifieldBuilder, Type, UdfEnv};
use jiff::Timestamp;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet, hash_map::Entry};
use std::fmt::Write;
use std::rc::Rc;
use tokio::sync::{mpsc, oneshot};
use tracing::{error, info};

struct State {
    classes: HashMap<String, CoCoClass>,
    objects: HashMap<String, CoCoObject>,

    instances: HashMap<String, HashMap<String, Fact>>, // class name -> object id -> fact
    values: HashMap<(String, String, String), Fact>,   // class name -> object id -> property name -> fact

    tx: mpsc::UnboundedSender<KnowledgeBaseEvent>,
}

impl State {
    fn new(tx: mpsc::UnboundedSender<KnowledgeBaseEvent>) -> Self {
        Self {
            classes: HashMap::new(),
            objects: HashMap::new(),

            instances: HashMap::new(),
            values: HashMap::new(),

            tx,
        }
    }

    fn create_class(&mut self, env: &mut Environment, class: CoCoClass) -> Result<(), KnowledgeBaseError> {
        match self.classes.entry(class.name.clone()) {
            Entry::Occupied(_) => Err(KnowledgeBaseError::AddClassError(format!("Class {} already exists", class.name))),
            Entry::Vacant(e) => {
                env.build(class_deftemplate(&class)).map_err(|e| KnowledgeBaseError::AddClassError(e.to_string()))?;
                if let Some(static_props) = &class.static_properties {
                    for (name, prop) in static_props {
                        env.build(prop_deftemplate(&class, name, prop, true)).map_err(|e| KnowledgeBaseError::AddClassError(e.to_string()))?;
                    }
                }
                if let Some(dynamic_props) = &class.dynamic_properties {
                    for (name, prop) in dynamic_props {
                        env.build(prop_deftemplate(&class, name, prop, false)).map_err(|e| KnowledgeBaseError::AddClassError(e.to_string()))?;
                    }
                }
                e.insert(class);
                Ok(())
            }
        }
    }

    fn create_object(&mut self, env: &mut Environment, mut object: CoCoObject) -> Result<(), KnowledgeBaseError> {
        let id = object.id.as_deref().filter(|s| !s.is_empty()).ok_or_else(|| KnowledgeBaseError::AddObjectError("Object must have a non-empty id".to_owned()))?.to_owned();

        if self.objects.contains_key(&id) {
            return Err(KnowledgeBaseError::AddObjectError(format!("Object with id {} already exists", id)));
        }
        if object.classes.is_empty() {
            return Err(KnowledgeBaseError::AddObjectError("Object must belong to at least one class".to_owned()));
        }

        let now = Timestamp::now();
        for class in resolve_hierarchy(&object.classes, &self.classes).map_err(|e| KnowledgeBaseError::AddObjectError(e.to_string()))? {
            assert_class_facts(env, &mut self.instances, &mut self.values, class, &id, &mut object, now)?;
        }
        self.objects.insert(id, object);
        Ok(())
    }

    fn add_class_to_object(&mut self, env: &mut Environment, object_id: &str, class_name: &str) -> Result<(), KnowledgeBaseError> {
        let object = self.objects.get_mut(object_id).ok_or_else(|| KnowledgeBaseError::ObjectNotFound(format!("Object with id {} not found", object_id)))?;
        if object.classes.contains(class_name) {
            return Err(KnowledgeBaseError::AddClassError(format!("Object with id {} already belongs to class {}", object_id, class_name)));
        }
        if !self.classes.contains_key(class_name) {
            return Err(KnowledgeBaseError::ClassNotFound(format!("Class {} not found", class_name)));
        }

        let now = Timestamp::now();
        for class in resolve_hierarchy(&HashSet::from([class_name.to_string()]), &self.classes).map_err(|e| KnowledgeBaseError::AddClassError(e.to_string()))? {
            assert_class_facts(env, &mut self.instances, &mut self.values, class, object_id, object, now)?;
        }
        object.classes.insert(class_name.to_string());
        let _ = self.tx.send(KnowledgeBaseEvent::AddedClass(object_id.to_string(), class_name.to_string()));
        Ok(())
    }

    fn set_values<E: FactEnv>(&mut self, env: &mut E, object_id: &str, properties: &HashMap<String, CoCoValue>, timestamp: Option<Timestamp>) -> Result<(), KnowledgeBaseError> {
        let object = self.objects.get_mut(object_id).ok_or_else(|| KnowledgeBaseError::ObjectNotFound(format!("Object with id {} not found", object_id)))?;

        let now = timestamp.unwrap_or_else(Timestamp::now);
        let mut props = HashMap::new();
        let mut vals = HashMap::new();

        for class in resolve_hierarchy(&object.classes, &self.classes).map_err(|e| KnowledgeBaseError::SetPropertyError(e.to_string()))? {
            if let Some(static_props) = &class.static_properties {
                for (prop_name, prop) in static_props {
                    if let Some(value) = properties.get(prop_name) {
                        let key = (class.name.clone(), object_id.to_owned(), prop_name.clone());
                        let fact = self.values.get(&key).ok_or_else(|| KnowledgeBaseError::SetPropertyError(format!("Fact for property {} of object {} not found", prop_name, object_id)))?;
                        let mut modifier = env.fact_modifier(fact).map_err(|e| KnowledgeBaseError::SetPropertyError(e.to_string()))?;
                        modifier = set_prop(modifier, &prop.kind, value, None)?;
                        let fact = modifier.modify().map_err(|e| KnowledgeBaseError::SetPropertyError(e.to_string()))?;
                        object.properties.get_or_insert_with(HashMap::new).insert(prop_name.clone(), value.clone());
                        props.insert(prop_name.clone(), value.clone());
                        self.values.insert(key, fact);
                    }
                }
            }
            if let Some(dynamic_props) = &class.dynamic_properties {
                for (prop_name, prop) in dynamic_props {
                    if let Some(value) = properties.get(prop_name) {
                        let key = (class.name.clone(), object_id.to_owned(), prop_name.clone());
                        let fact = self.values.get(&key).ok_or_else(|| KnowledgeBaseError::SetPropertyError(format!("Fact for property {} of object {} not found", prop_name, object_id)))?;
                        let mut modifier = env.fact_modifier(fact).map_err(|e| KnowledgeBaseError::SetPropertyError(e.to_string()))?;
                        modifier = set_prop(modifier, &prop.kind, value, Some(now))?;
                        let fact = modifier.modify().map_err(|e| KnowledgeBaseError::SetPropertyError(e.to_string()))?;
                        object.values.get_or_insert_with(HashMap::new).insert(prop_name.clone(), TimedValue { value: value.clone(), timestamp: now });
                        vals.insert(prop_name.clone(), value.clone());
                        self.values.insert(key, fact);
                    }
                }
            }
        }

        if !props.is_empty() {
            let _ = self.tx.send(KnowledgeBaseEvent::UpdatedProperties(object_id.to_string(), props));
        }
        if !vals.is_empty() {
            let _ = self.tx.send(KnowledgeBaseEvent::UpdatedValues(object_id.to_string(), vals, now));
        }

        Ok(())
    }

    fn resolve_clips_values(&self, object_id: &str, raw: &HashMap<String, ClipsValue>) -> Result<HashMap<String, CoCoValue>, KnowledgeBaseError> {
        let object = self.objects.get(object_id).ok_or_else(|| KnowledgeBaseError::ObjectNotFound(format!("Object with id {} not found", object_id)))?;

        let mut out = HashMap::with_capacity(raw.len());
        for class in resolve_hierarchy(&object.classes, &self.classes).map_err(|e| KnowledgeBaseError::SetPropertyError(e.to_string()))? {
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

    fn get_objects(&self, class_names: &[String]) -> Result<Vec<CoCoObject>, KnowledgeBaseError> {
        let mut ids = HashSet::new();
        for class_name in class_names {
            if !self.classes.contains_key(class_name) {
                return Err(KnowledgeBaseError::ClassNotFound(format!("Class {} not found", class_name)));
            }
            if let Some(class_instances) = self.instances.get(class_name) {
                ids.extend(class_instances.keys().map(String::as_str));
            }
        }
        Ok(ids.into_iter().filter_map(|id| self.objects.get(id).cloned()).collect())
    }
}

#[derive(Clone)]
pub struct KnowledgeBase {
    command_tx: mpsc::UnboundedSender<KBCommand>,
}

impl KnowledgeBase {
    pub fn new() -> (Self, mpsc::UnboundedReceiver<KnowledgeBaseEvent>) {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (event_tx, event_rx) = mpsc::unbounded_channel();

        info!("Starting CLIPS knowledge base");
        tokio::task::spawn_blocking(move || {
            let mut env = Environment::new().expect("Failed to create CLIPS environment");
            let state = Rc::new(RefCell::new(State::new(event_tx)));

            let udf_state = Rc::clone(&state);
            env.add_udf("set-values", vec![Type::VOID], 3, u16::MAX, vec![vec![], vec![Type::SYMBOL], vec![Type::SYMBOL, Type::INTEGER]], move |env, ctx| {
                let object_id = match ctx.get_next_argument(Type::SYMBOL) {
                    Some(ClipsValue::Symbol(s)) => s.to_string(),
                    _ => {
                        error!("Expected symbol for object ID argument in set-values UDF");
                        return ClipsValue::Void();
                    }
                };

                let (timestamp, mut first_prop) = match ctx.get_next_argument(Type::INTEGER | Type::SYMBOL) {
                    Some(ClipsValue::Integer(i)) => match Timestamp::from_millisecond(i) {
                        Ok(ts) => (ts, None),
                        Err(e) => {
                            error!("Invalid timestamp ({i}) in set-values UDF: {e}");
                            return ClipsValue::Void();
                        }
                    },
                    Some(ClipsValue::Symbol(prop)) => (Timestamp::now(), Some(prop)),
                    _ => {
                        error!("Expected integer (timestamp) or symbol (property name) in set-values UDF");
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
                                    return ClipsValue::Void();
                                }
                            }
                        }
                    };

                    let Some(val) = ctx.get_next_argument(Type::BOOLEAN | Type::INTEGER | Type::FLOAT | Type::STRING | Type::SYMBOL | Type::MULTIFIELD) else {
                        error!("Missing value for property '{prop_name}' in set-values UDF");
                        return ClipsValue::Void();
                    };

                    raw_props.insert(prop_name, val);
                }

                if raw_props.is_empty() {
                    error!("No property/value pairs provided in set-values UDF");
                    return ClipsValue::Void();
                }

                let mut state = udf_state.borrow_mut();
                let properties = match state.resolve_clips_values(&object_id, &raw_props) {
                    Ok(p) => p,
                    Err(e) => {
                        error!("Failed to convert values for '{object_id}' in set-values UDF: {e:?}");
                        return ClipsValue::Void();
                    }
                };

                if let Err(e) = state.set_values(env, &object_id, &properties, Some(timestamp)) {
                    error!("Failed to set values for '{object_id}' in set-values UDF: {e:?}");
                }

                ClipsValue::Void()
            })
            .expect("Failed to register set-values UDF");

            while let Some(cmd) = rx.blocking_recv() {
                match cmd {
                    KBCommand::CreateClass(class, reply) => {
                        let res = state.borrow_mut().create_class(&mut env, class);
                        if res.is_ok() {
                            let _ = env.run(-1);
                        }
                        let _ = reply.send(res);
                    }
                    KBCommand::GetClasses(reply) => {
                        let _ = reply.send(state.borrow().classes.values().cloned().collect());
                    }
                    KBCommand::GetClass(name, reply) => {
                        let _ = reply.send(state.borrow().classes.get(&name).ok_or_else(|| KnowledgeBaseError::ClassNotFound(format!("Class {} not found", name))).cloned());
                    }
                    KBCommand::CreateObject(object, reply) => {
                        let res = state.borrow_mut().create_object(&mut env, object);
                        if res.is_ok() {
                            let _ = env.run(-1);
                        }
                        let _ = reply.send(res);
                    }
                    KBCommand::GetAllObjects(reply) => {
                        let _ = reply.send(state.borrow().objects.values().cloned().collect());
                    }
                    KBCommand::GetObject(id, reply) => {
                        let _ = reply.send(state.borrow().objects.get(&id).ok_or_else(|| KnowledgeBaseError::ObjectNotFound(format!("Object with id {} not found", id))).cloned());
                    }
                    KBCommand::GetObjects(class_names, reply) => {
                        let _ = reply.send(state.borrow().get_objects(&class_names));
                    }
                    KBCommand::AddClassToObject(object_id, class_name, reply) => {
                        let res = state.borrow_mut().add_class_to_object(&mut env, &object_id, &class_name);
                        if res.is_ok() {
                            let _ = env.run(-1);
                        }
                        let _ = reply.send(res);
                    }
                    KBCommand::SetValues(object_id, properties, timestamp, reply) => {
                        let res = state.borrow_mut().set_values(&mut env, &object_id, &properties, timestamp);
                        if res.is_ok() {
                            let _ = env.run(-1);
                        }
                        let _ = reply.send(res);
                    }
                }
            }
        });

        (Self { command_tx: tx }, event_rx)
    }
}

fn assert_class_facts(env: &mut Environment, instances: &mut HashMap<String, HashMap<String, Fact>>, values: &mut HashMap<(String, String, String), Fact>, class: &CoCoClass, object_id: &str, object: &mut CoCoObject, now: Timestamp) -> Result<(), KnowledgeBaseError> {
    if instances.get(&class.name).is_some_and(|m| m.contains_key(object_id)) {
        return Ok(());
    }

    let fact = env.fact_builder(&class.name).and_then(|fb| fb.put_symbol("id", object_id)).and_then(|fb| fb.assert()).map_err(|e| KnowledgeBaseError::AddObjectError(e.to_string()))?;
    instances.entry(class.name.clone()).or_insert_with(HashMap::new).insert(object_id.to_owned(), fact);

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

trait FactEnv {
    fn fact_modifier(&mut self, fact: &Fact) -> Result<FactModifier<'_>, ClipsError>;
}

impl FactEnv for Environment {
    fn fact_modifier(&mut self, fact: &Fact) -> Result<FactModifier<'_>, ClipsError> {
        Environment::fact_modifier(self, fact)
    }
}

impl FactEnv for UdfEnv<'_> {
    fn fact_modifier(&mut self, fact: &Fact) -> Result<FactModifier<'_>, ClipsError> {
        UdfEnv::fact_modifier(self, fact)
    }
}

fn clips_to_coco(kind: &CoCoPropertyKind, val: &ClipsValue) -> Result<CoCoValue, KnowledgeBaseError> {
    let mismatch = || KnowledgeBaseError::SetPropertyError(format!("Type mismatch: expected {:?}, got {:?}", kind, val));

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

#[derive(Debug)]
enum KBCommand {
    CreateClass(CoCoClass, oneshot::Sender<Result<(), KnowledgeBaseError>>),
    GetClasses(oneshot::Sender<Vec<CoCoClass>>),
    GetClass(String, oneshot::Sender<Result<CoCoClass, KnowledgeBaseError>>),
    CreateObject(CoCoObject, oneshot::Sender<Result<(), KnowledgeBaseError>>),
    GetAllObjects(oneshot::Sender<Vec<CoCoObject>>),
    GetObject(String, oneshot::Sender<Result<CoCoObject, KnowledgeBaseError>>),
    GetObjects(Vec<String>, oneshot::Sender<Result<Vec<CoCoObject>, KnowledgeBaseError>>),
    AddClassToObject(String, String, oneshot::Sender<Result<(), KnowledgeBaseError>>),                                 // (object_id, class_name)
    SetValues(String, HashMap<String, CoCoValue>, Option<Timestamp>, oneshot::Sender<Result<(), KnowledgeBaseError>>), // (object_id, properties, timestamp)
}

#[derive(Debug)]
pub enum KnowledgeBaseEvent {
    AddedClass(String, String),                                   // (object_id, class_name)
    UpdatedProperties(String, HashMap<String, CoCoValue>),        // (object_id, properties)
    UpdatedValues(String, HashMap<String, CoCoValue>, Timestamp), // (object_id, value, timestamp)
}
