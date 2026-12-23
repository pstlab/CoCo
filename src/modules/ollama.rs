//! Local LLM tool-calling integration module for [`CoCo`] via Ollama.
//!
//! Enabled via the `ollama` Cargo feature, this module registers the `prompt`
//! CLIPS user-defined function during [`CoCoModule::setup`] so rules can invoke
//! an Ollama `/api/chat` model with structured tool definitions automatically
//! derived from the [`CoCo`] class schema.
//!
//! # CLIPS UDF
//!
//! ```text
//! (prompt <prompt> <tool-spec> [<tool-spec> ...])
//! ```
//!
//! - `<prompt>` (`STRING`): natural-language prompt sent as the user message.
//! - `<tool-spec>` (`SYMBOL` or `MULTIFIELD`): one or more specifications
//!   defining which classes, objects, and properties are exposed as callable
//!   tools:
//!
//! | Form | Meaning |
//! | :--- | :--- |
//! | `Class` | Expose all properties of `Class` (including inherited ones) for any instance of `Class`. |
//! | `Class.prop` | Expose only `prop` on `Class` for any instance of `Class`. |
//! | `(create$ Class prop1 prop2 ...)` | Expose the listed properties on `Class` for any instance of `Class`. |
//! | `(create$ Class [prop1 ...] @ id1 id2 ...)` | Restrict the `Class` tool to an explicit allowlist of object IDs. |
//! | `object_id` / `object_id.prop` / `(create$ object_id prop1 ...)` | Pin the tool to a single known object. |
//!
//! When a tool targets a single object (either directly by `object_id` or via
//! `@` with a single valid ID), the `object_id` parameter is omitted from the
//! JSON Schema and injected automatically when applying tool calls. Otherwise,
//! `object_id` is required and constrained via `enum` to the eligible object
//! IDs.
//!
//! Tool calls returned by the model are validated fail-closed against the
//! requested targets and property allowlists before being applied
//! asynchronously via [`KnowledgeBase::set_values_from_json`].
//!
//! ```clips
//! (defrule interpret-user-request
//!     (User_utterance (id ?user) (value ?text&:(neq ?text nil)))
//!     =>
//!     (prompt ?text
//!         (create$ ?user mood)
//!         (create$ Lamp power brightness)))
//! ```
//!
//! # Example
//!
//! ```no_run
//! use coco::{CoCo, CoCoError, db::Database, modules::ollama::OllamaModule};
//!
//! async fn start_with_ollama<D: Database>(db: D) -> Result<CoCo<D>, CoCoError> {
//!     let ollama = OllamaModule::new("http://localhost:11434", "llama3.1")
//!         .with_system_prompt("Use the provided tools to update objects accurately.");
//!
//!     CoCo::builder(db).with_module(ollama).await?.build().await
//! }
//! ```

use crate::{
    CoCo, CoCoError,
    db::Database,
    kb::KnowledgeBase,
    model::{CoCoClass, CoCoProperty, CoCoPropertyKind, resolve_hierarchy},
    modules::CoCoModule,
};
use clips::{ClipsValue, Type};
use reqwest::Client;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::{
    collections::{HashMap, HashSet},
    env,
    hash::Hash,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::runtime::Handle;
use tracing::{debug, error, info, trace, warn};

/// Configuration and runtime bridge for invoking an Ollama chat model with
/// schema-derived tool calling from [`CoCo`] rules.
///
/// Construct an instance with [`OllamaModule::new`] or
/// [`OllamaModule::from_env`], customize it with the builder methods, and
/// register it via [`crate::CoCoBuilder::with_module`].
pub struct OllamaModule {
    chat_url: String,
    model: String,
    system_prompt: Option<String>,
    timeout: Option<Duration>,
    ready: Arc<AtomicBool>,
}

impl OllamaModule {
    /// Creates a new [`OllamaModule`] targeting `base_url` (for example
    /// `"http://localhost:11434"`) and `model` (for example `"llama3.1"`).
    pub fn new(base_url: impl Into<String>, model: impl Into<String>) -> Self {
        let base = base_url.into();
        let chat_url = format!("{}/api/chat", base.trim_end_matches('/'));
        Self {
            chat_url,
            model: model.into(),
            system_prompt: None,
            timeout: None,
            ready: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Sets an optional system message prepended to every `/api/chat` request.
    pub fn with_system_prompt(mut self, prompt: impl Into<String>) -> Self {
        self.system_prompt = Some(prompt.into());
        self
    }

    /// Sets an HTTP request timeout for Ollama `/api/chat` calls.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Builds an [`OllamaModule`] from environment variables.
    ///
    /// | Variable | Default | Description |
    /// | :--- | :--- | :--- |
    /// | `OLLAMA_URL` | `http://{OLLAMA_HOST}:{OLLAMA_PORT}` | Full Ollama base URL (takes precedence over host/port). |
    /// | `OLLAMA_HOST` | `"localhost"` | Fallback Ollama hostname when `OLLAMA_URL` is unset. |
    /// | `OLLAMA_PORT` | `11434` | Fallback Ollama port when `OLLAMA_URL` is unset. |
    /// | `OLLAMA_MODEL` | `"llama3.1"` | Model name passed to `/api/chat`. |
    /// | `OLLAMA_SYSTEM_PROMPT` | *(unset)* | Optional system message prepended to chat requests. |
    /// | `OLLAMA_TIMEOUT_SECS` | *(unset)* | Optional request timeout in seconds. |
    pub fn from_env() -> Self {
        let base_url = env::var("OLLAMA_URL").unwrap_or_else(|_| {
            let host = env::var("OLLAMA_HOST").unwrap_or_else(|_| "localhost".to_owned());
            let port = env::var("OLLAMA_PORT").ok().and_then(|p| p.parse::<u16>().ok()).unwrap_or(11434);
            format!("http://{host}:{port}")
        });
        let model = env::var("OLLAMA_MODEL").unwrap_or_else(|_| "llama3.1".to_owned());

        let mut module = Self::new(base_url, model);
        if let Ok(prompt) = env::var("OLLAMA_SYSTEM_PROMPT") {
            module = module.with_system_prompt(prompt);
        }
        if let Some(secs) = env::var("OLLAMA_TIMEOUT_SECS").ok().and_then(|v| v.parse::<u64>().ok()) {
            module = module.with_timeout(Duration::from_secs(secs));
        }
        module
    }
}

impl<D: Database> CoCoModule<D> for OllamaModule {
    /// Registers the `prompt` CLIPS UDF before persisted rules are compiled.
    ///
    /// Calls invoked during initial database hydration are skipped until
    /// [`CoCoModule::init`] marks the module ready.
    async fn setup(&mut self, kb: &KnowledgeBase) -> Result<(), CoCoError> {
        let mut client_builder = Client::builder();
        if let Some(timeout) = self.timeout {
            client_builder = client_builder.timeout(timeout);
        }
        let client = client_builder.build().map_err(|e| CoCoError::Module(format!("Failed to build HTTP client for Ollama: {e}")))?;

        let chat_url = self.chat_url.clone();
        let model = self.model.clone();
        let system_prompt = self.system_prompt.clone();
        let ready = Arc::clone(&self.ready);
        let kb_handle = kb.clone();
        let runtime = Handle::current();

        kb.add_udf("prompt", vec![Type::VOID], 2, u16::MAX, vec![vec![Type::STRING], vec![Type::SYMBOL, Type::MULTIFIELD]], move |_env, ctx| {
            let Some(ClipsValue::String(prompt)) = ctx.get_next_argument(Type::STRING) else {
                error!("Expected string for prompt argument in prompt UDF");
                ctx.throw_error();
                return ClipsValue::Void();
            };

            let mut specs = Vec::new();
            while ctx.has_next_argument() {
                match ctx.get_next_argument(Type::SYMBOL | Type::MULTIFIELD) {
                    Some(ClipsValue::Symbol(sym)) => specs.push(RawToolSpec::Symbol(sym)),
                    Some(ClipsValue::Multifield(mf)) => match parse_multifield_spec(mf.iter()) {
                        Ok(spec) => specs.push(spec),
                        Err(msg) => {
                            error!("{msg}");
                            ctx.throw_error();
                            return ClipsValue::Void();
                        }
                    },
                    _ => {
                        error!("Expected symbol or multifield tool spec in prompt UDF");
                        ctx.throw_error();
                        return ClipsValue::Void();
                    }
                }
            }

            if !ready.load(Ordering::Acquire) {
                debug!("Skipping prompt UDF call during startup hydration");
                return ClipsValue::Void();
            }

            let client = client.clone();
            let chat_url = chat_url.clone();
            let model = model.clone();
            let system_prompt = system_prompt.clone();
            let kb = kb_handle.clone();

            runtime.spawn(async move {
                run_prompt(kb, client, chat_url, model, system_prompt, prompt, specs).await;
            });

            ClipsValue::Void()
        })
        .await?;

        Ok(())
    }

    async fn init(self, _coco: CoCo<D>) -> Result<(), CoCoError> {
        self.ready.store(true, Ordering::Release);
        info!("OllamaModule initialized with model '{}' at {}", self.model, self.chat_url);
        Ok(())
    }
}

#[derive(Debug)]
enum RawToolSpec {
    /// Bare symbol: `Class`, `object_id`, `Class.prop`, or `object_id.prop`.
    Symbol(String),
    /// Multifield: `(create$ Target [prop1 ...] [@ id1 id2 ...])`.
    Multifield { target: String, props: Vec<String>, object_ids: Vec<String> },
}

enum ToolProperties {
    All,
    Selected(HashSet<String>),
}

impl ToolProperties {
    fn extend(&mut self, props: impl IntoIterator<Item = String>) {
        if let Self::Selected(set) = self {
            set.extend(props);
        }
    }
}

enum TargetScope {
    /// Any instance of this class (LLM chooses `object_id`).
    AnyOfClass(String),
    /// Pinned to a single object (`object_id` is omitted from the tool schema and injected by Rust).
    SingleObject(String),
    /// Restricted to an explicit subset of objects (LLM chooses `object_id` from `enum`).
    ObjectSubset(HashSet<String>),
}

struct ResolvedTool {
    target: TargetScope,
    allowed_props: HashSet<String>,
}

fn parse_multifield_spec<'a>(mut iter: impl Iterator<Item = &'a ClipsValue>) -> Result<RawToolSpec, String> {
    let Some(ClipsValue::Symbol(target)) = iter.next() else {
        return Err("Expected class or object ID symbol as first element of multifield in prompt UDF".to_owned());
    };

    let mut props = Vec::new();
    let mut object_ids = Vec::new();
    let mut reading_ids = false;

    for item in iter {
        let ClipsValue::Symbol(sym) = item else {
            return Err(format!("Expected symbol in multifield tool spec for '{target}' in prompt UDF"));
        };
        if sym == "@" {
            if reading_ids {
                return Err(format!("Duplicate '@' separator in multifield tool spec for '{target}'"));
            }
            reading_ids = true;
            continue;
        }
        if reading_ids {
            object_ids.push(sym.clone());
        } else {
            props.push(sym.clone());
        }
    }

    if reading_ids && object_ids.is_empty() {
        return Err(format!("Expected at least one object ID after '@' in tool spec for '{target}'"));
    }

    Ok(RawToolSpec::Multifield { target: target.clone(), props, object_ids })
}

async fn run_prompt(kb: KnowledgeBase, client: Client, chat_url: String, model: String, system_prompt: Option<String>, prompt: String, specs: Vec<RawToolSpec>) {
    let classes_list = match kb.get_classes().await {
        Ok(c) => c,
        Err(e) => {
            error!("Failed to load classes from knowledge base for Ollama prompt: {e}");
            return;
        }
    };
    let class_map: HashMap<String, CoCoClass> = classes_list.into_iter().map(|c| (c.name.clone(), c)).collect();

    let (tools_json, resolved_tools) = build_tools_schema(&kb, &class_map, &specs).await;
    if tools_json.is_empty() {
        warn!("No valid tools could be built for Ollama prompt (specs: {specs:?}), skipping request");
        return;
    }

    let mut messages = Vec::with_capacity(2);
    if let Some(sys) = system_prompt {
        messages.push(json!({ "role": "system", "content": sys }));
    }
    messages.push(json!({ "role": "user", "content": prompt }));

    let body = json!({
        "model": model,
        "stream": false,
        "messages": messages,
        "tools": tools_json,
    });
    trace!("Sending request to Ollama API at {chat_url}: {body}");

    let response = match client.post(&chat_url).json(&body).send().await {
        Ok(resp) => resp,
        Err(e) => {
            error!("Failed to send request to Ollama API ({chat_url}): {e}");
            return;
        }
    };

    if !response.status().is_success() {
        let status = response.status();
        let err_body = response.text().await.unwrap_or_default();
        error!("Ollama API returned {status}: {err_body}");
        return;
    }

    let parsed: ChatResponse = match response.json().await {
        Ok(p) => p,
        Err(e) => {
            error!("Failed to deserialize Ollama API response: {e}");
            return;
        }
    };

    trace!("Ollama API response done (reason: {:?}, tool_calls: {})", parsed.done_reason, parsed.message.tool_calls.len());

    if parsed.message.tool_calls.is_empty() {
        if !parsed.message.content.is_empty() {
            warn!("Ollama returned text without tool calls: {}", parsed.message.content);
        }
        return;
    }

    for call in parsed.message.tool_calls {
        apply_tool_call(&kb, call, &resolved_tools).await;
    }
}

/// Builds deterministic Ollama function-tool definitions and the validated
/// target/property allowlists actually exposed to the model.
async fn build_tools_schema(kb: &KnowledgeBase, class_map: &HashMap<String, CoCoClass>, specs: &[RawToolSpec]) -> (Vec<Value>, HashMap<String, ResolvedTool>) {
    // Keyed by (class_name, optional sorted allowlist of object IDs)
    let mut class_specs: HashMap<(String, Option<Vec<String>>), ToolProperties> = HashMap::new();
    // Keyed by direct object_id
    let mut object_specs: HashMap<String, ToolProperties> = HashMap::new();

    for spec in specs {
        match spec {
            RawToolSpec::Symbol(raw) => {
                if class_map.contains_key(raw) {
                    class_specs.insert((raw.clone(), None), ToolProperties::All);
                } else if kb.get_object(raw.clone()).await.is_ok() {
                    object_specs.insert(raw.clone(), ToolProperties::All);
                } else if let Some((lhs, prop)) = raw.split_once('.')
                    && !lhs.is_empty()
                    && !prop.is_empty()
                    && !prop.contains('.')
                {
                    if class_map.contains_key(lhs) {
                        merge_props(&mut class_specs, (lhs.to_owned(), None), [prop.to_owned()]);
                    } else if kb.get_object(lhs.to_owned()).await.is_ok() {
                        merge_props(&mut object_specs, lhs.to_owned(), [prop.to_owned()]);
                    } else {
                        warn!("Unknown class or object '{lhs}' in Ollama tool spec '{raw}', skipping");
                    }
                } else {
                    warn!("Unknown class or object '{raw}' in Ollama tool spec, skipping");
                }
            }
            RawToolSpec::Multifield { target, props, object_ids } => {
                if !object_ids.is_empty() {
                    if !class_map.contains_key(target) {
                        warn!("Restricted Ollama tool target '{target}' is not a known class, skipping");
                        continue;
                    }
                    let mut valid_ids = Vec::new();
                    for id in object_ids {
                        match kb.object_has_any_class(id.clone(), vec![target.clone()]).await {
                            Ok(true) => valid_ids.push(id.clone()),
                            Ok(false) => warn!("Object '{id}' does not belong to class '{target}', excluding from Ollama tool"),
                            Err(e) => warn!("Skipping unknown object '{id}' in Ollama tool '{target}': {e}"),
                        }
                    }
                    valid_ids.sort_unstable();
                    valid_ids.dedup();
                    if valid_ids.is_empty() {
                        warn!("No valid object IDs left for restricted Ollama tool '{target}', skipping");
                        continue;
                    }
                    if props.is_empty() {
                        class_specs.insert((target.clone(), Some(valid_ids)), ToolProperties::All);
                    } else {
                        merge_props(&mut class_specs, (target.clone(), Some(valid_ids)), props.iter().cloned());
                    }
                } else if class_map.contains_key(target) {
                    if props.is_empty() {
                        class_specs.insert((target.clone(), None), ToolProperties::All);
                    } else {
                        merge_props(&mut class_specs, (target.clone(), None), props.iter().cloned());
                    }
                } else if kb.get_object(target.clone()).await.is_ok() {
                    if props.is_empty() {
                        object_specs.insert(target.clone(), ToolProperties::All);
                    } else {
                        merge_props(&mut object_specs, target.clone(), props.iter().cloned());
                    }
                } else {
                    warn!("Unknown class or object '{target}' in Ollama tool spec, skipping");
                }
            }
        }
    }

    let mut tools_json = Vec::new();
    let mut resolved = HashMap::new();

    // 1. Class-based tools (unrestricted or restricted via `@`)
    let mut class_keys: Vec<(String, Option<Vec<String>>)> = class_specs.keys().cloned().collect();
    class_keys.sort_unstable();

    for key in class_keys {
        let (class_name, restricted_ids) = &key;
        let requested = &class_specs[&key];
        let class_def = &class_map[class_name];

        let matched = collect_hierarchy_props(&HashSet::from([class_name.clone()]), class_map, requested, class_name);
        if matched.is_empty() {
            continue;
        }

        let (target_scope, enum_ids, extra_desc, name_hint) = match restricted_ids {
            None => {
                let ids = get_sorted_instance_ids(kb, class_map, [class_name]).await;
                (TargetScope::AnyOfClass(class_name.clone()), Some(ids), None, None)
            }
            Some(ids) if ids.len() == 1 => {
                let id = ids[0].clone();
                (TargetScope::SingleObject(id.clone()), None, Some(format!("Updates {class_name} '{id}'.")), Some(ids[0].as_str()))
            }
            Some(ids) => (TargetScope::ObjectSubset(ids.iter().cloned().collect()), Some(ids.clone()), None, None),
        };

        let tool_name = alloc_tool_name(&resolved, class_name, name_hint);
        let description = combine_descriptions(extra_desc.as_deref(), class_def.description.as_deref());
        let (tool_def, allowed_props) = build_single_tool(&tool_name, description, enum_ids.as_deref(), &matched, class_map, kb).await;

        tools_json.push(tool_def);
        resolved.insert(tool_name, ResolvedTool { target: target_scope, allowed_props });
    }

    // 2. Direct object-targeted tools (always SingleObject: no `object_id` parameter)
    let mut obj_ids: Vec<String> = object_specs.keys().cloned().collect();
    obj_ids.sort_unstable();

    for object_id in obj_ids {
        let Ok(object) = kb.get_object(object_id.clone()).await else {
            continue;
        };
        let requested = &object_specs[&object_id];
        let matched = collect_hierarchy_props(&object.classes, class_map, requested, &object_id);
        if matched.is_empty() {
            continue;
        }

        let mut sorted_classes: Vec<&String> = object.classes.iter().collect();
        sorted_classes.sort_unstable();
        let primary_class = sorted_classes.first().copied().map(String::as_str).unwrap_or("object");
        let class_desc = class_map.get(primary_class).and_then(|c| c.description.as_deref());

        let tool_name = alloc_tool_name(&resolved, primary_class, Some(&object_id));
        let prefix = format!("Updates {primary_class} '{object_id}'.");
        let description = combine_descriptions(Some(&prefix), class_desc);
        let (tool_def, allowed_props) = build_single_tool(&tool_name, description, None, &matched, class_map, kb).await;

        tools_json.push(tool_def);
        resolved.insert(tool_name, ResolvedTool { target: TargetScope::SingleObject(object_id), allowed_props });
    }

    (tools_json, resolved)
}

async fn apply_tool_call(kb: &KnowledgeBase, call: ToolCall, resolved_tools: &HashMap<String, ResolvedTool>) {
    let tool_name = call.function.name;
    let Some(tool) = resolved_tools.get(&tool_name) else {
        warn!("Ollama invoked unrequested tool '{tool_name}', ignoring");
        return;
    };

    let mut args = match call.function.arguments {
        Value::Object(map) => map,
        Value::String(raw) => match serde_json::from_str(&raw) {
            Ok(map) => map,
            Err(e) => {
                warn!("Failed to parse stringified arguments for tool '{tool_name}': {e}");
                return;
            }
        },
        other => {
            warn!("Unexpected arguments payload for tool '{tool_name}': {other:?}");
            return;
        }
    };

    let object_id = match &tool.target {
        TargetScope::SingleObject(id) => {
            args.remove("object_id");
            id.clone()
        }
        TargetScope::ObjectSubset(allowed_ids) => {
            let Some(Value::String(id)) = args.remove("object_id") else {
                warn!("Tool call '{tool_name}' missing or invalid 'object_id': {args:?}");
                return;
            };
            if !allowed_ids.contains(&id) {
                warn!("Tool call '{tool_name}' targeted disallowed object '{id}', ignoring");
                return;
            }
            id
        }
        TargetScope::AnyOfClass(class_name) => {
            let Some(Value::String(id)) = args.remove("object_id") else {
                warn!("Tool call '{tool_name}' missing or invalid 'object_id': {args:?}");
                return;
            };
            match kb.object_has_any_class(id.clone(), vec![class_name.clone()]).await {
                Ok(true) => id,
                Ok(false) => {
                    warn!("Tool call '{tool_name}' targeted object '{id}' which does not belong to '{class_name}', ignoring");
                    return;
                }
                Err(e) => {
                    warn!("Tool call '{tool_name}' failed class check for object '{id}': {e}");
                    return;
                }
            }
        }
    };

    args.retain(|key, _| {
        let keep = tool.allowed_props.contains(key);
        if !keep {
            warn!("Ignoring unrequested property '{key}' in tool call '{tool_name}' for '{object_id}'");
        }
        keep
    });

    if args.is_empty() {
        debug!("Tool call '{tool_name}' for '{object_id}' produced no property updates");
        return;
    }

    trace!("Applying Ollama tool call '{tool_name}' on '{object_id}': {args:?}");
    if let Err(e) = kb.set_values_from_json(object_id.clone(), Value::Object(args), None).await {
        error!("Failed to apply Ollama tool call '{tool_name}' on '{object_id}': {e}");
    }
}

fn merge_props<K: Eq + Hash>(map: &mut HashMap<K, ToolProperties>, key: K, props: impl IntoIterator<Item = String>) {
    map.entry(key).or_insert_with(|| ToolProperties::Selected(HashSet::new())).extend(props);
}

fn collect_hierarchy_props<'a>(root_classes: &HashSet<String>, class_map: &'a HashMap<String, CoCoClass>, requested: &ToolProperties, label: &str) -> HashMap<&'a str, &'a CoCoProperty> {
    let hierarchy = match resolve_hierarchy(root_classes, class_map) {
        Ok(h) => h,
        Err(e) => {
            warn!("Failed to resolve hierarchy for Ollama tool '{label}': {e}");
            return HashMap::new();
        }
    };

    let mut matched = HashMap::new();
    for ancestor in hierarchy {
        for props in [&ancestor.static_properties, &ancestor.dynamic_properties].into_iter().flatten() {
            for (prop_name, prop) in props {
                let include = match requested {
                    ToolProperties::All => true,
                    ToolProperties::Selected(set) => set.contains(prop_name),
                };
                if include {
                    matched.insert(prop_name.as_str(), prop);
                }
            }
        }
    }

    if let ToolProperties::Selected(set) = requested {
        for missing in set.iter().filter(|p| !matched.contains_key(p.as_str())) {
            warn!("Property '{missing}' requested for Ollama tool '{label}' does not exist in its hierarchy");
        }
    }
    matched
}

async fn build_single_tool(tool_name: &str, description: Option<String>, enum_ids: Option<&[String]>, matched: &HashMap<&str, &CoCoProperty>, class_map: &HashMap<String, CoCoClass>, kb: &KnowledgeBase) -> (Value, HashSet<String>) {
    let mut params = Map::new();
    let mut required = Vec::new();

    if let Some(ids) = enum_ids {
        let mut object_id_schema = json!({
            "type": "string",
            "description": "The unique identifier of the object to update.",
        });
        apply_string_enum(&mut object_id_schema, ids);
        params.insert("object_id".to_owned(), object_id_schema);
        required.push("object_id");
    }

    let mut prop_names: Vec<&str> = matched.keys().copied().collect();
    prop_names.sort_unstable();
    for prop_name in &prop_names {
        let schema = property_to_json_schema(matched[prop_name], class_map, kb).await;
        params.insert((*prop_name).to_owned(), schema);
    }

    let mut function_def = json!({
        "name": tool_name,
        "parameters": {
            "type": "object",
            "properties": params,
            "required": required,
        },
    });
    if let Some(desc) = description {
        function_def["description"] = Value::String(desc);
    }

    let tool_def = json!({
        "type": "function",
        "function": function_def,
    });
    (tool_def, prop_names.into_iter().map(str::to_owned).collect())
}

fn alloc_tool_name(existing: &HashMap<String, ResolvedTool>, base: &str, hint: Option<&str>) -> String {
    let base = sanitize_tool_name(base);
    if !existing.contains_key(&base) {
        return base;
    }
    if let Some(h) = hint {
        let candidate = format!("{base}_{}", sanitize_tool_name(h));
        if !existing.contains_key(&candidate) {
            return candidate;
        }
    }
    for n in 2.. {
        let candidate = format!("{base}_{n}");
        if !existing.contains_key(&candidate) {
            return candidate;
        }
    }
    unreachable!()
}

fn sanitize_tool_name(s: &str) -> String {
    s.chars().map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' { c } else { '_' }).collect()
}

fn combine_descriptions(prefix: Option<&str>, class_desc: Option<&str>) -> Option<String> {
    match (prefix, class_desc) {
        (Some(p), Some(d)) => Some(format!("{p} {d}")),
        (Some(p), None) => Some(p.to_owned()),
        (None, Some(d)) => Some(d.to_owned()),
        (None, None) => None,
    }
}

async fn property_to_json_schema(prop: &CoCoProperty, class_map: &HashMap<String, CoCoClass>, kb: &KnowledgeBase) -> Value {
    let mut schema = match &prop.kind {
        CoCoPropertyKind::Bool { .. } => json!({ "type": "boolean" }),
        CoCoPropertyKind::Int { min, max, .. } => {
            let mut s = json!({ "type": "integer" });
            apply_int_bounds(&mut s, *min, *max);
            s
        }
        CoCoPropertyKind::Float { min, max, .. } => {
            let mut s = json!({ "type": "number" });
            apply_float_bounds(&mut s, *min, *max);
            s
        }
        CoCoPropertyKind::String { .. } => json!({ "type": "string" }),
        CoCoPropertyKind::Symbol { allowed_values, .. } => {
            let mut s = json!({ "type": "string" });
            if let Some(allowed) = allowed_values {
                apply_string_enum(&mut s, allowed);
            }
            s
        }
        CoCoPropertyKind::Object { classes, .. } => {
            let mut s = json!({ "type": "string" });
            let ids = get_sorted_instance_ids(kb, class_map, classes).await;
            apply_string_enum(&mut s, &ids);
            s
        }
        CoCoPropertyKind::BoolArray { .. } => json!({ "type": "array", "items": { "type": "boolean" } }),
        CoCoPropertyKind::IntArray { min, max, .. } => {
            let mut items = json!({ "type": "integer" });
            apply_int_bounds(&mut items, *min, *max);
            json!({ "type": "array", "items": items })
        }
        CoCoPropertyKind::FloatArray { min, max, .. } => {
            let mut items = json!({ "type": "number" });
            apply_float_bounds(&mut items, *min, *max);
            json!({ "type": "array", "items": items })
        }
        CoCoPropertyKind::StringArray { .. } => json!({ "type": "array", "items": { "type": "string" } }),
        CoCoPropertyKind::SymbolArray { allowed_values, .. } => {
            let mut items = json!({ "type": "string" });
            if let Some(allowed) = allowed_values {
                apply_string_enum(&mut items, allowed);
            }
            json!({ "type": "array", "items": items })
        }
        CoCoPropertyKind::ObjectArray { classes, .. } => {
            let mut items = json!({ "type": "string" });
            let ids = get_sorted_instance_ids(kb, class_map, classes).await;
            apply_string_enum(&mut items, &ids);
            json!({ "type": "array", "items": items })
        }
    };

    if let Some(desc) = &prop.description {
        schema["description"] = Value::String(desc.clone());
    }
    schema
}

fn apply_int_bounds(target: &mut Value, min: Option<i64>, max: Option<i64>) {
    if let Some(v) = min {
        target["minimum"] = json!(v);
    }
    if let Some(v) = max {
        target["maximum"] = json!(v);
    }
}

fn apply_float_bounds(target: &mut Value, min: Option<f64>, max: Option<f64>) {
    if let Some(v) = min {
        target["minimum"] = json!(v);
    }
    if let Some(v) = max {
        target["maximum"] = json!(v);
    }
}

fn apply_string_enum<I, S>(target: &mut Value, values: I)
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut sorted: Vec<String> = values.into_iter().map(|v| v.as_ref().to_owned()).collect();
    if sorted.is_empty() {
        return;
    }
    sorted.sort_unstable();
    sorted.dedup();
    target["enum"] = Value::Array(sorted.into_iter().map(Value::String).collect());
}

async fn get_sorted_instance_ids<I, S>(kb: &KnowledgeBase, class_map: &HashMap<String, CoCoClass>, classes: I) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let valid: Vec<String> = classes.into_iter().map(|c| c.as_ref().to_owned()).filter(|c| class_map.contains_key(c)).collect();
    if valid.is_empty() {
        return Vec::new();
    }
    match kb.get_objects_by_classes(valid).await {
        Ok(objects) => {
            let mut ids: Vec<String> = objects.into_iter().filter_map(|o| o.id).collect();
            ids.sort_unstable();
            ids
        }
        Err(e) => {
            warn!("Failed to load instances for Ollama schema enum: {e}");
            Vec::new()
        }
    }
}

#[derive(Deserialize)]
struct ChatResponse {
    message: Message,
    #[serde(default)]
    done_reason: Option<String>,
}

#[derive(Deserialize)]
struct Message {
    #[serde(default)]
    content: String,
    #[serde(default)]
    tool_calls: Vec<ToolCall>,
}

#[derive(Deserialize)]
struct ToolCall {
    function: FunctionCall,
}

#[derive(Deserialize)]
struct FunctionCall {
    name: String,
    arguments: Value,
}
