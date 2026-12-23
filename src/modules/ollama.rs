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
//! (prompt <prompt> <tools-json>)
//! ```
//!
//! - `<prompt>` (`STRING`): natural-language prompt sent as the user message.
//! - `<tools-json>` (`STRING`): JSON object mapping class names to arrays of
//!   exposed property names, e.g. `{"Thermostat": ["target_temp", "mode"]}`.
//!
//! Each entry in `<tools-json>` is compiled into an Ollama function tool named
//! after the class, with a required `object_id` parameter (constrained to
//! existing instances of that class) and JSON Schema parameters derived from
//! the class's static and dynamic properties (including inherited ones).
//!
//! Tool calls returned by the model are validated against the requested class
//! and property allowlist and applied asynchronously via
//! [`KnowledgeBase::set_values_from_json`].
//!
//! ```clips
//! (defrule interpret-user-request
//!     (User_utterance (id ?id) (value ?text&:(neq ?text nil)))
//!     =>
//!     (prompt ?text "{\"Lamp\": [\"power\", \"brightness\"]}"))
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

        kb.add_udf("prompt", vec![Type::VOID], 2, 2, vec![vec![Type::STRING], vec![Type::STRING]], move |_env, ctx| {
            let Some(ClipsValue::String(prompt)) = ctx.get_next_argument(Type::STRING) else {
                error!("Expected string for prompt argument in prompt UDF");
                ctx.throw_error();
                return ClipsValue::Void();
            };
            let Some(ClipsValue::String(tools_raw)) = ctx.get_next_argument(Type::STRING) else {
                error!("Expected string for tools JSON argument in prompt UDF");
                ctx.throw_error();
                return ClipsValue::Void();
            };

            let requested_tools: HashMap<String, HashSet<String>> = match serde_json::from_str(&tools_raw) {
                Ok(t) => t,
                Err(e) => {
                    error!("Failed to parse tools JSON in prompt UDF: {e}");
                    ctx.throw_error();
                    return ClipsValue::Void();
                }
            };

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
                run_prompt(kb, client, chat_url, model, system_prompt, prompt, requested_tools).await;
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

async fn run_prompt(kb: KnowledgeBase, client: Client, chat_url: String, model: String, system_prompt: Option<String>, prompt: String, requested_tools: HashMap<String, HashSet<String>>) {
    let classes_list = match kb.get_classes().await {
        Ok(c) => c,
        Err(e) => {
            error!("Failed to load classes from knowledge base for Ollama prompt: {e}");
            return;
        }
    };
    let class_map: HashMap<String, CoCoClass> = classes_list.into_iter().map(|c| (c.name.clone(), c)).collect();

    let (tools_json, allowed_props) = build_tools_schema(&kb, &class_map, &requested_tools).await;
    if tools_json.is_empty() {
        warn!("No valid tools could be built for Ollama prompt (requested: {:?}), skipping request", requested_tools.keys());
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
        apply_tool_call(&kb, call, &allowed_props).await;
    }
}

/// Builds deterministic Ollama function-tool definitions and the validated
/// allowlist of `(class -> {property_names})` actually exposed to the model.
async fn build_tools_schema(kb: &KnowledgeBase, class_map: &HashMap<String, CoCoClass>, requested_tools: &HashMap<String, HashSet<String>>) -> (Vec<Value>, HashMap<String, HashSet<String>>) {
    let mut class_names: Vec<&String> = requested_tools.keys().collect();
    class_names.sort_unstable();

    let mut tools_json = Vec::new();
    let mut allowed_props = HashMap::new();

    for class_name in class_names {
        let Some(class_def) = class_map.get(class_name) else {
            warn!("Requested Ollama tool class '{class_name}' does not exist, skipping");
            continue;
        };

        let hierarchy = match resolve_hierarchy(&HashSet::from([class_name.clone()]), class_map) {
            Ok(h) => h,
            Err(e) => {
                warn!("Failed to resolve hierarchy for Ollama tool class '{class_name}': {e}");
                continue;
            }
        };

        let requested = &requested_tools[class_name];
        let mut matched: HashMap<&str, &CoCoProperty> = HashMap::new();
        for ancestor in hierarchy {
            for props in [&ancestor.static_properties, &ancestor.dynamic_properties].into_iter().flatten() {
                for (prop_name, prop) in props {
                    if requested.contains(prop_name) {
                        matched.insert(prop_name.as_str(), prop);
                    }
                }
            }
        }

        for missing in requested.iter().filter(|p| !matched.contains_key(p.as_str())) {
            warn!("Property '{missing}' requested for Ollama tool '{class_name}' does not exist in its hierarchy");
        }

        if matched.is_empty() {
            continue;
        }

        let mut object_id_schema = json!({
            "type": "string",
            "description": "The unique identifier of the object to update.",
        });
        let instance_ids = get_sorted_instance_ids(kb, class_map, [class_name]).await;
        apply_string_enum(&mut object_id_schema, &instance_ids);

        let mut params = Map::new();
        params.insert("object_id".to_owned(), object_id_schema);

        let mut prop_names: Vec<&str> = matched.keys().copied().collect();
        prop_names.sort_unstable();
        for prop_name in &prop_names {
            let schema = property_to_json_schema(matched[prop_name], class_map, kb).await;
            params.insert((*prop_name).to_owned(), schema);
        }

        let mut function_def = json!({
            "name": class_def.name,
            "parameters": {
                "type": "object",
                "properties": params,
                "required": ["object_id"],
            },
        });
        if let Some(desc) = &class_def.description {
            function_def["description"] = Value::String(desc.clone());
        }

        tools_json.push(json!({
            "type": "function",
            "function": function_def,
        }));
        allowed_props.insert(class_name.clone(), prop_names.into_iter().map(str::to_owned).collect());
    }

    (tools_json, allowed_props)
}

async fn apply_tool_call(kb: &KnowledgeBase, call: ToolCall, allowed_props: &HashMap<String, HashSet<String>>) {
    let class_name = call.function.name;
    let Some(allowed) = allowed_props.get(&class_name) else {
        warn!("Ollama invoked unrequested tool '{class_name}', ignoring");
        return;
    };

    let mut args = match call.function.arguments {
        Value::Object(map) => map,
        Value::String(raw) => match serde_json::from_str(&raw) {
            Ok(map) => map,
            Err(e) => {
                warn!("Failed to parse stringified arguments for tool '{class_name}': {e}");
                return;
            }
        },
        other => {
            warn!("Unexpected arguments payload for tool '{class_name}': {other:?}");
            return;
        }
    };

    let Some(Value::String(object_id)) = args.remove("object_id") else {
        warn!("Tool call '{class_name}' missing or invalid 'object_id': {args:?}");
        return;
    };

    match kb.object_has_any_class(object_id.clone(), vec![class_name.clone()]).await {
        Ok(true) => {}
        Ok(false) => {
            warn!("Tool call '{class_name}' targeted object '{object_id}' which does not belong to '{class_name}', ignoring");
            return;
        }
        Err(e) => {
            warn!("Tool call '{class_name}' failed class check for object '{object_id}': {e}");
            return;
        }
    }

    args.retain(|key, _| {
        let keep = allowed.contains(key);
        if !keep {
            warn!("Ignoring unrequested property '{key}' in tool call '{class_name}' for '{object_id}'");
        }
        keep
    });

    if args.is_empty() {
        debug!("Tool call '{class_name}' for '{object_id}' produced no property updates");
        return;
    }

    trace!("Applying Ollama tool call '{class_name}' on '{object_id}': {args:?}");
    if let Err(e) = kb.set_values_from_json(object_id.clone(), Value::Object(args), None).await {
        error!("Failed to apply Ollama tool call '{class_name}' on '{object_id}': {e}");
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
