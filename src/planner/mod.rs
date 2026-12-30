//! Pluggable automated planning and execution subsystem (the *abduction* layer
//! of [`crate::CoCo`]).
//!
//! Backends implement [`Planner`] (a `Send + Sync` factory registered on
//! [`crate::CoCoBuilder`]) and [`PlanSession`] (a `Send` handle to a live plan
//! instance that emits [`SessionEvent`]s on state transitions and live updates).
//! Multiple backends can coexist in the same [`crate::CoCo`] instance,
//! dispatched by [`CoCoDomain::kind`] (for example, `"riddle"` for
//! [`consonance::ConsonancePlanner`] or `"pddl"` for a classical planner).
//!
//! # CLIPS Templates
//!
//! - `(planner (name <sym|str>) (state idle|reasoning|ready|executing|replanning|executed|inconsistent|aborted|error) (error <str>))`
//! - `(planner-task (planner <sym|str>) (id <int>) (predicate <str>) (timeline <sym|str>) (args <k1> <v1> ...) (state pending|executing|completed|failed))`
//! - `(planner-task-request (planner <sym|str>) (id <int>) (action start|end) (predicate <str>) (timeline <sym|str>) (args <k1> <v1> ...) (tick <int>))`
//!
//! # CLIPS UDFs
//!
//! - `(planner-create <name> <domain-name|kind|script> [<problem|script>] [<predicates-mf>])`
//! - `(planner-tell <name> <fragment>)`
//! - `(planner-start <name>)`
//! - `(planner-stop <name>)`
//! - `(planner-task-start <name> <task-id>)`
//! - `(planner-task-end <name> <task-id>)`
//! - `(planner-task-delay <name> <task-id> [<delta>])`
//! - `(planner-task-fail <name> <task-id> [<scope: predicate-args|atom>])`

use crate::{
    kb::{KnowledgeBase, KnowledgeBaseError},
    model::CoCoDomain,
};
use clips::{ClipsValue, Type};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    error, fmt,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, error, warn};

/// Timeline-based [`Planner`] implementation powered by `consonance` (RiDDLe).
#[cfg(feature = "consonance")]
pub mod consonance;

const PLANNER_TEMPLATE: &str = r#"
(deftemplate planner
    (slot name (type SYMBOL STRING))
    (slot state (type SYMBOL)
          (allowed-symbols idle reasoning ready executing replanning executed inconsistent aborted error))
    (slot error (type STRING) (default "")))
"#;

const PLANNER_TASK_TEMPLATE: &str = r#"
(deftemplate planner-task
    (slot planner (type SYMBOL STRING))
    (slot id (type INTEGER))
    (slot predicate (type STRING))
    (slot timeline (type SYMBOL STRING) (default nil))
    (multislot args)
    (slot state (type SYMBOL)
          (allowed-symbols pending executing completed failed)))
"#;

const PLANNER_TASK_REQUEST_TEMPLATE: &str = r#"
(deftemplate planner-task-request
    (slot planner (type SYMBOL STRING))
    (slot id (type INTEGER))
    (slot action (type SYMBOL) (allowed-symbols start end))
    (slot predicate (type STRING))
    (slot timeline (type SYMBOL STRING) (default nil))
    (multislot args)
    (slot tick (type INTEGER)))
"#;

/// Errors returned by [`Planner`] backends and the planning runtime.
#[derive(Debug)]
pub enum PlannerError {
    /// No [`Planner`] backend is registered for the requested domain kind.
    UnknownKind(String),
    /// Referenced a [`CoCoDomain`] name that does not exist.
    DomainNotFound(String),
    /// Attempted to register a [`CoCoDomain`] whose name already exists.
    DomainAlreadyExists(String),
    /// Referenced a live planner instance that does not exist.
    PlannerNotFound(String),
    /// Domain source failed validation or parsing.
    InvalidDomain(String),
    /// Problem or incremental fragment failed parsing or initialization.
    InvalidProblem(String),
    /// The planning problem has no feasible solution.
    Inconsistent,
    /// Search exceeded the configured timeout.
    Timeout,
    /// Search was cooperatively cancelled.
    Cancelled,
    /// Backend-specific runtime or execution error.
    Execution(String),
    /// The background planner coordinator stopped and closed its channel.
    ChannelClosed,
}

impl fmt::Display for PlannerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownKind(k) => write!(f, "No planner backend registered for kind '{k}'"),
            Self::DomainNotFound(d) => write!(f, "Planning domain '{d}' not found"),
            Self::DomainAlreadyExists(d) => write!(f, "Planning domain '{d}' already exists"),
            Self::PlannerNotFound(p) => write!(f, "Planner instance '{p}' not found"),
            Self::InvalidDomain(msg) => write!(f, "Invalid planning domain: {msg}"),
            Self::InvalidProblem(msg) => write!(f, "Invalid planning problem: {msg}"),
            Self::Inconsistent => write!(f, "Planning problem is inconsistent"),
            Self::Timeout => write!(f, "Planner timed out"),
            Self::Cancelled => write!(f, "Planner was cancelled"),
            Self::Execution(msg) => write!(f, "Planner execution error: {msg}"),
            Self::ChannelClosed => write!(f, "Planner coordinator channel closed"),
        }
    }
}

impl error::Error for PlannerError {}

/// Lifecycle state of a live planner instance, mirrored into CLIPS
/// `(planner (state ...))` and emitted in [`PlannerEvent`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PlannerState {
    Idle,
    Reasoning,
    Ready,
    Executing,
    Replanning,
    Executed,
    Inconsistent,
    Aborted,
    Error,
}

impl PlannerState {
    fn as_symbol(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Reasoning => "reasoning",
            Self::Ready => "ready",
            Self::Executing => "executing",
            Self::Replanning => "replanning",
            Self::Executed => "executed",
            Self::Inconsistent => "inconsistent",
            Self::Aborted => "aborted",
            Self::Error => "error",
        }
    }
}

/// Lifecycle state of a single dispatchable [`PlanTask`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TaskState {
    Pending,
    Executing,
    Completed,
    Failed,
}

impl TaskState {
    fn as_symbol(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Executing => "executing",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }
}

/// Scalar argument value attached to a [`PlanTask`].
#[derive(Debug, Clone, PartialEq)]
pub enum TaskValue {
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
    Symbol(String),
    Null,
}

/// Backend-independent representation of a dispatchable action or atom in a plan.
#[derive(Debug, Clone)]
pub struct PlanTask {
    pub id: usize,
    pub predicate: String,
    pub timeline: Option<String>,
    pub args: Vec<(String, TaskValue)>,
    pub state: TaskState,
}

/// Outcome of propagating a live execution event into a [`PlanSession`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecOutcome {
    /// The event was absorbed within the current plan without conflicts.
    Applied,
    /// The event invalidated the current plan; replanning is required.
    NeedsReplan,
}

/// Scope of pruning applied when a task fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailScope {
    /// Disables only the failed task instance.
    AtomOnly,
    /// Forbids regenerating any task with the same predicate and argument values.
    PredicateArgs,
}

/// Configuration passed to [`Planner::spawn_session`].
#[derive(Debug, Clone)]
pub struct SessionConfig {
    /// Logical instance name (usable as thread name or log tag).
    pub name: String,
    /// Predicate/action names dispatched as CLIPS tasks (empty = dispatch all active tasks).
    pub dispatch_predicates: Vec<String>,
    /// Optional timeout applied to each `solve` and `replan` call.
    pub solve_timeout: Option<Duration>,
}

/// Asynchronous events emitted by a [`PlanSession`] back to the coordinator.
#[derive(Debug, Clone)]
pub enum SessionEvent {
    /// The session transitioned to a new [`PlannerState`].
    StateChanged { state: PlannerState, tasks: Option<Vec<PlanTask>>, error: Option<String>, plan: Option<Value> },
    /// A live execution update modified the plan while keeping the same state.
    PlanUpdated { tasks: Vec<PlanTask>, plan: Value },
}

/// Summary of a live planner instance.
#[derive(Clone, Debug, Serialize)]
pub struct PlannerSummary {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub domain: Option<String>,
    pub kind: String,
    pub state: PlannerState,
}

/// Detailed view of a live planner instance including its latest JSON snapshot.
#[derive(Clone, Debug, Serialize)]
pub struct PlannerSnapshot {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub domain: Option<String>,
    pub kind: String,
    pub state: PlannerState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub plan: Option<Value>,
}

/// Asynchronous state-change event emitted by the planner coordinator.
#[derive(Clone, Debug)]
pub enum PlannerEvent {
    /// A planner instance changed state or updated its live execution snapshot.
    Updated(PlannerSnapshot),
}

/// Pluggable planning backend factory.
///
/// Implementations are `Send + Sync + 'static` and produce [`PlanSession`]
/// handles that encapsulate their own execution strategy (for example, a
/// dedicated OS worker thread for `!Send` solvers like `consonance`, or an
/// async task for `Send` solvers).
pub trait Planner: Send + Sync + 'static {
    /// Unique identifier for the planning language/backend (e.g., `"riddle"`, `"pddl"`).
    fn kind(&self) -> &str;

    /// Validates a domain source string before persistence.
    fn validate_domain(&self, content: &str) -> Result<(), PlannerError>;

    /// Spawns a new [`PlanSession`] configured by `config`, forwarding all
    /// asynchronous lifecycle and plan updates to `on_event`.
    fn spawn_session(&self, config: SessionConfig, on_event: Box<dyn Fn(SessionEvent) + Send + 'static>) -> Box<dyn PlanSession>;
}

/// Thread-safe handle to a single live planning session.
pub trait PlanSession: Send {
    /// Returns the latest observed [`PlannerState`] without blocking search.
    fn state(&self) -> PlannerState;

    /// Loads `domain` (and optional `problem` fragment) and starts solving asynchronously.
    fn solve(&self, domain: &str, problem: Option<&str>);

    /// Injects an incremental fragment (new goals, facts, or constraints) and
    /// triggers solving or replanning from `now`.
    fn tell(&self, fragment: &str, now: i64);

    /// Transitions a `Ready` plan into `Executing` (or `Executed` if empty).
    fn start_execution(&self);

    /// Triggers replanning from `now`.
    fn replan(&self, now: i64);

    /// Marks task `id` as failed with `scope` and triggers replanning from `now`.
    fn fail_and_replan(&self, id: usize, scope: FailScope, now: i64);

    /// Cancels any in-flight search and terminates the session cleanly.
    fn stop(&self);

    /// Returns dispatchable `Executing` tasks eligible to end at `tick`.
    fn due_ends(&self, tick: i64) -> Vec<PlanTask>;

    /// Returns dispatchable `Pending` tasks eligible to start at `tick`.
    fn due_starts(&self, tick: i64) -> Vec<PlanTask>;

    /// Records the actual start tick of task `id`.
    fn start_task(&self, id: usize, tick: i64) -> Result<ExecOutcome, PlannerError>;

    /// Records the actual end tick of task `id`.
    fn end_task(&self, id: usize, tick: i64) -> Result<ExecOutcome, PlannerError>;

    /// Delays the start of task `id` to at least `min_tick`.
    fn delay_start(&self, id: usize, min_tick: i64) -> Result<ExecOutcome, PlannerError>;

    /// Delays the end of task `id` to at least `min_tick`.
    fn delay_end(&self, id: usize, min_tick: i64) -> Result<ExecOutcome, PlannerError>;

    /// Returns the current JSON snapshot, or `None` while busy solving/replanning or stopped.
    fn to_json(&self) -> Option<Value>;
}

/// Runtime configuration for the planner coordinator.
#[derive(Clone, Debug)]
pub(crate) struct PlannerConfig {
    pub(crate) tick_interval: Option<Duration>,
    pub(crate) solve_timeout: Option<Duration>,
}

impl Default for PlannerConfig {
    fn default() -> Self {
        Self { tick_interval: Some(Duration::from_secs(1)), solve_timeout: None }
    }
}

/// Pre-hydration CLIPS wiring returned by [`PlannerRuntime::setup_kb`].
pub(crate) struct PlannerSetup {
    cmd_tx: mpsc::UnboundedSender<CoordinatorCommand>,
    cmd_rx: mpsc::UnboundedReceiver<CoordinatorCommand>,
    ready: Arc<AtomicBool>,
}

/// Internal cloneable handle held by [`crate::CoCo`] to interact with the
/// planning coordinator and registered [`Planner`] backends.
#[derive(Clone)]
pub(crate) struct PlannerRuntime {
    backends: Arc<HashMap<String, Arc<dyn Planner>>>,
    cmd_tx: mpsc::UnboundedSender<CoordinatorCommand>,
}

impl PlannerRuntime {
    /// Registers the core planner CLIPS templates and UDFs on `kb` before
    /// persisted rules are compiled.
    pub(crate) async fn setup_kb(kb: &KnowledgeBase) -> Result<PlannerSetup, KnowledgeBaseError> {
        kb.build_construct(PLANNER_TEMPLATE).await?;
        kb.build_construct(PLANNER_TASK_TEMPLATE).await?;
        kb.build_construct(PLANNER_TASK_REQUEST_TEMPLATE).await?;

        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let ready = Arc::new(AtomicBool::new(false));

        // (planner-create <name:SYMBOL|STRING> <domain-or-kind:SYMBOL | script:STRING> [<problem-or-script:STRING>] [<predicates:MULTIFIELD>])
        let tx = cmd_tx.clone();
        let r = Arc::clone(&ready);
        kb.add_udf("planner-create", vec![Type::VOID], 2, 4, vec![vec![Type::SYMBOL, Type::STRING], vec![Type::SYMBOL, Type::STRING], vec![Type::STRING, Type::MULTIFIELD], vec![Type::MULTIFIELD]], move |_env, ctx| {
            let Some(name) = next_sym_or_str(ctx) else {
                error!("Expected symbol or string for planner name in planner-create UDF");
                ctx.throw_error();
                return ClipsValue::Void();
            };
            let source = match ctx.get_next_argument(Type::SYMBOL | Type::STRING) {
                Some(ClipsValue::Symbol(sym)) => CreateSource::Symbol(sym),
                Some(ClipsValue::String(script)) => CreateSource::InlineScript(script),
                _ => {
                    error!("Expected domain/kind symbol or inline script string in planner-create UDF");
                    ctx.throw_error();
                    return ClipsValue::Void();
                }
            };

            let mut text = None;
            let mut predicates = None;
            while ctx.has_next_argument() {
                match ctx.get_next_argument(Type::STRING | Type::MULTIFIELD) {
                    Some(ClipsValue::String(s)) if text.is_none() && predicates.is_none() => text = Some(s),
                    Some(ClipsValue::Multifield(mf)) if predicates.is_none() => match parse_predicate_filter(mf.iter()) {
                        Ok(preds) => predicates = Some(preds),
                        Err(msg) => {
                            error!("{msg}");
                            ctx.throw_error();
                            return ClipsValue::Void();
                        }
                    },
                    _ => {
                        error!("Unexpected optional argument in planner-create UDF for '{name}'");
                        ctx.throw_error();
                        return ClipsValue::Void();
                    }
                }
            }

            if !r.load(Ordering::Acquire) {
                debug!("Skipping planner-create UDF call for '{name}' during startup hydration");
                return ClipsValue::Void();
            }

            let _ = tx.send(CoordinatorCommand::Create { name, source, text, predicates });
            ClipsValue::Void()
        })
        .await?;

        // (planner-tell <name:SYMBOL|STRING> <fragment:STRING>)
        let tx = cmd_tx.clone();
        let r = Arc::clone(&ready);
        kb.add_udf("planner-tell", vec![Type::VOID], 2, 2, vec![vec![Type::SYMBOL, Type::STRING], vec![Type::STRING]], move |_env, ctx| {
            let Some(name) = next_sym_or_str(ctx) else {
                error!("Expected symbol or string for planner name in planner-tell UDF");
                ctx.throw_error();
                return ClipsValue::Void();
            };
            let Some(ClipsValue::String(fragment)) = ctx.get_next_argument(Type::STRING) else {
                error!("Expected string fragment in planner-tell UDF");
                ctx.throw_error();
                return ClipsValue::Void();
            };
            if r.load(Ordering::Acquire) {
                let _ = tx.send(CoordinatorCommand::Tell { name, fragment });
            }
            ClipsValue::Void()
        })
        .await?;

        // (planner-start <name:SYMBOL|STRING>)
        let tx = cmd_tx.clone();
        let r = Arc::clone(&ready);
        kb.add_udf("planner-start", vec![Type::VOID], 1, 1, vec![vec![Type::SYMBOL, Type::STRING]], move |_env, ctx| {
            let Some(name) = next_sym_or_str(ctx) else {
                error!("Expected symbol or string for planner name in planner-start UDF");
                ctx.throw_error();
                return ClipsValue::Void();
            };
            if r.load(Ordering::Acquire) {
                let _ = tx.send(CoordinatorCommand::Start { name });
            }
            ClipsValue::Void()
        })
        .await?;

        // (planner-stop <name:SYMBOL|STRING>)
        let tx = cmd_tx.clone();
        let r = Arc::clone(&ready);
        kb.add_udf("planner-stop", vec![Type::VOID], 1, 1, vec![vec![Type::SYMBOL, Type::STRING]], move |_env, ctx| {
            let Some(name) = next_sym_or_str(ctx) else {
                error!("Expected symbol or string for planner name in planner-stop UDF");
                ctx.throw_error();
                return ClipsValue::Void();
            };
            if r.load(Ordering::Acquire) {
                let _ = tx.send(CoordinatorCommand::Stop { name });
            }
            ClipsValue::Void()
        })
        .await?;

        // (planner-task-start <name:SYMBOL|STRING> <task-id:INTEGER>)
        let tx = cmd_tx.clone();
        let r = Arc::clone(&ready);
        kb.add_udf("planner-task-start", vec![Type::VOID], 2, 2, vec![vec![Type::SYMBOL, Type::STRING], vec![Type::INTEGER]], move |_env, ctx| {
            let (Some(name), Some(task_id)) = (next_sym_or_str(ctx), next_non_neg_usize(ctx)) else {
                error!("Expected planner name and non-negative integer task ID in planner-task-start UDF");
                ctx.throw_error();
                return ClipsValue::Void();
            };
            if r.load(Ordering::Acquire) {
                let _ = tx.send(CoordinatorCommand::TaskStart { name, task_id });
            }
            ClipsValue::Void()
        })
        .await?;

        // (planner-task-end <name:SYMBOL|STRING> <task-id:INTEGER>)
        let tx = cmd_tx.clone();
        let r = Arc::clone(&ready);
        kb.add_udf("planner-task-end", vec![Type::VOID], 2, 2, vec![vec![Type::SYMBOL, Type::STRING], vec![Type::INTEGER]], move |_env, ctx| {
            let (Some(name), Some(task_id)) = (next_sym_or_str(ctx), next_non_neg_usize(ctx)) else {
                error!("Expected planner name and non-negative integer task ID in planner-task-end UDF");
                ctx.throw_error();
                return ClipsValue::Void();
            };
            if r.load(Ordering::Acquire) {
                let _ = tx.send(CoordinatorCommand::TaskEnd { name, task_id });
            }
            ClipsValue::Void()
        })
        .await?;

        // (planner-task-delay <name:SYMBOL|STRING> <task-id:INTEGER> [<delta:INTEGER>])
        let tx = cmd_tx.clone();
        let r = Arc::clone(&ready);
        kb.add_udf("planner-task-delay", vec![Type::VOID], 2, 3, vec![vec![Type::SYMBOL, Type::STRING], vec![Type::INTEGER], vec![Type::INTEGER]], move |_env, ctx| {
            let (Some(name), Some(task_id)) = (next_sym_or_str(ctx), next_non_neg_usize(ctx)) else {
                error!("Expected planner name and non-negative integer task ID in planner-task-delay UDF");
                ctx.throw_error();
                return ClipsValue::Void();
            };
            let delta = if ctx.has_next_argument() {
                match ctx.get_next_argument(Type::INTEGER) {
                    Some(ClipsValue::Integer(d)) if d >= 1 => d,
                    _ => {
                        error!("Expected positive integer delay delta in planner-task-delay UDF");
                        ctx.throw_error();
                        return ClipsValue::Void();
                    }
                }
            } else {
                1
            };
            if r.load(Ordering::Acquire) {
                let _ = tx.send(CoordinatorCommand::TaskDelay { name, task_id, delta });
            }
            ClipsValue::Void()
        })
        .await?;

        // (planner-task-fail <name:SYMBOL|STRING> <task-id:INTEGER> [<scope:SYMBOL|STRING>])
        let tx = cmd_tx.clone();
        let r = Arc::clone(&ready);
        kb.add_udf("planner-task-fail", vec![Type::VOID], 2, 3, vec![vec![Type::SYMBOL, Type::STRING], vec![Type::INTEGER], vec![Type::SYMBOL, Type::STRING]], move |_env, ctx| {
            let (Some(name), Some(task_id)) = (next_sym_or_str(ctx), next_non_neg_usize(ctx)) else {
                error!("Expected planner name and non-negative integer task ID in planner-task-fail UDF");
                ctx.throw_error();
                return ClipsValue::Void();
            };
            let scope = if ctx.has_next_argument() {
                match next_sym_or_str(ctx).as_deref().and_then(parse_fail_scope) {
                    Some(s) => s,
                    None => {
                        error!("Unknown fail scope in planner-task-fail UDF (expected 'atom' or 'predicate-args')");
                        ctx.throw_error();
                        return ClipsValue::Void();
                    }
                }
            } else {
                FailScope::PredicateArgs
            };
            if r.load(Ordering::Acquire) {
                let _ = tx.send(CoordinatorCommand::TaskFail { name, task_id, scope });
            }
            ClipsValue::Void()
        })
        .await?;

        Ok(PlannerSetup { cmd_tx, cmd_rx, ready })
    }

    /// Spawns the planner coordinator task, enables CLIPS planner UDFs, and
    /// returns the runtime handle together with its [`PlannerEvent`] stream.
    pub(crate) fn start(kb: KnowledgeBase, backends: HashMap<String, Arc<dyn Planner>>, domains: Vec<CoCoDomain>, config: PlannerConfig, setup: PlannerSetup) -> (Self, mpsc::UnboundedReceiver<PlannerEvent>) {
        let backends = Arc::new(backends);
        let domain_map = domains.into_iter().map(|d| (d.name.clone(), d)).collect();
        let (event_tx, event_rx) = mpsc::unbounded_channel();

        setup.ready.store(true, Ordering::Release);

        let coord = Coordinator::new(kb, Arc::clone(&backends), domain_map, config.solve_timeout, event_tx);
        tokio::spawn(coord.run(setup.cmd_rx, config.tick_interval));

        (Self { backends, cmd_tx: setup.cmd_tx }, event_rx)
    }

    /// Validates that `domain.kind` is registered and `domain.content` passes backend validation.
    pub(crate) async fn validate_domain(&self, domain: &CoCoDomain) -> Result<(), PlannerError> {
        let backend = self.backends.get(&domain.kind).cloned().ok_or_else(|| PlannerError::UnknownKind(domain.kind.clone()))?;
        let content = domain.content.clone();
        tokio::task::spawn_blocking(move || backend.validate_domain(&content)).await.map_err(|e| PlannerError::Execution(format!("Domain validation task failed: {e}")))?
    }

    pub(crate) async fn register_domain(&self, domain: CoCoDomain) -> Result<(), PlannerError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx.send(CoordinatorCommand::RegisterDomain { domain, reply }).map_err(|_| PlannerError::ChannelClosed)?;
        rx.await.map_err(|_| PlannerError::ChannelClosed)?
    }

    pub(crate) async fn get_domains(&self) -> Result<Vec<CoCoDomain>, PlannerError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx.send(CoordinatorCommand::GetDomains { reply }).map_err(|_| PlannerError::ChannelClosed)?;
        rx.await.map_err(|_| PlannerError::ChannelClosed)
    }

    pub(crate) async fn get_domain(&self, name: String) -> Result<CoCoDomain, PlannerError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx.send(CoordinatorCommand::GetDomain { name, reply }).map_err(|_| PlannerError::ChannelClosed)?;
        rx.await.map_err(|_| PlannerError::ChannelClosed)?
    }

    pub(crate) async fn get_planners(&self) -> Result<Vec<PlannerSummary>, PlannerError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx.send(CoordinatorCommand::ListPlanners { reply }).map_err(|_| PlannerError::ChannelClosed)?;
        rx.await.map_err(|_| PlannerError::ChannelClosed)
    }

    pub(crate) async fn get_planner(&self, name: String) -> Result<PlannerSnapshot, PlannerError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx.send(CoordinatorCommand::GetSnapshot { name, reply }).map_err(|_| PlannerError::ChannelClosed)?;
        rx.await.map_err(|_| PlannerError::ChannelClosed)?
    }

    pub(crate) async fn tick(&self) -> Result<(), PlannerError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx.send(CoordinatorCommand::ManualTick { reply }).map_err(|_| PlannerError::ChannelClosed)?;
        rx.await.map_err(|_| PlannerError::ChannelClosed)
    }
}

enum CreateSource {
    Symbol(String),
    InlineScript(String),
}

enum CoordinatorCommand {
    RegisterDomain { domain: CoCoDomain, reply: oneshot::Sender<Result<(), PlannerError>> },
    GetDomains { reply: oneshot::Sender<Vec<CoCoDomain>> },
    GetDomain { name: String, reply: oneshot::Sender<Result<CoCoDomain, PlannerError>> },
    Create { name: String, source: CreateSource, text: Option<String>, predicates: Option<Vec<String>> },
    Tell { name: String, fragment: String },
    Start { name: String },
    Stop { name: String },
    TaskStart { name: String, task_id: usize },
    TaskEnd { name: String, task_id: usize },
    TaskDelay { name: String, task_id: usize, delta: i64 },
    TaskFail { name: String, task_id: usize, scope: FailScope },
    GetSnapshot { name: String, reply: oneshot::Sender<Result<PlannerSnapshot, PlannerError>> },
    ListPlanners { reply: oneshot::Sender<Vec<PlannerSummary>> },
    ManualTick { reply: oneshot::Sender<()> },
}

struct TaggedSessionEvent {
    name: String,
    generation: u64,
    event: SessionEvent,
}

struct PlannerInstance {
    generation: u64,
    domain: Option<String>,
    kind: String,
    state: PlannerState,
    error: Option<String>,
    tick: i64,
    started_execution: bool,
    dispatch_on_executing: bool,
    published_tasks: HashMap<usize, PlanTask>,
    session: Box<dyn PlanSession>,
}

enum RequestReply {
    Start,
    End,
    Delay(i64),
    Fail(FailScope),
    Tell(String),
    Stopped,
    NoResponse,
}

impl RequestReply {
    fn priority(&self) -> u8 {
        match self {
            Self::NoResponse => 0,
            Self::Start | Self::End => 1,
            Self::Delay(_) => 2,
            Self::Tell(_) => 3,
            Self::Fail(_) => 4,
            Self::Stopped => 5,
        }
    }
}

struct Coordinator {
    kb: KnowledgeBase,
    backends: Arc<HashMap<String, Arc<dyn Planner>>>,
    domains: HashMap<String, CoCoDomain>,
    solve_timeout: Option<Duration>,
    event_tx: mpsc::UnboundedSender<PlannerEvent>,
    next_generation: u64,
    instances: HashMap<String, PlannerInstance>,
    buffered_cmds: VecDeque<CoordinatorCommand>,
    pending_dispatches: VecDeque<String>,
    session_event_tx: mpsc::UnboundedSender<TaggedSessionEvent>,
    session_event_rx: mpsc::UnboundedReceiver<TaggedSessionEvent>,
}

impl Coordinator {
    fn new(kb: KnowledgeBase, backends: Arc<HashMap<String, Arc<dyn Planner>>>, domains: HashMap<String, CoCoDomain>, solve_timeout: Option<Duration>, event_tx: mpsc::UnboundedSender<PlannerEvent>) -> Self {
        let (session_event_tx, session_event_rx) = mpsc::unbounded_channel();
        Self {
            kb,
            backends,
            domains,
            solve_timeout,
            event_tx,
            next_generation: 1,
            instances: HashMap::new(),
            buffered_cmds: VecDeque::new(),
            pending_dispatches: VecDeque::new(),
            session_event_tx,
            session_event_rx,
        }
    }

    async fn run(mut self, mut cmd_rx: mpsc::UnboundedReceiver<CoordinatorCommand>, tick_interval: Option<Duration>) {
        let mut ticker = tick_interval.map(|d| {
            let mut iv = tokio::time::interval(d);
            iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            iv
        });

        loop {
            loop {
                if let Some(cmd) = self.buffered_cmds.pop_front() {
                    self.handle_command(cmd, &mut cmd_rx).await;
                } else if let Some(name) = self.pending_dispatches.pop_front() {
                    self.dispatch_instance_tick(&name, &mut cmd_rx).await;
                } else {
                    break;
                }
            }

            if let Some(iv) = ticker.as_mut() {
                tokio::select! {
                    cmd = cmd_rx.recv() => {
                        let Some(cmd) = cmd else { break; };
                        self.handle_command(cmd, &mut cmd_rx).await;
                    }
                    ev = self.session_event_rx.recv() => {
                        let Some(ev) = ev else { break; };
                        self.handle_session_event(ev).await;
                    }
                    _ = iv.tick() => {
                        self.advance_tick(&mut cmd_rx).await;
                    }
                }
            } else {
                tokio::select! {
                    cmd = cmd_rx.recv() => {
                        let Some(cmd) = cmd else { break; };
                        self.handle_command(cmd, &mut cmd_rx).await;
                    }
                    ev = self.session_event_rx.recv() => {
                        let Some(ev) = ev else { break; };
                        self.handle_session_event(ev).await;
                    }
                }
            }
        }

        for (_, inst) in self.instances.drain() {
            inst.session.stop();
        }
    }

    async fn handle_command(&mut self, cmd: CoordinatorCommand, cmd_rx: &mut mpsc::UnboundedReceiver<CoordinatorCommand>) {
        match cmd {
            CoordinatorCommand::RegisterDomain { domain, reply } => {
                if self.domains.contains_key(&domain.name) {
                    let _ = reply.send(Err(PlannerError::DomainAlreadyExists(domain.name)));
                } else {
                    self.domains.insert(domain.name.clone(), domain);
                    let _ = reply.send(Ok(()));
                }
            }
            CoordinatorCommand::GetDomains { reply } => {
                let mut list: Vec<CoCoDomain> = self.domains.values().cloned().collect();
                list.sort_by(|a, b| a.name.cmp(&b.name));
                let _ = reply.send(list);
            }
            CoordinatorCommand::GetDomain { name, reply } => {
                let res = self.domains.get(&name).cloned().ok_or(PlannerError::DomainNotFound(name));
                let _ = reply.send(res);
            }
            CoordinatorCommand::Create { name, source, text, predicates } => {
                self.create_instance(name, source, text, predicates).await;
            }
            CoordinatorCommand::Tell { name, fragment } => {
                self.tell_instance(&name, fragment);
            }
            CoordinatorCommand::Start { name } => {
                self.start_instance(&name);
            }
            CoordinatorCommand::Stop { name } => {
                self.stop_instance(&name).await;
            }
            CoordinatorCommand::TaskStart { name, task_id } => {
                self.handle_async_task_start(&name, task_id).await;
            }
            CoordinatorCommand::TaskEnd { name, task_id } => {
                self.handle_async_task_end(&name, task_id).await;
            }
            CoordinatorCommand::TaskDelay { name, task_id, delta } => {
                self.handle_async_task_delay(&name, task_id, delta).await;
            }
            CoordinatorCommand::TaskFail { name, task_id, scope } => {
                self.trigger_fail_replan(&name, task_id, scope).await;
            }
            CoordinatorCommand::GetSnapshot { name, reply } => {
                let res = match self.instances.get(&name) {
                    Some(inst) => Ok(PlannerSnapshot {
                        name,
                        domain: inst.domain.clone(),
                        kind: inst.kind.clone(),
                        state: inst.state,
                        error: inst.error.clone(),
                        plan: inst.session.to_json(),
                    }),
                    None => Err(PlannerError::PlannerNotFound(name)),
                };
                let _ = reply.send(res);
            }
            CoordinatorCommand::ListPlanners { reply } => {
                let mut list: Vec<PlannerSummary> = self
                    .instances
                    .iter()
                    .map(|(name, inst)| PlannerSummary {
                        name: name.clone(),
                        domain: inst.domain.clone(),
                        kind: inst.kind.clone(),
                        state: inst.state,
                    })
                    .collect();
                list.sort_by(|a, b| a.name.cmp(&b.name));
                let _ = reply.send(list);
            }
            CoordinatorCommand::ManualTick { reply } => {
                self.advance_tick(cmd_rx).await;
                let _ = reply.send(());
            }
        }
    }

    async fn create_instance(&mut self, name: String, source: CreateSource, text: Option<String>, predicates: Option<Vec<String>>) {
        let resolved = match source {
            CreateSource::Symbol(sym) => {
                if let Some(dom) = self.domains.get(&sym) {
                    Ok((Some(dom.name.clone()), dom.kind.clone(), dom.content.clone(), text, dom.predicates.clone()))
                } else if self.backends.contains_key(&sym) {
                    match text {
                        Some(inline) => Ok((None, sym, inline, None, None)),
                        None => Err((sym.clone(), format!("Expected inline script string after planner kind '{sym}'"))),
                    }
                } else {
                    Err((String::new(), format!("Unknown planning domain or planner kind '{sym}'")))
                }
            }
            CreateSource::InlineScript(script) => {
                if self.backends.len() == 1 {
                    let kind = self.backends.keys().next().unwrap().clone();
                    Ok((None, kind, script, text, None))
                } else {
                    Err((String::new(), "Ambiguous planner kind for inline script; pass a domain name or planner kind symbol".to_owned()))
                }
            }
        };

        let (domain_name, kind, domain_content, problem, default_preds) = match resolved {
            Ok(v) => v,
            Err((kind, msg)) => {
                error!("planner-create '{name}' failed: {msg}");
                let _ = upsert_planner_fact(&self.kb, &name, PlannerState::Error, &msg).await;
                self.emit_event(&name, None, &kind, PlannerState::Error, Some(msg), None);
                return;
            }
        };

        let Some(backend) = self.backends.get(&kind).cloned() else {
            let msg = format!("No planner backend registered for kind '{kind}'");
            error!("planner-create '{name}' failed: {msg}");
            let _ = upsert_planner_fact(&self.kb, &name, PlannerState::Error, &msg).await;
            self.emit_event(&name, domain_name, &kind, PlannerState::Error, Some(msg), None);
            return;
        };

        let dispatch_predicates = predicates.or(default_preds).unwrap_or_default();

        if let Some(old) = self.instances.remove(&name) {
            old.session.stop();
            let _ = self.kb.retract_ephemeral_facts_with_prefix(task_key_prefix(&name)).await;
        }

        let generation = self.next_generation;
        self.next_generation += 1;

        let ev_tx = self.session_event_tx.clone();
        let ev_name = name.clone();
        let config = SessionConfig { name: name.clone(), dispatch_predicates, solve_timeout: self.solve_timeout };
        let session = backend.spawn_session(
            config,
            Box::new(move |event| {
                let _ = ev_tx.send(TaggedSessionEvent { name: ev_name.clone(), generation, event });
            }),
        );

        session.solve(&domain_content, problem.as_deref());

        self.instances.insert(
            name.clone(),
            PlannerInstance {
                generation,
                domain: domain_name.clone(),
                kind: kind.clone(),
                state: PlannerState::Reasoning,
                error: None,
                tick: 0,
                started_execution: false,
                dispatch_on_executing: false,
                published_tasks: HashMap::new(),
                session,
            },
        );

        let _ = upsert_planner_fact(&self.kb, &name, PlannerState::Reasoning, "").await;
        self.emit_event(&name, domain_name, &kind, PlannerState::Reasoning, None, None);
    }

    fn tell_instance(&mut self, name: &str, fragment: String) {
        let Some(inst) = self.instances.get_mut(name) else {
            warn!("planner-tell ignored: unknown planner '{name}'");
            return;
        };
        if matches!(inst.state, PlannerState::Inconsistent | PlannerState::Aborted | PlannerState::Error) {
            warn!("planner-tell ignored for '{name}' in terminal state {:?}", inst.state);
            return;
        }

        let now = inst.tick;
        let next_state = if inst.started_execution {
            inst.dispatch_on_executing = true;
            PlannerState::Replanning
        } else {
            PlannerState::Reasoning
        };
        inst.state = next_state;
        inst.session.tell(&fragment, now);
    }

    fn start_instance(&mut self, name: &str) {
        let Some(inst) = self.instances.get_mut(name) else {
            warn!("planner-start ignored: unknown planner '{name}'");
            return;
        };
        if inst.state != PlannerState::Ready {
            warn!("planner-start ignored for '{name}': expected state 'ready', got {:?}", inst.state);
            return;
        }

        inst.tick = 0;
        inst.started_execution = true;
        inst.dispatch_on_executing = true;
        inst.session.start_execution();
    }

    async fn stop_instance(&mut self, name: &str) {
        let Some(inst) = self.instances.remove(name) else {
            return;
        };
        inst.session.stop();
        let _ = self.kb.retract_ephemeral_facts_with_prefix(task_key_prefix(name)).await;
        let _ = upsert_planner_fact(&self.kb, name, PlannerState::Aborted, "").await;
        self.emit_event(name, inst.domain, &inst.kind, PlannerState::Aborted, None, None);
    }

    async fn handle_session_event(&mut self, tagged: TaggedSessionEvent) {
        let TaggedSessionEvent { name, generation, event } = tagged;
        let Some(inst) = self.instances.get_mut(&name) else {
            return;
        };
        if inst.generation != generation {
            return;
        }

        match event {
            SessionEvent::StateChanged { state, tasks, error, plan } => {
                let prev_state = inst.state;
                let domain = inst.domain.clone();
                let kind = inst.kind.clone();
                let started = inst.started_execution;
                let should_dispatch = state == PlannerState::Executing && std::mem::take(&mut inst.dispatch_on_executing);

                inst.state = state;
                inst.error = error.clone();

                if started && let Some(tasks) = tasks {
                    self.reconcile_tasks(&name, tasks).await;
                }

                // Avoid emitting a redundant initial Reasoning event already sent on create_instance.
                let suppress_dup = prev_state == PlannerState::Reasoning && state == PlannerState::Reasoning && error.is_none();
                if !suppress_dup {
                    let _ = upsert_planner_fact(&self.kb, &name, state, error.as_deref().unwrap_or("")).await;
                    self.emit_event(&name, domain, &kind, state, error, plan);
                }

                if should_dispatch {
                    self.pending_dispatches.push_back(name);
                }
            }
            SessionEvent::PlanUpdated { tasks, plan } => {
                let domain = inst.domain.clone();
                let kind = inst.kind.clone();
                let state = inst.state;
                let started = inst.started_execution;

                if started {
                    self.reconcile_tasks(&name, tasks).await;
                }
                self.emit_event(&name, domain, &kind, state, None, Some(plan));
            }
        }
    }

    async fn drain_session_events(&mut self) {
        while let Ok(ev) = self.session_event_rx.try_recv() {
            self.handle_session_event(ev).await;
        }
    }

    async fn reconcile_tasks(&mut self, name: &str, new_tasks: Vec<PlanTask>) {
        let (to_retract, to_upsert) = {
            let Some(inst) = self.instances.get_mut(name) else { return };
            let new_ids: HashSet<usize> = new_tasks.iter().map(|t| t.id).collect();

            // Retract obsolete pending tasks removed by replanning; preserve failed/completed history.
            let to_retract: Vec<usize> = inst.published_tasks.iter().filter(|(id, t)| t.state == TaskState::Pending && !new_ids.contains(id)).map(|(&id, _)| id).collect();
            for id in &to_retract {
                inst.published_tasks.remove(id);
            }

            let mut to_upsert = Vec::new();
            for task in new_tasks {
                let changed = inst.published_tasks.get(&task.id).is_none_or(|prev| prev.state != task.state || prev.args != task.args || prev.timeline != task.timeline);
                if changed {
                    to_upsert.push(task.clone());
                }
                inst.published_tasks.insert(task.id, task);
            }
            (to_retract, to_upsert)
        };

        for id in to_retract {
            let _ = self.kb.retract_ephemeral_fact(task_fact_key(name, id)).await;
        }
        for task in to_upsert {
            let _ = upsert_task_fact(&self.kb, name, &task).await;
        }
    }

    async fn advance_tick(&mut self, cmd_rx: &mut mpsc::UnboundedReceiver<CoordinatorCommand>) {
        // Advance the local clock for all instances that have started execution,
        // including `Executed` and `Replanning`, so subsequent `planner-tell` calls
        // observe the true elapsed time.
        let mut to_dispatch = Vec::new();
        for (name, inst) in &mut self.instances {
            if inst.started_execution && matches!(inst.state, PlannerState::Executing | PlannerState::Replanning | PlannerState::Executed) {
                inst.tick += 1;
                if inst.state == PlannerState::Executing {
                    to_dispatch.push(name.clone());
                }
            }
        }
        to_dispatch.sort_unstable();

        for name in to_dispatch {
            self.dispatch_instance_tick(&name, cmd_rx).await;
        }
    }

    async fn dispatch_instance_tick(&mut self, name: &str, cmd_rx: &mut mpsc::UnboundedReceiver<CoordinatorCommand>) {
        // Phase 1: dispatch executing tasks eligible to end at `tick`.
        let mut handled_end = HashSet::new();
        loop {
            let (tick, next_task) = match self.instances.get(name) {
                Some(inst) if inst.state == PlannerState::Executing && inst.session.state() == PlannerState::Executing => {
                    let due = inst.session.due_ends(inst.tick);
                    let next = due.into_iter().find(|t| !handled_end.contains(&t.id));
                    (inst.tick, next)
                }
                _ => return,
            };
            let Some(task) = next_task else { break };
            handled_end.insert(task.id);

            match self.pulse_task_request(name, &task, "end", tick, cmd_rx).await {
                RequestReply::End => {
                    if !self.apply_task_end(name, task.id, tick).await {
                        return;
                    }
                }
                RequestReply::Fail(scope) => {
                    self.trigger_fail_replan(name, task.id, scope).await;
                    return;
                }
                RequestReply::Tell(fragment) => {
                    self.tell_instance(name, fragment);
                    return;
                }
                RequestReply::Stopped => return,
                RequestReply::Delay(delta) => {
                    if !self.apply_delay_end(name, task.id, tick + delta).await {
                        return;
                    }
                }
                RequestReply::NoResponse | RequestReply::Start => {
                    if !self.apply_delay_end(name, task.id, tick + 1).await {
                        return;
                    }
                }
            }
        }

        // Phase 2: dispatch pending tasks eligible to start at `tick`.
        // Re-query `due_starts` on every iteration because starting or delaying a task
        // can push subsequent tasks on the same timeline past `tick`.
        let mut handled_start = HashSet::new();
        loop {
            let (tick, next_task) = match self.instances.get(name) {
                Some(inst) if inst.state == PlannerState::Executing && inst.session.state() == PlannerState::Executing => {
                    let due = inst.session.due_starts(inst.tick);
                    let next = due.into_iter().find(|t| !handled_start.contains(&t.id));
                    (inst.tick, next)
                }
                _ => return,
            };
            let Some(task) = next_task else { break };
            handled_start.insert(task.id);

            match self.pulse_task_request(name, &task, "start", tick, cmd_rx).await {
                RequestReply::Start => {
                    if !self.apply_task_start(name, task.id, tick).await {
                        return;
                    }
                }
                RequestReply::Fail(scope) => {
                    self.trigger_fail_replan(name, task.id, scope).await;
                    return;
                }
                RequestReply::Tell(fragment) => {
                    self.tell_instance(name, fragment);
                    return;
                }
                RequestReply::Stopped => return,
                RequestReply::Delay(delta) => {
                    if !self.apply_delay_start(name, task.id, tick + delta).await {
                        return;
                    }
                }
                RequestReply::NoResponse | RequestReply::End => {
                    if !self.apply_delay_start(name, task.id, tick + 1).await {
                        return;
                    }
                }
            }
        }
    }

    async fn pulse_task_request(&mut self, name: &str, task: &PlanTask, action: &str, tick: i64, cmd_rx: &mut mpsc::UnboundedReceiver<CoordinatorCommand>) -> RequestReply {
        let slots = HashMap::from([
            ("planner".to_owned(), ClipsValue::Symbol(name.to_owned())),
            ("id".to_owned(), ClipsValue::Integer(task.id as i64)),
            ("action".to_owned(), ClipsValue::Symbol(action.to_owned())),
            ("predicate".to_owned(), ClipsValue::String(task.predicate.clone())),
            ("timeline".to_owned(), task.timeline.as_ref().map_or_else(|| ClipsValue::Symbol("nil".to_owned()), |t| ClipsValue::Symbol(t.clone()))),
            ("args".to_owned(), args_to_clips_multifield(&task.args)),
            ("tick".to_owned(), ClipsValue::Integer(tick)),
        ]);

        if let Err(e) = self.kb.pulse_ephemeral_fact("planner-task-request", slots).await {
            if !matches!(e, KnowledgeBaseError::ChannelClosed) {
                error!("Failed to pulse planner-task-request for '{name}' task {}: {e}", task.id);
            }
            return RequestReply::NoResponse;
        }

        let mut reply = RequestReply::NoResponse;
        let mut stopped = false;
        while let Ok(cmd) = cmd_rx.try_recv() {
            let candidate = match cmd {
                CoordinatorCommand::TaskStart { name: ref n, task_id } if n == name && task_id == task.id => Some(RequestReply::Start),
                CoordinatorCommand::TaskEnd { name: ref n, task_id } if n == name && task_id == task.id => Some(RequestReply::End),
                CoordinatorCommand::TaskDelay { name: ref n, task_id, delta } if n == name && task_id == task.id => Some(RequestReply::Delay(delta)),
                CoordinatorCommand::TaskFail { name: ref n, task_id, scope } if n == name && task_id == task.id => Some(RequestReply::Fail(scope)),
                CoordinatorCommand::Tell { name: ref n, fragment } if n == name => Some(RequestReply::Tell(fragment)),
                CoordinatorCommand::Stop { name: ref n } if n == name => {
                    stopped = true;
                    Some(RequestReply::Stopped)
                }
                other => {
                    self.buffered_cmds.push_back(other);
                    None
                }
            };
            if let Some(c) = candidate
                && c.priority() >= reply.priority()
            {
                reply = c;
            }
        }
        if stopped {
            self.stop_instance(name).await;
            return RequestReply::Stopped;
        }
        reply
    }

    async fn handle_async_task_start(&mut self, name: &str, task_id: usize) {
        let Some(tick) = self.instances.get(name).filter(|i| i.state == PlannerState::Executing && i.published_tasks.get(&task_id).is_some_and(|t| t.state == TaskState::Pending)).map(|i| i.tick) else {
            return;
        };
        self.apply_task_start(name, task_id, tick).await;
    }

    async fn handle_async_task_end(&mut self, name: &str, task_id: usize) {
        let Some(tick) = self.instances.get(name).filter(|i| i.state == PlannerState::Executing && i.published_tasks.get(&task_id).is_some_and(|t| t.state == TaskState::Executing)).map(|i| i.tick) else {
            return;
        };
        self.apply_task_end(name, task_id, tick).await;
    }

    async fn handle_async_task_delay(&mut self, name: &str, task_id: usize, delta: i64) {
        let Some((tick, task_state)) = self.instances.get(name).filter(|i| i.state == PlannerState::Executing).and_then(|i| i.published_tasks.get(&task_id).map(|t| (i.tick, t.state))) else {
            return;
        };
        match task_state {
            TaskState::Pending => {
                self.apply_delay_start(name, task_id, tick + delta).await;
            }
            TaskState::Executing => {
                self.apply_delay_end(name, task_id, tick + delta).await;
            }
            _ => {}
        }
    }

    async fn apply_task_start(&mut self, name: &str, task_id: usize, tick: i64) -> bool {
        let outcome = match self.instances.get(name) {
            Some(inst) => inst.session.start_task(task_id, tick),
            None => return false,
        };
        self.drain_session_events().await;
        match outcome {
            Ok(ExecOutcome::Applied) => true,
            Ok(ExecOutcome::NeedsReplan) => {
                self.trigger_replan(name);
                false
            }
            Err(_) => false,
        }
    }

    async fn apply_task_end(&mut self, name: &str, task_id: usize, tick: i64) -> bool {
        let outcome = match self.instances.get(name) {
            Some(inst) => inst.session.end_task(task_id, tick),
            None => return false,
        };
        self.drain_session_events().await;
        match outcome {
            Ok(ExecOutcome::Applied) => true,
            Ok(ExecOutcome::NeedsReplan) => {
                self.trigger_replan(name);
                false
            }
            Err(_) => false,
        }
    }

    async fn apply_delay_start(&mut self, name: &str, task_id: usize, min_tick: i64) -> bool {
        let outcome = match self.instances.get(name) {
            Some(inst) => inst.session.delay_start(task_id, min_tick),
            None => return false,
        };
        self.drain_session_events().await;
        match outcome {
            Ok(ExecOutcome::Applied) => true,
            Ok(ExecOutcome::NeedsReplan) => {
                self.trigger_replan(name);
                false
            }
            Err(_) => false,
        }
    }

    async fn apply_delay_end(&mut self, name: &str, task_id: usize, min_tick: i64) -> bool {
        let outcome = match self.instances.get(name) {
            Some(inst) => inst.session.delay_end(task_id, min_tick),
            None => return false,
        };
        self.drain_session_events().await;
        match outcome {
            Ok(ExecOutcome::Applied) => true,
            Ok(ExecOutcome::NeedsReplan) => {
                self.trigger_replan(name);
                false
            }
            Err(_) => false,
        }
    }

    fn trigger_replan(&mut self, name: &str) {
        let Some(inst) = self.instances.get_mut(name) else { return };
        if !matches!(inst.state, PlannerState::Executing | PlannerState::Replanning) {
            return;
        }
        inst.state = PlannerState::Replanning;
        inst.dispatch_on_executing = true;
        inst.session.replan(inst.tick);
    }

    async fn trigger_fail_replan(&mut self, name: &str, task_id: usize, scope: FailScope) {
        let failed_task = {
            let Some(inst) = self.instances.get_mut(name) else { return };
            if !matches!(inst.state, PlannerState::Executing | PlannerState::Replanning) {
                return;
            }
            let failed_task = inst.published_tasks.get_mut(&task_id).map(|t| {
                t.state = TaskState::Failed;
                t.clone()
            });
            inst.state = PlannerState::Replanning;
            inst.dispatch_on_executing = true;
            inst.session.fail_and_replan(task_id, scope, inst.tick);
            failed_task
        };

        if let Some(task) = failed_task {
            let _ = upsert_task_fact(&self.kb, name, &task).await;
        }
    }

    fn emit_event(&self, name: &str, domain: Option<String>, kind: &str, state: PlannerState, error: Option<String>, plan: Option<Value>) {
        let _ = self.event_tx.send(PlannerEvent::Updated(PlannerSnapshot { name: name.to_owned(), domain, kind: kind.to_owned(), state, error, plan }));
    }
}

async fn upsert_planner_fact(kb: &KnowledgeBase, name: &str, state: PlannerState, error: &str) -> Result<(), KnowledgeBaseError> {
    let slots = HashMap::from([("name".to_owned(), ClipsValue::Symbol(name.to_owned())), ("state".to_owned(), ClipsValue::Symbol(state.as_symbol().to_owned())), ("error".to_owned(), ClipsValue::String(error.to_owned()))]);
    kb.upsert_ephemeral_fact(format!("planner:{name}"), "planner", slots).await
}

async fn upsert_task_fact(kb: &KnowledgeBase, planner: &str, task: &PlanTask) -> Result<(), KnowledgeBaseError> {
    let slots = HashMap::from([
        ("planner".to_owned(), ClipsValue::Symbol(planner.to_owned())),
        ("id".to_owned(), ClipsValue::Integer(task.id as i64)),
        ("predicate".to_owned(), ClipsValue::String(task.predicate.clone())),
        ("timeline".to_owned(), task.timeline.as_ref().map_or_else(|| ClipsValue::Symbol("nil".to_owned()), |t| ClipsValue::Symbol(t.clone()))),
        ("args".to_owned(), args_to_clips_multifield(&task.args)),
        ("state".to_owned(), ClipsValue::Symbol(task.state.as_symbol().to_owned())),
    ]);
    kb.upsert_ephemeral_fact(task_fact_key(planner, task.id), "planner-task", slots).await
}

fn task_key_prefix(planner: &str) -> String {
    format!("planner-task:{planner}:")
}

fn task_fact_key(planner: &str, id: usize) -> String {
    format!("planner-task:{planner}:{id}")
}

fn args_to_clips_multifield(args: &[(String, TaskValue)]) -> ClipsValue {
    let mut flat = Vec::with_capacity(args.len() * 2);
    for (key, val) in args {
        flat.push(ClipsValue::Symbol(key.clone()));
        let clips_val = match val {
            TaskValue::Bool(b) => ClipsValue::Symbol(if *b { "TRUE" } else { "FALSE" }.to_owned()),
            TaskValue::Int(i) => ClipsValue::Integer(*i),
            TaskValue::Float(f) => ClipsValue::Float(*f),
            TaskValue::String(s) => ClipsValue::String(s.clone()),
            TaskValue::Symbol(s) => ClipsValue::Symbol(s.clone()),
            TaskValue::Null => ClipsValue::Symbol("nil".to_owned()),
        };
        flat.push(clips_val);
    }
    ClipsValue::Multifield(flat)
}

fn parse_fail_scope(s: &str) -> Option<FailScope> {
    match s {
        "atom" | "atom-only" => Some(FailScope::AtomOnly),
        "predicate-args" | "predicate" => Some(FailScope::PredicateArgs),
        _ => None,
    }
}

fn next_sym_or_str(ctx: &mut clips::UDFContext) -> Option<String> {
    match ctx.get_next_argument(Type::SYMBOL | Type::STRING) {
        Some(ClipsValue::Symbol(s)) | Some(ClipsValue::String(s)) => Some(s),
        _ => None,
    }
}

fn next_non_neg_usize(ctx: &mut clips::UDFContext) -> Option<usize> {
    match ctx.get_next_argument(Type::INTEGER) {
        Some(ClipsValue::Integer(i)) if i >= 0 => usize::try_from(i).ok(),
        _ => None,
    }
}

fn parse_predicate_filter<'a>(iter: impl Iterator<Item = &'a ClipsValue>) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    for item in iter {
        match item {
            ClipsValue::Symbol(s) | ClipsValue::String(s) => out.push(s.clone()),
            other => return Err(format!("Expected symbol or string predicate name in planner-create multifield, got {other:?}")),
        }
    }
    Ok(out)
}

#[cfg(all(test, feature = "consonance"))]
mod tests {
    use super::{consonance::ConsonancePlanner, *};
    use crate::model::{CoCoClass, CoCoObject, CoCoProperty, CoCoPropertyKind, CoCoRule, CoCoValue};

    async fn wait_for_state(events: &mut mpsc::UnboundedReceiver<PlannerEvent>, name: &str, target: PlannerState) -> PlannerSnapshot {
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(PlannerEvent::Updated(snap)) = events.recv().await {
                if snap.name == name && snap.state == target {
                    return snap;
                }
            }
            panic!("PlannerEvent stream closed while waiting for '{name}' -> {target:?}");
        })
        .await
        .unwrap_or_else(|_| panic!("Timed out waiting for '{name}' -> {target:?}"))
    }

    async fn setup_runtime(domains: Vec<CoCoDomain>) -> (KnowledgeBase, PlannerRuntime, mpsc::UnboundedReceiver<PlannerEvent>) {
        let (kb, _kb_rx) = KnowledgeBase::new();
        let setup = PlannerRuntime::setup_kb(&kb).await.unwrap();
        let mut backends: HashMap<String, Arc<dyn Planner>> = HashMap::new();
        let p = ConsonancePlanner::new();
        backends.insert(p.kind().to_owned(), Arc::new(p));
        let config = PlannerConfig { tick_interval: None, solve_timeout: Some(Duration::from_secs(5)) };
        let (runtime, events) = PlannerRuntime::start(kb.clone(), backends, domains, config, setup);
        (kb, runtime, events)
    }

    #[tokio::test]
    async fn lifecycle_with_domain_and_incremental_tell() {
        let domain = CoCoDomain {
            name: "work_dom".to_owned(),
            description: None,
            kind: "riddle".to_owned(),
            content: r#"
                origin == 0.0;
                horizon == 30.0;
                predicate Work(int id) : Interval {
                    end - start >= 2.0;
                }
            "#
            .to_owned(),
            predicates: Some(vec!["Work".to_owned()]),
        };

        let (kb, runtime, mut events) = setup_runtime(Vec::new()).await;
        runtime.validate_domain(&domain).await.unwrap();
        runtime.register_domain(domain.clone()).await.unwrap();
        assert_eq!(runtime.get_domain("work_dom".to_owned()).await.unwrap(), domain);
        assert_eq!(runtime.get_domains().await.unwrap().len(), 1);

        kb.create_class(CoCoClass {
            name: "Trigger".to_owned(),
            description: None,
            parents: None,
            static_properties: None,
            dynamic_properties: Some(HashMap::from([("cmd".to_owned(), CoCoProperty { description: None, kind: CoCoPropertyKind::String { default: None } })])),
        })
        .await
        .unwrap();

        kb.create_rule(CoCoRule {
            name: "on_create".to_owned(),
            content: r#"
                (defrule on_create
                    (Trigger_cmd (value "create"))
                    =>
                    (planner-create job work_dom "goal w1 = new Work(id: 1);"))
            "#
            .to_owned(),
        })
        .await
        .unwrap();

        kb.create_rule(CoCoRule {
            name: "on_tell".to_owned(),
            content: r#"
                (defrule on_tell
                    (Trigger_cmd (value "tell"))
                    =>
                    (planner-tell job "goal w2 = new Work(id: 2);"))
            "#
            .to_owned(),
        })
        .await
        .unwrap();

        kb.create_rule(CoCoRule {
            name: "auto_start".to_owned(),
            content: r#"
                (defrule auto_start
                    (planner (name ?n) (state ready))
                    =>
                    (planner-start ?n))
            "#
            .to_owned(),
        })
        .await
        .unwrap();

        kb.create_rule(CoCoRule {
            name: "approve_all".to_owned(),
            content: r#"
                (defrule approve_all
                    (planner-task-request (planner ?n) (id ?id) (action ?act))
                    =>
                    (if (eq ?act start)
                        then (planner-task-start ?n ?id)
                        else (planner-task-end ?n ?id)))
            "#
            .to_owned(),
        })
        .await
        .unwrap();

        kb.create_object(CoCoObject {
            id: Some("t1".to_owned()),
            classes: HashSet::from(["Trigger".to_owned()]),
            properties: None,
            values: None,
        })
        .await
        .unwrap();

        // Launch planner via CLIPS rule.
        kb.set_values("t1".to_owned(), HashMap::from([("cmd".to_owned(), CoCoValue::String("create".to_owned()))]), None).await.unwrap();

        wait_for_state(&mut events, "job", PlannerState::Ready).await;
        wait_for_state(&mut events, "job", PlannerState::Executing).await;
        assert_eq!(runtime.get_planners().await.unwrap().len(), 1);

        // Tick 1 (still running), tick 2 (w1 finishes -> Executed).
        runtime.tick().await.unwrap();
        runtime.tick().await.unwrap();
        wait_for_state(&mut events, "job", PlannerState::Executed).await;

        // Advance clock while Executed to t = 5, then inject a second goal via planner-tell.
        runtime.tick().await.unwrap();
        runtime.tick().await.unwrap();
        runtime.tick().await.unwrap();

        kb.set_values("t1".to_owned(), HashMap::from([("cmd".to_owned(), CoCoValue::String("tell".to_owned()))]), None).await.unwrap();

        wait_for_state(&mut events, "job", PlannerState::Replanning).await;
        wait_for_state(&mut events, "job", PlannerState::Executing).await;

        // w2 started immediately at tick 5; 2 ticks later (tick 7) it completes.
        runtime.tick().await.unwrap();
        runtime.tick().await.unwrap();
        let final_snap = wait_for_state(&mut events, "job", PlannerState::Executed).await;
        assert!(final_snap.plan.is_some());
        assert_eq!(runtime.get_planner("job".to_owned()).await.unwrap().state, PlannerState::Executed);
    }

    #[tokio::test]
    async fn task_failure_triggers_replan_to_alternative() {
        let domain = CoCoDomain {
            name: "routes".to_owned(),
            description: None,
            kind: "riddle".to_owned(),
            content: r#"
                origin == 0.0;
                horizon == 20.0;
                predicate RouteA() : Interval { end - start >= 2.0; }
                predicate RouteB() : Interval { end - start >= 2.0; }
                predicate Deliver() : Interval {
                    { goal a = new RouteA(); a.start == start; a.end == end; }
                    or
                    { goal b = new RouteB(); b.start == start; b.end == end; }
                }
            "#
            .to_owned(),
            predicates: Some(vec!["RouteA".to_owned(), "RouteB".to_owned()]),
        };

        let (kb, runtime, mut events) = setup_runtime(vec![domain]).await;

        kb.create_class(CoCoClass {
            name: "Ctrl".to_owned(),
            description: None,
            parents: None,
            static_properties: None,
            dynamic_properties: Some(HashMap::from([("go".to_owned(), CoCoProperty { description: None, kind: CoCoPropertyKind::Bool { default: Some(false) } }), ("failed_id".to_owned(), CoCoProperty { description: None, kind: CoCoPropertyKind::Int { default: Some(-1), min: None, max: None } })])),
        })
        .await
        .unwrap();

        kb.create_rule(CoCoRule {
            name: "launch".to_owned(),
            content: r#"
                (defrule launch
                    (Ctrl_go (value TRUE))
                    =>
                    (planner-create nav routes "goal d = new Deliver();"))
            "#
            .to_owned(),
        })
        .await
        .unwrap();

        kb.create_rule(CoCoRule {
            name: "auto_start".to_owned(),
            content: r#"
                (defrule auto_start
                    (planner (name nav) (state ready))
                    =>
                    (planner-start nav))
            "#
            .to_owned(),
        })
        .await
        .unwrap();

        // Fail the very first route requested, then approve the replanned alternative.
        kb.create_rule(CoCoRule {
            name: "fail_first".to_owned(),
            content: r#"
                (defrule fail_first
                    (planner-task-request (planner nav) (id ?id) (action start))
                    (Ctrl_failed_id (id ?c) (value -1))
                    =>
                    (set-values ?c failed_id ?id)
                    (planner-task-fail nav ?id predicate-args))
            "#
            .to_owned(),
        })
        .await
        .unwrap();

        kb.create_rule(CoCoRule {
            name: "approve_after_fail".to_owned(),
            content: r#"
                (defrule approve_after_fail
                    (planner-task-request (planner nav) (id ?id) (action ?act))
                    (Ctrl_failed_id (value ?fid&:(and (>= ?fid 0) (<> ?id ?fid))))
                    =>
                    (if (eq ?act start)
                        then (planner-task-start nav ?id)
                        else (planner-task-end nav ?id)))
            "#
            .to_owned(),
        })
        .await
        .unwrap();

        kb.create_object(CoCoObject {
            id: Some("c1".to_owned()),
            classes: HashSet::from(["Ctrl".to_owned()]),
            properties: None,
            values: None,
        })
        .await
        .unwrap();

        kb.set_values("c1".to_owned(), HashMap::from([("go".to_owned(), CoCoValue::Bool(true))]), None).await.unwrap();

        wait_for_state(&mut events, "nav", PlannerState::Ready).await;
        wait_for_state(&mut events, "nav", PlannerState::Replanning).await;
        wait_for_state(&mut events, "nav", PlannerState::Executing).await;

        runtime.tick().await.unwrap();
        runtime.tick().await.unwrap();
        wait_for_state(&mut events, "nav", PlannerState::Executed).await;
    }
}
