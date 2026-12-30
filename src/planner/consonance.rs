use crate::planner::{ExecOutcome, FailScope, PlanSession, PlanTask, Planner, PlannerError, PlannerState, SessionConfig, SessionEvent, TaskState, TaskValue};
use consonance::{AtomExecState, AtomValue, ExecConfig, ExecEvent, ExecHandle, ExecOutcome as ConsonanceOutcome, ExecState, Executor, FailScope as ConsonanceFailScope, HeuristicKind, PlanAtom, SolverError};
use rug::Rational;
use semitone::rational::Rational as SmtRational;
use serde_json::Value;

/// Timeline-based [`Planner`] backend powered by [`consonance`] for RiDDLe
/// domains (`kind == "riddle"`).
#[derive(Clone, Debug, Default)]
pub struct ConsonancePlanner {
    heuristic: HeuristicKind,
}

impl ConsonancePlanner {
    /// Creates a new [`ConsonancePlanner`] using the default Consonance heuristic.
    pub fn new() -> Self {
        Self::default()
    }

    /// Selects a specific [`HeuristicKind`] for spawned sessions.
    pub fn with_heuristic(mut self, heuristic: HeuristicKind) -> Self {
        self.heuristic = heuristic;
        self
    }
}

impl Planner for ConsonancePlanner {
    fn kind(&self) -> &str {
        "riddle"
    }

    fn validate_domain(&self, content: &str) -> Result<(), PlannerError> {
        let mut exec = Executor::with_heuristic(self.heuristic);
        exec.read_riddle(content).map_err(|e| PlannerError::InvalidDomain(e.to_string()))
    }

    fn spawn_session(&self, config: SessionConfig, on_event: Box<dyn Fn(SessionEvent) + Send + 'static>) -> Box<dyn PlanSession> {
        let exec_config = ExecConfig {
            heuristic: self.heuristic,
            dispatch_predicates: config.dispatch_predicates,
            solve_timeout: config.solve_timeout,
            thread_name: Some(format!("coco-planner-{}", config.name)),
        };

        let handle = ExecHandle::spawn_with_callback(exec_config, move |ev| {
            on_event(map_event(ev));
        });

        Box::new(ConsonanceSession { handle })
    }
}

struct ConsonanceSession {
    handle: ExecHandle,
}

impl PlanSession for ConsonanceSession {
    fn state(&self) -> PlannerState {
        map_state(self.handle.state())
    }

    fn solve(&self, domain: &str, problem: Option<&str>) {
        let script = match problem.filter(|p| !p.trim().is_empty()) {
            Some(p) => format!("{domain}\n{p}"),
            None => domain.to_owned(),
        };
        self.handle.solve(script);
    }

    fn tell(&self, fragment: &str, now: i64) {
        self.handle.tell(fragment, Rational::from(now));
    }

    fn start_execution(&self) {
        self.handle.start_execution();
    }

    fn replan(&self, now: i64) {
        self.handle.replan(Rational::from(now));
    }

    fn fail_and_replan(&self, id: usize, scope: FailScope, now: i64) {
        let c_scope = match scope {
            FailScope::AtomOnly => ConsonanceFailScope::AtomOnly,
            FailScope::PredicateArgs => ConsonanceFailScope::PredicateArgs,
        };
        self.handle.fail_and_replan(id, c_scope, Rational::from(now));
    }

    fn stop(&self) {
        self.handle.stop();
    }

    fn due_ends(&self, tick: i64) -> Vec<PlanTask> {
        self.handle.due_ends(Rational::from(tick)).into_iter().map(convert_atom).collect()
    }

    fn due_starts(&self, tick: i64) -> Vec<PlanTask> {
        self.handle.due_starts(Rational::from(tick)).into_iter().map(convert_atom).collect()
    }

    fn start_task(&self, id: usize, tick: i64) -> Result<ExecOutcome, PlannerError> {
        self.handle.start_atom(id, Rational::from(tick)).map(map_outcome).map_err(map_solver_error)
    }

    fn end_task(&self, id: usize, tick: i64) -> Result<ExecOutcome, PlannerError> {
        self.handle.end_atom(id, Rational::from(tick)).map(map_outcome).map_err(map_solver_error)
    }

    fn delay_start(&self, id: usize, min_tick: i64) -> Result<ExecOutcome, PlannerError> {
        self.handle.delay_start(id, Rational::from(min_tick)).map(map_outcome).map_err(map_solver_error)
    }

    fn delay_end(&self, id: usize, min_tick: i64) -> Result<ExecOutcome, PlannerError> {
        self.handle.delay_end(id, Rational::from(min_tick)).map(map_outcome).map_err(map_solver_error)
    }

    fn to_json(&self) -> Option<Value> {
        self.handle.to_json()
    }
}

fn map_event(ev: ExecEvent) -> SessionEvent {
    match ev {
        ExecEvent::StateChanged { state, atoms, error, plan } => SessionEvent::StateChanged {
            state: map_state(state),
            tasks: atoms.map(|list| list.into_iter().map(convert_atom).collect()),
            error,
            plan,
        },
        ExecEvent::PlanUpdated { atoms, plan } => SessionEvent::PlanUpdated { tasks: atoms.into_iter().map(convert_atom).collect(), plan },
    }
}

fn map_state(s: ExecState) -> PlannerState {
    match s {
        ExecState::Idle => PlannerState::Idle,
        ExecState::Reasoning => PlannerState::Reasoning,
        ExecState::Ready => PlannerState::Ready,
        ExecState::Executing => PlannerState::Executing,
        ExecState::Replanning => PlannerState::Replanning,
        ExecState::Executed => PlannerState::Executed,
        ExecState::Inconsistent => PlannerState::Inconsistent,
        ExecState::Aborted => PlannerState::Aborted,
        ExecState::Error => PlannerState::Error,
    }
}

fn map_atom_state(s: AtomExecState) -> TaskState {
    match s {
        AtomExecState::Pending => TaskState::Pending,
        AtomExecState::Executing => TaskState::Executing,
        AtomExecState::Completed => TaskState::Completed,
        AtomExecState::Failed => TaskState::Failed,
    }
}

fn map_outcome(o: ConsonanceOutcome) -> ExecOutcome {
    match o {
        ConsonanceOutcome::Applied => ExecOutcome::Applied,
        ConsonanceOutcome::NeedsReplan => ExecOutcome::NeedsReplan,
    }
}

fn map_solver_error(err: SolverError) -> PlannerError {
    match err {
        SolverError::Inconsistent => PlannerError::Inconsistent,
        SolverError::Timeout => PlannerError::Timeout,
        SolverError::Cancelled => PlannerError::Cancelled,
        other => PlannerError::Execution(other.to_string()),
    }
}

fn convert_atom(atom: PlanAtom) -> PlanTask {
    PlanTask {
        id: atom.id,
        predicate: atom.predicate,
        timeline: atom.timeline,
        args: atom.args.into_iter().map(|(k, v)| (k, convert_value(v))).collect(),
        state: map_atom_state(atom.state),
    }
}

fn convert_value(val: AtomValue) -> TaskValue {
    match val {
        AtomValue::Bool(b) => TaskValue::Bool(b),
        AtomValue::Int(r) => {
            if *r.denom() == 1
                && let Some(i) = r.numer().to_i64()
            {
                TaskValue::Int(i)
            } else {
                TaskValue::Float(r.to_f64())
            }
        }
        AtomValue::Real(ir) => match ir.rational_part() {
            SmtRational::Finite(r) => TaskValue::Float(r.to_f64()),
            _ => TaskValue::Null,
        },
        AtomValue::String(s) => TaskValue::String(s),
        AtomValue::Object { id, name, .. } => TaskValue::Symbol(name.unwrap_or_else(|| format!("obj-{id}"))),
        AtomValue::Atom(id) => TaskValue::Int(id as i64),
        AtomValue::Unassigned => TaskValue::Null,
    }
}
