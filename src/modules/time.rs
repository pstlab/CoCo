use crate::{
    CoCo, CoCoError,
    db::Database,
    kb::{KnowledgeBase, KnowledgeBaseError},
    modules::CoCoModule,
};
use clips::{ClipsValue, Type};
use jiff::{Timestamp, civil::Weekday, tz::TimeZone};
use std::{collections::HashMap, time::Duration};
use tokio::{
    sync::mpsc,
    time::{Instant, sleep_until},
};
use tracing::{debug, error, warn};

const CLOCK_TEMPLATE: &str = r#"
(deftemplate clock
    (slot year (type INTEGER))
    (slot month (type INTEGER))
    (slot day (type INTEGER))
    (slot weekday (type SYMBOL) (allowed-symbols mon tue wed thu fri sat sun))
    (slot hour (type INTEGER))
    (slot minute (type INTEGER))
    (slot time (type INTEGER)))
"#;

const TIMER_FIRED_TEMPLATE: &str = r#"
(deftemplate timer-fired
    (slot id (type SYMBOL)))
"#;

enum TimerCommand {
    ScheduleIn { id: String, delay: Duration },
    ScheduleAt { id: String, target: Timestamp },
    Cancel { id: String },
}

pub struct TimeModule {
    tz: TimeZone,
    kb: Option<KnowledgeBase>,
    cmd_rx: Option<mpsc::UnboundedReceiver<TimerCommand>>,
}

impl Default for TimeModule {
    fn default() -> Self {
        Self::new(TimeZone::system())
    }
}

impl TimeModule {
    pub fn new(tz: TimeZone) -> Self {
        Self { tz, kb: None, cmd_rx: None }
    }
}

impl<D: Database> CoCoModule<D> for TimeModule {
    async fn setup(&mut self, kb: &KnowledgeBase) -> Result<(), CoCoError> {
        kb.build_construct(CLOCK_TEMPLATE).await?;
        kb.build_construct(TIMER_FIRED_TEMPLATE).await?;

        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();

        // (now) -> INTEGER (Unix epoch ms)
        kb.add_udf("now", vec![Type::INTEGER], 0, 0, vec![], |_env, _ctx| ClipsValue::Integer(Timestamp::now().as_millisecond())).await?;

        // (schedule-in <id:SYMBOL> <seconds:INTEGER|FLOAT>)
        let tx = cmd_tx.clone();
        kb.add_udf("schedule-in", vec![Type::VOID], 2, 2, vec![vec![Type::SYMBOL], vec![Type::INTEGER, Type::FLOAT]], move |_env, ctx| {
            let id = match ctx.get_next_argument(Type::SYMBOL) {
                Some(ClipsValue::Symbol(s)) => s,
                _ => {
                    ctx.throw_error();
                    return ClipsValue::Void();
                }
            };
            let secs = match ctx.get_next_argument(Type::INTEGER | Type::FLOAT) {
                Some(ClipsValue::Integer(i)) => i as f64,
                Some(ClipsValue::Float(f)) => f,
                _ => {
                    ctx.throw_error();
                    return ClipsValue::Void();
                }
            };
            if !secs.is_finite() || secs < 0.0 {
                error!("Invalid delay ({secs}) in schedule-in UDF for timer '{id}'");
                ctx.throw_error();
                return ClipsValue::Void();
            }
            let _ = tx.send(TimerCommand::ScheduleIn { id, delay: Duration::from_secs_f64(secs) });
            ClipsValue::Void()
        })
        .await?;

        // (schedule-at <id:SYMBOL> <timestamp:INTEGER(ms)|STRING(RFC3339)>)
        let tx = cmd_tx.clone();
        kb.add_udf("schedule-at", vec![Type::VOID], 2, 2, vec![vec![Type::SYMBOL], vec![Type::INTEGER, Type::STRING]], move |_env, ctx| {
            let id = match ctx.get_next_argument(Type::SYMBOL) {
                Some(ClipsValue::Symbol(s)) => s,
                _ => {
                    ctx.throw_error();
                    return ClipsValue::Void();
                }
            };
            let target = match ctx.get_next_argument(Type::INTEGER | Type::STRING) {
                Some(ClipsValue::Integer(ms)) => match Timestamp::from_millisecond(ms) {
                    Ok(ts) => ts,
                    Err(e) => {
                        error!("Invalid epoch ms ({ms}) in schedule-at UDF: {e}");
                        ctx.throw_error();
                        return ClipsValue::Void();
                    }
                },
                Some(ClipsValue::String(s)) => match s.parse::<Timestamp>() {
                    Ok(ts) => ts,
                    Err(e) => {
                        error!("Invalid RFC3339 timestamp '{s}' in schedule-at UDF: {e}");
                        ctx.throw_error();
                        return ClipsValue::Void();
                    }
                },
                _ => {
                    ctx.throw_error();
                    return ClipsValue::Void();
                }
            };
            let _ = tx.send(TimerCommand::ScheduleAt { id, target });
            ClipsValue::Void()
        })
        .await?;

        // (cancel-timer <id:SYMBOL>)
        let tx = cmd_tx;
        kb.add_udf("cancel-timer", vec![Type::VOID], 1, 1, vec![vec![Type::SYMBOL]], move |_env, ctx| {
            let id = match ctx.get_next_argument(Type::SYMBOL) {
                Some(ClipsValue::Symbol(s)) => s,
                _ => {
                    ctx.throw_error();
                    return ClipsValue::Void();
                }
            };
            let _ = tx.send(TimerCommand::Cancel { id });
            ClipsValue::Void()
        })
        .await?;

        self.kb = Some(kb.clone());
        self.cmd_rx = Some(cmd_rx);
        Ok(())
    }

    async fn init(self, _coco: CoCo<D>) -> Result<(), CoCoError> {
        let kb = self.kb.ok_or_else(|| CoCoError::Module("TimeModule must be registered via CoCo::builder().with_module(...)".to_owned()))?;
        let cmd_rx = self.cmd_rx.ok_or_else(|| CoCoError::Module("TimeModule timer channel not initialized".to_owned()))?;

        // 1. Popola subito il fatto (clock ...) all'avvio
        upsert_clock(&kb, &self.tz).await?;

        // 2. Task orologio allineato allo scoccare di ogni minuto
        let clock_kb = kb.clone();
        let tz = self.tz;
        tokio::spawn(async move {
            loop {
                let now_ms = Timestamp::now().as_millisecond();
                let wait_ms = (60_000 - now_ms.rem_euclid(60_000)) as u64 + 5;
                sleep_until(Instant::now() + Duration::from_millis(wait_ms)).await;

                match upsert_clock(&clock_kb, &tz).await {
                    Ok(()) => {}
                    Err(KnowledgeBaseError::ChannelClosed) => break,
                    Err(e) => error!("Failed to update clock fact: {e}"),
                }
            }
        });

        // 3. Task scheduler per i timer event-driven
        tokio::spawn(run_timer_loop(kb, cmd_rx));

        Ok(())
    }
}

async fn upsert_clock(kb: &KnowledgeBase, tz: &TimeZone) -> Result<(), KnowledgeBaseError> {
    let zoned = Timestamp::now().to_zoned_datetime(tz.clone());
    let weekday = match zoned.weekday() {
        Weekday::Monday => "mon",
        Weekday::Tuesday => "tue",
        Weekday::Wednesday => "wed",
        Weekday::Thursday => "thu",
        Weekday::Friday => "fri",
        Weekday::Saturday => "sat",
        Weekday::Sunday => "sun",
    };

    let slots = HashMap::from([
        ("year".to_owned(), ClipsValue::Integer(i64::from(zoned.year()))),
        ("month".to_owned(), ClipsValue::Integer(i64::from(zoned.month()))),
        ("day".to_owned(), ClipsValue::Integer(i64::from(zoned.day()))),
        ("weekday".to_owned(), ClipsValue::Symbol(weekday.to_owned())),
        ("hour".to_owned(), ClipsValue::Integer(i64::from(zoned.hour()))),
        ("minute".to_owned(), ClipsValue::Integer(i64::from(zoned.minute()))),
        ("time".to_owned(), ClipsValue::Integer(zoned.timestamp().as_millisecond())),
    ]);

    kb.upsert_ephemeral_fact("clock", "clock", slots).await
}

async fn run_timer_loop(kb: KnowledgeBase, mut cmd_rx: mpsc::UnboundedReceiver<TimerCommand>) {
    let mut timers: HashMap<String, Instant> = HashMap::new();

    loop {
        match timers.values().copied().min() {
            Some(deadline) => {
                tokio::select! {
                    cmd = cmd_rx.recv() => {
                        let Some(cmd) = cmd else { break; };
                        apply_timer_cmd(&mut timers, cmd);
                    }
                    () = sleep_until(deadline) => {
                        let now = Instant::now();
                        let due: Vec<String> = timers
                            .iter()
                            .filter(|&(_id, &dl)| dl <= now).map(|(id, &_dl)| id.clone())
                            .collect();

                        for id in due {
                            timers.remove(&id);
                            debug!("Firing timer '{id}'");
                            let slots = HashMap::from([("id".to_owned(), ClipsValue::Symbol(id.clone()))]);
                            match kb.pulse_ephemeral_fact("timer-fired", slots).await {
                                Ok(()) => {}
                                Err(KnowledgeBaseError::ChannelClosed) => return,
                                Err(e) => warn!("Failed to pulse timer-fired '{id}': {e}"),
                            }
                        }
                    }
                }
            }
            None => {
                let Some(cmd) = cmd_rx.recv().await else {
                    break;
                };
                apply_timer_cmd(&mut timers, cmd);
            }
        }
    }
}

fn apply_timer_cmd(timers: &mut HashMap<String, Instant>, cmd: TimerCommand) {
    match cmd {
        TimerCommand::ScheduleIn { id, delay } => {
            debug!("Scheduling timer '{id}' in {delay:?}");
            timers.insert(id, Instant::now() + delay);
        }
        TimerCommand::ScheduleAt { id, target } => {
            let remaining_ms = target.as_millisecond().saturating_sub(Timestamp::now().as_millisecond());
            let delay = Duration::from_millis(remaining_ms.max(0) as u64);
            debug!("Scheduling timer '{id}' at {target} (in {delay:?})");
            timers.insert(id, Instant::now() + delay);
        }
        TimerCommand::Cancel { id } => {
            debug!("Cancelling timer '{id}'");
            timers.remove(&id);
        }
    }
}
