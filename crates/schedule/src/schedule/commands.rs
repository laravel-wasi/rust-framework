use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use comfy_table::Cell;
use futures_util::stream::{FuturesUnordered, StreamExt};
use jiff::{Timestamp, Unit, ZonedDateTime};
use serde::Serialize;
use tokio::sync::OnceCell;
use tokio::time::Instant;
use tracing::Instrument;

use super::events::{ScheduledTaskFailed, ScheduledTaskFinished, ScheduledTaskSkipped, ScheduledTaskStarting};
use super::task::cache_store;
use super::{Schedule, Task, TaskResult};
use crate::Result;
use crate::cache::Lock;
use crate::config::cache::StoreConfig;
use crate::console::markup::clean;
use crate::console::theme::elapsed;
use crate::console::{Commands, Console, ConsoleInternals as _, Invoke, clap, trap_stop};
use crate::container::Inject;
use crate::context::{Context, Internals};
use crate::errors::panic;
use crate::event;
use crate::foundation::telemetry::untraced;

pub fn register(commands: &mut Commands) {
    commands
        .add::<Run>()
        .add::<List>()
        .add::<Work>()
        .add::<ClearCache>()
        .add::<Interrupt>();
}

const INTERRUPT: &str = "laravel:schedule-interrupt";

/// How often a run with sub-minute tasks checks for `schedule:interrupt`'s signal.
const INTERRUPT_POLL: Duration = Duration::from_secs(1);

/// How long the signal stays in the cache, well past the end of every run it interrupts.
const INTERRUPT_KEPT_FOR: Duration = Duration::from_hours(1);

/// Interrupt the current scheduler run.
#[derive(clap::Parser)]
#[command(name = "schedule:interrupt")]
struct Interrupt;

#[crate::console::command]
impl Interrupt {
    async fn handle(self, schedule: Inject<Schedule>, console: &mut Console) -> Result<()> {
        let cache = &crate::config().cache;
        let name = schedule.cache_store.as_deref().unwrap_or(&cache.default);
        match cache.stores.get(name) {
            Some(StoreConfig::Discard) => {
                return Err(crate::error::fail(format!(
                    "the cache store `{name}` keeps nothing, so no scheduler would see this; set `CACHE_STORE` to \
                     a shared store, such as `database` or `redis`, or call `use_cache` with one"
                )));
            }
            Some(StoreConfig::Memory) => console.warn(format!(
                "Cache store `{name}` only reaches this process. Set `CACHE_STORE` to a shared store, such as \
                 `database`, or call `use_cache` with one."
            )),
            _ => {}
        }

        cache_store(schedule.cache_store.as_deref())?
            .put(INTERRUPT, crate::str::uuid7().to_string(), INTERRUPT_KEPT_FOR)
            .await?;
        console.success("Interrupt signal sent.");
        Ok(())
    }
}

/// `schedule:interrupt`'s signal, as one run sees it: a new value since the run first read it.
struct InterruptSignal {
    store: Option<String>,
    /// The value at the run's first successful read, or `None` before it.
    started_with: Option<Option<String>>,
    received: bool,
}

impl InterruptSignal {
    const fn new(store: Option<String>) -> Self {
        Self {
            store,
            started_with: None,
            received: false,
        }
    }

    async fn check(&mut self) {
        let read = panic::catch(async { cache_store(self.store.as_deref())?.get::<String>(INTERRUPT).await }).await;
        match (read, &self.started_with) {
            (Ok(value), None) => self.started_with = Some(value),
            // Only a new signal interrupts, not one that expired or `cache:clear` removed...
            (Ok(value), Some(started_with)) => self.received |= value.is_some() && value != *started_with,
            (Err(error), _) => crate::foundation::telemetry::logging(&error, || {
                tracing::warn!(
                    target: crate::foundation::telemetry::SCHEDULE_TARGET,
                    %error,
                    "The scheduler couldn't read the interrupt signal from the cache"
                )
            }),
        }
    }
}

/// Options for one bounded scheduler tick (used by `POST /__laravel/schedule/run` on Wasm/serverless hosts).
#[derive(Debug, Clone, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleTickOptions {
    /// Optional UTC Unix timestamp in milliseconds at which to evaluate due tasks.
    /// When omitted, the guest clock is used.
    #[serde(default)]
    pub now_unix_ms: Option<i64>,
}

/// Summary returned by [`run_tick`] and `POST /__laravel/schedule/run`.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct ScheduleTickReport {
    /// Number of scheduled tasks whose cron expression matched the evaluated minute.
    pub due: u64,
    /// Number of due tasks that were admitted and executed (including tasks that failed).
    pub ran: u64,
    /// Number of due tasks skipped because an overlap or `on_one_runner` lock was already held.
    pub skipped_locked: u64,
    /// Number of executed tasks (or task filters/listeners) that failed.
    pub failed: u64,
    /// Wall-clock duration of the tick in milliseconds.
    pub elapsed_ms: u64,
}

/// Evaluate all tasks due in the target minute and run them once with overlap locks.
///
/// Unlike `schedule:run`, this never sleeps for sub-minute repeats — serverless/Wasm hosts invoke
/// it once per cron tick via `POST /__laravel/schedule/run` (or Cloudflare Workers `scheduled`).
///
/// # Errors
///
/// Fails when `now_unix_ms` is outside the representable timestamp range.
///
/// # Panics
///
/// Panics outside a request, a command, or an [`Application::scope`](crate::Application::scope).
pub async fn run_tick(options: ScheduleTickOptions) -> Result<ScheduleTickReport> {
    let started = crate::rt::Instant::now();
    let context = Context::expect("`schedule::run_tick`");
    let schedule: Inject<Schedule> = crate::container::built("laravel::schedule::run_tick()");
    let now = match options.now_unix_ms {
        Some(ms) => Timestamp::from_millisecond(ms)
            .map_err(|error| crate::error::fail(format!("invalid `now_unix_ms` ({ms}): {error}")))?,
        None => crate::now().timestamp(),
    };

    let due_indices: Vec<usize> = schedule
        .tasks
        .iter()
        .enumerate()
        .filter_map(|(index, task)| task.is_due(now, context.config()).then_some(index))
        .collect();

    let mut report = ScheduleTickReport {
        due: u64::try_from(due_indices.len()).unwrap_or(u64::MAX),
        ..ScheduleTickReport::default()
    };

    if due_indices.is_empty() {
        report.elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        return Ok(report);
    }

    let invocation = Invocation {
        invoke: Invoke::try_current(),
        context: context.clone(),
        schedule: schedule.clone(),
        elections: schedule.tasks.iter().map(|_| OnceCell::new()).collect(),
        minute: now,
        captured: true,
    };

    let mut running = FuturesUnordered::new();
    let mut next_index = 0usize;
    let mut blocking: Option<usize> = None;
    loop {
        if next_index == due_indices.len() && running.is_empty() {
            break;
        }
        let candidate = (blocking.is_none() && next_index < due_indices.len()).then(|| due_indices[next_index]);
        tokio::select! {
            biased;
            Some((index, outcome)) = running.next(), if !running.is_empty() => {
                if blocking == Some(index) {
                    blocking = None;
                }
                record_tick_outcome(&mut report, outcome);
            }
            () = std::future::ready(()), if candidate.is_some() => {
                let index = candidate.unwrap();
                next_index += 1;
                if schedule.tasks[index].blocking {
                    blocking = Some(index);
                }
                let invocation = invocation.clone();
                running.push(async move { (index, invocation.attempt_outcome(index).await) });
            }
        }
    }

    report.elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    Ok(report)
}

fn record_tick_outcome(report: &mut ScheduleTickReport, outcome: Result<TickOutcome>) {
    match outcome {
        Ok(TickOutcome::Ran { failed }) => {
            report.ran += 1;
            if failed {
                report.failed += 1;
            }
        }
        Ok(TickOutcome::SkippedLocked { listener_failed }) => {
            report.skipped_locked += 1;
            if listener_failed {
                report.failed += 1;
            }
        }
        Ok(TickOutcome::SkippedFilter { listener_failed }) => {
            if listener_failed {
                report.failed += 1;
            }
        }
        Ok(TickOutcome::AdmitFailed) => {
            report.failed += 1;
        }
        Err(error) => {
            report.ran += 1;
            report.failed += 1;
            Context::expect("scheduled tick failure").report_rendered(&error);
        }
    }
}

enum TickOutcome {
    Ran { failed: bool },
    SkippedLocked { listener_failed: bool },
    SkippedFilter { listener_failed: bool },
    AdmitFailed,
}

/// Run due scheduled tasks.
#[derive(clap::Parser)]
#[command(name = "schedule:run")]
struct Run {
    /// Say nothing when no task is due, as `schedule:work` runs it every minute.
    #[arg(long, hide = true)]
    silent_when_idle: bool,
}

#[crate::console::command]
impl Run {
    async fn handle(self, schedule: Inject<Schedule>, console: &mut Console) -> Result<u8> {
        let context = Context::expect("the `schedule:run` command");
        let mut stop = trap_stop(console)?;
        let now = crate::now().timestamp();
        let deadline = Instant::now() + remaining_minute(now);

        let due: Vec<_> = schedule
            .tasks
            .iter()
            .enumerate()
            .filter_map(|(index, task)| task.is_due(now, context.config()).then_some(index))
            .collect();
        if due.is_empty() && !self.silent_when_idle {
            console.info("No scheduled tasks are due.");
        }

        let invocation = Invocation {
            invoke: Some(Invoke::current()),
            context: context.clone(),
            schedule: schedule.clone(),
            elections: schedule.tasks.iter().map(|_| OnceCell::new()).collect(),
            minute: now,
            captured: console.is_captured(),
        };

        let mut running = FuturesUnordered::new();
        let mut active = vec![false; schedule.tasks.len()];
        let mut repeats = vec![None; schedule.tasks.len()];
        let has_repeats = due.iter().any(|index| schedule.tasks[*index].repeat_seconds.is_some());
        let mut initial = 0;
        let mut repeat_cursor = 0;
        let mut blocking = None;
        let mut failed = false;
        let mut output_error = None;
        let mut interrupt = InterruptSignal::new(schedule.cache_store.clone());
        let mut polls = tokio::time::interval(INTERRUPT_POLL);
        polls.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            let now = Instant::now();
            let finished = *stop.borrow()
                || output_error.is_some()
                || (initial == due.len() && (!has_repeats || now >= deadline || interrupt.received));
            if finished && running.is_empty() {
                break;
            }
            let candidate = if finished || blocking.is_some() {
                None
            } else if initial < due.len() {
                Some((initial, due[initial]))
            } else {
                let ready = (0..due.len())
                    .map(|offset| (repeat_cursor + offset) % due.len())
                    .map(|position| (position, due[position]))
                    .find(|(_, index)| repeats[*index].is_some_and(|next| next <= now));
                if ready.is_none() {
                    repeat_cursor = 0;
                }
                ready
            };
            let next = repeats
                .iter()
                .flatten()
                .copied()
                .min()
                .unwrap_or(deadline)
                .min(deadline);
            tokio::select! {
                biased;
                Ok(()) = stop.changed() => {}
                // The first tick reads the signal before any task starts...
                _ = polls.tick(), if has_repeats && !finished => {
                    interrupt.check().instrument(untraced()).await;
                }
                Some(completion) = running.next(), if !running.is_empty() => {
                    let (index, result): (usize, Result<AttemptOutcome>) = completion;
                    active[index] = false;
                    if blocking == Some(index) {
                        blocking = None;
                    }
                    let progress = match result {
                        Ok(outcome) => {
                            failed |= outcome.failed;
                            outcome.progress
                        }
                        Err(error) => {
                            failed = true;
                            Context::expect("scheduled execution failure").report_rendered(&error);
                            Some(Progress::Failed {
                                name: schedule.tasks[index].description.clone(),
                                duration: None,
                                error: Some(error.to_string()),
                            })
                        }
                    };
                    if let Some(progress) = progress
                        && let Err(error) = write_progress(progress, console)
                    {
                        output_error.get_or_insert(error);
                    }
                }
                () = std::future::ready(()), if candidate.is_some() => {
                    let (position, index) = candidate.expect("eligible task");
                    let task = &schedule.tasks[index];
                    let checked = Instant::now();
                    if *stop.borrow() {
                        continue;
                    }
                    if initial < due.len() {
                        initial += 1;
                    } else if checked >= deadline {
                        continue;
                    } else {
                        repeat_cursor = (position + 1) % due.len();
                    }
                    repeats[index] = task.repeat_seconds.map(|seconds| checked + Duration::from_secs(u64::from(seconds)));
                    if active[index] {
                        continue;
                    }
                    active[index] = true;
                    if task.blocking {
                        blocking = Some(index);
                    }
                    let invocation = invocation.clone();
                    let handle = crate::task::spawn(async move { panic::catch(invocation.attempt(index)).await });
                    running.push(async move { (index, handle.await.map_err(crate::Error::from).flatten()) });
                }
                () = tokio::time::sleep_until(next), if !finished && blocking.is_none() && initial == due.len() => {}
            }
        }

        if let Some(error) = output_error {
            return Err(error);
        }
        Ok(u8::from(failed))
    }
}

struct AttemptOutcome {
    progress: Option<Progress>,
    failed: bool,
}

enum Progress {
    Finished {
        name: String,
        duration: Duration,
    },
    Failed {
        name: String,
        duration: Option<Duration>,
        error: Option<String>,
    },
}

fn write_progress(message: Progress, console: &mut Console) -> Result<()> {
    match message {
        Progress::Finished { name, duration } => {
            let duration = console.muted(&elapsed(duration));
            console.success(format!("{name}  {duration}"));
        }
        Progress::Failed { name, duration, error } => {
            let mut line = format!("{name} failed");
            if let Some(duration) = duration {
                line.push_str("  ");
                line.push_str(&console.muted(&elapsed(duration)));
            }
            if let Some(error) = error {
                line.push('\n');
                line.push_str(&clean(&error));
            }
            console.error(line);
        }
    }

    Ok(console.ensure_written()?)
}

#[derive(Clone)]
struct Invocation {
    /// Runs a task's command in the application.
    invoke: Option<Invoke>,
    /// The command's context, whose application each task gets a context of.
    context: Context,
    schedule: Inject<Schedule>,
    elections: Arc<[OnceCell<bool>]>,
    minute: Timestamp,
    captured: bool,
}

enum Admission {
    SkippedFilter,
    SkippedLocked,
    Admitted(Option<Lock>),
}

impl Invocation {
    /// Run one task for [`run_tick`], returning structured ran/skipped_locked/failed counts.
    async fn attempt_outcome(self, index: usize) -> Result<TickOutcome> {
        let (outcome, _progress) = self.attempt_detailed(index).await?;
        Ok(outcome)
    }

    /// Run one task, returning its progress line and whether the task or a listener failed.
    async fn attempt(self, index: usize) -> Result<AttemptOutcome> {
        let (outcome, progress) = self.attempt_detailed(index).await?;
        let failed = match outcome {
            TickOutcome::Ran { failed } => failed,
            TickOutcome::AdmitFailed => true,
            TickOutcome::SkippedLocked { listener_failed } | TickOutcome::SkippedFilter { listener_failed } => {
                listener_failed
            }
        };
        Ok(AttemptOutcome { progress, failed })
    }

    async fn attempt_detailed(self, index: usize) -> Result<(TickOutcome, Option<Progress>)> {
        let task = &self.schedule.tasks[index];
        let task_span = || {
            tracing::info_span!(
                target: crate::foundation::telemetry::SCHEDULE_TARGET,
                "scheduled_task",
                task = %task.description,
                otel.name = %task.description,
                sentry.name = %task.description,
                sentry.op = "schedule.task",
                otel.status_code = tracing::field::Empty,
            )
        };

        let attempt_context = self.context.of_application();
        attempt_context
            .clone()
            .run_work(async {
                let overlap = match panic::catch(self.admit(index)).await {
                    Ok(Admission::Admitted(overlap)) => overlap,
                    Ok(Admission::SkippedFilter) => {
                        let listener_failed = emit(ScheduledTaskSkipped { task: task.info() }).await;
                        return Ok((TickOutcome::SkippedFilter { listener_failed }, None));
                    }
                    Ok(Admission::SkippedLocked) => {
                        let listener_failed = emit(ScheduledTaskSkipped { task: task.info() }).await;
                        return Ok((TickOutcome::SkippedLocked { listener_failed }, None));
                    }
                    Err(error) => {
                        let span = task_span();
                        crate::foundation::telemetry::fail(&span, &error);
                        let result = TaskResult {
                            task: task.info(),
                            exit_code: None,
                            error: Some(error.clone()),
                            duration: crate::time::ExactDuration::default(),
                            output: None,
                        };
                        return async {
                            Context::expect("scheduled filter failure").report_rendered(&error);
                            Ok((TickOutcome::AdmitFailed, Some(fail(result).await)))
                        }
                        .instrument(span)
                        .await;
                    }
                };

                async {
                    let span = tracing::Span::current();
                    let outcome = panic::catch(async {
                        let failed = emit(ScheduledTaskStarting { task: task.info() }).await;
                        Ok((failed, task.execute(self.invoke.as_ref(), self.captured).await))
                    })
                    .await;
                    if let Some(finish) = attempt_context.finish() {
                        finish.await;
                    }
                    let released = release(overlap).instrument(untraced()).await;
                    let (mut failed, mut result) =
                        outcome.inspect_err(|error| crate::foundation::telemetry::fail(&span, error))?;
                    if let Err(error) = released {
                        result.error.get_or_insert(error);
                    }
                    failed |= attempt_context
                        .clone()
                        .with_own_finish()
                        .run_work(emit(ScheduledTaskFinished { result: result.clone() }))
                        .await;
                    if let Some(error) = &result.error {
                        crate::foundation::telemetry::fail(&span, error);
                        return Ok((TickOutcome::Ran { failed: true }, Some(fail(result).await)));
                    }
                    if failed {
                        // A failed listener has no reason of its own...
                        crate::foundation::telemetry::fail(
                            &span,
                            &crate::foundation::telemetry::Summary::new("_OTHER", "a listener of the task failed"),
                        );
                    }

                    let progress = Progress::Finished {
                        name: result.task.name.clone(),
                        duration: result.duration.into(),
                    };
                    Ok((TickOutcome::Ran { failed }, Some(progress)))
                }
                .instrument(task_span())
                .await
            })
            .await
    }

    async fn admit(&self, index: usize) -> Result<Admission> {
        let task = &self.schedule.tasks[index];
        let store = self.schedule.cache_store.as_deref();
        if !task.filters_pass(self.minute).await? {
            return Ok(Admission::SkippedFilter);
        }
        let overlap = task.overlap_lock(store)?;

        // The scheduler's own locks and claims aren't the application's work, unlike its filters...
        if let Some(lock) = &overlap
            && lock.is_locked().instrument(untraced()).await?
        {
            return Ok(Admission::SkippedLocked);
        }

        if task.on_one_runner
            && !*self.elections[index]
                .get_or_try_init(|| task.runner_should_run(self.minute, store).instrument(untraced()))
                .await?
        {
            return Ok(Admission::SkippedLocked);
        }

        if let Some(lock) = &overlap
            && !lock.acquire().instrument(untraced()).await?
        {
            return Ok(Admission::SkippedLocked);
        }
        Ok(Admission::Admitted(overlap))
    }
}

async fn fail(result: TaskResult) -> Progress {
    let progress = Progress::Failed {
        name: result.task.name.clone(),
        duration: Some(result.duration.into()),
        error: result.error.as_ref().map(ToString::to_string),
    };
    emit(ScheduledTaskFailed { result }).await;
    progress
}

async fn release(overlap: Option<Lock>) -> Result<()> {
    let Some(lock) = overlap else {
        return Ok(());
    };
    panic::catch(lock.release()).await.map(drop).inspect_err(|error| {
        Context::expect("scheduled overlap lock release").report(error.clone());
    })
}

/// List scheduled tasks.
#[derive(clap::Parser)]
#[command(name = "schedule:list")]
struct List {
    /// Print the tasks as JSON.
    #[arg(long)]
    json: bool,
}

#[crate::console::command]
impl List {
    async fn handle(self, schedule: Inject<Schedule>, console: &mut Console) -> Result<()> {
        let now = crate::now().timestamp();
        let locks = schedule
            .tasks
            .iter()
            .any(|task| task.on_one_runner || task.overlap_expiration.is_some());
        if locks {
            let cache = &crate::config().cache;
            let name = schedule.cache_store.as_deref().unwrap_or(&cache.default);
            if matches!(cache.stores.get(name), Some(StoreConfig::Memory)) {
                console.warn(format!(
                    "Cache store `{name}` keeps its locks in one process, so `without_overlapping` and \
                     `on_one_runner` can't see the other runs of the scheduler. Set `CACHE_STORE=database`, or call \
                     `use_cache` with a shared store."
                ));
            }
        }
        let mut locked = Vec::with_capacity(schedule.tasks.len());
        for task in &schedule.tasks {
            locked.push(match task.overlap_lock(schedule.cache_store.as_deref())? {
                Some(lock) => lock.is_locked().await?,
                None => false,
            });
        }
        let tasks = schedule.tasks.iter().zip(locked);

        if self.json {
            let tasks = tasks
                .map(|(task, has_mutex)| JsonListing::new(task, now, has_mutex))
                .collect::<Result<Vec<_>>>()?;
            console.line(serde_json::to_string(&tasks)?);
        } else if schedule.tasks.is_empty() {
            console.info("No scheduled tasks found.");
        } else {
            let verbose = console.is_verbose();
            let repeats = schedule.tasks.iter().any(|task| task.repeat_seconds.is_some());
            let mut headers = vec!["Task"];
            if verbose {
                headers.push("Command");
            }
            headers.push("Schedule");
            if repeats {
                headers.push("Repeat");
            }
            headers.push("Next run (UTC)");

            console.listing(
                headers,
                tasks.map(|(task, has_mutex)| {
                    let label = if has_mutex {
                        format!("{} [locked]", task.description)
                    } else {
                        task.description.clone()
                    };
                    let mut row = vec![Cell::new(label)];
                    if verbose {
                        row.push(Cell::new(task.command_line().unwrap_or_default()));
                    }
                    row.push(Cell::new(task.fields.join(" ")));
                    if repeats {
                        row.push(Cell::new(
                            task.repeat_seconds
                                .map_or(String::new(), |seconds| format!("{seconds}s")),
                        ));
                    }
                    row.push(Cell::new(task.next_run(now).map_or_else(
                        || "No occurrence within four years".to_owned(),
                        |next| next.strftime("%Y-%m-%d %H:%M:%S").to_string(),
                    )));
                    row
                }),
            );
        }
        Ok(())
    }
}

#[derive(Serialize)]
struct JsonListing<'a> {
    expression: String,
    command: String,
    description: Option<&'a str>,
    next_due_date: String,
    next_due_date_human: String,
    timezone: &'static str,
    has_mutex: bool,
    repeat_seconds: Option<u8>,
    environments: &'a [String],
    on_one_server: bool,
}

impl<'a> JsonListing<'a> {
    fn new(task: &'a Task, now: Timestamp, has_mutex: bool) -> Result<Self> {
        let next = task.next_run(now).ok_or_else(|| {
            crate::error::fail(format!(
                "scheduled task `{}` has no occurrence within four years",
                task.description
            ))
        })?;
        Ok(Self {
            expression: task.fields.join(" "),
            command: task.command_line().unwrap_or_else(|| task.description.clone()),
            description: task.name.as_deref(),
            next_due_date: due_date(&next),
            next_due_date_human: from_now(now, &next)?,
            timezone: "UTC",
            has_mutex,
            repeat_seconds: task.repeat_seconds,
            environments: &task.environments,
            on_one_server: task.on_one_runner,
        })
    }
}

fn due_date(time: &ZonedDateTime) -> String {
    time.strftime("%Y-%m-%d %H:%M:%S %:z").to_string()
}

fn from_now(now: Timestamp, next: &ZonedDateTime) -> Result<String> {
    let current = now.to_zoned_datetime(jiff::tz::TimeZone::UTC);
    let months = (i64::from(next.year()) - i64::from(current.year())) * 12 + i64::from(next.month())
        - i64::from(current.month())
        - i64::from((next.day(), next.time()) < (current.day(), current.time()));
    let seconds = now.until((Unit::Second, next.timestamp()))?.get_seconds();
    let (count, unit) = [
        (months / 12, "year"),
        (months, "month"),
        (seconds / (7 * 86_400), "week"),
        (seconds / 86_400, "day"),
        (seconds / 3_600, "hour"),
        (seconds / 60, "minute"),
        (seconds, "second"),
    ]
    .into_iter()
    .find(|(count, _)| *count > 0)
    .unwrap_or((0, "second"));
    let plural = if count == 1 { "" } else { "s" };
    Ok(format!("{count} {unit}{plural} from now"))
}

/// Clear scheduled task overlap locks.
#[derive(clap::Parser)]
#[command(name = "schedule:clear-cache")]
struct ClearCache;

#[crate::console::command]
impl ClearCache {
    async fn handle(self, schedule: Inject<Schedule>, console: &mut Console) -> Result<()> {
        let mut cleared = false;
        for task in &schedule.tasks {
            if let Some(lock) = task.overlap_lock(schedule.cache_store.as_deref())?
                && lock.is_locked().await?
            {
                lock.force_release().await?;
                console.success(format!("Overlap lock cleared for `{}`.", task.description));
                cleared = true;
            }
        }
        if !cleared {
            console.info("No overlap locks found.");
        }
        Ok(())
    }
}

/// Run the scheduler every minute.
#[derive(clap::Parser)]
#[command(name = "schedule:work")]
struct Work;

#[crate::console::command(long_running)]
impl Work {
    async fn handle(self, console: &mut Console) -> Result<u8> {
        if console.is_captured() {
            console.error("the `schedule:work` command requires the application's binary; use `schedule:run` to test scheduled tasks in-process");
            return Ok(1);
        }
        let mut stop = trap_stop(console)?;
        console.info("Running scheduled tasks every minute. Press Ctrl+C to stop.");
        let mut runs = FuturesUnordered::new();
        let timer = tokio::time::sleep(until_next_minute());
        tokio::pin!(timer);
        let mut last_minute = None;
        loop {
            if *stop.borrow() {
                break;
            }
            tokio::select! {
                biased;
                Ok(()) = stop.changed() => break,
                result = runs.next(), if !runs.is_empty() => {
                    if let Some(Err(error)) = result {
                        console.error(format!("failed to wait for the scheduler process: {error}"));
                    }
                }
                () = &mut timer => {
                    let minute = crate::now().timestamp().as_second().div_euclid(60);
                    if last_minute != Some(minute) {
                        let mut child = spawn_run(console.is_quiet())?;
                        runs.push(async move { child.wait().await });
                        last_minute = Some(minute);
                    }
                    timer.as_mut().reset(tokio::time::Instant::now() + until_next_minute());
                }
            }
        }
        while let Some(result) = runs.next().await {
            result?;
        }
        Ok(0)
    }
}

fn spawn_run(quiet: bool) -> std::io::Result<laravel_core::rt::process::Child> {
    let mut command = laravel_core::rt::process::Command::new(std::env::current_exe()?);
    command
        .arg("schedule:run")
        .arg("--no-interaction")
        .arg("--silent-when-idle")
        .current_dir(&crate::config().app.base_path)
        .stdin(Stdio::null())
        .kill_on_drop(true);
    if quiet {
        command.arg("--quiet");
    }

    command.spawn()
}

fn until_next_minute() -> Duration {
    remaining_minute(crate::now().timestamp())
}

fn remaining_minute(now: Timestamp) -> Duration {
    let nanos = now.as_nanosecond().rem_euclid(60_000_000_000);
    Duration::from_nanos((60_000_000_000 - nanos) as u64)
}

async fn emit<E: Send + Sync + 'static>(event: E) -> bool {
    let Err(error) = panic::catch(event::dispatch(event)).await else {
        return false;
    };
    Context::expect("scheduler event failure").report(error);
    true
}
