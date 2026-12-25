pub(super) mod slot;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::rt::{Instant, JoinHandle};
use serde_json::Value;
use tokio::sync::watch;
use tracing::Instrument;

use self::slot::Slot;
use super::batch::{Ended, Limits};
#[cfg(feature = "database")]
use super::database::{self, FailedJob};
use super::events::{JobFailed, JobInfo, JobOutcome, JobProcessed};
use super::job::__Registration;
use super::payload::{Outcome, Payload, Place, Ran, unix_now};
use super::{
    ErasedDriver, ErasedJob, Failed, HEARTBEAT, JobId, JobOptions, JobTimedOut, QueueManager, Reservation, ReservedJob,
};
use crate::context::{Context, Internals, Values};
use crate::event::emit;
use crate::foundation::telemetry::untraced;
use crate::rate_limit::TooManyAttempts;
use crate::{Error, Result};

const DEFAULT_TRIES: u32 = 1;

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);

const ERRORS_TTL: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Debug)]
pub(crate) struct Processed {
    pub(crate) name: String,
    pub(crate) outcome: JobOutcome,
    pub(crate) duration: Duration,
    /// Why a failed or retrying attempt failed.
    pub(crate) error: Option<String>,
}

pub(crate) type Reserved = Arc<dyn ErasedJob>;

/// Default maximum number of jobs processed by one [`work_tick`](super::work_tick) call.
pub const DEFAULT_TICK_MAX_JOBS: u64 = 10;

/// Default wall-clock budget for one [`work_tick`](super::work_tick) call, in milliseconds.
pub const DEFAULT_TICK_MAX_TIME_MS: u64 = 20_000;

const fn default_tick_max_jobs() -> u64 {
    DEFAULT_TICK_MAX_JOBS
}

const fn default_tick_max_time_ms() -> u64 {
    DEFAULT_TICK_MAX_TIME_MS
}

/// Bounds for one tick of the queue worker (used by `POST /__laravel/queue/work` and serverless triggers).
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TickOptions {
    /// Queue connection to work; defaults to `config.queue.default`.
    #[serde(default)]
    pub connection: Option<String>,
    /// Queues to poll in priority order; defaults to the connection's default queue.
    #[serde(default)]
    pub queues: Vec<String>,
    /// Maximum number of jobs to process in this tick (default: 10).
    #[serde(default = "default_tick_max_jobs")]
    pub max_jobs: u64,
    /// How long this tick may start and run jobs, in milliseconds (default: 20_000).
    ///
    /// A job still running by then is stopped, even if its own timeout is longer. For the tick's first job,
    /// this counts as a timeout. A later job goes back to its queue, and the next tick runs it from the
    /// start.
    ///
    /// Going back doesn't use up an attempt. On SQS and Laravel Cloud, the job goes back in a new message
    /// that replaces the old one, and may run twice if that stops halfway. On a FIFO queue it keeps its
    /// message, and with it its place, while the cache counts how often it went back. So the workers of
    /// a FIFO queue need a cache store that they share, or going back uses up an attempt after all.
    ///
    /// Allow more than the longest job takes, along with the time the connection waits for a job, such as
    /// a Redis connection's `block_for`. A long job that other queues' jobs keep running ahead of may go
    /// back again and again, so give it a tick of its own.
    ///
    /// A job also goes back when another worker is still calling its batch's callbacks from an earlier run,
    /// after the tick has run the other jobs.
    ///
    /// A tick can outlast this time. A job that fails for good then runs its `failed` hook and its batch's
    /// callbacks, for up to as long again. When a job succeeds, its batch's callbacks have no time limit, so
    /// have them dispatch a job for anything that takes long. And stay well below the time the platform
    /// allows a request: callbacks that it cuts short start over in a later tick.
    #[serde(default = "default_tick_max_time_ms")]
    pub max_time_ms: u64,
}

impl Default for TickOptions {
    fn default() -> Self {
        Self {
            connection: None,
            queues: Vec::new(),
            max_jobs: DEFAULT_TICK_MAX_JOBS,
            max_time_ms: DEFAULT_TICK_MAX_TIME_MS,
        }
    }
}

/// Summary returned by one [`work_tick`](super::work_tick) call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TickReport {
    /// Total jobs processed during this tick (including failed and retried jobs).
    pub processed: u64,
    /// Jobs that permanently failed during this tick.
    pub failed: u64,
    /// `true` when the tick stopped due to `max_jobs` or `max_time_ms` rather than an empty queue.
    pub remaining_hint: bool,
    /// Elapsed wall-clock time for the tick, in milliseconds.
    pub elapsed_ms: u64,
}

/// Settlement decision for a push-delivered job (such as a Cloudflare Workers Queue message).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryAction {
    /// Acknowledge and remove the message from the queue.
    Ack,
    /// Retry the message after `delay`.
    Retry { delay: Duration },
    /// Permanently failed (already recorded in `failed_jobs` when configured); acknowledge the message.
    Fail,
}

/// Result of running a push-delivered job through the worker pipeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeliveryOutcome {
    /// The worker's semantic outcome for the attempt.
    pub outcome: JobOutcome,
    /// What the push-delivery platform should do with the message.
    pub action: DeliveryAction,
}

struct DeliveredJob {
    queue: String,
    payload: String,
    attempts: u32,
    action: Mutex<Option<DeliveryAction>>,
}

impl DeliveredJob {
    fn new(queue: String, payload: String, attempts: u32) -> Self {
        Self {
            queue,
            payload,
            attempts: attempts.max(1),
            action: Mutex::new(None),
        }
    }

    fn record(&self, action: DeliveryAction) {
        let mut slot = self.action.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        *slot = Some(action);
    }

    fn take_action(&self) -> DeliveryAction {
        let slot = self.action.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        slot.unwrap_or(DeliveryAction::Ack)
    }
}

impl ReservedJob for DeliveredJob {
    fn queue(&self) -> &str {
        &self.queue
    }

    fn payload(&self) -> &str {
        &self.payload
    }

    fn attempts(&self) -> u32 {
        self.attempts
    }

    async fn renew(&self) -> Result<Reservation> {
        Ok(Reservation::Held)
    }

    async fn delete(&self) -> Result<Reservation> {
        self.record(DeliveryAction::Ack);
        Ok(Reservation::Held)
    }

    async fn release(&self, delay: Duration) -> Result<Reservation> {
        self.record(DeliveryAction::Retry { delay });
        Ok(Reservation::Held)
    }

    async fn fail(&self, _error: &Error) -> Result<Failed> {
        self.record(DeliveryAction::Fail);
        Ok(Failed::Removed)
    }
}

pub(crate) struct Worker {
    connection: String,
    driver: Option<Arc<dyn ErasedDriver>>,
    #[cfg(feature = "database")]
    failed: Option<database::Failed>,
}

impl Worker {
    pub(crate) async fn new(manager: &QueueManager, connection: &str) -> Result<Self> {
        let driver = manager.driver(connection).await?;
        #[cfg_attr(
            not(feature = "database"),
            expect(unused_variables, reason = "failed jobs need a database")
        )]
        let failed = manager.failed()?;

        Ok(Self {
            connection: connection.to_owned(),
            driver: Some(driver),
            #[cfg(feature = "database")]
            failed,
        })
    }

    pub(crate) fn for_delivery(manager: &QueueManager, connection: &str) -> Result<Self> {
        #[cfg_attr(
            not(feature = "database"),
            expect(unused_variables, reason = "failed jobs need a database")
        )]
        let failed = manager.failed()?;

        Ok(Self {
            connection: connection.to_owned(),
            driver: None,
            #[cfg(feature = "database")]
            failed,
        })
    }

    pub(crate) async fn reserve(
        &self,
        queues: &[String],
        stop: &mut watch::Receiver<bool>,
    ) -> Result<Option<Reserved>> {
        let driver = self
            .driver
            .as_ref()
            .ok_or_else(|| crate::error::fail("this worker only processes push-delivered jobs"))?;
        driver.reserve(queues, stop).await
    }

    pub(crate) async fn process_delivery(
        &self,
        queue: &str,
        payload: String,
        attempts: u32,
    ) -> Result<DeliveryOutcome> {
        let delivered = Arc::new(DeliveredJob::new(queue.to_owned(), payload, attempts));
        let job: Reserved = Arc::clone(&delivered) as Reserved;
        let Ticked::Processed(processed) = self.process_with_budget(job, None, false, None).await? else {
            unreachable!("a delivered job runs to its end");
        };
        Ok(DeliveryOutcome {
            outcome: processed.outcome,
            action: delivered.take_action(),
        })
    }

    /// Process a reserved job. Returns `None` when the job went back to its queue instead, since this worker
    /// left while the job had to wait for another one.
    pub(crate) async fn process(&self, job: Reserved, slot: &mut Slot) -> Result<Option<Processed>> {
        let processing = self.process_with_budget(Arc::clone(&job), None, false, Some(slot));
        match processing.await? {
            Ticked::Processed(processed) => Ok(Some(processed)),
            Ticked::HandedBack => Ok(None),
            Ticked::Held => {
                self.hand_back(&job, false).await;
                Ok(None)
            }
        }
    }

    /// Process a reserved job with an optional remaining tick budget.
    ///
    /// When `defer_on_budget` is `true` and the job exceeds `budget` (where `budget` is shorter
    /// than the job's own timeout), the job is returned to the queue via [`ErasedJob::unreserve`],
    /// without consuming an attempt where the driver can, and [`Ticked::HandedBack`] is returned so the
    /// caller can stop the tick cleanly instead of falsely failing a healthy job.
    ///
    /// With a `budget`, or when it doesn't get its `slot` back, a job whose batch's callbacks another worker
    /// still calls doesn't run either. It stays reserved, for the caller to [keep](Self::keep) and hand back.
    pub(crate) async fn process_with_budget(
        &self,
        job: Reserved,
        budget: Option<Duration>,
        defer_on_budget: bool,
        slot: Option<&mut Slot>,
    ) -> Result<Ticked> {
        let started = Instant::now();
        let payload = match Payload::decode(job.payload()) {
            Ok(payload) => payload,
            Err(error) => return self.unreadable(&job, error, started).await.map(Ticked::Processed),
        };
        let options = __Registration::find(&payload.job)
            .map(|registered| registered.options())
            .unwrap_or_default();
        let job_timeout = options.timeout.map_or(DEFAULT_TIMEOUT, Duration::from);
        let budget_cuts_short = budget.is_some_and(|b| b < job_timeout);
        let timeout = budget.map_or(job_timeout, |b| job_timeout.min(b));
        let mut run = Run {
            worker: self,
            job: &job,
            place: Place {
                connection: &self.connection,
                queue: job.queue(),
                number: job.attempts(),
            },
            timeout,
            started,
            budget,
            defer_on_timeout: defer_on_budget && budget_cuts_short,
            expired: expired(&payload, &options),
            errors: options.max_errors.map(|max| Errors::new(payload.id, max)),
            options,
            payload,
        };
        let span = run.payload.span(run.place);
        #[cfg(feature = "opentelemetry")]
        crate::foundation::telemetry::continue_from(&span, &run.payload.trace);

        async {
            if run.has_to_wait(slot).await {
                return Ok(Ticked::Held);
            }
            let started = Instant::now();
            let Some((outcome, context)) = run.attempt().await else {
                self.hand_back(&job, true).await;
                return Ok(Ticked::HandedBack);
            };
            let settled = run.settle(outcome, context.as_ref()).await;
            if let Err(error) | Ok((JobOutcome::Failed | JobOutcome::Retrying, Some(error))) = &settled {
                crate::foundation::telemetry::fail(&tracing::Span::current(), error);
            }
            let (outcome, error) = settled?;
            let duration = started.elapsed();
            let payload = &run.payload;

            payload
                .in_context_with(context.as_ref(), async {
                    tracing::debug!(target: "laravel::queue", %outcome, duration_ms = duration.as_millis(), "Job processed");
                    emit(JobProcessed {
                        job: info(payload, run.place),
                        outcome,
                        duration: duration.into(),
                        error: error.clone(),
                    })
                    .await;
                })
                .await;

            Ok(Ticked::Processed(Processed {
                name: payload.name().to_owned(),
                outcome,
                duration,
                error: error.map(|error| error.to_string()),
            }))
        }
        .instrument(span)
        .await
    }

    async fn unreadable(&self, job: &Reserved, error: Error, started: Instant) -> Result<Processed> {
        let stored: Option<Value> = serde_json::from_str(job.payload()).ok();
        let field = |name: &str| {
            stored
                .as_ref()
                .and_then(|stored| stored.get(name)?.as_str().map(str::to_owned))
        };
        let name = field("display_name")
            .or_else(|| field("job"))
            .unwrap_or_else(|| "an unreadable job".to_owned());

        let message = error.to_string();
        match job.fail(&error).await? {
            Failed::Lost => {
                self.finish(Reservation::Lost);
            }
            failed => {
                if failed == Failed::Removed {
                    let id = field("id")
                        .and_then(|id| id.parse().ok())
                        .unwrap_or_else(JobId::generate);
                    self.record(job, id, &error).await;
                }
                Context::expect("a queue worker").report_rendered(&error);
            }
        }

        Ok(Processed {
            name,
            outcome: JobOutcome::Failed,
            duration: started.elapsed(),
            error: Some(message),
        })
    }

    #[cfg(feature = "database")]
    async fn record(&self, job: &Reserved, id: JobId, error: &Error) {
        let Some(failed) = &self.failed else {
            return;
        };
        let record = FailedJob {
            id,
            connection: self.connection.clone(),
            queue: job.queue().to_owned(),
            payload: job.payload().to_owned(),
            error: error.to_string(),
            failed_at: crate::clock::system_timestamp(),
        };

        if let Err(error) = failed.record(&record).await {
            Context::expect("a queue worker").report(error);
        }
    }

    #[cfg(not(feature = "database"))]
    #[expect(clippy::unused_async, reason = "the same signature as with a database")]
    async fn record(&self, _job: &Reserved, _id: JobId, _error: &Error) {}

    /// Keep a job reserved for as long as the result lives.
    pub(crate) fn keep(job: Reserved) -> Kept {
        let renewals = heartbeat(Arc::clone(&job)).instrument(untraced());

        Kept {
            job,
            _heartbeat: AbortOnDrop(crate::task::spawn(renewals)),
        }
    }

    /// Return a job to its queue as it was, to run later. An `interrupted` job had started, and will run
    /// from the start again.
    pub(crate) async fn hand_back(&self, job: &Reserved, interrupted: bool) {
        match job.unreserve().instrument(untraced()).await {
            Ok(reservation) => {
                if self.finish(reservation) {
                    tracing::info!(
                        target: "laravel::queue",
                        queue = job.queue(),
                        attempt = job.attempts(),
                        interrupted,
                        "A job went back to its queue, to run later"
                    );
                }
            }
            Err(error) => crate::foundation::telemetry::logging(&error, || {
                tracing::warn!(
                    target: "laravel::queue",
                    queue = job.queue(),
                    attempt = job.attempts(),
                    %error,
                    "A job may not have gone back to its queue as it was, so this attempt may count, and the job may start late or run twice"
                );
            }),
        }
    }

    fn finish(&self, reservation: Reservation) -> bool {
        if reservation == Reservation::Lost {
            tracing::warn!(
                target: "laravel::queue",
                connection = %self.connection,
                "A job's reservation lapsed before it finished, and another worker took it over"
            );
        }

        reservation == Reservation::Held
    }
}

/// What became of a job in a tick.
pub(crate) enum Ticked {
    Processed(Processed),
    /// It ran out of the tick's time and went back to its queue.
    HandedBack,
    /// It has to wait for another worker, and is still reserved.
    Held,
}

/// A job that stays reserved without running.
pub(crate) struct Kept {
    pub(crate) job: Reserved,
    _heartbeat: AbortOnDrop<()>,
}

/// One reserved job on its way through the worker: its attempt, then how the worker settles it.
struct Run<'a> {
    worker: &'a Worker,
    job: &'a Reserved,
    payload: Payload,
    place: Place<'a>,
    options: JobOptions,
    timeout: Duration,
    started: Instant,
    budget: Option<Duration>,
    defer_on_timeout: bool,
    /// Whether the job was past its `retry_for` when it was reserved. If that ends while the job waits for
    /// another worker, it still gets to run, though not to be retried.
    expired: bool,
    errors: Option<Errors>,
}

impl Run<'_> {
    /// How much of the tick's time is left, or `None` when there's no limit.
    fn time_left(&self) -> Option<Duration> {
        self.budget.map(|budget| budget.saturating_sub(self.started.elapsed()))
    }

    /// Wait while another worker is still calling the callbacks that an earlier run of the job made due in
    /// its batch. Returns whether the job still has to: a tick doesn't wait, since it can run other jobs
    /// meanwhile, and a worker only does until it leaves.
    async fn has_to_wait(&self, slot: Option<&mut Slot>) -> bool {
        if self.payload.batch.is_none() {
            return false;
        }
        let renewals = heartbeat(Arc::clone(self.job)).instrument(untraced());
        let _heartbeat = AbortOnDrop(crate::task::spawn(renewals));

        // The job runs into the same error when it's recorded, which then counts...
        let held = self.payload.wait_for_callbacks(Some(Duration::ZERO)).await;
        let held = held.unwrap_or(false);
        if !held || self.budget.is_some() {
            return held;
        }
        let waiting = self.payload.wait_for_callbacks(None);
        let Some(slot) = slot else {
            let _ = waiting.await;
            return false;
        };

        !slot.give_up_during(waiting).await
    }

    async fn attempt(&mut self) -> Option<(Outcome, Option<Arc<Values>>)> {
        if let Some(error) = exhausted(
            self.job,
            &self.payload,
            &self.options,
            self.expired,
            self.errors.as_ref(),
        )
        .instrument(untraced())
        .await
        {
            return match self.left_by_last_try().await {
                Some(ended) => self.call_what_is_left(ended).await.map(|outcome| (outcome, None)),
                None => Some((Outcome::Failed { error, retry: false }, None)),
            };
        }
        let renewals = heartbeat(Arc::clone(self.job)).instrument(untraced());
        let heartbeat = AbortOnDrop(crate::task::spawn(renewals));

        let ran = match crate::rt::timeout(self.timeout, self.payload.attempt(self.place)).await {
            Ok(Ran {
                outcome,
                chain,
                batch,
                context,
            }) => {
                // The job stays queued until its batch and chain have it, so neither is lost...
                let patience = self.time_left();
                let finished = self.payload.finish(&outcome, chain, batch, context.as_ref(), patience);
                let outcome = match finished.await {
                    Ok(true) => Some(outcome),
                    Ok(false) => None,
                    Err(error) if matches!(outcome, Outcome::Failed { .. }) => {
                        self.payload.report(error, context.as_ref()).await;
                        Some(outcome)
                    }
                    Err(error) => Some(Outcome::Failed { error, retry: true }),
                };
                outcome.map(|outcome| (outcome, context))
            }
            Err(_) if self.defer_on_timeout => None,
            Err(_) => Some((
                Outcome::Failed {
                    error: JobTimedOut::new(self.payload.name(), self.timeout).into(),
                    retry: true,
                },
                None,
            )),
        };
        drop(heartbeat);
        if let Some(errors) = &self.errors {
            errors.finished().instrument(untraced()).await;
        }

        ran
    }

    /// How the job's last try ended, if its worker only stopped in the callbacks of the job's batch after it.
    /// That's no failure of the job, so it gets one more try for them. If they stop this worker too, the job
    /// fails, or else they could go on with every worker after it.
    async fn left_by_last_try(&self) -> Option<Ended> {
        let tries = self.options.tries.unwrap_or(DEFAULT_TRIES);
        if self.options.retry_for.is_some() || self.job.attempts() > tries.saturating_add(1) {
            return None;
        }

        self.payload.left_by().await.unwrap_or_default()
    }

    /// Call the callbacks that are left from when the job `ended`. Returns `None` when there's no time left.
    async fn call_what_is_left(&self, ended: Ended) -> Option<Outcome> {
        let renewals = heartbeat(Arc::clone(self.job)).instrument(untraced());
        let _heartbeat = AbortOnDrop(crate::task::spawn(renewals));

        let limits = Limits {
            waiting: self.time_left(),
            calling: None,
        };
        match self.payload.catch_up(ended, None, limits, None).await {
            Ok(true) if ended == Ended::Skipped => Some(Outcome::Skipped),
            Ok(true) => Some(Outcome::Succeeded),
            Ok(false) => None,
            Err(error) => Some(Outcome::Failed { error, retry: false }),
        }
    }

    async fn settle(&self, outcome: Outcome, context: Option<&Arc<Values>>) -> Result<(JobOutcome, Option<Error>)> {
        let (settled, error) = match outcome {
            Outcome::Succeeded => (self.delete(JobOutcome::Succeeded).await?, None),
            Outcome::Deleted | Outcome::Skipped => (self.delete(JobOutcome::Deleted).await?, None),
            Outcome::MissingModels => (self.delete(JobOutcome::MissingModels).await?, None),
            Outcome::Debounced => (self.delete(JobOutcome::Debounced).await?, None),
            Outcome::Settled(error) => (self.delete(JobOutcome::Failed).await?, Some(error)),
            Outcome::Released(delay) => (self.release(delay, JobOutcome::Released).await?, None),
            Outcome::Failed { error, retry } => {
                let (outcome, error) = self.retry_or_fail(error, retry, context).await?;
                (outcome, Some(error))
            }
        };
        // A job that runs again keeps counting its errors...
        if !matches!(settled, JobOutcome::Released | JobOutcome::Retrying)
            && let Some(errors) = &self.errors
        {
            errors.forget().instrument(untraced()).await;
        }

        Ok((settled, error))
    }

    /// Retry a failed attempt after its backoff, or fail the job for good. A rate-limited attempt
    /// waits out its limit instead.
    async fn retry_or_fail(
        &self,
        error: Error,
        retry: bool,
        context: Option<&Arc<Values>>,
    ) -> Result<(JobOutcome, Error)> {
        let limited = error
            .downcast_ref::<TooManyAttempts>()
            .map(|too_many| Duration::from(too_many.retry_after()));
        if retry && let Some(delay) = limited {
            if expires_within(&self.payload, &self.options, delay) {
                return Ok((self.fail(&error, context).await?, error));
            }
            return Ok((self.release(delay, JobOutcome::Released).await?, error));
        }

        // A job reports its error once, when it fails for good, so an attempt that will be...
        // retried only warns. A retry that would come back past `retry_for` fails now, so the...
        // failed job keeps this attempt's error rather than one saying the window has passed...
        let delay = backoff(&self.options.backoff, self.job.attempts());
        if retry && expires_within(&self.payload, &self.options, delay) {
            let job = &self.payload.job;
            let error = error.context(format!(
                "`{job}` has run out of its `retry_for`, so it won't be retried"
            ));
            return Ok((self.fail(&error, context).await?, error));
        }
        if !retry || self.out_of_retries().instrument(untraced()).await {
            return Ok((self.fail(&error, context).await?, error));
        }

        let (job, attempt) = (&self.payload.job, self.job.attempts());
        let retry_in_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
        self.payload
            .in_context_with(context, async {
                crate::errors::report::log_rendered(|| {
                    crate::foundation::telemetry::logging(&error, || {
                        tracing::warn!(
                            target: "laravel::queue",
                            job = %job,
                            attempt,
                            retry_in_ms,
                            "The job failed and will be retried: {error}"
                        );
                    });
                });
            })
            .await;

        Ok((self.release(delay, JobOutcome::Retrying).await?, error))
    }

    async fn delete(&self, outcome: JobOutcome) -> Result<JobOutcome> {
        if self.worker.finish(self.job.delete().instrument(untraced()).await?) {
            self.release_unique().await;
        }

        Ok(outcome)
    }

    async fn release_unique(&self) {
        if let Err(error) = self.payload.release_unique().instrument(untraced()).await {
            crate::foundation::telemetry::logging(&error, || {
                tracing::warn!(target: "laravel::queue", %error, job = %self.payload.job, "Couldn't release a unique job lock");
            });
        }
    }

    async fn release(&self, delay: Duration, outcome: JobOutcome) -> Result<JobOutcome> {
        self.worker
            .finish(self.job.release(delay).instrument(untraced()).await?);

        Ok(outcome)
    }

    async fn out_of_retries(&self) -> bool {
        let out_of_tries = match self.options.retry_for {
            Some(_) => expired(&self.payload, &self.options),
            None => self.job.attempts() >= self.options.tries.unwrap_or(DEFAULT_TRIES),
        };
        if out_of_tries {
            return true;
        }

        match &self.errors {
            Some(errors) => errors.exceeded().await,
            None => false,
        }
    }

    async fn fail(&self, error: &Error, context: Option<&Arc<Values>>) -> Result<JobOutcome> {
        let (job, payload, place) = (self.job, &self.payload, self.place);
        match job.fail(error).instrument(untraced()).await? {
            Failed::Lost => {
                self.worker.finish(Reservation::Lost);
                return Ok(JobOutcome::Failed);
            }
            Failed::Removed => {
                self.worker.record(job, payload.id, error).instrument(untraced()).await;
            }
            Failed::Kept => {}
        }
        self.release_unique().await;
        let mut recorded_before = false;
        let hook = payload.run_failed_hook(place, error, context, &mut recorded_before);
        if crate::rt::timeout(self.timeout, hook).await.is_err() {
            payload
                .report(JobTimedOut::new(payload.name(), self.timeout).into(), context)
                .await;
        }
        payload
            .in_context_with(context, async {
                emit(JobFailed {
                    job: info(payload, place),
                    error: error.clone(),
                })
                .await;
                Context::expect("a failed job").report_rendered(error);
            })
            .await;
        if recorded_before {
            self.catch_up(error, context).await;
        }

        Ok(JobOutcome::Failed)
    }

    /// See to it that the batch's callbacks from when the job failed before run. The job has left its queue,
    /// so when there's no time left for that, it's up to another retry.
    async fn catch_up(&self, error: &Error, context: Option<&Arc<Values>>) {
        // They have as long as the job's own hook, with which they ran first. A tick takes only as long again
        // for all that comes after a failure...
        let left = self
            .budget
            .map(|budget| (budget * 2).saturating_sub(self.started.elapsed()));
        let limits = Limits {
            waiting: self.time_left(),
            calling: Some(left.map_or(self.timeout, |left| left.min(self.timeout))),
        };
        match self.payload.catch_up(Ended::Failed, Some(error), limits, context).await {
            Ok(true) => {}
            Ok(false) => tracing::warn!(
                target: "laravel::queue",
                job = %self.payload.job,
                "Another worker holds the callbacks of a failed job's batch. If it stopped, retry the job to call them"
            ),
            Err(error) => self.payload.report(error, context).await,
        }
    }
}

async fn heartbeat(job: Reserved) {
    loop {
        crate::rt::sleep(HEARTBEAT).await;
        match job.renew().await {
            Ok(Reservation::Held) => {}
            Ok(Reservation::Lost) => {
                tracing::warn!(
                    target: "laravel::queue",
                    "Another worker took over this job after its reservation lapsed, so it may run twice"
                );
                return;
            }
            Err(error) => crate::foundation::telemetry::logging(
                &error,
                || tracing::warn!(target: "laravel::queue", %error, "The job's reservation couldn't be renewed"),
            ),
        }
    }
}

struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn exhausted(
    job: &Reserved,
    payload: &Payload,
    options: &JobOptions,
    expired: bool,
    errors: Option<&Errors>,
) -> Option<Error> {
    let tries = options.tries.unwrap_or(DEFAULT_TRIES);
    if expired {
        return Some(crate::error::fail(format!(
            "`{}` has run past its `retry_for`",
            payload.name()
        )));
    }
    if options.retry_for.is_none() && job.attempts() > tries {
        return Some(crate::error::fail(format!(
            "`{}` has been attempted more than its {tries} `tries` allow",
            payload.name()
        )));
    }

    let errors = errors?;
    if errors.started().await {
        return None;
    }
    tracing::warn!(
        target: "laravel::queue",
        job = %payload.job,
        "The worker running this job stopped before it finished, which counts as an error"
    );
    errors.exceeded().await.then(|| {
        crate::error::fail(format!(
            "`{}` stopped its worker, and that was the last of its {} `max_errors`",
            payload.job, errors.max
        ))
    })
}

fn expired(payload: &Payload, options: &JobOptions) -> bool {
    expires_within(payload, options, Duration::ZERO)
}

/// Whether the job's `retry_for` ends within `delay` from now, so a release for `delay` would only
/// fail it when it comes back.
fn expires_within(payload: &Payload, options: &JobOptions, delay: Duration) -> bool {
    options.retry_for.is_some_and(|window| {
        let window = i64::try_from(window.as_secs()).unwrap_or(i64::MAX);
        let delay = i64::try_from(delay.as_secs()).unwrap_or(i64::MAX);
        payload.dispatched_at.saturating_add(window) <= unix_now().saturating_add(delay)
    })
}

struct Errors {
    max: u32,
    count: String,
    running: String,
}

impl Errors {
    fn new(id: JobId, max: u32) -> Self {
        Self {
            max,
            count: format!("laravel:job-errors:{id}"),
            running: format!("laravel:job-running:{id}"),
        }
    }

    async fn started(&self) -> bool {
        crate::cache::add(&self.running, true, ERRORS_TTL)
            .await
            .unwrap_or_else(|error| {
                cache_failed(&error);
                true
            })
    }

    async fn finished(&self) {
        if let Err(error) = crate::cache::forget(&self.running).await {
            cache_failed(&error);
        }
    }

    async fn exceeded(&self) -> bool {
        match crate::cache::increment_or_add(&self.count, 1, ERRORS_TTL).await {
            Ok(count) => count >= i64::from(self.max),
            Err(error) => {
                cache_failed(&error);
                false
            }
        }
    }

    async fn forget(&self) {
        for key in [&self.count, &self.running] {
            if let Err(error) = crate::cache::forget(key).await {
                cache_failed(&error);
            }
        }
    }
}

fn cache_failed(error: &Error) {
    crate::foundation::telemetry::logging(
        error,
        || tracing::warn!(target: "laravel::queue", %error, "A job's errors couldn't be counted in the cache"),
    );
}

fn backoff(delays: &[crate::time::ExactDuration], attempt: u32) -> Duration {
    let index = usize::try_from(attempt.saturating_sub(1)).unwrap_or(usize::MAX);

    delays
        .get(index)
        .or_else(|| delays.last())
        .map_or(Duration::ZERO, |delay| **delay)
}

fn info(payload: &Payload, place: Place<'_>) -> JobInfo {
    JobInfo {
        id: payload.id,
        name: payload.job.clone(),
        connection: place.connection.to_owned(),
        queue: place.queue.to_owned(),
        attempt: place.number,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_follows_the_delays_and_repeats_the_last() {
        let delays = [Duration::from_secs(10).into(), Duration::from_secs(60).into()];

        assert_eq!(backoff(&delays, 1), Duration::from_secs(10));
        assert_eq!(backoff(&delays, 2), Duration::from_secs(60));
        assert_eq!(backoff(&delays, 5), Duration::from_secs(60));
        assert_eq!(backoff(&[], 3), Duration::ZERO);
    }
}
