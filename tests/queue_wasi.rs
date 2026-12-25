#![cfg(feature = "database-wasi")]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel::Application;
use laravel::config::Env;
use laravel::config::database::ConnectionConfig as DbConfig;
use laravel::config::queue::{ConnectionConfig as QueueConfig, DatabaseFailedJobs, DatabaseQueue, FailedJobs};
use laravel::console::Signal;
use laravel::container::Inject;
use laravel::db;
use laravel::queue::events::JobOutcome;
use laravel::queue::{self, Attempt, BatchId, DeliveryAction, Queueable, TickOptions, callback, job};
use laravel::testing::MakesConsoleRequests;
use laravel::time::ToSpan;
use sqlx_wasi::{MemorySqlTransport, SqlError, SqlQueryResult, SqlStatement, SqlTransport, SqlValue};

const TEST_APP_KEY_B64: &str = "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
    fn push(&self, entry: impl Into<String>) {
        self.0.lock().unwrap().push(entry.into());
    }

    fn all(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

#[derive(Queueable)]
struct WasiRecordJob {
    label: String,
}

#[job(name = "wasi.record")]
impl WasiRecordJob {
    async fn handle(self, log: Inject<Log>, attempt: &Attempt) {
        log.push(format!(
            "{}@{}/{}#{}",
            self.label,
            attempt.connection(),
            attempt.queue(),
            attempt.number()
        ));
    }
}

#[derive(Queueable)]
struct WasiFlakyJob {
    label: String,
    fail_times: u32,
}

#[job(name = "wasi.flaky", tries = 3, backoff = [10.seconds(), 1.minutes()])]
impl WasiFlakyJob {
    async fn handle(self, log: Inject<Log>, attempt: &Attempt) -> laravel::Result<()> {
        log.push(format!("flaky:{}#{}", self.label, attempt.number()));
        if attempt.number() <= self.fail_times {
            return Err(laravel::abort_with(500, format!("boom {}", attempt.number())));
        }
        Ok(())
    }

    async fn failed(self, error: &laravel::Error, log: Inject<Log>) {
        log.push(format!("failed:{}:{error}", self.label));
    }
}

#[derive(Queueable)]
struct WasiAlwaysFailJob {
    label: String,
}

#[job(name = "wasi.always_fail", tries = 2)]
impl WasiAlwaysFailJob {
    async fn handle(self, log: Inject<Log>, attempt: &Attempt) -> laravel::Result<()> {
        log.push(format!("fail_job:{}#{}", self.label, attempt.number()));
        Err(laravel::abort_with(500, format!("permanent {}", self.label)))
    }

    async fn failed(self, error: &laravel::Error, log: Inject<Log>) {
        log.push(format!("failed_hook:{}:{error}", self.label));
    }
}

fn build_app(transport_name: &'static str, batch_only: bool) -> (Application, Log) {
    build_app_on(
        transport_name,
        if batch_only {
            Arc::new(D1Transport::new())
        } else {
            Arc::new(MemorySqlTransport::new())
        },
    )
}

fn build_app_on(transport_name: &'static str, transport: Arc<dyn SqlTransport>) -> (Application, Log) {
    let log = Log::default();
    let log_for_app = log.clone();

    let app = Application::configure()
        .replace_env(Env::default())
        .with_config(move |config, _| {
            config.app.env = laravel::config::app::Environment::Local;
            config.app.key = Some(TEST_APP_KEY_B64.into());
            config.database.default = "wasi".into();
            config.database.connections.insert(
                "wasi".into(),
                DbConfig::wasi_transport(transport_name, Arc::clone(&transport)),
            );
            config.queue.default = "database".into();
            config.queue.connections.insert(
                "database".into(),
                QueueConfig::Database(DatabaseQueue {
                    connection: Some("wasi".into()),
                    table: "jobs".into(),
                    queue: "default".into(),
                }),
            );
            config.queue.failed = FailedJobs::Database(DatabaseFailedJobs {
                connection: Some("wasi".into()),
                table: "failed_jobs".into(),
            });
        })
        .with_services(move |services| {
            services.instance(log_for_app);
        })
        .create();
    (app, log)
}

async fn create_queue_tables() -> laravel::Result<()> {
    let conn = db::default_connection()?;
    conn.query(
        "CREATE TABLE IF NOT EXISTS jobs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            queue VARCHAR(255) NOT NULL,
            payload TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            reserved_at TIMESTAMP(6),
            available_at TIMESTAMP(6) NOT NULL,
            created_at TIMESTAMP(6) NOT NULL
        )",
    )
    .statement()
    .await?;
    conn.query(
        "CREATE TABLE IF NOT EXISTS failed_jobs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id VARCHAR(36) NOT NULL UNIQUE,
            connection VARCHAR(255) NOT NULL,
            queue VARCHAR(255) NOT NULL,
            payload TEXT NOT NULL,
            error TEXT NOT NULL,
            failed_at TIMESTAMP(6) NOT NULL
        )",
    )
    .statement()
    .await?;
    Ok(())
}

async fn exercise_tick_bounds(transport_name: &'static str, batch_only: bool) -> laravel::Result<()> {
    let (app, log) = build_app(transport_name, batch_only);
    app.scope(async || {
        create_queue_tables().await?;

        WasiRecordJob { label: "first".into() }.dispatch().await?;
        WasiRecordJob { label: "second".into() }.dispatch().await?;
        WasiRecordJob { label: "third".into() }.dispatch().await?;

        let tick1 = queue::work_tick(TickOptions {
            max_jobs: 2,
            ..TickOptions::default()
        })
        .await?;
        assert_eq!(tick1.processed, 2);
        assert_eq!(tick1.failed, 0);
        assert!(tick1.remaining_hint);

        let tick2 = queue::work_tick(TickOptions::default()).await?;
        assert_eq!(tick2.processed, 1);
        assert_eq!(tick2.failed, 0);
        assert!(!tick2.remaining_hint);

        let tick3 = queue::work_tick(TickOptions::default()).await?;
        assert_eq!(tick3.processed, 0);
        assert_eq!(tick3.failed, 0);
        assert!(!tick3.remaining_hint);

        assert_eq!(
            log.all(),
            vec![
                "first@database/default#1",
                "second@database/default#1",
                "third@database/default#1",
            ]
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn wasi_database_queue_tick_interactive() -> laravel::Result<()> {
    exercise_tick_bounds("queue-wasi-interactive", false).await
}

#[tokio::test]
async fn wasi_database_queue_tick_batch_only() -> laravel::Result<()> {
    exercise_tick_bounds("queue-wasi-batch-only", true).await
}

#[tokio::test]
async fn wasi_database_queue_retries_backoff_and_failed_jobs() -> laravel::Result<()> {
    let (app, log) = build_app("queue-wasi-retries", false);
    app.freeze_time();

    app.scope(async || {
        create_queue_tables().await?;

        WasiFlakyJob {
            label: "recover".into(),
            fail_times: 2,
        }
        .dispatch()
        .await?;
        WasiAlwaysFailJob { label: "doomed".into() }.dispatch().await?;

        // Tick 1: both run attempt #1; flaky backs off 10s, doomed retries immediately (backoff 0).
        let t1 = queue::work_tick(TickOptions {
            max_jobs: 2,
            ..TickOptions::default()
        })
        .await?;
        assert_eq!(t1.processed, 2);
        assert_eq!(t1.failed, 0);

        // Tick 2: doomed runs attempt #2 and permanently fails; flaky is still delayed by 10s.
        let t2 = queue::work_tick(TickOptions::default()).await?;
        assert_eq!(t2.processed, 1);
        assert_eq!(t2.failed, 1);
        assert!(!t2.remaining_hint);

        let failed_count: i64 = db::default_connection()?
            .query("SELECT COUNT(*) FROM failed_jobs")
            .scalar()
            .await?
            .unwrap_or(0);
        assert_eq!(failed_count, 1);

        // Advance 10s: flaky runs attempt #2, fails, backs off 60s.
        app.travel(Duration::from_secs(10));
        let t3 = queue::work_tick(TickOptions::default()).await?;
        assert_eq!(t3.processed, 1);
        assert_eq!(t3.failed, 0);

        // Advance 60s: flaky runs attempt #3 and succeeds.
        app.travel(Duration::from_secs(60));
        let t4 = queue::work_tick(TickOptions::default()).await?;
        assert_eq!(t4.processed, 1);
        assert_eq!(t4.failed, 0);

        let entries = log.all();
        assert!(entries.contains(&"flaky:recover#1".to_owned()));
        assert!(entries.contains(&"flaky:recover#2".to_owned()));
        assert!(entries.contains(&"flaky:recover#3".to_owned()));
        assert!(entries.contains(&"fail_job:doomed#1".to_owned()));
        assert!(entries.contains(&"fail_job:doomed#2".to_owned()));
        assert!(entries.iter().any(|line| line.starts_with("failed_hook:doomed:")));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn wasi_database_queue_bulk_delay_and_sizes() -> laravel::Result<()> {
    let (app, log) = build_app("queue-wasi-bulk", false);
    app.freeze_time();

    app.scope(async || {
        create_queue_tables().await?;

        queue::bulk([
            WasiRecordJob { label: "b1".into() },
            WasiRecordJob { label: "b2".into() },
        ])
        .await?;
        WasiRecordJob {
            label: "delayed".into(),
        }
        .dispatch()
        .delay(30.seconds())
        .await?;

        let sizes = queue::manager()
            .sizes("database", "default")
            .await?
            .expect("database driver reports sizes");
        assert_eq!(sizes.pending, 2);
        assert_eq!(sizes.delayed, 1);
        assert_eq!(sizes.reserved, 0);

        let t1 = queue::work_tick(TickOptions::default()).await?;
        assert_eq!(t1.processed, 2);
        assert!(!t1.remaining_hint);

        app.travel(Duration::from_secs(30));
        let t2 = queue::work_tick(TickOptions::default()).await?;
        assert_eq!(t2.processed, 1);
        assert_eq!(
            log.all(),
            vec![
                "b1@database/default#1",
                "b2@database/default#1",
                "delayed@database/default#1",
            ]
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn wasi_process_delivery_ack_retry_and_fail() -> laravel::Result<()> {
    let (app, log) = build_app("queue-wasi-delivery", false);

    app.scope(async || {
        create_queue_tables().await?;

        WasiRecordJob {
            label: "push-ok".into(),
        }
        .dispatch()
        .await?;
        WasiFlakyJob {
            label: "push-flaky".into(),
            fail_times: 2,
        }
        .dispatch()
        .await?;
        WasiAlwaysFailJob {
            label: "push-fail".into(),
        }
        .dispatch()
        .await?;

        let payloads: Vec<String> = db::default_connection()?
            .table("jobs")
            .order_by("id")
            .pluck("payload")
            .await?;
        assert_eq!(payloads.len(), 3);

        let ok = queue::process_delivery("workers", "default", payloads[0].clone(), 1).await?;
        assert_eq!(ok.outcome, JobOutcome::Succeeded);
        assert_eq!(ok.action, DeliveryAction::Ack);

        let retry = queue::process_delivery("workers", "default", payloads[1].clone(), 1).await?;
        assert_eq!(retry.outcome, JobOutcome::Retrying);
        assert_eq!(
            retry.action,
            DeliveryAction::Retry {
                delay: Duration::from_secs(10)
            }
        );

        let fail = queue::process_delivery("workers", "default", payloads[2].clone(), 2).await?;
        assert_eq!(fail.outcome, JobOutcome::Failed);
        assert_eq!(fail.action, DeliveryAction::Fail);

        let failed_count: i64 = db::default_connection()?
            .query("SELECT COUNT(*) FROM failed_jobs")
            .scalar()
            .await?
            .unwrap_or(0);
        assert_eq!(failed_count, 1);
        assert!(log.all().contains(&"push-ok@workers/default#1".to_owned()));
        assert!(log.all().iter().any(|line| line.starts_with("failed_hook:push-fail:")));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn wasi_batch_only_completes_batches() -> laravel::Result<()> {
    let (app, log) = build_app("queue-wasi-batch-complete", true);
    app.scope(async || {
        create_queue_tables().await?;
        let conn = db::default_connection()?;
        conn.query(
            "CREATE TABLE job_batches (
                id VARCHAR(36) PRIMARY KEY,
                name VARCHAR(255),
                total_jobs INTEGER NOT NULL,
                pending_jobs INTEGER NOT NULL,
                failed_jobs INTEGER NOT NULL,
                options TEXT NOT NULL,
                created_at TIMESTAMP(6) NOT NULL,
                cancelled_at TIMESTAMP(6),
                finished_at TIMESTAMP(6)
            )",
        )
        .statement()
        .await?;
        conn.query(
            "CREATE TABLE job_batch_jobs (
                batch_id VARCHAR(36) NOT NULL,
                job_id VARCHAR(36) NOT NULL,
                status VARCHAR(16) NOT NULL,
                PRIMARY KEY (batch_id, job_id)
            )",
        )
        .statement()
        .await?;

        let batch_id = queue::batch([
            WasiRecordJob { label: "b1".into() },
            WasiRecordJob { label: "b2".into() },
        ])
        .await?;

        let tick = queue::work_tick(TickOptions::default()).await?;
        assert_eq!(tick.processed, 2);
        assert_eq!(tick.failed, 0);
        assert!(!tick.remaining_hint);

        let batch = queue::find_batch(batch_id).await?.expect("batch exists");
        assert!(
            batch.is_finished(),
            "batch should be marked finished on batch-only WASI"
        );
        assert_eq!(batch.pending_jobs(), 0);
        assert_eq!(batch.failed_jobs(), 0);
        assert_eq!(log.all().len(), 2);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn wasi_work_tick_respects_maintenance_pause() -> laravel::Result<()> {
    let (app, log) = build_app("queue-wasi-pause", false);
    app.scope(async || {
        create_queue_tables().await?;
        WasiRecordJob { label: "p1".into() }.dispatch().await?;

        laravel::cache::put("laravel:queue-paused:database:default", &true, Duration::from_secs(60)).await?;
        let paused = queue::work_tick(TickOptions::default()).await?;
        assert_eq!(paused.processed, 0);
        assert!(!paused.remaining_hint);
        assert!(log.all().is_empty());

        laravel::cache::forget("laravel:queue-paused:database:default").await?;
        let resumed = queue::work_tick(TickOptions::default()).await?;
        assert_eq!(resumed.processed, 1);
        assert_eq!(log.all().len(), 1);
        Ok(())
    })
    .await
}

#[derive(Queueable)]
struct WasiBatchAdderJob {
    label: String,
    child_label: String,
}

#[job(name = "wasi.batch_adder")]
impl WasiBatchAdderJob {
    async fn handle(self, log: Inject<Log>, attempt: &Attempt) {
        log.push(self.label);
        attempt.add_to_batch([WasiRecordJob {
            label: self.child_label,
        }]);
    }
}

#[derive(Queueable)]
struct WasiSlowJob {
    sleep_ms: u64,
}

#[job(name = "wasi.slow", tries = 1)]
impl WasiSlowJob {
    async fn handle(self) {
        laravel_rt::sleep(std::time::Duration::from_millis(self.sleep_ms)).await;
    }
}

async fn create_batch_tables() -> laravel::Result<()> {
    let conn = db::default_connection()?;
    conn.query(
        "CREATE TABLE job_batches (
            id VARCHAR(36) PRIMARY KEY,
            name VARCHAR(255),
            total_jobs INTEGER NOT NULL,
            pending_jobs INTEGER NOT NULL,
            failed_jobs INTEGER NOT NULL,
            options TEXT NOT NULL,
            created_at TIMESTAMP(6) NOT NULL,
            cancelled_at TIMESTAMP(6),
            finished_at TIMESTAMP(6)
        )",
    )
    .statement()
    .await?;
    conn.query(
        "CREATE TABLE job_batch_jobs (
            batch_id VARCHAR(36) NOT NULL,
            job_id VARCHAR(36) NOT NULL,
            status VARCHAR(32) NOT NULL,
            PRIMARY KEY (batch_id, job_id)
        )",
    )
    .statement()
    .await?;
    Ok(())
}

/// A stand-in for Cloudflare D1: batch-only, at most 100 parameters to a statement, and on request a
/// query about batches that fails, as when D1 loses its connection to the database, before or after it ran.
#[derive(Debug)]
struct D1Transport {
    inner: MemorySqlTransport,
    /// How many queries about batches still succeed before the one that fails.
    queries_left: Mutex<Option<usize>>,
    /// The query that failed.
    failed: Mutex<Option<String>>,
    /// Whether a query that fails takes effect all the same.
    only_answer_lost: bool,
    /// What another worker does right before the next batch of statements.
    meanwhile: Mutex<Option<&'static str>>,
}

impl D1Transport {
    fn new() -> Self {
        Self {
            inner: MemorySqlTransport::batch_only(),
            queries_left: Mutex::new(None),
            failed: Mutex::new(None),
            only_answer_lost: false,
            meanwhile: Mutex::new(None),
        }
    }

    fn losing_answers() -> Self {
        Self {
            only_answer_lost: true,
            ..Self::new()
        }
    }

    fn fail_after(&self, queries: usize) {
        *self.queries_left.lock().unwrap() = Some(queries);
    }

    fn stop_failing(&self) {
        *self.queries_left.lock().unwrap() = None;
    }

    fn failed(&self) -> Option<String> {
        self.failed.lock().unwrap().clone()
    }

    fn check(&self, sql: &str, params: usize) -> Result<(), SqlError> {
        if params > 100 {
            return Err(SqlError::Query(format!("D1_ERROR: too many SQL variables: {params}")));
        }
        let mut left = self.queries_left.lock().unwrap();
        if !sql.contains("job_batch") {
            return Ok(());
        }
        if *left == Some(0) {
            *left = None;
            *self.failed.lock().unwrap() = Some(sql.to_owned());
            return Err(SqlError::Io("D1_ERROR: Network connection lost.".into()));
        }
        *left = left.map(|left| left - 1);
        Ok(())
    }
}

#[async_trait::async_trait]
impl SqlTransport for D1Transport {
    async fn execute(&self, statement: &str, params: &[SqlValue]) -> Result<SqlQueryResult, SqlError> {
        let checked = self.check(statement, params.len());
        if !self.only_answer_lost {
            checked.clone()?;
        }
        let answer = self.inner.execute(statement, params).await;
        checked.and(answer)
    }

    async fn batch(&self, statements: &[SqlStatement]) -> Result<Vec<SqlQueryResult>, SqlError> {
        let checked = statements
            .iter()
            .try_for_each(|statement| self.check(&statement.sql, statement.params.len()));
        if !self.only_answer_lost {
            checked.clone()?;
        }
        let meanwhile = self.meanwhile.lock().unwrap().take();
        if let Some(sql) = meanwhile {
            self.inner.execute(sql, &[]).await?;
        }
        let answer = self.inner.batch(statements).await;
        checked.and(answer)
    }

    fn supports_interactive_transactions(&self) -> bool {
        false
    }
}

#[derive(Queueable)]
struct WasiRetriedJob;

#[job(name = "wasi.retried", tries = 2)]
impl WasiRetriedJob {
    async fn handle(self, log: Inject<Log>) {
        log.push("ran");
    }
}

#[derive(Queueable)]
struct WasiBatchNote;

#[callback]
impl WasiBatchNote {
    async fn then(self, log: Inject<Log>) {
        log.push("then");
    }

    async fn catch(self, _error: &laravel::Error, log: Inject<Log>) {
        log.push("catch");
    }

    async fn finally(self, log: Inject<Log>) {
        log.push("finally");
    }
}

#[tokio::test(start_paused = true)]
async fn wasi_batch_only_batch_finishes_whichever_query_about_a_succeeded_job_fails() -> laravel::Result<()> {
    exercise_failing_queries(D1Transport::new).await
}

#[tokio::test(start_paused = true)]
async fn wasi_batch_only_batch_finishes_whichever_answer_about_a_succeeded_job_is_lost() -> laravel::Result<()> {
    exercise_failing_queries(D1Transport::losing_answers).await
}

async fn exercise_failing_queries(transport: fn() -> D1Transport) -> laravel::Result<()> {
    for failing in 0.. {
        let transport = Arc::new(transport());
        let (app, log) = build_app_on(
            "queue-wasi-batch-fault",
            Arc::clone(&transport) as Arc<dyn SqlTransport>,
        );
        let done = app
            .scope(async || {
                create_queue_tables().await?;
                create_batch_tables().await?;
                let id = queue::batch([WasiRetriedJob])
                    .then(WasiBatchNote)
                    .catch(WasiBatchNote)
                    .finally(WasiBatchNote)
                    .await?;

                transport.fail_after(failing);
                while queue::work_tick(TickOptions::default()).await?.processed > 0 {}
                transport.stop_failing();

                Ok::<_, laravel::Error>(queue::find_batch(id).await?.expect("the batch exists"))
            })
            .await?;
        let Some(failed) = transport.failed() else {
            assert_eq!(log.all(), ["ran", "then", "finally"], "with no query failing");
            assert!(failing > 0, "running a batch's job queries the batch tables");
            return Ok(());
        };
        let failed = format!("after query {failing} failed: {failed}");

        assert!(done.is_finished(), "{failed}: {done:?}");
        assert_eq!((done.pending_jobs(), done.failed_jobs()), (0, 0), "{failed}");
        let (ran, called): (Vec<_>, Vec<_>) = log.all().into_iter().partition(|entry| entry == "ran");
        assert_eq!(called, ["then", "finally"], "{failed}");
        assert!((1..=2).contains(&ran.len()), "{failed}: ran {} times", ran.len());
    }

    Ok(())
}

/// Fails for good until the log says it's repaired. Then it succeeds and adds a job to its chain.
#[derive(Queueable)]
struct WasiBrokenJob;

#[job(name = "wasi.broken")]
impl WasiBrokenJob {
    async fn handle(self, log: Inject<Log>, attempt: &Attempt) -> laravel::Result<()> {
        if !log.all().contains(&"repaired".to_owned()) {
            return Err(laravel::abort_with(500, "broken"));
        }
        attempt.append_to_chain([WasiRecordJob { label: "added".into() }]);
        Ok(())
    }
}

/// Take the queue's jobs off it, to deliver them by hand.
async fn take_payloads() -> laravel::Result<Vec<String>> {
    let jobs = db::default_connection()?.table("jobs");
    let payloads = jobs.clone().order_by("id").pluck("payload").await?;
    jobs.delete().await?;
    Ok(payloads)
}

async fn deliver(payload: &str) -> laravel::Result<JobOutcome> {
    let delivered = queue::process_delivery("database", "default", payload.into(), 1).await?;
    Ok(delivered.outcome)
}

/// The batch's total, pending, and failed jobs, and whether it's finished.
async fn progress(id: BatchId) -> laravel::Result<(u64, u64, u64, bool)> {
    let batch = queue::find_batch(id).await?.expect("the batch exists");
    Ok((
        batch.total_jobs(),
        batch.pending_jobs(),
        batch.failed_jobs(),
        batch.is_finished(),
    ))
}

/// Fails until the log says it's repaired.
#[derive(Queueable)]
struct WasiRepairedJob;

#[job(name = "wasi.repaired")]
impl WasiRepairedJob {
    async fn handle(self, log: Inject<Log>) -> laravel::Result<()> {
        if log.all().contains(&"repaired".to_owned()) {
            return Ok(());
        }
        Err(laravel::abort_with(500, "broken"))
    }
}

/// Doesn't return before the log says to go on.
#[derive(Queueable)]
struct WasiSlowNote;

#[callback]
impl WasiSlowNote {
    async fn then(self, log: Inject<Log>) {
        note_once_told_to_go_on(&log, "then").await;
    }

    async fn catch(self, _error: &laravel::Error, log: Inject<Log>) {
        note_once_told_to_go_on(&log, "catch").await;
    }

    async fn finally(self, log: Inject<Log>) {
        note_once_told_to_go_on(&log, "finally").await;
    }
}

async fn note_once_told_to_go_on(log: &Log, point: &str) {
    if !log.all().contains(&"go on".to_owned()) {
        log.push(format!("waiting in {point}"));
        logged(log, "go on").await;
    }
    log.push(point);
}

async fn logged(log: &Log, entry: &str) {
    while !log.all().iter().any(|logged| logged == entry) {
        laravel_rt::sleep(Duration::from_millis(10)).await;
    }
}

/// Deliver a job to a worker that stops once it waits in one of the batch's callbacks.
async fn deliver_and_stop_in(point: &str, payload: &str, log: &Log) {
    deliver_again_and_stop_in(point, payload, 1, log).await;
}

async fn deliver_again_and_stop_in(point: &str, payload: &str, attempt: u32, log: &Log) {
    let waiting = format!("waiting in {point}");
    let waits = || log.all().iter().filter(|entry| **entry == waiting).count();
    let before = waits();
    tokio::select! {
        delivered = queue::process_delivery("database", "default", payload.into(), attempt) => {
            panic!("it didn't wait in {point}: {delivered:?}")
        }
        () = async { while waits() == before { laravel_rt::sleep(Duration::from_millis(10)).await } } => {}
    }
}

/// The notes about the callbacks that workers hold.
async fn held_notes() -> laravel::Result<Vec<String>> {
    db::default_connection()?
        .table("job_batch_jobs")
        .filter(db::col("status").gt("due"))
        .filter(db::col("status").lt("due9"))
        .pluck("job_id")
        .await
}

/// Make the time pass for which the worker that holds them doesn't renew that.
async fn let_go_of(notes: Vec<String>) -> laravel::Result<()> {
    let count = notes.len();
    let released = db::default_connection()?
        .table("job_batch_jobs")
        .filter(db::col("job_id").is_in(notes))
        .update(db::values! { status: "due0000000000000" })
        .await?;
    assert_eq!(usize::try_from(released).unwrap(), count);
    Ok(())
}

async fn dispatch_slow_batch(allow_failures: bool) -> laravel::Result<(BatchId, String)> {
    create_queue_tables().await?;
    create_batch_tables().await?;
    let batch = queue::batch([WasiRepairedJob])
        .then(WasiSlowNote)
        .catch(WasiSlowNote)
        .finally(WasiSlowNote);
    let id = if allow_failures {
        batch.allow_failures().await?
    } else {
        batch.await?
    };

    Ok((id, take_payloads().await?.remove(0)))
}

async fn assert_nothing_is_due(id: BatchId) -> laravel::Result<()> {
    assert!(queue::find_batch(id).await?.expect("the batch exists").is_finished());
    let rows = db::default_connection()?.table("job_batch_jobs").count().await?;
    assert_eq!(rows, 1, "only the job's own row is left");
    Ok(())
}

/// The callbacks that ran since the log had that many entries.
fn called_since(log: &Log, before: usize) -> Vec<String> {
    let entries = log.all().split_off(before);
    let points = ["then", "catch", "finally"];
    entries
        .into_iter()
        .filter(|entry| points.contains(&entry.as_str()))
        .collect()
}

async fn exercise_interrupted_callbacks(transport_name: &'static str, batch_only: bool) -> laravel::Result<()> {
    #[derive(Debug, Clone, Copy)]
    struct Case {
        repaired: Option<&'static str>,
        allow_failures: bool,
        cancelled: bool,
        stopped_in: &'static str,
        outcome: JobOutcome,
        due: &'static [&'static str],
    }
    let succeeds = Case {
        repaired: Some("before"),
        allow_failures: true,
        cancelled: false,
        stopped_in: "then",
        outcome: JobOutcome::Succeeded,
        due: &["then", "finally"],
    };
    let fails = Case {
        repaired: None,
        stopped_in: "catch",
        outcome: JobOutcome::Failed,
        due: &["catch", "finally"],
        ..succeeds
    };
    let cases = [
        // The last job succeeds...
        succeeds,
        // ...and the batch is cancelled before its callbacks have run...
        Case {
            cancelled: true,
            outcome: JobOutcome::Deleted,
            due: &["finally"],
            ..succeeds
        },
        // ...or it fails for good, and does so again when it's retried...
        fails,
        // ...or succeeds then, with no failure left to tell of...
        Case {
            repaired: Some("after"),
            outcome: JobOutcome::Succeeded,
            due: &["then", "finally"],
            ..fails
        },
        // ...or doesn't run then, since its failure cancelled the batch.
        Case {
            repaired: Some("after"),
            allow_failures: false,
            outcome: JobOutcome::Deleted,
            ..fails
        },
    ];
    for case in cases {
        let (app, log) = build_app(transport_name, batch_only);
        app.scope(async || {
            let (id, payload) = dispatch_slow_batch(case.allow_failures).await?;
            if case.repaired == Some("before") {
                log.push("repaired");
            }
            deliver_and_stop_in(case.stopped_in, &payload, &log).await;
            if case.repaired == Some("after") {
                log.push("repaired");
            }
            if case.cancelled {
                queue::cancel_batch(id).await?;
            }

            // Another worker can't tell that the first one stopped, so it waits until that lets go...
            let (before, held) = (log.all().len(), held_notes().await?);
            let mut second = std::pin::pin!(deliver(&payload));
            tokio::select! {
                delivered = &mut second => panic!("{case:?}: it didn't wait: {delivered:?}"),
                () = laravel_rt::sleep(Duration::from_secs(20)) => {}
            }
            assert_eq!(log.all().len(), before, "{case:?}");
            let_go_of(held).await?;

            // ...and then only one gets to run the callbacks, however many try.
            tokio::select! {
                delivered = &mut second => panic!("{case:?}: the second didn't wait: {delivered:?}"),
                () = laravel_rt::sleep(Duration::from_secs(10)) => {}
            }
            let mut third = std::pin::pin!(deliver(&payload));
            tokio::select! {
                delivered = &mut second => panic!("{case:?}: the second didn't wait: {delivered:?}"),
                delivered = &mut third => panic!("{case:?}: the third didn't wait: {delivered:?}"),
                () = laravel_rt::sleep(Duration::from_secs(20)) => {}
            }
            log.push("go on");
            let (second, third) = tokio::join!(second, third);
            assert_eq!((second?, third?), (case.outcome, case.outcome), "{case:?}");
            assert_eq!(called_since(&log, before), case.due, "{case:?}");
            assert_eq!(deliver(&payload).await?, case.outcome, "{case:?}");
            assert_eq!(
                called_since(&log, before),
                case.due,
                "{case:?}: nothing is due any more"
            );

            assert_nothing_is_due(id).await
        })
        .await?;
    }

    Ok(())
}

/// Fails for good, with little time for its hooks.
#[derive(Queueable)]
struct WasiHurriedJob;

#[job(name = "wasi.hurried", timeout = Duration::from_secs(10))]
impl WasiHurriedJob {
    async fn handle(self) -> laravel::Result<()> {
        Err(laravel::abort_with(500, "broken"))
    }

    async fn failed(self, log: Inject<Log>) {
        log.push("failed hook");
        laravel_rt::sleep(Duration::from_secs(30)).await;
    }
}

/// How much is noted as due.
async fn due_notes() -> laravel::Result<u64> {
    db::default_connection()?
        .table("job_batch_jobs")
        .filter(db::col("status").ge("due"))
        .filter(db::col("status").lt("dug"))
        .count()
        .await
}

/// A job that succeeded and dispatched the next of its chain, and then fails for good since its worker stopped
/// before it left its queue.
async fn exercise_failure_after_success(transport_name: &'static str, batch_only: bool) -> laravel::Result<()> {
    let (app, log) = build_app(transport_name, batch_only);
    app.scope(async || {
        create_queue_tables().await?;
        create_batch_tables().await?;
        let record = |label: &str| WasiRecordJob { label: label.into() };
        let id = queue::batch([queue::chain(record("a")).then([record("b")])])
            .then(WasiBatchNote)
            .finally(WasiBatchNote)
            .await?;
        let payload = take_payloads().await?.remove(0);
        assert_eq!(deliver(&payload).await?, JobOutcome::Succeeded);
        let again = queue::process_delivery("database", "default", payload, 2).await?;
        assert_eq!(again.outcome, JobOutcome::Failed);

        assert_eq!(progress(id).await?, (2, 0, 0, true));
        assert_eq!(
            called_since(&log, 0),
            ["then", "finally"],
            "the rest of the chain is skipped"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn wasi_batch_whose_job_fails_after_it_succeeded_calls_its_callbacks_interactive() -> laravel::Result<()> {
    exercise_failure_after_success("queue-wasi-failure-after-interactive", false).await
}

#[tokio::test]
async fn wasi_batch_whose_job_fails_after_it_succeeded_calls_its_callbacks_batch_only() -> laravel::Result<()> {
    exercise_failure_after_success("queue-wasi-failure-after-batch-only", true).await
}

async fn exercise_waiting_for_callbacks(transport_name: &'static str, batch_only: bool) -> laravel::Result<()> {
    // The callbacks run even when the job fails again, and its own hook takes too long...
    let (app, log) = build_app(transport_name, batch_only);
    app.scope(async || {
        create_queue_tables().await?;
        create_batch_tables().await?;
        let batch = queue::batch([WasiHurriedJob]).allow_failures().catch(WasiSlowNote);
        batch.await?;
        let payload = take_payloads().await?.remove(0);
        deliver_and_stop_in("catch", &payload, &log).await;

        let (before, held) = (log.all().len(), held_notes().await?);
        let mut second = std::pin::pin!(deliver(&payload));
        tokio::select! {
            delivered = &mut second => panic!("it didn't wait: {delivered:?}"),
            () = laravel_rt::sleep(Duration::from_secs(20)) => {}
        }
        assert_eq!(log.all().len(), before);
        let_go_of(held).await?;
        log.push("go on");
        assert_eq!(second.await?, JobOutcome::Failed);
        assert_eq!(log.all().split_off(before), ["go on", "failed hook", "catch"]);
        assert_eq!(due_notes().await?, 0);
        Ok::<_, laravel::Error>(())
    })
    .await?;

    // ...one that succeeds when it's retried still leaves the failure of another to tell of...
    let (app, log) = build_app(transport_name, batch_only);
    app.scope(async || {
        create_queue_tables().await?;
        create_batch_tables().await?;
        let batch = queue::batch([WasiRepairedJob, WasiRepairedJob]);
        batch.allow_failures().catch(WasiSlowNote).await?;
        let payloads = take_payloads().await?;
        deliver_and_stop_in("catch", &payloads[0], &log).await;
        assert_eq!(deliver(&payloads[1]).await?, JobOutcome::Failed);

        let before = log.all().len();
        log.push("repaired");
        log.push("go on");
        let_go_of(held_notes().await?).await?;
        assert_eq!(deliver(&payloads[0]).await?, JobOutcome::Succeeded);
        assert_eq!(called_since(&log, before), ["catch"]);
        assert_eq!(due_notes().await?, 0);
        Ok::<_, laravel::Error>(())
    })
    .await?;

    // ...and a tick doesn't wait for them, or run the job before it can: it runs the others.
    let (app, log) = build_app(transport_name, batch_only);
    app.scope(async || {
        create_queue_tables().await?;
        create_batch_tables().await?;
        let batch = queue::batch([WasiRecordJob { label: "ran".into() }]);
        batch.then(WasiSlowNote).finally(WasiSlowNote).await?;
        let jobs = db::default_connection()?.table("jobs");
        tokio::select! {
            ticked = queue::work_tick(TickOptions::default()) => panic!("it didn't wait in then: {ticked:?}"),
            () = logged(&log, "waiting in then") => {}
        }
        jobs.clone()
            .update(db::values! { reserved_at: None::<String>, attempts: 0 })
            .await?;

        WasiRecordJob { label: "other".into() }.dispatch().await?;
        let (before, started) = (log.all().len(), tokio::time::Instant::now());
        for processed in [1, 0] {
            let ticked = queue::work_tick(TickOptions::default()).await?;
            assert_eq!((ticked.processed, ticked.remaining_hint), (processed, false));
            assert_eq!(jobs.clone().pluck::<i64>("attempts").await?, [0], "it's still queued");
        }
        // ...nor does a worker that's told to stop, though it already has the job.
        let worked = app.command("queue:work database").sends_signal(Signal::Terminate);
        let worked = tokio::time::timeout(Duration::from_secs(1), worked).await;
        let worked = worked.expect("the worker stops at once");
        assert_eq!(
            worked.error_output().matches("Waiting for 1 running job").count(),
            1,
            "{}",
            worked.error_output()
        );
        assert_eq!(jobs.clone().pluck::<i64>("attempts").await?, [0], "it's still queued");
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(log.all().split_off(before), ["other@database/default#1"]);

        // ...or to restart, and it runs the others until then...
        WasiRecordJob { label: "next".into() }.dispatch().await?;
        let mut worked = std::pin::pin!(app.command("queue:work database").into_future());
        tokio::select! {
            _ = &mut worked => panic!("the worker stopped by itself"),
            () = laravel_rt::sleep(Duration::from_secs(30)) => panic!("the waiting job kept the worker busy"),
            () = logged(&log, "next@database/default#1") => {}
        }
        app.command("queue:restart").await.assert_successful();
        let worked = tokio::time::timeout(Duration::from_secs(5), worked).await;
        worked.expect("the worker stops soon").assert_successful();
        assert_eq!(jobs.clone().pluck::<i64>("attempts").await?, [0], "it's still queued");

        // ...but the job runs once the callbacks are free, though the worker has just one slot.
        let mut worked = std::pin::pin!(app.command("queue:work database --stop-when-empty").into_future());
        tokio::select! {
            _ = &mut worked => panic!("the worker didn't wait"),
            () = laravel_rt::sleep(Duration::from_secs(20)) => {}
        }
        let_go_of(held_notes().await?).await?;
        log.push("go on");
        let worked = tokio::time::timeout(Duration::from_secs(20), worked).await;
        worked.expect("the worker stops soon").assert_successful();
        assert_eq!(called_since(&log, before), ["then", "finally"]);
        assert_eq!((jobs.count().await?, due_notes().await?), (0, 0));
        Ok(())
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn wasi_waiting_for_batch_callbacks_costs_no_hook_and_no_tick_its_time_interactive() -> laravel::Result<()> {
    exercise_waiting_for_callbacks("queue-wasi-waiting-interactive", false).await
}

#[tokio::test(start_paused = true)]
async fn wasi_waiting_for_batch_callbacks_costs_no_hook_and_no_tick_its_time_batch_only() -> laravel::Result<()> {
    exercise_waiting_for_callbacks("queue-wasi-waiting-batch-only", true).await
}

/// Fails for good when its worker stops, though it has tries left.
#[derive(Queueable)]
struct WasiFrailJob;

#[job(name = "wasi.frail", tries = 10, max_errors = 1)]
impl WasiFrailJob {
    async fn handle(self, log: Inject<Log>) {
        log.push("ran");
    }
}

async fn exercise_last_try(transport_name: &'static str, batch_only: bool) -> laravel::Result<()> {
    // A job that has no tries left, whatever limits them, gets one more for the callbacks that its worker stopped
    // in. They can take longer than its timeout, as the first time. If that worker stops too, the job fails, and
    // they have as long as its hook...
    for (job, stops) in [
        ("tries", 1),
        ("tries", 2),
        ("errors", 1),
        ("errors", 2),
        ("time", 1),
        ("time", 2),
    ] {
        let (app, log) = build_app(transport_name, batch_only);
        app.scope(async || {
            create_queue_tables().await?;
            create_batch_tables().await?;
            let batch = match job {
                "tries" => queue::batch([WasiRecordJob { label: "ran".into() }]),
                "errors" => queue::batch([WasiFrailJob]),
                _ => queue::batch([WasiBriefJob]),
            };
            let id = batch.then(WasiSlowNote).finally(WasiSlowNote).await?;
            let payload = take_payloads().await?.remove(0);
            for attempt in 1..=stops {
                deliver_again_and_stop_in("then", &payload, attempt, &log).await;
                let_go_of(held_notes().await?).await?;
                app.travel(Duration::from_secs(120));
            }

            let before = log.all().len();
            let again = queue::process_delivery("database", "default", payload.clone(), stops + 1);
            let mut again = std::pin::pin!(again);
            tokio::select! {
                delivered = &mut again => panic!("{job}: it didn't wait in then: {delivered:?}"),
                () = laravel_rt::sleep(Duration::from_secs(if stops == 1 { 90 } else { 50 })) => {}
            }
            log.push("go on");
            let outcome = if stops == 1 {
                JobOutcome::Succeeded
            } else {
                JobOutcome::Failed
            };
            assert_eq!(again.await?.outcome, outcome, "{job}, after {stops}");
            assert_eq!(called_since(&log, before), ["then", "finally"], "{job}, after {stops}");
            let ran = log.all().iter().filter(|entry| entry.starts_with("ran")).count();
            assert_eq!(ran, 1, "{job}: only the callbacks get another try");

            assert_nothing_is_due(id).await
        })
        .await?;
    }

    // ...but it fails if the rest of its chain may not have gone on, so that a retry does that.
    let (app, log) = build_app(transport_name, batch_only);
    app.scope(async || {
        create_queue_tables().await?;
        create_batch_tables().await?;
        let chain = queue::chain(WasiRepairedJob).then([WasiRecordJob { label: "next".into() }]);
        let batch = queue::batch((chain, WasiRepairedJob))
            .allow_failures()
            .catch(WasiSlowNote);
        batch.await?;
        let payloads = take_payloads().await?;
        deliver_and_stop_in("catch", &payloads[0], &log).await;
        assert_eq!(deliver(&payloads[1]).await?, JobOutcome::Failed);
        let_go_of(held_notes().await?).await?;
        log.push("repaired");
        deliver_and_stop_in("catch", &payloads[0], &log).await;
        let_go_of(held_notes().await?).await?;
        assert!(take_payloads().await?.is_empty(), "its worker stopped before that");

        log.push("go on");
        let again = queue::process_delivery("database", "default", payloads[0].clone(), 2).await?;
        assert_eq!(again.outcome, JobOutcome::Failed);
        assert_eq!(due_notes().await?, 0);
        assert_eq!(deliver(&payloads[0]).await?, JobOutcome::Succeeded);
        assert_eq!(take_payloads().await?.len(), 1, "the chain goes on");
        Ok(())
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn wasi_job_without_tries_left_gets_one_more_for_its_batch_callbacks_interactive() -> laravel::Result<()> {
    exercise_last_try("queue-wasi-last-try-interactive", false).await
}

#[tokio::test(start_paused = true)]
async fn wasi_job_without_tries_left_gets_one_more_for_its_batch_callbacks_batch_only() -> laravel::Result<()> {
    exercise_last_try("queue-wasi-last-try-batch-only", true).await
}

/// Can be retried for a minute.
#[derive(Queueable)]
struct WasiBriefJob;

#[job(name = "wasi.brief", retry_for = 1.minutes())]
impl WasiBriefJob {
    async fn handle(self, log: Inject<Log>) {
        log.push("ran");
    }
}

/// Fails for good, and another worker takes its batch's callbacks while its `failed` hook runs.
#[derive(Queueable)]
struct WasiTakenJob;

#[job(name = "wasi.taken")]
impl WasiTakenJob {
    async fn handle(self) -> laravel::Result<()> {
        Err(laravel::abort_with(500, "broken"))
    }

    async fn failed(self) -> laravel::Result<()> {
        db::default_connection()?
            .table("job_batch_jobs")
            .filter(db::col("status").eq("due0000000000000"))
            .update(db::values! { status: "due8000000000000" })
            .await
            .map(drop)
    }
}

async fn exercise_time_spent_waiting(transport_name: &'static str, batch_only: bool) -> laravel::Result<()> {
    // The time for which a job waits for another worker isn't part of the time it can be retried for...
    let (app, log) = build_app(transport_name, batch_only);
    app.scope(async || {
        create_queue_tables().await?;
        create_batch_tables().await?;
        queue::batch([WasiBriefJob]).then(WasiSlowNote).await?;
        let payload = take_payloads().await?.remove(0);
        deliver_and_stop_in("then", &payload, &log).await;

        let mut second = std::pin::pin!(deliver(&payload));
        tokio::select! {
            delivered = &mut second => panic!("it didn't wait: {delivered:?}"),
            () = laravel_rt::sleep(Duration::from_secs(20)) => {}
        }
        app.travel(Duration::from_secs(120));
        log.push("go on");
        assert_eq!(second.await?, JobOutcome::Succeeded);
        assert_eq!(log.all(), ["ran", "waiting in then", "go on", "ran", "then"]);
        Ok::<_, laravel::Error>(())
    })
    .await?;

    // ...but it's part of the time that a tick has.
    let (app, log) = build_app(transport_name, batch_only);
    app.scope(async || {
        create_queue_tables().await?;
        create_batch_tables().await?;
        let batch = queue::batch([WasiTakenJob]).allow_failures().catch(WasiSlowNote);
        batch.await?;
        let payload = take_payloads().await?.remove(0);
        deliver_and_stop_in("catch", &payload, &log).await;
        let_go_of(held_notes().await?).await?;
        let retried = db::values! { queue: "default", payload: payload, attempts: 0, available_at: 0, created_at: 0 };
        db::default_connection()?.table("jobs").insert(retried).await?;

        let started = tokio::time::Instant::now();
        let mut ticked = std::pin::pin!(queue::work_tick(TickOptions {
            max_time_ms: 25_000,
            ..TickOptions::default()
        }));
        tokio::select! {
            ticked = &mut ticked => panic!("it didn't wait: {ticked:?}"),
            () = laravel_rt::sleep(Duration::from_secs(18)) => {}
        }
        let_go_of(held_notes().await?).await?;
        assert_eq!(ticked.await?.failed, 1);
        assert_eq!(log.all(), ["waiting in catch", "waiting in catch"]);
        let took = started.elapsed().as_secs();
        assert!((40..=50).contains(&took), "{took}s is more than twice the tick's time");
        Ok::<_, laravel::Error>(())
    })
    .await?;

    // Callbacks that never return are cut short each time that their job fails, so its worker can go on.
    let (app, _) = build_app(transport_name, batch_only);
    app.scope(async || {
        create_queue_tables().await?;
        create_batch_tables().await?;
        let batch = queue::batch([WasiHurriedJob]).allow_failures().catch(WasiSlowNote);
        batch.await?;
        let payload = take_payloads().await?.remove(0);
        for _ in 0..2 {
            let delivered = tokio::time::timeout(Duration::from_secs(60), deliver(&payload)).await;
            assert_eq!(delivered.expect("they are cut short")?, JobOutcome::Failed);
            let_go_of(held_notes().await?).await?;
        }
        Ok(())
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn wasi_time_spent_waiting_for_batch_callbacks_counts_for_the_tick_and_not_the_job_interactive()
-> laravel::Result<()> {
    exercise_time_spent_waiting("queue-wasi-time-waiting-interactive", false).await
}

#[tokio::test(start_paused = true)]
async fn wasi_time_spent_waiting_for_batch_callbacks_counts_for_the_tick_and_not_the_job_batch_only()
-> laravel::Result<()> {
    exercise_time_spent_waiting("queue-wasi-time-waiting-batch-only", true).await
}

async fn exercise_retry_during_callbacks(transport_name: &'static str, batch_only: bool) -> laravel::Result<()> {
    let (app, log) = build_app(transport_name, batch_only);
    app.scope(async || {
        let (id, payload) = dispatch_slow_batch(true).await?;
        let mut first = std::pin::pin!(deliver(&payload));
        tokio::select! {
            delivered = &mut first => panic!("it didn't wait in catch: {delivered:?}"),
            () = logged(&log, "waiting in catch") => {}
        }
        // The first worker still holds the callbacks after a while...
        let_go_of(held_notes().await?).await?;
        tokio::select! {
            delivered = &mut first => panic!("it didn't wait in catch: {delivered:?}"),
            () = laravel_rt::sleep(Duration::from_secs(20)) => {}
        }

        // ...so a retry waits until they have run, and then has its own.
        log.push("repaired");
        let before = log.all().len();
        let mut retry = std::pin::pin!(deliver(&payload));
        tokio::select! {
            delivered = &mut first => panic!("it didn't wait in catch: {delivered:?}"),
            delivered = &mut retry => panic!("it didn't wait: {delivered:?}"),
            () = laravel_rt::sleep(Duration::from_secs(20)) => {}
        }
        assert_eq!(log.all().len(), before);
        log.push("go on");
        let (first, retry) = tokio::join!(first, retry);
        assert_eq!((first?, retry?), (JobOutcome::Failed, JobOutcome::Succeeded));
        assert_eq!(called_since(&log, before), ["catch", "finally", "then"]);
        assert_eq!(deliver(&payload).await?, JobOutcome::Succeeded);
        assert_eq!(called_since(&log, before).len(), 3, "nothing is due any more");

        assert_nothing_is_due(id).await
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn wasi_batch_callbacks_run_once_when_a_job_is_retried_during_them_interactive() -> laravel::Result<()> {
    exercise_retry_during_callbacks("queue-wasi-retry-callbacks-interactive", false).await
}

#[tokio::test(start_paused = true)]
async fn wasi_batch_callbacks_run_once_when_a_job_is_retried_during_them_batch_only() -> laravel::Result<()> {
    exercise_retry_during_callbacks("queue-wasi-retry-callbacks-batch-only", true).await
}

#[tokio::test(start_paused = true)]
async fn wasi_batch_callbacks_run_after_a_worker_stopped_in_one_interactive() -> laravel::Result<()> {
    exercise_interrupted_callbacks("queue-wasi-callbacks-interactive", false).await
}

#[tokio::test(start_paused = true)]
async fn wasi_batch_callbacks_run_after_a_worker_stopped_in_one_batch_only() -> laravel::Result<()> {
    exercise_interrupted_callbacks("queue-wasi-callbacks-batch-only", true).await
}

async fn exercise_batches(transport_name: &'static str, batch_only: bool) -> laravel::Result<()> {
    let (app, log) = build_app(transport_name, batch_only);
    app.scope(async || {
        create_queue_tables().await?;
        create_batch_tables().await?;
        let record = |label: usize| WasiRecordJob {
            label: label.to_string(),
        };

        // A job that fails for good skips the rest of its chain...
        let id = queue::batch([queue::chain(WasiBrokenJob).then([record(1), record(2)])])
            .allow_failures()
            .then(WasiBatchNote)
            .catch(WasiBatchNote)
            .finally(WasiBatchNote)
            .await?;
        let payloads = take_payloads().await?;
        assert_eq!(deliver(&payloads[0]).await?, JobOutcome::Failed);
        assert_eq!(progress(id).await?, (3, 1, 1, true));
        assert_eq!(log.all(), ["catch", "finally"]);

        // ...and brings it back when a retry succeeds, along with the job it adds.
        log.push("repaired");
        assert_eq!(deliver(&payloads[0]).await?, JobOutcome::Succeeded);
        assert_eq!(progress(id).await?, (4, 3, 0, false));
        assert_eq!(queue::work_tick(TickOptions::default()).await?.processed, 3);
        assert_eq!(progress(id).await?, (4, 0, 0, true));
        let ran = |label: &str| format!("{label}@database/default#1");
        assert_eq!(
            log.all().split_off(3),
            [&ran("1"), &ran("2"), &ran("added"), "then", "finally"]
        );

        // A job that's delivered twice counts once, and the callbacks run once.
        let id = queue::batch([record(1), record(2)])
            .then(WasiBatchNote)
            .finally(WasiBatchNote)
            .await?;
        let payloads = take_payloads().await?;
        let before = log.all().len();
        for (payload, left) in [
            (&payloads[0], 1),
            (&payloads[0], 1),
            (&payloads[1], 0),
            (&payloads[1], 0),
        ] {
            assert_eq!(deliver(payload).await?, JobOutcome::Succeeded);
            assert_eq!(progress(id).await?, (2, left, 0, left == 0));
        }
        assert_eq!(
            log.all().split_off(before),
            [&ran("1"), &ran("1"), &ran("2"), "then", "finally", &ran("2")]
        );

        // A cancelled batch skips its jobs and finishes without its `then` callbacks.
        let id = queue::batch([record(1), record(2)])
            .then(WasiBatchNote)
            .finally(WasiBatchNote)
            .await?;
        let before = log.all().len();
        queue::cancel_batch(id).await?;
        assert_eq!(queue::work_tick(TickOptions::default()).await?.processed, 2);
        assert_eq!(progress(id).await?, (2, 0, 0, true));
        assert_eq!(log.all().split_off(before), ["finally"]);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn wasi_batches_count_their_jobs_interactive() -> laravel::Result<()> {
    exercise_batches("queue-wasi-batches-interactive", false).await
}

#[tokio::test]
async fn wasi_batches_count_their_jobs_batch_only() -> laravel::Result<()> {
    exercise_batches("queue-wasi-batches-batch-only", true).await
}

#[tokio::test]
async fn wasi_batch_only_batch_skips_and_brings_back_more_jobs_than_a_statement_can_name() -> laravel::Result<()> {
    let (app, log) = build_app("queue-wasi-batch-long-chain", true);
    app.scope(async || {
        create_queue_tables().await?;
        create_batch_tables().await?;
        let rest: Vec<_> = (0..110)
            .map(|label| WasiRecordJob {
                label: label.to_string(),
            })
            .collect();
        let id = queue::batch([queue::chain(WasiBrokenJob).then(rest)])
            .allow_failures()
            .await?;
        let payloads = take_payloads().await?;

        assert_eq!(deliver(&payloads[0]).await?, JobOutcome::Failed);
        assert_eq!(progress(id).await?, (111, 1, 1, true));
        log.push("repaired");
        assert_eq!(deliver(&payloads[0]).await?, JobOutcome::Succeeded);
        assert_eq!(progress(id).await?, (112, 111, 0, false));
        Ok(())
    })
    .await
}

#[derive(Queueable)]
struct WasiChainingJob;

#[job(name = "wasi.chaining")]
impl WasiChainingJob {
    async fn handle(self, attempt: &Attempt) {
        let added: Vec<_> = (0..110)
            .map(|label| WasiRecordJob {
                label: label.to_string(),
            })
            .collect();
        attempt.append_to_chain(added);
    }
}

#[tokio::test]
async fn wasi_batch_only_batch_counts_the_many_jobs_that_a_job_adds_only_once() -> laravel::Result<()> {
    let (app, _log) = build_app("queue-wasi-batch-chaining", true);
    app.scope(async || {
        create_queue_tables().await?;
        create_batch_tables().await?;
        let id = queue::batch([WasiChainingJob]).await?;
        let payloads = take_payloads().await?;

        for delivery in 1..=2 {
            assert_eq!(deliver(&payloads[0]).await?, JobOutcome::Succeeded);
            assert_eq!(progress(id).await?, (111, 110, 0, false), "delivery {delivery}");
            let members: i64 = db::default_connection()?
                .table("job_batch_jobs")
                .count()
                .await?
                .try_into()?;
            assert_eq!(members, 111, "delivery {delivery}");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn wasi_batch_only_prunes_many_batches_and_counts_them() -> laravel::Result<()> {
    let transport = Arc::new(D1Transport::new());
    let (app, _log) = build_app_on(
        "queue-wasi-batch-prune",
        Arc::clone(&transport) as Arc<dyn SqlTransport>,
    );
    app.freeze_time();
    app.scope(async || {
        create_queue_tables().await?;
        create_batch_tables().await?;
        // More than D1 takes the IDs of in one statement...
        for _ in 0..101 {
            queue::batch(Vec::<WasiRecordJob>::new()).await?;
        }
        Ok::<_, laravel::Error>(())
    })
    .await?;
    app.travel(Duration::from_hours(25));

    // Another prune gets to one of them first, which then isn't this one's to count.
    *transport.meanwhile.lock().unwrap() =
        Some("DELETE FROM job_batches WHERE id IN (SELECT id FROM job_batches ORDER BY id LIMIT 1)");
    app.command("queue:prune-batches")
        .await
        .assert_successful()
        .assert_error_output_contains("100 finished batches deleted.");

    app.scope(async || {
        let left: i64 = db::default_connection()?
            .table("job_batches")
            .count()
            .await?
            .try_into()?;
        assert_eq!(left, 0);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn wasi_batch_only_prune_keeps_a_batch_that_becomes_unfinished_meanwhile() -> laravel::Result<()> {
    let transport = Arc::new(D1Transport::new());
    let (app, _log) = build_app_on(
        "queue-wasi-batch-prune-added",
        Arc::clone(&transport) as Arc<dyn SqlTransport>,
    );
    app.freeze_time();
    app.scope(async || {
        create_queue_tables().await?;
        create_batch_tables().await?;
        for label in ["a", "b"] {
            let id = queue::batch([WasiRecordJob { label: label.into() }]).await?;
            let payloads = take_payloads().await?;
            assert_eq!(deliver(&payloads[0]).await?, JobOutcome::Succeeded);
            assert_eq!(progress(id).await?, (1, 0, 0, true));
        }
        Ok::<_, laravel::Error>(())
    })
    .await?;
    app.travel(Duration::from_hours(25));

    *transport.meanwhile.lock().unwrap() =
        Some("UPDATE job_batches SET finished_at = NULL WHERE id IN (SELECT id FROM job_batches ORDER BY id LIMIT 1)");
    app.command("queue:prune-batches")
        .await
        .assert_successful()
        .assert_error_output_contains("1 finished batch deleted.");

    app.scope(async || {
        for table in ["job_batches", "job_batch_jobs"] {
            let left: i64 = db::default_connection()?.table(table).count().await?.try_into()?;
            assert_eq!(left, 1, "{table}");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn wasi_batch_only_add_and_cancel_on_failure() -> laravel::Result<()> {
    let (app, log) = build_app("queue-wasi-batch-add-cancel", true);
    app.scope(async || {
        create_queue_tables().await?;
        create_batch_tables().await?;

        let batch_id = queue::batch([WasiBatchAdderJob {
            label: "b1".into(),
            child_label: "b2".into(),
        }])
        .await?;

        let tick = queue::work_tick(TickOptions {
            max_jobs: 10,
            max_time_ms: 10_000,
            ..Default::default()
        })
        .await?;
        assert_eq!(tick.processed, 2);
        assert_eq!(tick.failed, 0);
        assert_eq!(log.all().len(), 2);

        let done = queue::find_batch(batch_id).await?.expect("batch exists");
        assert!(done.is_finished());
        assert_eq!(done.total_jobs(), 2);
        assert_eq!(done.pending_jobs(), 0);

        let failing_id = queue::batch([WasiAlwaysFailJob { label: "boom".into() }]).await?;
        let tick2 = queue::work_tick(TickOptions {
            max_jobs: 10,
            max_time_ms: 10_000,
            ..Default::default()
        })
        .await?;
        assert_eq!(tick2.failed, 1);

        let cancelled = queue::find_batch(failing_id).await?.expect("failing batch exists");
        assert!(cancelled.is_cancelled());
        assert_eq!(cancelled.failed_jobs(), 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn wasi_work_tick_bounds_job_timeout_to_remaining_budget() -> laravel::Result<()> {
    let (app, _log) = build_app("queue-wasi-tick-timeout", false);
    app.scope(async || {
        create_queue_tables().await?;
        WasiSlowJob { sleep_ms: 5_000 }.dispatch().await?;

        let report = queue::work_tick(TickOptions {
            max_jobs: 5,
            max_time_ms: 80,
            ..Default::default()
        })
        .await?;
        assert_eq!(report.processed, 1);
        assert_eq!(report.failed, 1);
        assert!(
            report.elapsed_ms < 2_000,
            "tick should settle within budget, got {}ms",
            report.elapsed_ms
        );

        let conn = db::default_connection()?;
        let failed: i64 = conn
            .query("SELECT COUNT(*) FROM failed_jobs")
            .scalar()
            .await?
            .unwrap_or(0);
        assert_eq!(failed, 1);
        Ok(())
    })
    .await
}

#[cfg(target_arch = "wasm32")]
fn sign_headers(target: &str, nonce: &str, body: &[u8]) -> (String, String) {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::{Digest, Sha256};
    use std::time::UNIX_EPOCH;

    const TEST_APP_KEY_RAW: [u8; 32] = [0_u8; 32];
    let mut k = Hmac::<Sha256>::new_from_slice(&TEST_APP_KEY_RAW).unwrap();
    k.update(b"laravel-wasi:internal-route:v1");
    let derived = k.finalize().into_bytes();

    let timestamp = laravel_rt::system_time()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        .to_string();
    let body_hash = hex::encode(Sha256::digest(body));
    let canonical = format!("POST\n{target}\n{timestamp}\n{nonce}\n{body_hash}");

    let mut mac = Hmac::<Sha256>::new_from_slice(&derived).unwrap();
    mac.update(canonical.as_bytes());
    let signature = format!("v1={}", hex::encode(mac.finalize().into_bytes()));
    (timestamp, signature)
}

#[cfg(target_arch = "wasm32")]
#[tokio::test]
async fn wasi_bridge_queue_work_route_signing_and_execution() -> laravel::Result<()> {
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use http_body_util::BodyExt as _;
    use laravel::queue::TickReport;
    use tower::ServiceExt as _;
    let (app, log) = build_app("queue-wasi-bridge", false);
    app.scope(async || {
        create_queue_tables().await?;
        WasiRecordJob { label: "h1".into() }.dispatch().await?;
        WasiRecordJob { label: "h2".into() }.dispatch().await?;
        WasiRecordJob { label: "h3".into() }.dispatch().await?;
        Ok::<(), laravel::Error>(())
    })
    .await?;

    let router = app.into_bridge_router();

    // 1. Unsigned request -> 401
    let unsigned = Request::builder()
        .method("POST")
        .uri("/__laravel/queue/work")
        .header("content-type", "application/json")
        .body(Body::from("{}"))
        .unwrap();
    let resp = router.clone().oneshot(unsigned).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // 2. Signed malformed JSON -> 400
    let bad_body = b"{not-json";
    let nonce1 = "00000000000000000000000000000001";
    let (ts1, sig1) = sign_headers("/__laravel/queue/work", nonce1, bad_body);
    let bad_req = Request::builder()
        .method("POST")
        .uri("/__laravel/queue/work")
        .header("content-type", "application/json")
        .header("x-laravel-wasi-timestamp", &ts1)
        .header("x-laravel-wasi-nonce", nonce1)
        .header("x-laravel-wasi-signature", &sig1)
        .body(Body::from(bad_body.to_vec()))
        .unwrap();
    let resp = router.clone().oneshot(bad_req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // 3. Signed valid tick (max_jobs = 2) -> 200
    let body = br#"{"max_jobs":2,"max_time_ms":5000}"#;
    let nonce2 = "00000000000000000000000000000002";
    let (ts2, sig2) = sign_headers("/__laravel/queue/work", nonce2, body);
    let req2 = Request::builder()
        .method("POST")
        .uri("/__laravel/queue/work")
        .header("content-type", "application/json")
        .header("x-laravel-wasi-timestamp", &ts2)
        .header("x-laravel-wasi-nonce", nonce2)
        .header("x-laravel-wasi-signature", &sig2)
        .body(Body::from(body.to_vec()))
        .unwrap();
    let resp = router.clone().oneshot(req2).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let report: TickReport = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(report.processed, 2);
    assert_eq!(report.failed, 0);
    assert!(report.remaining_hint);

    // 4. Replaying the same nonce -> 401
    let replay = Request::builder()
        .method("POST")
        .uri("/__laravel/queue/work")
        .header("content-type", "application/json")
        .header("x-laravel-wasi-timestamp", &ts2)
        .header("x-laravel-wasi-nonce", nonce2)
        .header("x-laravel-wasi-signature", &sig2)
        .body(Body::from(body.to_vec()))
        .unwrap();
    let resp = router.clone().oneshot(replay).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // 5. Signed empty body drains the remaining job
    let nonce3 = "00000000000000000000000000000003";
    let (ts3, sig3) = sign_headers("/__laravel/queue/work", nonce3, b"");
    let drain = Request::builder()
        .method("POST")
        .uri("/__laravel/queue/work")
        .header("x-laravel-wasi-timestamp", &ts3)
        .header("x-laravel-wasi-nonce", nonce3)
        .header("x-laravel-wasi-signature", &sig3)
        .body(Body::empty())
        .unwrap();
    let resp = router.oneshot(drain).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let report: TickReport = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(report.processed, 1);
    assert_eq!(report.failed, 0);
    assert!(!report.remaining_hint);

    assert_eq!(
        log.all(),
        vec![
            "h1@database/default#1",
            "h2@database/default#1",
            "h3@database/default#1",
        ]
    );
    Ok(())
}
