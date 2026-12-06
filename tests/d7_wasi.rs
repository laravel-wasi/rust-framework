#![cfg(feature = "database-wasi")]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel::Application;
use laravel::config::Env;
use laravel::config::database::ConnectionConfig as DbConfig;
use laravel::config::features::Store as FeatureStore;
use laravel::config::queue::{ConnectionConfig as QueueConfig, DatabaseFailedJobs, DatabaseQueue, FailedJobs};
use laravel::config::workflow::{DatabaseStore as WorkflowDbStore, StoreConfig as WorkflowStoreConfig};
use laravel::container::Inject;
use laravel::db;
use laravel::event::{self, Event, listener};
use laravel::feature::{self, HasFeatures, RequireFeature, ScopeKey, flag};
use laravel::http::StatusCode;
use laravel::queue::{self, Queueable, TickOptions};
use laravel::testing::MakesHttpRequests;
use laravel::time::ToSpan;
use laravel::workflow::{self, Run, Status, workflow};
use serde::{Deserialize, Serialize};
use sqlx_wasi::{MemorySqlTransport, SqlTransport};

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

// ---------------------------------------------------------------------------
// Events & queued listeners
// ---------------------------------------------------------------------------

#[derive(Event, Queueable, Clone)]
struct OrderPlaced {
    id: u64,
}

#[derive(Event, Clone)]
struct UnusedEvent;

async fn sync_order_listener(event: Event<OrderPlaced>, log: Inject<Log>) {
    log.push(format!("sync:{}", event.id));
}

#[listener(queued, name = "wasi.order.queued", queue = "events")]
async fn queued_order_listener(event: Event<OrderPlaced>, log: Inject<Log>) {
    log.push(format!("queued:{}", event.id));
}

async fn create_queue_tables() -> laravel::Result<()> {
    let conn = db::default_connection()?;
    conn.query(
        "CREATE TABLE IF NOT EXISTS jobs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            queue TEXT NOT NULL,
            payload TEXT NOT NULL,
            attempts INTEGER NOT NULL,
            reserved_at INTEGER NULL,
            available_at INTEGER NOT NULL,
            created_at INTEGER NOT NULL
        )",
    )
    .statement()
    .await?;
    conn.query(
        "CREATE TABLE IF NOT EXISTS failed_jobs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            uuid TEXT NOT NULL UNIQUE,
            connection TEXT NOT NULL,
            queue TEXT NOT NULL,
            payload TEXT NOT NULL,
            exception TEXT NOT NULL,
            failed_at INTEGER NOT NULL
        )",
    )
    .statement()
    .await?;
    Ok(())
}

fn app_with_wasi_db(
    transport_name: &'static str,
    transport: Arc<dyn SqlTransport>,
) -> laravel::foundation::ApplicationBuilder {
    Application::configure()
        .replace_env(Env::default())
        .with_config(move |config, _| {
            config.app.debug = true;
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
        .with_services(|services| {
            services.instance(Log::default());
        })
}

#[tokio::test]
async fn events_sync_listeners_and_fake_work_on_wasm() {
    let transport = Arc::new(MemorySqlTransport::new());
    let app = app_with_wasi_db("events_sync", transport)
        .with_events(|events, _| {
            events.listen(sync_order_listener);
        })
        .create();

    app.scope(async || {
        OrderPlaced { id: 7 }.dispatch().await.unwrap();
        let log = laravel::resolve::<Log>().await.unwrap();
        assert_eq!(log.all(), vec!["sync:7"]);

        let fake = event::fake();
        OrderPlaced { id: 99 }.dispatch().await.unwrap();
        fake.assert_dispatched::<OrderPlaced>();
        fake.assert_not_dispatched::<UnusedEvent>();
        // Real listener must not run while faked.
        assert_eq!(log.all(), vec!["sync:7"]);
    })
    .await;
}

#[tokio::test]
async fn queued_listener_runs_through_wasi_database_queue() {
    let transport = Arc::new(MemorySqlTransport::new());
    let app = app_with_wasi_db("events_queued", transport)
        .with_events(|events, _| {
            events.listen(sync_order_listener).listen(queued_order_listener);
        })
        .create();

    app.scope(async || {
        create_queue_tables().await.unwrap();
        OrderPlaced { id: 42 }.dispatch().await.unwrap();

        let log = laravel::resolve::<Log>().await.unwrap();
        assert_eq!(log.all(), vec!["sync:42"]);

        let report = queue::work_tick(TickOptions {
            connection: Some("database".into()),
            queues: vec!["events".into()],
            max_jobs: 5,
            ..TickOptions::default()
        })
        .await
        .unwrap();
        assert_eq!(report.processed, 1);
        assert_eq!(report.failed, 0);
        assert_eq!(log.all(), vec!["sync:42", "queued:42"]);
    })
    .await;
}

#[tokio::test]
async fn transaction_bound_events_respect_wasi_commit_and_rollback() {
    let transport = Arc::new(MemorySqlTransport::new());
    let app = app_with_wasi_db("events_tx", transport)
        .with_events(|events, _| {
            events.listen(sync_order_listener);
        })
        .create();

    app.scope(async || {
        let conn = db::default_connection().unwrap();

        // Rolled-back transaction must NOT dispatch the event.
        let _: laravel::Result<()> = conn
            .transaction(async |_tx| {
                OrderPlaced { id: 1 }.dispatch().await?;
                Err(laravel::abort_with(500, "abort"))
            })
            .await;

        let log = laravel::resolve::<Log>().await.unwrap();
        assert!(log.all().is_empty());

        // Committed transaction MUST dispatch the event.
        conn.transaction(async |_tx| {
            OrderPlaced { id: 2 }.dispatch().await?;
            Ok::<_, laravel::Error>(())
        })
        .await
        .unwrap();

        assert_eq!(log.all(), vec!["sync:2"]);
    })
    .await;
}

// ---------------------------------------------------------------------------
// Workflows (memory store + database-wasi store)
// ---------------------------------------------------------------------------

mod workflow_schema {
    laravel::workflow::tables!();
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Approval {
    approved_by: String,
}

#[derive(Queueable)]
struct ApprovalWorkflow {
    item_id: u64,
}

#[workflow(name = "wasi.approval", queue = "workflows")]
impl ApprovalWorkflow {
    async fn handle(self, run: &Run, log: Inject<Log>) -> laravel::Result<String> {
        let prepared = run
            .step("prepare", async {
                log.push(format!("prepare:{}", self.item_id));
                Ok::<_, laravel::Error>(format!("item-{}", self.item_id))
            })
            .await?;

        run.sleep(5.seconds()).await?;

        let approval = run.wait_for::<Approval>(format!("approval.{}", self.item_id)).await?;

        run.step("finalize", async {
            log.push(format!("finalize:{}:{}", prepared, approval.approved_by));
            Ok::<_, laravel::Error>(())
        })
        .await?;

        Ok(format!("{}:{}", prepared, approval.approved_by))
    }
}

fn workflow_tick_options() -> TickOptions {
    TickOptions {
        connection: Some("database".into()),
        queues: vec!["workflows".into()],
        max_jobs: 5,
        ..TickOptions::default()
    }
}

#[tokio::test]
async fn workflow_runs_steps_sleep_and_resume_on_memory_store() {
    let transport = Arc::new(MemorySqlTransport::new());
    let app = app_with_wasi_db("workflow_memory", transport)
        .with_config(|config, _| {
            config.workflow.default = "memory".into();
            config
                .workflow
                .stores
                .insert("memory".into(), WorkflowStoreConfig::Memory);
        })
        .create();

    app.freeze_time();
    app.scope(async || {
        create_queue_tables().await.unwrap();

        let id = ApprovalWorkflow { item_id: 10 }.start().await.unwrap();

        // First advance runs `prepare` and suspends at `sleep(5s)`.
        let tick1 = queue::work_tick(workflow_tick_options()).await.unwrap();
        assert_eq!(tick1.processed, 1);

        let info = workflow::find(id).await.unwrap().unwrap();
        assert_eq!(info.status(), Status::Waiting);

        // Travel past the sleep and run the delayed wake job.
        app.travel(Duration::from_secs(10));
        let tick2 = queue::work_tick(workflow_tick_options()).await.unwrap();
        assert_eq!(tick2.processed, 1);

        // Now suspended waiting for external approval token.
        workflow::resume(
            "approval.10",
            Approval {
                approved_by: "alice".into(),
            },
        )
        .await
        .unwrap();

        let tick3 = queue::work_tick(workflow_tick_options()).await.unwrap();
        assert_eq!(tick3.processed, 1);

        let done = workflow::find(id).await.unwrap().unwrap();
        assert_eq!(done.status(), Status::Completed);
        assert_eq!(done.output::<String>().unwrap().as_deref(), Some("item-10:alice"));

        let log = laravel::resolve::<Log>().await.unwrap();
        assert_eq!(log.all(), vec!["prepare:10", "finalize:item-10:alice"]);
    })
    .await;
}

#[tokio::test]
async fn workflow_persists_runs_and_resumes_on_database_wasi_store() {
    let transport = Arc::new(MemorySqlTransport::new());
    let app = app_with_wasi_db("workflow_db", transport)
        .with_config(|config, _| {
            config.workflow.default = "database".into();
            config.workflow.stores.insert(
                "database".into(),
                WorkflowStoreConfig::Database(WorkflowDbStore {
                    connection: Some("wasi".into()),
                    ..WorkflowDbStore::default()
                }),
            );
        })
        .create();

    app.freeze_time();
    app.scope(async || {
        create_queue_tables().await.unwrap();
        let conn = db::default_connection().unwrap();
        conn.transaction(workflow_schema::migrate).await.unwrap();

        let id = ApprovalWorkflow { item_id: 20 }.start().await.unwrap();

        let tick1 = queue::work_tick(workflow_tick_options()).await.unwrap();
        assert_eq!(tick1.processed, 1);

        app.travel(Duration::from_secs(10));
        let tick2 = queue::work_tick(workflow_tick_options()).await.unwrap();
        assert_eq!(tick2.processed, 1);

        workflow::resume(
            "approval.20",
            Approval {
                approved_by: "bob".into(),
            },
        )
        .await
        .unwrap();

        let tick3 = queue::work_tick(workflow_tick_options()).await.unwrap();
        assert_eq!(tick3.processed, 1);

        let done = workflow::find(id).await.unwrap().unwrap();
        assert_eq!(done.status(), Status::Completed);
        assert_eq!(done.output::<String>().unwrap().as_deref(), Some("item-20:bob"));

        let log = laravel::resolve::<Log>().await.unwrap();
        assert_eq!(log.all(), vec!["prepare:20", "finalize:item-20:bob"]);
    })
    .await;
}

// ---------------------------------------------------------------------------
// Feature flags (database-wasi store + middleware)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct Member {
    id: u64,
}

impl HasFeatures for Member {
    fn feature_key(&self) -> ScopeKey {
        ScopeKey::new("members", self.id)
    }
}

#[flag]
async fn public_beta() -> bool {
    false
}

#[flag]
async fn beta_dashboard(member: &Member) -> laravel::Result<bool> {
    Ok(member.id.is_multiple_of(2))
}

#[flag]
async fn button_variant(member: &Member) -> laravel::Result<Option<String>> {
    Ok(Some(if member.id.is_multiple_of(2) {
        "green".into()
    } else {
        "blue".into()
    }))
}

async fn create_features_table() -> laravel::Result<()> {
    let conn = db::default_connection()?;
    conn.query(
        "CREATE TABLE IF NOT EXISTS features (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            scope TEXT NOT NULL,
            value TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            UNIQUE(name, scope)
        )",
    )
    .statement()
    .await?;
    Ok(())
}

#[tokio::test]
async fn feature_flags_resolve_persist_and_gate_routes_on_database_wasi() {
    let transport = Arc::new(MemorySqlTransport::new());
    let app = app_with_wasi_db("features_db", transport)
        .with_config(|config, _| {
            config.features.store = FeatureStore::Database;
            config.features.connection = Some("wasi".into());
            config.features.table = "features".into();
        })
        .with_routing(|routing, _| {
            routing.routes(|routes| {
                routes
                    .get("/beta", async || "beta-ok")
                    .middleware(RequireFeature::new(public_beta));
            });
        })
        .create();

    let even = Member { id: 2 };
    let odd = Member { id: 3 };

    app.scope(async || {
        create_features_table().await.unwrap();

        assert!(even.features().active(beta_dashboard).await.unwrap());
        assert!(!odd.features().active(beta_dashboard).await.unwrap());
        assert_eq!(
            even.features().value(button_variant).await.unwrap().as_deref(),
            Some("green")
        );
        assert_eq!(
            odd.features().value(button_variant).await.unwrap().as_deref(),
            Some("blue")
        );

        // Override odd member to active and even member to inactive.
        odd.features().activate(beta_dashboard).await.unwrap();
        even.features().deactivate(beta_dashboard).await.unwrap();
    })
    .await;

    // A fresh request scope has no in-memory cache and must read overrides back from WasiDb.
    app.scope(async || {
        assert!(odd.features().active(beta_dashboard).await.unwrap());
        assert!(!even.features().active(beta_dashboard).await.unwrap());

        // Forget restores computed value.
        even.features().forget(beta_dashboard).await.unwrap();
    })
    .await;

    app.scope(async || {
        assert!(even.features().active(beta_dashboard).await.unwrap());
    })
    .await;

    // Global flag starts inactive so RequireFeature rejects, then passes once activated.
    let res = app.get("/beta").await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    app.scope(async || {
        feature::activate(public_beta).await.unwrap();
    })
    .await;

    let res = app.get("/beta").await;
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.text(), "beta-ok");
}
