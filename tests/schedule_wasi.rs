use std::sync::{Arc, Mutex};
use std::time::Duration;

#[cfg(target_arch = "wasm32")]
use std::time::UNIX_EPOCH;

#[cfg(target_arch = "wasm32")]
use axum::body::Body;
#[cfg(target_arch = "wasm32")]
use axum::http::{Method, Request, StatusCode};
#[cfg(target_arch = "wasm32")]
use hex::encode as hex_encode;
#[cfg(target_arch = "wasm32")]
use hmac::{Hmac, KeyInit as _, Mac};
use laravel::Application;
use laravel::config::cache::{DatabaseStore, StoreConfig};
use laravel::config::database::ConnectionConfig;
use laravel::container::Inject;
#[cfg(target_arch = "wasm32")]
use laravel::schedule::ScheduleTickReport;
use laravel::schedule::{ScheduleTickOptions, run_tick};
#[cfg(target_arch = "wasm32")]
use sha2::{Digest, Sha256};
use sqlx_wasi::{MemorySqlTransport, SqlTransport};
#[cfg(target_arch = "wasm32")]
use tower::ServiceExt as _;

#[derive(Clone, Default)]
struct RunLog(Arc<Mutex<Vec<String>>>);

impl RunLog {
    fn push(&self, entry: impl Into<String>) {
        self.0.lock().unwrap().push(entry.into());
    }

    fn snapshot(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

async fn setup_cache_tables() {
    let conn = laravel::db::connection("wasi").expect("wasi connection");
    conn.schema()
        .create("cache", |table| {
            table.string("key").primary();
            table.text("value");
            table.timestamp("expiration").index();
        })
        .await
        .expect("create cache table");
    conn.schema()
        .create("cache_locks", |table| {
            table.string("key").primary();
            table.string("owner");
            table.timestamp("expiration").index();
        })
        .await
        .expect("create cache_locks table");
}

fn app_with_schedule(
    transport: Arc<dyn SqlTransport>,
    log: RunLog,
    configure: impl FnOnce(&mut laravel::schedule::Schedule) + 'static,
) -> Application {
    Application::configure()
        .replace_env(laravel::config::Env::default())
        .with_config(move |config, _env| {
            config.app.env = laravel::config::app::Environment::Local;
            config.app.key = Some("base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".into());
            config.database.default = "wasi".into();
            config.database.connections.insert(
                "wasi".into(),
                ConnectionConfig::wasi_transport("wasi", Arc::clone(&transport)),
            );
            config.cache.default = "database".into();
            config.cache.stores.insert(
                "database".into(),
                StoreConfig::Database(DatabaseStore {
                    connection: Some("wasi".into()),
                    table: "cache".into(),
                    lock_connection: Some("wasi".into()),
                    lock_table: "cache_locks".into(),
                    prune_every: None,
                }),
            );
        })
        .with_services(move |services| {
            services.instance(log);
        })
        .with_schedule(move |schedule, _| {
            schedule.use_cache("database");
            configure(schedule);
        })
        .create()
}

#[cfg(target_arch = "wasm32")]
fn sign_request(key: &[u8], method: Method, path: &str, timestamp: u64, nonce: &str, body: &[u8]) -> Request<Body> {
    let body_hash = hex_encode(Sha256::digest(body));
    let canonical = format!("{}\n{}\n{}\n{}\n{}", method.as_str(), path, timestamp, nonce, body_hash);
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("hmac key");
    mac.update(canonical.as_bytes());
    let sig = format!("v1={}", hex_encode(mac.finalize().into_bytes()));

    Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json")
        .header("x-laravel-wasi-timestamp", timestamp.to_string())
        .header("x-laravel-wasi-nonce", nonce)
        .header("x-laravel-wasi-signature", sig)
        .body(Body::from(body.to_vec()))
        .expect("build signed request")
}

#[cfg(target_arch = "wasm32")]
fn derived_key() -> Vec<u8> {
    let app_key = [0u8; 32];
    let mut mac = Hmac::<Sha256>::new_from_slice(&app_key).expect("hmac key");
    mac.update(b"laravel-wasi:internal-route:v1");
    mac.finalize().into_bytes().to_vec()
}

#[tokio::test(flavor = "current_thread")]
async fn wasi_schedule_tick_evaluates_due_tasks_and_custom_now() {
    let transport: Arc<dyn SqlTransport> = Arc::new(MemorySqlTransport::new());
    let log = RunLog::default();
    let app = app_with_schedule(transport, log.clone(), |schedule| {
        schedule
            .call(|log: Inject<RunLog>| async move {
                log.push("every_minute");
            })
            .name("every_minute")
            .every_minute();
        schedule
            .call(|log: Inject<RunLog>| async move {
                log.push("hourly");
            })
            .name("hourly")
            .hourly();
    });

    app.scope(async || {
        setup_cache_tables().await;

        // 2026-01-01T00:15:00Z -> only every_minute is due
        let at_15 = 1_767_226_500_000_i64;
        let r1 = run_tick(ScheduleTickOptions {
            now_unix_ms: Some(at_15),
        })
        .await
        .expect("tick at :15");
        assert_eq!(r1.due, 1);
        assert_eq!(r1.ran, 1);
        assert_eq!(r1.skipped_locked, 0);
        assert_eq!(r1.failed, 0);

        // 2026-01-01T01:00:00Z -> both every_minute and hourly are due
        let at_00 = 1_767_229_200_000_i64;
        let r2 = run_tick(ScheduleTickOptions {
            now_unix_ms: Some(at_00),
        })
        .await
        .expect("tick at :00");
        assert_eq!(r2.due, 2);
        assert_eq!(r2.ran, 2);
        assert_eq!(r2.skipped_locked, 0);
        assert_eq!(r2.failed, 0);
    })
    .await;

    let mut entries = log.snapshot();
    entries.sort();
    assert_eq!(entries, vec!["every_minute", "every_minute", "hourly"]);
}

#[tokio::test(flavor = "current_thread")]
async fn wasi_schedule_tick_respects_overlap_lock_and_releases_after_run() {
    let transport: Arc<dyn SqlTransport> = Arc::new(MemorySqlTransport::new());
    let log = RunLog::default();
    let app = app_with_schedule(transport, log.clone(), |schedule| {
        schedule
            .call(|log: Inject<RunLog>| async move {
                log.push("guarded");
            })
            .name("guarded")
            .every_minute()
            .without_overlapping();
    });

    app.scope(async || {
        setup_cache_tables().await;
        let now_ms = 1_767_226_500_000_i64;

        let r1 = run_tick(ScheduleTickOptions {
            now_unix_ms: Some(now_ms),
        })
        .await
        .expect("tick 1");
        assert_eq!(r1.due, 1);
        assert_eq!(r1.ran, 1);
        assert_eq!(r1.skipped_locked, 0);

        // Second tick after first finished must succeed (proving lock was released).
        let r2 = run_tick(ScheduleTickOptions {
            now_unix_ms: Some(now_ms + 60_000),
        })
        .await
        .expect("tick 2");
        assert_eq!(r2.due, 1);
        assert_eq!(r2.ran, 1);
        assert_eq!(r2.skipped_locked, 0);
    })
    .await;

    assert_eq!(log.snapshot(), vec!["guarded", "guarded"]);
}

#[tokio::test(flavor = "current_thread")]
async fn wasi_schedule_tick_skips_when_overlap_lock_held_and_dedups_on_one_runner() {
    let transport: Arc<dyn SqlTransport> = Arc::new(MemorySqlTransport::new());
    let log = RunLog::default();
    let app = app_with_schedule(transport, log.clone(), |schedule| {
        schedule
            .call(|log: Inject<RunLog>| async move {
                log.push("one_runner");
            })
            .name("one_runner")
            .every_minute()
            .on_one_runner();
        schedule
            .call(|log: Inject<RunLog>| async move {
                log.push("slow_overlap");
                tokio::time::sleep(Duration::from_millis(80)).await;
            })
            .name("slow_overlap")
            .every_minute()
            .without_overlapping();
    });

    app.scope(async || {
        setup_cache_tables().await;
        let now_ms = 1_767_226_500_000_i64;

        let (r1, r2) = tokio::join!(
            run_tick(ScheduleTickOptions {
                now_unix_ms: Some(now_ms),
            }),
            async {
                tokio::time::sleep(Duration::from_millis(15)).await;
                run_tick(ScheduleTickOptions {
                    now_unix_ms: Some(now_ms),
                })
                .await
            }
        );
        let r1 = r1.expect("tick 1");
        let r2 = r2.expect("tick 2");

        assert_eq!(r1.due + r2.due, 4);
        assert_eq!(r1.ran + r2.ran, 2);
        assert_eq!(r1.skipped_locked + r2.skipped_locked, 2);
        assert_eq!(r1.failed + r2.failed, 0);
    })
    .await;

    let mut entries = log.snapshot();
    entries.sort();
    assert_eq!(entries, vec!["one_runner", "slow_overlap"]);
}

#[tokio::test(flavor = "current_thread")]
async fn wasi_schedule_tick_counts_failures_and_releases_overlap_lock() {
    let transport: Arc<dyn SqlTransport> = Arc::new(MemorySqlTransport::new());
    let log = RunLog::default();
    let app = app_with_schedule(transport, log.clone(), |schedule| {
        schedule
            .call(|log: Inject<RunLog>| async move {
                log.push("failing");
                Err::<(), _>(laravel::abort_with(500, "boom"))
            })
            .name("failing")
            .every_minute()
            .without_overlapping();
    });

    app.scope(async || {
        setup_cache_tables().await;
        let now_ms = 1_767_226_500_000_i64;

        let r1 = run_tick(ScheduleTickOptions {
            now_unix_ms: Some(now_ms),
        })
        .await
        .expect("tick 1");
        assert_eq!(r1.due, 1);
        assert_eq!(r1.ran, 1);
        assert_eq!(r1.failed, 1);
        assert_eq!(r1.skipped_locked, 0);

        let r2 = run_tick(ScheduleTickOptions {
            now_unix_ms: Some(now_ms + 60_000),
        })
        .await
        .expect("tick 2");
        assert_eq!(r2.ran, 1);
        assert_eq!(r2.failed, 1);
        assert_eq!(r2.skipped_locked, 0);
    })
    .await;

    assert_eq!(log.snapshot(), vec!["failing", "failing"]);
}

#[cfg(target_arch = "wasm32")]
#[tokio::test(flavor = "current_thread")]
async fn wasi_schedule_bridge_route_requires_signature_and_runs_tick() {
    let transport: Arc<dyn SqlTransport> = Arc::new(MemorySqlTransport::new());
    let log = RunLog::default();
    let app = app_with_schedule(transport, log.clone(), |schedule| {
        schedule
            .call(|log: Inject<RunLog>| async move {
                log.push("via_bridge");
            })
            .name("via_bridge")
            .every_minute()
            .without_overlapping();
    });

    app.scope(async || {
        setup_cache_tables().await;
    })
    .await;

    let router = app.into_bridge_router();

    // 1. Unsigned request -> 401
    let res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/__laravel/schedule/run")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

    let key = derived_key();
    let ts = laravel_rt::system_time().duration_since(UNIX_EPOCH).unwrap().as_secs();

    // 2. Signed malformed JSON -> 400
    let res = router
        .clone()
        .oneshot(sign_request(
            &key,
            Method::POST,
            "/__laravel/schedule/run",
            ts,
            "00000000000000000000000000000001",
            b"{not json",
        ))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    // 3. Valid signed request -> 200 with ScheduleTickReport
    let body = br#"{"now_unix_ms":1767226500000}"#;
    let res = router
        .clone()
        .oneshot(sign_request(
            &key,
            Method::POST,
            "/__laravel/schedule/run",
            ts,
            "00000000000000000000000000000002",
            body,
        ))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX).await.unwrap();
    let report: ScheduleTickReport = serde_json::from_slice(&bytes).expect("parse report");
    assert_eq!(report.due, 1);
    assert_eq!(report.ran, 1);
    assert_eq!(report.skipped_locked, 0);
    assert_eq!(report.failed, 0);
    assert_eq!(log.snapshot(), vec!["via_bridge"]);

    // 4. Replay of same nonce -> 401
    let res = router
        .clone()
        .oneshot(sign_request(
            &key,
            Method::POST,
            "/__laravel/schedule/run",
            ts,
            "00000000000000000000000000000002",
            body,
        ))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
}
