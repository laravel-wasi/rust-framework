#![cfg(feature = "database-wasi")]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::future::BoxFuture;
use laravel::Application;
use laravel::cache::{self, KvBackend, KvStore, MemoryStore};
use laravel::config::Env;
use laravel::config::cache::{DatabaseStore as DatabaseStoreConfig, StoreConfig};
use laravel::config::database::ConnectionConfig;
use laravel::db;
use laravel::rate_limit::{self, Limit};
use sqlx_wasi::{MemorySqlTransport, SqlTransport};

#[derive(Default)]
struct InMemoryKv {
    entries: Mutex<BTreeMap<String, Vec<u8>>>,
}

impl KvBackend for InMemoryKv {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, laravel::Result<Option<Vec<u8>>>> {
        let value = self.entries.lock().expect("kv lock").get(key).cloned();
        Box::pin(async move { Ok(value) })
    }

    fn put<'a>(&'a self, key: &'a str, value: Vec<u8>, _ttl: Option<Duration>) -> BoxFuture<'a, laravel::Result<()>> {
        // Deliberately ignores the native TTL hint to verify KvStore enforces embedded expiry.
        self.entries.lock().expect("kv lock").insert(key.to_owned(), value);
        Box::pin(async { Ok(()) })
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, laravel::Result<()>> {
        self.entries.lock().expect("kv lock").remove(key);
        Box::pin(async { Ok(()) })
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, laravel::Result<Vec<String>>> {
        let keys: Vec<String> = self
            .entries
            .lock()
            .expect("kv lock")
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect();
        Box::pin(async move { Ok(keys) })
    }
}

async fn create_cache_tables() -> laravel::Result<()> {
    let conn = db::default_connection()?;
    conn.schema()
        .create("cache", |table| {
            table.string("key").primary();
            table.text("value");
            table.timestamp("expiration").index();
        })
        .await?;
    conn.schema()
        .create("cache_locks", |table| {
            table.string("key").primary();
            table.string("owner");
            table.timestamp("expiration").index();
        })
        .await?;
    Ok(())
}

fn app_with_wasi_db_cache(name: &'static str, transport: Arc<dyn SqlTransport>) -> Application {
    Application::configure()
        .replace_env(Env::default())
        .with_config(move |config, _| {
            config.database.default = "wasi".into();
            config.database.connections.insert(
                "wasi".into(),
                ConnectionConfig::wasi_transport(name, Arc::clone(&transport)),
            );
            config.cache.default = "database".into();
            config
                .cache
                .add_store("database", StoreConfig::Database(DatabaseStoreConfig::default()));
        })
        .create()
}

async fn assert_database_cache_and_rate_limiter_work() -> laravel::Result<()> {
    create_cache_tables().await?;

    // Plain put/get/forget/touch
    cache::put("greeting", &"hello-wasi", Duration::from_secs(60)).await?;
    assert_eq!(cache::get::<String>("greeting").await?, Some("hello-wasi".into()));
    assert!(cache::has("greeting").await?);
    assert!(cache::touch("greeting", Duration::from_secs(120)).await?);

    // Atomic add + increment + decrement + increment_or_add
    assert!(cache::add("counter", &1_i64, Duration::from_secs(60)).await?);
    assert!(!cache::add("counter", &99_i64, Duration::from_secs(60)).await?);
    assert_eq!(cache::increment("counter", 4).await?, Some(5));
    assert_eq!(cache::decrement("counter", 2).await?, Some(3));
    assert_eq!(
        cache::increment_or_add("fresh-counter", 7, Duration::from_secs(60)).await?,
        7
    );
    assert_eq!(
        cache::increment_or_add("fresh-counter", 3, Duration::from_secs(60)).await?,
        10
    );

    // Distributed locks over SQL
    let lock = cache::lock("job:sync", Duration::from_secs(30))?;
    assert!(lock.acquire().await?);
    let contender = cache::lock("job:sync", Duration::from_secs(30))?;
    assert!(!contender.acquire().await?);
    assert!(lock.refresh().await?);
    assert!(lock.release().await?);
    assert!(contender.acquire().await?);
    assert!(contender.release().await?);

    // RateLimiter backed by SQL DatabaseStore (uses compare_and_swap + counters)
    let key = "api:user:42";
    let limit = Limit::per_minute(2);
    let first = rate_limit::attempt(key, limit).await?.expect("1st attempt allowed");
    assert_eq!(first.remaining(), 1);
    let second = rate_limit::attempt(key, limit).await?.expect("2nd attempt allowed");
    assert_eq!(second.remaining(), 0);
    let denied = rate_limit::attempt(key, limit)
        .await?
        .expect_err("3rd attempt must be rate-limited");
    assert!(denied.retry_after().as_secs() > 0);

    rate_limit::clear(key).await?;
    let reset = rate_limit::attempt(key, limit).await?.expect("allowed after clear");
    assert_eq!(reset.remaining(), 1);

    // Forget & flush
    assert!(cache::forget("greeting").await?);
    assert_eq!(cache::get::<String>("greeting").await?, None);
    cache::flush().await?;
    assert_eq!(cache::get::<i64>("counter").await?, None);
    Ok(())
}

#[tokio::test]
async fn wasi_interactive_database_cache_locks_and_rate_limiter() -> laravel::Result<()> {
    let transport: Arc<dyn SqlTransport> = Arc::new(MemorySqlTransport::new());
    let app = app_with_wasi_db_cache("cache-interactive", transport);
    app.scope(assert_database_cache_and_rate_limiter_work).await
}

#[tokio::test]
async fn wasi_batch_only_database_cache_locks_and_rate_limiter() -> laravel::Result<()> {
    let transport: Arc<dyn SqlTransport> = Arc::new(MemorySqlTransport::batch_only());
    let app = app_with_wasi_db_cache("cache-batch-only", transport);
    app.scope(assert_database_cache_and_rate_limiter_work).await
}

#[tokio::test]
async fn kv_store_enforces_embedded_expiry_and_rejects_non_atomic_ops() -> laravel::Result<()> {
    let kv = Arc::new(InMemoryKv::default());
    let kv_for_plain = Arc::clone(&kv);
    let kv_for_locked = Arc::clone(&kv);

    let app = Application::configure()
        .replace_env(Env::default())
        .with_config(|config, _| {
            config.cache.default = "kv".into();
            config.cache.add_store("kv", StoreConfig::custom("kv-plain"));
            config.cache.add_store("kv_locked", StoreConfig::custom("kv-locked"));
        })
        .with_services(move |app| {
            let plain = Arc::clone(&kv_for_plain);
            app.cache().extend("kv-plain", move |_, _| {
                let backend = Arc::clone(&plain);
                async move { Ok(KvStore::new(backend)) }
            });
            let locked = Arc::clone(&kv_for_locked);
            app.cache().extend("kv-locked", move |_, _| {
                let backend = Arc::clone(&locked);
                async move { Ok(KvStore::new(backend).with_lock_store(MemoryStore::default())) }
            });
        })
        .create();

    app.freeze_time();

    app.scope(async || -> laravel::Result<()> {
        // Plain values round-trip and expire based on the embedded timestamp.
        cache::put("page:home", &"<html>ok</html>", Duration::from_secs(10)).await?;
        assert_eq!(cache::get::<String>("page:home").await?, Some("<html>ok</html>".into()));
        assert!(cache::touch("page:home", Duration::from_secs(20)).await?);
        Ok(())
    })
    .await?;

    app.travel(Duration::from_secs(15));
    app.scope(async || -> laravel::Result<()> {
        assert_eq!(cache::get::<String>("page:home").await?, Some("<html>ok</html>".into()));
        Ok(())
    })
    .await?;

    app.travel(Duration::from_secs(10));
    app.scope(async || {
        assert_eq!(cache::get::<String>("page:home").await?, None);

        // Non-atomic operations fail clearly on plain KvStore.
        let add_err = cache::add("k", &1_i64, Duration::from_secs(60))
            .await
            .expect_err("KvStore::add must fail");
        assert!(add_err.to_string().contains("not support atomic `add`"));

        let inc_err = cache::increment("k", 1)
            .await
            .expect_err("KvStore::increment must fail");
        assert!(inc_err.to_string().contains("not support atomic `increment`"));

        let rl_err = rate_limit::hit("rl:kv", Limit::per_minute(5))
            .await
            .expect_err("RateLimiter on plain KvStore must fail");
        assert!(rl_err.to_string().contains("not support atomic"));

        let lock_err = cache::lock("kv:lock", Duration::from_secs(30))?
            .acquire()
            .await
            .expect_err("KvStore without lock store must fail locks");
        assert!(lock_err.to_string().contains("not support atomic lock"));

        // KvStore with an attached atomic lock store supports locks while keeping values in KV.
        let locked_store = cache::store("kv_locked")?;
        let lock = locked_store.lock("kv:lock", Duration::from_secs(30));
        assert!(lock.acquire().await?);
        assert!(lock.release().await?);

        // Flush clears KV values without failing.
        cache::put("a", &1_i64, Duration::from_secs(60)).await?;
        cache::put("b", &2_i64, Duration::from_secs(60)).await?;
        cache::flush().await?;
        assert_eq!(cache::get::<i64>("a").await?, None);
        assert_eq!(cache::get::<i64>("b").await?, None);

        Ok(())
    })
    .await
}
