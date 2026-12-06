#![cfg(feature = "database-sqlite")]

use std::path::Path;
use std::time::Duration;

use laravel::config::Env;
use laravel::config::database::{ConnectionConfig, Database, Endpoint, Host, Source};
use laravel::db::sqlx::{self, ConnectOptions as _, Row, Sqlite, sqlite::SqliteConnectOptions};
use laravel::db::{Backend, DatabaseManager, Driver};

fn manager() -> DatabaseManager {
    DatabaseManager::new(&Database::default(), "/tmp")
}

#[tokio::test]
async fn initialization_runs_on_each_physical_connection_and_replacement() -> laravel::Result<()> {
    let connection = manager()
        .connect(
            ConnectionConfig::sqlite(SqliteConnectOptions::new().in_memory(true))
                .initialize("CREATE TEMP TABLE session_policy (value INTEGER)")
                .initialize("INSERT INTO session_policy VALUES (42)"),
        )?
        .typed::<Sqlite>()?;
    let mut first = connection.acquire().await?;
    let mut second = connection.acquire().await?;
    for lease in [&mut first, &mut second] {
        let row = sqlx::query("SELECT value FROM session_policy")
            .fetch_one(&mut **lease)
            .await?;
        assert_eq!(row.try_get::<i64, _>(0)?, 42);
    }
    first.close().await?;
    let mut replacement = connection.acquire().await?;
    assert_eq!(
        sqlx::query("SELECT value FROM session_policy")
            .fetch_one(&mut *replacement)
            .await?
            .try_get::<i64, _>(0)?,
        42
    );
    Ok(())
}

#[tokio::test]
async fn endpoint_url_replaces_native_options_but_keeps_initialization() -> laravel::Result<()> {
    let mut config = ConnectionConfig::sqlite(SqliteConnectOptions::new().filename("missing/native.sqlite"))
        .initialize("PRAGMA cache_size = 1234");
    config.write = Some(Endpoint::new("sqlite::memory:"));
    let connection = manager().connect(config)?.typed::<Sqlite>()?;
    let row = sqlx::query("PRAGMA cache_size")
        .fetch_one(&mut *connection.acquire().await?)
        .await?;
    assert_eq!(row.try_get::<i64, _>(0)?, 1234);
    Ok(())
}

#[test]
fn native_paths_are_relative_to_base_and_hosts_are_rejected() -> laravel::Result<()> {
    let config = ConnectionConfig::sqlite(SqliteConnectOptions::new().filename("app.sqlite"));
    let options = Sqlite::options(&config.source, Path::new("/application"), None)?;
    assert_eq!(options.get_filename(), Path::new("/application/app.sqlite"));
    assert!(Sqlite::options(&config.source, Path::new("/application"), Some("host")).is_err());
    Ok(())
}

#[tokio::test]
async fn sqlite_urls_accept_journal_mode_synchronous_and_busy_timeout() -> laravel::Result<()> {
    let directory = tempfile::tempdir()?;
    let connection = manager().connect(ConnectionConfig::new(format!(
        "sqlite://{}?mode=rwc&journal_mode=wal&synchronous=normal&busy_timeout=1500",
        directory.path().join("app.sqlite").display()
    )))?;
    assert_eq!(
        connection
            .query("PRAGMA journal_mode")
            .scalar::<String>()
            .await?
            .as_deref(),
        Some("wal")
    );
    assert_eq!(connection.query("PRAGMA synchronous").scalar::<i64>().await?, Some(1));
    assert_eq!(
        connection.query("PRAGMA busy_timeout").scalar::<i64>().await?,
        Some(1500)
    );

    let options = |url: &str| Sqlite::options(&ConnectionConfig::new(url).source, Path::new("/"), None);
    let memory = options("sqlite://?mode=memory&cache=shared&synchronous=off")?.to_url_lossy();
    assert!(memory.as_str().contains("mode=memory"), "{memory}");
    assert!(memory.as_str().contains("cache=shared"), "{memory}");
    assert_eq!(
        options("sqlite::memory:?busy_timeout=5s").unwrap_err().to_string(),
        r#"unknown value "5s" for `busy_timeout`"#
    );
    assert!(
        options("sqlite::memory:?journal_mode=sideways")
            .unwrap_err()
            .to_string()
            .contains("journal_mode")
    );
    Ok(())
}

#[tokio::test]
async fn typed_options_select_their_driver() -> laravel::Result<()> {
    let manager = manager();
    let connection = manager.connect(ConnectionConfig::sqlite(SqliteConnectOptions::new().in_memory(true)))?;
    assert_eq!(connection.driver(), Driver::Sqlite);
    assert_eq!(connection.query("SELECT 1").scalar::<i64>().await?, Some(1));
    #[cfg(feature = "database-postgres")]
    assert!(
        manager
            .connect(ConnectionConfig::postgres(Default::default()))?
            .typed::<Sqlite>()
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn failed_initialization_never_leases_a_connection() -> laravel::Result<()> {
    let mut config = ConnectionConfig::new("sqlite::memory:").initialize("SELECT * FROM missing_session_table");
    config.acquire_timeout = Duration::from_millis(100).into();
    let connection = manager().connect(config)?.typed::<Sqlite>()?;
    assert!(connection.acquire().await.is_err());
    Ok(())
}

#[test]
fn debug_redacts_native_options_and_initialization() {
    let config = ConnectionConfig::sqlite(SqliteConnectOptions::new().filename("secret-file"))
        .initialize("SELECT 'secret-session-value'");
    let debug = format!("{config:?}");
    assert!(!debug.contains("secret"));
}

#[cfg(feature = "database-postgres")]
#[test]
fn postgres_native_options_inherit_everything_except_host() -> laravel::Result<()> {
    use sqlx::postgres::PgConnectOptions;
    let config = ConnectionConfig::postgres(
        PgConnectOptions::new()
            .host("primary")
            .port(5433)
            .username("user")
            .password("secret")
            .database("app"),
    );
    let options = sqlx::Postgres::options(&config.source, Path::new("/"), Some("replica"))?;
    assert_eq!(options.get_host(), "replica");
    assert_eq!(options.get_port(), 5433);
    assert_eq!(options.get_username(), "user");
    assert_eq!(options.get_database(), Some("app"));
    let options = sqlx::Postgres::options(&config.source, Path::new("/"), Some("replica:6432"))?;
    assert_eq!((options.get_host(), options.get_port()), ("replica", 6432));
    let options = sqlx::Postgres::options(&config.source, Path::new("/"), Some("[::1]:6432"))?;
    assert_eq!((options.get_host(), options.get_port()), ("::1", 6432));
    let options = sqlx::Postgres::options(&config.source, Path::new("/"), Some("[::1]"))?;
    assert_eq!((options.get_host(), options.get_port()), ("::1", 5433));
    let error = sqlx::Postgres::options(&config.source, Path::new("/"), Some("replica:pg")).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("the database host `replica:pg` has an invalid port")
    );
    assert!(Sqlite::options(&config.source, Path::new("/"), None).is_err());
    assert!(!format!("{config:?}").contains("secret"));
    Ok(())
}

#[cfg(feature = "database-mysql")]
#[test]
fn mysql_native_options_inherit_everything_except_host() -> laravel::Result<()> {
    use sqlx::mysql::MySqlConnectOptions;
    let config = ConnectionConfig::mysql(
        MySqlConnectOptions::new()
            .host("primary")
            .port(3307)
            .username("user")
            .password("secret")
            .database("app"),
    );
    let options = sqlx::MySql::options(&config.source, Path::new("/"), Some("replica"))?;
    assert_eq!(options.get_host(), "replica");
    assert_eq!(options.get_port(), 3307);
    let options = sqlx::MySql::options(&config.source, Path::new("/"), Some("replica:3308"))?;
    assert_eq!((options.get_host(), options.get_port()), ("replica", 3308));
    assert_eq!(options.get_username(), "user");
    assert_eq!(options.get_database(), Some("app"));
    assert!(Sqlite::options(&config.source, Path::new("/"), None).is_err());
    assert!(!format!("{config:?}").contains("secret"));
    Ok(())
}

#[cfg(feature = "database-mysql")]
#[test]
fn the_source_tells_mysql_and_mariadb_apart() -> laravel::Result<()> {
    use sqlx::mysql::MySqlConnectOptions;

    let driver = |config: ConnectionConfig| manager().connect(config).map(|connection| connection.driver());
    assert_eq!(
        driver(ConnectionConfig::new("mysql://app@localhost/app"))?,
        Driver::MySql
    );
    assert_eq!(
        driver(ConnectionConfig::new("mariadb://app@localhost/app"))?,
        Driver::MariaDb
    );
    assert_eq!(
        driver(ConnectionConfig::mysql(MySqlConnectOptions::new()))?,
        Driver::MySql
    );
    assert_eq!(
        driver(ConnectionConfig::mariadb(MySqlConnectOptions::new()))?,
        Driver::MariaDb
    );
    Ok(())
}

#[cfg(feature = "database-mysql")]
#[tokio::test]
async fn every_sqlx_url_scheme_selects_its_driver() -> laravel::Result<()> {
    use laravel::Application;
    use laravel::db::{self, sqlx::MySql};

    let app = Application::configure()
        .replace_env(Env::from_iter([
            ("DB_CONNECTION", "primary"),
            ("DATABASE_URL", "mariadb://app:secret@127.0.0.1:1/app"),
        ]))
        .create();

    app.scope(async || {
        assert_eq!(db::default_connection()?.driver(), Driver::MariaDb);
        db::default_connection_for::<MySql>()?;
        Ok(())
    })
    .await
}

#[test]
fn database_url_replaces_the_default_connection_s_url_and_keeps_its_settings() {
    let env = Env::from_iter([("DB_CONNECTION", "primary"), ("DATABASE_URL", "sqlite::memory:")]);
    let mut database = Database::from_env(&env);
    let mut primary = ConnectionConfig::new("postgres://primary/app");
    primary.max_connections = 20;
    database
        .add_connection("primary", primary)
        .add_connection("reporting", ConnectionConfig::new("postgres://reporting/app"))
        .apply_env(&env);

    let url = |name: &str| match &database.connections[name].source {
        Source::Url(url) => url.clone(),
        _ => unreachable!("connections here are URLs"),
    };
    assert_eq!(url("primary"), "sqlite::memory:");
    assert_eq!(database.connections["primary"].max_connections, 20);
    assert_eq!(url("reporting"), "postgres://reporting/app");
}

#[test]
fn db_max_connections_sizes_only_the_default_connection_s_pool() {
    let env = Env::from_iter([("DB_CONNECTION", "primary"), ("DB_MAX_CONNECTIONS", "25")]);
    let mut database = Database::from_env(&env);
    database
        .add_connection("primary", ConnectionConfig::new("postgres://primary/app"))
        .add_connection("reporting", ConnectionConfig::new("postgres://reporting/app"))
        .apply_env(&env);

    assert_eq!(database.connections["primary"].max_connections, 25);
    assert_eq!(database.connections["reporting"].max_connections, 10);

    let env = Env::from_iter([("DATABASE_URL", "sqlite::memory:"), ("DB_MAX_CONNECTIONS", "3")]);
    assert_eq!(Database::from_env(&env).connections["postgres"].max_connections, 3);
}

#[test]
fn replica_variables_replace_only_the_default_connection_s_settings_they_name() {
    let env = Env::from_iter([
        ("DB_CONNECTION", "primary"),
        (
            "DB_READ_HOSTS",
            " replica-1:5432, ,postgres://reader:reader-secret@replica-2/app",
        ),
        ("DB_WRITE_URL", "postgres://writer:writer-secret@writer/app"),
        ("DB_STICKY", "yes"),
    ]);
    let code = ConnectionConfig::new("postgres://app@primary/app").read(Endpoint::hosts(["code-replica"]));
    let mut database = Database::from_env(&env);
    database
        .add_connection("primary", code.clone())
        .add_connection("reporting", code.clone())
        .apply_env(&env);
    assert!(env.validate().is_ok());

    let primary = &database.connections["primary"];
    assert!(matches!(
        primary.read.as_ref().unwrap().hosts.as_slice(),
        [Host::Address(address), Host::Url(url)]
            if address == "replica-1:5432" && url == "postgres://reader:reader-secret@replica-2/app"
    ));
    assert!(matches!(
        primary.write.as_ref().unwrap().hosts.as_slice(),
        [Host::Url(url)] if url == "postgres://writer:writer-secret@writer/app"
    ));
    assert!(primary.sticky);
    let reporting = &database.connections["reporting"];
    assert!(matches!(
        reporting.read.as_ref().unwrap().hosts.as_slice(),
        [Host::Address(address)] if address == "code-replica"
    ));
    assert!(reporting.write.is_none() && reporting.sticky);
    let debug = format!("{database:?}");
    assert!(debug.contains("replica-1:5432"));
    assert!(!debug.contains("reader-secret") && !debug.contains("writer-secret"));

    let env = Env::from_iter([("DB_CONNECTION", "primary")]);
    let mut database = Database::from_env(&env);
    database.add_connection("primary", code.sticky(true)).apply_env(&env);
    let primary = &database.connections["primary"];
    assert!(matches!(
        primary.read.as_ref().unwrap().hosts.as_slice(),
        [Host::Address(address)] if address == "code-replica"
    ));
    assert!(primary.write.is_none() && primary.sticky);
}

#[cfg(feature = "database-postgres")]
#[tokio::test]
async fn endpoints_of_another_driver_or_with_invalid_urls_fail_without_showing_passwords() -> laravel::Result<()> {
    for (key, value) in [
        ("DB_WRITE_URL", "mysql://app:hunter2@primary/app"),
        ("DB_WRITE_URL", "postgres://app:hunter2@primary:port/app"),
        ("DB_READ_HOSTS", "mysql://app:hunter2@replica/app"),
        ("DB_READ_HOSTS", "replica:port"),
    ] {
        let env = Env::from_iter([("DATABASE_URL", "postgres://app:hunter2@primary/app"), (key, value)]);
        let config = Database::from_env(&env).connections.remove("postgres").unwrap();
        let connection = manager().connect(config)?;
        let error = connection.query("SELECT 1").select().await.unwrap_err();
        let shown = format!("{error} {error:?}");
        assert!(!shown.contains("hunter2"), "{key}={value}: {shown}");
    }
    Ok(())
}

/// Connects through `DB_READ_HOSTS` and `DB_WRITE_URL` to the server at `server_url`, and checks
/// which database each query reads with `current`. `other` is another database on that server.
#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
async fn replicas_and_writer_follow_the_environment(
    server_url: &str,
    other: &str,
    current: &'static str,
) -> laravel::Result<()> {
    use laravel::Application;
    use laravel::db;

    let server = reqwest::Url::parse(server_url)?;
    let writer_database = server.path().trim_start_matches('/').to_owned();
    let address = format!("{}:{}", server.host_str().unwrap(), server.port().unwrap());
    let mut unreachable = server.clone();
    unreachable.set_port(Some(1)).unwrap();
    unreachable.set_path(other);
    let mut replica = server.clone();
    replica.set_path(other);

    let application = |vars: Vec<(&str, String)>| {
        let mut env = Env::from_iter([("DB_CONNECTION", "primary".to_owned())]);
        env.set(vars.into_iter().map(|(key, value)| (key.to_owned(), value)).collect());
        Application::configure().replace_env(env).create()
    };
    let read = async || db::default_connection()?.query(current).scalar::<String>().await;
    let written = async || {
        db::default_connection()?
            .query(current)
            .use_write_connection()
            .scalar::<String>()
            .await
    };

    // A host-only replica takes the rest of `DATABASE_URL`, which nothing else connects to, and
    // `DB_WRITE_URL` takes writes, transactions, and sticky reads.
    let app = application(vec![
        ("DATABASE_URL", unreachable.to_string()),
        ("DB_READ_HOSTS", address),
        ("DB_WRITE_URL", server.to_string()),
        ("DB_STICKY", "true".into()),
    ]);
    app.scope(async || {
        assert_eq!(read().await?.as_deref(), Some(other));
        assert_eq!(written().await?.as_deref(), Some(writer_database.as_str()));
        let in_transaction = db::default_connection()?
            .transaction(async |tx| tx.query(current).scalar::<String>().await)
            .await?;
        assert_eq!(in_transaction.as_deref(), Some(writer_database.as_str()));
        assert_eq!(
            read().await?.as_deref(),
            Some(other),
            "a transaction alone isn't a write"
        );
        db::default_connection()?
            .query("CREATE TEMPORARY TABLE laravel_sticky_probe (id INT)")
            .statement()
            .await?;
        assert_eq!(read().await?.as_deref(), Some(writer_database.as_str()));
        Ok::<_, laravel::Error>(())
    })
    .await?;

    // A full URL is used as written, and without `DB_WRITE_URL`, `DATABASE_URL` is the writer.
    let app = application(vec![
        ("DATABASE_URL", server.to_string()),
        ("DB_READ_HOSTS", replica.to_string()),
    ]);
    app.scope(async || {
        assert_eq!(read().await?.as_deref(), Some(other));
        assert_eq!(written().await?.as_deref(), Some(writer_database.as_str()));
        Ok::<_, laravel::Error>(())
    })
    .await
}

#[cfg(feature = "database-postgres")]
#[tokio::test]
#[ignore = "requires LARAVEL_TEST_POSTGRES_URL pointing to a disposable database"]
async fn postgres_replicas_and_writer_follow_the_environment() -> laravel::Result<()> {
    let url = std::env::var("LARAVEL_TEST_POSTGRES_URL")?;
    replicas_and_writer_follow_the_environment(&url, "postgres", "SELECT current_database()::text").await
}

#[cfg(feature = "database-mysql")]
#[tokio::test]
#[ignore = "requires LARAVEL_TEST_MYSQL_URL pointing to a disposable database"]
async fn mysql_replicas_and_writer_follow_the_environment() -> laravel::Result<()> {
    let url = std::env::var("LARAVEL_TEST_MYSQL_URL")?;
    replicas_and_writer_follow_the_environment(&url, "information_schema", "SELECT DATABASE()").await
}
