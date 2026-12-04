use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::TryStreamExt;
use laravel::Application;
use laravel::config::Env;
use laravel::config::database::{ConnectionConfig, Database};
use laravel::db::{
    self, Connection, DatabaseManager, Driver, QueryError,
    sqlx::{self, Row, Sqlite},
};

fn connection() -> laravel::Result<Connection<Sqlite>> {
    let mut config = ConnectionConfig::new("sqlite::memory:").initialize("PRAGMA foreign_keys = ON");
    config.max_connections = 1;
    DatabaseManager::new(&Database::default(), "/tmp")
        .connect(config)?
        .typed()
}

#[tokio::test]
async fn captured_queries_borrow_values_and_connections_and_expand_lists_safely() -> laravel::Result<()> {
    let connection = connection()?;
    db::query!(connection, "CREATE TABLE users (id INTEGER, email TEXT)")
        .statement()
        .await?;
    let email = String::from("é' OR 1=1 -- {untrusted}");
    let id = 17_i64;
    db::query!(connection, "INSERT INTO users VALUES ({id}, {email})")
        .insert()
        .await?;
    let other = 29_i64;
    db::query!(connection, "INSERT INTO users VALUES ({other}, 'other')")
        .insert()
        .await?;
    let ids = vec![other, id];
    let rows = db::query!(
        connection,
        "SELECT id FROM users WHERE id IN ({...ids}) AND email = {email} AND email = {email}"
    )
    .select()
    .await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].try_get::<i64, _>(0)?, id);
    assert_eq!(email, "é' OR 1=1 -- {untrusted}");
    assert_eq!(ids, [29, 17]);
    let literals = db::query!(connection, "SELECT '{{literal}}', 'it''s quoted' /* {{comment}} */")
        .select_one()
        .await?
        .unwrap();
    assert_eq!(literals.try_get::<String, _>(0)?, "{literal}");
    assert_eq!(literals.try_get::<String, _>(1)?, "it's quoted");
    let ids: Vec<i64> = Vec::new();
    let error = db::query!(connection, "DELETE FROM users WHERE id NOT IN ({...ids})")
        .delete()
        .await
        .unwrap_err();
    let Some(sqlx::Error::Encode(source)) = error.downcast_ref::<sqlx::Error>() else {
        panic!("expected a binding error, got {error:?}");
    };
    assert!(source.to_string().contains("at least one value"));
    assert_eq!(
        connection.query("SELECT COUNT(*) FROM users").scalar::<i64>().await?,
        Some(2)
    );

    Ok(())
}

#[tokio::test]
async fn borrowed_optional_query_captures_preserve_values_and_nulls() -> laravel::Result<()> {
    let connection =
        DatabaseManager::new(&Database::default(), "/tmp").connect(ConnectionConfig::new("sqlite::memory:"))?;
    let present = Some(String::from("abigail@example.com"));
    let absent: Option<String> = None;

    for value in [&present, &absent] {
        assert_eq!(
            db::query!(connection, "SELECT {value}")
                .scalar::<Option<String>>()
                .await?,
            Some(value.clone())
        );
    }
    assert_eq!(present.as_deref(), Some("abigail@example.com"));
    Ok(())
}

#[tokio::test]
async fn captured_transaction_queries_preserve_the_transaction_and_evaluate_the_source_once() -> laravel::Result<()> {
    let connection = connection()?;
    connection
        .query("CREATE TABLE records (id INTEGER)")
        .statement()
        .await?;
    let mut calls = 0;
    let id = 41_i64;
    let query = db::query!(
        {
            calls += 1;
            &connection
        },
        "SELECT {id}"
    );
    assert_eq!(calls, 1);
    assert_eq!(query.scalar::<i64>().await?, Some(41));
    let mut transaction = connection.begin().await?;
    db::query!(transaction, "INSERT INTO records VALUES ({id})")
        .insert()
        .await?;
    let records = [(23_i64,), (7,)];
    assert_eq!(
        db::query!(transaction, "INSERT INTO records VALUES {...records(0)}")
            .insert()
            .await?
            .rows_affected(),
        2
    );
    assert_eq!(records, [(23,), (7,)]);
    let ids = [id, 13];
    assert_eq!(
        db::query!(transaction, "SELECT id FROM records WHERE id IN ({...ids})")
            .scalar::<i64>()
            .await?,
        Some(41)
    );
    transaction.rollback().await?;
    let ids = ids.as_slice();
    assert_eq!(
        db::query!(connection, "SELECT {id} IN ({...ids})")
            .scalar::<i64>()
            .await?,
        Some(1)
    );
    assert_eq!(
        db::query!(connection, "SELECT COUNT(*) FROM records")
            .scalar::<i64>()
            .await?,
        Some(0)
    );

    Ok(())
}

#[tokio::test]
async fn captured_queries_expose_driver_placeholders_and_redacted_bindings_to_guards() -> laravel::Result<()> {
    macro_rules! check_driver {
        ($driver:ty, $url:literal, $dialect:expr, $sql:literal) => {{
            let connection = DatabaseManager::new(&Database::default(), "/tmp")
                .connect(ConnectionConfig::new($url))?
                .typed::<$driver>()?;
            let observed = Arc::new(AtomicUsize::new(0));
            connection.before_executing({
                let observed = Arc::clone(&observed);
                move |info| {
                    assert_eq!(info.driver, $dialect);
                    assert_eq!(info.sql, $sql);
                    assert_eq!(info.bindings.len(), 4);
                    assert!(info.bindings.iter().all(|binding| binding.value.is_none()));
                    observed.fetch_add(1, Ordering::SeqCst);
                    Err(laravel::abort_with(403, "guard prevented execution"))
                }
            });
            let value = 11_i64;
            let values = [17_i64, 23];
            let error = db::query!(connection, "SELECT {value} IN ({...values}), {value}")
                .select()
                .await
                .unwrap_err();
            assert_eq!(error.status().as_u16(), 403);
            assert_eq!(observed.load(Ordering::SeqCst), 1);
        }};
    }

    check_driver!(Sqlite, "sqlite::memory:", Driver::Sqlite, "SELECT ? IN (?, ?), ?");
    #[cfg(feature = "database-postgres")]
    check_driver!(
        sqlx::Postgres,
        "postgres://localhost/unused",
        Driver::Postgres,
        "SELECT $1 IN ($2, $3), $4"
    );
    #[cfg(feature = "database-mysql")]
    check_driver!(
        sqlx::MySql,
        "mysql://localhost/unused",
        Driver::MySql,
        "SELECT ? IN (?, ?), ?"
    );
    #[cfg(feature = "database-mysql")]
    check_driver!(
        sqlx::MySql,
        "mariadb://localhost/unused",
        Driver::MariaDb,
        "SELECT ? IN (?, ?), ?"
    );

    Ok(())
}

#[tokio::test]
async fn scalars_and_result_groups_preserve_empty_null_and_multiple_completion_semantics() -> laravel::Result<()> {
    let connection = connection()?;
    assert_eq!(
        connection.query("SELECT ?").bind(37_i64).scalar::<i64>().await?,
        Some(37)
    );
    assert_eq!(
        connection.query("SELECT NULL").scalar::<Option<i64>>().await?,
        Some(None)
    );
    assert_eq!(connection.query("SELECT 1 WHERE 0").scalar::<i64>().await?, None);
    assert!(connection.query("SELECT 1, 2").scalar::<i64>().await.is_err());
    let sets = connection
        .query("SELECT 7; SELECT 11 WHERE 0; SELECT 19")
        .select_result_sets()
        .await?;
    assert_eq!(sets.len(), 3);
    assert_eq!(sets[0].rows[0].try_get::<i64, _>(0)?, 7);
    assert!(sets[1].rows.is_empty());
    assert_eq!(sets[2].rows[0].try_get::<i64, _>(0)?, 19);
    assert_eq!(connection.driver_name(), "SQLite");
    assert!(!connection.server_version().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn query_errors_preserve_native_classification_and_binding_privacy() -> laravel::Result<()> {
    let connection = connection()?;
    connection
        .query("CREATE TABLE users (id INTEGER UNIQUE, password TEXT)")
        .statement()
        .await?;
    connection
        .query("INSERT INTO users VALUES (?, ?)")
        .bind(4)
        .bind("secret-password")
        .insert()
        .await?;
    let error = connection
        .query("INSERT INTO users VALUES (?, ?)")
        .bind(4)
        .bind("secret-password")
        .insert()
        .await
        .expect_err("duplicate key fails");
    assert!(error.is::<sqlx::Error>());
    assert!(db::is_unique_violation(&error));
    assert!(!db::is_foreign_key_violation(&error));
    assert!(!db::is_check_violation(&error));
    assert!(!db::is_lost_connection(&error));

    connection
        .query("CREATE TABLE posts (user_id INTEGER REFERENCES users(id), rating INTEGER CHECK (rating > 0))")
        .statement()
        .await?;
    let fk_error = connection
        .query("INSERT INTO posts VALUES (?, ?)")
        .bind(999)
        .bind(5)
        .insert()
        .await
        .expect_err("missing parent row fails");
    assert!(db::is_foreign_key_violation(&fk_error));
    assert!(!db::is_unique_violation(&fk_error));
    assert!(!db::is_check_violation(&fk_error));

    let check_error = connection
        .query("INSERT INTO posts VALUES (?, ?)")
        .bind(4)
        .bind(0)
        .insert()
        .await
        .expect_err("zero rating fails check constraint");
    assert!(db::is_check_violation(&check_error));
    assert!(!db::is_foreign_key_violation(&check_error));
    assert!(!db::is_unique_violation(&check_error));
    assert_eq!(
        error.to_string(),
        "UNIQUE constraint failed: users.id (Connection: on-demand, Driver: SQLite, SQL: INSERT INTO users VALUES (?, ?))"
    );
    assert_eq!(error.type_name(), std::any::type_name::<laravel::db::sqlx::Error>());
    let info = &error
        .downcast_ref::<QueryError>()
        .expect("query context remains inspectable")
        .query;
    assert_eq!(info.connection, "on-demand");
    assert_eq!(info.bindings.len(), 2);
    assert!(info.bindings.iter().all(|binding| binding.value.is_none()));
    assert!(!format!("{info:?}").contains("secret-password"));
    connection.listen(|info| {
        assert_eq!(info.bindings[0].value.as_deref(), Some("13"));
    });
    connection.query("SELECT ?").bind_visible(13_i64).select().await?;
    Ok(())
}

#[tokio::test]
async fn query_listeners_and_guards_preserve_context_and_reject_queries() -> laravel::Result<()> {
    let connection = connection()?;
    let app = Application::configure().replace_env(Env::default()).create();
    let calls = Arc::new(AtomicUsize::new(0));
    connection.listen({
        let calls = Arc::clone(&calls);
        move |_| {
            assert!(laravel::context::Context::current().is_some());
            calls.fetch_add(1, Ordering::SeqCst);
        }
    });
    app.scope(async || {
        connection.query("SELECT 1").select().await?;
        connection.query("SELECT 2").select().await?;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        Ok::<_, laravel::Error>(())
    })
    .await?;
    app.scope(async || {
        connection.query("SELECT 4").select().await?;
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        Ok::<_, laravel::Error>(())
    })
    .await?;
    connection.before_executing(|info| {
        if info.sql == "SELECT 999" {
            Err(laravel::abort_with(403, "query forbidden"))
        } else {
            Ok(())
        }
    });
    app.scope(async || {
        assert!(connection.query("SELECT 999").select().await.is_err());
    })
    .await;
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    Ok(())
}

#[tokio::test]
async fn each_streams_sequentially_stops_on_errors_and_releases_its_connection() -> laravel::Result<()> {
    let connection = connection()?;
    let values = Arc::new(Mutex::new(Vec::new()));
    connection
        .query("SELECT ? AS value UNION ALL SELECT 31 UNION ALL SELECT 43 ORDER BY value")
        .bind(17_i64)
        .each(|row| {
            let values = Arc::clone(&values);
            async move {
                tokio::task::yield_now().await;
                values.lock().unwrap().push(row.try_get::<i64, _>(0)?);
                Ok(())
            }
        })
        .await?;
    assert_eq!(*values.lock().unwrap(), [17, 31, 43]);

    values.lock().unwrap().clear();
    let error = connection
        .query("SELECT 17 AS value UNION ALL SELECT 31 UNION ALL SELECT 43 ORDER BY value")
        .each(|row| {
            let values = Arc::clone(&values);
            async move {
                let value = row.try_get::<i64, _>(0)?;
                values.lock().unwrap().push(value);
                if value == 31 {
                    return Err(laravel::abort_with(403, "callback rejected row"));
                }
                Ok(())
            }
        })
        .await
        .expect_err("callback failure stops iteration");
    assert_eq!(error.to_string(), "callback rejected row");
    assert_eq!(*values.lock().unwrap(), [17, 31]);

    values.lock().unwrap().clear();
    let error = connection
        .query("SELECT 23 UNION ALL SELECT abs(-9223372036854775808)")
        .each(|row| {
            let values = Arc::clone(&values);
            async move {
                values.lock().unwrap().push(row.try_get::<i64, _>(0)?);
                Ok(())
            }
        })
        .await
        .expect_err("query failure is propagated after the preceding row");
    assert!(error.is::<sqlx::Error>());
    assert_eq!(*values.lock().unwrap(), [23]);

    connection
        .query("SELECT 1 WHERE 0")
        .each(|_| async { Err(laravel::abort_with(500, "an empty query must not invoke the callback")) })
        .await?;

    let mut transaction = connection.begin().await?;
    let mut rows = 0;
    tokio::time::timeout(
        Duration::from_secs(1),
        transaction.query("SELECT 71").each(|row| {
            rows += 1;
            async move {
                assert_eq!(row.try_get::<i64, _>(0)?, 71);
                Ok(())
            }
        }),
    )
    .await
    .expect("transaction iteration must borrow its connection rather than acquire another")?;
    assert_eq!(rows, 1);
    assert_eq!(transaction.query("SELECT 73").scalar::<i64>().await?, Some(73));
    transaction.rollback().await?;

    let started = tokio::sync::Notify::new();
    let mut running = Box::pin(connection.query("SELECT 1").each(|_| {
        started.notify_one();
        std::future::pending::<laravel::Result<()>>()
    }));
    tokio::select! {
        _ = started.notified() => {}
        result = &mut running => panic!("iteration ended before cancellation: {result:?}"),
    }
    drop(running);
    let value = tokio::time::timeout(Duration::from_secs(1), connection.query("SELECT 59").scalar::<i64>())
        .await
        .expect("completion, error and cancellation must release the sole pool connection")?;
    assert_eq!(value, Some(59));
    Ok(())
}

#[tokio::test]
async fn cursors_restore_context_and_release_leases_on_drop_and_error() -> laravel::Result<()> {
    let connection = connection()?;
    let app = Application::configure().replace_env(Env::default()).create();
    connection.before_executing(|_| {
        assert!(laravel::context::Context::current().is_some());
        Ok(())
    });
    let mut cursor = app
        .scope(async || connection.query("SELECT ? UNION ALL SELECT 31").bind(17_i64).cursor())
        .await;
    assert!(laravel::context::Context::current().is_none());
    assert_eq!(cursor.try_next().await?.unwrap().try_get::<i64, _>(0)?, 17);
    drop(cursor);
    app.scope(async || {
        let mut broken = connection.query("SELECT missing_column").cursor();
        let error = broken.try_next().await.expect_err("bad query fails");
        assert!(error.is::<sqlx::Error>());
        assert!(broken.try_next().await?.is_none());
        assert_eq!(connection.query("SELECT 41").scalar::<i64>().await?, Some(41));
        Ok::<_, laravel::Error>(())
    })
    .await?;
    Ok(())
}

#[tokio::test]
async fn escaped_literals_round_trip_and_reject_values_sql_cannot_represent() -> laravel::Result<()> {
    let connection = connection()?;
    let text = "O'Reilly\\雪'); SELECT 999; --";
    let literal = connection.escape(text)?;
    assert_eq!(
        connection
            .query(sqlx::AssertSqlSafe(format!("SELECT {}", literal.as_str())))
            .scalar::<String>()
            .await?,
        Some(text.into())
    );
    let bytes = vec![0, 39, 92, 255];
    let literal = connection.escape(bytes.clone())?;
    assert_eq!(
        connection
            .query(sqlx::AssertSqlSafe(format!("SELECT {}", literal.as_str())))
            .scalar::<Vec<u8>>()
            .await?,
        Some(bytes)
    );
    assert_eq!(connection.escape(None::<i64>)?.as_str(), "NULL");
    for literal in [connection.escape(-7_i64)?, connection.escape(-7.0_f64)?] {
        let sql = format!("SELECT CAST(10-{} AS INTEGER)", literal.as_str());
        assert_eq!(
            connection.query(sqlx::AssertSqlSafe(sql)).scalar::<i64>().await?,
            Some(17),
            "a negative literal after a minus must not start a comment: {}",
            literal.as_str()
        );
    }
    assert!(connection.escape(f64::NAN).is_err());
    assert!(connection.escape("contains\0nul").is_err());
    Ok(())
}

fn notice(
    log: &Arc<Mutex<Vec<&'static str>>>,
    label: &'static str,
) -> impl FnOnce() -> futures_util::future::BoxFuture<'static, laravel::Result<()>> + Send + 'static {
    let log = Arc::clone(log);
    move || {
        Box::pin(async move {
            log.lock().unwrap().push(label);
            Ok(())
        })
    }
}

#[tokio::test]
async fn before_transaction_guards_observe_physical_depth_and_can_prevent_begin() -> laravel::Result<()> {
    let connection = connection()?;
    let levels = Arc::new(Mutex::new(Vec::new()));
    connection.before_starting_transaction({
        let levels = Arc::clone(&levels);
        move |name, level| {
            assert_eq!(name, "on-demand");
            levels.lock().unwrap().push(level);
            Ok(())
        }
    });
    let mut root = connection.begin().await?;
    assert_eq!(root.level(), 1);
    let child = root.begin().await?;
    assert_eq!(child.level(), 2);
    child.rollback().await?;
    root.commit().await?;
    assert_eq!(*levels.lock().unwrap(), [0, 1]);
    connection.before_starting_transaction(|_, _| Err(laravel::abort_with(403, "begin forbidden")));
    assert!(connection.begin().await.is_err());
    assert_eq!(connection.query("SELECT 5").scalar::<i64>().await?, Some(5));
    Ok(())
}

#[tokio::test]
async fn locked_table_errors_retry_the_root_and_run_only_the_final_attempt_callbacks() -> laravel::Result<()> {
    let directory = tempfile::tempdir()?;
    let config = ConnectionConfig::sqlite(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(directory.path().join("locked.sqlite"))
            .create_if_missing(true)
            .shared_cache(true)
            .busy_timeout(Duration::ZERO),
    );
    let connection = DatabaseManager::new(&Database::default(), "/tmp").connect(config)?;
    connection
        .query("CREATE TABLE records (value INTEGER); INSERT INTO records VALUES (0)")
        .unprepared()
        .await?;
    let reader = Mutex::new(Some(connection.begin().await?));
    let log = Arc::new(Mutex::new(Vec::new()));
    let attempts = AtomicUsize::new(0);
    connection
        .transaction_with_attempts(3, async |tx| {
            attempts.fetch_add(1, Ordering::SeqCst);
            let mut reader = reader.lock().unwrap().take();
            let label = if reader.is_some() {
                "failed-attempt"
            } else {
                "final-attempt"
            };
            db::after_commit(notice(&log, label)).await?;
            if let Some(reader) = &mut reader {
                reader
                    .query("CREATE INDEX locked_index ON records (value)")
                    .statement()
                    .await?;
            }
            let result = tx.query("UPDATE records SET value = value + 11").update().await;
            if let Some(reader) = reader {
                let error = result
                    .as_ref()
                    .expect_err("shared-cache schema lock prevents preparation");
                let code = error
                    .downcast_ref::<sqlx::Error>()
                    .unwrap()
                    .as_database_error()
                    .unwrap()
                    .code()
                    .unwrap();
                assert_eq!(code.parse::<u32>().unwrap() & 0xff, 6);
                reader.rollback().await?;
            }
            result.map(|_| ())
        })
        .await?;
    assert_eq!(attempts.into_inner(), 2);
    assert_eq!(*log.lock().unwrap(), ["final-attempt"]);
    assert_eq!(
        connection.query("SELECT value FROM records").scalar::<i64>().await?,
        Some(11)
    );
    connection.close().await;
    Ok(())
}

#[cfg(feature = "database-postgres")]
use super::postgres_proxy;

#[cfg(feature = "database-postgres")]
#[tokio::test]
#[ignore = "requires LARAVEL_TEST_POSTGRES_URL pointing to a disposable database"]
async fn canceled_savepoint_finish_invalidates_the_parent_and_never_drains_callbacks() -> laravel::Result<()> {
    let url = std::env::var("LARAVEL_TEST_POSTGRES_URL")?;
    let proxy = postgres_proxy::PostgresProxy::new(&url).await?;
    let mut config = ConnectionConfig::new(proxy.url.clone());
    config.max_connections = 1;
    let connection = DatabaseManager::new(&Database::default(), "/tmp")
        .connect(config)?
        .typed::<sqlx::Postgres>()?;
    connection
        .query(
            "DROP TABLE IF EXISTS laravel_canceled_finish;
        CREATE TABLE laravel_canceled_finish (value INTEGER)",
        )
        .unprepared()
        .await?;
    let log = Arc::new(Mutex::new(Vec::new()));
    for (commit, rollback_parent) in [(true, false), (false, false), (true, true), (false, true)] {
        let mut parent = connection.begin().await?;
        parent.after_commit(notice(&log, "commit")).await?;
        parent
            .query("INSERT INTO laravel_canceled_finish VALUES (7)")
            .insert()
            .await?;
        let child = parent.begin().await?;
        proxy.pause_next.store(true, Ordering::Release);
        let mut finish = Box::pin(async move {
            if commit {
                child.commit().await
            } else {
                child.rollback().await
            }
        });
        tokio::select! {
            result = &mut finish => panic!("lifecycle acknowledgment should be paused: {result:?}"),
            result = tokio::time::timeout(Duration::from_secs(5), proxy.started.notified()) => result.unwrap(),
        }
        drop(finish);
        proxy.release.notify_one();
        if rollback_parent {
            parent.rollback().await?;
        } else {
            let error = parent.commit().await.unwrap_err();
            assert!(
                !error.is::<sqlx::Error>(),
                "unusable parents reject work before issuing SQL"
            );
        }
    }
    assert!(log.lock().unwrap().is_empty());
    assert_eq!(
        connection
            .query("SELECT COUNT(*) FROM laravel_canceled_finish")
            .scalar::<i64>()
            .await?,
        Some(0)
    );
    connection
        .query("DROP TABLE laravel_canceled_finish")
        .unprepared()
        .await?;
    connection.close().await;
    Ok(())
}

#[test]
fn observers_can_reenter_hook_registration_without_holding_framework_locks() -> laravel::Result<()> {
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let result = runtime.block_on(async {
            let connection = Arc::new(connection()?);
            let weak = Arc::downgrade(&connection);
            connection.listen(move |_| {
                let connection = weak.upgrade().unwrap();
                connection.before_executing(|_| Ok(()));
            });
            connection.query("SELECT 1").select().await?;
            Ok(())
        });
        sender.send(result).unwrap();
    });
    receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("query observers must not deadlock")
}

#[cfg(feature = "database-postgres")]
#[tokio::test]
#[ignore = "requires LARAVEL_TEST_POSTGRES_URL pointing to a disposable database"]
async fn postgres_replays_only_opted_in_queries_and_literals_ignore_string_escape_mode() -> laravel::Result<()> {
    use sqlx::Postgres;
    let mut config = ConnectionConfig::new(std::env::var("LARAVEL_TEST_POSTGRES_URL")?)
        .initialize("SET standard_conforming_strings = off")
        .initialize("SET TIME ZONE 'Asia/Tokyo'");
    config.max_connections = 1;
    let connection = DatabaseManager::new(&Database::default(), "/tmp")
        .connect(config)?
        .typed::<Postgres>()?;
    connection
        .query(
            "DROP SEQUENCE IF EXISTS laravel_disconnect_sequence CASCADE;
        CREATE SEQUENCE laravel_disconnect_sequence;
        CREATE OR REPLACE FUNCTION laravel_disconnect_once() RETURNS bigint LANGUAGE plpgsql AS $$
        DECLARE attempt bigint; BEGIN attempt := nextval('laravel_disconnect_sequence');
        IF attempt = 1 THEN PERFORM pg_terminate_backend(pg_backend_pid()); END IF;
        RETURN attempt; END $$",
        )
        .unprepared()
        .await?;
    let error = connection
        .query("SELECT laravel_disconnect_once()")
        .scalar::<i64>()
        .await
        .unwrap_err();
    assert!(db::is_lost_connection(&error));
    assert_eq!(
        connection
            .query("SELECT last_value FROM laravel_disconnect_sequence")
            .scalar::<i64>()
            .await?,
        Some(1)
    );
    connection
        .query("ALTER SEQUENCE laravel_disconnect_sequence RESTART WITH 1")
        .statement()
        .await?;
    assert_eq!(
        connection
            .query("SELECT laravel_disconnect_once() + $1")
            .bind(7_i64)
            .retry_on_lost_connection()
            .scalar::<i64>()
            .await?,
        Some(9)
    );
    assert_eq!(
        connection.query("SHOW TimeZone").scalar::<String>().await?.as_deref(),
        Some("Asia/Tokyo")
    );
    let text = "O'Reilly\\雪'); SELECT 999; --";
    let literal = connection.escape(text)?;
    assert_eq!(
        connection
            .query(sqlx::AssertSqlSafe(format!("SELECT {}", literal.as_str())))
            .scalar::<String>()
            .await?,
        Some(text.into())
    );
    let bytes = vec![0, 39, 92, 255];
    let literal = connection.escape(bytes.clone())?;
    assert_eq!(
        connection
            .query(sqlx::AssertSqlSafe(format!("SELECT {}", literal.as_str())))
            .scalar::<Vec<u8>>()
            .await?,
        Some(bytes)
    );
    connection
        .query("ALTER SEQUENCE laravel_disconnect_sequence RESTART WITH 1")
        .statement()
        .await?;
    let mut cursor = connection
        .query("SELECT laravel_disconnect_once()")
        .retry_on_lost_connection()
        .cursor();
    assert!(cursor.try_next().await.is_err());
    assert!(cursor.try_next().await?.is_none());
    drop(cursor);
    assert_eq!(
        connection
            .query("SELECT last_value FROM laravel_disconnect_sequence")
            .scalar::<i64>()
            .await?,
        Some(1)
    );
    connection
        .query("ALTER SEQUENCE laravel_disconnect_sequence RESTART WITH 1")
        .statement()
        .await?;
    let mut tx = connection.begin().await?;
    assert!(
        tx.query("SELECT laravel_disconnect_once()")
            .retry_on_lost_connection()
            .select()
            .await
            .is_err()
    );
    tx.rollback().await?;
    assert_eq!(
        connection
            .query("SELECT last_value FROM laravel_disconnect_sequence")
            .scalar::<i64>()
            .await?,
        Some(1)
    );
    connection
        .query("DROP FUNCTION laravel_disconnect_once(); DROP SEQUENCE laravel_disconnect_sequence")
        .unprepared()
        .await?;
    connection.close().await;
    Ok(())
}

#[cfg(feature = "database-mysql")]
#[tokio::test]
#[ignore = "requires LARAVEL_TEST_MYSQL_URL pointing to a disposable database"]
async fn mysql_stored_procedures_preserve_all_groups_and_literals_ignore_sql_mode() -> laravel::Result<()> {
    use sqlx::MySql;
    let config = ConnectionConfig::new(std::env::var("LARAVEL_TEST_MYSQL_URL")?)
        .initialize("SET SESSION sql_mode = 'NO_BACKSLASH_ESCAPES'")
        .initialize("SET time_zone = '+09:00'");
    let connection = DatabaseManager::new(&Database::default(), "/tmp")
        .connect(config)?
        .typed::<MySql>()?;
    connection
        .query(
            "DROP PROCEDURE IF EXISTS laravel_result_groups;
        CREATE PROCEDURE laravel_result_groups(IN value INTEGER) BEGIN
        SELECT value AS result; SELECT value + 3 AS result; END",
        )
        .unprepared()
        .await?;
    let sets = connection
        .query("CALL laravel_result_groups(?)")
        .bind(8_i32)
        .use_write_connection()
        .select_result_sets()
        .await?;
    assert_eq!(sets.len(), 3);
    assert_eq!(sets[0].rows[0].try_get::<i32, _>(0)?, 8);
    assert_eq!(sets[1].rows[0].try_get::<i32, _>(0)?, 11);
    assert!(sets[2].rows.is_empty());
    assert_eq!(
        connection
            .query("SELECT @@session.time_zone")
            .scalar::<String>()
            .await?
            .as_deref(),
        Some("+09:00")
    );
    let text = "O'Reilly\\雪'); SELECT 999; --";
    let literal = connection.escape(text)?;
    assert_eq!(
        connection
            .query(sqlx::AssertSqlSafe(format!("SELECT {}", literal.as_str())))
            .scalar::<String>()
            .await?,
        Some(text.into())
    );
    connection
        .query(
            "DROP TABLE IF EXISTS laravel_collated;
        CREATE TABLE laravel_collated (name VARCHAR(255) COLLATE utf8mb4_unicode_ci);
        INSERT INTO laravel_collated VALUES ('Taylor')",
        )
        .unprepared()
        .await?;
    let literal = connection.escape("taylor")?;
    assert_eq!(
        connection
            .query(sqlx::AssertSqlSafe(format!(
                "SELECT name FROM laravel_collated WHERE name = {}",
                literal.as_str()
            )))
            .scalar::<String>()
            .await?
            .as_deref(),
        Some("Taylor"),
        "text literals take the column's collation"
    );
    let bytes = vec![0, 39, 92, 255];
    let literal = connection.escape(bytes.clone())?;
    assert_eq!(
        connection
            .query(sqlx::AssertSqlSafe(format!("SELECT {}", literal.as_str())))
            .scalar::<Vec<u8>>()
            .await?,
        Some(bytes)
    );
    connection
        .query("DROP PROCEDURE laravel_result_groups; DROP TABLE laravel_collated")
        .unprepared()
        .await?;
    connection.close().await;
    Ok(())
}

#[cfg(feature = "database-postgres")]
#[tokio::test]
#[ignore = "requires LARAVEL_TEST_POSTGRES_URL pointing to a disposable database"]
async fn postgres_replaces_connections_to_a_read_only_or_unavailable_server() -> laravel::Result<()> {
    use sqlx::Postgres;
    let url = std::env::var("LARAVEL_TEST_POSTGRES_URL")?;
    let manager = DatabaseManager::new(&Database::default(), "/tmp");
    let mut config = ConnectionConfig::new(url.clone());
    config.max_connections = 1;
    let connection = manager.connect(config)?.typed::<Postgres>()?;
    let backend = async || connection.query("SELECT pg_backend_pid()").scalar::<i32>().await;

    let first = backend().await?;
    let error = connection.query("SELECT 1 / 0").scalar::<i32>().await.unwrap_err();
    assert!(!db::is_lost_connection(&error));
    assert_eq!(backend().await?, first, "an ordinary error keeps the connection");

    let error = connection
        .query("DO $$ BEGIN RAISE EXCEPTION 'no primary available for branch'; END $$")
        .statement()
        .await
        .unwrap_err();
    assert!(db::is_lost_connection(&error), "{error}");
    assert_ne!(
        backend().await?,
        first,
        "PlanetScale's lost primary replaces the connection"
    );
    connection.close().await;

    let read_only = manager
        .connect(ConnectionConfig::new(url).initialize("SET default_transaction_read_only = on"))?
        .typed::<Postgres>()?;
    let error = read_only
        .query("CREATE TEMPORARY TABLE laravel_read_only (id integer)")
        .statement()
        .await
        .unwrap_err();
    assert!(
        db::is_lost_connection(&error),
        "a read-only server is a lost primary: {error}"
    );
    read_only.close().await;
    Ok(())
}

#[cfg(feature = "database-postgres")]
#[tokio::test]
#[ignore = "requires LARAVEL_TEST_POSTGRES_URL pointing to a disposable database"]
async fn postgres_queries_waiting_for_a_connection_survive_another_querys_lost_connection() -> laravel::Result<()> {
    use sqlx::Postgres;
    let manager = DatabaseManager::new(&Database::default(), "/tmp");
    let mut config = ConnectionConfig::new(std::env::var("LARAVEL_TEST_POSTGRES_URL")?);
    config.max_connections = 1;
    let connection = manager.connect(config)?.typed::<Postgres>()?;

    let lost = connection
        .query("DO $$ BEGIN PERFORM pg_sleep(0.3); RAISE EXCEPTION 'no primary available for branch'; END $$")
        .statement();
    let waiting = async {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        connection.query("SELECT 1").scalar::<i32>().await
    };
    let (lost, waiting) = tokio::join!(lost, waiting);

    assert!(db::is_lost_connection(&lost.unwrap_err()));
    assert_eq!(waiting?, Some(1), "the waiting query runs on a fresh connection");
    connection.close().await;
    Ok(())
}

#[cfg(feature = "database-postgres")]
#[tokio::test]
#[ignore = "requires LARAVEL_TEST_POSTGRES_URL pointing to a disposable database"]
async fn postgres_connects_to_its_hostaddr_without_looking_up_its_name() -> laravel::Result<()> {
    use sqlx::Postgres;
    // `.invalid` names never resolve: the connection has only its `hostaddr` to go on.
    let url = std::env::var("LARAVEL_TEST_POSTGRES_URL")?
        .replace("@localhost:", "@laravel-wasi-test.invalid:")
        .replace("@127.0.0.1:", "@laravel-wasi-test.invalid:");
    let separator = if url.contains('?') { '&' } else { '?' };
    let config = ConnectionConfig::new(format!("{url}{separator}hostaddr=127.0.0.1"));
    let connection = DatabaseManager::new(&Database::default(), "/tmp")
        .connect(config)?
        .typed::<Postgres>()?;
    assert_eq!(connection.query("SELECT 1").scalar::<i32>().await?, Some(1));
    connection.close().await;
    Ok(())
}

/// Where `localhost` resolves to `::1` first and the server listens only on `127.0.0.1`, as on CI,
/// the first connection is refused, and must reach the second address before an acquire timeout
/// shorter than the pool's usual wait for a refusal.
#[cfg(feature = "database-postgres")]
#[tokio::test]
#[ignore = "requires LARAVEL_TEST_POSTGRES_URL pointing to a disposable database"]
async fn postgres_reaches_a_names_second_address_within_a_short_acquire_timeout() -> laravel::Result<()> {
    use sqlx::Postgres;
    let url = std::env::var("LARAVEL_TEST_POSTGRES_URL")?.replace("@127.0.0.1:", "@localhost:");
    let mut config = ConnectionConfig::new(url);
    config.acquire_timeout = std::time::Duration::from_secs(1).into();
    let connection = DatabaseManager::new(&Database::default(), "/tmp")
        .connect(config)?
        .typed::<Postgres>()?;
    assert_eq!(connection.query("SELECT 1").scalar::<i32>().await?, Some(1));
    connection.close().await;
    Ok(())
}

#[cfg(feature = "database-postgres")]
#[tokio::test]
#[ignore = "requires LARAVEL_TEST_POSTGRES_URL pointing to a disposable database"]
async fn postgres_reports_the_idle_timeout_that_ended_a_transaction() -> laravel::Result<()> {
    use sqlx::Postgres;
    let mut config = ConnectionConfig::new(std::env::var("LARAVEL_TEST_POSTGRES_URL")?);
    config.max_connections = 1;
    let connection = DatabaseManager::new(&Database::default(), "/tmp")
        .connect(config)?
        .typed::<Postgres>()?;

    let error = connection
        .transaction(async |tx| {
            tx.query("SET LOCAL idle_in_transaction_session_timeout = '50ms'")
                .statement()
                .await?;
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            tx.query("SELECT 1").select().await?;
            Ok(())
        })
        .await
        .unwrap_err();

    assert!(db::is_lost_connection(&error), "{error:?}");
    assert!(
        format!("{error:#}").contains("idle-in-transaction timeout"),
        "the error names the server's reason, not the rollback's broken socket: {error:#}"
    );
    assert_eq!(connection.query("SELECT 1").scalar::<i32>().await?, Some(1));
    connection.close().await;
    Ok(())
}

#[cfg(feature = "database-mysql")]
#[tokio::test]
#[ignore = "requires LARAVEL_TEST_MYSQL_URL pointing to a disposable database"]
async fn mysql_treats_a_read_only_or_unavailable_server_as_a_lost_connection() -> laravel::Result<()> {
    use sqlx::MySql;
    let connection = DatabaseManager::new(&Database::default(), "/tmp")
        .connect(ConnectionConfig::new(std::env::var("LARAVEL_TEST_MYSQL_URL")?))?
        .typed::<MySql>()?;
    let signal = async |number: u16, message: &str| {
        connection
            .query(sqlx::AssertSqlSafe(format!(
                "SIGNAL SQLSTATE 'HY000' SET MYSQL_ERRNO = {number}, MESSAGE_TEXT = '{message}'"
            )))
            .unprepared()
            .await
            .unwrap_err()
    };

    let demoted = signal(
        1290,
        "The MySQL server is running with the --super-read-only option so it cannot execute this statement",
    )
    .await;
    assert!(db::is_lost_connection(&demoted), "{demoted:?}");
    let vitess = signal(1105, "target: shop.-80.primary: no healthy tablet available").await;
    assert!(db::is_lost_connection(&vitess), "{vitess}");
    let secure_file = signal(
        1290,
        "The MySQL server is running with the --secure-file-priv option so it cannot execute this statement",
    )
    .await;
    assert!(!db::is_lost_connection(&secure_file), "{secure_file}");
    connection.close().await;
    Ok(())
}

#[cfg(feature = "database-mysql")]
#[tokio::test]
#[ignore = "requires LARAVEL_TEST_MYSQL_URL pointing to a disposable database"]
async fn mysql_reuses_a_connection_between_queries_and_transactions_without_pinging_it() -> laravel::Result<()> {
    use sqlx::{MySql, Row};
    let mut config = ConnectionConfig::new(std::env::var("LARAVEL_TEST_MYSQL_URL")?);
    config.max_connections = 1;
    let connection = DatabaseManager::new(&Database::default(), "/tmp")
        .connect(config)?
        .typed::<MySql>()?;
    // MySQL counts the pings each connection receives in `Com_admin_commands`.
    let pings = async || -> laravel::Result<u64> {
        let row = connection
            .query("SHOW SESSION STATUS LIKE 'Com_admin_commands'")
            .select_one()
            .await?
            .expect("MySQL reports the counter");
        Ok(row.try_get::<String, _>(1)?.parse().expect("the counter is a number"))
    };

    let before = pings().await?;
    connection
        .transaction(async |tx| {
            tx.query("SELECT 1").scalar::<i64>().await?;
            Ok(())
        })
        .await?;
    let after = pings().await?;
    assert_eq!(
        after - before,
        0,
        "queries and committed transactions reuse the connection as is"
    );

    // A dropped transaction only queues its rollback, so SQLx's ping on check-in sends it.
    drop(connection.begin().await?);
    assert_eq!(pings().await? - after, 1);
    connection.close().await;
    Ok(())
}

#[cfg(feature = "database-mysql")]
#[tokio::test]
#[ignore = "requires LARAVEL_TEST_MYSQL_URL pointing to a disposable database"]
async fn mysql_does_not_reuse_a_connection_whose_query_was_cancelled() -> laravel::Result<()> {
    use sqlx::MySql;
    let mut config = ConnectionConfig::new(std::env::var("LARAVEL_TEST_MYSQL_URL")?);
    config.max_connections = 1;
    let connection = DatabaseManager::new(&Database::default(), "/tmp")
        .connect(config)?
        .typed::<MySql>()?;
    assert_eq!(connection.query("SELECT 1").scalar::<i64>().await?, Some(1));

    for attempt in 0..20_i64 {
        // Polled once, the query sends its prepare and stops before reading the response, which MySQL's
        // driver doesn't track, so a connection reused as is would read it as the next query's reply.
        tokio::select! {
            biased;
            _ = connection
                .query(sqlx::AssertSqlSafe(format!("SELECT ? AS a, 'b' AS b, 'c' AS c, {attempt} AS d")))
                .bind(attempt)
                .select() => {}
            () = std::future::ready(()) => {}
        }

        assert_eq!(
            connection.query("SELECT ?").bind(attempt).scalar::<i64>().await?,
            Some(attempt)
        );
    }
    connection.close().await;
    Ok(())
}
