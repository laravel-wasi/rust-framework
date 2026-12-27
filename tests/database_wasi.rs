#![cfg(feature = "database-wasi")]

use std::sync::Arc;

use laravel::Application;
use laravel::config::Env;
use laravel::config::database::{ConnectionConfig, Database};
use laravel::db::sqlx_wasi::{self, MemorySqlTransport, SqlTransport, WasiConnectOptions};
use laravel::db::{self, DatabaseManager, Driver, Json, col, is_unique_violation, values};

fn app_with_wasi_memory() -> Application {
    let transport: Arc<dyn SqlTransport> = Arc::new(MemorySqlTransport::new());
    Application::configure()
        .replace_env(Env::default())
        .with_config(move |config, _| {
            config.database.default = "wasi".into();
            config.database.connections.insert(
                "wasi".into(),
                ConnectionConfig::wasi_transport("test-mem", Arc::clone(&transport)),
            );
        })
        .create()
}

#[tokio::test]
async fn wasi_schema_crud_query_builder_and_aggregates() -> laravel::Result<()> {
    let app = app_with_wasi_memory();
    app.scope(async || {
        let conn = db::default_connection()?;
        assert_eq!(conn.driver(), Driver::Sqlite);

        // Schema creation via connection.schema()
        conn.schema()
            .create("users", |table| {
                table.id();
                table.string("name");
                table.string("email").unique();
                table.integer("age").nullable();
                table.boolean("active").default(true);
            })
            .await?;

        conn.schema()
            .create("posts", |table| {
                table.id();
                table.integer("user_id");
                table.string("title");
                table.integer("views").default(0);
            })
            .await?;

        // Insert via query builder
        let alice_id = db::table("users")
            .insert_get_id(
                values! {
                    "name": "Alice",
                    "email": "alice@example.com",
                    "age": 30_i64,
                    "active": true,
                },
                "id",
            )
            .await?;
        let bob_id = db::table("users")
            .insert_get_id(
                values! {
                    "name": "Bob",
                    "email": "bob@example.com",
                    "age": 25_i64,
                    "active": false,
                },
                "id",
            )
            .await?;
        assert_eq!(alice_id, 1);
        assert_eq!(bob_id, 2);

        // Unique violation detection
        let dup = db::table("users")
            .insert(values! {
                "name": "Alice 2",
                "email": "alice@example.com",
            })
            .await
            .expect_err("duplicate email must fail");
        assert!(is_unique_violation(&dup), "expected unique violation, got: {dup}");

        // Query builder selects, filters, ordering, and limits
        let active_rows: Vec<(i64, String, Option<i64>)> = db::table("users")
            .select(["id", "name", "age"])
            .filter(col("active").eq(true))
            .order_by("id")
            .get()
            .await?;
        assert_eq!(active_rows.len(), 1);
        assert_eq!(active_rows[0].1, "Alice");
        assert_eq!(active_rows[0].2, Some(30));

        // Update & delete
        let updated = db::table("users")
            .filter(col("id").eq(bob_id))
            .update(values! { "age": 26_i64 })
            .await?;
        assert_eq!(updated, 1);

        // Posts + JOIN + aggregates
        db::table("posts")
            .insert([
                values! { "user_id": alice_id, "title": "Hello WASI", "views": 100_i64 },
                values! { "user_id": alice_id, "title": "Hello Workers", "views": 250_i64 },
                values! { "user_id": bob_id, "title": "Draft", "views": 5_i64 },
            ])
            .await?;

        assert_eq!(db::table("posts").count().await?, 3);
        assert_eq!(db::table("posts").filter(col("user_id").eq(alice_id)).count().await?, 2);

        let joined = db::query!(
            "SELECT u.name, p.title, p.views FROM posts p JOIN users u ON u.id = p.user_id ORDER BY p.views DESC"
        )
        .select()
        .await?;
        assert_eq!(joined.len(), 3);
        assert_eq!(joined[0].try_get::<String>("name")?, "Alice");
        assert_eq!(joined[0].try_get::<String>("title")?, "Hello Workers");
        assert_eq!(joined[0].try_get::<i64>("views")?, 250);

        let deleted = db::table("posts").filter(col("user_id").eq(bob_id)).delete().await?;
        assert_eq!(deleted, 1);
        assert_eq!(db::table("posts").count().await?, 2);

        Ok(())
    })
    .await
}

#[tokio::test]
async fn wasi_rows_give_raw_columns_and_ip_addresses() -> laravel::Result<()> {
    let app = app_with_wasi_memory();
    app.scope(async || {
        let (address, bytes, number) = ("127.0.0.1", vec![1_u8, 2], 7_i64);
        let rows = db::query!("SELECT {address} AS address, {bytes} AS bytes, {number} AS number")
            .select()
            .await?;
        let row = &rows[0];

        assert_eq!(
            row.try_get::<std::net::IpAddr>("address")?,
            std::net::Ipv4Addr::LOCALHOST
        );
        assert!(row.try_get::<std::net::Ipv6Addr>("address").is_err());

        let address = row.raw("address")?;
        assert_eq!((address.type_name, address.bytes), ("text", b"127.0.0.1".as_slice()));
        let bytes = row.raw("bytes")?;
        assert_eq!((bytes.type_name, bytes.bytes), ("blob", [1, 2].as_slice()));
        assert!(row.raw("number").is_err());
        assert!(row.raw("missing").is_err());
        assert!(row.raw(3).is_err());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn wasi_transactions_savepoints_and_json_types() -> laravel::Result<()> {
    let app = app_with_wasi_memory();
    app.scope(async || {
        db::query!("CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, label TEXT NOT NULL, meta TEXT)")
            .statement()
            .await?;

        // Committed transaction
        db::transaction(async |tx| {
            let label = "committed";
            let payload = Json(serde_json::json!({ "env": "wasi", "ok": true }));
            db::query!(tx, "INSERT INTO items (label, meta) VALUES ({label}, {payload})")
                .insert()
                .await?;
            Ok(())
        })
        .await?;

        // Rolled back transaction
        let res: laravel::Result<()> = db::transaction(async |tx| {
            let label = "rolled_back";
            db::query!(tx, "INSERT INTO items (label) VALUES ({label})")
                .insert()
                .await?;
            Err(anyhow::anyhow!("force rollback").into())
        })
        .await;
        assert!(res.is_err());

        // Nested savepoint rollback inside committed outer transaction
        db::transaction(async |tx| {
            db::query!(tx, "INSERT INTO items (label) VALUES ('outer')")
                .insert()
                .await?;

            let inner: laravel::Result<()> = db::transaction(async |sp| {
                db::query!(sp, "INSERT INTO items (label) VALUES ('inner_aborted')")
                    .insert()
                    .await?;
                Err(anyhow::anyhow!("abort savepoint").into())
            })
            .await;
            assert!(inner.is_err());

            Ok(())
        })
        .await?;

        let rows = db::query!("SELECT label, meta FROM items ORDER BY id ASC")
            .select()
            .await?;
        let labels: Vec<String> = rows
            .iter()
            .map(|r| r.try_get::<String>("label"))
            .collect::<laravel::Result<_>>()?;
        assert_eq!(labels, vec!["committed", "outer"]);

        let meta: Json<serde_json::Value> = rows[0].try_get("meta")?;
        assert_eq!(meta.0["env"], "wasi");
        assert_eq!(meta.0["ok"], true);

        Ok(())
    })
    .await
}

#[tokio::test]
async fn wasi_url_registry_and_batch_only_transport() -> laravel::Result<()> {
    let transport = Arc::new(MemorySqlTransport::batch_only());
    sqlx_wasi::register_transport("d1-suite-test", transport);

    let app = Application::configure()
        .replace_env(Env::default())
        .with_config(|config, _| {
            config.database.default = "d1".into();
            config
                .database
                .connections
                .insert("d1".into(), ConnectionConfig::new("d1://d1-suite-test"));
        })
        .create();

    let result = app
        .scope(async || {
            db::query!("CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL)")
                .statement()
                .await?;

            db::transaction(async |tx| {
                db::query!(tx, "INSERT INTO events (kind) VALUES ('a')")
                    .insert()
                    .await?;
                db::query!(tx, "INSERT INTO events (kind) VALUES ('b')")
                    .insert()
                    .await?;
                Ok(())
            })
            .await?;

            let count: i64 = db::query!("SELECT COUNT(*) AS n FROM events")
                .select_one()
                .await?
                .expect("count row")
                .try_get("n")?;
            assert_eq!(count, 2);

            // Standalone DatabaseManager::connect with WasiConnectOptions::in_memory()
            let direct = DatabaseManager::new(&Database::default(), "/tmp")
                .connect(ConnectionConfig::wasi(WasiConnectOptions::in_memory()))?;
            assert_eq!(direct.driver(), Driver::Sqlite);

            // Nested savepoint rollback on batch-only transport discards inner writes
            db::transaction(async |tx| {
                db::query!(tx, "INSERT INTO events (kind) VALUES ('outer')")
                    .insert()
                    .await?;
                let inner: laravel::Result<()> = db::transaction(async |sp| {
                    db::query!(sp, "INSERT INTO events (kind) VALUES ('inner_aborted')")
                        .insert()
                        .await?;
                    Err(anyhow::anyhow!("abort inner").into())
                })
                .await;
                assert!(inner.is_err());
                Ok(())
            })
            .await?;

            let kinds: Vec<String> = db::query!("SELECT kind FROM events ORDER BY id ASC")
                .select()
                .await?
                .iter()
                .map(|r| r.try_get::<String>("kind"))
                .collect::<laravel::Result<_>>()?;
            assert_eq!(kinds, vec!["a", "b", "outer"]);

            // Documented order-with-RETURNING pattern fails closed on batch-only transport
            let returning_res: laravel::Result<()> = db::transaction(async |tx| {
                let _id: i64 = db::query!(tx, "INSERT INTO events (kind) VALUES ('escaped') RETURNING id")
                    .select_one()
                    .await?
                    .expect("id row")
                    .try_get("id")?;
                Ok(())
            })
            .await;
            assert!(returning_res.is_err());
            let after_count: i64 = db::query!("SELECT COUNT(*) AS n FROM events")
                .select_one()
                .await?
                .expect("count row")
                .try_get("n")?;
            assert_eq!(after_count, 3);

            Ok(())
        })
        .await;

    sqlx_wasi::unregister_transport("d1-suite-test");
    result
}

#[tokio::test]
async fn wasi_memory_url_persists_state_across_leases_and_isolates_connections() -> laravel::Result<()> {
    let app = Application::configure()
        .replace_env(Env::default())
        .with_config(|config, _| {
            config.database.default = "primary".into();
            config
                .database
                .connections
                .insert("primary".into(), ConnectionConfig::new("wasi-sqlite::memory:"));
            config
                .database
                .connections
                .insert("secondary".into(), ConnectionConfig::new("wasi-sqlite::memory:"));
        })
        .create();

    app.scope(async || {
        // Schema creation and subsequent query run on separate direct leases, sharing state.
        db::query!("CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL)")
            .statement()
            .await?;
        db::query!("INSERT INTO items (name) VALUES ('persisted')")
            .insert()
            .await?;
        let name: String = db::query!("SELECT name FROM items")
            .select_one()
            .await?
            .expect("row")
            .try_get("name")?;
        assert_eq!(name, "persisted");

        // A second managed connection configured with the same URL stays isolated.
        let secondary = db::connection("secondary")?;
        let missing = secondary.query("SELECT name FROM items").select().await;
        assert!(missing.is_err(), "secondary in-memory URL connection must be isolated");

        // Dropping an uncommitted transaction rolls back cleanly for the next lease.
        {
            let mut tx = db::default_connection()?.begin().await?;
            db::query!(tx, "INSERT INTO items (name) VALUES ('abandoned')")
                .insert()
                .await?;
            drop(tx);
        }
        let count: i64 = db::query!("SELECT COUNT(*) AS n FROM items")
            .select_one()
            .await?
            .expect("count")
            .try_get("n")?;
        assert_eq!(count, 1);

        // Documented outside_transaction() audit pattern: rollback preserves outside writes,
        // and commit preserves both enclosing and outside writes.
        db::query!("CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)")
            .statement()
            .await?;
        db::query!("CREATE TABLE audits (id INTEGER PRIMARY KEY AUTOINCREMENT, action TEXT NOT NULL)")
            .statement()
            .await?;
        db::query!("INSERT INTO accounts (id, balance) VALUES (1, 100)")
            .insert()
            .await?;

        let rolled_back: laravel::Result<()> = db::transaction(async |tx| {
            let audit = db::default_connection()?.outside_transaction();
            audit
                .query("INSERT INTO audits (action) VALUES ('attempt_rollback')")
                .insert()
                .await?;
            db::query!(tx, "UPDATE accounts SET balance = balance - 10 WHERE id = 1")
                .update()
                .await?;
            Err(anyhow::anyhow!("rollback account update").into())
        })
        .await;
        assert!(rolled_back.is_err());

        let balance: i64 = db::query!("SELECT balance FROM accounts WHERE id = 1")
            .select_one()
            .await?
            .expect("account")
            .try_get("balance")?;
        assert_eq!(balance, 100);
        let audit_count: i64 = db::query!("SELECT COUNT(*) AS n FROM audits WHERE action = 'attempt_rollback'")
            .select_one()
            .await?
            .expect("audit count")
            .try_get("n")?;
        assert_eq!(audit_count, 1);

        db::transaction(async |tx| {
            let audit = db::default_connection()?.outside_transaction();
            audit
                .query("INSERT INTO audits (action) VALUES ('attempt_commit')")
                .insert()
                .await?;
            db::query!(tx, "UPDATE accounts SET balance = balance - 25 WHERE id = 1")
                .update()
                .await?;
            Ok(())
        })
        .await?;

        let balance_after: i64 = db::query!("SELECT balance FROM accounts WHERE id = 1")
            .select_one()
            .await?
            .expect("account")
            .try_get("balance")?;
        assert_eq!(balance_after, 75);
        let total_audits: i64 = db::query!("SELECT COUNT(*) AS n FROM audits")
            .select_one()
            .await?
            .expect("total audits")
            .try_get("n")?;
        assert_eq!(total_audits, 2);

        // Same-table auto-increment conflict with outside_transaction():
        // commit must reject overlapping changes rather than renumbering returned IDs.
        db::query!("CREATE TABLE parents (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL)")
            .statement()
            .await?;
        db::query!("CREATE TABLE children (id INTEGER PRIMARY KEY AUTOINCREMENT, parent_id INTEGER NOT NULL)")
            .statement()
            .await?;

        let conflict_res: laravel::Result<()> = db::transaction(async |tx| {
            let parent_id = db::query!(tx, "INSERT INTO parents (name) VALUES ('tx_parent')")
                .insert()
                .await?
                .last_insert_id()
                .expect("tx parent id");
            let outside = db::default_connection()?.outside_transaction();
            outside
                .query("INSERT INTO parents (name) VALUES ('outside_parent')")
                .insert()
                .await?;
            db::query!(tx, "INSERT INTO children (parent_id) VALUES ({parent_id})")
                .insert()
                .await?;
            Ok(())
        })
        .await;
        assert!(conflict_res.is_err());

        let parent_name: String = db::query!("SELECT name FROM parents")
            .select_one()
            .await?
            .expect("outside parent")
            .try_get("name")?;
        assert_eq!(parent_name, "outside_parent");
        let child_count: i64 = db::query!("SELECT COUNT(*) AS n FROM children")
            .select_one()
            .await?
            .expect("child count")
            .try_get("n")?;
        assert_eq!(child_count, 0);

        // Schema-qualified SQLite catalog lookup (main.sqlite_master) works for migrations.
        let catalog_hit: i64 =
            db::query!("SELECT COUNT(*) AS n FROM main.sqlite_master WHERE type = 'table' AND name = 'accounts'")
                .select_one()
                .await?
                .expect("catalog count")
                .try_get("n")?;
        assert_eq!(catalog_hit, 1);

        Ok(())
    })
    .await
}

#[tokio::test]
async fn wasi_memory_url_initialize_runs_once_per_shared_session() -> laravel::Result<()> {
    let app = Application::configure()
        .replace_env(Env::default())
        .with_config(|config, _| {
            config.database.default = "flags".into();
            config.database.connections.insert(
                "flags".into(),
                ConnectionConfig::new("wasi-sqlite::memory:")
                    .initialize("CREATE TABLE flags (enabled INTEGER NOT NULL)"),
            );
        })
        .create();

    app.scope(async || {
        // Two concurrent first leases share single-flight initialization and never race.
        let (r1, r2) = tokio::join!(
            db::query!("SELECT COUNT(*) AS n FROM flags").select_one(),
            db::query!("SELECT COUNT(*) AS n FROM flags").select_one(),
        );
        let init_a: i64 = r1?.expect("first count").try_get("n")?;
        let init_b: i64 = r2?.expect("second count").try_get("n")?;
        assert_eq!(init_a, 0);
        assert_eq!(init_b, 0);

        // Subsequent leases see the initialized table and do not re-run CREATE TABLE.
        db::query!("INSERT INTO flags (enabled) VALUES (1)").insert().await?;
        let first: i64 = db::query!("SELECT enabled FROM flags")
            .select_one()
            .await?
            .expect("row")
            .try_get("enabled")?;
        assert_eq!(first, 1);

        let second: i64 = db::query!("SELECT COUNT(*) AS n FROM flags")
            .select_one()
            .await?
            .expect("count")
            .try_get("n")?;
        assert_eq!(second, 1);

        Ok(())
    })
    .await
}

#[tokio::test]
async fn wasi_batch_only_schema_create_and_drop() -> laravel::Result<()> {
    let transport: Arc<dyn SqlTransport> = Arc::new(MemorySqlTransport::batch_only());
    let app = Application::configure()
        .replace_env(Env::default())
        .with_config(move |config, _| {
            config.database.default = "d1".into();
            config.database.connections.insert(
                "d1".into(),
                ConnectionConfig::wasi_transport("d1-schema", Arc::clone(&transport)),
            );
        })
        .create();

    app.scope(async || {
        let conn = db::default_connection()?;
        conn.schema().drop_if_exists("d1_widgets").await?;
        conn.schema()
            .create("d1_widgets", |table| {
                table.id();
                table.string("name");
            })
            .await?;
        db::table("d1_widgets").insert(values! { "name": "sprocket" }).await?;
        assert_eq!(db::table("d1_widgets").count().await?, 1);
        conn.schema().drop_if_exists("d1_widgets").await?;
        Ok(())
    })
    .await
}

/// Several statements in one query each take their own bindings, as on SQLite. A batch-only transport
/// runs them as one transaction, since it can't hold one open for them.
#[tokio::test]
async fn wasi_statements_in_one_query_take_their_own_bindings() -> laravel::Result<()> {
    for (name, transport) in [
        ("sets-interactive", MemorySqlTransport::new()),
        ("sets-batch-only", MemorySqlTransport::batch_only()),
    ] {
        let batch_only = !transport.supports_interactive_transactions();
        let transport: Arc<dyn SqlTransport> = Arc::new(transport);
        let app = Application::configure()
            .replace_env(Env::default())
            .with_config(move |config, _| {
                config.database.default = "sets".into();
                config.database.connections.insert(
                    "sets".into(),
                    ConnectionConfig::wasi_transport(name, Arc::clone(&transport)),
                );
            })
            .create();

        app.scope(async || {
            db::query!("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL UNIQUE)")
                .statement()
                .await?;
            let notes = async || db::table("notes").order_by("id").pluck::<String>("body").await;

            let sets = db::default_connection()?
                .query(
                    "INSERT INTO notes (id, body) VALUES (?, 'why?'), (?, ?); -- not a parameter: ?
                     INSERT INTO notes (id, body) VALUES (?, ?) /* nor ? */;
                     SELECT body AS \"body?\" FROM notes WHERE id > ? ORDER BY id; -- and no more",
                )
                .bind(1)
                .bind(2)
                .bind("second")
                .bind(3)
                .bind("third")
                .bind(1)
                .select_result_sets()
                .await?;
            assert_eq!(
                sets.iter().map(|set| set.result.rows_affected()).collect::<Vec<_>>(),
                [2, 1, 0]
            );
            let bodies: Vec<String> = sets[2]
                .rows
                .iter()
                .map(|row| row.try_get("body?"))
                .collect::<laravel::Result<_>>()?;
            assert_eq!(bodies, ["second", "third"]);

            let last = db::default_connection()?.query("SELECT ?; -- the last one");
            assert_eq!(last.bind(7).scalar::<i64>().await?, Some(7));
            let several = db::default_connection()?.query("SELECT ?; SELECT ?");
            let error = several.bind(7).bind(8).select().await.unwrap_err();
            assert!(error.to_string().contains("takes one statement"), "{error}");

            let error = db::default_connection()?
                .query("DELETE FROM notes WHERE id = ?; DELETE FROM notes WHERE id = ?")
                .bind(1)
                .select_result_sets()
                .await
                .unwrap_err();
            assert!(error.to_string().contains("not enough parameters"), "{error}");
            assert_eq!(notes().await?.len(), 3, "no statement runs without its bindings");

            for sql in ["DELETE FROM notes WHERE id = ?; DELETE FROM notes", "-- nothing"] {
                let error = db::default_connection()?
                    .query(sql)
                    .bind(1)
                    .bind(2)
                    .select_result_sets()
                    .await
                    .unwrap_err();
                assert!(error.to_string().contains("too many parameters"), "{error}");
            }
            for sql in [
                "DELETE FROM notes WHERE id = ?1; DELETE FROM notes WHERE id > ?1",
                "DELETE FROM notes WHERE body = :body; DELETE FROM notes WHERE id = ?",
            ] {
                let error = db::default_connection()?
                    .query(sql)
                    .bind(1)
                    .bind(2)
                    .select_result_sets()
                    .await
                    .unwrap_err();
                assert!(error.to_string().contains("numbers or names a parameter"), "{error}");
            }
            assert_eq!(notes().await?.len(), 3, "no binding is left out");

            let error = db::default_connection()?
                .query("DELETE FROM notes WHERE id = ?; INSERT INTO notes (body) VALUES (?)")
                .bind(1)
                .bind("third")
                .select_result_sets()
                .await
                .unwrap_err();
            assert!(is_unique_violation(&error), "{error}");
            assert_eq!(notes().await?.len(), if batch_only { 3 } else { 2 });

            for sql in [
                "PRAGMA foreign_keys = OFF; SELECT 1",
                "-- off\nPRAGMA foreign_keys = OFF",
                "PRAGMA foreign_keys(OFF)",
            ] {
                let switched = db::default_connection()?.query(sql).select_result_sets().await;
                assert_eq!(switched.is_err(), batch_only, "{sql}");
            }

            let changed = db::default_connection()?
                .query("INSERT INTO notes (id, body) VALUES (?, ?); UPDATE notes SET body = ? WHERE id = ?; -- done")
                .bind(4)
                .bind("fourth")
                .bind("last")
                .bind(4)
                .statement()
                .await?;
            assert_eq!(changed.rows_affected(), 1);
            assert_eq!(notes().await?.last().map(String::as_str), Some("last"));

            let error = db::default_connection()?
                .query("DELETE FROM notes WHERE id = ?; INSERT INTO notes (body) VALUES (?)")
                .bind(4)
                .bind("third")
                .statement()
                .await
                .unwrap_err();
            assert!(is_unique_violation(&error), "{error}");
            assert_eq!(notes().await?.contains(&"last".to_owned()), batch_only);

            Ok::<_, laravel::Error>(())
        })
        .await?;
    }

    Ok(())
}

/// A batch-only transport's transactions rely on its `batch`, and the default one runs the statements
/// one by one, which can't undo those before one that fails.
#[tokio::test]
async fn wasi_batch_only_transport_needs_a_batch_of_its_own() -> laravel::Result<()> {
    use sqlx_wasi::{SqlError, SqlQueryResult, SqlValue};

    #[derive(Debug)]
    struct OneByOne(MemorySqlTransport);

    #[async_trait::async_trait]
    impl SqlTransport for OneByOne {
        fn supports_interactive_transactions(&self) -> bool {
            false
        }

        async fn execute(&self, sql: &str, params: &[SqlValue]) -> Result<SqlQueryResult, SqlError> {
            self.0.execute(sql, params).await
        }
    }

    let transport: Arc<dyn SqlTransport> = Arc::new(OneByOne(MemorySqlTransport::batch_only()));
    let app = Application::configure()
        .replace_env(Env::default())
        .with_config(move |config, _| {
            config.database.default = "one-by-one".into();
            config.database.connections.insert(
                "one-by-one".into(),
                ConnectionConfig::wasi_transport("one-by-one", Arc::clone(&transport)),
            );
        })
        .create();

    app.scope(async || {
        db::query!("CREATE TABLE visits (id INTEGER PRIMARY KEY)")
            .statement()
            .await?;

        let error = db::transaction(async |_| {
            db::table("visits").insert(values! { "id": 1_i64 }).await?;
            db::table("visits").insert(values! { "id": 1_i64 }).await
        })
        .await
        .unwrap_err();

        assert!(error.to_string().contains("has to implement `batch`"), "{error}");
        assert_eq!(db::table("visits").count().await?, 0);
        Ok(())
    })
    .await
}

/// A batch-only transport, such as D1's, holds no connection that idling could lose, so the first
/// query after a pause must not pay for a ping.
#[tokio::test]
async fn wasi_idle_connection_is_pinged_only_when_it_holds_a_session() -> laravel::Result<()> {
    use std::sync::Mutex;
    use std::time::Duration;

    use sqlx_wasi::{SqlError, SqlQueryResult, SqlValue};

    #[derive(Debug)]
    struct Recorder {
        inner: MemorySqlTransport,
        executed: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl SqlTransport for Recorder {
        fn supports_interactive_transactions(&self) -> bool {
            self.inner.supports_interactive_transactions()
        }

        async fn execute(&self, sql: &str, params: &[SqlValue]) -> Result<SqlQueryResult, SqlError> {
            self.executed.lock().unwrap().push(sql.to_owned());
            self.inner.execute(sql, params).await
        }
    }

    for (inner, pings) in [(MemorySqlTransport::batch_only(), 0), (MemorySqlTransport::new(), 1)] {
        let recorder = Arc::new(Recorder {
            inner,
            executed: Mutex::default(),
        });
        let transport: Arc<dyn SqlTransport> = Arc::clone(&recorder) as _;
        let app = Application::configure()
            .replace_env(Env::default())
            .with_config(move |config, _| {
                config.database.default = "idle".into();
                config.database.connections.insert(
                    "idle".into(),
                    ConnectionConfig::wasi_transport("idle", Arc::clone(&transport)),
                );
            })
            .create();

        app.scope(async || {
            db::query!("CREATE TABLE visits (id INTEGER PRIMARY KEY)")
                .statement()
                .await?;
            recorder.executed.lock().unwrap().clear();

            tokio::time::sleep(Duration::from_millis(1_200)).await;
            assert_eq!(db::table("visits").count().await?, 0);

            let executed = recorder.executed.lock().unwrap().clone();
            assert_eq!(executed.len(), 1 + pings, "{executed:?}");
            Ok::<_, laravel::Error>(())
        })
        .await?;
    }

    Ok(())
}

#[cfg(feature = "database-sqlite")]
#[tokio::test]
async fn wasi_batch_only_rejects_dropping_referenced_parent_table_under_enforced_sqlite() -> laravel::Result<()> {
    use sqlx_wasi::{SqlError, SqlQueryResult, SqlRow, SqlStatement, SqlValue};

    #[derive(Debug)]
    struct EnforcingSqliteBatchTransport {
        conn: laravel::db::Connection,
    }

    impl EnforcingSqliteBatchTransport {
        async fn open() -> Self {
            let mut config = ConnectionConfig::new("sqlite::memory:").initialize("PRAGMA foreign_keys = ON");
            config.max_connections = 1;
            let conn = laravel::db::DatabaseManager::new(&laravel::config::database::Database::default(), "/tmp")
                .connect(config)
                .expect("open sqlite");
            // Warm up connection and verify foreign_keys = ON.
            let fk: Option<i64> = conn.query("PRAGMA foreign_keys").scalar().await.expect("check fk");
            assert_eq!(fk, Some(1));
            Self { conn }
        }

        async fn run_one(
            conn: &laravel::db::Connection,
            sql: &str,
            params: &[SqlValue],
        ) -> Result<SqlQueryResult, SqlError> {
            let mut q = conn.query(db::AssertSqlSafe(sql.to_owned()));
            for p in params {
                q = match p {
                    SqlValue::Null => q.bind(Option::<i64>::None),
                    SqlValue::Integer(i) => q.bind(*i),
                    SqlValue::Real(f) => q.bind(*f),
                    SqlValue::Text(s) => q.bind(s.clone()),
                    SqlValue::Blob(b) => q.bind(b.clone()),
                };
            }
            let rows = q.select().await.map_err(|e| SqlError::Query(e.to_string()))?;
            let columns: Vec<String> = rows
                .first()
                .map(|r| r.column_names().into_iter().map(str::to_owned).collect())
                .unwrap_or_default();
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                let mut values = Vec::with_capacity(columns.len());
                for i in 0..columns.len() {
                    let val = if let Ok(Some(v)) = row.try_get::<Option<i64>>(i) {
                        SqlValue::Integer(v)
                    } else if let Ok(Some(v)) = row.try_get::<Option<f64>>(i) {
                        SqlValue::Real(v)
                    } else if let Ok(Some(v)) = row.try_get::<Option<String>>(i) {
                        SqlValue::Text(v)
                    } else if let Ok(Some(v)) = row.try_get::<Option<Vec<u8>>>(i) {
                        SqlValue::Blob(v)
                    } else {
                        SqlValue::Null
                    };
                    values.push(val);
                }
                out.push(SqlRow { values });
            }
            Ok(SqlQueryResult {
                columns,
                rows: out,
                rows_affected: 0,
                last_insert_rowid: None,
            })
        }
    }

    #[async_trait::async_trait]
    impl SqlTransport for EnforcingSqliteBatchTransport {
        fn supports_interactive_transactions(&self) -> bool {
            false
        }

        async fn execute(&self, sql: &str, params: &[SqlValue]) -> Result<SqlQueryResult, SqlError> {
            Self::run_one(&self.conn, sql, params).await
        }

        async fn batch(&self, statements: &[SqlStatement]) -> Result<Vec<SqlQueryResult>, SqlError> {
            self.conn
                .query("BEGIN IMMEDIATE")
                .unprepared()
                .await
                .map_err(|e| SqlError::Query(e.to_string()))?;
            let mut results = Vec::with_capacity(statements.len());
            for stmt in statements {
                match Self::run_one(&self.conn, &stmt.sql, &stmt.params).await {
                    Ok(res) => results.push(res),
                    Err(err) => {
                        let _ = self.conn.query("ROLLBACK").unprepared().await;
                        return Err(err);
                    }
                }
            }
            self.conn
                .query("COMMIT")
                .unprepared()
                .await
                .map_err(|e| SqlError::Query(e.to_string()))?;
            Ok(results)
        }
    }

    let transport: Arc<dyn SqlTransport> = Arc::new(EnforcingSqliteBatchTransport::open().await);
    let app = Application::configure()
        .replace_env(Env::default())
        .with_config(move |config, _| {
            config.database.default = "d1_fk".into();
            config.database.connections.insert(
                "d1_fk".into(),
                ConnectionConfig::wasi_transport("d1-fk-enforced", Arc::clone(&transport)),
            );
        })
        .create();

    app.scope(async || {
        let conn = db::default_connection()?;
        conn.schema()
            .create("accounts", |table| {
                table.id();
                table.string("name");
            })
            .await?;
        conn.schema()
            .create("sqliteOrders", |table| {
                table.id();
                table
                    .integer("account_id")
                    .references("accounts")
                    .on_delete(laravel::db::schema::ReferentialAction::Cascade);
            })
            .await?;

        db::table("accounts")
            .insert(values! { "id": 1_i64, "name": "Acme" })
            .await?;
        db::table("sqliteOrders")
            .insert(values! { "id": 10_i64, "account_id": 1_i64 })
            .await?;

        // Dropping the referenced parent table must fail closed before DROP TABLE runs,
        // including when the referencing table name starts with `sqlite` (not `sqlite_`),
        // preserving both tables and preventing ON DELETE CASCADE from deleting child rows.
        let err = conn
            .schema()
            .drop("accounts")
            .await
            .expect_err("dropping referenced parent table on batch-only transport must fail");
        assert!(
            err.to_string().contains("cannot drop table `accounts`") && err.to_string().contains("sqliteOrders"),
            "unexpected error: {err}"
        );
        assert_eq!(db::table("accounts").count().await?, 1);
        assert_eq!(db::table("sqliteOrders").count().await?, 1);

        // Once the referencing child table is dropped, dropping the parent succeeds.
        conn.schema().drop("sqliteOrders").await?;
        conn.schema().drop("accounts").await?;

        // Dropping a unique column referenced by a self-referencing FK must also fail closed.
        conn.schema()
            .create("nodes", |table| {
                table.id();
                table.string("code").unique();
                table
                    .string("parent_code")
                    .nullable()
                    .references("nodes")
                    .column("code");
            })
            .await?;
        let self_ref_err = conn
            .schema()
            .alter("nodes", |table| {
                table.drop_column("code");
            })
            .await
            .expect_err("dropping a self-referenced column on batch-only transport must fail");
        assert!(
            self_ref_err.to_string().contains("cannot drop referenced column(s)")
                && self_ref_err.to_string().contains("nodes"),
            "unexpected error: {self_ref_err}"
        );
        conn.schema().drop("nodes").await?;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn wasi_batch_only_nested_savepoint_rollback_preserves_outer_transaction() -> laravel::Result<()> {
    let transport: Arc<dyn SqlTransport> = Arc::new(MemorySqlTransport::batch_only());
    let app = Application::configure()
        .replace_env(Env::default())
        .with_config(move |config, _| {
            config.database.default = "d1".into();
            config.database.connections.insert(
                "d1".into(),
                ConnectionConfig::wasi_transport("d1-savepoint", Arc::clone(&transport)),
            );
        })
        .create();

    app.scope(async || {
        db::query!("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
            .statement()
            .await?;

        db::transaction(async |tx| {
            db::query!(tx, "INSERT INTO items (id, name) VALUES (1, 'outer_before')")
                .insert()
                .await?;

            let inner: laravel::Result<()> = db::transaction(async |inner_tx| {
                db::query!(inner_tx, "INSERT INTO items (id, name) VALUES (2, 'inner_rolled_back')")
                    .insert()
                    .await?;
                Err(anyhow::anyhow!("abort inner savepoint").into())
            })
            .await;
            assert!(inner.is_err());

            db::query!(tx, "INSERT INTO items (id, name) VALUES (3, 'outer_after')")
                .insert()
                .await?;
            Ok(())
        })
        .await?;

        let names: Vec<String> = db::query!("SELECT name FROM items ORDER BY id")
            .select()
            .await?
            .into_iter()
            .map(|row| row.try_get("name"))
            .collect::<laravel::Result<_>>()?;
        assert_eq!(names, vec!["outer_before", "outer_after"]);

        // Toggling PRAGMA foreign_keys via statement() (execute path) must also be rejected on
        // batch-only transports, matching unprepared() (execute_simple path).
        let pragma_err = db::query!("PRAGMA foreign_keys = OFF")
            .statement()
            .await
            .expect_err("batch-only transport must reject PRAGMA foreign_keys = OFF via statement()");
        assert!(
            pragma_err.to_string().contains("PRAGMA foreign_keys"),
            "unexpected error: {pragma_err}"
        );
        Ok(())
    })
    .await
}
