use std::sync::Arc;

use sqlx_core::connection::{ConnectOptions, Connection};
use sqlx_core::executor::Executor;
use sqlx_core::query::query;
use sqlx_core::row::Row;
use sqlx_wasi::{MemorySqlTransport, WasiConnectOptions, register_transport, unregister_transport};

#[tokio::test]
async fn crud_aggregates_joins_and_transactions() {
    let options = WasiConnectOptions::in_memory();
    let mut conn = options.connect().await.unwrap();

    conn.ping().await.unwrap();

    query(
        "CREATE TABLE users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            email TEXT NOT NULL UNIQUE,
            age INTEGER DEFAULT 0
        )",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    let res = query("INSERT INTO users (name, email, age) VALUES (?, ?, ?)")
        .bind("Alice")
        .bind("alice@example.com")
        .bind(30i64)
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(res.rows_affected(), 1);
    assert_eq!(res.last_insert_rowid(), 1);

    let row = query("INSERT INTO users (name, email, age) VALUES (?, ?, ?) RETURNING id, name")
        .bind("Bob")
        .bind("bob@example.com")
        .bind(25i64)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(row.try_get::<i64, _>("id").unwrap(), 2);
    assert_eq!(row.try_get::<String, _>("name").unwrap(), "Bob");

    // Duplicate unique email fails with UniqueViolation
    let dup = query("INSERT INTO users (name, email) VALUES (?, ?)")
        .bind("Alice 2")
        .bind("alice@example.com")
        .execute(&mut conn)
        .await
        .unwrap_err();
    assert!(dup.as_database_error().unwrap().is_unique_violation());

    // Transaction rollback + savepoint
    {
        let mut tx = conn.begin().await.unwrap();
        query("INSERT INTO users (name, email, age) VALUES (?, ?, ?)")
            .bind("Charlie")
            .bind("charlie@example.com")
            .bind(40i64)
            .execute(&mut *tx)
            .await
            .unwrap();
        {
            let mut sp = tx.begin().await.unwrap();
            query("DELETE FROM users WHERE name = ?")
                .bind("Alice")
                .execute(&mut *sp)
                .await
                .unwrap();
            sp.rollback().await.unwrap();
        }
        tx.commit().await.unwrap();
    }

    let count_row = query("SELECT COUNT(*) AS cnt, SUM(age) AS total FROM users")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(count_row.try_get::<i64, _>("cnt").unwrap(), 3);
    assert_eq!(count_row.try_get::<i64, _>("total").unwrap(), 95);

    // Rollback outer transaction
    {
        let mut tx = conn.begin().await.unwrap();
        query("DELETE FROM users").execute(&mut *tx).await.unwrap();
        tx.rollback().await.unwrap();
    }
    let after = query("SELECT COUNT(*) AS cnt FROM users")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(after.try_get::<i64, _>("cnt").unwrap(), 3);
}

#[tokio::test]
async fn url_registry_and_batch_only_transactions() {
    let transport = Arc::new(MemorySqlTransport::batch_only());
    register_transport("d1-test", transport);

    let options: WasiConnectOptions = "d1://d1-test".parse().unwrap();
    let mut conn = options.connect().await.unwrap();

    conn.execute("CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT NOT NULL)")
        .await
        .unwrap();

    let mut tx = conn.begin().await.unwrap();
    query("INSERT INTO kv (k, v) VALUES (?, ?)")
        .bind("a")
        .bind("1")
        .execute(&mut *tx)
        .await
        .unwrap();
    query("INSERT INTO kv (k, v) VALUES (?, ?)")
        .bind("b")
        .bind("2")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let rows = query("SELECT k, v FROM kv ORDER BY k ASC")
        .fetch_all(&mut conn)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].try_get::<String, _>("v").unwrap(), "1");
    assert_eq!(rows[1].try_get::<String, _>("v").unwrap(), "2");

    unregister_transport("d1-test");
}

#[tokio::test]
async fn batch_only_nested_rollback_and_fail_closed_guardrails() {
    let options = WasiConnectOptions::from_transport("batch", Arc::new(MemorySqlTransport::batch_only()));
    let mut conn = options.connect().await.unwrap();

    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, label TEXT NOT NULL UNIQUE)")
        .await
        .unwrap();

    // 1. Explicit nested savepoint rollback discards only the savepoint's writes
    {
        let mut tx = conn.begin().await.unwrap();
        query("INSERT INTO items (label) VALUES ('outer')")
            .execute(&mut *tx)
            .await
            .unwrap();
        {
            let mut sp = tx.begin().await.unwrap();
            query("INSERT INTO items (label) VALUES ('inner_explicit_rb')")
                .execute(&mut *sp)
                .await
                .unwrap();
            sp.rollback().await.unwrap();
        }
        // 2. Drop-triggered nested savepoint rollback also discards its writes
        {
            let mut sp = tx.begin().await.unwrap();
            query("INSERT INTO items (label) VALUES ('inner_drop_rb')")
                .execute(&mut *sp)
                .await
                .unwrap();
            // dropped without commit
        }
        tx.commit().await.unwrap();
    }

    let rows = query("SELECT label FROM items ORDER BY id ASC")
        .fetch_all(&mut conn)
        .await
        .unwrap();
    let labels: Vec<String> = rows.iter().map(|r| r.try_get::<String, _>("label").unwrap()).collect();
    assert_eq!(labels, vec!["outer"]);

    // 3. RETURNING inside a batch-only transaction fails closed without escaping rollback
    {
        let mut tx = conn.begin().await.unwrap();
        let err = query("INSERT INTO items (label) VALUES ('escaped') RETURNING id")
            .fetch_one(&mut *tx)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("RETURNING"), "unexpected err: {err}");
        tx.rollback().await.unwrap();
    }
    let count: i64 = query("SELECT COUNT(*) AS n FROM items")
        .fetch_one(&mut conn)
        .await
        .unwrap()
        .try_get("n")
        .unwrap();
    assert_eq!(count, 1);

    // 4. CTE read using scalar replace() inside a batch-only transaction is classified as a read
    {
        let mut tx = conn.begin().await.unwrap();
        let name: String =
            query("WITH normalized AS (SELECT replace('cat', 'c', 'b') AS name) SELECT name FROM normalized")
                .fetch_one(&mut *tx)
                .await
                .unwrap()
                .try_get("name")
                .unwrap();
        assert_eq!(name, "bat");
        tx.commit().await.unwrap();
    }

    // 5. Reading after buffered writes inside a batch-only transaction fails closed
    {
        let mut tx = conn.begin().await.unwrap();
        query("INSERT INTO items (label) VALUES ('buffered')")
            .execute(&mut *tx)
            .await
            .unwrap();
        let err = query("SELECT label FROM items").fetch_all(&mut *tx).await.unwrap_err();
        assert!(err.to_string().contains("uncommitted"), "unexpected err: {err}");
        tx.rollback().await.unwrap();
    }
}

#[tokio::test]
async fn dropped_interactive_transaction_rolls_back_immediately() {
    let options = WasiConnectOptions::in_memory();
    {
        let mut conn = options.connect().await.unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
            .await
            .unwrap();
        query("INSERT INTO t (id, name) VALUES (1, 'keep')")
            .execute(&mut conn)
            .await
            .unwrap();

        let mut tx = conn.begin().await.unwrap();
        query("INSERT INTO t (id, name) VALUES (2, 'discard')")
            .execute(&mut *tx)
            .await
            .unwrap();
        // Drop both tx and conn without committing or awaiting rollback.
    }

    let mut fresh = options.connect().await.unwrap();
    let rows = query("SELECT name FROM t ORDER BY id ASC")
        .fetch_all(&mut fresh)
        .await
        .unwrap();
    let names: Vec<String> = rows.iter().map(|r| r.try_get::<String, _>("name").unwrap()).collect();
    assert_eq!(names, vec!["keep"]);
}

#[tokio::test]
async fn memory_engine_atomicity_constraints_alter_and_like() {
    let options = WasiConnectOptions::in_memory();
    let mut conn = options.connect().await.unwrap();

    // Finding 6: multi-row INSERT is atomic on constraint failure
    conn.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL UNIQUE)")
        .await
        .unwrap();
    let err = query("INSERT INTO users (id, email) VALUES (1, 'a@x.com'), (2, 'a@x.com')")
        .execute(&mut conn)
        .await
        .unwrap_err();
    assert!(err.as_database_error().unwrap().is_unique_violation());
    let count: i64 = query("SELECT COUNT(*) AS n FROM users")
        .fetch_one(&mut conn)
        .await
        .unwrap()
        .try_get("n")
        .unwrap();
    assert_eq!(count, 0);

    // Finding 7: UPDATE checks NOT NULL, PRIMARY KEY, and UNIQUE constraints
    query("INSERT INTO users (id, email) VALUES (1, 'a@x.com'), (2, 'b@x.com')")
        .execute(&mut conn)
        .await
        .unwrap();
    let dup_update = query("UPDATE users SET email = 'a@x.com' WHERE id = 2")
        .execute(&mut conn)
        .await
        .unwrap_err();
    assert!(dup_update.as_database_error().unwrap().is_unique_violation());
    let null_update = query("UPDATE users SET email = NULL WHERE id = 2")
        .execute(&mut conn)
        .await
        .unwrap_err();
    assert!(null_update.to_string().contains("NOT NULL"));
    let pk_update = query("UPDATE users SET id = 1 WHERE id = 2")
        .execute(&mut conn)
        .await
        .unwrap_err();
    assert!(pk_update.as_database_error().unwrap().is_unique_violation());

    // Finding 8: DROP COLUMN shifts constraint positions cleanly
    conn.execute("CREATE TABLE widgets (extra TEXT, id INTEGER PRIMARY KEY, code TEXT UNIQUE)")
        .await
        .unwrap();
    conn.execute("ALTER TABLE widgets DROP COLUMN extra").await.unwrap();
    query("INSERT INTO widgets (id, code) VALUES (1, 'w1')")
        .execute(&mut conn)
        .await
        .unwrap();
    let dup_widget = query("INSERT INTO widgets (id, code) VALUES (2, 'w1')")
        .execute(&mut conn)
        .await
        .unwrap_err();
    assert!(dup_widget.as_database_error().unwrap().is_unique_violation());

    // Finding 9: RENAME TO refuses to overwrite an existing table
    let rename_err = conn.execute("ALTER TABLE widgets RENAME TO users").await.unwrap_err();
    assert!(rename_err.to_string().contains("already another table"));
    let user_count: i64 = query("SELECT COUNT(*) AS n FROM users")
        .fetch_one(&mut conn)
        .await
        .unwrap()
        .try_get("n")
        .unwrap();
    assert_eq!(user_count, 2);

    // Finding 10: LIKE handles literal '%' in text
    let matched: i64 = query("SELECT ('a%bc' LIKE 'a%c') AS ok")
        .fetch_one(&mut conn)
        .await
        .unwrap()
        .try_get("ok")
        .unwrap();
    assert_eq!(matched, 1);
}
