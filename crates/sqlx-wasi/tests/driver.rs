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
