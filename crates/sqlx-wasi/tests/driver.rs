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

#[tokio::test]
async fn commit_conflict_detection_preserves_ids_and_rejects_overlaps() {
    let shared = Arc::new(MemorySqlTransport::new());
    let opts = WasiConnectOptions::from_transport("conflict-test", shared);

    let mut setup = opts.connect().await.unwrap();
    setup
        .execute("CREATE TABLE parents (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL)")
        .await
        .unwrap();
    setup
        .execute("CREATE TABLE children (id INTEGER PRIMARY KEY AUTOINCREMENT, parent_id INTEGER NOT NULL, label TEXT NOT NULL)")
        .await
        .unwrap();

    // Case 1: tx inserts parent (ID 1), outside inserts parent (ID 1), tx inserts child(parent_id=1).
    // Commit must fail with conflict rather than replaying parent as ID 2 while child points to outside parent 1.
    let mut tx_conn = opts.connect().await.unwrap();
    let mut outside = opts.connect().await.unwrap();

    let mut tx = tx_conn.begin().await.unwrap();
    let parent_id = query("INSERT INTO parents (name) VALUES ('tx_parent')")
        .execute(&mut *tx)
        .await
        .unwrap()
        .last_insert_rowid();
    assert_eq!(parent_id, 1);

    let outside_id = query("INSERT INTO parents (name) VALUES ('outside_parent')")
        .execute(&mut outside)
        .await
        .unwrap()
        .last_insert_rowid();
    assert_eq!(outside_id, 1);

    query("INSERT INTO children (parent_id, label) VALUES (?, 'tx_child')")
        .bind(parent_id)
        .execute(&mut *tx)
        .await
        .unwrap();

    let commit_err = tx.commit().await.unwrap_err();
    assert!(
        commit_err.to_string().contains("conflict"),
        "expected write conflict error, got: {commit_err}"
    );

    // Outside parent remains intact and orphan child was NOT committed.
    let parent_names: Vec<String> = query("SELECT name FROM parents ORDER BY id")
        .fetch_all(&mut outside)
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.try_get::<String, _>("name").unwrap())
        .collect();
    assert_eq!(parent_names, vec!["outside_parent"]);

    let child_count: i64 = query("SELECT COUNT(*) AS n FROM children")
        .fetch_one(&mut outside)
        .await
        .unwrap()
        .try_get("n")
        .unwrap();
    assert_eq!(child_count, 0);

    // Case 2: outside insert matching an earlier transactional delete must conflict on commit.
    let mut tx = tx_conn.begin().await.unwrap();
    query("DELETE FROM parents").execute(&mut *tx).await.unwrap();
    query("INSERT INTO parents (name) VALUES ('concurrent_insert')")
        .execute(&mut outside)
        .await
        .unwrap();
    let delete_conflict = tx.commit().await.unwrap_err();
    assert!(
        delete_conflict.to_string().contains("conflict"),
        "expected delete overlap conflict, got: {delete_conflict}"
    );
    let remaining: i64 = query("SELECT COUNT(*) AS n FROM parents")
        .fetch_one(&mut outside)
        .await
        .unwrap()
        .try_get("n")
        .unwrap();
    assert_eq!(remaining, 2);
}

#[tokio::test]
async fn commented_transaction_controls_and_standalone_savepoints() {
    let shared = Arc::new(MemorySqlTransport::new());
    let opts = WasiConnectOptions::from_transport("tx-comments-sp", shared);

    let mut conn1 = opts.connect().await.unwrap();
    let mut conn2 = opts.connect().await.unwrap();
    conn1
        .execute("CREATE TABLE logs (id INTEGER PRIMARY KEY AUTOINCREMENT, msg TEXT NOT NULL)")
        .await
        .unwrap();

    // Commented BEGIN + plain ROLLBACK discards writes.
    conn1.execute("/* account update */ BEGIN").await.unwrap();
    query("INSERT INTO logs (msg) VALUES ('commented_rollback')")
        .execute(&mut conn1)
        .await
        .unwrap();
    conn1.execute("ROLLBACK").await.unwrap();
    let n: i64 = query("SELECT COUNT(*) AS n FROM logs")
        .fetch_one(&mut conn2)
        .await
        .unwrap()
        .try_get("n")
        .unwrap();
    assert_eq!(n, 0);

    // Commented BEGIN + commented SAVEPOINT + commented ROLLBACK TO + commented COMMIT.
    conn1.execute("-- start tx\nBEGIN").await.unwrap();
    query("INSERT INTO logs (msg) VALUES ('kept')")
        .execute(&mut conn1)
        .await
        .unwrap();
    conn1.execute("/* sp */ SAVEPOINT s1").await.unwrap();
    query("INSERT INTO logs (msg) VALUES ('undone')")
        .execute(&mut conn1)
        .await
        .unwrap();
    conn1.execute("-- undo\nROLLBACK TO SAVEPOINT s1").await.unwrap();
    conn1.execute("/* done */ COMMIT").await.unwrap();
    let msgs: Vec<String> = query("SELECT msg FROM logs ORDER BY id")
        .fetch_all(&mut conn2)
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.try_get::<String, _>("msg").unwrap())
        .collect();
    assert_eq!(msgs, vec!["kept"]);

    // Standalone SAVEPOINT without BEGIN: isolated from conn2, supports ROLLBACK TO, ROLLBACK, and RELEASE.
    conn1.execute("SAVEPOINT draft").await.unwrap();
    query("INSERT INTO logs (msg) VALUES ('draft_a')")
        .execute(&mut conn1)
        .await
        .unwrap();
    // Second connection must not see uncommitted standalone savepoint writes.
    let visible_before: i64 = query("SELECT COUNT(*) AS n FROM logs")
        .fetch_one(&mut conn2)
        .await
        .unwrap()
        .try_get("n")
        .unwrap();
    assert_eq!(visible_before, 1);

    // ROLLBACK TO draft restores state prior to draft_a.
    conn1.execute("ROLLBACK TO draft").await.unwrap();
    let in_tx_after_rt: i64 = query("SELECT COUNT(*) AS n FROM logs")
        .fetch_one(&mut conn1)
        .await
        .unwrap()
        .try_get("n")
        .unwrap();
    assert_eq!(in_tx_after_rt, 1);

    // Insert again then plain ROLLBACK discards the standalone savepoint transaction.
    query("INSERT INTO logs (msg) VALUES ('draft_b')")
        .execute(&mut conn1)
        .await
        .unwrap();
    conn1.execute("ROLLBACK").await.unwrap();
    let after_rollback: i64 = query("SELECT COUNT(*) AS n FROM logs")
        .fetch_one(&mut conn2)
        .await
        .unwrap()
        .try_get("n")
        .unwrap();
    assert_eq!(after_rollback, 1);

    // Standalone SAVEPOINT + RELEASE publishes writes to conn2.
    conn1.execute("SAVEPOINT publish_sp").await.unwrap();
    query("INSERT INTO logs (msg) VALUES ('published')")
        .execute(&mut conn1)
        .await
        .unwrap();
    let before_release: i64 = query("SELECT COUNT(*) AS n FROM logs")
        .fetch_one(&mut conn2)
        .await
        .unwrap()
        .try_get("n")
        .unwrap();
    assert_eq!(before_release, 1);
    conn1.execute("RELEASE publish_sp").await.unwrap();
    let after_release: Vec<String> = query("SELECT msg FROM logs ORDER BY id")
        .fetch_all(&mut conn2)
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.try_get::<String, _>("msg").unwrap())
        .collect();
    assert_eq!(after_release, vec!["kept", "published"]);
}

#[tokio::test]
async fn cte_alias_validation_catalog_nullable_pk_bulk_and_fork_slot() {
    let base: Arc<dyn sqlx_wasi::SqlTransport> = Arc::new(MemorySqlTransport::new());
    let mut conn = WasiConnectOptions::from_transport("engine-checks", Arc::clone(&base))
        .connect()
        .await
        .unwrap();

    // CTE alias count mismatch (surplus and missing) must return SQL errors, never panic.
    let surplus = query("WITH t(a, b) AS (SELECT 1) SELECT a, b FROM t")
        .fetch_all(&mut conn)
        .await
        .unwrap_err();
    assert!(surplus.to_string().contains("columns"));

    let missing = query("WITH t(a) AS (SELECT 1, 2) SELECT a FROM t")
        .fetch_all(&mut conn)
        .await
        .unwrap_err();
    assert!(missing.to_string().contains("columns"));

    // Schema-qualified SQLite catalog (main.sqlite_master) and unsupported schema rejection.
    conn.execute("CREATE TABLE main.migrations (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        .await
        .unwrap();
    let tbl: String = query("SELECT name FROM main.sqlite_master WHERE type = 'table' AND name = 'migrations'")
        .fetch_one(&mut conn)
        .await
        .unwrap()
        .try_get("name")
        .unwrap();
    assert_eq!(tbl, "migrations");

    let bad_schema = query("SELECT name FROM bogus.sqlite_master")
        .fetch_all(&mut conn)
        .await
        .unwrap_err();
    assert!(bad_schema.to_string().contains("unknown database"));

    // Nullable non-integer PRIMARY KEY allows updating non-key columns.
    conn.execute("CREATE TABLE notes (code TEXT PRIMARY KEY, body TEXT NOT NULL)")
        .await
        .unwrap();
    query("INSERT INTO notes (code, body) VALUES (NULL, 'initial')")
        .execute(&mut conn)
        .await
        .unwrap();
    query("UPDATE notes SET body = 'updated' WHERE body = 'initial'")
        .execute(&mut conn)
        .await
        .unwrap();
    let body: String = query("SELECT body FROM notes")
        .fetch_one(&mut conn)
        .await
        .unwrap()
        .try_get("body")
        .unwrap();
    assert_eq!(body, "updated");

    // Bulk insert + bulk update (exercises undo-log insert and O(N) update constraint validation).
    conn.execute("CREATE TABLE bulk_items (id INTEGER PRIMARY KEY, code TEXT UNIQUE NOT NULL, hits INTEGER NOT NULL)")
        .await
        .unwrap();
    for i in 1..=200i64 {
        query("INSERT INTO bulk_items (id, code, hits) VALUES (?, ?, 0)")
            .bind(i)
            .bind(format!("code-{i}"))
            .execute(&mut conn)
            .await
            .unwrap();
    }
    query("UPDATE bulk_items SET hits = hits + 1")
        .execute(&mut conn)
        .await
        .unwrap();
    let sum: i64 = query("SELECT SUM(hits) AS total FROM bulk_items")
        .fetch_one(&mut conn)
        .await
        .unwrap()
        .try_get("total")
        .unwrap();
    assert_eq!(sum, 200);

    let dup_update = query("UPDATE bulk_items SET code = 'code-1' WHERE id = 2")
        .execute(&mut conn)
        .await
        .unwrap_err();
    assert!(dup_update.as_database_error().unwrap().is_unique_violation());

    // fork_slot creates a genuinely isolated empty database.
    let slot = sqlx_wasi::SqlTransport::fork_slot(base.as_ref(), "engine-checks_1")
        .expect("memory transport supports fork_slot");
    let mut slot_conn = WasiConnectOptions::from_transport("engine-checks_1", slot)
        .connect()
        .await
        .unwrap();
    let slot_tables: i64 = query("SELECT COUNT(*) AS n FROM main.sqlite_master WHERE type = 'table'")
        .fetch_one(&mut slot_conn)
        .await
        .unwrap()
        .try_get("n")
        .unwrap();
    assert_eq!(slot_tables, 0);
}

#[tokio::test]
async fn batch_only_nested_commit_remains_reversible_by_outer_rollback() {
    let transport = Arc::new(MemorySqlTransport::batch_only());
    let mut conn = WasiConnectOptions::from_transport("batch-nested-commit", transport)
        .connect()
        .await
        .unwrap();
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL)")
        .await
        .unwrap();

    // Inner commit keeps writes in parent buffer; outer rollback discards both.
    let mut outer = conn.begin().await.unwrap();
    query("INSERT INTO items (name) VALUES ('outer_aborted')")
        .execute(&mut *outer)
        .await
        .unwrap();
    {
        let mut inner = outer.begin().await.unwrap();
        query("INSERT INTO items (name) VALUES ('inner_committed_then_outer_aborted')")
            .execute(&mut *inner)
            .await
            .unwrap();
        inner.commit().await.unwrap();
    }
    outer.rollback().await.unwrap();

    let count: i64 = query("SELECT COUNT(*) AS n FROM items")
        .fetch_one(&mut conn)
        .await
        .unwrap()
        .try_get("n")
        .unwrap();
    assert_eq!(count, 0);

    // Inner commit + outer commit persists both rows.
    let mut outer = conn.begin().await.unwrap();
    query("INSERT INTO items (name) VALUES ('outer_ok')")
        .execute(&mut *outer)
        .await
        .unwrap();
    {
        let mut inner = outer.begin().await.unwrap();
        query("INSERT INTO items (name) VALUES ('inner_ok')")
            .execute(&mut *inner)
            .await
            .unwrap();
        inner.commit().await.unwrap();
    }
    outer.commit().await.unwrap();

    let names: Vec<String> = query("SELECT name FROM items ORDER BY id")
        .fetch_all(&mut conn)
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.try_get::<String, _>("name").unwrap())
        .collect();
    assert_eq!(names, vec!["outer_ok", "inner_ok"]);
}

#[tokio::test]
async fn temp_schema_rejection_cte_isolation_and_returning_atomicity() {
    let shared = Arc::new(MemorySqlTransport::new());
    let opts = WasiConnectOptions::from_transport("schema-returning-test", shared);
    let mut conn1 = opts.connect().await.unwrap();
    let mut conn2 = opts.connect().await.unwrap();

    conn1
        .execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        .await
        .unwrap();
    conn1
        .execute("CREATE TABLE audit (id INTEGER PRIMARY KEY AUTOINCREMENT, note TEXT NOT NULL)")
        .await
        .unwrap();
    query("INSERT INTO items (id, name) VALUES (1, 'keep')")
        .execute(&mut conn1)
        .await
        .unwrap();

    // DROP TABLE IF EXISTS temp.items must be rejected and leave main.items intact.
    let temp_err = conn1.execute("DROP TABLE IF EXISTS temp.items").await.unwrap_err();
    assert!(temp_err.to_string().contains("unknown database"));
    let remaining: i64 = query("SELECT COUNT(*) AS n FROM main.items")
        .fetch_one(&mut conn1)
        .await
        .unwrap()
        .try_get("n")
        .unwrap();
    assert_eq!(remaining, 1);

    // CTE must not shadow schema-qualified main.items.
    let main_name: String = query("WITH items AS (SELECT 99 AS id, 'shadow' AS name) SELECT name FROM main.items")
        .fetch_one(&mut conn1)
        .await
        .unwrap()
        .try_get("name")
        .unwrap();
    assert_eq!(main_name, "keep");

    // Failed INSERT / UPDATE / DELETE RETURNING inside a tx must not publish partial changes on commit.
    let mut tx = conn1.begin().await.unwrap();
    assert!(
        query("INSERT INTO items (id, name) VALUES (2, 'bad') RETURNING missing_col")
            .fetch_all(&mut *tx)
            .await
            .is_err()
    );
    assert!(
        query("UPDATE items SET name = 'corrupted' WHERE id = 1 RETURNING missing_col")
            .fetch_all(&mut *tx)
            .await
            .is_err()
    );
    assert!(
        query("DELETE FROM items WHERE id = 1 RETURNING missing_col")
            .fetch_all(&mut *tx)
            .await
            .is_err()
    );
    // Disjoint outside write bumps committed version before tx commits.
    query("INSERT INTO audit (note) VALUES ('outside')")
        .execute(&mut conn2)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let rows: Vec<(i64, String)> = query("SELECT id, name FROM items ORDER BY id")
        .fetch_all(&mut conn2)
        .await
        .unwrap()
        .into_iter()
        .map(|r| (r.try_get("id").unwrap(), r.try_get("name").unwrap()))
        .collect();
    assert_eq!(rows, vec![(1, "keep".to_owned())]);
}

#[tokio::test]
async fn write_skew_index_drop_conflict_readonly_meta_and_float_bits() {
    let shared = Arc::new(MemorySqlTransport::new());
    let opts = WasiConnectOptions::from_transport("merge-integrity-test", shared);
    let mut conn_a = opts.connect().await.unwrap();
    let mut conn_b = opts.connect().await.unwrap();

    // 1. Write skew prevention across two tables.
    conn_a
        .execute("CREATE TABLE primary_shift (id INTEGER PRIMARY KEY, active INTEGER NOT NULL)")
        .await
        .unwrap();
    conn_a
        .execute("CREATE TABLE backup_shift (id INTEGER PRIMARY KEY, active INTEGER NOT NULL)")
        .await
        .unwrap();
    query("INSERT INTO primary_shift (id, active) VALUES (1, 1)")
        .execute(&mut conn_a)
        .await
        .unwrap();
    query("INSERT INTO backup_shift (id, active) VALUES (1, 1)")
        .execute(&mut conn_a)
        .await
        .unwrap();

    let mut tx_a = conn_a.begin().await.unwrap();
    let mut tx_b = conn_b.begin().await.unwrap();
    query("UPDATE primary_shift SET active = 0 WHERE EXISTS (SELECT 1 FROM backup_shift WHERE active = 1)")
        .execute(&mut *tx_a)
        .await
        .unwrap();
    query("UPDATE backup_shift SET active = 0 WHERE EXISTS (SELECT 1 FROM primary_shift WHERE active = 1)")
        .execute(&mut *tx_b)
        .await
        .unwrap();
    tx_a.commit().await.unwrap();
    let skew_err = tx_b.commit().await.unwrap_err();
    assert!(
        skew_err.to_string().contains("conflict"),
        "expected write skew conflict, got: {skew_err}"
    );
    let active_total: i64 = query(
        "SELECT (SELECT active FROM primary_shift WHERE id = 1) + (SELECT active FROM backup_shift WHERE id = 1) AS n",
    )
    .fetch_one(&mut conn_a)
    .await
    .unwrap()
    .try_get("n")
    .unwrap();
    assert_eq!(active_total, 1);

    // 2. Table drop vs concurrent non-unique CREATE INDEX conflicts (no orphaned index).
    conn_a
        .execute("CREATE TABLE widgets (id INTEGER PRIMARY KEY, code TEXT NOT NULL)")
        .await
        .unwrap();
    let mut drop_tx = conn_a.begin().await.unwrap();
    query("DROP TABLE widgets").execute(&mut *drop_tx).await.unwrap();
    conn_b
        .execute("CREATE INDEX widgets_code ON widgets(code)")
        .await
        .unwrap();
    let idx_conflict = drop_tx.commit().await.unwrap_err();
    assert!(
        idx_conflict.to_string().contains("conflict"),
        "expected drop/index conflict, got: {idx_conflict}"
    );

    // 3. Read-only commit does not reset another session's last_insert_rowid().
    conn_a
        .execute("CREATE TABLE seq_log (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT NOT NULL)")
        .await
        .unwrap();
    query("INSERT INTO seq_log (v) VALUES ('one')")
        .execute(&mut conn_b)
        .await
        .unwrap();
    let ro_tx = conn_a.begin().await.unwrap();
    query("INSERT INTO seq_log (v) VALUES ('two')")
        .execute(&mut conn_b)
        .await
        .unwrap();
    ro_tx.commit().await.unwrap();
    let last_id: i64 = query("SELECT last_insert_rowid() AS id")
        .fetch_one(&mut conn_b)
        .await
        .unwrap()
        .try_get("id")
        .unwrap();
    assert_eq!(last_id, 2);

    // 4. Bit-exact float snapshot comparison: NaN causes no false conflict; -0.0 update is preserved.
    conn_a
        .execute("CREATE TABLE measurements (id INTEGER PRIMARY KEY, val REAL)")
        .await
        .unwrap();
    conn_a
        .execute("CREATE TABLE zeros (id INTEGER PRIMARY KEY, val REAL)")
        .await
        .unwrap();
    conn_a
        .execute("CREATE TABLE side_audit (id INTEGER PRIMARY KEY AUTOINCREMENT, tag TEXT)")
        .await
        .unwrap();
    query("INSERT INTO measurements (id, val) VALUES (1, ?)")
        .bind(f64::NAN)
        .execute(&mut conn_a)
        .await
        .unwrap();
    query("INSERT INTO zeros (id, val) VALUES (1, ?)")
        .bind(0.0_f64)
        .execute(&mut conn_a)
        .await
        .unwrap();

    // Unchanged NaN + disjoint outside write must NOT conflict on read-only commit.
    let mut ro = conn_a.begin().await.unwrap();
    let _: i64 = query("SELECT COUNT(*) AS n FROM measurements")
        .fetch_one(&mut *ro)
        .await
        .unwrap()
        .try_get("n")
        .unwrap();
    query("INSERT INTO side_audit (tag) VALUES ('nan_check')")
        .execute(&mut conn_b)
        .await
        .unwrap();
    ro.commit().await.unwrap();

    // Changing 0.0 -> -0.0 + disjoint outside write must preserve the negative zero bit pattern.
    let mut ztx = conn_a.begin().await.unwrap();
    query("UPDATE zeros SET val = ? WHERE id = 1")
        .bind(-0.0_f64)
        .execute(&mut *ztx)
        .await
        .unwrap();
    query("INSERT INTO side_audit (tag) VALUES ('zero_check')")
        .execute(&mut conn_b)
        .await
        .unwrap();
    ztx.commit().await.unwrap();

    let stored_zero: f64 = query("SELECT val FROM zeros WHERE id = 1")
        .fetch_one(&mut conn_b)
        .await
        .unwrap()
        .try_get("val")
        .unwrap();
    assert_eq!(stored_zero.to_bits(), (-0.0_f64).to_bits());

    // 5. INSERT ... RETURNING last_insert_rowid() returns each inserted row's ID (single and multi-row),
    //    and a failed projection preserves the previous last_insert_rowid().
    let mut fresh = opts.connect().await.unwrap();
    fresh
        .execute("CREATE TABLE ret_ids (id INTEGER PRIMARY KEY)")
        .await
        .unwrap();
    let single_id: i64 = query("INSERT INTO ret_ids (id) VALUES (42) RETURNING last_insert_rowid() AS rid")
        .fetch_one(&mut fresh)
        .await
        .unwrap()
        .try_get("rid")
        .unwrap();
    assert_eq!(single_id, 42);

    let multi_ids: Vec<i64> = query("INSERT INTO ret_ids (id) VALUES (50), (60) RETURNING last_insert_rowid() AS rid")
        .fetch_all(&mut fresh)
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.try_get::<i64, _>("rid").unwrap())
        .collect();
    assert_eq!(multi_ids, vec![50, 60]);

    assert!(
        query("INSERT INTO ret_ids (id) VALUES (70) RETURNING missing_col")
            .fetch_all(&mut fresh)
            .await
            .is_err()
    );
    let after_fail_id: i64 = query("SELECT last_insert_rowid() AS rid")
        .fetch_one(&mut fresh)
        .await
        .unwrap()
        .try_get("rid")
        .unwrap();
    assert_eq!(after_fail_id, 60);

    // 6. ON CONFLICT DO UPDATE must NOT advance last_insert_rowid() on update-only rows,
    //    and mixed insert + conflict-update statements advance it only on newly inserted rows.
    fresh
        .execute("CREATE TABLE upsert_ids (id INTEGER PRIMARY KEY, label TEXT NOT NULL)")
        .await
        .unwrap();
    query("INSERT INTO upsert_ids (id, label) VALUES (42, 'a'), (60, 'b')")
        .execute(&mut fresh)
        .await
        .unwrap();

    let update_only_rid: i64 = query(
        "INSERT INTO upsert_ids (id, label) VALUES (42, 'a2') \
         ON CONFLICT(id) DO UPDATE SET label = excluded.label \
         RETURNING last_insert_rowid() AS rid",
    )
    .fetch_one(&mut fresh)
    .await
    .unwrap()
    .try_get("rid")
    .unwrap();
    assert_eq!(update_only_rid, 60);

    let after_upsert_rid: i64 = query("SELECT last_insert_rowid() AS rid")
        .fetch_one(&mut fresh)
        .await
        .unwrap()
        .try_get("rid")
        .unwrap();
    assert_eq!(after_upsert_rid, 60);

    let mixed_rids: Vec<i64> = query(
        "INSERT INTO upsert_ids (id, label) VALUES (42, 'a3'), (80, 'c'), (60, 'b2') \
         ON CONFLICT(id) DO UPDATE SET label = excluded.label \
         RETURNING last_insert_rowid() AS rid",
    )
    .fetch_all(&mut fresh)
    .await
    .unwrap()
    .into_iter()
    .map(|r| r.try_get::<i64, _>("rid").unwrap())
    .collect();
    assert_eq!(mixed_rids, vec![60, 80, 80]);

    // 7. PRAGMA foreign_keys = OFF is a no-op inside active transactions and standalone savepoints.
    let fk_before: i64 = query("PRAGMA foreign_keys")
        .fetch_one(&mut fresh)
        .await
        .unwrap()
        .try_get("foreign_keys")
        .unwrap();
    assert_eq!(fk_before, 1);

    fresh.execute("BEGIN").await.unwrap();
    fresh.execute("PRAGMA foreign_keys = OFF").await.unwrap();
    fresh.execute("ROLLBACK").await.unwrap();
    let fk_after_tx: i64 = query("PRAGMA foreign_keys")
        .fetch_one(&mut fresh)
        .await
        .unwrap()
        .try_get("foreign_keys")
        .unwrap();
    assert_eq!(fk_after_tx, 1);

    fresh.execute("SAVEPOINT sp_fk").await.unwrap();
    fresh.execute("PRAGMA foreign_keys = OFF").await.unwrap();
    fresh.execute("RELEASE sp_fk").await.unwrap();
    let fk_after_sp: i64 = query("PRAGMA foreign_keys")
        .fetch_one(&mut fresh)
        .await
        .unwrap()
        .try_get("foreign_keys")
        .unwrap();
    assert_eq!(fk_after_sp, 1);

    // Outside a transaction, PRAGMA foreign_keys = OFF takes effect normally.
    fresh.execute("PRAGMA foreign_keys = OFF").await.unwrap();
    let fk_off: i64 = query("PRAGMA foreign_keys")
        .fetch_one(&mut fresh)
        .await
        .unwrap()
        .try_get("foreign_keys")
        .unwrap();
    assert_eq!(fk_off, 0);
}
