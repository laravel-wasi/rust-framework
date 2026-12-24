use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, OnceLock, RwLock};

use async_trait::async_trait;

/// A dynamically typed SQL parameter or column value exchanged across [`SqlTransport`].
///
/// Mirrors the five SQLite storage classes (`NULL`, `INTEGER`, `REAL`, `TEXT`, `BLOB`) and
/// matches `laravel-wasi-platform::SqlValue` 1:1.
#[derive(Clone, Debug, PartialEq)]
pub enum SqlValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

/// One row returned by a SQL query.
#[derive(Clone, Debug, PartialEq)]
pub struct SqlRow {
    pub values: Vec<SqlValue>,
}

/// The result of executing a single SQL statement.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SqlQueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<SqlRow>,
    pub rows_affected: u64,
    pub last_insert_rowid: Option<i64>,
}

/// One parameterized statement in a [`SqlTransport::batch`] call.
#[derive(Clone, Debug, PartialEq)]
pub struct SqlStatement {
    pub sql: String,
    pub params: Vec<SqlValue>,
}

/// Errors returned by a [`SqlTransport`] implementation.
#[derive(Debug, Clone, thiserror::Error)]
pub enum SqlError {
    #[error("no such database: {0}")]
    NoSuchDatabase(String),
    #[error("database access denied: {0}")]
    AccessDenied(String),
    #[error("sql query error: {0}")]
    Query(String),
    #[error("unsupported sql operation: {0}")]
    Unsupported(String),
    #[error("sql transport I/O error: {0}")]
    Io(String),
}

/// The async SQL transport boundary that [`crate::WasiDb`] executes SQLite-dialect SQL against.
///
/// Implementations include:
/// - [`crate::MemorySqlTransport`] for pure-Rust in-memory execution on native, WASI, and Workers.
/// - Host SQLite / Spin SQLite / Cloudflare D1 adapters (wired in C3).
#[async_trait]
pub trait SqlTransport: Send + Sync + fmt::Debug {
    /// Execute a single SQL statement with positional `?` parameters.
    async fn execute(&self, statement: &str, params: &[SqlValue]) -> Result<SqlQueryResult, SqlError>;

    /// Execute a batch of statements atomically where supported.
    ///
    /// By default, the statements run one by one, and those before one that fails take effect. A
    /// transport without [interactive transactions](Self::supports_interactive_transactions) relies on
    /// this method for its transactions. So it has to override it, to run all of the statements or none.
    async fn batch(&self, statements: &[SqlStatement]) -> Result<Vec<SqlQueryResult>, SqlError> {
        if !self.supports_interactive_transactions() {
            return Err(SqlError::Unsupported(
                "a transport without interactive transactions has to implement `batch`, so that all of its \
                 statements take effect or none do"
                    .into(),
            ));
        }
        let mut results = Vec::with_capacity(statements.len());
        for stmt in statements {
            results.push(self.execute(&stmt.sql, &stmt.params).await?);
        }
        Ok(results)
    }

    /// Whether this transport supports interactive `BEGIN` / `COMMIT` / `ROLLBACK` / `SAVEPOINT`
    /// statements across separate `execute` calls.
    ///
    /// Transports that only support atomic transactions via [`Self::batch`] (such as Cloudflare D1)
    /// return `false`, causing [`crate::WasiTransactionManager`] to buffer statements until commit.
    fn supports_interactive_transactions(&self) -> bool {
        true
    }

    /// Whether this transport is currently in autocommit mode (not inside an active transaction).
    ///
    /// Returns `None` if the transport cannot inspect backend transaction state directly.
    fn is_autocommit(&self) -> Option<bool> {
        None
    }

    /// Synchronously apply a rollback statement (e.g. `ROLLBACK` or `ROLLBACK TO SAVEPOINT ...`)
    /// when a transaction is dropped without awaiting `.rollback().await`.
    ///
    /// Returns `true` if the rollback was applied synchronously; returns `false` if the caller
    /// should queue the statement and flush it asynchronously.
    fn try_sync_rollback(&self, _sql: &str) -> bool {
        false
    }

    /// Open an isolated connection session sharing this transport's committed database state.
    ///
    /// Transports that hold in-process transaction state (such as [`crate::MemorySqlTransport`])
    /// override this to return `Some(session)` so each [`crate::WasiConnection`] gets its own
    /// transaction/savepoint state while sharing committed tables and rows. Returning `None`
    /// reuses `self`.
    fn open_session(&self) -> Option<Arc<dyn SqlTransport>> {
        None
    }

    /// Provision a genuinely separate, empty database for a parallel test slot.
    ///
    /// Returns `None` if this transport cannot provision isolated databases on demand (in which
    /// case slot callers must resolve a separately registered transport by slot name).
    fn fork_slot(&self, _slot_name: &str) -> Option<Arc<dyn SqlTransport>> {
        None
    }
}

fn registry() -> &'static RwLock<HashMap<String, Arc<dyn SqlTransport>>> {
    static REGISTRY: OnceLock<RwLock<HashMap<String, Arc<dyn SqlTransport>>>> = OnceLock::new();
    REGISTRY.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Register a named [`SqlTransport`] so URL-based connections (e.g. `wasi-sqlite://default` or
/// `d1://DB`) resolve to it.
pub fn register_transport(name: impl Into<String>, transport: Arc<dyn SqlTransport>) {
    let mut guard = registry().write().unwrap_or_else(std::sync::PoisonError::into_inner);
    guard.insert(name.into(), transport);
}

/// Look up a previously registered [`SqlTransport`] by logical name.
#[must_use]
pub fn get_transport(name: &str) -> Option<Arc<dyn SqlTransport>> {
    let guard = registry().read().unwrap_or_else(std::sync::PoisonError::into_inner);
    guard.get(name).cloned()
}

/// Remove a registered [`SqlTransport`] by logical name.
pub fn unregister_transport(name: &str) -> Option<Arc<dyn SqlTransport>> {
    let mut guard = registry().write().unwrap_or_else(std::sync::PoisonError::into_inner);
    guard.remove(name)
}
