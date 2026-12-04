//! Pure-Rust in-memory SQLite-dialect [`SqlTransport`].
//!
//! Compiles with zero C or OS dependencies on native, `wasm32-wasip2`, and
//! `wasm32-unknown-unknown` (Cloudflare Workers).

mod engine;

use std::fmt;
use std::sync::Mutex;

use async_trait::async_trait;

use crate::transport::{SqlError, SqlQueryResult, SqlStatement, SqlTransport, SqlValue};

/// A thread-safe, pure-Rust in-memory SQLite-dialect [`SqlTransport`].
pub struct MemorySqlTransport {
    state: Mutex<engine::Database>,
    interactive_transactions: bool,
}

impl fmt::Debug for MemorySqlTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemorySqlTransport")
            .field("interactive_transactions", &self.interactive_transactions)
            .finish_non_exhaustive()
    }
}

impl Default for MemorySqlTransport {
    fn default() -> Self {
        Self::new()
    }
}

impl MemorySqlTransport {
    /// Create a new empty in-memory SQLite-dialect database with interactive transactions enabled.
    #[must_use]
    pub fn new() -> Self {
        Self {
            state: Mutex::new(engine::Database::new()),
            interactive_transactions: true,
        }
    }

    /// Create an in-memory database that simulates a batch-only transport (like Cloudflare D1),
    /// where [`SqlTransport::supports_interactive_transactions`] returns `false`.
    #[must_use]
    pub fn batch_only() -> Self {
        Self {
            state: Mutex::new(engine::Database::new()),
            interactive_transactions: false,
        }
    }
}

#[async_trait]
impl SqlTransport for MemorySqlTransport {
    async fn execute(&self, statement: &str, params: &[SqlValue]) -> Result<SqlQueryResult, SqlError> {
        let mut db = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        db.execute(statement, params)
    }

    async fn batch(&self, statements: &[SqlStatement]) -> Result<Vec<SqlQueryResult>, SqlError> {
        let mut db = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        db.execute_batch(statements)
    }

    fn supports_interactive_transactions(&self) -> bool {
        self.interactive_transactions
    }

    fn try_sync_rollback(&self, sql: &str) -> bool {
        if !self.interactive_transactions {
            return false;
        }
        let mut db = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let _ = db.execute(sql, &[]);
        true
    }
}
