//! Pure-Rust in-memory SQLite-dialect [`SqlTransport`].
//!
//! Compiles with zero C or OS dependencies on native, `wasm32-wasip2`, and
//! `wasm32-unknown-unknown` (Cloudflare Workers).

mod engine;

use std::fmt;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use crate::transport::{SqlError, SqlQueryResult, SqlStatement, SqlTransport, SqlValue};

struct CommittedState {
    db: engine::Database,
    version: u64,
}

struct SessionTx {
    base: engine::Database,
    working: engine::Database,
    base_version: u64,
    /// `true` when the transaction was started by a standalone `SAVEPOINT`
    /// rather than `BEGIN`; releasing the outermost savepoint commits it.
    standalone_savepoint: bool,
}

/// A thread-safe, pure-Rust in-memory SQLite-dialect [`SqlTransport`].
///
/// Multiple connections opened via [`SqlTransport::open_session`] share the same committed
/// database state while isolating each connection's active transaction, savepoints,
/// `last_insert_rowid()`, `changes()`, and connection-local `PRAGMA` settings.
pub struct MemorySqlTransport {
    committed: Arc<Mutex<CommittedState>>,
    session_tx: Mutex<Option<SessionTx>>,
    session_meta: Mutex<engine::SessionMeta>,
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
            committed: Arc::new(Mutex::new(CommittedState {
                db: engine::Database::new(),
                version: 0,
            })),
            session_tx: Mutex::new(None),
            session_meta: Mutex::new(engine::SessionMeta::default()),
            interactive_transactions: true,
        }
    }

    /// Create an in-memory database that simulates a batch-only transport (like Cloudflare D1),
    /// where [`SqlTransport::supports_interactive_transactions`] returns `false`.
    #[must_use]
    pub fn batch_only() -> Self {
        Self {
            committed: Arc::new(Mutex::new(CommittedState {
                db: engine::Database::new(),
                version: 0,
            })),
            session_tx: Mutex::new(None),
            session_meta: Mutex::new(engine::SessionMeta::default()),
            interactive_transactions: false,
        }
    }

    fn commit_session_tx(&self, tx: SessionTx) -> Result<(), SqlError> {
        let mut committed = self.committed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if committed.version == tx.base_version {
            if tx.working.has_changes_from(&tx.base) {
                committed.db.take_snapshot_from(tx.working);
                committed.version = committed.version.wrapping_add(1);
            }
        } else if committed.db.merge_from_session(&tx.base, tx.working)? {
            committed.version = committed.version.wrapping_add(1);
        }
        Ok(())
    }

    fn execute_sync(&self, statement: &str, params: &[SqlValue]) -> Result<SqlQueryResult, SqlError> {
        let mut tx_guard = self
            .session_tx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let control = engine::classify_tx_control(statement)?;

        match control {
            engine::TxControl::Begin => {
                if tx_guard.is_none() {
                    let meta = *self
                        .session_meta
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let committed = self.committed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    let base = committed.db.clone();
                    let mut working = committed.db.clone();
                    let base_version = committed.version;
                    drop(committed);
                    working.apply_session_meta(meta);
                    working.enable_read_tracking();
                    working.execute(statement, params)?;
                    *tx_guard = Some(SessionTx {
                        base,
                        working,
                        base_version,
                        standalone_savepoint: false,
                    });
                }
                Ok(SqlQueryResult::default())
            }
            engine::TxControl::Commit => {
                if let Some(mut tx) = tx_guard.take() {
                    tx.working.execute(statement, params)?;
                    let meta = tx.working.session_meta();
                    self.commit_session_tx(tx)?;
                    *self
                        .session_meta
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) = meta;
                }
                Ok(SqlQueryResult::default())
            }
            engine::TxControl::Rollback => {
                tx_guard.take();
                Ok(SqlQueryResult::default())
            }
            engine::TxControl::RollbackTo(name) => {
                if let Some(tx) = tx_guard.as_mut() {
                    return tx.working.execute(statement, params);
                }
                Err(SqlError::Query(format!("no such savepoint: {name}")))
            }
            engine::TxControl::Savepoint(_name) => {
                if let Some(tx) = tx_guard.as_mut() {
                    return tx.working.execute(statement, params);
                }
                let meta = *self
                    .session_meta
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let committed = self.committed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                let base = committed.db.clone();
                let mut working = committed.db.clone();
                let base_version = committed.version;
                drop(committed);
                working.apply_session_meta(meta);
                working.enable_read_tracking();
                let res = working.execute(statement, params)?;
                *tx_guard = Some(SessionTx {
                    base,
                    working,
                    base_version,
                    standalone_savepoint: true,
                });
                Ok(res)
            }
            engine::TxControl::Release(name) => {
                if let Some(tx) = tx_guard.as_mut() {
                    let res = tx.working.execute(statement, params)?;
                    if tx.standalone_savepoint
                        && !tx.working.has_savepoints()
                        && let Some(done) = tx_guard.take()
                    {
                        let meta = done.working.session_meta();
                        self.commit_session_tx(done)?;
                        *self
                            .session_meta
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner) = meta;
                    }
                    return Ok(res);
                }
                Err(SqlError::Query(format!("no such savepoint: {name}")))
            }
            engine::TxControl::Other { mutates } => {
                if let Some(tx) = tx_guard.as_mut() {
                    let res = tx.working.execute(statement, params)?;
                    *self
                        .session_meta
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) = tx.working.session_meta();
                    return Ok(res);
                }
                drop(tx_guard);
                let mut meta_guard = self
                    .session_meta
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let mut committed = self.committed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                committed.db.apply_session_meta(*meta_guard);
                let res = committed.db.execute(statement, params)?;
                *meta_guard = committed.db.session_meta();
                if mutates {
                    committed.version = committed.version.wrapping_add(1);
                }
                Ok(res)
            }
        }
    }
}

#[async_trait]
impl SqlTransport for MemorySqlTransport {
    async fn execute(&self, statement: &str, params: &[SqlValue]) -> Result<SqlQueryResult, SqlError> {
        self.execute_sync(statement, params)
    }

    async fn batch(&self, statements: &[SqlStatement]) -> Result<Vec<SqlQueryResult>, SqlError> {
        let mut meta_guard = self
            .session_meta
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut committed = self.committed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        committed.db.apply_session_meta(*meta_guard);
        let res = committed.db.execute_batch(statements)?;
        *meta_guard = committed.db.session_meta();
        committed.version = committed.version.wrapping_add(1);
        Ok(res)
    }

    fn supports_interactive_transactions(&self) -> bool {
        self.interactive_transactions
    }

    fn is_autocommit(&self) -> Option<bool> {
        let tx = self
            .session_tx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Some(tx.is_none())
    }

    fn try_sync_rollback(&self, sql: &str) -> bool {
        if !self.interactive_transactions {
            return false;
        }
        let _ = self.execute_sync(sql, &[]);
        true
    }

    fn open_session(&self) -> Option<Arc<dyn SqlTransport>> {
        Some(Arc::new(Self {
            committed: Arc::clone(&self.committed),
            session_tx: Mutex::new(None),
            session_meta: Mutex::new(engine::SessionMeta::default()),
            interactive_transactions: self.interactive_transactions,
        }))
    }

    fn fork_slot(&self, _slot_name: &str) -> Option<Arc<dyn SqlTransport>> {
        Some(Arc::new(if self.interactive_transactions {
            Self::new()
        } else {
            Self::batch_only()
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn autocommit_queries_do_not_retain_read_table_names() {
        let transport = MemorySqlTransport::new();
        transport
            .execute_sync("CREATE TABLE import_101 (id INTEGER PRIMARY KEY)", &[])
            .unwrap();
        transport.execute_sync("SELECT * FROM import_101", &[]).unwrap();
        transport.execute_sync("DROP TABLE import_101", &[]).unwrap();

        let committed = transport.committed.lock().unwrap();
        assert_eq!(committed.db.tracked_read_tables_len(), 0);
    }
}
