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
    working: engine::Database,
    base_version: u64,
    log: Vec<SqlStatement>,
    savepoint_log_lens: Vec<(String, usize)>,
}

/// A thread-safe, pure-Rust in-memory SQLite-dialect [`SqlTransport`].
///
/// Multiple connections opened via [`SqlTransport::open_session`] share the same committed
/// database state while isolating each connection's active transaction and savepoints.
pub struct MemorySqlTransport {
    committed: Arc<Mutex<CommittedState>>,
    session_tx: Mutex<Option<SessionTx>>,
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
            interactive_transactions: false,
        }
    }

    fn execute_sync(&self, statement: &str, params: &[SqlValue]) -> Result<SqlQueryResult, SqlError> {
        let mut tx_guard = self
            .session_tx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let control = parse_tx_control(statement);

        match control {
            TxControl::Begin => {
                if tx_guard.is_none() {
                    let committed = self.committed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    let mut working = committed.db.clone();
                    let base_version = committed.version;
                    drop(committed);
                    working.execute(statement, params)?;
                    *tx_guard = Some(SessionTx {
                        working,
                        base_version,
                        log: Vec::new(),
                        savepoint_log_lens: Vec::new(),
                    });
                }
                Ok(SqlQueryResult::default())
            }
            TxControl::Commit => {
                if let Some(mut tx) = tx_guard.take() {
                    tx.working.execute(statement, params)?;
                    let mut committed = self.committed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    if committed.version == tx.base_version {
                        committed.db = tx.working;
                        committed.version = committed.version.wrapping_add(1);
                    } else if !tx.log.is_empty() {
                        committed.db.execute_batch(&tx.log)?;
                        committed.version = committed.version.wrapping_add(1);
                    }
                }
                Ok(SqlQueryResult::default())
            }
            TxControl::Rollback => {
                tx_guard.take();
                Ok(SqlQueryResult::default())
            }
            TxControl::RollbackTo(name) => {
                if let Some(tx) = tx_guard.as_mut() {
                    let res = tx.working.execute(statement, params)?;
                    if let Some(pos) = tx.savepoint_log_lens.iter().rposition(|(n, _)| *n == name) {
                        let target_len = tx.savepoint_log_lens[pos].1;
                        tx.log.truncate(target_len);
                        tx.savepoint_log_lens.truncate(pos + 1);
                    }
                    return Ok(res);
                }
                Err(SqlError::Query(format!("no such savepoint: {name}")))
            }
            TxControl::Savepoint(name) => {
                if let Some(tx) = tx_guard.as_mut() {
                    let res = tx.working.execute(statement, params)?;
                    tx.savepoint_log_lens.push((name, tx.log.len()));
                    return Ok(res);
                }
                let mut committed = self.committed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                committed.db.execute(statement, params)
            }
            TxControl::Release(name) => {
                if let Some(tx) = tx_guard.as_mut() {
                    let res = tx.working.execute(statement, params)?;
                    if let Some(pos) = tx.savepoint_log_lens.iter().rposition(|(n, _)| *n == name) {
                        tx.savepoint_log_lens.truncate(pos);
                    }
                    return Ok(res);
                }
                let mut committed = self.committed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                committed.db.execute(statement, params)
            }
            TxControl::Other { mutates } => {
                if let Some(tx) = tx_guard.as_mut() {
                    let res = tx.working.execute(statement, params)?;
                    if mutates {
                        tx.log.push(SqlStatement {
                            sql: statement.to_owned(),
                            params: params.to_vec(),
                        });
                    }
                    return Ok(res);
                }
                drop(tx_guard);
                let mut committed = self.committed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                let res = committed.db.execute(statement, params)?;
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
        let mut committed = self.committed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let res = committed.db.execute_batch(statements)?;
        committed.version = committed.version.wrapping_add(1);
        Ok(res)
    }

    fn supports_interactive_transactions(&self) -> bool {
        self.interactive_transactions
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
            interactive_transactions: self.interactive_transactions,
        }))
    }
}

enum TxControl {
    Begin,
    Commit,
    Rollback,
    RollbackTo(String),
    Savepoint(String),
    Release(String),
    Other { mutates: bool },
}

fn parse_tx_control(sql: &str) -> TxControl {
    let words: Vec<String> = sql
        .split_whitespace()
        .take(5)
        .map(|w| {
            w.trim_matches(|c: char| matches!(c, ';' | '"' | '\'' | '`' | '[' | ']'))
                .to_ascii_uppercase()
        })
        .filter(|w| !w.is_empty())
        .collect();
    match words.first().map(String::as_str) {
        Some("BEGIN") => TxControl::Begin,
        Some("COMMIT" | "END") => TxControl::Commit,
        Some("ROLLBACK") => {
            if let Some(to_pos) = words.iter().position(|w| w == "TO") {
                let name_idx = if words.get(to_pos + 1).map(String::as_str) == Some("SAVEPOINT") {
                    to_pos + 2
                } else {
                    to_pos + 1
                };
                if let Some(name) = words.get(name_idx) {
                    return TxControl::RollbackTo(name.to_ascii_lowercase());
                }
            }
            TxControl::Rollback
        }
        Some("SAVEPOINT") => {
            if let Some(name) = words.get(1) {
                TxControl::Savepoint(name.to_ascii_lowercase())
            } else {
                TxControl::Other { mutates: false }
            }
        }
        Some("RELEASE") => {
            let name_idx = if words.get(1).map(String::as_str) == Some("SAVEPOINT") {
                2
            } else {
                1
            };
            if let Some(name) = words.get(name_idx) {
                TxControl::Release(name.to_ascii_lowercase())
            } else {
                TxControl::Other { mutates: false }
            }
        }
        Some("SELECT" | "VALUES") => TxControl::Other { mutates: false },
        Some("PRAGMA") => TxControl::Other {
            mutates: sql.contains('='),
        },
        _ => TxControl::Other { mutates: true },
    }
}
