use sqlx_core::error::Error;
use sqlx_core::sql_str::SqlStr;
use sqlx_core::transaction::{
    TransactionManager, begin_ansi_transaction_sql, commit_ansi_transaction_sql, rollback_ansi_transaction_sql,
};

use crate::connection::WasiConnection;
use crate::database::WasiDb;

/// Transaction manager for [`WasiDb`].
///
/// - On interactive transports (in-memory, host SQLite, Spin SQLite), issues SQLite `BEGIN`,
///   `COMMIT`, `ROLLBACK`, and `SAVEPOINT` / `RELEASE SAVEPOINT` / `ROLLBACK TO SAVEPOINT`.
/// - On batch-only transports (such as Cloudflare D1), buffers statements and flushes them
///   atomically via [`crate::SqlTransport::batch`] on outermost commit.
#[derive(Debug)]
pub struct WasiTransactionManager;

impl TransactionManager for WasiTransactionManager {
    type Database = WasiDb;

    async fn begin(conn: &mut WasiConnection, statement: Option<SqlStr>) -> Result<(), Error> {
        conn.flush_pending_rollbacks().await?;
        let depth = conn.transaction_depth;
        if conn.transport.supports_interactive_transactions() {
            let sql = match statement {
                Some(custom) if depth == 0 => custom,
                Some(_) => {
                    return Err(Error::InvalidSavePointStatement);
                }
                None => begin_ansi_transaction_sql(depth),
            };
            conn.execute_transport(sql.as_str(), &[]).await?;
        } else {
            if depth > 0 && statement.is_some() {
                return Err(Error::InvalidSavePointStatement);
            }
            conn.batch_checkpoints.push(conn.pending_batch.len());
        }
        conn.transaction_depth = depth + 1;
        Ok(())
    }

    async fn commit(conn: &mut WasiConnection) -> Result<(), Error> {
        let depth = conn.transaction_depth;
        if depth == 0 {
            return Ok(());
        }
        if conn.transport.supports_interactive_transactions() {
            let sql = commit_ansi_transaction_sql(depth);
            conn.execute_transport(sql.as_str(), &[]).await?;
            conn.transaction_depth = depth - 1;
        } else {
            conn.batch_checkpoints.pop();
            conn.transaction_depth = depth - 1;
            if depth == 1 {
                conn.batch_checkpoints.clear();
                let statements = std::mem::take(&mut conn.pending_batch);
                if !statements.is_empty() {
                    conn.transport
                        .batch(&statements)
                        .await
                        .map_err(crate::error::WasiDatabaseError::into_sqlx_error)?;
                }
            }
        }
        Ok(())
    }

    async fn rollback(conn: &mut WasiConnection) -> Result<(), Error> {
        let depth = conn.transaction_depth;
        if depth == 0 {
            return Ok(());
        }
        if conn.transport.supports_interactive_transactions() {
            let sql = rollback_ansi_transaction_sql(depth);
            conn.execute_transport(sql.as_str(), &[]).await?;
        } else if let Some(checkpoint) = conn.batch_checkpoints.pop() {
            conn.pending_batch.truncate(checkpoint);
        } else if depth == 1 {
            conn.pending_batch.clear();
        }
        conn.transaction_depth = depth - 1;
        Ok(())
    }

    fn start_rollback(conn: &mut WasiConnection) {
        if conn.transaction_depth == 0 {
            return;
        }
        let depth = conn.transaction_depth;
        conn.transaction_depth = depth - 1;
        if conn.transport.supports_interactive_transactions() {
            let sql = rollback_ansi_transaction_sql(depth);
            if !conn.transport.try_sync_rollback(sql.as_str()) {
                conn.pending_rollbacks.push(sql.as_str().to_owned());
            }
        } else if let Some(checkpoint) = conn.batch_checkpoints.pop() {
            conn.pending_batch.truncate(checkpoint);
        } else if depth == 1 {
            conn.pending_batch.clear();
        }
    }

    fn get_transaction_depth(conn: &WasiConnection) -> usize {
        conn.transaction_depth
    }
}
