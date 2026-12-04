use std::fmt;
use std::future::Future;
use std::sync::Arc;

use either::Either;
use futures_core::future::BoxFuture;
use futures_core::stream::BoxStream;
use futures_util::{StreamExt as _, stream};
use sqlx_core::connection::{Connection, LogSettings};
use sqlx_core::error::Error;
use sqlx_core::executor::{Execute, Executor};
use sqlx_core::sql_str::SqlStr;
use sqlx_core::transaction::Transaction;

use crate::column::WasiColumn;
use crate::database::WasiDb;
use crate::error::WasiDatabaseError;
use crate::options::WasiConnectOptions;
use crate::query_result::WasiQueryResult;
use crate::row::WasiRow;
use crate::statement::WasiStatement;
use crate::transport::{SqlQueryResult, SqlStatement, SqlTransport, SqlValue};
use crate::type_info::{WasiDataType, WasiTypeInfo};

/// A lightweight SQLx connection backed by an `Arc<dyn SqlTransport>`.
///
/// Unlike native SQLx drivers, `WasiConnection` holds no socket, C handle, or background task,
/// and is designed to be used directly without `sqlx::Pool`.
pub struct WasiConnection {
    pub(crate) transport: Arc<dyn SqlTransport>,
    pub(crate) transaction_depth: usize,
    pub(crate) pending_rollbacks: Vec<String>,
    pub(crate) pending_batch: Vec<SqlStatement>,
    pub(crate) _log_settings: LogSettings,
}

impl fmt::Debug for WasiConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WasiConnection")
            .field("transport", &self.transport)
            .field("transaction_depth", &self.transaction_depth)
            .field("pending_rollbacks", &self.pending_rollbacks.len())
            .finish()
    }
}

impl WasiConnection {
    /// Construct a new connection over `transport`.
    #[must_use]
    pub const fn new(transport: Arc<dyn SqlTransport>, log_settings: LogSettings) -> Self {
        Self {
            transport,
            transaction_depth: 0,
            pending_rollbacks: Vec::new(),
            pending_batch: Vec::new(),
            _log_settings: log_settings,
        }
    }

    /// Access the underlying [`SqlTransport`].
    #[must_use]
    pub fn transport(&self) -> &Arc<dyn SqlTransport> {
        &self.transport
    }

    pub(crate) async fn flush_pending_rollbacks(&mut self) -> Result<(), Error> {
        let rollbacks = std::mem::take(&mut self.pending_rollbacks);
        for sql in rollbacks {
            self.execute_transport(&sql, &[]).await?;
        }
        Ok(())
    }

    pub(crate) async fn execute_transport(&self, sql: &str, params: &[SqlValue]) -> Result<SqlQueryResult, Error> {
        self.transport
            .execute(sql, params)
            .await
            .map_err(WasiDatabaseError::into_sqlx_error)
    }

    async fn run_one(
        &mut self,
        sql: &str,
        params: &[SqlValue],
    ) -> Result<Vec<Either<WasiQueryResult, WasiRow>>, Error> {
        self.flush_pending_rollbacks().await?;

        if !self.transport.supports_interactive_transactions() && self.transaction_depth > 0 && is_bufferable_write(sql)
        {
            self.pending_batch.push(SqlStatement {
                sql: sql.to_owned(),
                params: params.to_vec(),
            });
            return Ok(vec![Either::Left(WasiQueryResult::default())]);
        }

        let result = self.execute_transport(sql, params).await?;
        Ok(convert_result(result))
    }

    async fn run_query(
        &mut self,
        sql: &str,
        params: &[SqlValue],
    ) -> Result<Vec<Either<WasiQueryResult, WasiRow>>, Error> {
        if params.is_empty() {
            let statements = split_sql_statements(sql);
            if statements.len() > 1 {
                let mut items = Vec::new();
                for stmt in statements {
                    items.extend(self.run_one(stmt, &[]).await?);
                }
                return Ok(items);
            }
            if let Some(stmt) = statements.first() {
                return self.run_one(stmt, &[]).await;
            }
            return Ok(Vec::new());
        }
        self.run_one(sql, params).await
    }
}

fn is_bufferable_write(sql: &str) -> bool {
    let upper = sql.trim_start().to_ascii_uppercase();
    let is_dml = upper.starts_with("INSERT")
        || upper.starts_with("UPDATE")
        || upper.starts_with("DELETE")
        || upper.starts_with("CREATE")
        || upper.starts_with("DROP")
        || upper.starts_with("ALTER");
    is_dml && !upper.contains("RETURNING")
}

fn convert_result(result: SqlQueryResult) -> Vec<Either<WasiQueryResult, WasiRow>> {
    let mut items = Vec::with_capacity(result.rows.len() + 1);
    let columns: Arc<[WasiColumn]> = result
        .columns
        .iter()
        .enumerate()
        .map(|(ordinal, name)| {
            let type_info = result
                .rows
                .iter()
                .find_map(|row| row.values.get(ordinal).filter(|v| !matches!(v, SqlValue::Null)))
                .map_or(WasiTypeInfo(WasiDataType::Null), WasiTypeInfo::from_value);
            WasiColumn::new(ordinal, name.clone(), type_info)
        })
        .collect();

    for row in result.rows {
        items.push(Either::Right(WasiRow::new(Arc::clone(&columns), row.values)));
    }

    items.push(Either::Left(WasiQueryResult::new(
        result.rows_affected,
        result.last_insert_rowid.unwrap_or(0),
    )));
    items
}

/// Split semicolon-separated SQL statements while respecting quotes and comments.
pub(crate) fn split_sql_statements(sql: &str) -> Vec<&str> {
    let bytes = sql.as_bytes();
    let mut statements = Vec::new();
    let mut start = 0;
    let mut i = 0;
    let mut in_single = false;
    let mut in_double = false;
    let mut in_line_comment = false;
    let mut in_block_comment = false;

    while i < bytes.len() {
        let b = bytes[i];
        if in_line_comment {
            if b == b'\n' {
                in_line_comment = false;
            }
            i += 1;
            continue;
        }
        if in_block_comment {
            if b == b'*' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                in_block_comment = false;
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        if in_single {
            if b == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double {
            if b == b'"' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                    i += 2;
                    continue;
                }
                in_double = false;
            }
            i += 1;
            continue;
        }

        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            in_line_comment = true;
            i += 2;
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            in_block_comment = true;
            i += 2;
            continue;
        }
        if b == b'\'' {
            in_single = true;
            i += 1;
            continue;
        }
        if b == b'"' {
            in_double = true;
            i += 1;
            continue;
        }
        if b == b';' {
            let chunk = sql[start..i].trim();
            if !chunk.is_empty() {
                statements.push(chunk);
            }
            start = i + 1;
        }
        i += 1;
    }

    let tail = sql[start..].trim();
    if !tail.is_empty() {
        statements.push(tail);
    }
    statements
}

fn count_placeholders(sql: &str) -> usize {
    let mut count = 0;
    let mut in_single = false;
    let mut in_double = false;
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' if !in_double => in_single = !in_single,
            b'"' if !in_single => in_double = !in_double,
            b'?' if !in_single && !in_double => count += 1,
            _ => {}
        }
        i += 1;
    }
    count
}

impl Connection for WasiConnection {
    type Database = WasiDb;
    type Options = WasiConnectOptions;

    async fn close(mut self) -> Result<(), Error> {
        self.flush_pending_rollbacks().await
    }

    async fn close_hard(self) -> Result<(), Error> {
        Ok(())
    }

    async fn ping(&mut self) -> Result<(), Error> {
        self.flush_pending_rollbacks().await?;
        self.execute_transport("SELECT 1", &[]).await?;
        Ok(())
    }

    fn begin(&mut self) -> impl Future<Output = Result<Transaction<'_, Self::Database>, Error>> + Send + '_ {
        Transaction::begin(self, None)
    }

    fn shrink_buffers(&mut self) {
        self.pending_batch.shrink_to_fit();
        self.pending_rollbacks.shrink_to_fit();
    }

    fn flush(&mut self) -> impl Future<Output = Result<(), Error>> + Send + '_ {
        self.flush_pending_rollbacks()
    }

    fn should_flush(&self) -> bool {
        !self.pending_rollbacks.is_empty()
    }
}

impl<'c> Executor<'c> for &'c mut WasiConnection {
    type Database = WasiDb;

    fn fetch_many<'e, 'q: 'e, E>(self, mut query: E) -> BoxStream<'e, Result<Either<WasiQueryResult, WasiRow>, Error>>
    where
        'c: 'e,
        E: 'q + Execute<'q, Self::Database>,
    {
        let arguments = query.take_arguments();
        let sql = query.sql().as_str().to_owned();

        Box::pin(
            stream::once(async move {
                let params = match arguments {
                    Ok(Some(args)) => args.values,
                    Ok(None) => Vec::new(),
                    Err(err) => return vec![Err(Error::Encode(err))],
                };
                match self.run_query(&sql, &params).await {
                    Ok(items) => items.into_iter().map(Ok).collect(),
                    Err(err) => vec![Err(err)],
                }
            })
            .flat_map(stream::iter),
        )
    }

    fn fetch_optional<'e, 'q: 'e, E>(self, mut query: E) -> BoxFuture<'e, Result<Option<WasiRow>, Error>>
    where
        'c: 'e,
        E: 'q + Execute<'q, Self::Database>,
    {
        let arguments = query.take_arguments();
        let sql = query.sql().as_str().to_owned();

        Box::pin(async move {
            let params = match arguments {
                Ok(Some(args)) => args.values,
                Ok(None) => Vec::new(),
                Err(err) => return Err(Error::Encode(err)),
            };
            let items = self.run_query(&sql, &params).await?;
            Ok(items.into_iter().find_map(|item| match item {
                Either::Right(row) => Some(row),
                Either::Left(_) => None,
            }))
        })
    }

    fn prepare_with<'e>(
        self,
        sql: SqlStr,
        _parameters: &'e [WasiTypeInfo],
    ) -> BoxFuture<'e, Result<WasiStatement, Error>>
    where
        'c: 'e,
    {
        Box::pin(async move {
            let parameters = count_placeholders(sql.as_str());
            Ok(WasiStatement {
                sql,
                parameters,
                columns: Vec::new(),
            })
        })
    }
}
