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
    pub(crate) batch_checkpoints: Vec<usize>,
    pub(crate) _log_settings: LogSettings,
}

impl Drop for WasiConnection {
    fn drop(&mut self) {
        if self.transport.supports_interactive_transactions() {
            for sql in self.pending_rollbacks.drain(..) {
                let _ = self.transport.try_sync_rollback(&sql);
            }
            while self.transaction_depth > 0 {
                let sql = sqlx_core::transaction::rollback_ansi_transaction_sql(self.transaction_depth);
                self.transaction_depth -= 1;
                let _ = self.transport.try_sync_rollback(sql.as_str());
            }
        }
    }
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
            batch_checkpoints: Vec::new(),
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

        if !self.transport.supports_interactive_transactions() && self.transaction_depth > 0 {
            match classify_batch_tx_statement(sql) {
                BatchTxStmt::BufferableWrite => {
                    self.pending_batch.push(SqlStatement {
                        sql: sql.to_owned(),
                        params: params.to_vec(),
                    });
                    return Ok(vec![Either::Left(WasiQueryResult::default())]);
                }
                BatchTxStmt::ReturningWrite => {
                    return Err(Error::Protocol(
                        "batch-only WASI SQL transports do not support write statements with \
                         RETURNING inside a transaction because results are unavailable until \
                         commit and immediate execution would escape rollback"
                            .into(),
                    ));
                }
                BatchTxStmt::Read => {
                    if !self.pending_batch.is_empty() {
                        return Err(Error::Protocol(
                            "batch-only WASI SQL transports cannot run reads after buffered \
                             writes inside a transaction because uncommitted writes are not \
                             visible until commit"
                                .into(),
                        ));
                    }
                }
            }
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

enum BatchTxStmt {
    BufferableWrite,
    ReturningWrite,
    Read,
}

enum SqlToken {
    Word(String),
    LParen,
    RParen,
    Comma,
}

fn classify_batch_tx_statement(sql: &str) -> BatchTxStmt {
    let tokens = collect_sql_tokens(sql);
    let mut idx = 0;

    if matches!(tokens.get(idx), Some(SqlToken::Word(w)) if w == "WITH") {
        idx += 1;
        if matches!(tokens.get(idx), Some(SqlToken::Word(w)) if w == "RECURSIVE") {
            idx += 1;
        }
        // Skip CTE definitions: name [(cols)] AS [NOT] [MATERIALIZED] ( ... ) [, ...]
        loop {
            // CTE name
            if matches!(tokens.get(idx), Some(SqlToken::Word(_))) {
                idx += 1;
            } else {
                break;
            }
            // Optional column list (...)
            if matches!(tokens.get(idx), Some(SqlToken::LParen)) {
                idx = skip_balanced_parens(&tokens, idx);
            }
            // AS
            if matches!(tokens.get(idx), Some(SqlToken::Word(w)) if w == "AS") {
                idx += 1;
            } else {
                break;
            }
            // Optional [NOT] [MATERIALIZED]
            if matches!(tokens.get(idx), Some(SqlToken::Word(w)) if w == "NOT") {
                idx += 1;
            }
            if matches!(tokens.get(idx), Some(SqlToken::Word(w)) if w == "MATERIALIZED") {
                idx += 1;
            }
            // CTE body (...)
            if matches!(tokens.get(idx), Some(SqlToken::LParen)) {
                idx = skip_balanced_parens(&tokens, idx);
            } else {
                break;
            }
            if matches!(tokens.get(idx), Some(SqlToken::Comma)) {
                idx += 1;
                continue;
            }
            break;
        }
    }

    let Some(SqlToken::Word(verb)) = tokens.get(idx) else {
        return BatchTxStmt::Read;
    };
    let is_write = matches!(
        verb.as_str(),
        "INSERT" | "UPDATE" | "DELETE" | "REPLACE" | "CREATE" | "DROP" | "ALTER"
    );
    if !is_write {
        return BatchTxStmt::Read;
    }

    // Check for top-level RETURNING after the main statement verb.
    let mut depth = 0usize;
    for tok in &tokens[idx + 1..] {
        match tok {
            SqlToken::LParen => depth += 1,
            SqlToken::RParen => depth = depth.saturating_sub(1),
            SqlToken::Word(w) if depth == 0 && w == "RETURNING" => {
                return BatchTxStmt::ReturningWrite;
            }
            _ => {}
        }
    }
    BatchTxStmt::BufferableWrite
}

fn skip_balanced_parens(tokens: &[SqlToken], start: usize) -> usize {
    let mut depth = 0usize;
    let mut i = start;
    while i < tokens.len() {
        match tokens[i] {
            SqlToken::LParen => depth += 1,
            SqlToken::RParen => {
                depth = depth.saturating_sub(1);
                i += 1;
                if depth == 0 {
                    return i;
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    i
}

/// Extract SQL keywords and structural punctuation outside string literals, quoted identifiers,
/// and comments.
fn collect_sql_tokens(sql: &str) -> Vec<SqlToken> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        if b == b'\'' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }
        if matches!(b, b'"' | b'`') {
            let quote = b;
            let start = i + 1;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == quote {
                    if i + 1 < bytes.len() && bytes[i + 1] == quote {
                        i += 2;
                        continue;
                    }
                    tokens.push(SqlToken::Word(sql[start..i].to_ascii_uppercase()));
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }
        if b == b'[' {
            let start = i + 1;
            i += 1;
            while i < bytes.len() && bytes[i] != b']' {
                i += 1;
            }
            tokens.push(SqlToken::Word(sql[start..i].to_ascii_uppercase()));
            i = (i + 1).min(bytes.len());
            continue;
        }
        match b {
            b'(' => {
                tokens.push(SqlToken::LParen);
                i += 1;
                continue;
            }
            b')' => {
                tokens.push(SqlToken::RParen);
                i += 1;
                continue;
            }
            b',' => {
                tokens.push(SqlToken::Comma);
                i += 1;
                continue;
            }
            _ => {}
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            tokens.push(SqlToken::Word(sql[start..i].to_ascii_uppercase()));
            continue;
        }
        i += 1;
    }
    tokens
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

/// Split semicolon-separated SQL statements while respecting quotes, comments, and
/// `CREATE [TEMP|TEMPORARY] TRIGGER ... BEGIN ...; END` bodies.
pub(crate) fn split_sql_statements(sql: &str) -> Vec<&str> {
    let bytes = sql.as_bytes();
    let mut statements = Vec::new();
    let mut start = 0;
    let mut i = 0;
    let mut in_single = false;
    let mut in_double = false;
    let mut in_backtick = false;
    let mut in_bracket = false;
    let mut in_line_comment = false;
    let mut in_block_comment = false;
    let mut stmt_words: Vec<String> = Vec::new();
    let mut in_trigger_body = false;
    let mut case_depth: usize = 0;

    let is_create_trigger = |words: &[String]| -> bool {
        if words.first().map(String::as_str) != Some("CREATE") {
            return false;
        }
        match words.get(1).map(String::as_str) {
            Some("TRIGGER") => true,
            Some("TEMP" | "TEMPORARY") => words.get(2).map(String::as_str) == Some("TRIGGER"),
            _ => false,
        }
    };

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
        if in_backtick {
            if b == b'`' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'`' {
                    i += 2;
                    continue;
                }
                in_backtick = false;
            }
            i += 1;
            continue;
        }
        if in_bracket {
            if b == b']' {
                in_bracket = false;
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
        if b == b'`' {
            in_backtick = true;
            i += 1;
            continue;
        }
        if b == b'[' {
            in_bracket = true;
            i += 1;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let word_start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = sql[word_start..i].to_ascii_uppercase();
            if stmt_words.len() < 4 {
                stmt_words.push(word.clone());
            }
            if is_create_trigger(&stmt_words) {
                if !in_trigger_body && word == "BEGIN" {
                    in_trigger_body = true;
                    case_depth = 0;
                } else if in_trigger_body {
                    if word == "CASE" {
                        case_depth += 1;
                    } else if word == "END" {
                        if case_depth > 0 {
                            case_depth -= 1;
                        } else {
                            in_trigger_body = false;
                        }
                    }
                }
            }
            continue;
        }
        if b == b';' && !in_trigger_body {
            let chunk = sql[start..i].trim();
            if !chunk.is_empty() {
                statements.push(chunk);
            }
            start = i + 1;
            stmt_words.clear();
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

#[cfg(test)]
mod tests {
    use super::{BatchTxStmt, classify_batch_tx_statement, split_sql_statements};

    #[test]
    fn classify_cte_distinguishes_reads_from_writes() {
        assert!(matches!(
            classify_batch_tx_statement(
                "WITH normalized AS (SELECT replace('cat', 'c', 'b') AS name) SELECT name FROM normalized"
            ),
            BatchTxStmt::Read
        ));
        assert!(matches!(
            classify_batch_tx_statement(
                "WITH src (x) AS MATERIALIZED (SELECT 1) INSERT INTO items (qty) SELECT x FROM src"
            ),
            BatchTxStmt::BufferableWrite
        ));
        assert!(matches!(
            classify_batch_tx_statement(
                "WITH src AS (SELECT 1) INSERT INTO items (qty) SELECT * FROM src RETURNING id"
            ),
            BatchTxStmt::ReturningWrite
        ));
    }

    #[test]
    fn split_preserves_create_trigger_bodies() {
        let script = "\
            CREATE TABLE audit (msg TEXT);
            CREATE TRIGGER log_insert AFTER INSERT ON items BEGIN
                INSERT INTO audit (msg) VALUES (CASE WHEN NEW.qty > 0 THEN 'pos' ELSE 'zero' END);
                INSERT INTO audit (msg) VALUES ('done');
            END;
            CREATE TEMP TRIGGER log_delete AFTER DELETE ON items BEGIN
                INSERT INTO audit (msg) VALUES ('deleted');
            END;
            INSERT INTO audit (msg) VALUES ('tail');
        ";
        let stmts = split_sql_statements(script);
        assert_eq!(stmts.len(), 4, "got statements: {stmts:#?}");
        assert!(stmts[0].starts_with("CREATE TABLE audit"));
        assert!(stmts[1].starts_with("CREATE TRIGGER log_insert") && stmts[1].ends_with("END"));
        assert!(stmts[2].starts_with("CREATE TEMP TRIGGER log_delete") && stmts[2].ends_with("END"));
        assert_eq!(stmts[3], "INSERT INTO audit (msg) VALUES ('tail')");
    }
}
