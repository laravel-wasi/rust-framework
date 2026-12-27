//! WASI / Cloudflare Workers SQLite-dialect driver backed by [`sqlx_wasi::SqlTransport`].

use std::fmt;
use std::sync::Arc;

use futures_util::stream::{self, BoxStream};
use jiff::Timestamp;
use jiff::civil::{Date, DateTime, Time};
use sqlx_wasi::{
    BatchTxStmt, SqlError, SqlQueryResult, SqlStatement, SqlTransport, SqlValue, WasiConnectOptions,
    classify_batch_tx_statement, parameter_count, split_sql_statements, switches_foreign_keys,
};
use uuid::Uuid;

use crate::db::{RawColumn, Value};
use crate::numeric::Decimal;

use super::error::{DatabaseError, ErrorKind, ServerError};
use super::{DriverResult, DriverRow, LastInsertId};

pub(crate) struct WasiConn {
    transport: Arc<dyn SqlTransport>,
    transaction_depth: usize,
    pending_batch: Vec<SqlStatement>,
    batch_checkpoints: Vec<usize>,
}

impl fmt::Debug for WasiConn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WasiConn")
            .field("transport", &self.transport)
            .field("transaction_depth", &self.transaction_depth)
            .finish()
    }
}

impl Drop for WasiConn {
    fn drop(&mut self) {
        if self.transport.supports_interactive_transactions() && self.transaction_depth > 0 {
            let _ = self.transport.try_sync_rollback("ROLLBACK");
        }
    }
}

impl WasiConn {
    pub(crate) async fn connect(options: &WasiConnectOptions) -> Result<Self, DatabaseError> {
        let transport = options.resolve_transport().map_err(map_sql_error)?;
        let session = transport.open_session().unwrap_or(transport);
        Ok(Self {
            transport: session,
            transaction_depth: 0,
            pending_batch: Vec::new(),
            batch_checkpoints: Vec::new(),
        })
    }

    pub(crate) const fn is_closed(&self) -> bool {
        false
    }

    pub(crate) fn supports_interactive_transactions(&self) -> bool {
        self.transport.supports_interactive_transactions()
    }

    /// A batch-only transport holds no session that idling could have lost, so a ping would cost a
    /// round trip, such as one to D1, and prove nothing about the next query.
    pub(crate) async fn ping(&mut self) -> Result<(), DatabaseError> {
        if self.transport.supports_interactive_transactions() {
            self.transport.execute("SELECT 1", &[]).await.map_err(map_sql_error)?;
        }
        Ok(())
    }

    pub(crate) async fn transaction_active(&mut self) -> Result<bool, DatabaseError> {
        if self.transaction_depth == 0 || !self.transport.supports_interactive_transactions() {
            return Ok(false);
        }
        match self.transport.is_autocommit() {
            Some(true) => {
                self.transaction_depth = 0;
                Ok(false)
            }
            Some(false) => Ok(true),
            // Fail closed when the transport cannot prove whether a backend transaction is still open.
            None => Ok(false),
        }
    }

    pub(crate) async fn close(self) {}

    pub(crate) async fn execute_simple(&mut self, sql: &str) -> Result<DriverResult, DatabaseError> {
        let trimmed = sql.trim();
        if trimmed.is_empty() {
            return Ok(DriverResult::default());
        }

        let interactive = self.transport.supports_interactive_transactions();
        let mut last = DriverResult::default();
        for stmt in split_sql_statements(trimmed) {
            if !interactive && let Some(result) = self.handle_batch_tx_lifecycle(stmt).await? {
                last = result;
                continue;
            }
            let res = self.run_statement(stmt, &[]).await?;
            if interactive {
                self.track_interactive_tx(stmt);
            }
            last = driver_result(&res);
        }
        Ok(last)
    }

    pub(crate) async fn column_names(&mut self, sql: &str) -> Result<Vec<String>, DatabaseError> {
        let res = self.run_statement(lone_statement(sql)?, &[]).await?;
        Ok(res.columns)
    }

    pub(crate) async fn query_all(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
    ) -> Result<Vec<WasiRow>, DatabaseError> {
        let encoded = encode_params(params, time_precision)?;
        let res = self.run_statement(lone_statement(sql)?, &encoded).await?;
        Ok(extract_rows(res))
    }

    pub(crate) async fn query_one(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
    ) -> Result<Option<WasiRow>, DatabaseError> {
        let encoded = encode_params(params, time_precision)?;
        let res = self.run_statement(lone_statement(sql)?, &encoded).await?;
        Ok(extract_rows(res).into_iter().next())
    }

    pub(crate) async fn execute(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
    ) -> Result<DriverResult, DatabaseError> {
        let results = self.run_all(sql, encode_params(params, time_precision)?).await?;
        Ok(results.last().map(driver_result).unwrap_or_default())
    }

    pub(crate) async fn returning(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
        limit: usize,
    ) -> Result<(Vec<WasiRow>, bool), DatabaseError> {
        let encoded = encode_params(params, time_precision)?;
        let res = self.run_statement(lone_statement(sql)?, &encoded).await?;
        let modified = !res.rows.is_empty() || res.rows_affected > 0;
        let mut rows = extract_rows(res);
        rows.truncate(limit);
        Ok((rows, modified))
    }

    pub(crate) async fn query_result_sets(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
    ) -> Result<Vec<(Vec<WasiRow>, DriverResult)>, DatabaseError> {
        let results = self.run_all(sql, encode_params(params, time_precision)?).await?;
        Ok(results
            .into_iter()
            .map(|res| {
                let result = driver_result(&res);
                (extract_rows(res), result)
            })
            .collect())
    }

    pub(crate) async fn query_stream<'a>(
        &'a mut self,
        sql: &'a str,
        params: &'a [Value<'static>],
        time_precision: u8,
    ) -> Result<BoxStream<'a, Result<DriverRow, DatabaseError>>, DatabaseError> {
        let rows = self.query_all(sql, params, time_precision).await?;
        Ok(Box::pin(stream::iter(
            rows.into_iter().map(|row| Ok(DriverRow::Wasi(row))),
        )))
    }

    /// Run each statement of `sql`. A batch-only transport runs several of them as a whole, which gives
    /// them the transaction that it can't hold open. No statement fails for that: D1 runs one that's
    /// alone in a transaction too.
    async fn run_all(&mut self, sql: &str, params: Vec<SqlValue>) -> Result<Vec<SqlQueryResult>, DatabaseError> {
        let statements = bind_statements(sql, params)?;
        if statements.len() > 1 && self.transaction_depth == 0 && !self.transport.supports_interactive_transactions() {
            for statement in &statements {
                refuse_foreign_keys_switch(&statement.sql)?;
            }
            return self.transport.batch(&statements).await.map_err(map_sql_error);
        }

        let mut results = Vec::with_capacity(statements.len());
        for statement in &statements {
            results.push(self.run_statement(&statement.sql, &statement.params).await?);
        }
        Ok(results)
    }

    async fn run_statement(&mut self, sql: &str, params: &[SqlValue]) -> Result<SqlQueryResult, DatabaseError> {
        if !self.transport.supports_interactive_transactions() {
            refuse_foreign_keys_switch(sql)?;
            if self.transaction_depth > 0 {
                match classify_batch_tx_statement(sql) {
                    BatchTxStmt::BufferableWrite => {
                        self.pending_batch.push(SqlStatement {
                            sql: sql.to_owned(),
                            params: params.to_vec(),
                        });
                        return Ok(SqlQueryResult::default());
                    }
                    BatchTxStmt::ReturningWrite => {
                        return Err(DatabaseError::Protocol(
                            "batch-only WASI SQL transports do not support write statements with \
                             RETURNING inside a transaction because results are unavailable until \
                             commit and immediate execution would escape rollback"
                                .into(),
                        ));
                    }
                    BatchTxStmt::Read => {
                        if !self.pending_batch.is_empty() {
                            return Err(DatabaseError::Protocol(
                                "batch-only WASI SQL transports cannot run reads after buffered \
                                 writes inside a transaction because uncommitted writes are not \
                                 visible until commit"
                                    .into(),
                            ));
                        }
                    }
                }
            }
        }
        self.transport.execute(sql, params).await.map_err(map_sql_error)
    }

    async fn handle_batch_tx_lifecycle(&mut self, sql: &str) -> Result<Option<DriverResult>, DatabaseError> {
        let upper = sql.to_ascii_uppercase();
        if upper == "BEGIN" || upper.starts_with("BEGIN ") {
            self.transaction_depth += 1;
            return Ok(Some(DriverResult::default()));
        }
        if upper.starts_with("SAVEPOINT ") {
            self.batch_checkpoints.push(self.pending_batch.len());
            self.transaction_depth += 1;
            return Ok(Some(DriverResult::default()));
        }
        if upper.starts_with("RELEASE SAVEPOINT ") {
            let _ = self.batch_checkpoints.pop();
            self.transaction_depth = self.transaction_depth.saturating_sub(1);
            return Ok(Some(DriverResult::default()));
        }
        if upper == "COMMIT" {
            self.transaction_depth = 0;
            self.batch_checkpoints.clear();
            let batch = std::mem::take(&mut self.pending_batch);
            if !batch.is_empty() {
                self.transport.batch(&batch).await.map_err(map_sql_error)?;
            }
            return Ok(Some(DriverResult::default()));
        }
        if upper == "ROLLBACK" {
            self.transaction_depth = 0;
            self.batch_checkpoints.clear();
            self.pending_batch.clear();
            return Ok(Some(DriverResult::default()));
        }
        if upper.starts_with("ROLLBACK TO SAVEPOINT ") {
            if let Some(&cp) = self.batch_checkpoints.last() {
                self.pending_batch.truncate(cp);
            }
            return Ok(Some(DriverResult::default()));
        }
        Ok(None)
    }

    fn track_interactive_tx(&mut self, sql: &str) {
        let upper = sql.to_ascii_uppercase();
        if upper == "BEGIN" || upper.starts_with("BEGIN ") || upper.starts_with("SAVEPOINT ") {
            self.transaction_depth += 1;
        } else if upper == "COMMIT" || upper == "ROLLBACK" {
            self.transaction_depth = 0;
        } else if upper.starts_with("RELEASE SAVEPOINT ") {
            self.transaction_depth = self.transaction_depth.saturating_sub(1);
        }
    }
}

fn refuse_foreign_keys_switch(sql: &str) -> Result<(), DatabaseError> {
    if switches_foreign_keys(sql) {
        return Err(DatabaseError::Protocol(
            "batch-only WASI SQL transports cannot toggle `PRAGMA foreign_keys` across round-trips".into(),
        ));
    }

    Ok(())
}

/// The only statement of `sql`, for a query with one result. Native SQLite refuses several there as well,
/// where a transport may run just the first.
fn lone_statement(sql: &str) -> Result<&str, DatabaseError> {
    if !sql.contains(';') {
        return Ok(sql);
    }
    match split_sql_statements(sql)[..] {
        [] => Ok(sql),
        [statement] => Ok(statement),
        _ => Err(DatabaseError::Protocol(format!(
            "a query that returns rows takes one statement, or several with `select_result_sets`: `{sql}`"
        ))),
    }
}

/// The statements of `sql`, each with the parameters it takes. Several statements have to take all of
/// them, each a `?`, and a lone statement gets them all, for the database to check.
fn bind_statements(sql: &str, params: Vec<SqlValue>) -> Result<Vec<SqlStatement>, DatabaseError> {
    let statements = split_sql_statements(sql);
    if let [statement] = statements[..] {
        return Ok(vec![SqlStatement {
            sql: statement.to_owned(),
            params,
        }]);
    }

    let mut params = params.into_iter();
    let statements = statements
        .into_iter()
        .map(|statement| {
            let count = parameter_count(statement).ok_or_else(|| {
                DatabaseError::Encode(format!(
                    "the statement `{statement}` numbers or names a parameter, but only `?` works in a query of several statements"
                ))
            })?;
            let params: Vec<_> = params.by_ref().take(count).collect();
            if params.len() < count {
                return Err(DatabaseError::Encode(format!(
                    "not enough parameters for the statement `{statement}`: it takes {count}, and {} are left",
                    params.len()
                )));
            }
            Ok(SqlStatement {
                sql: statement.to_owned(),
                params,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    if params.len() > 0 {
        return Err(DatabaseError::Encode(format!(
            "too many parameters for the {} statements of `{sql}`: {} are left",
            statements.len(),
            params.len()
        )));
    }

    Ok(statements)
}

fn driver_result(res: &SqlQueryResult) -> DriverResult {
    DriverResult {
        rows_affected: res.rows_affected,
        last_insert_id: res.last_insert_rowid.map(LastInsertId::Signed),
    }
}

fn extract_rows(res: SqlQueryResult) -> Vec<WasiRow> {
    let columns: Arc<[String]> = Arc::from(res.columns);
    res.rows
        .into_iter()
        .map(|row| WasiRow {
            columns: Arc::clone(&columns),
            values: row.values,
        })
        .collect()
}

fn map_sql_error(err: SqlError) -> DatabaseError {
    match err {
        SqlError::Query(message) => {
            let lower = message.to_ascii_lowercase();
            let (code, kind) = if lower.contains("unique constraint failed")
                || lower.contains("primary key constraint failed")
                || lower.contains("is not unique")
            {
                (Some("2067".to_owned()), ErrorKind::UniqueViolation)
            } else if lower.contains("foreign key constraint failed") {
                (Some("787".to_owned()), ErrorKind::ForeignKeyViolation)
            } else if lower.contains("not null constraint failed") {
                (Some("1299".to_owned()), ErrorKind::NotNullViolation)
            } else if lower.contains("check constraint failed") {
                (Some("275".to_owned()), ErrorKind::CheckViolation)
            } else if lower.contains("database is locked") || lower.contains("busy") {
                (Some("5".to_owned()), ErrorKind::Busy)
            } else if lower.contains("database table is locked") {
                (Some("6".to_owned()), ErrorKind::Locked)
            } else {
                (None, ErrorKind::Other)
            };
            DatabaseError::Database(ServerError {
                message,
                code,
                mysql_errno: None,
                constraint: None,
                routine: None,
                kind,
            })
        }
        SqlError::NoSuchDatabase(msg) => DatabaseError::Protocol(format!("no such database: {msg}")),
        SqlError::AccessDenied(msg) => DatabaseError::Protocol(format!("database access denied: {msg}")),
        SqlError::Unsupported(msg) => DatabaseError::Protocol(format!("unsupported sql operation: {msg}")),
        SqlError::Io(msg) => DatabaseError::Io(std::io::Error::other(msg)),
    }
}

fn encode_params(params: &[Value<'static>], time_precision: u8) -> Result<Vec<SqlValue>, DatabaseError> {
    let mut out = Vec::with_capacity(params.len());
    for value in params {
        if value.is_null() {
            out.push(SqlValue::Null);
            continue;
        }
        let param = match value {
            Value::Boolean(Some(b)) => SqlValue::Integer(i64::from(*b)),
            Value::SmallInteger(Some(n)) => SqlValue::Integer(i64::from(*n)),
            Value::Integer(Some(n)) => SqlValue::Integer(i64::from(*n)),
            Value::BigInteger(Some(n)) => SqlValue::Integer(*n),
            Value::UnsignedInteger(Some(n)) => {
                let signed = i64::try_from(*n)
                    .map_err(|_| DatabaseError::Encode(format!("unsigned integer {n} exceeds i64::MAX")))?;
                SqlValue::Integer(signed)
            }
            Value::Real(Some(v)) => SqlValue::Real(f64::from(*v)),
            Value::Double(Some(v)) => SqlValue::Real(*v),
            Value::Text(Some(text)) => SqlValue::Text(text.clone().into_owned()),
            Value::Binary(Some(bytes)) => SqlValue::Blob(bytes.clone().into_owned()),
            Value::Date(Some(date)) => SqlValue::Text(crate::db::temporal::sqlite::date(*date)),
            Value::Time(Some(time)) => SqlValue::Text(crate::db::temporal::sqlite::time(*time, time_precision)),
            Value::DateTime(Some(dt)) => SqlValue::Text(crate::db::temporal::sqlite::datetime(*dt, time_precision)),
            Value::Timestamp(Some(ts)) => SqlValue::Text(crate::db::temporal::sqlite::timestamp(*ts, time_precision)),
            Value::Decimal(Some(decimal)) => SqlValue::Text(decimal.to_string()),
            Value::Json(Some(encoded)) => {
                let payload = encoded
                    .0
                    .as_ref()
                    .map_err(|error| DatabaseError::Encode(error.to_string()))?;
                SqlValue::Text(payload.to_json_string())
            }
            Value::Uuid(Some(uuid)) => SqlValue::Text(uuid.to_string()),
            Value::Ulid(Some(ulid)) => SqlValue::Text(ulid.to_string()),
            Value::Vector(Some(_)) => {
                return Err(DatabaseError::Encode("SQLite doesn't support vector bindings".into()));
            }
            _ => unreachable!("null values handled above"),
        };
        out.push(param);
    }
    Ok(out)
}

#[derive(Clone)]
pub(crate) struct WasiRow {
    columns: Arc<[String]>,
    values: Vec<SqlValue>,
}

impl fmt::Debug for WasiRow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WasiRow")
            .field("columns", &self.columns)
            .finish_non_exhaustive()
    }
}

impl WasiRow {
    pub(crate) fn len(&self) -> usize {
        self.values.len()
    }

    pub(crate) fn column_names(&self) -> Vec<&str> {
        self.columns.iter().map(String::as_str).collect()
    }

    pub(crate) fn column_index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|column| column == name)
    }

    pub(crate) fn is_null(&self, index: usize) -> Result<bool, DatabaseError> {
        match self.values.get(index) {
            Some(SqlValue::Null) => Ok(true),
            Some(_) => Ok(false),
            None => Err(DatabaseError::ColumnNotFound(index.to_string())),
        }
    }

    pub(crate) fn cell(&self, index: usize) -> crate::Result<&SqlValue> {
        match self.values.get(index) {
            Some(SqlValue::Null) => Err(crate::error::fail("unexpected null value")),
            Some(cell) => Ok(cell),
            None => Err(DatabaseError::ColumnNotFound(index.to_string()).into()),
        }
    }

    pub(crate) fn raw_column(&self, index: usize) -> crate::Result<RawColumn<'_>> {
        let (type_name, bytes) = match self.cell(index)? {
            SqlValue::Text(text) => ("text", text.as_bytes()),
            SqlValue::Blob(bytes) => ("blob", bytes.as_slice()),
            other => return Err(wasi_type_mismatch("RawColumn", other)),
        };

        Ok(RawColumn { type_name, bytes })
    }

    pub(crate) fn decode_bool(&self, index: usize) -> crate::Result<bool> {
        match self.cell(index)? {
            SqlValue::Integer(n) => Ok(*n != 0),
            other => Err(wasi_type_mismatch("bool", other)),
        }
    }

    pub(crate) fn decode_i64(&self, index: usize) -> crate::Result<i64> {
        match self.cell(index)? {
            SqlValue::Integer(n) => Ok(*n),
            other => Err(wasi_type_mismatch("i64", other)),
        }
    }

    pub(crate) fn decode_f32(&self, index: usize) -> crate::Result<f32> {
        match self.cell(index)? {
            SqlValue::Real(v) => Ok(*v as f32),
            SqlValue::Integer(n) => Ok(*n as f32),
            other => Err(wasi_type_mismatch("f32", other)),
        }
    }

    pub(crate) fn decode_f64(&self, index: usize) -> crate::Result<f64> {
        match self.cell(index)? {
            SqlValue::Real(v) => Ok(*v),
            SqlValue::Integer(n) => Ok(*n as f64),
            other => Err(wasi_type_mismatch("f64", other)),
        }
    }

    pub(crate) fn decode_string(&self, index: usize) -> crate::Result<String> {
        match self.cell(index)? {
            SqlValue::Text(text) => Ok(text.clone()),
            other => Err(wasi_type_mismatch("String", other)),
        }
    }

    pub(crate) fn decode_bytes(&self, index: usize) -> crate::Result<Vec<u8>> {
        match self.cell(index)? {
            SqlValue::Blob(bytes) => Ok(bytes.clone()),
            SqlValue::Text(text) => Ok(text.as_bytes().to_vec()),
            other => Err(wasi_type_mismatch("Vec<u8>", other)),
        }
    }

    pub(crate) fn decode_json<T: serde::de::DeserializeOwned>(&self, index: usize) -> crate::Result<T> {
        match self.cell(index)? {
            SqlValue::Text(text) => Ok(serde_json::from_str(text)?),
            SqlValue::Blob(bytes) => Ok(serde_json::from_slice(bytes)?),
            other => Err(wasi_type_mismatch("Json", other)),
        }
    }

    pub(crate) fn decode_uuid(&self, index: usize) -> crate::Result<Uuid> {
        Ok(self.decode_string(index)?.parse()?)
    }

    pub(crate) fn decode_decimal(&self, index: usize) -> crate::Result<Decimal> {
        match self.cell(index)? {
            SqlValue::Integer(n) => Ok((*n).into()),
            SqlValue::Real(v) => Ok(format!("{v:.14e}").parse::<Decimal>()?.normalized()),
            SqlValue::Text(text) => Ok(text.parse()?),
            other => Err(wasi_type_mismatch("Decimal", other)),
        }
    }

    pub(crate) fn decode_date(&self, index: usize) -> crate::Result<Date> {
        match self.cell(index)? {
            SqlValue::Text(text) => crate::db::temporal::sqlite::decode_date_str(text),
            other => Err(wasi_type_mismatch("Date", other)),
        }
    }

    pub(crate) fn decode_time(&self, index: usize) -> crate::Result<Time> {
        match self.cell(index)? {
            SqlValue::Text(text) => crate::db::temporal::sqlite::decode_time_str(text),
            other => Err(wasi_type_mismatch("Time", other)),
        }
    }

    pub(crate) fn decode_datetime(&self, index: usize) -> crate::Result<DateTime> {
        match self.cell(index)? {
            SqlValue::Integer(n) => crate::db::temporal::sqlite::decode_datetime_unix(*n, 0),
            SqlValue::Real(day) => crate::db::temporal::sqlite::decode_datetime_julian(*day),
            SqlValue::Text(text) => crate::db::temporal::sqlite::decode_datetime_str(text),
            other => Err(wasi_type_mismatch("DateTime", other)),
        }
    }

    pub(crate) fn decode_timestamp(&self, index: usize) -> crate::Result<Timestamp> {
        match self.cell(index)? {
            SqlValue::Integer(n) => Ok(Timestamp::new(*n, 0)?),
            SqlValue::Real(day) => crate::db::temporal::sqlite::decode_timestamp_julian(*day),
            SqlValue::Text(text) => crate::db::temporal::sqlite::decode_timestamp_str(text),
            other => Err(wasi_type_mismatch("Timestamp", other)),
        }
    }

    pub(crate) fn value(&self, index: usize) -> crate::Result<Value<'static>> {
        match self.values.get(index) {
            Some(SqlValue::Null) => Ok(Value::Text(None)),
            Some(SqlValue::Integer(n)) => Ok((*n).into()),
            Some(SqlValue::Real(v)) => Ok((*v).into()),
            Some(SqlValue::Text(text)) => Ok(text.clone().into()),
            Some(SqlValue::Blob(bytes)) => Ok(bytes.clone().into()),
            None => Err(DatabaseError::ColumnNotFound(index.to_string()).into()),
        }
    }
}

fn wasi_type_mismatch(expected: &str, actual: &SqlValue) -> crate::Error {
    let kind = match actual {
        SqlValue::Null => "NULL",
        SqlValue::Integer(_) => "INTEGER",
        SqlValue::Real(_) => "REAL",
        SqlValue::Text(_) => "TEXT",
        SqlValue::Blob(_) => "BLOB",
    };
    crate::error::fail(format!(
        "mismatched types; Rust type `{expected}` is not compatible with SQLite type `{kind}`"
    ))
}
