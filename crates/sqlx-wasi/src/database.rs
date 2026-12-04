use sqlx_core::database::{Database, HasStatementCache};

use crate::arguments::WasiArguments;
use crate::column::WasiColumn;
use crate::connection::WasiConnection;
use crate::query_result::WasiQueryResult;
use crate::row::WasiRow;
use crate::statement::WasiStatement;
use crate::transaction::WasiTransactionManager;
use crate::transport::SqlValue;
use crate::type_info::WasiTypeInfo;
use crate::value::{WasiValue, WasiValueRef};

/// SQLite-dialect [`Database`] implementation over [`crate::SqlTransport`].
#[derive(Debug)]
pub struct WasiDb;

impl Database for WasiDb {
    type Connection = WasiConnection;
    type TransactionManager = WasiTransactionManager;
    type Row = WasiRow;
    type QueryResult = WasiQueryResult;
    type Column = WasiColumn;
    type TypeInfo = WasiTypeInfo;
    type Value = WasiValue;
    type ValueRef<'r> = WasiValueRef<'r>;
    type Arguments = WasiArguments;
    type ArgumentBuffer = Vec<SqlValue>;
    type Statement = WasiStatement;

    const NAME: &'static str = "SQLite";
    const URL_SCHEMES: &'static [&'static str] = &["wasi-sqlite", "d1"];
}

impl HasStatementCache for WasiDb {}
