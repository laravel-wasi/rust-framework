//! SQLite-dialect [`sqlx_core::database::Database`] driver over a pluggable async [`SqlTransport`].
//!
//! Designed for WebAssembly targets (`wasm32-wasip2`, `wasm32-unknown-unknown` / Cloudflare Workers)
//! and native tests where connections run through an abstract SQL capability rather than a C SQLite
//! library or a background-task-driven `sqlx::Pool`.

mod arguments;
mod column;
mod connection;
mod database;
mod error;
pub mod memory;
mod options;
mod query_result;
mod row;
mod statement;
mod transaction;
mod transport;
mod type_info;
mod types;
mod value;

pub use arguments::WasiArguments;
pub use column::WasiColumn;
pub use connection::WasiConnection;
pub use database::WasiDb;
pub use error::WasiDatabaseError;
pub use memory::MemorySqlTransport;
pub use options::WasiConnectOptions;
pub use query_result::WasiQueryResult;
pub use row::WasiRow;
pub use statement::WasiStatement;
pub use transaction::WasiTransactionManager;
pub use transport::{
    SqlError, SqlQueryResult, SqlRow, SqlStatement, SqlTransport, SqlValue, get_transport, register_transport,
    unregister_transport,
};
pub use type_info::{WasiDataType, WasiTypeInfo};
pub use value::{WasiValue, WasiValueRef};
