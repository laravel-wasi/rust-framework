//! SQLite-dialect async [`SqlTransport`] abstraction and pure-Rust in-memory SQL engine.
//!
//! Designed for WebAssembly targets (`wasm32-wasip2`, `wasm32-unknown-unknown` / Cloudflare Workers)
//! and native tests where connections run through an abstract SQL capability rather than a C SQLite
//! library.

pub mod memory;
mod options;
pub mod sql;
mod transport;

pub use memory::MemorySqlTransport;
pub use options::WasiConnectOptions;
pub use sql::{BatchTxStmt, classify_batch_tx_statement, parameter_count, split_sql_statements, switches_foreign_keys};
pub use transport::{
    SqlError, SqlQueryResult, SqlRow, SqlStatement, SqlTransport, SqlValue, get_transport, register_transport,
    unregister_transport,
};
