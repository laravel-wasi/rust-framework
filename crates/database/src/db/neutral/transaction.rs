use std::sync::Arc;

use crate::{Error, Result};

use super::super::callbacks::{self, Frame};
use super::super::transaction::ManagedTransaction;
use super::super::{Transaction, sqlx};
use super::{AnyQuery, Driver};

/// A transaction, or a savepoint inside one, on a connection of any enabled backend.
///
/// [`db::transaction`](super::super::transaction) passes one to its callback, and
/// [`db::begin`](super::super::begin) returns one. Dropping a transaction you haven't committed or
/// rolled back rolls it back. It behaves as [`Transaction`] does.
///
/// ```no_run
/// # async fn example() -> laravel::Result<()> {
/// use laravel::db;
///
/// let connection = db::default_connection()?;
///
/// connection
///     .transaction(async |tx| {
///         let name = "Taylor";
///         db::query!(tx, "INSERT INTO users (name) VALUES ({name})").insert().await?;
///
///         db::after_commit(|| async {
///             // Send the welcome email...
///             Ok(())
///         })
///         .await?;
///
///         Ok(())
///     })
///     .await?;
/// # Ok(()) }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum AnyTransaction<'c> {
    /// A managed PostgreSQL transaction.
    #[cfg(feature = "database-postgres")]
    Postgres(Transaction<'c, sqlx::Postgres>),
    /// A managed MySQL transaction.
    #[cfg(feature = "database-mysql")]
    MySql(Transaction<'c, sqlx::MySql>),
    /// A managed SQLite transaction.
    #[cfg(feature = "database-sqlite")]
    Sqlite(Transaction<'c, sqlx::Sqlite>),
    /// A managed WASI/Workers SQLite-dialect transaction.
    #[cfg(feature = "database-wasi")]
    Wasi(Transaction<'c, sqlx_wasi::WasiDb>),
}

native_from!(
    AnyTransaction<'c>,
    Transaction<'c, sqlx::Postgres>,
    Transaction<'c, sqlx::MySql>,
    Transaction<'c, sqlx::Sqlite>,
    Transaction<'c, sqlx_wasi::WasiDb>
);

impl AnyTransaction<'_> {
    /// Start a raw SQL query on this transaction's connection, with the backend's own placeholders.
    /// The query borrows the transaction until it runs or drops.
    #[track_caller]
    pub fn query(&mut self, sql: impl sqlx::SqlSafeStr) -> AnyQuery<'_> {
        dispatch!(self, AnyTransaction, tx => tx.query(sql).into())
    }

    /// Return the transaction's SQL dialect, for SQL that differs between databases.
    #[must_use]
    pub fn driver(&self) -> Driver {
        dispatch!(self, AnyTransaction, tx => tx.driver())
    }

    /// The fractional digits of seconds that the transaction's connection keeps of times.
    pub(crate) fn time_precision(&self) -> u8 {
        dispatch!(self, AnyTransaction, tx => tx.time_precision())
    }

    /// Return the nesting level: 1 for a root transaction, and 2 or more for a savepoint.
    #[must_use]
    pub fn level(&self) -> usize {
        dispatch!(self, AnyTransaction, tx => tx.level())
    }

    /// Begin a savepoint inside this transaction. See [`Transaction::begin`].
    ///
    /// # Errors
    ///
    /// Returns an error when the transaction is no longer usable, the database can't create the
    /// savepoint, or a `before_starting_transaction` guard rejects it.
    pub async fn begin(&mut self) -> Result<AnyTransaction<'_>> {
        dispatch!(self, AnyTransaction, tx => tx.begin().await.map(Into::into))
    }

    /// Run `callback` inside this transaction without committing it, returning the callback's value.
    /// See [`Transaction::scope`].
    ///
    /// # Errors
    ///
    /// Returns the callback's error, without rolling back.
    pub async fn scope<T, F>(&mut self, callback: F) -> Result<T>
    where
        F: AsyncFnOnce(&mut AnyTransaction<'_>) -> Result<T>,
    {
        callbacks::scope(self.frame(), async move { callback(self).await }).await
    }

    /// Run `callback` once the outermost transaction commits. A rollback discards it. See
    /// [`Transaction::after_commit`].
    ///
    /// # Errors
    ///
    /// Returns an error when the transaction, or one enclosing it, has rolled back.
    pub async fn after_commit<F, Fut>(&self, callback: F) -> Result<()>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        dispatch!(self, AnyTransaction, tx => tx.after_commit(callback).await)
    }

    /// Commit the transaction, or release the savepoint. A root commit then runs its after-commit work.
    ///
    /// # Errors
    ///
    /// Returns an error when the database can't commit or release the savepoint. An
    /// [`AfterCommitError`](super::super::AfterCommitError) means the commit succeeded and
    /// after-commit work failed, so don't run the transaction again.
    pub async fn commit(self) -> Result<()> {
        dispatch!(self, AnyTransaction, tx => tx.commit().await)
    }

    /// Roll back the transaction or savepoint and discard its after-commit work.
    ///
    /// # Errors
    ///
    /// Returns an error when the database can't roll back, or when a savepoint begun inside this one
    /// is still open.
    pub async fn rollback(self) -> Result<()> {
        dispatch!(self, AnyTransaction, tx => tx.rollback().await)
    }
}

impl ManagedTransaction for AnyTransaction<'_> {
    fn frame(&self) -> Arc<Frame> {
        dispatch!(self, AnyTransaction, tx => tx.frame())
    }

    async fn commit(self) -> Result<()> {
        self.commit().await
    }

    async fn rollback_after_error(self, error: &Error) -> Result<()> {
        dispatch!(self, AnyTransaction, tx => tx.rollback_after_error(error).await)
    }
}
