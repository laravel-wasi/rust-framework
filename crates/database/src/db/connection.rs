#![cfg_attr(
    not(any(
        feature = "database-sqlite",
        feature = "database-postgres",
        feature = "database-mysql"
    )),
    allow(dead_code)
)]

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use sqlx::pool::PoolConnection;

use crate::context::Internals;
use crate::{Error, Result};

use super::callbacks::Enclosing;
use super::pools::{Lease, Pools};
use super::query::Source;
use super::routing::RoutingState;
use super::transaction::Joined;
use super::{Backend, Driver, Entry, Query, Transaction};

/// A handle to a connection on one `SQLx` backend, such as `Connection<Postgres>`.
///
/// Get one with [`db::connection_for`](super::connection_for) or [`AnyConnection::typed`](super::AnyConnection::typed).
/// Its queries take `SQLx`'s native bindings and return `DB`'s own rows. Clones share the
/// connection's reader and writer pools, which open on the first query that needs them.
///
/// ```no_run
/// # #[cfg(feature = "database-sqlite")]
/// # async fn example() -> laravel::Result<()> {
/// use laravel::db::{self, sqlx::{Row, Sqlite}};
///
/// let connection = db::default_connection_for::<Sqlite>()?;
///
/// let users = connection
///     .query("SELECT name FROM users WHERE active = ?")
///     .bind(true)
///     .select()
///     .await?;
///
/// for user in users {
///     let name: String = user.try_get("name")?;
/// }
/// # Ok(()) }
/// ```
pub struct Connection<DB: Backend> {
    pub(super) entry: Arc<Entry>,
    outside_transaction: bool,
    backend: std::marker::PhantomData<DB>,
}

/// The pools a connection comes from: the reader, routed by the request's state, or the writer.
#[derive(Clone, Copy, Debug)]
pub enum Side<'a> {
    Reader(Option<&'a RoutingState>),
    Writer,
}

impl<DB: Backend> Connection<DB> {
    pub(super) fn new(entry: Arc<Entry>) -> Result<Self> {
        if !DB::accepts(&entry.config.source) {
            return Err(crate::error::fail(format!(
                "database connection `{}` doesn't use {}",
                entry.name,
                DB::NAME
            )));
        }

        Ok(Self {
            entry,
            outside_transaction: false,
            backend: std::marker::PhantomData,
        })
    }

    /// The same handle for another backend, keeping its transaction opt-out.
    pub(super) fn retyped<Other: Backend>(&self) -> Result<Connection<Other>> {
        Ok(Connection {
            outside_transaction: self.outside_transaction,
            ..Connection::new(Arc::clone(&self.entry))?
        })
    }

    /// Return a handle whose queries don't join a transaction open on this connection.
    ///
    /// The queries run on another pooled connection, so they don't see the transaction's uncommitted
    /// rows, and the transaction's rollback doesn't undo them. Use this handle for a write that must
    /// survive a rollback, such as an audit entry, or a write that other processes must see while
    /// the transaction is open.
    ///
    /// A query outside the transaction waits for rows the transaction has locked. On SQLite, every
    /// write waits for the transaction, because SQLite allows one writer at a time.
    ///
    /// ```no_run
    /// # async fn example() -> laravel::Result<()> {
    /// use laravel::db;
    ///
    /// db::transaction(async |tx| {
    ///     let audit = db::default_connection()?.outside_transaction();
    ///
    ///     audit.query("INSERT INTO audits (action) VALUES ('attempt')").insert().await?;
    ///     db::query!(tx, "UPDATE accounts SET balance = balance - 10 WHERE id = 1").update().await?;
    ///
    ///     Ok(())
    /// })
    /// .await?;
    /// # Ok(()) }
    /// ```
    #[must_use]
    pub const fn outside_transaction(mut self) -> Self {
        self.outside_transaction = true;
        self
    }

    /// Return the name the connection is registered under, or `on-demand` for one from
    /// [`DatabaseManager::connect`](super::DatabaseManager::connect).
    #[must_use]
    pub fn name(&self) -> &str {
        &self.entry.name
    }

    /// Return `SQLx`'s name for the backend, such as `PostgreSQL`, `MySQL`, or `SQLite`.
    #[must_use]
    pub const fn driver_name(&self) -> &'static str {
        DB::NAME
    }

    /// Return the connection's SQL dialect. MySQL and MariaDB share a backend, so a
    /// `Connection<MySql>` returns [`Driver::MariaDb`] when its configuration selects MariaDB.
    #[must_use]
    pub fn driver(&self) -> Driver {
        self.entry.driver::<DB>()
    }

    /// Return the configuration this handle was created with. A later
    /// [`add_connection`](super::DatabaseManager::add_connection) under the same name doesn't change it.
    /// The configuration may hold credentials, so don't log or serialize it.
    #[must_use]
    pub fn configuration(&self) -> &crate::config::database::ConnectionConfig {
        &self.entry.config
    }

    /// The writer's `SQLx` pool, for tests that watch pools open and close.
    #[doc(hidden)]
    pub async fn native_pool(&self) -> Result<sqlx::Pool<DB>> {
        let pools = self.entry.pools();
        pools
            .writer
            .native_pool::<DB>(&self.entry, self.entry.config.write.as_ref())
            .await
    }

    /// The reader's `SQLx` pool, for tests that watch pools open and close.
    #[cfg(test)]
    pub(crate) async fn native_read_pool(&self) -> Result<sqlx::Pool<DB>> {
        let pools = self.entry.pools();
        let reader = pools.reader.as_ref().expect("the connection has a reader");
        reader
            .native_pool::<DB>(&self.entry, self.entry.config.read.as_ref())
            .await
    }

    fn uses_writer(&self, state: Option<&RoutingState>, force_write: bool) -> bool {
        force_write || state.is_none_or(|state| state.uses_writer(self.entry.config.sticky))
    }

    /// Check out a native `SQLx` connection from the writer's pool. Queries on it skip query
    /// listeners and sticky-read tracking.
    ///
    /// # Errors
    ///
    /// Returns an error when the configuration is invalid, the database can't be reached, the pool's
    /// acquire timeout passes, or the pool is closed. Inside a transaction open on this connection,
    /// it returns an error right away, because the native connection would work outside the
    /// transaction. Use [`Transaction::native`] there, or call this on
    /// [`outside_transaction`](Self::outside_transaction) for a connection beside it.
    pub async fn acquire(&self) -> Result<PoolConnection<DB>> {
        if self.joined(None)?.is_some() {
            return Err(crate::error::fail(format!(
                "database connection `{}` has a transaction open, and a native connection from its pool \
                     would work outside it; use `Transaction::native` for the transaction's connection, or \
                     `outside_transaction()` for one beside it",
                self.entry.name
            )));
        }
        self.lease().await?.into_native()
    }

    /// Lease a writer connection for the framework's own queries and transactions, which decide
    /// whether to join an open transaction before they lease.
    pub(super) async fn lease(&self) -> Result<Lease<DB>> {
        self.acquire_from(Side::Writer).await
    }

    async fn acquire_from(&self, side: Side<'_>) -> Result<Lease<DB>> {
        DB::acquire_from(self, side).await
    }

    /// Open a direct, non-pooled connection for transport-backed backends (such as `sqlx_wasi::WasiDb`).
    #[cfg(feature = "database-wasi")]
    pub(super) async fn acquire_direct(&self, side: Side<'_>) -> Result<Lease<DB>> {
        use sqlx::ConnectOptions as _;

        let raw_source = match side {
            Side::Reader(state) if !self.uses_writer(state, false) => self
                .entry
                .config
                .read
                .as_ref()
                .and_then(|endpoint| endpoint.hosts.first())
                .and_then(|host| match host {
                    crate::config::database::Host::Url(url) => Some(crate::config::database::Source::Url(url.clone())),
                    crate::config::database::Host::Address(_) => None,
                })
                .unwrap_or_else(|| self.entry.writer_source()),
            _ => self.entry.writer_source(),
        };
        let (source, run_init) = match raw_source {
            crate::config::database::Source::Url(ref url) => {
                let cached = self
                    .entry
                    .wasi_memory_options
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(url)
                    .cloned();
                if let Some(cached) = cached {
                    (crate::config::database::Source::Wasi(cached), false)
                } else if let Ok(parsed) = url.parse::<sqlx_wasi::WasiConnectOptions>()
                    && parsed.name() == ":memory:"
                {
                    let options = DB::options(
                        &crate::config::database::Source::Wasi(parsed.clone()),
                        &self.entry.base_path,
                        None,
                    )?;
                    let mut connection = options.connect().await?;
                    if !self.entry.config.init_sql.is_empty() {
                        DB::initialize(&mut connection, &self.entry.config.init_sql).await?;
                    }
                    let existing = {
                        let mut cache = self
                            .entry
                            .wasi_memory_options
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        if let Some(existing) = cache.get(url).cloned() {
                            Some(existing)
                        } else {
                            cache.insert(url.clone(), parsed);
                            None
                        }
                    };
                    if let Some(existing) = existing {
                        let options = DB::options(
                            &crate::config::database::Source::Wasi(existing),
                            &self.entry.base_path,
                            None,
                        )?;
                        let connection = options.connect().await?;
                        return Ok(Lease::direct(connection));
                    }
                    return Ok(Lease::direct(connection));
                } else {
                    (raw_source, true)
                }
            }
            other => (other, true),
        };
        let options = DB::options(&source, &self.entry.base_path, None)?;
        let mut connection = options.connect().await?;
        if run_init && !self.entry.config.init_sql.is_empty() {
            DB::initialize(&mut connection, &self.entry.config.init_sql).await?;
        }
        Ok(Lease::direct(connection))
    }

    /// Acquire from `side`'s pools. A lost connection replaces the pools and closes the old ones,
    /// which fails every wait on them, so a closed wait moves to the new pools...
    ///
    /// [`Backend::acquire_from`] calls it, so it's compiled in this crate once per backend.
    pub(super) async fn acquire_from_pools(&self, side: Side<'_>) -> Result<Lease<DB>> {
        let pools = self.entry.pools();
        let acquired = self.acquire_in(&pools, side).await;
        let current = self.entry.pools();
        match acquired {
            Err(error)
                if !Arc::ptr_eq(&pools, &current)
                    && matches!(error.downcast_ref::<sqlx::Error>(), Some(sqlx::Error::PoolClosed)) =>
            {
                self.acquire_in(&current, side).await
            }
            acquired => acquired,
        }
    }

    async fn acquire_in(&self, pools: &Pools, side: Side<'_>) -> Result<Lease<DB>> {
        let config = &self.entry.config;
        let (group, endpoint, state) = match (side, &pools.reader, &pools.outside_transaction) {
            (Side::Reader(state), Some(reader), _) => (reader, config.read.as_ref(), state),
            (_, _, Some(outside)) if self.outside_transaction => (outside, config.write.as_ref(), None),
            _ => (&pools.writer, config.write.as_ref(), None),
        };
        group.acquire::<DB>(&self.entry, endpoint, state).await
    }

    /// The open transaction level that this handle's queries join in the current task, if any.
    ///
    /// # Errors
    ///
    /// Fails when another task, such as the one that spawned this task, runs the transaction. A query
    /// there would take turns with the transaction's own queries and could outlive the transaction.
    pub(super) fn joined(&self, sql: Option<&str>) -> Result<Option<Joined<DB>>> {
        if self.outside_transaction {
            return Ok(None);
        }
        match super::callbacks::enclosing(self.entry.id) {
            Enclosing::Outside => Ok(None),
            Enclosing::Joins(frame) => Ok(Joined::from_frame(frame)),
            Enclosing::OtherTask => {
                let query = sql.map_or_else(|| "this query".to_owned(), |sql| format!("the query `{sql}`"));
                Err(crate::error::fail(format!(
                    "database connection `{}` has a transaction open in another task, such as the one that \
                         spawned this task, and {query} can't join it from here; await the work inside the \
                         transaction instead of spawning it, spawn it after the transaction, or use \
                         `task::background` to run it outside the transaction",
                    self.entry.name
                )))
            }
        }
    }

    /// Whether this task's queries on this handle join an open transaction.
    pub(super) fn in_transaction(&self) -> bool {
        matches!(self.joined(None), Ok(Some(_)))
    }

    /// How many attempts a transaction gets, and which errors retry it. Inside a pending transaction of
    /// this connection, it runs once in a savepoint, because a deadlock aborts the whole transaction.
    pub(super) fn retry_policy(&self, attempts: u32) -> (u32, fn(&Error) -> bool) {
        let attempts = if self.in_transaction() {
            attempts.min(1)
        } else {
            attempts
        };
        (attempts, DB::retryable)
    }

    pub(super) async fn acquire_read(&self, state: Option<&RoutingState>, force_write: bool) -> Result<Lease<DB>> {
        if self.entry.pools().reader.is_some() && !self.uses_writer(state, force_write) {
            return self.acquire_from(Side::Reader(state)).await;
        }
        self.lease().await
    }

    /// Begin a transaction on one writer connection, which you commit or roll back yourself.
    ///
    /// Queries on this connection that don't go through the transaction join it only while this task
    /// runs its [`scope`](Transaction::scope). Inside a transaction already open on this connection,
    /// this method begins a savepoint, which commits with the outer transaction. Inside another
    /// connection's transaction, it begins a separate transaction, whose after-commit work runs when
    /// that separate transaction commits. Dropping the returned future before it resolves discards
    /// the connection instead of returning it to the pool.
    ///
    /// # Errors
    ///
    /// Returns an error when a writer connection can't be acquired, the database can't begin the
    /// transaction, or a
    /// [`before_starting_transaction`](super::DatabaseManager::before_starting_transaction) guard
    /// rejects it. Also returns an error when another task, such as the one that spawned this
    /// one, runs a transaction open on this connection.
    pub async fn begin(&self) -> Result<Transaction<'static, DB>> {
        DB::begin_root(self).await
    }

    /// Begin a transaction, or a savepoint inside a joined one. [`Backend`]'s sealed `begin_root` calls it, so
    /// it's compiled in this crate once per backend, like [`Transaction::begin_level`].
    pub(super) async fn begin_transaction(&self) -> Result<Transaction<'static, DB>> {
        if let Some(joined) = self.joined(None)? {
            self.entry.before_transaction(joined.pinned.depth)?;
            let frame = Arc::clone(&joined.frame);
            return Transaction::new(self.clone(), joined.pinned, Some(frame)).await;
        }
        self.entry.before_transaction(0)?;
        for attempt in 0..2 {
            let result = Transaction::new(self.clone(), super::transaction::share(self.lease().await?), None).await;
            match result {
                Err(error) if attempt == 0 && super::is_lost_connection(&error) => self.disconnect(),
                result => return result,
            }
        }
        unreachable!("the second begin attempt always returns")
    }

    /// Run `callback` in a transaction on this connection's writer, returning the callback's value.
    ///
    /// The transaction commits when the callback returns `Ok`, and rolls back when it returns an
    /// error. Queries on this connection that don't go through `tx` join the transaction while the
    /// callback runs. Inside a transaction already open on this connection, the callback runs in a
    /// savepoint. Dropping the returned future before it finishes rolls the transaction back.
    ///
    /// ```no_run
    /// # #[cfg(feature = "database-sqlite")]
    /// # async fn example(connection: laravel::db::Connection<laravel::db::sqlx::Sqlite>) -> laravel::Result<()> {
    /// connection
    ///     .transaction(async |tx| {
    ///         tx.query("UPDATE accounts SET balance = balance - ? WHERE id = ?")
    ///             .bind(25_i64)
    ///             .bind(1_i64)
    ///             .update()
    ///             .await?;
    ///
    ///         tx.query("UPDATE accounts SET balance = balance + ? WHERE id = ?")
    ///             .bind(25_i64)
    ///             .bind(2_i64)
    ///             .update()
    ///             .await?;
    ///
    ///         Ok(())
    ///     })
    ///     .await?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns the callback's error after rolling back. Also returns an error when the transaction
    /// can't begin, commit, or roll back, or when [`after_commit`](super::after_commit) work fails
    /// after the commit, as an [`AfterCommitError`](super::AfterCommitError).
    pub async fn transaction<T, F>(&self, callback: F) -> Result<T>
    where
        F: AsyncFnOnce(&mut Transaction<'_, DB>) -> Result<T>,
    {
        super::transaction::run_once(self.begin(), callback).await
    }

    /// Run `callback` in a transaction, and run it again from the start when the database cancels the
    /// transaction for a deadlock, a serialization failure, or a lock it can't get.
    ///
    /// `attempts` counts the first attempt and must be at least 1. Each failed attempt rolls back and
    /// discards its after-commit work. The next attempt then calls a fresh clone of `callback` right
    /// away, without a delay.
    ///
    /// A deadlock aborts the whole transaction, so only the outermost transaction can retry. Inside
    /// a transaction already open on this connection, the callback runs once in a savepoint. Inside
    /// another connection's transaction, retries still work, because this transaction commits on its
    /// own.
    ///
    /// These errors retry:
    ///
    /// - PostgreSQL serialization failures and deadlocks, `40001` and `40P01`.
    /// - MySQL and MariaDB deadlocks, lock wait timeouts, and rows changed since a consistent read,
    ///   `1213`, `1205`, and `1020`.
    /// - SQLite's `BUSY` and `LOCKED` errors.
    ///
    /// Constraint violations, lost connections, and the callback's own errors don't retry.
    ///
    /// ```no_run
    /// # #[cfg(feature = "database-sqlite")]
    /// # async fn example(connection: laravel::db::Connection<laravel::db::sqlx::Sqlite>) -> laravel::Result<()> {
    /// connection
    ///     .transaction_with_attempts(3, async |tx| {
    ///         tx.query("UPDATE accounts SET balance = balance + 1 WHERE id = ?")
    ///             .bind(1_i64)
    ///             .update()
    ///             .await?;
    ///
    ///         Ok(())
    ///     })
    ///     .await?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error when `attempts` is 0, an error doesn't retry, the last attempt fails, or a
    /// rollback fails. A commit that succeeded never retries, even when its after-commit work fails.
    /// Keep side effects that can't run twice out of `callback`, or register them with
    /// [`after_commit`](super::after_commit).
    pub async fn transaction_with_attempts<T, F>(&self, attempts: u32, callback: F) -> Result<T>
    where
        F: AsyncFnOnce(&mut Transaction<'_, DB>) -> Result<T> + Clone,
    {
        let (attempts, retryable) = self.retry_policy(attempts);
        super::transaction::run(attempts, || self.begin(), callback, retryable).await
    }

    /// Send this connection's reads to the writer for the rest of the current request or command.
    /// Returns `self` for chaining.
    ///
    /// Passing `false` removes the override, but sticky writes and open transactions still send reads
    /// to the writer.
    ///
    /// # Panics
    ///
    /// Panics outside an application context. Call a query's `use_write_connection` there instead.
    #[track_caller]
    pub fn use_write_connection_when_reading(&self, value: bool) -> &Self {
        let state = crate::context::Context::expect("db::Connection::use_write_connection_when_reading")
            .database_routing(self.entry.id);
        state.force_write.store(value, Ordering::Release);
        self
    }

    /// Return whether a write on this connection has run in the current request or command, which
    /// sends later reads to the writer when the connection is `sticky`. Returns `false` outside an
    /// application context.
    #[must_use]
    pub fn has_modified_records(&self) -> bool {
        self.entry
            .routing()
            .is_some_and(|state| state.modified.load(Ordering::Acquire))
    }

    /// Set whether the current request or command has written to this connection. Pass `true` after
    /// a native `SQLx` write, so sticky reads see it, or `false` to send reads to replicas again.
    ///
    /// # Panics
    ///
    /// Panics outside an application context.
    #[track_caller]
    pub fn set_record_modification_state(&self, value: bool) {
        let state = crate::context::Context::expect("db::Connection::set_record_modification_state")
            .database_routing(self.entry.id);
        state.modified.store(value, Ordering::Release);
    }

    /// Close the connection's reader and writer pools.
    ///
    /// Every handle opens new pools on its next query, and connections already checked out, such as
    /// an open transaction's, may finish. Read routing state doesn't change.
    pub fn disconnect(&self) {
        self.entry.disconnect();
    }

    /// Close the connection's pools and wait until their checked-out connections are returned.
    ///
    /// Afterward, queries through every handle fail until a call to [`disconnect`](Self::disconnect)
    /// lets them open new pools.
    pub async fn close(&self) {
        self.entry.pools().close().await;
    }

    /// Start a raw SQL query with the backend's own placeholders, `$1` on PostgreSQL and `?` on MySQL
    /// and SQLite. Bind a value for each with [`Query::bind`].
    ///
    /// The method that runs the query decides whether it reads from a replica or the writer. Wrap SQL
    /// built at run time in [`AssertSqlSafe`](sqlx::AssertSqlSafe), and never build it from user
    /// input. Prefer [`db::query!`](super::query!), which writes the placeholders for you.
    #[track_caller]
    pub fn query(&self, sql: impl sqlx::SqlSafeStr) -> Query<'static, DB> {
        Query::new(Source::Connection(self.clone()), sql)
    }

    /// Return the writer's version string, such as `8.4.3` on MySQL. Each call runs a query.
    ///
    /// # Errors
    ///
    /// Returns an error when the query fails, or the server returns no version.
    pub async fn server_version(&self) -> Result<String>
    where
        for<'s> &'s mut DB::Connection: sqlx::Executor<'s, Database = DB>,
        DB::Arguments: sqlx::IntoArguments<DB>,
        String: for<'r> sqlx::Decode<'r, DB> + sqlx::Type<DB>,
        usize: sqlx::ColumnIndex<DB::Row>,
    {
        let sql = match DB::DRIVER {
            Driver::Sqlite => "SELECT sqlite_version()",
            Driver::Postgres | Driver::MySql | Driver::MariaDb => "SELECT version()",
        };
        self.query(sql)
            .use_write_connection()
            .scalar()
            .await?
            .ok_or_else(|| crate::error::fail("database server returned no version"))
    }
}

impl<DB: Backend> Clone for Connection<DB> {
    fn clone(&self) -> Self {
        Self {
            entry: Arc::clone(&self.entry),
            outside_transaction: self.outside_transaction,
            backend: std::marker::PhantomData,
        }
    }
}

impl<DB: Backend> fmt::Debug for Connection<DB> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connection")
            .field("name", &self.entry.name)
            .field("backend", &DB::NAME)
            .finish()
    }
}

impl<DB: Backend> Connection<DB> {
    /// Begin a transaction on its own writer connection with foreign key checks off. Returns the
    /// checks to restore once the transaction ends, or `None` when they were off. Inside a pending
    /// transaction of this connection, checks can't change, so this begins a savepoint and returns
    /// `None`.
    #[cfg(any(feature = "database-mysql", feature = "database-sqlite", feature = "database-wasi"))]
    pub(super) async fn begin_without_foreign_keys(
        &self,
    ) -> Result<(Transaction<'static, DB>, Option<super::transaction::ForeignKeysOff<DB>>)>
    where
        DB: super::transaction::ForeignKeyChecks,
    {
        if self.joined(None)?.is_some() {
            return Ok((self.begin().await?, None));
        }
        self.entry.before_transaction(0)?;
        let pinned = super::transaction::share(self.lease().await?);
        let off = super::transaction::ForeignKeysOff::turn_off(&pinned).await?;
        // Erased like the transactions `Backend::begin_root` begins.
        let begun: futures_util::future::BoxFuture<'_, Result<Transaction<'static, DB>>> =
            Box::pin(Transaction::new(self.clone(), pinned, None));
        Ok((begun.await?, off))
    }
}
