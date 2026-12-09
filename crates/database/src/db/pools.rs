//! Connection pooling, read/write endpoint routing, and test-connection pinning.

use std::borrow::Cow;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use futures_util::future::join_all;
use laravel_rt::Instant;
use tokio::sync::{Notify, OnceCell, OwnedSemaphorePermit, Semaphore};

use crate::config::database::{ConnectionConfig, Endpoint, Host as EndpointHost, Source};
use crate::db::{Driver, SqlStr};
use crate::error::ErrorInternals as _;
use crate::{Error, Result};

use super::Entry;
use super::driver::{DatabaseError, DriverConn, DriverOptions};
use super::routing::RoutingState;

/// How long a pooled connection may sit idle before it's pinged on checkout.
const PING_IDLE_AFTER: Duration = Duration::from_mins(1);

/// How long a test waits for its one connection, which only an unfinished transaction or query
/// can hold.
const TEST_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(5);

const CHECKOUT_SAVEPOINT: &str = "SAVEPOINT laravel_checkout";
const CHECKOUT_RELEASE: &str = "RELEASE SAVEPOINT laravel_checkout";
const CHECKOUT_ROLLBACK: &str = "ROLLBACK TO SAVEPOINT laravel_checkout; RELEASE SAVEPOINT laravel_checkout";

struct IdleConn {
    conn: DriverConn,
    created_at: Instant,
    idle_since: Instant,
    needs_checkout_reset: bool,
    pending_rollback_to: Option<usize>,
}

struct PoolState {
    idle: Vec<IdleConn>,
    /// Connections currently checked out as [`Lease`]s.
    checked_out: usize,
    /// Connections currently closing asynchronously.
    in_flight_closes: usize,
    closed: bool,
}

/// A single-host connection pool managing [`DriverConn`] instances directly.
pub(crate) struct Pool {
    options: DriverOptions,
    init_sql: Arc<Vec<SqlStr>>,
    acquire_timeout: Duration,
    idle_timeout: Option<Duration>,
    max_lifetime: Option<Duration>,
    test_pinned: bool,
    test_begin_immediate: bool,
    pg_checkout_savepoint: bool,
    sqlite_in_memory: bool,
    permits: Arc<Semaphore>,
    state: Mutex<PoolState>,
    drained: Notify,
}

#[derive(Clone, Copy)]
enum TestMode {
    Off,
    Pinned { slot: bool },
}

impl Pool {
    fn new(
        options: DriverOptions,
        init_sql: Arc<Vec<SqlStr>>,
        max_connections: u32,
        acquire_timeout: Duration,
        idle_timeout: Option<Duration>,
        max_lifetime: Option<Duration>,
        test_mode: TestMode,
    ) -> Arc<Self> {
        let (test_pinned, test_slot) = match test_mode {
            TestMode::Off => (false, false),
            TestMode::Pinned { slot } => (true, slot),
        };
        let pg_checkout_savepoint = test_pinned && options.driver() == Driver::Postgres;
        // A slot's previous SQLite connection can still be closing. Wait for the writer at BEGIN:
        // SQLite can't wait when the claim upgrades a read transaction to a write transaction.
        let test_begin_immediate = test_pinned && test_slot && options.driver() == Driver::Sqlite;
        let sqlite_in_memory = match &options {
            #[cfg(feature = "database-sqlite")]
            DriverOptions::Sqlite(sqlite) => sqlite.in_memory && !sqlite.shared_cache,
            #[cfg(feature = "database-wasi")]
            DriverOptions::Wasi(wasi) => wasi.name() == ":memory:" || wasi.name() == "memory",
            #[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
            _ => false,
        };
        let pool = Arc::new(Self {
            options,
            init_sql,
            acquire_timeout,
            idle_timeout,
            max_lifetime,
            test_pinned,
            test_begin_immediate,
            pg_checkout_savepoint,
            sqlite_in_memory,
            permits: Arc::new(Semaphore::new(max_connections as usize)),
            state: Mutex::new(PoolState {
                idle: Vec::new(),
                checked_out: 0,
                in_flight_closes: 0,
                closed: false,
            }),
            drained: Notify::new(),
        });

        if !test_pinned
            && (idle_timeout.is_some() || max_lifetime.is_some())
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn(reap_idle(Arc::downgrade(&pool)));
        }

        pool
    }

    fn state(&self) -> MutexGuard<'_, PoolState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn size(&self) -> usize {
        let state = self.state();
        state.idle.len() + state.checked_out
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.state().closed
    }

    fn is_drained(&self) -> bool {
        let state = self.state();
        state.closed && state.idle.is_empty() && state.checked_out == 0 && state.in_flight_closes == 0
    }

    fn is_expired(&self, entry: &IdleConn, now: Instant) -> bool {
        !self.test_pinned
            && (self
                .idle_timeout
                .is_some_and(|limit| now.saturating_duration_since(entry.idle_since) >= limit)
                || self
                    .max_lifetime
                    .is_some_and(|limit| now.saturating_duration_since(entry.created_at) >= limit))
    }

    fn finish_closes(&self, count: usize) {
        let notify = {
            let mut state = self.state();
            state.in_flight_closes = state.in_flight_closes.saturating_sub(count);
            state.closed && state.checked_out == 0 && state.in_flight_closes == 0
        };
        if notify {
            self.drained.notify_waiters();
        }
    }

    fn spawn_close(self: &Arc<Self>, conns: Vec<DriverConn>) {
        if conns.is_empty() {
            return;
        }
        let count = conns.len();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let pool = Arc::clone(self);
            runtime.spawn(async move {
                join_all(conns.into_iter().map(DriverConn::close)).await;
                pool.finish_closes(count);
            });
        } else {
            drop(conns);
            self.finish_closes(count);
        }
    }

    fn retire(self: &Arc<Self>) {
        let to_close = {
            let mut state = self.state();
            state.closed = true;
            self.permits.close();
            let conns: Vec<DriverConn> = state.idle.drain(..).map(|entry| entry.conn).collect();
            state.in_flight_closes += conns.len();
            conns
        };
        self.spawn_close(to_close);
        self.drained.notify_waiters();
    }

    async fn close(&self) {
        self.permits.close();
        loop {
            let (to_close, waiting) = {
                let mut state = self.state();
                state.closed = true;
                let conns: Vec<DriverConn> = state.idle.drain(..).map(|entry| entry.conn).collect();
                (conns, state.checked_out > 0 || state.in_flight_closes > 0)
            };
            if !to_close.is_empty() {
                join_all(to_close.into_iter().map(DriverConn::close)).await;
            }
            if !waiting {
                break;
            }
            let notified = self.drained.notified();
            {
                let state = self.state();
                if state.checked_out == 0 && state.in_flight_closes == 0 {
                    continue;
                }
            }
            notified.await;
        }
    }

    fn sweep_expired(&self) -> Vec<DriverConn> {
        let now = Instant::now();
        let mut state = self.state();
        if state.closed {
            return state.idle.drain(..).map(|e| e.conn).collect();
        }
        let mut expired = Vec::new();
        let mut kept = Vec::with_capacity(state.idle.len());
        for entry in state.idle.drain(..) {
            if entry.conn.is_closed() || self.is_expired(&entry, now) {
                expired.push(entry.conn);
            } else {
                kept.push(entry);
            }
        }
        state.idle = kept;
        expired
    }

    async fn acquire(self: &Arc<Self>, deadline: tokio::time::Instant) -> std::result::Result<Lease, DatabaseError> {
        if self.is_closed() {
            return Err(DatabaseError::PoolClosed);
        }

        let permit = tokio::time::timeout_at(deadline, Arc::clone(&self.permits).acquire_owned())
            .await
            .map_err(|_| DatabaseError::PoolTimedOut)?
            .map_err(|_| DatabaseError::PoolClosed)?;

        loop {
            let popped = {
                let mut state = self.state();
                if state.closed {
                    return Err(DatabaseError::PoolClosed);
                }
                state.idle.pop()
            };

            let Some(mut entry) = popped else {
                break;
            };

            let now = Instant::now();
            if entry.conn.is_closed() || self.is_expired(&entry, now) {
                entry.conn.close().await;
                continue;
            }

            if self.pg_checkout_savepoint && entry.needs_checkout_reset {
                if entry.conn.execute_simple(CHECKOUT_RELEASE).await.is_err() {
                    let _ = entry.conn.execute_simple(CHECKOUT_ROLLBACK).await;
                }
                let _ = entry.conn.execute_simple(CHECKOUT_SAVEPOINT).await;
            } else if let Some(depth) = entry.pending_rollback_to {
                if depth == 0 {
                    // Roll back in place so closing doesn't destroy a private in-memory SQLite database.
                    let _ = entry.conn.execute_simple("ROLLBACK").await;
                } else {
                    let sql = super::transaction::rollback_savepoint_sql(depth);
                    if entry.conn.execute_simple(&sql).await.is_err() {
                        entry.conn.close().await;
                        if self.test_pinned {
                            return Err(DatabaseError::Protocol(
                                "failed to roll back abandoned transaction on pinned test connection".into(),
                            ));
                        }
                        continue;
                    }
                }
            }

            if !self.test_pinned
                && now.saturating_duration_since(entry.idle_since) > PING_IDLE_AFTER
                && entry.conn.ping().await.is_err()
            {
                entry.conn.close().await;
                continue;
            }

            return Ok(self.checkout(entry.conn, entry.created_at, permit));
        }

        let mut conn = DriverConn::connect(&self.options, deadline).await?;
        for statement in self.init_sql.iter() {
            if let Err(error) = conn.execute_simple(statement.as_str()).await {
                conn.close().await;
                return Err(error);
            }
        }
        if self.test_pinned {
            let begin = if self.test_begin_immediate {
                "BEGIN IMMEDIATE"
            } else {
                "BEGIN"
            };
            if let Err(error) = conn.execute_simple(begin).await {
                conn.close().await;
                return Err(error);
            }
        }
        if self.pg_checkout_savepoint
            && let Err(error) = conn.execute_simple(CHECKOUT_SAVEPOINT).await
        {
            conn.close().await;
            return Err(error);
        }

        if self.is_closed() {
            conn.close().await;
            return Err(DatabaseError::PoolClosed);
        }

        Ok(self.checkout(conn, Instant::now(), permit))
    }

    fn checkout(self: &Arc<Self>, conn: DriverConn, created_at: Instant, permit: OwnedSemaphorePermit) -> Lease {
        self.state().checked_out += 1;
        Lease {
            conn: Some(Box::new(conn)),
            pool: Arc::clone(self),
            _permit: permit,
            created_at,
            clean: AtomicBool::new(false),
            close_on_drop: false,
            base_tx_depth: usize::from(self.test_pinned),
            pending_rollback_to: None,
        }
    }
}

async fn reap_idle(pool: Weak<Pool>) {
    loop {
        let interval = {
            let Some(pool) = pool.upgrade() else {
                return;
            };
            if pool.is_closed() {
                return;
            }
            let base = pool
                .idle_timeout
                .or(pool.max_lifetime)
                .unwrap_or(Duration::from_secs(30));
            (base / 2).clamp(Duration::from_secs(1), Duration::from_secs(30))
        };
        tokio::time::sleep(interval).await;
        let Some(pool) = pool.upgrade() else {
            return;
        };
        if pool.is_closed() {
            return;
        }
        let expired = pool.sweep_expired();
        if !expired.is_empty() {
            join_all(expired.into_iter().map(DriverConn::close)).await;
        }
    }
}

/// A connection checked out from a [`Pool`]. Once marked clean, dropping it returns the connection
/// to the pool's idle stack; otherwise it's closed and discarded (except for healthy pinned test
/// connections, which stay alive for the test's transaction).
pub(crate) struct Lease {
    conn: Option<Box<DriverConn>>,
    pool: Arc<Pool>,
    _permit: OwnedSemaphorePermit,
    created_at: Instant,
    clean: AtomicBool,
    close_on_drop: bool,
    base_tx_depth: usize,
    pending_rollback_to: Option<usize>,
}

impl std::fmt::Debug for Lease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Lease")
            .field("clean", &self.clean.load(Ordering::Relaxed))
            .field("close_on_drop", &self.close_on_drop)
            .field("base_tx_depth", &self.base_tx_depth)
            .finish_non_exhaustive()
    }
}

impl Lease {
    /// Mark the connection free of unread results and open transactions, after a statement ran to completion.
    pub(crate) fn mark_clean(&mut self) {
        self.clean.store(true, Ordering::Release);
    }

    /// Borrow the underlying driver connection alongside the clean-boundary flag for streaming cursors.
    pub(crate) fn conn_and_clean(&mut self) -> (&mut DriverConn, &AtomicBool) {
        (
            self.conn
                .as_deref_mut()
                .expect("a lease holds its connection until dropped"),
            &self.clean,
        )
    }

    /// Close the connection when the lease drops instead of returning it to the pool.
    pub(crate) fn close_on_drop(&mut self) {
        self.clean.store(false, Ordering::Release);
        self.close_on_drop = true;
    }

    /// Discard the connection on drop to roll back an abandoned root transaction, except on private
    /// in-memory SQLite where closing would destroy the database (there, queue a `ROLLBACK` instead).
    pub(crate) fn rollback_root_on_drop(&mut self) {
        if self.pool.sqlite_in_memory {
            self.set_pending_rollback(0);
        } else {
            self.close_on_drop();
        }
    }

    /// Number of ambient transaction levels opened by the pool itself (`1` for a pinned test connection, `0` otherwise).
    pub(crate) const fn base_tx_depth(&self) -> usize {
        self.base_tx_depth
    }

    /// Record a savepoint depth that must be rolled back before the next checkout uses this pinned connection.
    pub(crate) fn set_pending_rollback(&mut self, depth: usize) {
        self.pending_rollback_to = Some(match self.pending_rollback_to {
            Some(existing) => existing.min(depth),
            None => depth,
        });
    }
}

impl Deref for Lease {
    type Target = DriverConn;

    fn deref(&self) -> &Self::Target {
        self.conn
            .as_deref()
            .expect("a lease holds its connection until dropped")
    }
}

impl DerefMut for Lease {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.conn
            .as_deref_mut()
            .expect("a lease holds its connection until dropped")
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let Some(conn) = self.conn.take().map(|boxed| *boxed) else {
            return;
        };

        let mut discard = None;
        let notify;
        {
            let mut state = self.pool.state();
            state.checked_out = state.checked_out.saturating_sub(1);
            let is_clean = self.clean.load(Ordering::Acquire);
            let reusable = !state.closed
                && !self.close_on_drop
                && !conn.is_closed()
                && (is_clean || self.pool.test_pinned || self.pool.sqlite_in_memory);

            if reusable {
                state.idle.push(IdleConn {
                    conn,
                    created_at: self.created_at,
                    idle_since: Instant::now(),
                    needs_checkout_reset: self.pool.pg_checkout_savepoint,
                    pending_rollback_to: self.pending_rollback_to,
                });
            } else {
                state.in_flight_closes += 1;
                discard = Some(conn);
            }

            notify = state.closed && state.checked_out == 0 && state.in_flight_closes == 0;
        }

        if let Some(conn) = discard {
            self.pool.spawn_close(vec![conn]);
        }
        if notify {
            self.pool.drained.notify_waiters();
        }
    }
}

#[derive(Default)]
pub(super) struct Lifecycle(Mutex<Resources>);

#[derive(Default)]
struct Resources {
    closed: bool,
    pools: Vec<Arc<Vec<Arc<Pool>>>>,
}

impl Lifecycle {
    fn register(&self, pools: &Arc<Vec<Arc<Pool>>>) -> Result<()> {
        let accepted = {
            let mut resources = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            if resources.closed {
                false
            } else {
                resources
                    .pools
                    .retain(|group| !group.iter().all(|pool| pool.is_drained()));
                resources.pools.push(Arc::clone(pools));
                true
            }
        };
        if !accepted {
            for pool in pools.iter() {
                pool.retire();
            }
            return Err(DatabaseError::PoolClosed.into());
        }
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).closed
    }

    pub(super) fn shutdown(&self) -> impl Future<Output = ()> + Send + use<> {
        let groups = {
            let mut resources = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            resources.closed = true;
            resources.pools.clone()
        };
        for group in &groups {
            for pool in group.iter() {
                pool.retire();
            }
        }
        async move {
            let futs = groups.iter().flat_map(|group| group.iter().map(|pool| pool.close()));
            join_all(futs).await;
        }
    }
}

/// How a connection's pools connect.
#[derive(Clone)]
pub(super) enum Mode {
    /// As the connection's configuration says.
    Configured,
    /// For a test that refreshes the database: one physical connection per pool, never replaced,
    /// to `database` instead of the configured one when it's set. When `pinned`, the connection
    /// begins a transaction as it connects and never commits it.
    Test {
        database: Option<Arc<Source>>,
        pinned: bool,
    },
}

impl Mode {
    /// The database that replaces the connection's configured one.
    pub(super) fn database(&self) -> Option<&Source> {
        match self {
            Self::Test { database, .. } => database.as_deref(),
            Self::Configured => None,
        }
    }
}

pub(super) struct Pools {
    pub(super) writer: Group,
    /// Readers, when the configuration names them. Reads use the writer otherwise.
    pub(super) reader: Option<Group>,
    /// A connection of their own for handles outside the transaction, which a pinned writer's one
    /// connection can't give them while a transaction holds it. SQLite has none, so those handles
    /// use the writer.
    pub(super) outside_transaction: Option<Group>,
}

impl Pools {
    pub(super) fn new(mode: Mode, config: &ConnectionConfig) -> Self {
        let reader = (matches!(mode, Mode::Configured) && config.read.is_some()).then(|| Group::new(mode.clone()));
        let outside_transaction = (matches!(mode, Mode::Test { pinned: true, .. }) && !is_sqlite(&config.source))
            .then(|| Group::new(mode.clone()));
        Self {
            writer: Group::new(mode),
            reader,
            outside_transaction,
        }
    }

    pub(super) const fn mode(&self) -> &Mode {
        &self.writer.mode
    }

    fn groups(&self) -> impl Iterator<Item = &Group> {
        [
            Some(&self.writer),
            self.reader.as_ref(),
            self.outside_transaction.as_ref(),
        ]
        .into_iter()
        .flatten()
    }

    pub(super) fn retire(&self) {
        self.groups().for_each(Group::retire);
    }

    pub(super) async fn close(&self) {
        self.retire();
        for group in self.groups() {
            if let Some(pools) = group.pools.get() {
                join_all(pools.iter().map(|pool| pool.close())).await;
            }
        }
    }
}

pub(super) struct Group {
    id: u64,
    mode: Mode,
    pools: OnceCell<Arc<Vec<Arc<Pool>>>>,
    preferred: AtomicUsize,
    retired: AtomicBool,
}

impl Group {
    fn new(mode: Mode) -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(1);
        Self {
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            mode,
            pools: OnceCell::new(),
            preferred: AtomicUsize::new(0),
            retired: AtomicBool::new(false),
        }
    }

    async fn pools(&self, entry: &Entry, endpoint: Option<&Endpoint>) -> Result<&Arc<Vec<Arc<Pool>>>> {
        if entry.lifecycle.is_closed() || self.retired.load(Ordering::Acquire) {
            return Err(DatabaseError::PoolClosed.into());
        }
        let pools = self
            .pools
            .get_or_try_init(|| async {
                let pools = Arc::new(lazy_pools(entry, endpoint, &self.mode)?);
                entry.lifecycle.register(&pools)?;
                Ok::<_, Error>(pools)
            })
            .await?;

        if self.retired.load(Ordering::Acquire) || entry.lifecycle.is_closed() {
            for pool in pools.iter() {
                pool.retire();
            }
            return Err(DatabaseError::PoolClosed.into());
        }

        Ok(pools)
    }

    fn preferred(&self, state: Option<&RoutingState>, count: usize) -> Result<usize> {
        let Some(state) = state else {
            return Ok(self.preferred.load(Ordering::Acquire));
        };
        let mut reader = state.reader.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((id, index)) = *reader
            && id == self.id
        {
            return Ok(index);
        }
        let index = random_index(count)?;
        *reader = Some((self.id, index));
        Ok(index)
    }

    pub(super) async fn acquire(
        &self,
        entry: &Entry,
        endpoint: Option<&Endpoint>,
        state: Option<&RoutingState>,
    ) -> Result<Lease> {
        let pools = self.pools(entry, endpoint).await?;
        let start = self.preferred(state, pools.len())?;
        let mut last_error = DatabaseError::PoolClosed;
        let mut last_pool: Option<&Arc<Pool>> = None;

        for offset in 0..pools.len() {
            let index = (start + offset) % pools.len();
            let timeout = pools[index].acquire_timeout;
            let deadline = tokio::time::Instant::now() + timeout;
            match pools[index].acquire(deadline).await {
                Ok(lease) => {
                    if let Some(state) = state {
                        *state.reader.lock().unwrap_or_else(PoisonError::into_inner) = Some((self.id, index));
                    } else {
                        self.preferred.store(index, Ordering::Release);
                    }
                    return Ok(lease);
                }
                Err(error) => {
                    last_error = error;
                    last_pool = Some(&pools[index]);
                }
            }
            if self.retired.load(Ordering::Acquire) {
                break;
            }
        }

        let held = pools.iter().any(|pool| pool.size() > 0);
        let context = if last_error.is_connection_refused() {
            match last_pool.and_then(|pool| pool.options.endpoint_display()) {
                Some(address) => format!(
                    "couldn't connect to database `{}` at `{address}`; make sure the database server is running",
                    entry.name
                ),
                None => format!(
                    "couldn't connect to database `{}`; make sure the database server is running",
                    entry.name
                ),
            }
        } else if matches!(self.mode, Mode::Test { .. }) && held && matches!(last_error, DatabaseError::PoolTimedOut) {
            format!(
                "couldn't acquire a connection to database `{}`: a test that refreshes the database runs on \
                 one connection, and an unfinished transaction or query is holding it",
                entry.name
            )
        } else {
            format!("couldn't acquire a connection to database `{}`", entry.name)
        };
        Err(crate::Error::wrap(last_error, context))
    }

    fn retire(&self) {
        self.retired.store(true, Ordering::Release);
        if let Some(pools) = self.pools.get() {
            for pool in pools.iter() {
                pool.retire();
            }
        }
    }
}

fn lazy_pools(entry: &Entry, endpoint: Option<&Endpoint>, mode: &Mode) -> Result<Vec<Arc<Pool>>> {
    let config = &entry.config;
    let expected = entry.driver;
    let targets = match mode.database() {
        Some(database) => vec![(Cow::Borrowed(database), None)],
        None => shuffled_targets(&config.source, endpoint)?,
    };

    if config.max_connections == 0 {
        return Err(crate::error::fail(
            "database `max_connections` must be greater than zero",
        ));
    }
    if config.time_precision > 6 {
        return Err(crate::error::fail(format!(
            "database `time_precision` must be 6 or less, not {}: databases keep at most microseconds",
            config.time_precision
        )));
    }

    let statements = Arc::new(config.init_sql.clone());
    targets
        .into_iter()
        .map(|(source, host)| {
            let options = DriverOptions::resolve(&source, &entry.base_path, host)?;
            if !DriverOptions::same_backend(options.driver(), expected) {
                return Err(crate::error::fail(format!(
                    "database endpoint for `{}` doesn't use {}",
                    entry.name, expected
                )));
            }
            let pool = match mode {
                Mode::Configured => Pool::new(
                    options,
                    Arc::clone(&statements),
                    config.max_connections,
                    *config.acquire_timeout,
                    config.idle_timeout.map(Duration::from),
                    config.max_lifetime.map(Duration::from),
                    TestMode::Off,
                ),
                Mode::Test { database, pinned } => Pool::new(
                    options,
                    Arc::clone(&statements),
                    1,
                    (*config.acquire_timeout).min(TEST_ACQUIRE_TIMEOUT),
                    None,
                    None,
                    if *pinned {
                        TestMode::Pinned {
                            slot: database.is_some(),
                        }
                    } else {
                        TestMode::Off
                    },
                ),
            };
            Ok(pool)
        })
        .collect()
}

fn is_sqlite(source: &Source) -> bool {
    DriverOptions::detect_driver(source) == Some(Driver::Sqlite)
}

fn shuffled_targets<'a>(
    source: &'a Source,
    endpoint: Option<&'a Endpoint>,
) -> Result<Vec<(Cow<'a, Source>, Option<&'a str>)>> {
    let mut targets: Vec<_> = match endpoint {
        Some(endpoint) if !endpoint.hosts.is_empty() => endpoint
            .hosts
            .iter()
            .map(|host| match host {
                EndpointHost::Address(address) => (Cow::Borrowed(source), Some(address.as_str())),
                EndpointHost::Url(url) => (Cow::Owned(Source::Url(url.clone())), None),
            })
            .collect(),
        _ => vec![(Cow::Borrowed(source), None)],
    };
    for last in (1..targets.len()).rev() {
        targets.swap(last, random_index(last + 1)?);
    }

    Ok(targets)
}

fn random_index(count: usize) -> Result<usize> {
    if count == 1 {
        return Ok(0);
    }
    let mut bytes = [0; size_of::<usize>()];
    getrandom::fill(&mut bytes).map_err(|_| crate::error::fail("couldn't randomize database hosts"))?;
    Ok(usize::from_ne_bytes(bytes) % count)
}
