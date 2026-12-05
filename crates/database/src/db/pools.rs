#![cfg_attr(
    not(any(
        feature = "database-sqlite",
        feature = "database-postgres",
        feature = "database-mysql"
    )),
    allow(dead_code)
)]

use std::any::Any;
use std::borrow::Cow;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use futures_util::future::{BoxFuture, join_all};
use laravel_rt::Instant;
use sqlx::pool::{PoolConnection, PoolOptions};
use sqlx::{ConnectOptions as _, Connection as _, Pool, SqlStr};
use sqlx_core::transaction::TransactionManager;
use tokio::sync::{OnceCell, OwnedSemaphorePermit, Semaphore};

use crate::config::database::{ConnectionConfig, Endpoint, Host as EndpointHost, Source};
use crate::{Error, Result};

use super::routing::RoutingState;
use super::{Backend, Driver, Entry};

trait ManagedPools: Any + Send + Sync {
    fn retire(&self);
    fn close(&self) -> BoxFuture<'_, ()>;
    fn drained(&self) -> bool;
}

impl<DB: Backend> ManagedPools for Vec<Host<DB>> {
    fn retire(&self) {
        for Host { pool, parking, .. } in self {
            let closing = pool.is_closed();
            // Initiate closure even if there is no runtime available to await the drain...
            drop(pool.close());
            if let Some(parking) = parking {
                parking.close();
            }
            if !closing && let Ok(runtime) = tokio::runtime::Handle::try_current() {
                let pool = pool.clone();
                runtime.spawn(async move { pool.close().await });
            }
        }
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {
            join_all(self.iter().map(|host| {
                let close = host.pool.close();
                if let Some(parking) = &host.parking {
                    parking.close();
                }
                close
            }))
            .await;
        })
    }

    fn drained(&self) -> bool {
        self.iter().all(|host| host.pool.is_closed() && host.pool.size() == 0)
    }
}

/// One host's `SQLx` pool, and the connections parked in front of it.
pub(super) struct Host<DB: Backend> {
    pool: Pool<DB>,
    /// `None` for a test's pool, whose checkout and release hooks run on every query.
    parking: Option<Arc<Parking<DB>>>,
    /// The host's connect options at each address its name resolves to, when there are several.
    addresses: Arc<[<DB::Connection as sqlx::Connection>::Options]>,
    /// Which of `addresses` the pool connects to.
    address: Arc<AtomicUsize>,
}

impl<DB: Backend> Host<DB> {
    fn attempt(&self) -> super::addresses::Attempt {
        super::addresses::Attempt::new(&self.address)
    }

    fn next_address(&self, error: &sqlx::Error, attempt: &mut super::addresses::Attempt) -> bool {
        is_connection_refused(error) && super::addresses::next(&self.pool, &self.addresses, &self.address, attempt)
    }
}

/// How long a connection stays parked before it goes back to `SQLx`, which closes it once it has been
/// idle for the pool's idle timeout.
const PARK_IDLE: Duration = Duration::from_secs(1);

/// How long a connection can pass between queries without going back to `SQLx`, which then checks it
/// and applies the pool's maximum lifetime.
const LEASE_MAX: Duration = Duration::from_mins(1);

/// Connections that the framework's own queries checked out from `SQLx` and finished with cleanly,
/// kept checked out so the next query skips `SQLx`'s check-in and checkout. Its permits count the
/// connections that queries hold, so a query waits for a parked connection instead of in `SQLx`.
pub(super) struct Parking<DB: Backend> {
    permits: Arc<Semaphore>,
    parked: Mutex<Vec<Parked<DB>>>,
}

struct Parked<DB: Backend> {
    connection: PoolConnection<DB>,
    parked_at: Instant,
    leased_at: Instant,
}

impl<DB: Backend> Parking<DB> {
    fn new(max_connections: u32) -> Arc<Self> {
        let parking = Arc::new(Self {
            permits: Arc::new(Semaphore::new(max_connections as usize)),
            parked: Mutex::default(),
        });
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(sweep(Arc::downgrade(&parking)));
        }
        parking
    }

    fn take(&self) -> Option<Parked<DB>> {
        self.parked.lock().unwrap_or_else(PoisonError::into_inner).pop()
    }

    fn park(&self, parked: Parked<DB>) {
        let rejected = {
            let mut guard = self.parked.lock().unwrap_or_else(PoisonError::into_inner);
            if self.permits.is_closed() {
                Some(parked)
            } else {
                guard.push(parked);
                None
            }
        };
        if let Some(parked) = rejected {
            drop(parked.connection.detach());
        }
    }

    /// Fail every wait for a permit and drop the parked connections. Detaching closes each one
    /// without a runtime, which retiring may not have.
    fn close(&self) {
        self.permits.close();
        let parked = std::mem::take(&mut *self.parked.lock().unwrap_or_else(PoisonError::into_inner));
        for parked in parked {
            drop(parked.connection.detach());
        }
    }

    /// Return connections parked longer than [`PARK_IDLE`] to `SQLx`.
    fn sweep(&self) {
        let idle: Vec<Parked<DB>> = {
            let mut parked = self.parked.lock().unwrap_or_else(PoisonError::into_inner);
            let (idle, busy) = std::mem::take(&mut *parked)
                .into_iter()
                .partition(|parked| parked.parked_at.elapsed() >= PARK_IDLE);
            *parked = busy;
            idle
        };
        drop(idle);
    }
}

async fn sweep<DB: Backend>(parking: Weak<Parking<DB>>) {
    loop {
        tokio::time::sleep(PARK_IDLE).await;
        let Some(parking) = parking.upgrade() else {
            return;
        };
        if parking.permits.is_closed() {
            return;
        }
        parking.sweep();
    }
}

enum LeasedConnection<DB: Backend> {
    Pooled(PoolConnection<DB>),
    #[cfg_attr(not(feature = "database-wasi"), allow(dead_code))]
    Direct(DB::Connection),
}

/// A connection one of the framework's queries or transactions holds. Once marked clean, it's parked
/// for the next query when dropped. Otherwise it goes back to `SQLx`, which tests it on check-in.
///
/// Backends without a `sqlx::Pool` (such as `sqlx_wasi::WasiDb`) use [`Self::direct`], which holds
/// the connection directly without pooling or background tasks.
pub struct Lease<DB: Backend> {
    connection: Option<LeasedConnection<DB>>,
    parking: Option<(Arc<Parking<DB>>, OwnedSemaphorePermit)>,
    leased_at: Instant,
    clean: bool,
}

impl<DB: Backend> std::fmt::Debug for Lease<DB> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Lease")
            .field("leased_at", &self.leased_at)
            .field("clean", &self.clean)
            .finish_non_exhaustive()
    }
}

impl<DB: Backend> Lease<DB> {
    /// Wrap a direct, non-pooled connection (used by `sqlx_wasi::WasiDb`).
    #[cfg(feature = "database-wasi")]
    pub(super) fn direct(connection: DB::Connection) -> Self {
        Self {
            connection: Some(LeasedConnection::Direct(connection)),
            parking: None,
            leased_at: Instant::now(),
            clean: false,
        }
    }

    /// Mark the connection free of unread results and open transactions, after a statement on it ran to
    /// completion.
    pub(super) const fn mark_clean(&mut self) {
        self.clean = true;
    }

    /// Close the connection when the lease drops instead of reusing it.
    pub(super) fn close_on_drop(&mut self) {
        self.clean = false;
        if let Some(LeasedConnection::Pooled(connection)) = self.connection.as_mut() {
            connection.close_on_drop();
        }
    }

    /// Hand the connection to application code, which the framework can't tell is clean.
    pub(super) fn into_native(mut self) -> Result<PoolConnection<DB>> {
        match self
            .connection
            .take()
            .expect("a lease holds its connection until dropped")
        {
            LeasedConnection::Pooled(connection) => Ok(connection),
            LeasedConnection::Direct(_) => Err(crate::error::fail(
                "this database backend uses direct transport connections and has no `sqlx::Pool`",
            )),
        }
    }
}

impl<DB: Backend> Deref for Lease<DB> {
    type Target = DB::Connection;

    fn deref(&self) -> &Self::Target {
        match self
            .connection
            .as_ref()
            .expect("a lease holds its connection until dropped")
        {
            LeasedConnection::Pooled(connection) => connection,
            LeasedConnection::Direct(connection) => connection,
        }
    }
}

impl<DB: Backend> DerefMut for Lease<DB> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match self
            .connection
            .as_mut()
            .expect("a lease holds its connection until dropped")
        {
            LeasedConnection::Pooled(connection) => connection,
            LeasedConnection::Direct(connection) => connection,
        }
    }
}

impl<DB: Backend> Drop for Lease<DB> {
    fn drop(&mut self) {
        match self.connection.take() {
            Some(LeasedConnection::Pooled(connection)) => {
                // Park before the permit drops, so the query that gets the permit finds the connection.
                if let Some((parking, _permit)) = self.parking.take()
                    && self.clean
                    && self.leased_at.elapsed() < LEASE_MAX
                {
                    parking.park(Parked {
                        connection,
                        parked_at: Instant::now(),
                        leased_at: self.leased_at,
                    });
                }
            }
            Some(LeasedConnection::Direct(connection)) => {
                use sqlx::Connection as _;

                if connection.should_flush() {
                    #[cfg(not(target_arch = "wasm32"))]
                    if let Ok(handle) = tokio::runtime::Handle::try_current() {
                        let mut connection = connection;
                        handle.spawn(async move {
                            let _ = connection.flush().await;
                        });
                        return;
                    }
                    drop(connection);
                }
            }
            None => {}
        }
    }
}

#[derive(Default)]
pub(super) struct Lifecycle(Mutex<Resources>);

#[derive(Default)]
struct Resources {
    closed: bool,
    pools: Vec<Arc<dyn ManagedPools>>,
}

impl Lifecycle {
    fn register(&self, pools: &Arc<dyn ManagedPools>) -> Result<()> {
        let accepted = {
            let mut resources = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            if resources.closed {
                false
            } else {
                resources.pools.retain(|pool| !pool.drained());
                resources.pools.push(Arc::clone(pools));
                true
            }
        };
        if !accepted {
            pools.retire();
            return Err(sqlx::Error::PoolClosed.into());
        }
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).closed
    }

    pub(super) fn shutdown(&self) -> impl Future<Output = ()> + Send + use<> {
        let pools = {
            let mut resources = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            resources.closed = true;
            resources.pools.clone()
        };
        // Close every pool before waiting for any connection, so cancellation cannot reopen admission...
        for pool in &pools {
            pool.retire();
        }
        async move {
            join_all(pools.iter().map(|pool| pool.close())).await;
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
                pools.close().await;
            }
        }
    }
}

pub(super) struct Group {
    id: u64,
    mode: Mode,
    pools: OnceCell<Arc<dyn ManagedPools>>,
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

    async fn pools<DB: Backend>(&self, entry: &Entry, endpoint: Option<&Endpoint>) -> Result<&Vec<Host<DB>>> {
        if entry.lifecycle.is_closed() || self.retired.load(Ordering::Acquire) {
            return Err(sqlx::Error::PoolClosed.into());
        }
        let pools = self
            .pools
            .get_or_try_init(|| async {
                let pools = Arc::new(lazy_pools::<DB>(entry, endpoint, &self.mode)?) as Arc<dyn ManagedPools>;
                entry.lifecycle.register(&pools)?;
                Ok::<_, Error>(pools)
            })
            .await?;

        if self.retired.load(Ordering::Acquire) || entry.lifecycle.is_closed() {
            pools.retire();
            return Err(sqlx::Error::PoolClosed.into());
        }

        (&**pools as &dyn Any)
            .downcast_ref::<Vec<Host<DB>>>()
            .ok_or_else(|| crate::error::fail("database pool backend mismatch"))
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

    /// The `SQLx` pool of this group's preferred host, for tests that watch pools open and close.
    pub(super) async fn native_pool<DB: Backend>(
        &self,
        entry: &Entry,
        endpoint: Option<&Endpoint>,
    ) -> Result<Pool<DB>> {
        let pools = self.pools::<DB>(entry, endpoint).await?;
        Ok(pools[self.preferred(None, pools.len())?].pool.clone())
    }

    pub(super) async fn acquire<DB: Backend>(
        &self,
        entry: &Entry,
        endpoint: Option<&Endpoint>,
        state: Option<&RoutingState>,
    ) -> Result<Lease<DB>> {
        let pools = self.pools::<DB>(entry, endpoint).await?;
        let start = self.preferred(state, pools.len())?;
        let mut last_error = sqlx::Error::PoolClosed;
        let mut last_host = None;
        for offset in 0..pools.len() {
            let index = (start + offset) % pools.len();
            // SQLx's acquire future holds its whole connect and TLS handshake. `Backend::acquire_from` boxes
            // this future, which keeps that depth out of every future that acquires, which rustc's layout and
            // `Send` checks walk.
            let deadline = tokio::time::Instant::now() + *entry.config.acquire_timeout;
            // A name with several addresses moves on from one that refuses, within the same deadline.
            let mut attempt = pools[index].attempt();
            let mut result = lease(&pools[index], deadline).await;
            while let Err(error) = &result
                && pools[index].next_address(error, &mut attempt)
            {
                result = lease(&pools[index], deadline).await;
            }
            match result {
                Ok(connection) => {
                    if let Some(state) = state {
                        *state.reader.lock().unwrap_or_else(PoisonError::into_inner) = Some((self.id, index));
                    } else {
                        self.preferred.store(index, Ordering::Release);
                    }
                    return Ok(connection);
                }
                Err(error) => {
                    last_error = error;
                    last_host = Some(&pools[index]);
                }
            }
            if self.retired.load(Ordering::Acquire) {
                break;
            }
        }

        // A pool with no connection timed out connecting, not waiting for a connection in use.
        let held = pools.iter().any(|host| host.pool.size() > 0);
        let context = if is_connection_refused(&last_error) {
            match last_host.and_then(|host| host_endpoint::<DB>(&host.pool.connect_options())) {
                Some(address) => format!(
                    "couldn't connect to database `{}` at `{address}`; make sure the database server is running",
                    entry.name
                ),
                None => format!(
                    "couldn't connect to database `{}`; make sure the database server is running",
                    entry.name
                ),
            }
        } else if matches!(self.mode, Mode::Test { .. }) && held && matches!(last_error, sqlx::Error::PoolTimedOut) {
            format!(
                "couldn't acquire a connection to database `{}`: a test that refreshes the database runs on \
                 one connection, and an unfinished transaction or query is holding it",
                entry.name
            )
        } else {
            format!("couldn't acquire a connection to database `{}`", entry.name)
        };
        use crate::error::ErrorInternals as _;

        Err(crate::Error::wrap(last_error, context))
    }

    fn retire(&self) {
        self.retired.store(true, Ordering::Release);
        if let Some(pools) = self.pools.get() {
            pools.retire();
        }
    }
}

/// Check out a connection from `host` by `deadline`: a parked one when there is one, otherwise one from
/// `SQLx`.
fn lease<DB: Backend>(
    host: &Host<DB>,
    deadline: tokio::time::Instant,
) -> impl Future<Output = sqlx::Result<Lease<DB>>> + 'static {
    let pool = host.pool.clone();
    let parking = host.parking.clone();
    let probe = (!matches!(DB::DRIVER, Driver::Sqlite))
        .then(|| super::addresses::probe_delay(&host.addresses, &pool, REFUSED_PROBE_DELAY));
    async move {
        let Some(parking) = parking else {
            let probe = probe.filter(|_| pool.size() == 0);
            return Ok(Lease {
                connection: Some(LeasedConnection::Pooled(
                    acquire_from_pool(&pool, deadline, probe).await?,
                )),
                parking: None,
                leased_at: Instant::now(),
                clean: false,
            });
        };
        let permit = tokio::time::timeout_at(deadline, Arc::clone(&parking.permits).acquire_owned())
            .await
            .map_err(|_| sqlx::Error::PoolTimedOut)?
            .map_err(|_| sqlx::Error::PoolClosed)?;
        let (connection, leased_at) = match parking.take() {
            Some(parked) => (parked.connection, parked.leased_at),
            // `SQLx`'s own acquire timeout stays as a backstop.
            None => (acquire_from_pool(&pool, deadline, probe).await?, Instant::now()),
        };
        Ok(Lease {
            connection: Some(LeasedConnection::Pooled(connection)),
            parking: Some((parking, permit)),
            leased_at,
            clean: false,
        })
    }
}

/// How long to wait before probing a connecting pool directly so a refused server doesn't sit in
/// `SQLx`'s `ConnectionRefused` retry loop for the whole `acquire_timeout`.
const REFUSED_PROBE_DELAY: Duration = Duration::from_secs(3);

async fn acquire_from_pool<DB: Backend>(
    pool: &Pool<DB>,
    deadline: tokio::time::Instant,
    probe_refused: Option<Duration>,
) -> sqlx::Result<PoolConnection<DB>> {
    let acquire = pool.acquire();
    let future = async {
        let Some(delay) = probe_refused else {
            return acquire.await;
        };

        let probe = async {
            tokio::time::sleep(delay).await;
            let options = pool.connect_options();
            match options.connect().await {
                Ok(connection) => {
                    let _ = connection.close().await;
                    std::future::pending::<sqlx::Error>().await
                }
                Err(error) if is_connection_refused(&error) => error,
                Err(_) => std::future::pending::<sqlx::Error>().await,
            }
        };

        tokio::select! {
            result = acquire => result,
            error = probe => Err(error),
        }
    };

    tokio::time::timeout_at(deadline, future)
        .await
        .map_err(|_| sqlx::Error::PoolTimedOut)?
}

fn is_connection_refused(error: &sqlx::Error) -> bool {
    matches!(error, sqlx::Error::Io(io) if io.kind() == std::io::ErrorKind::ConnectionRefused)
}

fn host_endpoint<DB: Backend>(options: &<DB::Connection as sqlx::Connection>::Options) -> Option<String> {
    let options: &dyn Any = options;
    #[cfg(feature = "database-postgres")]
    if let Some(pg) = options.downcast_ref::<sqlx::postgres::PgConnectOptions>() {
        return Some(match pg.get_socket() {
            Some(socket) => socket.display().to_string(),
            None => format_host_port(pg.get_host(), pg.get_port()),
        });
    }
    #[cfg(feature = "database-mysql")]
    if let Some(mysql) = options.downcast_ref::<sqlx::mysql::MySqlConnectOptions>() {
        return Some(match mysql.get_socket() {
            Some(socket) => socket.display().to_string(),
            None => format_host_port(mysql.get_host(), mysql.get_port()),
        });
    }
    let _ = options;
    None
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
fn format_host_port(host: &str, port: u16) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

fn lazy_pools<DB: Backend>(entry: &Entry, endpoint: Option<&Endpoint>, mode: &Mode) -> Result<Vec<Host<DB>>> {
    let config = &entry.config;
    // A test's own database replaces the connection's, on its own host.
    let targets = match mode.database() {
        Some(database) => vec![(Cow::Borrowed(database), None)],
        None => shuffled_targets(&config.source, endpoint)?,
    };
    if targets.iter().any(|(source, _)| !DB::accepts(source)) {
        return Err(crate::error::fail(format!(
            "database endpoint for `{}` doesn't use {}",
            entry.name,
            DB::NAME
        )));
    }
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

    targets
        .into_iter()
        .map(|(source, host)| {
            let (options, addresses) = super::addresses::pooled::<DB>(|| DB::options(&source, &entry.base_path, host))?;
            let statements = Arc::new(config.init_sql.clone());
            let pool = match mode {
                Mode::Configured => PoolOptions::<DB>::new()
                    .max_connections(config.max_connections)
                    .acquire_timeout(*config.acquire_timeout)
                    .idle_timeout(config.idle_timeout.map(Duration::from))
                    .max_lifetime(config.max_lifetime.map(Duration::from))
                    // SQLx pings every connection it hands out by default, a round trip per query.
                    // Ping only a connection that sat idle long enough for the server or a proxy to drop it.
                    .test_before_acquire(false)
                    .before_acquire(|connection, metadata| {
                        Box::pin(async move {
                            if metadata.idle_for > PING_IDLE_AFTER {
                                connection.ping().await?;
                            }
                            Ok(true)
                        })
                    })
                    .after_connect(move |connection, _| {
                        let statements = Arc::clone(&statements);
                        Box::pin(async move { DB::initialize(connection, &statements).await })
                    }),
                Mode::Test { database, pinned } => test_pool(config, statements, *pinned, database.is_some()),
            };
            let parking = matches!(mode, Mode::Configured).then(|| Parking::new(config.max_connections));
            Ok(Host {
                pool: pool.min_connections(0).connect_lazy_with(options),
                parking,
                addresses,
                address: Arc::new(AtomicUsize::new(0)),
            })
        })
        .collect()
}

/// How long a pooled connection may sit idle before it's pinged on checkout.
const PING_IDLE_AFTER: Duration = Duration::from_mins(1);

/// How long a test waits for its one connection, which only an unfinished transaction or query
/// can hold.
const TEST_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(5);

const SAVEPOINT: &[SqlStr] = &[SqlStr::from_static("SAVEPOINT laravel_checkout")];
const RELEASE: &[SqlStr] = &[SqlStr::from_static("RELEASE SAVEPOINT laravel_checkout")];
const ROLL_BACK: &[SqlStr] = &[
    SqlStr::from_static("ROLLBACK TO SAVEPOINT laravel_checkout"),
    SqlStr::from_static("RELEASE SAVEPOINT laravel_checkout"),
];

/// A test's pool: one physical connection that's never replaced, so a pinned connection's
/// transaction lasts as long as the test.
///
/// A failed statement aborts a PostgreSQL transaction, so a query that fails on purpose, such as
/// an insert that violates a unique index, would break every later query in the test. On
/// PostgreSQL, a pinned connection runs each checkout in a savepoint, which keeps a failure to the
/// checkout, as it would be outside tests.
fn test_pool<DB: Backend>(
    config: &ConnectionConfig,
    statements: Arc<Vec<SqlStr>>,
    pinned: bool,
    slot: bool,
) -> PoolOptions<DB> {
    let savepoint = pinned && matches!(DB::DRIVER, Driver::Postgres);
    // A slot's previous SQLite connection can still be closing. Wait for the writer at BEGIN:
    // SQLite can't wait when the claim upgrades a read transaction to a write transaction.
    let begin = (slot && matches!(DB::DRIVER, Driver::Sqlite)).then(|| SqlStr::from_static("BEGIN IMMEDIATE"));
    let pool = PoolOptions::<DB>::new()
        .max_connections(1)
        .acquire_timeout((*config.acquire_timeout).min(TEST_ACQUIRE_TIMEOUT))
        .idle_timeout(None)
        .max_lifetime(None)
        .after_connect(move |connection, _| {
            let statements = Arc::clone(&statements);
            let begin = begin.clone();
            Box::pin(async move {
                DB::initialize(connection, &statements).await?;
                if pinned {
                    DB::TransactionManager::begin(connection, begin).await?;
                }
                // A new connection goes straight to its first checkout, without `before_acquire`.
                if savepoint {
                    DB::initialize(connection, SAVEPOINT).await?;
                }
                Ok(())
            })
        });
    if !savepoint {
        return pool;
    }

    // The hooks don't fail: SQLx closes a connection whose hook fails, which would lose the test's
    // writes. A broken connection fails the test's next query instead.
    pool.before_acquire(|connection, _| {
        Box::pin(async move {
            let _ = DB::initialize(connection, SAVEPOINT).await;
            Ok(true)
        })
    })
    .after_release(|connection, _| {
        Box::pin(async move {
            // Only rolling back to the savepoint ends an aborted transaction's failed state.
            if DB::initialize(connection, RELEASE).await.is_err() {
                let _ = DB::initialize(connection, ROLL_BACK).await;
            }
            Ok(true)
        })
    })
}

/// SQLite allows one writer, and a test's transaction writes from its start, so a second connection
/// to the test's database could never write.
fn is_sqlite(source: &Source) -> bool {
    #[cfg(feature = "database-sqlite")]
    if sqlx::Sqlite::accepts(source) {
        return true;
    }
    #[cfg(feature = "database-wasi")]
    if sqlx_wasi::WasiDb::accepts(source) {
        return true;
    }
    let _ = source;
    false
}

/// Each host of `endpoint` as the source it connects to and the address that replaces the
/// source's host, in random order. Without hosts, the connection's own source.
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

#[cfg(all(test, feature = "database-sqlite"))]
mod tests {
    use sqlx::Sqlite;

    use crate::config::database::{ConnectionConfig, Database, Endpoint};
    use crate::db::DatabaseManager;

    #[tokio::test]
    async fn disconnect_closes_both_pools_and_their_replacements_open_lazily() -> crate::Result<()> {
        let directory = tempfile::tempdir()?;
        let mut config = ConnectionConfig::new("sqlite://unused/never.sqlite");
        config.write = Some(Endpoint::new("sqlite://writer.sqlite?mode=rwc"));
        config.read = Some(Endpoint::new("sqlite://reader.sqlite?mode=rwc"));
        let connection = DatabaseManager::new(&Database::default(), directory.path())
            .connect(config)?
            .typed::<Sqlite>()?;
        let writer = connection.native_pool().await?;
        let reader = connection.native_read_pool().await?;
        assert_eq!((writer.size(), reader.size()), (0, 0));

        let mut transaction = connection.begin().await?;
        connection.disconnect();
        assert!(writer.is_closed() && reader.is_closed());
        transaction
            .query("CREATE TABLE records (value INTEGER)")
            .statement()
            .await?;
        transaction.commit().await?;

        assert_eq!(connection.native_pool().await?.size(), 0);
        assert_eq!(connection.native_read_pool().await?.size(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn park_racing_with_close_never_leaks_connection_or_deadlocks_pool_close() -> crate::Result<()> {
        use std::sync::{Arc, Barrier};
        use std::time::Duration;

        use sqlx::sqlite::SqlitePoolOptions;

        use super::{Instant, Parked, Parking};

        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await?;
        let connection = pool.acquire().await?;
        let parking = Parking::<Sqlite>::new(1);

        let guard = parking.parked.lock().unwrap();
        let started = Arc::new(Barrier::new(2));
        let worker = {
            let parking = Arc::clone(&parking);
            let started = Arc::clone(&started);
            std::thread::spawn(move || {
                started.wait();
                parking.park(Parked {
                    connection,
                    parked_at: Instant::now(),
                    leased_at: Instant::now(),
                });
            })
        };

        started.wait();
        std::thread::sleep(Duration::from_millis(10));
        // Emulate `Parking::close`: closes permits before draining `parked` under the mutex.
        parking.permits.close();
        drop(guard);
        worker.join().expect("parking thread panicked");

        assert!(
            parking.parked.lock().unwrap().is_empty(),
            "connection was parked after close"
        );
        tokio::time::timeout(Duration::from_secs(1), pool.close())
            .await
            .expect("pool.close() deadlocked on a connection parked during close");
        Ok(())
    }
}
