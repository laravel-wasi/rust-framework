//! The `database` configuration section, which holds the named database connections and their
//! pool settings.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fmt;
use std::str::FromStr;
use std::time::Duration;

use jiff::ZonedDateTimeArithmetic;

use super::Env;
use crate::time::ExactDuration;

/// The named database connections, each to SQLite, PostgreSQL, MySQL, or MariaDB.
///
/// | Field | Variable | Default |
/// | --- | --- | --- |
/// | `default` | `DB_CONNECTION` | `postgres` |
/// | `connections` | `DATABASE_URL`, `DB_MAX_CONNECTIONS`, `DB_TIME_PRECISION`, `DB_READ_HOSTS`, `DB_WRITE_URL`, and `DB_STICKY` set up the default connection | None |
///
/// Reading the configuration doesn't open any database connection.
///
/// ```
/// use laravel::config::database::{ConnectionConfig, Database};
/// use laravel::config::{self, Env};
///
/// #[config::section]
/// fn database(env: &Env) -> Database {
///     let mut database = Database::from_env(env);
///
///     database.add_connection(
///         "reporting",
///         ConnectionConfig::new("sqlite://storage/app/reporting.sqlite?mode=rwc"),
///     );
///
///     database
/// }
/// ```
#[derive(Debug, Clone)]
pub struct Database {
    /// The name of the connection that the `laravel::db` helpers use.
    pub default: String,
    /// The connections, keyed by name.
    pub connections: BTreeMap<String, ConnectionConfig>,
}

impl Default for Database {
    fn default() -> Self {
        Self {
            default: "postgres".into(),
            connections: BTreeMap::new(),
        }
    }
}

impl Database {
    /// Reads the section from the environment, starting from its defaults.
    pub fn from_env(env: &Env) -> Self {
        let mut database = Self::default();
        database.default = env.get("DB_CONNECTION").unwrap_or(database.default);
        database.apply_env(env);

        database
    }

    /// Applies the environment to the default connection.
    ///
    /// Each variable that's set replaces one setting, and the connection's other settings stay as
    /// they are:
    ///
    /// | Variable | Setting |
    /// | --- | --- |
    /// | `DATABASE_URL` | The URL, in `source` |
    /// | `DB_MAX_CONNECTIONS` | `max_connections` |
    /// | `DB_TIME_PRECISION` | `time_precision` |
    /// | `DB_READ_HOSTS` | `read`, as a comma-separated list of hosts such as `replica-1:5432,replica-2:5432`. An entry that contains `://`, such as `postgres://reader:secret@replica-3/app`, is a URL used as written. Other entries keep `DATABASE_URL`'s credentials, database, and options |
    /// | `DB_WRITE_URL` | `write`, the URL that writes and transactions use |
    /// | `DB_STICKY` | `sticky` |
    ///
    /// When no default connection is defined, `DATABASE_URL` defines one, and the other variables
    /// do nothing without it.
    ///
    /// [`from_env`](Self::from_env) calls `apply_env` on the connections it starts with. If you
    /// define the default connection yourself, call `apply_env` again afterward:
    ///
    /// ```
    /// use laravel::config::database::{ConnectionConfig, Database};
    /// use laravel::config::{self, Env};
    ///
    /// #[config::section]
    /// fn database(env: &Env) -> Database {
    ///     let mut database = Database::from_env(env);
    ///
    ///     database
    ///         .add_connection(
    ///             "postgres",
    ///             ConnectionConfig::new("postgres://postgres@127.0.0.1/laravel"),
    ///         )
    ///         .apply_env(env);
    ///
    ///     database
    /// }
    /// ```
    pub fn apply_env(&mut self, env: &Env) -> &mut Self {
        if let Some(mut url) = env.get::<String>("DATABASE_URL") {
            if env.get::<bool>("LARAVEL_CLOUD").unwrap_or(false) {
                normalize_cloud_credentials(&mut url);
            }
            match self.connections.get_mut(&self.default) {
                Some(connection) => connection.source = Source::Url(url),
                None => {
                    let name = self.default.clone();
                    self.add_connection(name, ConnectionConfig::new(url));
                }
            }
        }
        // Read every variable first, so an invalid value is reported even without a default connection...
        let max_connections = env.get("DB_MAX_CONNECTIONS");
        let time_precision = env.get("DB_TIME_PRECISION");
        let read = env.get("DB_READ_HOSTS");
        let write = env.get::<String>("DB_WRITE_URL");
        let sticky = env.get("DB_STICKY");

        if let Some(connection) = self.connections.get_mut(&self.default) {
            connection.max_connections = max_connections.unwrap_or(connection.max_connections);
            connection.time_precision = time_precision.unwrap_or(connection.time_precision);
            connection.read = read.or(connection.read.take());
            connection.write = write.map(Endpoint::new).or(connection.write.take());
            connection.sticky = sticky.unwrap_or(connection.sticky);
        }

        self
    }

    /// Adds a named connection, replacing any connection with the same name.
    ///
    /// ```
    /// use laravel::config::database::{ConnectionConfig, Database};
    ///
    /// let mut database = Database::default();
    /// database.add_connection(
    ///     "reporting",
    ///     ConnectionConfig::new("sqlite://storage/app/reporting.sqlite?mode=rwc"),
    /// );
    /// ```
    pub fn add_connection(&mut self, name: impl Into<String>, connection: ConnectionConfig) -> &mut Self {
        self.connections.insert(name.into(), connection);

        self
    }
}

fn normalize_cloud_credentials(url: &mut String) {
    let Some((scheme, rest)) = url.split_once("://") else {
        return;
    };
    if !matches!(scheme, "postgres" | "postgresql" | "mysql" | "mariadb") {
        return;
    }

    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    if let Some((credentials, _)) = authority.rsplit_once('@')
        && credentials.contains('+')
    {
        let start = scheme.len() + 3;
        url.replace_range(start..start + credentials.len(), &credentials.replace('+', "%20"));
    }
}

/// A database connection: what it connects to, the SQL that starts each session, and its pool
/// settings.
///
/// The `Debug` output redacts the source, which may contain credentials, and the initialization
/// SQL.
///
/// ```
/// use laravel::config::database::ConnectionConfig;
///
/// let mut connection = ConnectionConfig::new("postgres://app:secret@localhost/app");
/// connection.max_connections = 20;
/// ```
#[derive(Clone)]
pub struct ConnectionConfig {
    /// What the connection connects to, as a URL or as `SQLx`'s typed options.
    pub source: Source,
    /// Trusted SQL that runs on every new physical connection. Add it with
    /// [`initialize`](Self::initialize).
    pub init_sql: Vec<sqlx::SqlStr>,
    /// The most physical connections that each host's pool opens. The default is 10, or 2 on
    /// WebAssembly, where an instance serves one request at a time. Use 1 for an in-memory SQLite
    /// database.
    pub max_connections: u32,
    /// The number of fractional digits of seconds that times keep, from 0 for whole seconds to 6
    /// for microseconds. The default is 6. Timestamps, date-times, and times are truncated to this
    /// precision before they reach the database. The schema builder's time columns use it too,
    /// unless they set their own [`precision`](crate::db::schema::ColumnDefinition::precision).
    pub time_precision: u8,
    /// How long acquiring a connection from each host's pool may take, including opening the
    /// connection. The default is 30 seconds.
    pub acquire_timeout: ExactDuration,
    /// How long an unused physical connection stays open. The default is 10 minutes, or no
    /// limit on WebAssembly.
    pub idle_timeout: Option<ExactDuration>,
    /// How long the pool uses a physical connection before replacing it. The default is 30
    /// minutes, or no limit on WebAssembly.
    pub max_lifetime: Option<ExactDuration>,
    /// Where writes go instead of the connection's source.
    pub write: Option<Endpoint>,
    /// Where reads go. Without a reader, reads use the writer. When the reader can't connect, the
    /// read returns an error instead of falling back to the writer.
    pub read: Option<Endpoint>,
    /// Whether reads use the writer after the current request, command, or scope has written. A
    /// read that runs concurrently with a write may still use a reader, so await the write first.
    pub sticky: bool,
}

impl ConnectionConfig {
    /// Returns a connection to a URL. The application parses the URL and creates the pool when the
    /// connection is first used.
    pub fn new(url: impl Into<String>) -> Self {
        Self::from_source(Source::Url(url.into()))
    }

    /// Returns a SQLite connection that uses `SQLx`'s typed options.
    ///
    /// ```
    /// # #[cfg(feature = "database-sqlite")] {
    /// use laravel::config::database::ConnectionConfig;
    /// use laravel::db::sqlx::sqlite::SqliteConnectOptions;
    ///
    /// let options = SqliteConnectOptions::new()
    ///     .filename("app.sqlite")
    ///     .create_if_missing(true);
    ///
    /// let config = ConnectionConfig::sqlite(options);
    /// # }
    /// ```
    #[cfg(feature = "database-sqlite")]
    #[must_use]
    pub const fn sqlite(options: sqlx::sqlite::SqliteConnectOptions) -> Self {
        Self::from_source(Source::Sqlite(options))
    }

    /// Returns a WASI/Workers SQLite-dialect connection using [`sqlx_wasi::WasiConnectOptions`].
    #[cfg(feature = "database-wasi")]
    #[must_use]
    pub const fn wasi(options: sqlx_wasi::WasiConnectOptions) -> Self {
        Self::from_source(Source::Wasi(options))
    }

    /// Returns a WASI/Workers connection backed by an explicit [`sqlx_wasi::SqlTransport`].
    #[cfg(feature = "database-wasi")]
    #[must_use]
    pub fn wasi_transport(name: impl Into<String>, transport: std::sync::Arc<dyn sqlx_wasi::SqlTransport>) -> Self {
        Self::wasi(sqlx_wasi::WasiConnectOptions::from_transport(name, transport))
    }

    /// Returns a WASI/Workers connection backed by a fresh pure-Rust in-memory SQLite transport.
    #[cfg(feature = "database-wasi")]
    #[must_use]
    pub fn wasi_in_memory() -> Self {
        Self::wasi(sqlx_wasi::WasiConnectOptions::in_memory())
    }

    /// Returns a PostgreSQL connection that uses `SQLx`'s typed options.
    ///
    /// ```
    /// # #[cfg(feature = "database-postgres")] {
    /// use laravel::config::database::ConnectionConfig;
    /// use laravel::db::sqlx::postgres::PgConnectOptions;
    ///
    /// let options = PgConnectOptions::new().host("localhost").database("app");
    ///
    /// let config = ConnectionConfig::postgres(options);
    /// # }
    /// ```
    #[cfg(feature = "database-postgres")]
    #[must_use]
    pub const fn postgres(options: sqlx::postgres::PgConnectOptions) -> Self {
        Self::from_source(Source::Postgres(options))
    }

    /// Returns a MySQL connection that uses `SQLx`'s typed options. For MariaDB, use
    /// [`Self::mariadb`].
    ///
    /// ```
    /// # #[cfg(feature = "database-mysql")] {
    /// use laravel::config::database::ConnectionConfig;
    /// use laravel::db::sqlx::mysql::MySqlConnectOptions;
    ///
    /// let options = MySqlConnectOptions::new().host("localhost").database("app");
    ///
    /// let config = ConnectionConfig::mysql(options);
    /// # }
    /// ```
    #[cfg(feature = "database-mysql")]
    #[must_use]
    pub const fn mysql(options: sqlx::mysql::MySqlConnectOptions) -> Self {
        Self::from_source(Source::MySql(options))
    }

    /// Returns a MariaDB connection that uses `SQLx`'s MySQL options, which MariaDB shares.
    ///
    /// ```
    /// # #[cfg(feature = "database-mysql")] {
    /// use laravel::config::database::ConnectionConfig;
    /// use laravel::db::sqlx::mysql::MySqlConnectOptions;
    ///
    /// let options = MySqlConnectOptions::new().host("localhost").database("app");
    ///
    /// let config = ConnectionConfig::mariadb(options);
    /// # }
    /// ```
    #[cfg(feature = "database-mysql")]
    #[must_use]
    pub const fn mariadb(options: sqlx::mysql::MySqlConnectOptions) -> Self {
        Self::from_source(Source::MariaDb(options))
    }

    const fn from_source(source: Source) -> Self {
        Self {
            source,
            init_sql: Vec::new(),
            #[cfg(not(target_arch = "wasm32"))]
            max_connections: 10,
            // A WebAssembly instance serves one request at a time, and may be dropped after any of them: a pool
            // there holds few connections, and has no background task closing the idle ones.
            #[cfg(target_arch = "wasm32")]
            max_connections: 2,
            time_precision: 6,
            acquire_timeout: ExactDuration::new(Duration::from_secs(30)),
            #[cfg(not(target_arch = "wasm32"))]
            idle_timeout: Some(ExactDuration::new(Duration::from_secs(600))),
            #[cfg(target_arch = "wasm32")]
            idle_timeout: None,
            #[cfg(not(target_arch = "wasm32"))]
            max_lifetime: Some(ExactDuration::new(Duration::from_mins(30))),
            #[cfg(target_arch = "wasm32")]
            max_lifetime: None,
            write: None,
            read: None,
            sticky: false,
        }
    }

    /// Runs trusted SQL on every new physical connection, after the SQL added before it.
    ///
    /// The SQL runs each time a connection opens, including a connection that replaces a lost
    /// one, but not each time the pool hands out a connection. When initialization fails, the pool
    /// discards the connection and opens another within the acquire timeout. SQL that isn't a
    /// string literal needs `sqlx::AssertSqlSafe`. Never build that SQL from user input.
    ///
    /// ```
    /// use laravel::config::database::ConnectionConfig;
    ///
    /// let config = ConnectionConfig::new("sqlite::memory:")
    ///     .initialize("PRAGMA foreign_keys = ON");
    /// ```
    #[must_use]
    pub fn initialize(mut self, sql: impl sqlx::SqlSafeStr) -> Self {
        self.init_sql.push(sql.into_sql_str());

        self
    }

    /// Sets how long acquiring a connection may take, including opening the connection, such as
    /// `5.seconds()`. The default is 30 seconds.
    ///
    /// ```
    /// use laravel::config::database::ConnectionConfig;
    /// use laravel::time::ToSpan;
    ///
    /// let connection = ConnectionConfig::new("postgres://app@10.0.0.5/reporting")
    ///     .acquire_timeout(5.seconds())
    ///     .idle_timeout(5.minutes())
    ///     .max_lifetime(60.minutes());
    ///
    /// assert_eq!(connection.acquire_timeout, 5.seconds());
    /// assert_eq!(connection.idle_timeout, Some(5.minutes().into()));
    /// ```
    #[must_use]
    pub fn acquire_timeout(mut self, timeout: impl Into<ZonedDateTimeArithmetic>) -> Self {
        self.acquire_timeout = crate::clock::exact_duration(timeout).into();

        self
    }

    /// Sets how long an unused connection stays open, such as `5.minutes()`. The default is 10
    /// minutes. To keep unused connections open, set the `idle_timeout` field to `None`.
    #[must_use]
    pub fn idle_timeout(mut self, timeout: impl Into<ZonedDateTimeArithmetic>) -> Self {
        self.idle_timeout = Some(crate::clock::exact_duration(timeout).into());

        self
    }

    /// Sets how long the pool uses a connection before replacing it, such as `60.minutes()`. The
    /// default is 30 minutes. To keep connections until they fail, set the `max_lifetime` field to
    /// `None`.
    #[must_use]
    pub fn max_lifetime(mut self, lifetime: impl Into<ZonedDateTimeArithmetic>) -> Self {
        self.max_lifetime = Some(crate::clock::exact_duration(lifetime).into());

        self
    }

    /// Sets the maximum number of open connections in each host's pool. The default is 10.
    ///
    /// ```
    /// use laravel::config::database::ConnectionConfig;
    ///
    /// let connection = ConnectionConfig::new("postgres://app@10.0.0.5/reporting").max_connections(20);
    ///
    /// assert_eq!(connection.max_connections, 20);
    /// ```
    #[must_use]
    pub const fn max_connections(mut self, max: u32) -> Self {
        self.max_connections = max;

        self
    }

    /// Sets the number of fractional digits of seconds that times keep, from 0 for whole seconds
    /// to 6 for microseconds. The default is 6.
    ///
    /// ```
    /// use laravel::config::database::ConnectionConfig;
    ///
    /// let connection = ConnectionConfig::new("mysql://app@10.0.0.5/legacy").time_precision(0);
    ///
    /// assert_eq!(connection.time_precision, 0);
    /// ```
    #[must_use]
    pub const fn time_precision(mut self, digits: u8) -> Self {
        self.time_precision = digits;

        self
    }

    /// Sends write queries to `endpoint` instead of the connection's source.
    #[must_use]
    pub fn write(mut self, endpoint: Endpoint) -> Self {
        self.write = Some(endpoint);

        self
    }

    /// Sends read queries to `endpoint`, such as a set of read replicas.
    ///
    /// ```
    /// use laravel::config::database::{ConnectionConfig, Endpoint};
    ///
    /// let connection = ConnectionConfig::new("postgres://app@primary/app")
    ///     .read(Endpoint::hosts(["replica-1", "replica-2"]))
    ///     .sticky(true);
    ///
    /// assert!(connection.read.is_some());
    /// assert!(connection.sticky);
    /// ```
    #[must_use]
    pub fn read(mut self, endpoint: Endpoint) -> Self {
        self.read = Some(endpoint);

        self
    }

    /// Sets whether later reads in the same request, command, or scope go to the writer after
    /// that request, command, or scope has written to this connection.
    #[must_use]
    pub const fn sticky(mut self, sticky: bool) -> Self {
        self.sticky = sticky;

        self
    }
}

impl fmt::Debug for ConnectionConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectionConfig")
            .field("source", &self.source)
            .field("init_sql", &"[redacted]")
            .field("max_connections", &self.max_connections)
            .field("time_precision", &self.time_precision)
            .field("acquire_timeout", &self.acquire_timeout)
            .field("idle_timeout", &self.idle_timeout)
            .field("max_lifetime", &self.max_lifetime)
            .field("write", &self.write)
            .field("read", &self.read)
            .field("sticky", &self.sticky)
            .finish()
    }
}

/// What a connection connects to, as a URL or as `SQLx`'s typed options for one driver.
///
/// A URL's scheme selects its driver: `sqlite:`, `postgres://` or `postgresql://`, `mysql://`, or
/// `mariadb://`. MySQL and MariaDB share a driver but not every statement, so the scheme also
/// tells the query and schema builders which of the two to write SQL for. SQLite paths, including
/// the filenames in typed options, are relative to the application's base path. Each typed
/// options variant needs its driver's Cargo feature.
///
/// ```
/// use laravel::config::database::{ConnectionConfig, Source};
///
/// let mut connection = ConnectionConfig::new("sqlite::memory:");
/// connection.source = Source::Url("postgres://app:secret@localhost/app".into());
/// ```
#[allow(
    clippy::large_enum_variant,
    reason = "fires only for some driver features; settings are built once at boot, so boxing would only cost callers"
)]
#[derive(Clone)]
#[non_exhaustive]
pub enum Source {
    /// A URL, such as `postgres://app:secret@localhost/app`, including any credentials.
    Url(String),
    /// `SQLx`'s typed SQLite options, such as the file, pragmas, and connection settings.
    #[cfg(feature = "database-sqlite")]
    Sqlite(sqlx::sqlite::SqliteConnectOptions),
    /// `SQLx`'s typed PostgreSQL options, such as credentials, TLS, and startup settings.
    #[cfg(feature = "database-postgres")]
    Postgres(sqlx::postgres::PgConnectOptions),
    /// `SQLx`'s typed MySQL options, such as credentials, TLS, charset, and connection settings.
    #[cfg(feature = "database-mysql")]
    MySql(sqlx::mysql::MySqlConnectOptions),
    /// `SQLx`'s typed MySQL options for a MariaDB server.
    #[cfg(feature = "database-mysql")]
    MariaDb(sqlx::mysql::MySqlConnectOptions),
    /// `sqlx-wasi` typed options for a SQLite-dialect transport connection.
    #[cfg(feature = "database-wasi")]
    Wasi(sqlx_wasi::WasiConnectOptions),
}

impl Source {
    /// Returns whether this source names a MariaDB server rather than a MySQL one.
    #[doc(hidden)]
    pub fn is_mariadb(&self) -> bool {
        #[cfg(feature = "database-mysql")]
        if matches!(self, Self::MariaDb(_)) {
            return true;
        }

        matches!(self, Self::Url(url) if url.starts_with("mariadb:"))
    }
}

impl fmt::Debug for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let variant = match self {
            Self::Url(_) => "Url",
            #[cfg(feature = "database-sqlite")]
            Self::Sqlite(_) => "Sqlite",
            #[cfg(feature = "database-postgres")]
            Self::Postgres(_) => "Postgres",
            #[cfg(feature = "database-mysql")]
            Self::MySql(_) => "MySql",
            #[cfg(feature = "database-mysql")]
            Self::MariaDb(_) => "MariaDb",
            #[cfg(feature = "database-wasi")]
            Self::Wasi(_) => "Wasi",
        };

        write!(f, "{variant}([redacted])")
    }
}

/// Where a connection's reads or writes go instead of the connection's source: one or more hosts,
/// tried in random order.
///
/// Each [`Host`] is either an address, which replaces the source's host and keeps its
/// credentials, database, and options, or a URL, which replaces the source. An endpoint without
/// hosts connects to the source. Reads and writes share the connection's pool settings and
/// initialization SQL.
///
/// ```
/// use laravel::config::database::{ConnectionConfig, Endpoint, Host};
///
/// let mut connection = ConnectionConfig::new("postgres://app:secret@primary/app");
/// connection.read = Some(Endpoint::hosts(["replica-1", "replica-2:6432"]));
/// connection.sticky = true;
///
/// let mixed: Endpoint = "replica-1:5432,postgres://reader:secret@replica-2/app".parse().unwrap();
/// assert!(matches!(mixed.hosts[1], Host::Url(_)));
/// ```
#[derive(Debug, Clone, Default)]
pub struct Endpoint {
    /// The hosts to connect to, tried in random order.
    pub hosts: Vec<Host>,
}

impl Endpoint {
    /// Returns an endpoint that connects to another URL, such as a URL with different credentials.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            hosts: vec![Host::Url(url.into())],
        }
    }

    /// Returns an endpoint that connects to other PostgreSQL or MySQL hosts, such as `replica-1`
    /// or `10.0.0.6:5432`, and keeps the source's credentials, database, and options.
    pub fn hosts(addresses: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            hosts: addresses
                .into_iter()
                .map(|address| Host::Address(address.into()))
                .collect(),
        }
    }
}

/// Parses a comma-separated list of hosts, as `DB_READ_HOSTS` holds them. An entry that contains
/// `://` is a [`Host::Url`], and any other entry is a [`Host::Address`]. Spaces around entries
/// and empty entries are left out. Parsing never fails, so an invalid entry fails when the
/// connection first connects to it.
impl FromStr for Endpoint {
    type Err = Infallible;

    fn from_str(list: &str) -> Result<Self, Self::Err> {
        let hosts = list
            .split(',')
            .map(str::trim)
            .filter(|entry| !entry.is_empty())
            .map(|entry| {
                if entry.contains("://") {
                    Host::Url(entry.to_owned())
                } else {
                    Host::Address(entry.to_owned())
                }
            })
            .collect();

        Ok(Self { hosts })
    }
}

/// One host of an [`Endpoint`].
///
/// The `Debug` output redacts URLs, which may contain credentials.
#[derive(Clone)]
pub enum Host {
    /// A PostgreSQL or MySQL host, with an optional port, such as `replica-1`, `10.0.0.6:5432`,
    /// or `[::1]:5432`. It replaces the source's host and keeps the source's credentials,
    /// database, and options, and its port when the address has none.
    Address(String),
    /// A URL to connect to instead of the source, such as a URL with different credentials.
    Url(String),
}

impl fmt::Debug for Host {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Address(address) => f.debug_tuple("Address").field(address).finish(),
            Self::Url(_) => f.write_str("Url([redacted])"),
        }
    }
}
