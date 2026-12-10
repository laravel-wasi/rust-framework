//! Schema dumps: `schema:dump` writes the database's schema to a file with the database's own
//! command-line client, and `migrate` loads it into a database that no migration has run on.

#![cfg_attr(
    not(any(
        feature = "database-postgres",
        feature = "database-mysql",
        feature = "database-sqlite"
    )),
    allow(dead_code, unused_imports, unused_variables, unreachable_code)
)]

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt;
use std::path::{Path, PathBuf};
#[cfg(not(target_arch = "wasm32"))]
use std::process::Stdio;

#[cfg(not(target_arch = "wasm32"))]
use tokio::io::AsyncWriteExt as _;

use crate::Result;
#[cfg(feature = "database-postgres")]
use crate::config::database::SslMode;
#[cfg(feature = "database-sqlite")]
use crate::db::AssertSqlSafe;
use crate::db::driver::DriverOptions;
use crate::db::{Connection, Driver};

/// The schema dumps compiled into the application, one per connection, built by
/// [`schema!`](crate::db::schema!).
#[derive(Clone, Default)]
pub struct SchemaDumps {
    dumps: BTreeMap<String, SchemaFile>,
}

impl fmt::Debug for SchemaDumps {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_set().entries(self.dumps.values()).finish()
    }
}

impl SchemaDumps {
    /// The embedded files, named `<connection>-schema.sql` or `<connection>-schema.dump`. A
    /// `.dump` file replaces the same connection's `.sql` file.
    #[doc(hidden)]
    #[must_use]
    pub fn __new(files: &[(&'static str, &'static [u8])]) -> Self {
        let mut dumps = BTreeMap::new();
        for &(name, contents) in files {
            let file = SchemaFile {
                path: Path::new("database/schema").join(name),
                contents: Cow::Borrowed(contents),
            };
            if let Some(connection) = name.strip_suffix("-schema.dump") {
                dumps.insert(connection.to_owned(), file);
            } else if let Some(connection) = name.strip_suffix("-schema.sql") {
                dumps.entry(connection.to_owned()).or_insert(file);
            }
        }
        Self { dumps }
    }

    /// The connection's dump: the embedded one, or else `database/schema/<connection>-schema.dump`
    /// or `<connection>-schema.sql` under the base path.
    ///
    /// # Errors
    ///
    /// Returns an error when the file on disk can't be read.
    pub fn for_connection(&self, connection: &str, base_path: &Path) -> Result<Option<SchemaFile>> {
        if let Some(dump) = self.dumps.get(connection) {
            return Ok(Some(dump.clone()));
        }
        let directory = base_path.join("database/schema");
        match SchemaFile::read(&directory.join(format!("{connection}-schema.dump")))? {
            Some(dump) => Ok(Some(dump)),
            None => SchemaFile::read(&directory.join(format!("{connection}-schema.sql"))),
        }
    }
}

/// One schema dump: SQL, or a `pg_restore` archive when its name ends in something other than
/// `.sql`, such as `.dump`.
#[derive(Clone)]
pub struct SchemaFile {
    /// Where the dump came from, for messages.
    pub path: PathBuf,
    contents: Cow<'static, [u8]>,
}

impl fmt::Debug for SchemaFile {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_tuple("SchemaFile").field(&self.path).finish()
    }
}

impl SchemaFile {
    /// The dump's path relative to `base_path`, for messages.
    #[must_use]
    pub fn display_path(&self, base_path: &Path) -> String {
        self.path
            .strip_prefix(base_path)
            .unwrap_or(&self.path)
            .display()
            .to_string()
    }

    /// Read the dump at `path`, or `None` when there's no file there.
    ///
    /// # Errors
    ///
    /// Returns an error when the file exists but can't be read.
    pub fn read(path: &Path) -> Result<Option<Self>> {
        if !path.is_file() {
            return Ok(None);
        }
        let contents = std::fs::read(path)
            .map_err(|error| crate::error::fail(format!("failed to read `{}`: {error}", path.display())))?;
        Ok(Some(Self {
            path: path.to_owned(),
            contents: Cow::Owned(contents),
        }))
    }

    /// The dump's bytes.
    #[must_use]
    pub fn contents(&self) -> &[u8] {
        &self.contents
    }

    #[cfg(feature = "database-postgres")]
    fn is_sql(&self) -> bool {
        self.path.extension().is_some_and(|extension| extension == "sql")
    }
}

/// Write the connection's schema to `path`, followed by the `migrations` table's rows unless
/// `migration_data` is false or there's no such table.
///
/// # Errors
///
/// Returns an error when the database's client isn't installed or fails, or the file can't be
/// written.
pub async fn dump(connection: &Connection, path: &Path, migration_data: bool) -> Result<()> {
    #[cfg(feature = "database-wasi")]
    if connection.is_wasi() {
        return Err(crate::error::fail(
            "schema dump is not supported on WASI transport connections",
        ));
    }
    let migration_data = migration_data && connection.schema().has_table("migrations").await?;
    let dumped = match connection.driver() {
        #[cfg(feature = "database-postgres")]
        Driver::Postgres => {
            let client = Client::postgres(connection)?;
            let mut dumped = client
                .run("pg_dump", &["--no-owner", "--no-acl", "--schema-only"], None)
                .await?;
            if migration_data {
                let schema: String = connection
                    .query("SELECT current_schema()")
                    .use_write_connection()
                    .scalar()
                    .await?
                    .ok_or_else(|| crate::error::fail("the PostgreSQL connection has no current schema"))?;
                let table = format!("{schema}.migrations");
                dumped.extend(
                    client
                        .run(
                            "pg_dump",
                            &["--no-owner", "--no-acl", "-t", &table, "--data-only"],
                            None,
                        )
                        .await?,
                );
            }
            dumped
        }
        #[cfg(feature = "database-mysql")]
        Driver::MySql | Driver::MariaDb => {
            let client = Client::mysql(connection)?;
            let schema = client.mysqldump(&["--routines", "--no-data"]).await?;
            let schema = String::from_utf8_lossy(&schema);
            let auto_increment = regex::Regex::new(r"(?i)\s+AUTO_INCREMENT=[0-9]+").expect("the pattern is valid");
            let mut dumped = auto_increment.replace_all(&schema, "").into_owned().into_bytes();
            if migration_data {
                dumped.extend(
                    client
                        .mysqldump(&[
                            "migrations",
                            "--no-create-info",
                            "--skip-extended-insert",
                            "--skip-routines",
                            "--compact",
                            "--complete-insert",
                        ])
                        .await?,
                );
            }
            dumped
        }
        #[cfg(feature = "database-sqlite")]
        Driver::Sqlite => dump_sqlite(connection, migration_data).await?,
        #[cfg_attr(
            all(
                feature = "database-postgres",
                feature = "database-mysql",
                feature = "database-sqlite"
            ),
            expect(unreachable_patterns, reason = "every driver is enabled")
        )]
        _ => unreachable!("a connection's driver is always an enabled one"),
    };

    if let Some(directory) = path.parent() {
        std::fs::create_dir_all(directory)
            .map_err(|error| crate::error::fail(format!("failed to create `{}`: {error}", directory.display())))?;
    }
    std::fs::write(path, dumped)
        .map_err(|error| crate::error::fail(format!("failed to write `{}`: {error}", path.display())))
}

/// `sqlite3`'s schema without SQLite's own tables or the shadow tables of virtual tables, which
/// creating the virtual table creates, then the `migrations` table's `INSERT` statements.
#[cfg(feature = "database-sqlite")]
async fn dump_sqlite(connection: &Connection, migration_data: bool) -> Result<Vec<u8>> {
    let client = Client::sqlite(connection)?;
    let schema = client.run("sqlite3", &[".schema --indent"], None).await?;
    let internal = regex::Regex::new(r"(?is)CREATE TABLE sqlite_.+?\);[\r\n]+").expect("the pattern is valid");
    let mut schema = internal.replace_all(&String::from_utf8_lossy(&schema), "").into_owned();

    let shadows = connection
        .query("SELECT name FROM pragma_table_list WHERE schema = 'main' AND type = 'shadow'")
        .use_write_connection()
        .select()
        .await?;
    for row in &shadows {
        let name: String = row.try_get("name")?;
        for quote in ['\'', '"'] {
            let pattern = format!(
                r"(?m)^CREATE TABLE IF NOT EXISTS {quote}{}{quote}[^;]*;\r?\n",
                regex::escape(&name)
            );
            schema = regex::Regex::new(&pattern)
                .expect("the pattern is escaped")
                .replace_all(&schema, "")
                .into_owned();
        }
    }
    schema.push('\n');

    if migration_data {
        let rows = client.run("sqlite3", &[".dump 'migrations'"], None).await?;
        let insert = regex::Regex::new(r"(?i)^\s*(--|INSERT\s)").expect("the pattern is valid");
        for line in String::from_utf8_lossy(&rows)
            .lines()
            .filter(|line| insert.is_match(line))
        {
            schema.push_str(line);
            schema.push('\n');
        }
    }

    Ok(schema.into_bytes())
}

/// Load a dump into the connection's database.
///
/// # Errors
///
/// Returns an error when the database's client isn't installed or fails, or a statement in the
/// dump fails.
pub async fn load(connection: &Connection, dump: &SchemaFile) -> Result<()> {
    #[cfg(feature = "database-wasi")]
    if connection.is_wasi() {
        let sql = String::from_utf8_lossy(dump.contents()).into_owned();
        connection.query(crate::db::AssertSqlSafe(sql)).unprepared().await?;
        return Ok(());
    }
    match connection.driver() {
        #[cfg(feature = "database-postgres")]
        Driver::Postgres => {
            let client = Client::postgres(connection)?;
            let stdin = Some(dump.contents());
            if dump.is_sql() {
                client
                    .run("psql", &["-v", "ON_ERROR_STOP=1", "--file=-"], stdin)
                    .await?;
            } else {
                let options = ["--no-owner", "--no-acl", "--clean", "--if-exists"];
                client.run("pg_restore", &options, stdin).await?;
            }
            // The load replaced tables that pooled connections may have prepared statements for...
            // and PostgreSQL refuses a prepared statement whose table changed shape...
            connection.disconnect();
        }
        #[cfg(feature = "database-mysql")]
        Driver::MySql | Driver::MariaDb => {
            let client = Client::mysql(connection)?;
            let database = format!("--database={}", client.database);
            client.run("mysql", &[&database], Some(dump.contents())).await?;
        }
        #[cfg(feature = "database-sqlite")]
        Driver::Sqlite => {
            let client = Client::sqlite(connection)?;
            if client.in_memory {
                let sql = String::from_utf8_lossy(dump.contents()).into_owned();
                connection.query(AssertSqlSafe(sql)).unprepared().await?;
            } else {
                client.run("sqlite3", &[], Some(dump.contents())).await?;
            }
        }
        #[cfg_attr(
            all(
                feature = "database-postgres",
                feature = "database-mysql",
                feature = "database-sqlite"
            ),
            expect(unreachable_patterns, reason = "every driver is enabled")
        )]
        _ => unreachable!("a connection's driver is always an enabled one"),
    }
    Ok(())
}

/// A private temporary file holding `contents`, deleted when it drops.
#[cfg(feature = "database-mysql")]
fn temporary(contents: &[u8]) -> Result<tempfile::NamedTempFile> {
    use std::io::Write as _;

    let mut file = tempfile::NamedTempFile::new()?;
    file.write_all(contents)?;
    file.flush()?;
    Ok(file)
}

/// How to run the database's command-line clients against the connection's writer: the
/// arguments that connect, which come before a command's own, and the environment.
struct Client {
    /// Arguments before the command's own, such as `--host=127.0.0.1`.
    connect: Vec<OsString>,
    env: Vec<(&'static str, OsString)>,
    /// Empty private directory whose missing `root.crt` disables libpq's fallback CA check in
    /// `prefer`/`require` mode, kept alive as long as the client.
    #[cfg(all(feature = "database-postgres", not(target_arch = "wasm32")))]
    _no_root_cert: Option<tempfile::TempDir>,
    /// MySQL's option file with the password, which lives as long as the client.
    #[cfg(feature = "database-mysql")]
    _defaults: Option<tempfile::NamedTempFile>,
    /// The MySQL database's name, which `mysqldump` takes before the tables to dump.
    #[cfg(feature = "database-mysql")]
    database: String,
    #[cfg(feature = "database-mysql")]
    mariadb: bool,
    #[cfg(feature = "database-sqlite")]
    in_memory: bool,
}

impl Client {
    fn new(connect: Vec<OsString>, env: Vec<(&'static str, OsString)>) -> Self {
        Self {
            connect,
            env,
            #[cfg(all(feature = "database-postgres", not(target_arch = "wasm32")))]
            _no_root_cert: None,
            #[cfg(feature = "database-mysql")]
            _defaults: None,
            #[cfg(feature = "database-mysql")]
            database: String::new(),
            #[cfg(feature = "database-mysql")]
            mariadb: false,
            #[cfg(feature = "database-sqlite")]
            in_memory: false,
        }
    }

    /// `pg_dump`, `psql`, and `pg_restore` take the password from `PGPASSWORD` and the TLS mode
    /// and certificate paths from `PGSSLMODE`, `PGSSLROOTCERT`, `PGSSLCERT`, and `PGSSLKEY`. In
    /// `prefer`/`require` mode, `PGSSLROOTCERT` points to a nonexistent path inside a private
    /// temporary directory so libpq doesn't upgrade to CA verification via an inherited
    /// `PGSSLROOTCERT` or `~/.postgresql/root.crt`, matching the pool's `NoCertificateVerification`.
    #[cfg(feature = "database-postgres")]
    fn postgres(connection: &Connection) -> Result<Self> {
        let (source, host_override) = connection.writer_target();
        let options = match DriverOptions::resolve(&source, Path::new(""), host_override.as_deref())? {
            DriverOptions::Postgres(options) => options,
            #[cfg(any(feature = "database-mysql", feature = "database-sqlite", feature = "database-wasi"))]
            _ => return Err(crate::error::fail("database connection doesn't use PostgreSQL")),
        };
        let host = match &options.socket {
            Some(socket) => socket.to_string_lossy().into_owned(),
            None => options.host.clone(),
        };
        let mut env = Vec::new();
        if options.socket.is_none()
            && let Some(hostaddr) = options.hostaddr
        {
            env.push(("PGHOSTADDR", OsString::from(hostaddr.to_string())));
        }
        if let Some(password) = &options.password {
            env.push(("PGPASSWORD", OsString::from(password)));
        }
        let ssl_mode = match options.ssl_mode {
            SslMode::Disable => "disable",
            SslMode::Prefer => "prefer",
            SslMode::Require => "require",
            SslMode::VerifyCa => "verify-ca",
            SslMode::VerifyFull => "verify-full",
        };
        env.push(("PGSSLMODE", OsString::from(ssl_mode)));
        #[cfg(not(target_arch = "wasm32"))]
        let mut no_root_cert = None;
        match options.ssl_mode {
            SslMode::VerifyCa | SslMode::VerifyFull => {
                if let Some(path) = &options.ssl_root_cert {
                    env.push(("PGSSLROOTCERT", path.clone().into_os_string()));
                }
            }
            SslMode::Prefer | SslMode::Require => {
                #[cfg(not(target_arch = "wasm32"))]
                {
                    let dir = tempfile::TempDir::new()?;
                    env.push((
                        "PGSSLROOTCERT",
                        dir.path().join("nonexistent-root.crt").into_os_string(),
                    ));
                    no_root_cert = Some(dir);
                }
            }
            SslMode::Disable => {}
        }
        for (name, path) in [
            ("PGSSLCERT", options.ssl_client_cert.as_ref()),
            ("PGSSLKEY", options.ssl_client_key.as_ref()),
        ] {
            if let Some(path) = path {
                env.push((name, path.clone().into_os_string()));
            }
        }
        // PostgreSQL defaults the database to the login role's name, as the pool does.
        let database = options.database.as_deref().unwrap_or(&options.username);
        let connect = vec![
            format!("--host={host}").into(),
            format!("--port={}", options.port).into(),
            format!("--username={}", options.username).into(),
            format!("--dbname={database}").into(),
        ];
        #[cfg(not(target_arch = "wasm32"))]
        let mut client = Self::new(connect, env);
        #[cfg(target_arch = "wasm32")]
        let client = Self::new(connect, env);
        #[cfg(not(target_arch = "wasm32"))]
        {
            client._no_root_cert = no_root_cert;
        }
        Ok(client)
    }

    /// `mysqldump` and `mysql` read the password from a private option file, named first.
    #[cfg(feature = "database-mysql")]
    fn mysql(connection: &Connection) -> Result<Self> {
        let (source, host_override) = connection.writer_target();
        let options = match DriverOptions::resolve(&source, Path::new(""), host_override.as_deref())? {
            DriverOptions::MySql { options, .. } => options,
            #[cfg(any(
                feature = "database-postgres",
                feature = "database-sqlite",
                feature = "database-wasi"
            ))]
            _ => return Err(crate::error::fail("database connection doesn't use MySQL")),
        };
        let database = options
            .database
            .as_deref()
            .ok_or_else(|| crate::error::fail("the database connection doesn't name a database to dump or load"))?;

        // An option file's double-quoted values unescape `\\` and `\"`, and keep `#` literally...
        let quote = |value: &str| format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\""));
        let mut lines = vec!["[client]".to_owned()];
        match &options.socket {
            Some(socket) => lines.push(format!("socket={}", quote(&socket.to_string_lossy()))),
            None => {
                lines.push("protocol=tcp".to_owned());
                lines.push(format!("host={}", quote(&options.host)));
                lines.push(format!("port={}", options.port));
            }
        }
        lines.push(format!("user={}", quote(&options.username)));
        if let Some(password) = &options.password {
            lines.push(format!("password={}", quote(password)));
        }
        lines.push(String::new());
        let defaults = temporary(lines.join("\n").as_bytes())?;
        let connect = vec![format!("--defaults-extra-file={}", defaults.path().display()).into()];

        let mut client = Self::new(connect, Vec::new());
        client._defaults = Some(defaults);
        client.database = database.to_owned();
        client.mariadb = connection.driver() == Driver::MariaDb;
        Ok(client)
    }

    #[cfg(feature = "database-sqlite")]
    fn sqlite(connection: &Connection) -> Result<Self> {
        let options = match DriverOptions::resolve(&connection.writer_source(), &connection.base_path(), None)? {
            DriverOptions::Sqlite(options) => options,
            #[cfg(feature = "database-wasi")]
            DriverOptions::Wasi(_) => {
                return Err(crate::error::fail(
                    "schema dump is not supported on WASI transport connections",
                ));
            }
            #[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
            _ => return Err(crate::error::fail("database connection doesn't use SQLite")),
        };
        let mut client = Self::new(vec![options.filename.as_os_str().into()], Vec::new());
        client.in_memory = options.in_memory || options.filename == Path::new(":memory:");
        Ok(client)
    }

    /// `mysqldump` with the flags every dump uses, retried without `--column-statistics=0` or
    /// `--set-gtid-purged=OFF` when the client doesn't know them, as MariaDB's doesn't.
    #[cfg(feature = "database-mysql")]
    async fn mysqldump(&self, arguments: &[&str]) -> Result<Vec<u8>> {
        let mut flags = vec![
            "--no-tablespaces",
            "--skip-add-locks",
            "--skip-comments",
            "--skip-set-charset",
            "--tz-utc",
            "--column-statistics=0",
        ];
        if !self.mariadb {
            flags.push("--set-gtid-purged=OFF");
        }
        // The table to dump, if any, follows the database's name...
        let (tables, options): (Vec<&str>, Vec<&str>) = arguments.iter().partition(|arg| !arg.starts_with('-'));
        loop {
            let command: Vec<&str> = flags
                .iter()
                .copied()
                .chain([self.database.as_str()])
                .chain(tables.iter().copied())
                .chain(options.iter().copied())
                .collect();
            match self.run_with("mysqldump", &command, None).await {
                Ok(output) => return Ok(output),
                Err(Failure::Rejected(stderr)) => {
                    let rejected = if stderr.contains("column-statistics") || stderr.contains("column_statistics") {
                        "--column-statistics=0"
                    } else if stderr.contains("set-gtid-purged") {
                        "--set-gtid-purged=OFF"
                    } else {
                        return Err(failed("mysqldump", &stderr));
                    };
                    if !flags.contains(&rejected) {
                        return Err(failed("mysqldump", &stderr));
                    }
                    flags.retain(|flag| *flag != rejected);
                }
                Err(Failure::Error(error)) => return Err(error),
            }
        }
    }

    /// Run `program` with the connection's arguments around `arguments`, feeding it `stdin`, and
    /// return what it wrote to standard output.
    async fn run(&self, program: &'static str, arguments: &[&str], stdin: Option<&[u8]>) -> Result<Vec<u8>> {
        match self.run_with(program, arguments, stdin).await {
            Ok(output) => Ok(output),
            Err(Failure::Rejected(stderr)) => Err(failed(program, &stderr)),
            Err(Failure::Error(error)) => Err(error),
        }
    }

    // A WebAssembly guest can't start a process.
    #[cfg(target_arch = "wasm32")]
    #[expect(clippy::unused_async, reason = "the same signature as where the client runs")]
    async fn run_with(&self, program: &'static str, _: &[&str], _: Option<&[u8]>) -> Result<Vec<u8>, Failure> {
        let _ = (&self.connect, &self.env);
        Err(Failure::Error(crate::error::fail(format!(
            "schema dumps run `{program}`, which WebAssembly can't: dump or load the schema from a native build"
        ))))
    }

    #[cfg(not(target_arch = "wasm32"))]
    async fn run_with(
        &self,
        program: &'static str,
        arguments: &[&str],
        stdin: Option<&[u8]>,
    ) -> Result<Vec<u8>, Failure> {
        let mut command = tokio::process::Command::new(program);
        command
            .args(&self.connect)
            .args(arguments)
            .envs(self.env.iter().map(|(key, value)| (key, value)))
            .stdin(if stdin.is_some() { Stdio::piped() } else { Stdio::null() })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = command.spawn().map_err(|error| {
            Failure::Error(match error.kind() {
                std::io::ErrorKind::NotFound => {
                    let (client, package) = package(program);
                    crate::error::fail(format!(
                        "schema dumps need `{program}`, which isn't installed; install {client}, such as the `{package}` package"
                    ))
                }
                _ => crate::error::fail(format!("failed to run `{program}`: {error}")),
            })
        })?;

        let input = child.stdin.take();
        let write = async {
            if let (Some(mut input), Some(stdin)) = (input, stdin) {
                // A client that exits early closes its end, and its exit status reports why...
                let _ = input.write_all(stdin).await;
            }
        };
        let ((), output) = tokio::join!(write, child.wait_with_output());
        let output =
            output.map_err(|error| Failure::Error(crate::error::fail(format!("`{program}` failed: {error}"))))?;
        if output.status.success() {
            Ok(output.stdout)
        } else {
            let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
            Err(Failure::Rejected(if stderr.is_empty() {
                output.status.to_string()
            } else {
                stderr
            }))
        }
    }
}

enum Failure {
    /// The client ran and failed, with what it wrote to standard error.
    #[cfg_attr(target_arch = "wasm32", expect(dead_code, reason = "no client runs on WebAssembly"))]
    Rejected(String),
    Error(crate::Error),
}

fn failed(program: &str, stderr: &str) -> crate::Error {
    crate::error::fail(format!("`{program}` failed: {stderr}"))
}

/// The client a program belongs to, and a package that installs it.
#[cfg_attr(target_arch = "wasm32", expect(dead_code, reason = "no client runs on WebAssembly"))]
fn package(program: &str) -> (&'static str, &'static str) {
    match program {
        "pg_dump" | "psql" | "pg_restore" => ("PostgreSQL's client", "postgresql-client"),
        "mysqldump" | "mysql" => ("MySQL's client", "mysql-client"),
        _ => ("SQLite's command-line shell", "sqlite3"),
    }
}

#[cfg(all(test, feature = "database-postgres", not(target_arch = "wasm32")))]
mod tests {
    use std::ffi::OsString;
    use std::path::Path;

    use crate::config::database::{ConnectionConfig, Database};
    use crate::db::DatabaseManager;

    use super::Client;

    #[test]
    fn postgres_client_passes_pghostaddr_for_tcp_and_omits_it_for_socket() {
        let tcp = DatabaseManager::new(&Database::default(), Path::new("/tmp"))
            .connect(ConnectionConfig::new(
                "postgres://app:secret@db.internal:5432/mydb?hostaddr=192.0.2.10&sslmode=verify-full",
            ))
            .unwrap();
        let client = Client::postgres(&tcp).unwrap();
        assert!(client.connect.contains(&OsString::from("--host=db.internal")));
        assert!(client.env.contains(&("PGHOSTADDR", OsString::from("192.0.2.10"))));
        assert!(client.env.contains(&("PGSSLMODE", OsString::from("verify-full"))));

        let socket = DatabaseManager::new(&Database::default(), Path::new("/tmp"))
            .connect(ConnectionConfig::new(
                "postgres://app:secret@db.internal:5432/mydb?host=/var/run/postgresql&hostaddr=192.0.2.10",
            ))
            .unwrap();
        let client = Client::postgres(&socket).unwrap();
        assert!(client.connect.contains(&OsString::from("--host=/var/run/postgresql")));
        assert!(!client.env.iter().any(|(k, _)| *k == "PGHOSTADDR"));

        let mut addr_writer_cfg =
            ConnectionConfig::new("postgres://app:secret@base.invalid:5432/mydb?hostaddr=192.0.2.10");
        addr_writer_cfg.write = Some(crate::config::database::Endpoint::hosts(["192.0.2.20:5433"]));
        let addr_writer = DatabaseManager::new(&Database::default(), Path::new("/tmp"))
            .connect(addr_writer_cfg)
            .unwrap();
        let client = Client::postgres(&addr_writer).unwrap();
        assert!(client.connect.contains(&OsString::from("--host=192.0.2.20")));
        assert!(client.connect.contains(&OsString::from("--port=5433")));
        assert!(!client.env.iter().any(|(k, _)| *k == "PGHOSTADDR"));

        let mut url_writer_cfg =
            ConnectionConfig::new("postgres://app:secret@base.invalid:5432/mydb?hostaddr=192.0.2.10");
        url_writer_cfg.write = Some(crate::config::database::Endpoint::new(
            "postgres://app:secret@writer.internal:5432/mydb?hostaddr=192.0.2.30",
        ));
        let url_writer = DatabaseManager::new(&Database::default(), Path::new("/tmp"))
            .connect(url_writer_cfg)
            .unwrap();
        let client = Client::postgres(&url_writer).unwrap();
        assert!(client.connect.contains(&OsString::from("--host=writer.internal")));
        assert!(client.env.contains(&("PGHOSTADDR", OsString::from("192.0.2.30"))));

        let mut mixed_writer_cfg = ConnectionConfig::new("postgres://app@db-a");
        mixed_writer_cfg.write = Some("db-a,postgres://app@db-b/app".parse().unwrap());
        let mixed_writer = DatabaseManager::new(&Database::default(), Path::new("/tmp"))
            .connect(mixed_writer_cfg)
            .unwrap();
        let client = Client::postgres(&mixed_writer).unwrap();
        assert!(client.connect.contains(&OsString::from("--host=db-b")));
        assert!(client.connect.contains(&OsString::from("--dbname=app")));

        let mut implicit_db_cfg = ConnectionConfig::new("postgres://app@db-a/app");
        implicit_db_cfg.write = Some(
            "db-a,postgres://app@db-b?sslmode=verify-full&sslrootcert=/ca.pem&sslcert=/client.pem&sslkey=/client.key"
                .parse()
                .unwrap(),
        );
        let implicit_db = DatabaseManager::new(&Database::default(), Path::new("/tmp"))
            .connect(implicit_db_cfg)
            .unwrap();
        let client = Client::postgres(&implicit_db).unwrap();
        assert!(client.connect.contains(&OsString::from("--host=db-b")));
        assert!(client.connect.contains(&OsString::from("--dbname=app")));
        assert!(client.env.contains(&("PGSSLMODE", OsString::from("verify-full"))));
        assert!(client.env.contains(&("PGSSLROOTCERT", OsString::from("/ca.pem"))));
        assert!(client.env.contains(&("PGSSLCERT", OsString::from("/client.pem"))));
        assert!(client.env.contains(&("PGSSLKEY", OsString::from("/client.key"))));

        let require = DatabaseManager::new(&Database::default(), Path::new("/tmp"))
            .connect(ConnectionConfig::new(
                "postgres://app@db/app?sslmode=require&sslrootcert=/ca.pem&sslcert=/client.pem&sslkey=/client.key",
            ))
            .unwrap();
        let client = Client::postgres(&require).unwrap();
        assert!(client.env.contains(&("PGSSLMODE", OsString::from("require"))));
        let root_cert = client
            .env
            .iter()
            .find_map(|(k, v)| (*k == "PGSSLROOTCERT").then_some(Path::new(v)))
            .expect("require mode sets PGSSLROOTCERT to block libpq fallback");
        assert!(!root_cert.exists());
        assert!(root_cert.parent().is_some_and(Path::is_dir));
        assert!(client.env.contains(&("PGSSLCERT", OsString::from("/client.pem"))));
        assert!(client.env.contains(&("PGSSLKEY", OsString::from("/client.key"))));

        // Subprocess check: overrides an inherited PGSSLROOTCERT and a default ~/.postgresql/root.crt.
        let fake_home = tempfile::TempDir::new().unwrap();
        let pg_dir = fake_home.path().join(".postgresql");
        std::fs::create_dir_all(&pg_dir).unwrap();
        std::fs::write(pg_dir.join("root.crt"), b"staging ca").unwrap();
        let output = std::process::Command::new("sh")
            .args(["-c", "printf '%s' \"$PGSSLROOTCERT\""])
            .env("HOME", fake_home.path())
            .env("PGSSLROOTCERT", "/inherited/ca.pem")
            .envs(client.env.iter().map(|(k, v)| (*k, v)))
            .output()
            .unwrap();
        assert!(output.status.success());
        let child_root = Path::new(std::str::from_utf8(&output.stdout).unwrap());
        assert_eq!(child_root, root_cert);
        assert!(!child_root.exists());
    }
}
