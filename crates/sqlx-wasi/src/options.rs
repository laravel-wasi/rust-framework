use std::fmt;
use std::future::Future;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use log::LevelFilter;
use sqlx_core::connection::{ConnectOptions, LogSettings};
use sqlx_core::error::Error;
use url::Url;

use crate::connection::WasiConnection;
use crate::memory::MemorySqlTransport;
use crate::transport::{SqlTransport, get_transport};

/// Connection options for [`crate::WasiDb`].
///
/// Connections either hold an explicit [`SqlTransport`] (via [`Self::from_transport`] or
/// [`Self::in_memory`]) or resolve a named transport registered with
/// [`crate::register_transport`] when connecting (for URLs such as `wasi-sqlite://default` or
/// `d1://DB`).
#[derive(Clone)]
pub struct WasiConnectOptions {
    pub(crate) name: String,
    pub(crate) scheme: String,
    pub(crate) transport: Option<Arc<dyn SqlTransport>>,
    pub(crate) log_settings: LogSettings,
}

impl fmt::Debug for WasiConnectOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WasiConnectOptions")
            .field("scheme", &self.scheme)
            .field("name", &self.name)
            .field("has_transport", &self.transport.is_some())
            .finish()
    }
}

impl WasiConnectOptions {
    /// Connect to a logical database registered via [`crate::register_transport`].
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            scheme: "wasi-sqlite".to_owned(),
            transport: None,
            log_settings: LogSettings::default(),
        }
    }

    /// Connect directly to an explicit [`SqlTransport`] without going through the global registry.
    #[must_use]
    pub fn from_transport(name: impl Into<String>, transport: Arc<dyn SqlTransport>) -> Self {
        Self {
            name: name.into(),
            scheme: "wasi-sqlite".to_owned(),
            transport: Some(transport),
            log_settings: LogSettings::default(),
        }
    }

    /// Create options backed by a fresh pure-Rust [`MemorySqlTransport`].
    ///
    /// Cloning the returned options shares the same in-memory database, so multiple connections
    /// opened from it see the same tables and rows.
    #[must_use]
    pub fn in_memory() -> Self {
        Self::from_transport(":memory:", Arc::new(MemorySqlTransport::new()))
    }

    /// Logical database name (e.g. `"default"`, `"DB"`, or `":memory:"`).
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Inline [`SqlTransport`] attached directly to these options, if any.
    #[must_use]
    pub fn transport(&self) -> Option<&Arc<dyn SqlTransport>> {
        self.transport.as_ref()
    }

    /// Resolve the backing [`SqlTransport`] for these options.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Configuration`] when no inline transport was provided and no transport is
    /// registered under `self.name`.
    pub fn resolve_transport(&self) -> Result<Arc<dyn SqlTransport>, Error> {
        if let Some(transport) = &self.transport {
            return Ok(Arc::clone(transport));
        }
        if self.name == ":memory:" || self.name == "memory" {
            return Ok(Arc::new(MemorySqlTransport::new()));
        }
        get_transport(&self.name).ok_or_else(|| {
            Error::Configuration(
                format!(
                    "no SQL transport registered for `{}` (call `sqlx_wasi::register_transport` \
                     or construct `WasiConnectOptions::from_transport`)",
                    self.name
                )
                .into(),
            )
        })
    }
}

impl FromStr for WasiConnectOptions {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let trimmed = s.trim();
        if trimmed == "wasi-sqlite::memory:" || trimmed == "sqlite::memory:" || trimmed == "d1::memory:" {
            return Ok(Self::in_memory());
        }
        let url = Url::parse(trimmed)
            .map_err(|err| Error::Configuration(format!("invalid WASI SQL URL `{s}`: {err}").into()))?;
        Self::from_url(&url)
    }
}

impl ConnectOptions for WasiConnectOptions {
    type Connection = WasiConnection;

    fn from_url(url: &Url) -> Result<Self, Error> {
        let scheme = url.scheme();
        if !matches!(scheme, "wasi-sqlite" | "d1" | "sqlite") {
            return Err(Error::Configuration(
                format!("unsupported WASI SQL URL scheme `{scheme}`").into(),
            ));
        }

        let host = url.host_str().unwrap_or("");
        let path = url.path().trim_start_matches('/');
        let name = if !host.is_empty() && !path.is_empty() {
            format!("{host}/{path}")
        } else if !host.is_empty() {
            host.to_owned()
        } else if !path.is_empty() {
            path.to_owned()
        } else {
            "default".to_owned()
        };

        if name == ":memory:" || name == "memory" {
            return Ok(Self::in_memory());
        }

        Ok(Self {
            name,
            scheme: scheme.to_owned(),
            transport: None,
            log_settings: LogSettings::default(),
        })
    }

    fn to_url_lossy(&self) -> Url {
        let encoded = format!("{}://{}", self.scheme, self.name);
        Url::parse(&encoded)
            .unwrap_or_else(|_| Url::parse("wasi-sqlite://default").expect("static fallback URL is valid"))
    }

    fn connect(&self) -> impl Future<Output = Result<Self::Connection, Error>> + Send + '_ {
        let result = self.resolve_transport().map(|transport| {
            let session = transport.open_session().unwrap_or(transport);
            WasiConnection::new(session, self.log_settings.clone())
        });
        async move { result }
    }

    fn log_statements(mut self, level: LevelFilter) -> Self {
        self.log_settings.log_statements(level);
        self
    }

    fn log_slow_statements(mut self, level: LevelFilter, duration: Duration) -> Self {
        self.log_settings.log_slow_statements(level, duration);
        self
    }
}
