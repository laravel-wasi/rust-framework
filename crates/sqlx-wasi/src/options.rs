use std::fmt;
use std::str::FromStr;
use std::sync::Arc;

use url::Url;

use crate::memory::MemorySqlTransport;
use crate::transport::{SqlError, SqlTransport, get_transport};

/// Connection options for a WASI/Workers SQLite-dialect transport connection.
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
        }
    }

    /// Connect directly to an explicit [`SqlTransport`] without going through the global registry.
    #[must_use]
    pub fn from_transport(name: impl Into<String>, transport: Arc<dyn SqlTransport>) -> Self {
        Self {
            name: name.into(),
            scheme: "wasi-sqlite".to_owned(),
            transport: Some(transport),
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

    /// URL scheme (e.g. `"wasi-sqlite"`, `"d1"`, `"sqlite"`).
    #[must_use]
    pub fn scheme(&self) -> &str {
        &self.scheme
    }

    /// Inline [`SqlTransport`] attached directly to these options, if any.
    #[must_use]
    pub fn transport(&self) -> Option<&Arc<dyn SqlTransport>> {
        self.transport.as_ref()
    }

    /// Parse options from a [`Url`].
    ///
    /// # Errors
    ///
    /// Returns [`SqlError::Unsupported`] when the URL scheme is not `wasi-sqlite`, `d1`, or `sqlite`.
    pub fn from_url(url: &Url) -> Result<Self, SqlError> {
        let scheme = url.scheme();
        if !matches!(scheme, "wasi-sqlite" | "d1" | "sqlite") {
            return Err(SqlError::Unsupported(format!(
                "unsupported WASI SQL URL scheme `{scheme}`"
            )));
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
        })
    }

    /// Resolve the backing [`SqlTransport`] for these options.
    ///
    /// # Errors
    ///
    /// Returns [`SqlError::NoSuchDatabase`] when no inline transport was provided and no transport
    /// is registered under `self.name`.
    pub fn resolve_transport(&self) -> Result<Arc<dyn SqlTransport>, SqlError> {
        if let Some(transport) = &self.transport {
            return Ok(Arc::clone(transport));
        }
        if self.name == ":memory:" || self.name == "memory" {
            return Ok(Arc::new(MemorySqlTransport::new()));
        }
        get_transport(&self.name).ok_or_else(|| {
            SqlError::NoSuchDatabase(format!(
                "{} (call `sqlx_wasi::register_transport` or construct `WasiConnectOptions::from_transport`)",
                self.name
            ))
        })
    }
}

impl FromStr for WasiConnectOptions {
    type Err = SqlError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let trimmed = s.trim();
        if trimmed == "wasi-sqlite::memory:" || trimmed == "sqlite::memory:" || trimmed == "d1::memory:" {
            return Ok(Self::in_memory());
        }
        let url =
            Url::parse(trimmed).map_err(|err| SqlError::Unsupported(format!("invalid WASI SQL URL `{s}`: {err}")))?;
        Self::from_url(&url)
    }
}
