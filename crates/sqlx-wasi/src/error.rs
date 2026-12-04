use std::borrow::Cow;
use std::error::Error as StdError;
use std::fmt;

use sqlx_core::error::{DatabaseError, ErrorKind};

use crate::transport::SqlError;

/// A SQLite-dialect database error produced by a [`crate::SqlTransport`].
#[derive(Debug)]
pub struct WasiDatabaseError {
    message: String,
    code: Option<String>,
    kind: ErrorKind,
}

impl WasiDatabaseError {
    /// Construct a database error from a message, classifying SQLite constraint and busy codes.
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        let message = message.into();
        let lower = message.to_ascii_lowercase();

        let (code, kind) = if lower.contains("unique constraint failed")
            || lower.contains("primary key constraint failed")
            || lower.contains("is not unique")
        {
            (Some("2067".to_owned()), ErrorKind::UniqueViolation)
        } else if lower.contains("foreign key constraint failed") {
            (Some("787".to_owned()), ErrorKind::ForeignKeyViolation)
        } else if lower.contains("not null constraint failed") {
            (Some("1299".to_owned()), ErrorKind::NotNullViolation)
        } else if lower.contains("check constraint failed") {
            (Some("275".to_owned()), ErrorKind::CheckViolation)
        } else if lower.contains("database is locked") || lower.contains("busy") {
            (Some("5".to_owned()), ErrorKind::Other)
        } else if lower.contains("database table is locked") {
            (Some("6".to_owned()), ErrorKind::Other)
        } else {
            (None, ErrorKind::Other)
        };

        Self { message, code, kind }
    }

    /// Convert a [`SqlError`] into a [`sqlx_core::Error`].
    #[must_use]
    pub fn into_sqlx_error(err: SqlError) -> sqlx_core::Error {
        match err {
            SqlError::Query(msg) => sqlx_core::Error::Database(Box::new(Self::new(msg))),
            SqlError::NoSuchDatabase(msg) => sqlx_core::Error::Configuration(format!("no such database: {msg}").into()),
            SqlError::AccessDenied(msg) => {
                sqlx_core::Error::Configuration(format!("database access denied: {msg}").into())
            }
            SqlError::Unsupported(msg) => sqlx_core::Error::Protocol(format!("unsupported sql operation: {msg}")),
            SqlError::Io(msg) => sqlx_core::Error::Io(std::io::Error::other(msg)),
        }
    }
}

impl fmt::Display for WasiDatabaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl StdError for WasiDatabaseError {}

impl DatabaseError for WasiDatabaseError {
    fn message(&self) -> &str {
        &self.message
    }

    fn code(&self) -> Option<Cow<'_, str>> {
        self.code.as_deref().map(Cow::Borrowed)
    }

    fn as_error(&self) -> &(dyn StdError + Send + Sync + 'static) {
        self
    }

    fn as_error_mut(&mut self) -> &mut (dyn StdError + Send + Sync + 'static) {
        self
    }

    fn into_error(self: Box<Self>) -> Box<dyn StdError + Send + Sync + 'static> {
        self
    }

    fn kind(&self) -> ErrorKind {
        match self.kind {
            ErrorKind::UniqueViolation => ErrorKind::UniqueViolation,
            ErrorKind::ForeignKeyViolation => ErrorKind::ForeignKeyViolation,
            ErrorKind::NotNullViolation => ErrorKind::NotNullViolation,
            ErrorKind::CheckViolation => ErrorKind::CheckViolation,
            ErrorKind::ExclusionViolation => ErrorKind::ExclusionViolation,
            _ => ErrorKind::Other,
        }
    }
}
