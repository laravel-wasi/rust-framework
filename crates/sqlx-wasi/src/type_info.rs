use std::fmt;

use sqlx_core::type_info::TypeInfo;

use crate::transport::SqlValue;

/// SQLite-dialect storage class used by [`WasiTypeInfo`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WasiDataType {
    Null,
    Bool,
    Int64,
    Float,
    Text,
    Blob,
}

/// Type metadata for a [`crate::WasiDb`] column or parameter.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct WasiTypeInfo(pub WasiDataType);

impl WasiTypeInfo {
    /// Infer SQLite type info from a dynamic [`SqlValue`].
    #[must_use]
    pub const fn from_value(value: &SqlValue) -> Self {
        match value {
            SqlValue::Null => Self(WasiDataType::Null),
            SqlValue::Integer(_) => Self(WasiDataType::Int64),
            SqlValue::Real(_) => Self(WasiDataType::Float),
            SqlValue::Text(_) => Self(WasiDataType::Text),
            SqlValue::Blob(_) => Self(WasiDataType::Blob),
        }
    }
}

impl fmt::Display for WasiTypeInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl TypeInfo for WasiTypeInfo {
    fn is_null(&self) -> bool {
        matches!(self.0, WasiDataType::Null)
    }

    fn name(&self) -> &str {
        match self.0 {
            WasiDataType::Null => "NULL",
            WasiDataType::Bool => "BOOLEAN",
            WasiDataType::Int64 => "INTEGER",
            WasiDataType::Float => "REAL",
            WasiDataType::Text => "TEXT",
            WasiDataType::Blob => "BLOB",
        }
    }

    fn type_compatible(&self, other: &Self) -> bool {
        if self.is_null() || other.is_null() || self == other {
            return true;
        }
        matches!(
            (self.0, other.0),
            (WasiDataType::Bool, WasiDataType::Int64)
                | (WasiDataType::Int64, WasiDataType::Bool)
                | (WasiDataType::Float, WasiDataType::Int64)
                | (WasiDataType::Int64, WasiDataType::Float)
                | (WasiDataType::Text, WasiDataType::Blob)
                | (WasiDataType::Blob, WasiDataType::Text)
        )
    }
}
