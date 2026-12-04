use std::borrow::Cow;

use sqlx_core::value::{Value, ValueRef};

use crate::database::WasiDb;
use crate::transport::SqlValue;
use crate::type_info::WasiTypeInfo;

/// An owned value returned from a [`WasiDb`] query.
#[derive(Clone, Debug)]
pub struct WasiValue {
    pub(crate) value: SqlValue,
    pub(crate) type_info: WasiTypeInfo,
}

impl WasiValue {
    #[must_use]
    pub const fn new(value: SqlValue) -> Self {
        let type_info = WasiTypeInfo::from_value(&value);
        Self { value, type_info }
    }

    #[must_use]
    pub const fn as_sql_value(&self) -> &SqlValue {
        &self.value
    }
}

impl Value for WasiValue {
    type Database = WasiDb;

    fn as_ref(&self) -> WasiValueRef<'_> {
        WasiValueRef {
            value: &self.value,
            type_info: self.type_info,
        }
    }

    fn type_info(&self) -> Cow<'_, WasiTypeInfo> {
        Cow::Borrowed(&self.type_info)
    }

    fn is_null(&self) -> bool {
        matches!(self.value, SqlValue::Null)
    }
}

/// A borrowed reference to a value inside a [`crate::WasiRow`].
#[derive(Clone, Copy, Debug)]
pub struct WasiValueRef<'r> {
    pub(crate) value: &'r SqlValue,
    pub(crate) type_info: WasiTypeInfo,
}

impl<'r> WasiValueRef<'r> {
    #[must_use]
    pub const fn as_sql_value(&self) -> &'r SqlValue {
        self.value
    }
}

impl<'r> ValueRef<'r> for WasiValueRef<'r> {
    type Database = WasiDb;

    fn to_owned(&self) -> WasiValue {
        WasiValue {
            value: self.value.clone(),
            type_info: self.type_info,
        }
    }

    fn type_info(&self) -> Cow<'_, WasiTypeInfo> {
        Cow::Borrowed(&self.type_info)
    }

    fn is_null(&self) -> bool {
        matches!(self.value, SqlValue::Null)
    }
}
