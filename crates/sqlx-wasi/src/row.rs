use std::sync::Arc;

use sqlx_core::column::{Column, ColumnIndex};
use sqlx_core::error::Error;
use sqlx_core::row::Row;

use crate::column::WasiColumn;
use crate::database::WasiDb;
use crate::transport::SqlValue;
use crate::type_info::WasiTypeInfo;
use crate::value::WasiValueRef;

/// A single row returned by [`WasiDb`].
#[derive(Clone, Debug)]
pub struct WasiRow {
    pub(crate) columns: Arc<[WasiColumn]>,
    pub(crate) values: Vec<SqlValue>,
}

impl WasiRow {
    #[must_use]
    pub fn new(columns: Arc<[WasiColumn]>, values: Vec<SqlValue>) -> Self {
        Self { columns, values }
    }
}

impl Row for WasiRow {
    type Database = WasiDb;

    fn columns(&self) -> &[WasiColumn] {
        &self.columns
    }

    fn try_get_raw<I>(&self, index: I) -> Result<WasiValueRef<'_>, Error>
    where
        I: ColumnIndex<Self>,
    {
        let idx = index.index(self)?;
        let value = self.values.get(idx).ok_or(Error::ColumnIndexOutOfBounds {
            index: idx,
            len: self.values.len(),
        })?;
        Ok(WasiValueRef {
            value,
            type_info: WasiTypeInfo::from_value(value),
        })
    }
}

impl ColumnIndex<WasiRow> for usize {
    fn index(&self, container: &WasiRow) -> Result<usize, Error> {
        let len = container.columns.len();
        if *self >= len {
            return Err(Error::ColumnIndexOutOfBounds { index: *self, len });
        }
        Ok(*self)
    }
}

impl ColumnIndex<WasiRow> for &str {
    fn index(&self, container: &WasiRow) -> Result<usize, Error> {
        container
            .columns
            .iter()
            .position(|c| c.name() == *self)
            .or_else(|| {
                container
                    .columns
                    .iter()
                    .position(|c| c.name().eq_ignore_ascii_case(self))
            })
            .ok_or_else(|| Error::ColumnNotFound((*self).to_owned()))
    }
}
