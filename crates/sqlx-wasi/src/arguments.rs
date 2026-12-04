use std::fmt::{self, Write};

use sqlx_core::arguments::Arguments;
use sqlx_core::encode::{Encode, IsNull};
use sqlx_core::error::BoxDynError;
use sqlx_core::types::Type;

use crate::database::WasiDb;
use crate::transport::SqlValue;

/// Positional `?` arguments buffer for [`WasiDb`] queries.
#[derive(Clone, Debug, Default)]
pub struct WasiArguments {
    pub(crate) values: Vec<SqlValue>,
}

impl WasiArguments {
    #[must_use]
    pub fn as_slice(&self) -> &[SqlValue] {
        &self.values
    }
}

impl Arguments for WasiArguments {
    type Database = WasiDb;

    fn reserve(&mut self, additional: usize, _size: usize) {
        self.values.reserve(additional);
    }

    fn add<'t, T>(&mut self, value: T) -> Result<(), BoxDynError>
    where
        T: Encode<'t, Self::Database> + Type<Self::Database>,
    {
        let start = self.values.len();
        match value.encode(&mut self.values)? {
            IsNull::Yes => {
                self.values.truncate(start);
                self.values.push(SqlValue::Null);
            }
            IsNull::No => {
                if self.values.len() == start {
                    self.values.push(SqlValue::Null);
                }
            }
        }
        Ok(())
    }

    fn len(&self) -> usize {
        self.values.len()
    }

    fn format_placeholder<W: Write>(&self, writer: &mut W) -> fmt::Result {
        writer.write_str("?")
    }
}

sqlx_core::impl_into_arguments_for_arguments!(WasiArguments);
