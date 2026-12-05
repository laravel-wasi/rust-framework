use either::Either;
use sqlx_core::column::{Column, ColumnIndex};
use sqlx_core::error::Error;
use sqlx_core::sql_str::SqlStr;
use sqlx_core::statement::Statement;

use crate::arguments::WasiArguments;
use crate::column::WasiColumn;
use crate::database::WasiDb;
use crate::type_info::WasiTypeInfo;

/// A prepared statement for [`WasiDb`].
#[derive(Clone, Debug)]
pub struct WasiStatement {
    pub(crate) sql: SqlStr,
    pub(crate) parameters: usize,
    pub(crate) columns: Vec<WasiColumn>,
}

impl Statement for WasiStatement {
    type Database = WasiDb;

    fn into_sql(self) -> SqlStr {
        self.sql
    }

    fn sql(&self) -> &SqlStr {
        &self.sql
    }

    fn parameters(&self) -> Option<Either<&[WasiTypeInfo], usize>> {
        Some(Either::Right(self.parameters))
    }

    fn columns(&self) -> &[WasiColumn] {
        &self.columns
    }

    sqlx_core::impl_statement_query!(WasiArguments);
}

impl ColumnIndex<WasiStatement> for usize {
    fn index(&self, container: &WasiStatement) -> Result<usize, Error> {
        let len = container.columns.len();
        if *self >= len {
            return Err(Error::ColumnIndexOutOfBounds { index: *self, len });
        }
        Ok(*self)
    }
}

impl ColumnIndex<WasiStatement> for &str {
    fn index(&self, container: &WasiStatement) -> Result<usize, Error> {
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
