use sqlx_core::column::Column;

use crate::database::WasiDb;
use crate::type_info::WasiTypeInfo;

/// Column metadata for a [`crate::WasiRow`] or [`crate::WasiStatement`].
#[derive(Clone, Debug)]
pub struct WasiColumn {
    pub(crate) ordinal: usize,
    pub(crate) name: String,
    pub(crate) type_info: WasiTypeInfo,
}

impl WasiColumn {
    #[must_use]
    pub fn new(ordinal: usize, name: impl Into<String>, type_info: WasiTypeInfo) -> Self {
        Self {
            ordinal,
            name: name.into(),
            type_info,
        }
    }
}

impl Column for WasiColumn {
    type Database = WasiDb;

    fn ordinal(&self) -> usize {
        self.ordinal
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn type_info(&self) -> &WasiTypeInfo {
        &self.type_info
    }
}
