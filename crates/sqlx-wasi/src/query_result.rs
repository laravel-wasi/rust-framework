/// Execution summary for a [`crate::WasiDb`] statement.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WasiQueryResult {
    pub(crate) rows_affected: u64,
    pub(crate) last_insert_rowid: i64,
}

impl WasiQueryResult {
    #[must_use]
    pub const fn new(rows_affected: u64, last_insert_rowid: i64) -> Self {
        Self {
            rows_affected,
            last_insert_rowid,
        }
    }

    #[must_use]
    pub const fn rows_affected(&self) -> u64 {
        self.rows_affected
    }

    #[must_use]
    pub const fn last_insert_rowid(&self) -> i64 {
        self.last_insert_rowid
    }
}

impl Extend<Self> for WasiQueryResult {
    fn extend<T: IntoIterator<Item = Self>>(&mut self, iter: T) {
        for item in iter {
            self.rows_affected += item.rows_affected;
            if item.last_insert_rowid != 0 {
                self.last_insert_rowid = item.last_insert_rowid;
            }
        }
    }
}
