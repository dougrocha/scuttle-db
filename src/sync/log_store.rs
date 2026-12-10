//! The op log: kept in memory, stored in `__ops__` and `__op_bases__`.

use miette::Result;

use crate::db::{database::Database, transaction::Txn};

impl Database {
    /// Loads the clock and the op log from their tables.
    pub(crate) fn load_sync(&mut self) -> Result<()> {
        Ok(())
    }

    /// Writes an op for every replicated row the transaction touched, and the clock if
    /// it moved. Runs just before the commit, in the same transaction.
    pub(crate) fn sync_before_commit(&mut self) -> Result<()> {
        Ok(())
    }

    /// Reloads what a rolled back transaction changed in memory.
    pub(crate) fn sync_after_rollback(&mut self, _txn: &Txn) -> Result<()> {
        Ok(())
    }
}
