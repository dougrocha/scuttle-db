//! `__replica__`: this replica's ID and clock.

use miette::Result;
use scuttle_sync::Stamp;

use crate::{Value, db::database::Database};

#[expect(dead_code, reason = "the stamped rows work calls these")]
impl Database {
    /// The stamp of the open transaction's replicated writes, taken from the clock at
    /// the first.
    pub(crate) fn txn_stamp(&mut self) -> Result<Stamp> {
        todo!()
    }

    /// Notes that the open transaction wrote the row of `table` keyed `key`, so the
    /// commit logs an op for it.
    pub(crate) fn note_touched(&mut self, _table: &str, _key: &Value) -> Result<()> {
        Ok(())
    }
}
