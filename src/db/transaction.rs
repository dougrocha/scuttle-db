//! Transactions: `BEGIN`, `COMMIT` and `ROLLBACK`, and the implicit transaction every
//! statement outside them runs in.

use std::collections::{BTreeMap, BTreeSet};

use miette::Result;
use scuttle_sync::Stamp;

use crate::{DatabaseError, Value, db::database::Database};

/// The open transaction.
#[derive(Debug, Default)]
#[expect(dead_code, reason = "the transaction and sync work fill these in")]
pub(crate) struct Txn {
    /// Opened by `BEGIN`, rather than for one statement.
    pub explicit: bool,

    /// A statement failed after changing pages. Only `ROLLBACK` is accepted now.
    pub failed: bool,

    /// The stamp every replicated write of this transaction carries, taken at the first.
    pub stamp: Option<Stamp>,

    /// The replicated rows written, by table and encoded key, with their key.
    pub touched: BTreeMap<(String, Vec<u8>), Value>,

    /// Table and index files to delete once the commit is durable.
    pub dropped_files: BTreeSet<String>,

    /// The op log in memory changed, so a rollback reloads it.
    pub sync_dirty: bool,
}

impl Database {
    /// Opens a transaction. Statements run in it until [`Database::commit`] or
    /// [`Database::rollback`].
    pub fn begin(&mut self) -> Result<()> {
        if self.txn.is_some() {
            return Err(DatabaseError::InvalidQuery("a transaction is already open".into()).into());
        }
        self.txn = Some(Txn {
            explicit: true,
            ..Txn::default()
        });
        Ok(())
    }

    /// Makes the open transaction's changes durable.
    pub fn commit(&mut self) -> Result<()> {
        if self.txn.is_none() {
            return Err(DatabaseError::InvalidQuery("no transaction is open".into()).into());
        }
        self.sync_before_commit()?;
        self.txn = None;
        self.pool.commit(self.synchronous)
    }

    /// Undoes the open transaction's changes.
    pub fn rollback(&mut self) -> Result<()> {
        if self.txn.take().is_none() {
            return Err(DatabaseError::InvalidQuery("no transaction is open".into()).into());
        }
        self.pool.rollback()?;
        self.sync_after_rollback()
    }

    /// Whether `BEGIN` opened a transaction that is still open.
    pub fn in_transaction(&self) -> bool {
        self.txn.as_ref().is_some_and(|txn| txn.explicit)
    }

    /// Runs `f` in the open transaction, or in a transaction of its own if none is open.
    pub(crate) fn autocommit<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        let result = f(self);
        self.pool.commit(self.synchronous)?;
        result
    }
}
