//! Transactions: `BEGIN`, `COMMIT` and `ROLLBACK`, and the implicit transaction every
//! statement outside them runs in.
//!
//! A `Database` is one session with one writer, so every transaction is serializable
//! without locks. Its changes stay in the buffer pool until the commit appends them to
//! the write-ahead log, and a rollback drops them (see `BufferPool`).
//!
//! A statement that fails inside `BEGIN` leaves the transaction usable if it changed no
//! page, as a unique violation, checked before writing, doesn't. One that did change
//! pages fails the transaction, as Postgres does: every later statement is refused
//! until `ROLLBACK`, and `COMMIT` rolls back.

use std::collections::{BTreeMap, BTreeSet};

use miette::Result;
use scuttle_sync::Stamp;

use crate::{DatabaseError, Value, db::database::Database};

/// The open transaction.
#[derive(Debug, Default)]
#[expect(dead_code, reason = "the sync work reads the replication fields")]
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
    ///
    /// # Errors
    ///
    /// Fails if a transaction is already open.
    pub fn begin(&mut self) -> Result<()> {
        if self.txn.is_some() {
            return Err(invalid("a transaction is already open"));
        }
        self.txn = Some(Txn {
            explicit: true,
            ..Txn::default()
        });
        Ok(())
    }

    /// Makes the open transaction's changes durable: once this returns, they survive a
    /// crash (a power cut too, unless [`Database::set_synchronous`] turned that off).
    ///
    /// # Errors
    ///
    /// Fails if no transaction is open. A transaction that failed is rolled back
    /// instead, and so is one whose commit fails.
    pub fn commit(&mut self) -> Result<()> {
        let Some(txn) = &self.txn else {
            return Err(invalid("no transaction is open"));
        };
        if txn.failed {
            self.rollback()?;
            return Err(invalid(
                "the transaction failed, so COMMIT rolled it back instead",
            ));
        }

        let synchronous = self.synchronous;
        if let Err(error) = self
            .sync_before_commit()
            .and_then(|()| self.pool.commit(synchronous))
        {
            // A pool that failed to write the log refuses the rollback too, and the
            // next open decides what committed
            self.rollback().ok();
            return Err(error);
        }

        let txn = self.txn.take().expect("checked above");
        if !txn.dropped_files.is_empty() {
            // No frame of a dropped file may outlive the file
            self.pool.checkpoint()?;
            for file in &txn.dropped_files {
                self.pool.drop_table(file)?;
            }
        }
        Ok(())
    }

    /// Undoes the open transaction's changes.
    ///
    /// # Errors
    ///
    /// Fails if no transaction is open.
    pub fn rollback(&mut self) -> Result<()> {
        let Some(txn) = self.txn.take() else {
            return Err(invalid("no transaction is open"));
        };
        self.pool.rollback()?;
        self.catalog.reload(&mut self.pool)?;
        self.sync_after_rollback(&txn)
    }

    /// Whether `BEGIN` opened a transaction that is still open.
    pub fn in_transaction(&self) -> bool {
        self.txn.as_ref().is_some_and(|txn| txn.explicit)
    }

    /// Runs `f` in the open transaction, or in a transaction of its own that commits if
    /// it succeeds and rolls back if it fails, so every statement is all or nothing.
    pub(crate) fn autocommit<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        let implicit = match &self.txn {
            None => {
                self.txn = Some(Txn::default());
                true
            }
            Some(txn) if txn.failed => {
                return Err(invalid(
                    "the transaction failed, so statements are refused until ROLLBACK",
                ));
            }
            Some(_) => false,
        };

        let mark = self.pool.changes();
        let result = f(self);
        let changed = self.pool.changes() != mark;
        match (result, implicit) {
            (Ok(value), true) => self.commit().map(|()| value),
            (Ok(value), false) => Ok(value),
            (Err(error), true) => {
                if changed {
                    self.rollback()?;
                } else {
                    self.txn = None;
                }
                Err(error)
            }
            (Err(error), false) => {
                if changed {
                    self.txn.as_mut().expect("still open").failed = true;
                }
                Err(error)
            }
        }
    }

    /// Notes that `files` go once the open transaction commits.
    pub(crate) fn drop_files_at_commit(&mut self, files: impl IntoIterator<Item = String>) {
        let txn = self.txn.as_mut().expect("DDL runs in a transaction");
        txn.dropped_files.extend(files);
    }

    /// Fails if the open transaction dropped `file`. A new table or index under its name
    /// could read the old one's pages until the commit deletes them.
    pub(crate) fn check_not_dropped(&self, file: &str) -> Result<(), DatabaseError> {
        if self
            .txn
            .as_ref()
            .is_some_and(|txn| txn.dropped_files.contains(file))
        {
            return Err(DatabaseError::InvalidQuery(format!(
                "{file} was dropped in this transaction; COMMIT first"
            )));
        }
        Ok(())
    }
}

fn invalid(message: &str) -> miette::Report {
    DatabaseError::InvalidQuery(message.to_string()).into()
}
