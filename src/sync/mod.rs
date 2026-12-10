//! Replication: the replica's identity and clock, the op log the engine writes as it
//! commits, and the API a transport uses to move ops and snapshots between replicas.
//!
//! Every transaction that writes replicated rows takes one stamp from the replica's
//! clock and, as it commits, appends one op per row it wrote to the log, holding what it
//! wrote (see [`Change`]). The ops are written to `__ops__` in the same commit, so an op
//! is durable exactly when its change is. A peer pulls the ops it is missing with
//! [`Database::ops_since`] and merges them with [`Database::receive_ops`], or takes a
//! snapshot when the log no longer reaches back far enough.

pub(crate) mod change;
pub(crate) mod log_store;
pub(crate) mod replica;
pub(crate) mod snapshot;

use std::ops::Bound;

use miette::{Diagnostic, Result, miette};
use scuttle_sync::{LogError, Op, OpLog, Pull, ReplicaId, VersionVector};

use crate::{
    ColumnDef, DataType, Value,
    db::{
        database::Database,
        table::{
            cursor::fetch_stamped, index::KeyRange, schema::Schema, stamped::RowDelta,
            table_def::TableDef,
        },
        transaction::Txn,
    },
    storage::spill::{decode_value, encode_value},
};
pub use change::Change;
pub use snapshot::{SnapshotCursor, SnapshotPage};

pub(crate) const REPLICA: &str = "__replica__";
pub(crate) const OPS: &str = "__ops__";
pub(crate) const BASES: &str = "__op_bases__";

/// Why a sync call failed. Nothing it would have changed was kept.
#[derive(Debug, Diagnostic, thiserror::Error)]
pub enum SyncError {
    #[error(transparent)]
    Log(#[from] LogError),

    /// An op names a table or column this replica doesn't have, or holds a value of
    /// another type. Replicas must run the same schema changes.
    #[error("schema mismatch: {0}")]
    SchemaMismatch(String),

    /// An op or snapshot row that can't be decoded, or whose stamps disagree.
    #[error("invalid change: {0}")]
    InvalidChange(String),

    #[error("{0}")]
    Database(String),
}

impl From<miette::Report> for SyncError {
    fn from(report: miette::Report) -> Self {
        Self::Database(report.to_string())
    }
}

/// What applying ops or a snapshot page did.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Applied {
    /// Ops taken, or snapshot rows that changed something.
    pub new: usize,

    /// Ops already held, or snapshot rows that changed nothing.
    pub duplicate: usize,

    /// The rows whose stored state changed, by table and key.
    pub changed: Vec<(String, Value)>,
}

/// The replica's clock and op log, once the database has a replicated table.
#[derive(Debug, Default)]
pub(crate) struct SyncState {
    pub clock: Option<scuttle_sync::Clock>,

    /// The clock moved since `__replica__` was written.
    pub clock_dirty: bool,
    pub log: Option<OpLog<Change>>,
}

/// The database's own tables for replication, read and written like the catalog's.
pub(crate) fn system_tables() -> Vec<TableDef> {
    let bytes = |name| ColumnDef::new(name, DataType::Bytes);
    let table =
        |name: &str, columns| TableDef::new(name.to_string(), Schema::new(columns), Vec::new());
    vec![
        table(
            REPLICA,
            vec![
                bytes("me"),
                bytes("clock"),
                ColumnDef::new("restored", DataType::Bool),
            ],
        ),
        table(
            OPS,
            vec![
                bytes("origin"),
                ColumnDef::new("seq", DataType::Int64),
                bytes("stamp"),
                bytes("prev"),
                bytes("body"),
            ],
        ),
        table(
            BASES,
            vec![
                bytes("origin"),
                ColumnDef::new("seq", DataType::Int64),
                bytes("stamp"),
                bytes("content"),
            ],
        ),
    ]
}

impl Database {
    /// This replica's ID, or `None` before the first replicated table exists.
    pub fn replica_id(&self) -> Option<ReplicaId> {
        self.sync.log.as_ref().map(OpLog::me)
    }

    /// The newest op held from each origin.
    pub fn vector(&self) -> VersionVector {
        self.sync
            .log
            .as_ref()
            .map(OpLog::vector)
            .unwrap_or_default()
    }

    /// The ops a peer holding `theirs` is missing, at most `limit` of them, or
    /// [`Pull::Snapshot`] if the log was trimmed past what the peer holds.
    pub fn ops_since(&self, theirs: &VersionVector, limit: usize) -> Pull<Change> {
        match &self.sync.log {
            Some(log) => log.ops_since(theirs, limit),
            None => Pull::Ops {
                ops: Vec::new(),
                complete: true,
            },
        }
    }

    /// Compares a peer's vector with this log before pulling from it.
    ///
    /// # Errors
    ///
    /// [`LogError::Restored`] if the peer holds ops of this replica's own origin that it
    /// doesn't: this replica was restored from a copy. That is stored, and local writes
    /// to replicated tables are refused until [`Database::rebirth`]. [`LogError::Forked`]
    /// if the peer holds a different history of another origin.
    pub fn check_peer(&mut self, theirs: &VersionVector) -> Result<(), SyncError> {
        if self.sync.log.is_none() {
            return Ok(());
        }
        self.sync_txn(|db| Ok(db.log_mut()?.check_peer(theirs)?))
    }

    /// What a replica checks before answering a peer's pull: that the peer's head for
    /// each origin is the op this replica holds at that seq.
    pub fn check_pull(&self, theirs: &VersionVector) -> Result<(), SyncError> {
        match &self.sync.log {
            Some(log) => Ok(log.check_pull(theirs)?),
            None => Ok(()),
        }
    }

    /// Receives ops from a peer, in one transaction: each is checked against the log,
    /// stored, and merged into its row if it is new. All or nothing.
    ///
    /// # Errors
    ///
    /// Fails if a transaction is open, and for an op that leaves a gap, conflicts with
    /// or forks from the log ([`SyncError::Log`]), can't be decoded or carries a stamp
    /// other than its op's ([`SyncError::InvalidChange`]), or names a table or column this
    /// database doesn't have ([`SyncError::SchemaMismatch`]).
    pub fn receive_ops(&mut self, ops: Vec<Op<Change>>) -> Result<Applied, SyncError> {
        self.sync_txn(|db| {
            let mut applied = Applied::default();
            for op in ops {
                let delta = op.body.decode()?;
                if delta.stamps().any(|stamp| stamp != op.stamp) {
                    return Err(SyncError::InvalidChange(format!(
                        "op {} from {} holds a value stamped other than the op",
                        op.seq, op.origin
                    )));
                }
                if db.log_mut()?.receive(op.clone())? == scuttle_sync::Received::Duplicate {
                    applied.duplicate += 1;
                    continue;
                }
                applied.new += 1;
                db.observe(&op.stamp);
                db.store_op(&op)?;
                if db.apply_delta(&delta)? {
                    applied.changed.push((delta.table, delta.key));
                }
            }
            Ok(applied)
        })
    }

    /// Up to `limit` rows of every replicated table, deleted ones too, each with every
    /// stamp, in table and key order, starting after `after`.
    ///
    /// A peer that merges every page, then calls [`Database::adopt_snapshot`] with the
    /// vector taken before the first page, holds everything this replica held then.
    pub fn snapshot_page(
        &mut self,
        after: Option<&SnapshotCursor>,
        limit: usize,
    ) -> Result<SnapshotPage, SyncError> {
        let limit = limit.max(1);
        let tables: Vec<TableDef> = self
            .catalog
            .tables()
            .filter(|table| table.schema.is_replicated())
            .filter(|table| after.is_none_or(|after| table.name >= after.table))
            .cloned()
            .collect();

        let mut rows = Vec::new();
        let mut last: Option<SnapshotCursor> = None;
        for table in tables {
            let key_column = table
                .schema
                .key_column()
                .expect("replicated tables have a key");
            let index = table
                .indexes
                .iter()
                .find(|index| index.column == key_column && index.unique)
                .expect("a replicated table's key has its index");
            let lower = match after {
                Some(after) if after.table == table.name => {
                    let key = decode_value(&mut after.key.as_slice())?;
                    let key = index.key_for(&key).ok_or_else(|| {
                        miette!("the snapshot cursor's key is not a key of {}", table.name)
                    })?;
                    Bound::Excluded(key)
                }
                _ => Bound::Unbounded,
            };
            let range = index.range(vec![KeyRange {
                lower,
                upper: Bound::Unbounded,
            }]);

            let mut ctids = index.scan(&range, false);
            while let Some(ctid) = ctids.next(&mut self.pool)? {
                let row = fetch_stamped(&mut self.pool, &table.name, &table.schema, ctid)?
                    .ok_or_else(|| miette!("the key index of {} points at a gap", table.name))?;
                if rows.len() == limit {
                    return Ok(SnapshotPage { rows, next: last });
                }
                rows.push(Change::encode(&row.full_delta(&table.schema, &table.name)));
                let mut key = Vec::new();
                encode_value(row.key(), &mut key);
                last = Some(SnapshotCursor {
                    table: table.name.clone(),
                    key,
                });
            }
        }
        Ok(SnapshotPage { rows, next: None })
    }

    /// Merges one page of a peer's snapshot, in one transaction.
    ///
    /// # Errors
    ///
    /// As [`Database::receive_ops`], for a row that can't be decoded or doesn't fit
    /// this database's tables.
    pub fn merge_snapshot_page(&mut self, page: &SnapshotPage) -> Result<Applied, SyncError> {
        self.sync_txn(|db| {
            let mut applied = Applied::default();
            for row in &page.rows {
                let delta: RowDelta = row.decode()?;
                for stamp in delta.stamps() {
                    db.observe(&stamp);
                }
                if db.apply_delta(&delta)? {
                    applied.new += 1;
                    applied.changed.push((delta.table, delta.key));
                } else {
                    applied.duplicate += 1;
                }
            }
            Ok(applied)
        })
    }

    /// After merging every page of a peer's snapshot, records that this replica holds
    /// everything in `vector`, the peer's vector from before its first page. Returns the
    /// origins whose held ops were replaced.
    pub fn adopt_snapshot(&mut self, vector: &VersionVector) -> Result<Vec<ReplicaId>, SyncError> {
        self.sync_txn(|db| {
            let log = db.log_mut()?;
            let before = log.vector();
            let replaced = log.adopt_snapshot(vector)?;
            for (origin, head) in vector.iter() {
                if head.seq > before.seq(origin) {
                    db.delete_ops(origin, |_| true)?;
                    db.store_base(origin, Some(head))?;
                }
            }
            Ok(replaced)
        })
    }

    /// Drops from the log the ops every one of `peers` holds, keeping at least the newest
    /// `keep_ops` of each origin. A peer that needs a dropped op later gets a snapshot.
    ///
    /// `peers` must be every replica this one syncs with. Ops a restored copy of some
    /// replica wrote can be written again by [`Database::cut_fork`] only while a replica
    /// still holds them, so a trim that leaves a peer out can lose those values for good.
    pub fn trim_acked(
        &mut self,
        peers: &[VersionVector],
        keep_ops: usize,
    ) -> Result<(), SyncError> {
        if peers.is_empty() || self.sync.log.is_none() {
            return Ok(());
        }
        self.sync_txn(|db| {
            let log = db.sync.log.as_mut().expect("checked above");
            let cuts: Vec<(ReplicaId, u64)> = log
                .vector()
                .iter()
                .filter_map(|(origin, head)| {
                    let acked = peers.iter().map(|peer| log.acked_by(origin, peer)).min()?;
                    let through = acked.min(head.seq.saturating_sub(keep_ops as u64));
                    (through >= log.floor(origin)).then_some((origin, through))
                })
                .collect();
            for (origin, through) in cuts {
                let log = db.sync.log.as_mut().expect("checked above");
                log.trim_through(origin, through);
                let base = log.base(origin);
                db.delete_ops(origin, |seq| seq <= through)?;
                db.store_base(origin, base)?;
            }
            Ok(())
        })
    }

    /// Moves this replica to a fresh ID, after [`Database::check_peer`] found it was
    /// restored. Writes are accepted again, and go out under the new ID.
    pub fn rebirth(&mut self) -> Result<ReplicaId, SyncError> {
        self.sync_txn(|db| {
            let new = ReplicaId::random();
            let log = db.log_mut()?;
            log.rebirth(new);
            db.sync
                .clock
                .as_mut()
                .expect("loaded with the log")
                .rename(new);
            db.write_replica()?;
            Ok(new)
        })
    }

    /// Cuts a forked run of `origin` from the log (see `OpLog::cut_fork`), so the peer's
    /// history can follow by an ordinary pull. Every value whose stamp came from a cut op
    /// is written again under a fresh local stamp, so peers get it as a new op. Returns
    /// how many values were written again.
    ///
    /// For a restore of this replica, call [`Database::rebirth`] first: the values are
    /// written again under the new ID.
    pub fn cut_fork(
        &mut self,
        origin: ReplicaId,
        theirs: Option<&[Op<Change>]>,
    ) -> Result<usize, SyncError> {
        self.sync_txn(|db| {
            let log = db.log_mut()?;
            let removed = log.cut_fork(origin, theirs)?;
            if log.vector().head(origin).is_none() {
                db.delete_ops(origin, |_| true)?;
                db.store_base(origin, None)?;
            } else {
                db.delete_ops(origin, |seq| removed.iter().any(|op| op.seq == seq))?;
            }

            let mut written = 0;
            for op in &removed {
                let delta = op.body.decode()?;
                let Ok(table) = db.catalog.table(&delta.table) else {
                    continue;
                };
                let schema = table.schema.clone();
                let Some((ctid, row)) = db.find_stamped(&delta.table, &delta.key)? else {
                    continue;
                };
                let stamp = db.txn_stamp()?;
                let mut again = row.clone();
                let count = again.reassert(&schema, &delta, op.stamp, stamp);
                if count > 0 {
                    db.write_stamped(&delta.table, Some((ctid, row)), &again)?;
                    db.note_touched(&delta.table, &delta.key)?;
                    written += count;
                }
            }
            Ok(written)
        })
    }

    /// Runs `f` in a transaction of its own that also reloads the op log if it rolls
    /// back. A restore `f` detected is kept, since refusing local writes from then on
    /// is the point of detecting it.
    fn sync_txn<T>(
        &mut self,
        f: impl FnOnce(&mut Self) -> Result<T, SyncError>,
    ) -> Result<T, SyncError> {
        if self.txn.is_some() {
            return Err(SyncError::Database(
                "a transaction is open: COMMIT or ROLLBACK it first".to_string(),
            ));
        }
        self.txn = Some(Txn {
            sync_dirty: true,
            ..Txn::default()
        });
        match f(self) {
            Ok(value) => {
                self.commit()?;
                Ok(value)
            }
            Err(error) => {
                self.rollback()?;
                if let SyncError::Log(LogError::Restored { .. }) = error {
                    self.mark_restored()?;
                }
                Err(error)
            }
        }
    }

    fn log_mut(&mut self) -> Result<&mut OpLog<Change>, SyncError> {
        self.sync.log.as_mut().ok_or_else(no_replicated_tables)
    }

    /// Stores that this replica was restored, after the rollback reloaded the log
    /// without the note.
    fn mark_restored(&mut self) -> Result<(), SyncError> {
        let Some(log) = self.sync.log.take() else {
            return Ok(());
        };
        let mut parts = log.into_parts();
        parts.restored = true;
        self.sync.log = Some(OpLog::from_parts(parts)?);
        self.sync_txn(|db| Ok(db.write_replica()?))
    }
}

fn no_replicated_tables() -> SyncError {
    SyncError::SchemaMismatch("this database has no replicated tables".to_string())
}
