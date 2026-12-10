//! Replication: the replica's identity and clock, the op log the engine writes as it
//! commits, and the API a transport uses to move ops and snapshots between replicas.

pub(crate) mod change;
pub(crate) mod log_store;
pub(crate) mod replica;
pub(crate) mod snapshot;

use miette::{Diagnostic, Result};
use scuttle_sync::{Clock, LogError, Op, OpLog, Pull, ReplicaId, VersionVector};

use crate::{
    Value,
    db::{database::Database, table::table_def::TableDef},
};
pub use change::Change;
pub use snapshot::{SnapshotCursor, SnapshotPage};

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
    /// Ops or rows taken.
    pub new: usize,

    /// Ops already held, skipped.
    pub duplicate: usize,

    /// The rows whose stored state changed, by table and key.
    pub changed: Vec<(String, Value)>,
}

/// The replica's clock and op log, once the database has a replicated table.
#[derive(Debug, Default)]
#[expect(dead_code, reason = "the sync work fills these in")]
pub(crate) struct SyncState {
    pub clock: Option<Clock>,
    pub clock_dirty: bool,
    pub log: Option<OpLog<Change>>,
}

/// The database's own tables for replication, read and written like the catalog's.
pub(crate) fn system_tables() -> Vec<TableDef> {
    Vec::new()
}

impl Database {
    /// This replica's ID, or `None` before the first replicated table exists.
    pub fn replica_id(&self) -> Option<ReplicaId> {
        todo!()
    }

    /// The newest op held from each origin.
    pub fn vector(&self) -> VersionVector {
        todo!()
    }

    /// The ops a peer holding `theirs` is missing, at most `limit` of them.
    pub fn ops_since(&self, _theirs: &VersionVector, _limit: usize) -> Pull<Change> {
        todo!()
    }

    /// Compares a peer's vector with this log before pulling from it. A restore of this
    /// replica found here is stored, and writes are refused until [`Database::rebirth`].
    pub fn check_peer(&mut self, _theirs: &VersionVector) -> Result<(), SyncError> {
        todo!()
    }

    /// What a replica checks before answering a peer's pull.
    pub fn check_pull(&self, _theirs: &VersionVector) -> Result<(), SyncError> {
        todo!()
    }

    /// In one transaction: receives each op, observes its stamp and applies the new
    /// ones. All or nothing. Fails if a transaction is open.
    pub fn receive_ops(&mut self, _ops: Vec<Op<Change>>) -> Result<Applied, SyncError> {
        todo!()
    }

    /// Up to `limit` rows of every replicated table, in table and key order, starting
    /// after `after`. Take [`Database::vector`] before the first page.
    pub fn snapshot_page(
        &mut self,
        _after: Option<&SnapshotCursor>,
        _limit: usize,
    ) -> Result<SnapshotPage> {
        todo!()
    }

    /// Merges one page of a peer's snapshot.
    pub fn merge_snapshot_page(&mut self, _page: &SnapshotPage) -> Result<Applied, SyncError> {
        todo!()
    }

    /// After merging every page of a peer's snapshot, records that this replica holds
    /// everything in `vector`. Returns the origins whose ops were replaced.
    pub fn adopt_snapshot(&mut self, _vector: &VersionVector) -> Result<Vec<ReplicaId>, SyncError> {
        todo!()
    }

    /// Drops the ops every one of `peers` holds, keeping the newest `keep_ops`.
    pub fn trim_acked(&mut self, _peers: &[VersionVector], _keep_ops: usize) -> Result<()> {
        todo!()
    }

    /// Moves this replica to a fresh ID after a restore was detected.
    pub fn rebirth(&mut self) -> Result<ReplicaId> {
        todo!()
    }

    /// Cuts a forked run of `origin`, then re-issues under a fresh local stamp every
    /// value whose stamp came from a cut op. Returns how many values were re-issued.
    pub fn cut_fork(
        &mut self,
        _origin: ReplicaId,
        _theirs: Option<&[Op<Change>]>,
    ) -> Result<usize, SyncError> {
        todo!()
    }
}
