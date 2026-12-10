pub(crate) mod core;
pub(crate) mod db;
pub(crate) mod repl;
pub(crate) mod sql;
pub(crate) mod storage;
pub(crate) mod sync;

pub use core::{
    error::DatabaseError,
    types::{DataType, Value},
};
pub use db::{
    database::Database,
    table::{
        column_def::{ColumnConstraint, ColumnDef},
        row::Row,
        schema::Schema,
    },
};
pub use repl::run_repl;
pub use scuttle_sync::{Head, LogError, Op, Pull, ReplicaId, Stamp, VersionVector};
pub use sql::planner::physical::DEFAULT_SORT_MEM;
pub use storage::buffer_pool::DEFAULT_CACHE_PAGES;
pub use sync::{Applied, Change, SnapshotCursor, SnapshotPage, SyncError};
