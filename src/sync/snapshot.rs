//! A replica's whole replicated state, a page at a time.

use serde::{Deserialize, Serialize};

use crate::sync::change::Change;

/// Where a snapshot page ended: the last table and encoded key it held.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotCursor {
    pub(crate) table: String,
    pub(crate) key: Vec<u8>,
}

/// Rows of a snapshot, each with its real stamps, and where the next page starts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotPage {
    pub rows: Vec<Change>,
    pub next: Option<SnapshotCursor>,
}
