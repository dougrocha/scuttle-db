//! Rows of replicated tables, with the stamp of the write behind every value.

#![expect(dead_code, reason = "filled in by the stamped rows work")]

use scuttle_sync::{Lww, LwwSet, ReplicaId, Stamp};

use crate::Value;

/// The stamp of a value never written. No clock issues it, so any real write beats it.
pub(crate) const ZERO: Stamp = Stamp::new(0, 0, ReplicaId::from_bytes([0; 32]));

/// A replicated row as stored: whether it exists, and each column with its stamps.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct StampedRow {
    pub present: Lww<bool>,
    pub cells: Vec<Cell>,
}

/// One column of a [`StampedRow`], in schema order.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Cell {
    /// The PRIMARY KEY, the row's identity on every replica. It is never written again.
    Key(Value),
    Scalar(Lww<CellValue>),
    Set(LwwSet<String>),
}

/// A value [`Lww`] can order. Two writes under one stamp go to the larger value, so
/// it is ordered by its encoding, which every replica computes the same way.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CellValue(pub Value);

/// What one transaction or one snapshot row changes in a row: the key, and only the
/// registers it writes, each with its stamp.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RowDelta {
    pub table: String,
    pub key: Value,
    pub present: Option<Lww<bool>>,
    pub cells: Vec<(String, CellDelta)>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum CellDelta {
    Scalar(Lww<CellValue>),
    Set(Vec<(String, Lww<bool>)>),
}
