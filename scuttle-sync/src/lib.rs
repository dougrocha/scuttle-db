//! scuttle-sync: keeping copies of one database in step across devices.
//!
//! Every device (a *replica*) keeps its own full copy and edits it offline. When two
//! replicas meet, they swap the edits the other is missing, and every replica ends up
//! in the same state whatever order the edits arrive in. This crate is that machinery,
//! with no storage and no network: the caller stores things and moves bytes.
//!
//! ```text
//! clock.rs    ReplicaId, Stamp and Clock (a hybrid logical clock): orders edits across machines
//! merge.rs    the Merge trait and the types that merge themselves: Lww, LwwSet, maps, options
//! hash.rs     Digest: hash-chained ops, so two histories under one ID tell apart
//! vector.rs   VersionVector: how much of each origin's log a replica holds
//! log.rs      OpLog: one log per origin, no gaps, floors, snapshots, restore detection
//! ```
//!
//! How the pieces fit, for one edit:
//!
//! 1. The editing replica takes a [`Stamp`] from its [`Clock`], appends the edit to its
//!    [`OpLog`] as an [`Op`], and merges the edit into its state.
//! 2. A peer pulls: it sends its [`VersionVector`] and gets back every op past it
//!    ([`OpLog::ops_since`]), or [`Pull::Snapshot`] when the log was trimmed below what
//!    it holds.
//! 3. The peer [`receive`](OpLog::receive)s each op and, when it was new, merges it into
//!    its own state.
//!
//! State is built from [`Merge`] types, so merging is safe in any order and any number
//! of times. That is the property everything else relies on.

mod clock;
mod hash;
mod log;
mod merge;
mod vector;

pub use clock::{Clock, MAX_DRIFT_MS, ParseError, ReplicaId, Stamp};
pub use hash::{Body, Digest};
pub use log::{LogError, LogParts, Op, OpLog, Pull, Received, RunParts, next_local_seq};
pub use merge::{Lww, LwwSet, Merge};
pub use vector::{Head, VersionVector};
