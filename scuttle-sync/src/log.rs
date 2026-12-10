//! The op log: every edit, kept per origin, with the rules that let replicas whose logs
//! differ catch each other up safely.
//!
//! There is no single shared log. Each replica numbers its own edits 1, 2, 3, … (its
//! *origin*), and keeps copies of the other origins' ops it has received. Four rules:
//!
//! 1. **No gaps.** For each origin, a replica holds one unbroken run `floor..=head`.
//!    [`OpLog::receive`] refuses an op that would leave a gap, so a
//!    [`VersionVector`] (one head per origin) describes everything held.
//! 2. **Ops are passed on.** [`OpLog::ops_since`] serves every origin, not only this
//!    replica's own, so an edit reaches replicas its author never meets.
//! 3. **Order between origins doesn't matter.** That's the job of the [`crate::Merge`]
//!    types the caller builds its state from, not of this log.
//! 4. **Same ID means same op.** An op that arrives under a held `(origin, seq)` with a
//!    different stamp or body is [`LogError::Conflict`], never skipped quietly.
//!
//! Every op is chained to the op before it (see [`crate::Digest`]), so an op that
//! doesn't follow the history held is refused as [`LogError::Forked`].
//!
//! Trimming raises an origin's *floor*: older ops are dropped and held only as state.
//! A peer asking for ops below the floor gets [`Pull::Snapshot`] instead.
//!
//! A replica restored from a backup (or a cloned disk) would reuse seqs that already
//! name other ops. [`OpLog::check_peer`] spots it by comparing heads;
//! [`OpLog::cut_fork`] drops the ops written after the restore and
//! [`OpLog::rebirth`] moves the replica to a fresh ID. A third replica that took
//! those ops repairs with [`OpLog::cut_fork`] too.

use std::collections::{BTreeMap, VecDeque};

use serde::{Deserialize, Serialize};

use crate::{Body, Digest, Head, ReplicaId, Stamp, VersionVector};

/// One edit as it travels: who made it, its place in their log, when, and what.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Op<B> {
    pub origin: ReplicaId,
    pub seq: u64,
    pub stamp: Stamp,
    /// The hash of the op before this one from the same origin, or [`Digest::ZERO`].
    pub prev: Digest,
    pub body: B,
}

impl<B: Body> Op<B> {
    pub fn content(&self) -> Digest {
        Digest::content(&self.prev, &self.body.bytes())
    }

    pub fn head(&self) -> Head {
        Head {
            seq: self.seq,
            stamp: self.stamp,
            content: self.content(),
        }
    }

    /// What the next op from this origin chains to.
    pub fn hash(&self) -> Digest {
        self.head().hash(self.origin)
    }
}

/// What [`OpLog::receive`] did with an op.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Received {
    /// Appended. Merge it into the state.
    New,
    /// Already held, or already folded into the state below the floor. Ignore it.
    Duplicate,
}

/// What a peer gets when it asks for the ops it's missing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Pull<B> {
    /// Ops in seq order per origin. `complete` is false when `limit` cut the list
    /// short: apply these, then ask again with the new vector.
    Ops { ops: Vec<Op<B>>, complete: bool },
    /// Some origin's log no longer reaches back to what the peer holds. Send the
    /// whole state and this log's vector instead ([`OpLog::adopt_snapshot`]).
    Snapshot,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LogError {
    #[error("ops from {origin} are missing: expected seq {expected}, got {got}")]
    Gap {
        origin: ReplicaId,
        expected: u64,
        got: u64,
    },

    #[error("op {seq} from {origin} arrived with different contents than the copy already held")]
    Conflict { origin: ReplicaId, seq: u64 },

    #[error(
        "the peer holds a different op {seq} from {origin}: two replicas issued ops under one ID"
    )]
    Forked { origin: ReplicaId, seq: u64 },

    #[error("stored log for {origin} is not one unbroken run: {reason}")]
    Corrupt { origin: ReplicaId, reason: String },

    #[error(
        "this replica was restored or cloned: a peer holds op {their_seq} of its own log, which differs from or is \
         past the {our_seq} it holds. Call rebirth before writing again"
    )]
    Restored { their_seq: u64, our_seq: u64 },
}

/// The seq of this replica's next own op, given the newest one it holds (`head`).
///
/// The rule [`OpLog::append`] follows, for a caller that stores the log itself and
/// appends a local edit without loading the whole log.
///
/// # Errors
///
/// [`LogError::Restored`] when a restore was detected and the replica hasn't taken a
/// new ID yet: the next seq might already name someone else's op.
pub const fn next_local_seq(head: u64, restored: bool) -> Result<u64, LogError> {
    if restored {
        return Err(LogError::Restored {
            their_seq: head + 1,
            our_seq: head,
        });
    }
    Ok(head + 1)
}

/// An [`OpLog`] taken apart for storage: [`OpLog::into_parts`] and
/// [`OpLog::from_parts`]. A caller that keeps the log in a database loads these,
/// lets the log decide, and writes back the difference.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogParts<B> {
    pub me: ReplicaId,
    pub restored: bool,
    pub runs: Vec<RunParts<B>>,
}

/// One origin's stored run: the newest op below the floor, then every op held, in
/// seq order with nothing missing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunParts<B> {
    pub origin: ReplicaId,
    pub base: Option<Head>,
    pub ops: Vec<Op<B>>,
}

/// One origin's run of ops: `floor..=head`, with nothing missing in between.
#[derive(Debug, Clone)]
struct Run<B> {
    /// The newest op below the floor: trimmed, or folded in from a snapshot. Held as
    /// a head only (seq and stamp), so heads can still be compared.
    base: Option<Head>,
    ops: VecDeque<Op<B>>,
}

impl<B> Default for Run<B> {
    fn default() -> Self {
        Self {
            base: None,
            ops: VecDeque::new(),
        }
    }
}

impl<B: Body> Run<B> {
    fn floor(&self) -> u64 {
        self.base.map_or(1, |b| b.seq + 1)
    }

    fn head(&self) -> Option<Head> {
        self.ops.back().map(Op::head).or(self.base)
    }

    fn head_seq(&self) -> u64 {
        self.ops
            .back()
            .map(|op| op.seq)
            .or(self.base.map(|b| b.seq))
            .unwrap_or(0)
    }

    fn get(&self, seq: u64) -> Option<&Op<B>> {
        let index = seq.checked_sub(self.floor())?;
        self.ops.get(usize::try_from(index).ok()?)
    }

    /// The head of op `seq`, if this run can still tell: a held op, or the base.
    fn head_at(&self, seq: u64) -> Option<Head> {
        match self.get(seq) {
            Some(op) => Some(op.head()),
            None => self.base.filter(|b| b.seq == seq),
        }
    }

    /// What the next op of this run chains to.
    fn next_prev(&self, origin: ReplicaId) -> Digest {
        self.head().map_or(Digest::ZERO, |h| h.hash(origin))
    }

    /// Drop ops up to and including `seq`; they're held only as state from now on.
    fn trim_through(&mut self, seq: u64) {
        while self.ops.front().is_some_and(|op| op.seq <= seq) {
            let op = self.ops.pop_front().expect("front was checked");
            self.base = Some(op.head());
        }
    }
}

/// Every op one replica holds, from every origin.
#[derive(Debug, Clone)]
pub struct OpLog<B> {
    me: ReplicaId,
    runs: BTreeMap<ReplicaId, Run<B>>,
    /// Set when a restore was detected; writing is refused until [`OpLog::rebirth`].
    restored: bool,
}

impl<B: Body> OpLog<B> {
    /// An empty log for the replica `me`.
    pub fn new(me: ReplicaId) -> Self {
        Self {
            me,
            runs: BTreeMap::new(),
            restored: false,
        }
    }

    /// Rebuild a log from stored parts.
    ///
    /// # Errors
    ///
    /// [`LogError::Corrupt`] if a run's ops aren't the unbroken run `floor..=head` of
    /// that origin, or an origin appears twice.
    pub fn from_parts(parts: LogParts<B>) -> Result<Self, LogError> {
        let mut runs = BTreeMap::new();
        for part in parts.runs {
            let corrupt = |reason: String| LogError::Corrupt {
                origin: part.origin,
                reason,
            };
            let floor = part.base.map_or(1, |b| b.seq + 1);
            for (i, op) in part.ops.iter().enumerate() {
                let expected = floor + i as u64;
                if op.origin != part.origin || op.seq != expected {
                    return Err(corrupt(format!(
                        "expected op {expected}, found {}/{}",
                        op.origin, op.seq
                    )));
                }
            }
            let run = Run {
                base: part.base,
                ops: part.ops.into(),
            };
            if runs.insert(part.origin, run).is_some() {
                return Err(corrupt("the origin appears twice".to_owned()));
            }
        }
        Ok(Self {
            me: parts.me,
            runs,
            restored: parts.restored,
        })
    }

    /// Take the log apart for storage. Origins in ID order, ops in seq order.
    pub fn into_parts(self) -> LogParts<B> {
        let runs = self
            .runs
            .into_iter()
            .map(|(origin, run)| RunParts {
                origin,
                base: run.base,
                ops: run.ops.into(),
            })
            .collect();
        LogParts {
            me: self.me,
            restored: self.restored,
            runs,
        }
    }

    /// The origin this replica writes as.
    pub const fn me(&self) -> ReplicaId {
        self.me
    }

    /// True after a restore was detected and before [`OpLog::rebirth`].
    pub const fn is_restored(&self) -> bool {
        self.restored
    }

    /// The newest op held from each origin.
    pub fn vector(&self) -> VersionVector {
        self.runs
            .iter()
            .filter_map(|(origin, run)| Some((*origin, run.head()?)))
            .collect()
    }

    /// The lowest seq from `origin` still held as an op. Below it, only state remains.
    pub fn floor(&self, origin: ReplicaId) -> u64 {
        self.runs.get(&origin).map_or(1, Run::floor)
    }

    /// The newest op of `origin` below its floor: trimmed, or taken in by a snapshot.
    pub fn base(&self, origin: ReplicaId) -> Option<Head> {
        self.runs.get(&origin).and_then(|run| run.base)
    }

    /// How many ops are held, across every origin.
    pub fn len(&self) -> usize {
        self.runs.values().map(|run| run.ops.len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Record a local edit as the next op of this replica's own log. `stamp` must come
    /// from this replica's [`crate::Clock`].
    ///
    /// # Errors
    ///
    /// [`LogError::Restored`] if a restore was detected and [`OpLog::rebirth`] hasn't
    /// run yet: the next seq might already name someone else's op.
    pub fn append(&mut self, stamp: Stamp, body: B) -> Result<&Op<B>, LogError> {
        let me = self.me;
        let run = self.runs.entry(me).or_default();
        let seq = next_local_seq(run.head_seq(), self.restored)?;
        let prev = run.next_prev(me);
        run.ops.push_back(Op {
            origin: me,
            seq,
            stamp,
            prev,
            body,
        });
        Ok(run.ops.back().expect("just pushed"))
    }

    /// Drop ops from `origin` up to and including `seq`, raising its floor. Peers that
    /// still need them get a snapshot.
    pub fn trim_through(&mut self, origin: ReplicaId, seq: u64) {
        if let Some(run) = self.runs.get_mut(&origin) {
            run.trim_through(seq);
        }
    }

    /// Drop every op that all of `peers` already hold (the per-origin minimum of their
    /// vectors). A peer missing an origin entirely holds none of it, so nothing from
    /// that origin is dropped.
    pub fn trim_acked(&mut self, peers: &[VersionVector]) {
        if peers.is_empty() {
            return;
        }
        let acked: Vec<(ReplicaId, u64)> = self
            .runs
            .keys()
            .map(|origin| {
                (
                    *origin,
                    peers
                        .iter()
                        .map(|p| self.acked_by(*origin, p))
                        .min()
                        .unwrap_or(0),
                )
            })
            .collect();
        for (origin, seq) in acked {
            self.trim_through(origin, seq);
        }
    }

    /// How much of `origin` a peer with vector `theirs` surely holds as this replica
    /// does: its head's seq if this replica holds that same op, otherwise nothing. A
    /// peer holding a different op at a seq holds a fork, and counting it by seq
    /// alone would trim ops it never had.
    pub fn acked_by(&self, origin: ReplicaId, theirs: &VersionVector) -> u64 {
        theirs
            .head(origin)
            .filter(|head| self.holds(origin, head))
            .map_or(0, |head| head.seq)
    }

    /// Compare a peer's vector with this log before syncing with it.
    ///
    /// # Errors
    ///
    /// - [`LogError::Restored`] if the peer holds ops of this replica's own origin that
    ///   this replica doesn't (it was restored), or a different op at a seq both hold
    ///   (it was restored and wrote since, or the disk was cloned). Writing is refused
    ///   from then on until [`OpLog::rebirth`].
    /// - [`LogError::Forked`] if the peer holds a different op under another origin's
    ///   ID. Two replicas share that ID; stop syncing with this peer.
    pub fn check_peer(&mut self, theirs: &VersionVector) -> Result<(), LogError> {
        let result = self.compare(theirs);
        if matches!(result, Err(LogError::Restored { .. })) {
            self.restored = true;
        }
        result
    }

    /// What a replica checks before answering a peer's pull: that the peer's head
    /// for each origin is the op this replica holds at that seq. Without it, a peer
    /// holding a forked run of some origin would be sent the real ops past it, and
    /// the two would hold different histories under the same vector forever.
    ///
    /// Read-only, unlike [`OpLog::check_peer`]: a restore of this replica found here
    /// is reported, and this replica learns of it when it next pulls from that peer.
    pub fn check_pull(&self, theirs: &VersionVector) -> Result<(), LogError> {
        self.compare(theirs)
    }

    /// Check `theirs` against this log: every head this log can compare is the same op. This replica's own origin goes first, so a restore
    /// is reported as one even when another origin is forked too: recovering from
    /// the restore comes before repairing anything else.
    fn compare(&self, theirs: &VersionVector) -> Result<(), LogError> {
        let differs = |origin: ReplicaId, head: &Head| {
            self.runs
                .get(&origin)
                .and_then(|r| r.head_at(head.seq))
                .is_some_and(|ours| !ours.same_op(head))
        };
        if let Some(head) = theirs.head(self.me) {
            let our_seq = self.runs.get(&self.me).map_or(0, Run::head_seq);
            if differs(self.me, &head) || head.seq > our_seq {
                return Err(LogError::Restored {
                    their_seq: head.seq,
                    our_seq,
                });
            }
        }
        match theirs.iter().find(|(origin, head)| differs(*origin, head)) {
            Some((origin, head)) => Err(LogError::Forked {
                origin,
                seq: head.seq,
            }),
            None => Ok(()),
        }
    }

    /// Take a fresh ID, keeping every op held. For a restore caught before writing
    /// anything, such as by a high-water mark kept outside the restored files: every
    /// op held is genuine, the old origin just can't be written to any more.
    ///
    /// The old ID stays as an origin that no longer writes. Its ops past the ones held
    /// (written before the restore and since lost here) come back by an ordinary pull.
    ///
    /// # Panics
    ///
    /// If `new` is this replica's ID or an origin already in the log.
    pub fn rebirth(&mut self, new: ReplicaId) {
        assert!(
            new != self.me && !self.runs.contains_key(&new),
            "rebirth needs an ID never used before"
        );
        self.me = new;
        self.restored = false;
    }

    /// Drop this replica's ops of `origin` from the first one that disagrees with a
    /// peer's, so the peer's history of `origin` can follow by an ordinary pull. For a
    /// restore caught by a peer ([`LogError::Restored`]), `origin` is this replica's
    /// own, and [`OpLog::rebirth`] follows. For a fork taken from someone else's
    /// restored or cloned copy ([`LogError::Forked`]), it's that origin.
    ///
    /// `theirs` is the peer's copy of `origin`, one unbroken run (see
    /// [`OpLog::ops_of`]). An op that matches the peer's at its seq stays, and so do
    /// ops past the peer's last one if everything before matched. From the first
    /// mismatch on, ops are removed and returned. Ops below the peer's first are
    /// assumed shared, since they were trimmed because every peer had them, but only
    /// if the peer's first op follows the one held just below it.
    ///
    /// The whole run, base included, is removed and returned when the peer's history
    /// can't be lined up with this one: `theirs` is `None` because the peer no longer
    /// holds the ops, or the peer holds a different op at the base or just below its
    /// first. The peer's history then follows from its snapshot.
    ///
    /// The removed ops' effects stay in the replica's state. Re-issue the values only
    /// they wrote as new local edits, so peers get them as ops.
    ///
    /// # Errors
    ///
    /// Nothing is cut if `theirs` isn't one unbroken run: [`LogError::Gap`] for a missing seq,
    /// [`LogError::Forked`] for an op that doesn't chain to the one before it.
    pub fn cut_fork(
        &mut self,
        origin: ReplicaId,
        theirs: Option<&[Op<B>]>,
    ) -> Result<Vec<Op<B>>, LogError> {
        let Some(theirs) = theirs else {
            return Ok(self.drop_run(origin));
        };
        let theirs: Vec<&Op<B>> = theirs.iter().filter(|op| op.origin == origin).collect();
        for (i, op) in theirs.iter().enumerate() {
            let follows = match i.checked_sub(1).map(|j| theirs[j]) {
                Some(before) if op.seq != before.seq + 1 => {
                    return Err(LogError::Gap {
                        origin,
                        expected: before.seq + 1,
                        got: op.seq,
                    });
                }
                Some(before) => op.prev == before.hash(),
                None => op.seq > 1 || op.prev == Digest::ZERO,
            };
            if !follows {
                return Err(LogError::Forked {
                    origin,
                    seq: op.seq,
                });
            }
        }
        let (Some(first), Some(last)) = (theirs.first(), theirs.last()) else {
            return Ok(Vec::new());
        };
        let Some(run) = self.runs.get_mut(&origin) else {
            return Ok(Vec::new());
        };
        let below = (first.seq > 1)
            .then(|| run.head_at(first.seq - 1))
            .flatten();
        let base_differs = run
            .base
            .and_then(|base| {
                theirs
                    .iter()
                    .find(|op| op.seq == base.seq)
                    .map(|op| !op.head().same_op(&base))
            })
            .unwrap_or(false);
        if base_differs || below.is_some_and(|ours| ours.hash(origin) != first.prev) {
            return Ok(self.drop_run(origin));
        }
        let theirs: BTreeMap<u64, &Op<B>> = theirs.iter().map(|op| (op.seq, *op)).collect();
        let keep = run
            .ops
            .iter()
            .take_while(|op| match theirs.get(&op.seq) {
                Some(their) => their.head().same_op(&op.head()),
                None => op.seq < first.seq || op.seq > last.seq,
            })
            .count();
        Ok(run.ops.split_off(keep).into())
    }

    fn drop_run(&mut self, origin: ReplicaId) -> Vec<Op<B>> {
        self.runs
            .remove(&origin)
            .map(|run| run.ops.into())
            .unwrap_or_default()
    }

    /// Whether this replica holds exactly `head` as its op of `origin` at that seq.
    /// A peer whose head this replica holds has a history that's a prefix of its own.
    pub fn holds(&self, origin: ReplicaId, head: &Head) -> bool {
        self.runs
            .get(&origin)
            .and_then(|r| r.head_at(head.seq))
            .is_some_and(|ours| ours.same_op(head))
    }
}

impl<B: Body + Clone> OpLog<B> {
    /// The ops a peer holding `theirs` is missing, at most `limit` of them, oldest
    /// first within each origin.
    pub fn ops_since(&self, theirs: &VersionVector, limit: usize) -> Pull<B> {
        let limit = limit.max(1);
        let mut ops = Vec::new();
        for (origin, run) in &self.runs {
            let their_seq = theirs.seq(*origin);
            if their_seq >= run.head_seq() {
                continue;
            }
            if their_seq + 1 < run.floor() {
                return Pull::Snapshot;
            }
            for op in run.ops.iter().skip_while(|op| op.seq <= their_seq) {
                if ops.len() == limit {
                    return Pull::Ops {
                        ops,
                        complete: false,
                    };
                }
                ops.push(op.clone());
            }
        }
        Pull::Ops {
            ops,
            complete: true,
        }
    }

    /// The ops held from `origin` after seq `after`, or `None` if the floor is above
    /// `after + 1` and some are gone. For [`OpLog::cut_fork`].
    pub fn ops_of(&self, origin: ReplicaId, after: u64) -> Option<Vec<Op<B>>> {
        let Some(run) = self.runs.get(&origin) else {
            return Some(Vec::new());
        };
        (after.saturating_add(1) >= run.floor()).then(|| {
            run.ops
                .iter()
                .filter(|op| op.seq > after)
                .cloned()
                .collect()
        })
    }
}

impl<B: Body> OpLog<B> {
    /// Take one op from a peer.
    ///
    /// # Errors
    ///
    /// - [`LogError::Gap`] if earlier ops from its origin are missing. Nothing changes;
    ///   pull those first.
    /// - [`LogError::Conflict`] if a different op under the same ID is already held.
    /// - [`LogError::Restored`] if it's the next op of this replica's own origin: some
    ///   other copy of this replica wrote it, so this one was restored or cloned.
    /// - [`LogError::Forked`] if it doesn't follow the op held before it: the sender
    ///   holds a different history of that origin.
    pub fn receive(&mut self, op: Op<B>) -> Result<Received, LogError> {
        let run = self.runs.entry(op.origin).or_default();
        let head = run.head_seq();
        if op.seq < run.floor() {
            return Ok(Received::Duplicate);
        }
        if op.seq <= head {
            let held = run.get(op.seq).expect("floor..=head is held").head();
            let theirs = op.head();
            return if held.same_op(&theirs) {
                Ok(Received::Duplicate)
            } else {
                Err(LogError::Conflict {
                    origin: op.origin,
                    seq: op.seq,
                })
            };
        }
        if op.seq > head + 1 {
            return Err(LogError::Gap {
                origin: op.origin,
                expected: head + 1,
                got: op.seq,
            });
        }
        if op.prev != run.next_prev(op.origin) {
            return Err(LogError::Forked {
                origin: op.origin,
                seq: op.seq,
            });
        }
        if op.origin == self.me {
            self.restored = true;
            return Err(LogError::Restored {
                their_seq: op.seq,
                our_seq: head,
            });
        }
        run.ops.push_back(op);
        Ok(Received::New)
    }

    /// After merging a peer's whole state (sent because [`OpLog::ops_since`] answered
    /// [`Pull::Snapshot`]), note that this replica now holds everything in `theirs`.
    ///
    /// For each origin where `theirs` is ahead, the held ops are dropped and the floor
    /// moves past their head: those ops are now held only as state. Origins where this
    /// replica is ahead or level are left alone. Returns the origins whose held run
    /// was replaced: a fork among those ops wouldn't show, so their values need
    /// checking against the peer's state.
    ///
    /// # Errors
    ///
    /// The same checks as [`OpLog::check_peer`], before anything changes.
    pub fn adopt_snapshot(&mut self, theirs: &VersionVector) -> Result<Vec<ReplicaId>, LogError> {
        self.check_peer(theirs)?;
        let mut replaced = Vec::new();
        for (origin, head) in theirs.iter() {
            let run = self.runs.entry(origin).or_default();
            if head.seq > run.head_seq() {
                if run.head().is_some() {
                    replaced.push(origin);
                }
                run.ops.clear();
                run.base = Some(head);
            }
        }
        Ok(replaced)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::LazyLock;

    static MAC: LazyLock<ReplicaId> = LazyLock::new(|| ReplicaId::from_bytes([0xaa; 32]));
    static ARSENE: LazyLock<ReplicaId> = LazyLock::new(|| ReplicaId::from_bytes([0xbb; 32]));
    static PHONE: LazyLock<ReplicaId> = LazyLock::new(|| ReplicaId::from_bytes([0xcc; 32]));
    static REBORN: LazyLock<ReplicaId> = LazyLock::new(|| ReplicaId::from_bytes([0xdd; 32]));

    fn log_with(me: ReplicaId, bodies: &[&'static str]) -> OpLog<&'static str> {
        let mut log = OpLog::new(me);
        for (i, &body) in bodies.iter().enumerate() {
            log.append(Stamp::new(i as u64 + 1, 0, me), body).unwrap();
        }
        log
    }

    fn pull_all(from: &OpLog<&'static str>, into: &mut OpLog<&'static str>) {
        let Pull::Ops {
            ops,
            complete: true,
        } = from.ops_since(&into.vector(), usize::MAX)
        else {
            panic!("expected ops");
        };
        for op in ops {
            into.receive(op).unwrap();
        }
    }

    #[test]
    fn parts_round_trip_and_gaps_are_refused() {
        let mut mac = log_with(*MAC, &["m1", "m2", "m3"]);
        mac.trim_through(*MAC, 1);
        let parts = mac.clone().into_parts();
        assert_eq!(parts.runs[0].base.map(|b| b.seq), Some(1));
        let rebuilt = OpLog::from_parts(parts.clone()).unwrap();
        assert_eq!(rebuilt.vector(), mac.vector());
        assert_eq!(rebuilt.floor(*MAC), 2);

        let mut gap = parts;
        gap.runs[0].ops.remove(0);
        assert!(matches!(
            OpLog::from_parts(gap),
            Err(LogError::Corrupt { .. })
        ));
    }

    #[test]
    fn ops_are_passed_on_through_a_third_replica() {
        let mac = log_with(*MAC, &["m1", "m2"]);
        let mut arsene = log_with(*ARSENE, &["a1"]);
        let mut phone: OpLog<&str> = OpLog::new(*PHONE);
        pull_all(&mac, &mut arsene);
        pull_all(&arsene, &mut phone);
        assert_eq!(phone.vector().seq(*MAC), 2);
        assert_eq!(phone.vector().seq(*ARSENE), 1);
        // Nothing left to send: the vector already covers it.
        assert_eq!(
            mac.ops_since(&phone.vector(), 10),
            Pull::Ops {
                ops: vec![],
                complete: true
            }
        );
    }

    #[test]
    fn a_gap_is_refused_and_a_repeat_ignored() {
        let mac = log_with(*MAC, &["m1", "m2", "m3"]);
        let Pull::Ops { ops, .. } = mac.ops_since(&VersionVector::new(), 10) else {
            panic!()
        };
        let mut arsene = OpLog::new(*ARSENE);
        assert_eq!(
            arsene.receive(ops[1].clone()),
            Err(LogError::Gap {
                origin: *MAC,
                expected: 1,
                got: 2
            })
        );
        assert_eq!(arsene.receive(ops[0].clone()), Ok(Received::New));
        assert_eq!(arsene.receive(ops[0].clone()), Ok(Received::Duplicate));
        let changed = Op {
            body: "other",
            ..ops[1].clone()
        };
        assert_eq!(arsene.receive(ops[1].clone()), Ok(Received::New));
        assert_eq!(
            arsene.receive(changed),
            Err(LogError::Conflict {
                origin: *MAC,
                seq: 2
            })
        );
    }

    #[test]
    fn paging_stops_at_the_limit() {
        let mac = log_with(*MAC, &["m1", "m2", "m3"]);
        let Pull::Ops { ops, complete } = mac.ops_since(&VersionVector::new(), 2) else {
            panic!()
        };
        assert_eq!((ops.len(), complete), (2, false));
    }

    #[test]
    fn below_the_floor_a_peer_gets_a_snapshot() {
        let mut mac = log_with(*MAC, &["m1", "m2", "m3", "m4"]);
        mac.trim_through(*MAC, 2);
        assert_eq!(mac.floor(*MAC), 3);
        assert_eq!(mac.ops_since(&VersionVector::new(), 10), Pull::Snapshot);

        let mut phone: OpLog<&str> = OpLog::new(*PHONE);
        phone.adopt_snapshot(&mac.vector()).unwrap();
        assert_eq!(phone.vector(), mac.vector());
        // The phone has the state but not the ops: it can't pass them on as ops.
        assert_eq!(phone.floor(*MAC), 5);
        assert_eq!(phone.ops_since(&VersionVector::new(), 10), Pull::Snapshot);
    }

    #[test]
    fn trimming_keeps_what_some_peer_still_needs() {
        let mut mac = log_with(*MAC, &["m1", "m2", "m3"]);
        let mut arsene = OpLog::new(*ARSENE);
        pull_all(&mac, &mut arsene);
        let phone = OpLog::<&str>::new(*PHONE);
        mac.trim_acked(&[arsene.vector(), phone.vector()]);
        assert_eq!(mac.floor(*MAC), 1);
        mac.trim_acked(&[arsene.vector()]);
        assert_eq!(mac.floor(*MAC), 4);
        assert_eq!(mac.vector().seq(*MAC), 3);
    }

    #[test]
    fn a_restored_replica_notices_and_keeps_its_new_edits() {
        let mut arsene = log_with(*ARSENE, &["a1", "a2"]);
        let backup = arsene.clone();
        arsene.append(Stamp::new(3, 0, *ARSENE), "a3").unwrap();
        let mut mac = OpLog::new(*MAC);
        pull_all(&arsene, &mut mac);

        // Restore the backup and edit before meeting anyone: a3 is reused for another edit.
        let mut restored = backup;
        restored
            .append(Stamp::new(4, 0, *ARSENE), "after restore")
            .unwrap();
        assert_eq!(
            restored.check_peer(&mac.vector()),
            Err(LogError::Restored {
                their_seq: 3,
                our_seq: 3
            })
        );
        assert!(
            restored
                .append(Stamp::new(5, 0, *ARSENE), "refused")
                .is_err()
        );

        let theirs = mac.ops_of(*ARSENE, restored.floor(*ARSENE) - 1).unwrap();
        let reborn = *REBORN;
        let forked = restored.cut_fork(*ARSENE, Some(&theirs)).unwrap();
        restored.rebirth(reborn);
        assert_eq!(
            forked.iter().map(|op| op.body).collect::<Vec<_>>(),
            ["after restore"]
        );
        assert_eq!(restored.vector().seq(*ARSENE), 2);

        // The real a3 now arrives as another origin's op, and the edit is re-issued.
        pull_all(&mac, &mut restored);
        assert_eq!(restored.vector().seq(*ARSENE), 3);
        let reissued = restored
            .append(Stamp::new(6, 0, reborn), forked[0].body)
            .unwrap();
        assert_eq!((reissued.origin, reissued.seq), (reborn, 1));
        assert_eq!(mac.check_peer(&restored.vector()), Ok(()));
    }

    #[test]
    fn receiving_my_own_next_op_means_i_was_restored() {
        let arsene = log_with(*ARSENE, &["a1", "a2"]);
        let Pull::Ops { ops, .. } = arsene.ops_since(&VersionVector::new(), 10) else {
            panic!()
        };
        let mut restored = log_with(*ARSENE, &["a1"]);
        assert_eq!(
            restored.receive(ops[1].clone()),
            Err(LogError::Restored {
                their_seq: 2,
                our_seq: 1
            })
        );
        assert!(restored.is_restored());
    }

    #[test]
    fn a_clone_seen_by_a_third_replica_is_a_fork() {
        let mut one = log_with(*MAC, &["m1"]);
        one.append(Stamp::new(9, 0, *MAC), "one").unwrap();
        let mut two = log_with(*MAC, &["m1"]);
        two.append(Stamp::new(8, 0, *MAC), "two").unwrap();
        let mut phone: OpLog<&str> = OpLog::new(*PHONE);
        pull_all(&one, &mut phone);
        assert_eq!(
            phone.check_peer(&two.vector()),
            Err(LogError::Forked {
                origin: *MAC,
                seq: 2
            })
        );
    }

    #[test]
    fn a_forked_run_is_refused_before_the_real_ops_are_sent() {
        let mut mac = log_with(*MAC, &["m1", "m2"]);
        let backup = mac.clone();
        mac.append(Stamp::new(3, 0, *MAC), "m3").unwrap();
        mac.append(Stamp::new(4, 0, *MAC), "m4").unwrap();
        let mut arsene = OpLog::new(*ARSENE);
        for op in into_ops(mac.ops_since(&arsene.vector(), 10)) {
            arsene.receive(op).unwrap();
        }

        let mut restored = backup;
        restored.append(Stamp::new(30, 0, *MAC), "x3").unwrap();
        let mut phone = OpLog::new(*PHONE);
        for op in into_ops(restored.ops_since(&phone.vector(), 10)) {
            phone.receive(op).unwrap();
        }

        assert_eq!(
            phone.check_peer(&arsene.vector()),
            Ok(()),
            "the puller can't tell"
        );
        assert_eq!(
            arsene.check_pull(&phone.vector()),
            Err(LogError::Forked {
                origin: *MAC,
                seq: 3
            })
        );
    }

    #[test]
    fn a_pull_from_a_restored_peer_is_refused_without_changing_anything() {
        let mac = log_with(*MAC, &["m1"]);
        let ahead = log_with(*MAC, &["m1", "m2"]);
        assert_eq!(
            mac.check_pull(&ahead.vector()),
            Err(LogError::Restored {
                their_seq: 2,
                our_seq: 1
            })
        );
        assert!(!mac.is_restored());
    }

    #[test]
    fn copies_that_stamp_alike_still_disagree() {
        let mut one = log_with(*MAC, &["m1"]);
        let mut two = one.clone();
        let stamp = Stamp::new(9, 0, *MAC);
        one.append(stamp, "left").unwrap();
        two.append(stamp, "right").unwrap();
        let mut phone: OpLog<&str> = OpLog::new(*PHONE);
        pull_all(&one, &mut phone);
        assert_eq!(
            phone.check_peer(&two.vector()),
            Err(LogError::Forked {
                origin: *MAC,
                seq: 2
            })
        );
        assert_eq!(
            one.check_pull(&two.vector()),
            Err(LogError::Restored {
                their_seq: 2,
                our_seq: 2
            })
        );
    }

    #[test]
    fn an_op_that_doesnt_follow_the_held_history_is_refused() {
        let mac = log_with(*MAC, &["m1", "m2"]);
        let mut restored = log_with(*MAC, &["m1"]);
        restored.append(Stamp::new(30, 0, *MAC), "x2").unwrap();
        restored.append(Stamp::new(31, 0, *MAC), "x3").unwrap();
        let mut phone: OpLog<&str> = OpLog::new(*PHONE);
        pull_all(&mac, &mut phone);
        let x3 = restored.ops_of(*MAC, 2).unwrap().remove(0);
        assert_eq!(
            phone.receive(x3),
            Err(LogError::Forked {
                origin: *MAC,
                seq: 3
            })
        );
    }

    #[test]
    fn a_third_replica_cuts_a_fork_and_takes_the_real_history() {
        let mut mac = log_with(*MAC, &["m1", "m2"]);
        let mut restored = mac.clone();
        mac.append(Stamp::new(3, 0, *MAC), "m3").unwrap();
        mac.append(Stamp::new(4, 0, *MAC), "m4").unwrap();
        restored.append(Stamp::new(30, 0, *MAC), "x3").unwrap();
        let (mut arsene, mut phone) = (OpLog::new(*ARSENE), OpLog::new(*PHONE));
        pull_all(&mac, &mut arsene);
        pull_all(&restored, &mut phone);
        assert!(!phone.holds(*MAC, &arsene.vector().head(*MAC).unwrap()));
        assert_eq!(
            arsene.check_pull(&phone.vector()),
            Err(LogError::Forked {
                origin: *MAC,
                seq: 3
            })
        );

        let theirs = arsene.ops_of(*MAC, phone.floor(*MAC) - 1).unwrap();
        let cut = phone.cut_fork(*MAC, Some(&theirs)).unwrap();
        assert_eq!(cut.iter().map(|op| op.body).collect::<Vec<_>>(), ["x3"]);
        pull_all(&arsene, &mut phone);
        assert_eq!(phone.vector(), arsene.vector());
    }

    #[test]
    fn cutting_keeps_ops_past_the_peers_when_everything_before_matches() {
        let mac = log_with(*MAC, &["m1", "m2", "m3"]);
        let behind = log_with(*MAC, &["m1"]);
        let mut phone = OpLog::new(*PHONE);
        pull_all(&mac, &mut phone);
        let theirs = behind.ops_of(*MAC, 0).unwrap();
        assert!(phone.cut_fork(*MAC, Some(&theirs)).unwrap().is_empty());
        assert!(phone.cut_fork(*ARSENE, Some(&[])).unwrap().is_empty());
        assert_eq!(phone.vector().seq(*MAC), 3);
        assert_eq!(phone.cut_fork(*MAC, None).unwrap().len(), 3);
        assert_eq!(phone.vector().seq(*MAC), 0);
    }

    #[test]
    fn a_restore_is_reported_before_a_fork_of_another_origin() {
        let (low, high) = if *MAC < *ARSENE {
            (*MAC, *ARSENE)
        } else {
            (*ARSENE, *MAC)
        };
        let real_low = log_with(low, &["l1", "l2"]);
        let mut fork_low = log_with(low, &["l1"]);
        fork_low.append(Stamp::new(40, 0, low), "x2").unwrap();

        let mut peer = OpLog::new(*PHONE);
        pull_all(&real_low, &mut peer);
        let mut me = log_with(high, &["h1"]);
        pull_all(&fork_low, &mut me);
        let ahead_of_me = log_with(high, &["h1", "h2"]);
        pull_all(&ahead_of_me, &mut peer);

        let restored = Err(LogError::Restored {
            their_seq: 2,
            our_seq: 1,
        });
        assert_eq!(me.check_pull(&peer.vector()), restored);
        assert_eq!(me.check_peer(&peer.vector()), restored);
    }

    #[test]
    fn a_broken_history_from_the_peer_cuts_nothing() {
        let mac = log_with(*MAC, &["m1", "m2", "m3"]);
        let mut phone = OpLog::new(*PHONE);
        pull_all(&mac, &mut phone);
        let theirs = mac.ops_of(*MAC, 0).unwrap();

        let gap = [theirs[0].clone(), theirs[2].clone()];
        assert_eq!(
            phone.cut_fork(*MAC, Some(&gap)),
            Err(LogError::Gap {
                origin: *MAC,
                expected: 2,
                got: 3
            })
        );
        let mut changed = theirs.clone();
        changed[1].body = "changed";
        assert_eq!(
            phone.cut_fork(*MAC, Some(&changed)),
            Err(LogError::Forked {
                origin: *MAC,
                seq: 3
            })
        );
        let other = log_with(*MAC, &["x1", "x2"]);
        let spliced = [theirs[0].clone(), other.ops_of(*MAC, 1).unwrap().remove(0)];
        assert_eq!(
            phone.cut_fork(*MAC, Some(&spliced)),
            Err(LogError::Forked {
                origin: *MAC,
                seq: 2
            })
        );
        assert_eq!(phone.vector(), mac.vector(), "nothing was cut");
    }

    #[test]
    fn a_history_that_disagrees_at_or_below_the_base_drops_the_whole_run() {
        let mac = log_with(*MAC, &["m1", "m2", "m3"]);
        let mut phone = OpLog::new(*PHONE);
        pull_all(&mac, &mut phone);
        phone.trim_through(*MAC, 2);
        let real = log_with(*MAC, &["r1", "r2", "r3", "r4"]);

        let at_base = real.ops_of(*MAC, 0).unwrap();
        assert_eq!(
            phone.clone().cut_fork(*MAC, Some(&at_base)).unwrap().len(),
            1
        );
        let mut cut = phone.clone();
        let _ = cut.cut_fork(*MAC, Some(&at_base)).unwrap();
        assert_eq!(cut.vector().seq(*MAC), 0, "base and ops gone");

        let past_base = real.ops_of(*MAC, 2).unwrap();
        let _ = phone.cut_fork(*MAC, Some(&past_base)).unwrap();
        assert_eq!(
            phone.vector().seq(*MAC),
            0,
            "the peer's op 3 doesn't follow our base"
        );
        pull_all(&real, &mut phone);
        assert_eq!(phone.vector(), real.vector());
    }

    #[test]
    fn trimming_counts_a_peer_only_if_it_holds_the_same_op() {
        let mut mac = log_with(*MAC, &["m1", "m2"]);
        let fork = log_with(*MAC, &["x1", "x2"]);
        mac.trim_acked(&[fork.vector()]);
        assert_eq!(
            mac.floor(*MAC),
            1,
            "the fork holds different ops, so nothing is trimmed"
        );
        assert_eq!(mac.acked_by(*MAC, &fork.vector()), 0);
        let same = mac.clone();
        mac.trim_acked(&[same.vector()]);
        assert_eq!(mac.floor(*MAC), 3);
    }

    fn into_ops<B>(pull: Pull<B>) -> Vec<Op<B>> {
        match pull {
            Pull::Ops { ops, .. } => ops,
            Pull::Snapshot => panic!("expected ops"),
        }
    }
}
