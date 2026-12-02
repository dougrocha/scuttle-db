//! Version vectors: how much of each origin's log a replica holds.
//!
//! A replica holds an unbroken run of every origin's ops (see [`crate::OpLog`]), so
//! the newest seq per origin describes all of it: `{mac: 5, arsene: 3}` means "Mac's
//! ops 1 to 5 and arsene's 1 to 3". Comparing two vectors says exactly which ops one
//! side is missing.
//!
//! Each entry also carries that newest op's content hash. The hash chains back through
//! every op before it, so two replicas that both say "Mac: 5" but name different
//! hashes hold different histories under one ID: that's how a replica restored from a
//! backup, or a cloned disk, gets caught.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{Digest, ReplicaId, Stamp, hash};

/// The newest op a replica holds from one origin.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Head {
    pub seq: u64,
    pub stamp: Stamp,
    pub content: Digest,
}

impl Head {
    /// What the op after this one chains to.
    pub fn hash(&self, origin: ReplicaId) -> Digest {
        hash::hash_head(origin, self.seq, self.stamp, &self.content)
    }

    /// The same op: equal seq, stamp and content.
    pub fn same_op(&self, other: &Self) -> bool {
        self == other
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct VersionVector {
    heads: BTreeMap<ReplicaId, Head>,
}

impl VersionVector {
    pub fn new() -> Self {
        Self::default()
    }

    /// The newest seq held from `origin`; 0 for none.
    pub fn seq(&self, origin: ReplicaId) -> u64 {
        self.heads.get(&origin).map_or(0, |h| h.seq)
    }

    pub fn head(&self, origin: ReplicaId) -> Option<Head> {
        self.heads.get(&origin).copied()
    }

    pub fn iter(&self) -> impl Iterator<Item = (ReplicaId, Head)> + '_ {
        self.heads.iter().map(|(origin, head)| (*origin, *head))
    }

    /// Whether this holds at least everything `other` does.
    pub fn covers(&self, other: &Self) -> bool {
        other
            .iter()
            .all(|(origin, head)| self.seq(origin) >= head.seq)
    }
}

impl FromIterator<(ReplicaId, Head)> for VersionVector {
    fn from_iter<I: IntoIterator<Item = (ReplicaId, Head)>>(iter: I) -> Self {
        Self {
            heads: iter.into_iter().collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_is_a_map_keyed_by_replica() {
        let mac = ReplicaId::from_bytes([1; 32]);
        let vector: VersionVector = [(
            mac,
            Head {
                seq: 5,
                stamp: Stamp::new(9, 0, mac),
                content: Digest::ZERO,
            },
        )]
        .into_iter()
        .collect();
        let json = serde_json::to_string(&vector).unwrap();
        assert!(
            json.starts_with(&format!(r#"{{"{}":{{"seq":5,"#, "01".repeat(32))),
            "{json}"
        );
        assert_eq!(
            serde_json::from_str::<VersionVector>(&json).unwrap(),
            vector
        );
    }

    #[test]
    fn covers_compares_every_origin() {
        let (a, b) = (
            ReplicaId::from_bytes([1; 32]),
            ReplicaId::from_bytes([2; 32]),
        );
        let head = |seq| Head {
            seq,
            stamp: Stamp::new(seq, 0, a),
            content: Digest::ZERO,
        };
        let big: VersionVector = [(a, head(5)), (b, head(2))].into_iter().collect();
        let small: VersionVector = [(a, head(3))].into_iter().collect();
        assert!(big.covers(&small));
        assert!(!small.covers(&big));
        assert!(VersionVector::new().covers(&VersionVector::new()));
    }
}
