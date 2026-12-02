//! Types that merge themselves.
//!
//! Each [`Merge`] here obeys three laws, which together are what lets replicas receive
//! edits in any order, any number of times, and still agree:
//!
//! - **Commutative:** merging `b` into `a` gives the same as merging `a` into `b`.
//! - **Associative:** the grouping of merges doesn't matter.
//! - **Idempotent:** merging the same value twice changes nothing the second time.
//!
//! These are the rules of a state-based CRDT (Shapiro et al., 2011). An edit is applied
//! by building a small state holding only what it changed (a *delta*) and merging it in,
//! so applying an op and merging a whole snapshot are the same operation.
//!
//! Bigger states are built by nesting: a `BTreeMap<K, V>` merges key by key, and an
//! `Option<V>` treats `None` as "nothing written yet".

use std::collections::{BTreeMap, btree_map::Entry};

use serde::{Deserialize, Serialize};

use crate::Stamp;

/// A state that merges with another copy of itself.
pub trait Merge {
    /// Fold `other` into `self`. Returns whether `self` changed.
    fn merge_from(&mut self, other: &Self) -> bool;
}

/// A last-writer-wins register: one value and the stamp of the edit that wrote it.
///
/// The higher stamp wins. Two different values under the same stamp should never
/// happen (stamps are unique per replica), but if a forked replica produces it, the
/// larger value wins, so even then every replica picks the same one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lww<T> {
    value: T,
    stamp: Stamp,
}

impl<T> Lww<T> {
    pub const fn new(value: T, stamp: Stamp) -> Self {
        Self { value, stamp }
    }

    pub const fn value(&self) -> &T {
        &self.value
    }

    pub const fn stamp(&self) -> Stamp {
        self.stamp
    }
}

impl<T: Ord> Lww<T> {
    /// Write `value` at `stamp`, if that's newer than what's there.
    pub fn set(&mut self, value: T, stamp: Stamp) -> bool {
        let wins = (stamp, &value) > (self.stamp, &self.value);
        if wins {
            self.value = value;
            self.stamp = stamp;
        }
        wins
    }
}

impl<T: Ord + Clone> Merge for Lww<T> {
    fn merge_from(&mut self, other: &Self) -> bool {
        self.set(other.value.clone(), other.stamp)
    }
}

/// A set where adding and removing can both happen anywhere (an LWW-element-set).
///
/// Each element keeps a [`Lww<bool>`]: present or removed, with the stamp of the last
/// add or remove. A remove leaves the element behind as a tombstone, so an older add
/// arriving later can't bring it back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct LwwSet<T: Ord> {
    entries: BTreeMap<T, Lww<bool>>,
}

impl<T: Ord> Default for LwwSet<T> {
    fn default() -> Self {
        Self {
            entries: BTreeMap::new(),
        }
    }
}

impl<T: Ord + Clone> LwwSet<T> {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, element: T, stamp: Stamp) -> bool {
        self.write(element, true, stamp)
    }

    pub fn remove(&mut self, element: T, stamp: Stamp) -> bool {
        self.write(element, false, stamp)
    }

    /// Add (`present`) or remove `element` at `stamp`, if that's newer.
    pub fn write(&mut self, element: T, present: bool, stamp: Stamp) -> bool {
        match self.entries.entry(element) {
            Entry::Occupied(mut entry) => entry.get_mut().set(present, stamp),
            Entry::Vacant(entry) => {
                entry.insert(Lww::new(present, stamp));
                true
            }
        }
    }

    pub fn contains(&self, element: &T) -> bool {
        self.entries.get(element).is_some_and(|e| *e.value())
    }

    /// The elements that are present, in order.
    pub fn iter(&self) -> impl Iterator<Item = &T> {
        self.entries
            .iter()
            .filter(|(_, e)| *e.value())
            .map(|(t, _)| t)
    }

    /// Every element ever written, removed ones too, with its state.
    pub fn entries(&self) -> impl Iterator<Item = (&T, &Lww<bool>)> {
        self.entries.iter()
    }
}

impl<T: Ord + Clone> Merge for LwwSet<T> {
    fn merge_from(&mut self, other: &Self) -> bool {
        self.entries.merge_from(&other.entries)
    }
}

/// Key by key: keys only on one side are copied, keys on both are merged.
impl<K: Ord + Clone, V: Merge + Clone> Merge for BTreeMap<K, V> {
    fn merge_from(&mut self, other: &Self) -> bool {
        let mut changed = false;
        for (key, theirs) in other {
            match self.entry(key.clone()) {
                Entry::Occupied(mut entry) => changed |= entry.get_mut().merge_from(theirs),
                Entry::Vacant(entry) => {
                    entry.insert(theirs.clone());
                    changed = true;
                }
            }
        }
        changed
    }
}

/// `None` is "never written", which loses to anything.
impl<V: Merge + Clone> Merge for Option<V> {
    fn merge_from(&mut self, other: &Self) -> bool {
        match (self.as_mut(), other) {
            (_, None) => false,
            (None, Some(theirs)) => {
                *self = Some(theirs.clone());
                true
            }
            (Some(mine), Some(theirs)) => mine.merge_from(theirs),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ReplicaId;

    const A: ReplicaId = ReplicaId::from_bytes([0xaa; 32]);
    const B: ReplicaId = ReplicaId::from_bytes([0xbb; 32]);

    fn at(ms: u64, replica: ReplicaId) -> Stamp {
        Stamp::new(ms, 0, replica)
    }

    #[test]
    fn the_later_write_wins_in_either_order() {
        let cat = Lww::new("cat", at(100, A));
        let kitty = Lww::new("kitty", at(105, B));

        let mut one = cat.clone();
        assert!(one.merge_from(&kitty));
        let mut other = kitty.clone();
        assert!(!other.merge_from(&cat));
        assert_eq!(one, other);
        assert_eq!(*one.value(), "kitty");
    }

    #[test]
    fn same_stamp_ties_go_to_the_larger_value() {
        let stamp = at(100, A);
        let mut one = Lww::new("a", stamp);
        let mut other = Lww::new("b", stamp);
        one.merge_from(&Lww::new("b", stamp));
        other.merge_from(&Lww::new("a", stamp));
        assert_eq!(one, other);
    }

    #[test]
    fn a_remove_beats_an_older_add_that_arrives_late() {
        let mut set = LwwSet::new();
        set.insert("funny", at(100, A));
        set.remove("funny", at(200, B));
        assert!(!set.insert("funny", at(150, A)));
        assert!(!set.contains(&"funny"));
        assert!(set.insert("funny", at(300, A)));
        assert!(set.contains(&"funny"));
    }

    #[test]
    fn sets_merge_element_by_element() {
        let mut mac = LwwSet::new();
        mac.insert("funny", at(100, A));
        mac.insert("cats", at(100, A));
        let mut arsene = LwwSet::new();
        arsene.remove("funny", at(120, B));
        arsene.insert("dogs", at(90, B));

        let mut merged = mac.clone();
        merged.merge_from(&arsene);
        let mut reversed = arsene;
        reversed.merge_from(&mac);
        assert_eq!(merged, reversed);
        assert_eq!(merged.iter().copied().collect::<Vec<_>>(), ["cats", "dogs"]);
    }

    #[test]
    fn merging_twice_changes_nothing() {
        let mut map: BTreeMap<u8, Option<Lww<u8>>> = BTreeMap::new();
        let delta = BTreeMap::from([(1, Some(Lww::new(7, at(1, A)))), (2, None)]);
        assert!(map.merge_from(&delta));
        assert!(!map.merge_from(&delta));
    }
}
