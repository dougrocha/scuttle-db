//! Convergence under random histories.
//!
//! A handful of replicas edit a small keyed state (presence, a name, a tag set per key)
//! while their wall clocks wander and sometimes jump back. Between edits, random pairs
//! sync with random page sizes, logs get trimmed (sometimes below what a peer holds,
//! which forces snapshots), and replicas get restored from old backups. At the end
//! everyone syncs until nothing moves, and every replica must hold the same state.
//!
//! Each seed is a different history. A failure prints its seed; rerun one with
//! `SEED=<n> cargo test -p scuttle-sync --test converge`.

use std::collections::BTreeMap;

use std::borrow::Cow;

use scuttle_sync::{
    Body, Clock, LogError, Lww, LwwSet, Merge, OpLog, Pull, Received, ReplicaId, Stamp,
};

#[derive(Debug, Clone, PartialEq, Eq)]
enum Edit {
    Alive(u8, bool),
    Name(u8, u8),
    Tag(u8, u8, bool),
}

impl Body for Edit {
    fn bytes(&self) -> Cow<'_, [u8]> {
        Cow::Owned(match *self {
            Self::Alive(key, alive) => vec![0, key, u8::from(alive)],
            Self::Name(key, name) => vec![1, key, name],
            Self::Tag(key, tag, present) => vec![2, key, tag, u8::from(present)],
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Entry {
    alive: Option<Lww<bool>>,
    name: Option<Lww<u8>>,
    tags: LwwSet<u8>,
}

impl Merge for Entry {
    fn merge_from(&mut self, other: &Self) -> bool {
        let alive = self.alive.merge_from(&other.alive);
        let name = self.name.merge_from(&other.name);
        let tags = self.tags.merge_from(&other.tags);
        alive | name | tags
    }
}

type State = BTreeMap<u8, Entry>;

/// The state holding only what `edit` wrote. Applying an edit is merging this.
fn delta(edit: &Edit, stamp: Stamp) -> State {
    let mut entry = Entry::default();
    let key = match *edit {
        Edit::Alive(key, alive) => {
            entry.alive = Some(Lww::new(alive, stamp));
            key
        }
        Edit::Name(key, name) => {
            entry.name = Some(Lww::new(name, stamp));
            key
        }
        Edit::Tag(key, tag, present) => {
            entry.tags.write(tag, present, stamp);
            key
        }
    };
    State::from([(key, entry)])
}

/// SplitMix64: small, fast, and the same sequence on every machine.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn small(&mut self, n: u8) -> u8 {
        u8::try_from(self.below(u64::from(n))).unwrap()
    }

    fn percent(&mut self, p: u64) -> bool {
        self.below(100) < p
    }

    fn id(&mut self) -> ReplicaId {
        let mut bytes = [0; 32];
        for chunk in bytes.chunks_mut(8) {
            chunk.copy_from_slice(&self.next().to_le_bytes());
        }
        ReplicaId::from_bytes(bytes)
    }
}

#[derive(Clone)]
struct Replica {
    log: OpLog<Edit>,
    clock: Clock,
    state: State,
    /// This machine's wall clock, which drifts on its own.
    now: u64,
}

impl Replica {
    fn new(id: ReplicaId) -> Self {
        Self {
            log: OpLog::new(id),
            clock: Clock::new(id),
            state: State::new(),
            now: 1_000,
        }
    }

    fn write(&mut self, edit: Edit) {
        let stamp = self.clock.tick(self.now);
        self.log.append(stamp, edit.clone()).expect("not restored");
        self.state.merge_from(&delta(&edit, stamp));
    }

    fn edit(&mut self, rng: &mut Rng) {
        self.now += rng.below(40);
        if rng.percent(10) {
            self.now = self.now.saturating_sub(rng.below(300));
        }
        let key = rng.small(5);
        let edit = match rng.below(3) {
            0 => Edit::Alive(key, rng.percent(70)),
            1 => Edit::Name(key, rng.small(4)),
            _ => Edit::Tag(key, rng.small(4), rng.percent(60)),
        };
        self.write(edit);
    }

    fn rebirth(&mut self, id: ReplicaId) {
        self.log.rebirth(id);
        self.clock.rename(id);
    }

    /// Pull everything `peer` has that this replica doesn't, the way a real sync does:
    /// compare vectors first, then fetch pages of ops, or one snapshot.
    fn pull(&mut self, peer: &Self, rng: &mut Rng) -> bool {
        let before = self.log.vector();
        match self.log.check_peer(&peer.log.vector()) {
            Ok(()) => {}
            Err(LogError::Restored { .. }) => {
                let old = self.log.me();
                let theirs = peer
                    .log
                    .ops_of(old, self.log.floor(old) - 1)
                    .unwrap_or_default();
                let forked = self.log.cut_fork(old, Some(&theirs)).unwrap();
                self.rebirth(rng.id());
                for op in forked {
                    self.write(op.body);
                }
                return self.pull(peer, rng);
            }
            Err(e) => panic!("{e}"),
        }
        if let Err(e) = peer.log.check_pull(&self.log.vector()) {
            panic!("{e}");
        }
        loop {
            match peer
                .log
                .ops_since(&self.log.vector(), 1 + rng.below(6) as usize)
            {
                Pull::Snapshot => {
                    self.log.adopt_snapshot(&peer.log.vector()).unwrap();
                    self.state.merge_from(&peer.state);
                    self.clock.observe(&peer.clock.last());
                }
                Pull::Ops { ops, complete } => {
                    for op in ops {
                        self.clock.observe(&op.stamp);
                        let (body, stamp) = (op.body.clone(), op.stamp);
                        if self.log.receive(op).unwrap() == Received::New {
                            self.state.merge_from(&delta(&body, stamp));
                        }
                    }
                    if complete {
                        break;
                    }
                }
            }
        }
        self.log.vector() != before
    }
}

/// `a` pulls from `b`.
fn pull(replicas: &mut [Replica], a: usize, b: usize, rng: &mut Rng) -> bool {
    let peer = replicas[b].clone();
    replicas[a].pull(&peer, rng)
}

fn run(seed: u64) {
    let mut rng = Rng(seed);
    let count = 2 + rng.below(4) as usize;
    let mut replicas: Vec<Replica> = (0..count).map(|_| Replica::new(rng.id())).collect();
    let mut backups: Vec<Option<Replica>> = vec![None; count];

    for _ in 0..300 {
        let r = rng.below(count as u64) as usize;
        match rng.below(100) {
            0..45 => replicas[r].edit(&mut rng),
            45..85 => {
                let other = rng.below(count as u64) as usize;
                if other != r {
                    pull(&mut replicas, r, other, &mut rng);
                }
            }
            85..92 => {
                // Drop what every other replica already holds.
                let peers: Vec<_> = (0..count)
                    .filter(|&p| p != r)
                    .map(|p| replicas[p].log.vector())
                    .collect();
                replicas[r].log.trim_acked(&peers);
            }
            92..95 => {
                // The age cap: trim regardless, so a lagging peer needs a snapshot.
                let vector = replicas[r].log.vector();
                let heads: Vec<_> = vector.iter().collect();
                if !heads.is_empty() {
                    let (origin, head) = heads[rng.below(heads.len() as u64) as usize];
                    replicas[r]
                        .log
                        .trim_through(origin, head.seq.saturating_sub(rng.below(3)));
                }
            }
            95..98 => backups[r] = Some(replicas[r].clone()),
            _ => {
                // Restore from the backup. The high-water mark kept outside the backed-up
                // files catches it at once, before the replica writes or syncs.
                if let Some(backup) = backups[r].take() {
                    let wall = replicas[r].now;
                    replicas[r] = backup;
                    replicas[r].now = wall;
                    replicas[r].rebirth(rng.id());
                }
            }
        }
    }

    // Everyone pulls from everyone until nothing moves.
    for round in 0.. {
        assert!(round < 10, "seed {seed}: still changing after 10 rounds");
        let mut moved = false;
        for a in 0..count {
            for b in 0..count {
                if a != b {
                    moved |= pull(&mut replicas, a, b, &mut rng);
                }
            }
        }
        if !moved {
            break;
        }
    }

    for (i, replica) in replicas.iter().enumerate().skip(1) {
        assert_eq!(
            replica.state, replicas[0].state,
            "seed {seed}: replica {i} differs from replica 0"
        );
        assert_eq!(
            replica.log.vector(),
            replicas[0].log.vector(),
            "seed {seed}: replica {i} vector differs"
        );
    }
}

#[test]
fn replicas_converge_under_random_histories() {
    if let Some(seed) = std::env::var("SEED").ok().and_then(|s| s.parse().ok()) {
        run(seed);
        return;
    }
    let seeds = std::env::var("SCUTTLE_SEEDS")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(300);
    for seed in 0..seeds {
        run(seed);
    }
}

/// The scenario from the design doc: three devices editing offline, syncing along a
/// chain (Mac → arsene → phone), never all at once.
#[test]
fn edits_travel_along_a_chain() {
    let mut rng = Rng(7);
    let mut replicas: Vec<Replica> = (0..3).map(|_| Replica::new(rng.id())).collect();
    let [mac, arsene, phone] = [0, 1, 2];
    replicas[mac].write(Edit::Name(1, 1));
    replicas[phone].now = 5_000;
    replicas[phone].write(Edit::Name(1, 2));
    replicas[arsene].write(Edit::Tag(1, 3, true));

    pull(&mut replicas, arsene, mac, &mut rng);
    pull(&mut replicas, phone, arsene, &mut rng);
    pull(&mut replicas, mac, phone, &mut rng);
    pull(&mut replicas, arsene, phone, &mut rng);

    for r in &replicas {
        let entry = &r.state[&1];
        assert_eq!(
            *entry.name.as_ref().unwrap().value(),
            2,
            "the phone's later rename wins everywhere"
        );
        assert!(entry.tags.contains(&3));
    }
}
