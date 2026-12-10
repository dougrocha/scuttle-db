//! Convergence under random histories, on real databases.
//!
//! A few replicas of one replicated table run random SQL (inserts, scalar and set
//! updates, deletes and re-inserts), in autocommit and inside transactions that commit
//! or roll back. Between bursts of writes, random pairs sync with random page sizes and
//! logs get trimmed. A seed is one of two kinds: its trims are hasty, going by only some
//! of the other replicas, so a replica can fall behind the trimmed log and need a
//! snapshot; or they are careful, going by every other replica, and on-disk replicas
//! are also restored from copies of their data directory, which the replicas must
//! notice, cut and write again. At the end everyone syncs until nothing moves, and every
//! replica must hold the same rows.
//!
//! The two don't mix because a restored replica writes ops that only it and the replicas
//! it synced with hold, and what those ops wrote can be written again only while some
//! replica still holds the ops. A trim that goes by only some replicas can drop them
//! everywhere, and then the values stay behind in the replicas that took them and never
//! reach the others.
//!
//! The databases read the wall clock and make their replica IDs themselves, so unlike
//! scuttle-sync's own simulation the clocks here don't wander, and a seed repeats the
//! same choices but not always the same stamps.
//!
//! A failure prints its seed; rerun one with `SEED=<n> cargo test --test converge`.

use std::{
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
};

use scuttle_db::{
    Change, Database, LogError, Op, Pull, ReplicaId, SyncError, Value, VersionVector,
};

const NOTES: &str = "CREATE TABLE notes (id TEXT PRIMARY KEY, body LWW TEXT, tags LWW SET<TEXT>)";

/// How often the histories reached the paths worth testing.
static SNAPSHOTS: AtomicUsize = AtomicUsize::new(0);
static RESTORES: AtomicUsize = AtomicUsize::new(0);
static FORKS: AtomicUsize = AtomicUsize::new(0);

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

    fn index(&mut self, len: usize) -> usize {
        self.below(len as u64) as usize
    }

    fn percent(&mut self, p: u64) -> bool {
        self.below(100) < p
    }

    /// A set literal over four tags.
    fn set(&mut self) -> String {
        let tags: Vec<&str> = ["a", "b", "c", "d"]
            .into_iter()
            .filter(|_| self.percent(40))
            .collect();
        format!("{{{}}}", tags.join(","))
    }

    fn tag(&mut self) -> char {
        char::from(b'a' + self.below(4) as u8)
    }
}

/// A data directory under the temp directory, and the copy restores come from.
struct Dir {
    path: PathBuf,
    backup: PathBuf,
}

impl Dir {
    fn new(seed: u64, replica: usize) -> Self {
        let path = std::env::temp_dir().join(format!(
            "scuttle-converge-{}-{seed}-{replica}",
            std::process::id()
        ));
        let dir = Self {
            backup: path.with_extension("backup"),
            path,
        };
        dir.remove();
        dir
    }

    fn remove(&self) {
        for path in [&self.path, &self.backup] {
            let _ = fs::remove_dir_all(path);
        }
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        self.remove();
    }
}

fn copy_dir(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            fs::copy(&path, to.join(path.file_name().unwrap())).unwrap();
        }
    }
}

fn open(path: &Path) -> Database {
    let mut db = Database::open(path).unwrap();
    db.set_synchronous(false);
    db
}

/// One replica: in memory, or on disk, where it can reopen and be restored.
struct Node {
    db: Database,
    /// Dropped after `db`, which holds its files.
    dir: Option<Dir>,
}

impl Node {
    fn new(dir: Option<Dir>) -> Self {
        let mut db = match &dir {
            Some(dir) => open(&dir.path),
            None => Database::in_memory(),
        };
        db.execute_query(NOTES).unwrap();
        Self { db, dir }
    }

    /// Reopens an on-disk replica, which recovers from its write-ahead log.
    fn reopen(&mut self) {
        let Some(dir) = &self.dir else { return };
        self.db = Database::in_memory();
        self.db = open(&dir.path);
    }

    /// Copies the data directory, with or without a checkpoint first, so that restores recover both from the data files and from the write-ahead log.
    fn back_up(&mut self, rng: &mut Rng) {
        let Some(dir) = &self.dir else { return };
        if rng.percent(25) {
            self.db.checkpoint().unwrap();
        }
        let _ = fs::remove_dir_all(&dir.backup);
        copy_dir(&dir.path, &dir.backup);
    }

    /// Puts the last backup back, as a machine restored from one would.
    fn restore(&mut self) {
        let Some(dir) = self.dir.as_ref().filter(|dir| dir.backup.exists()) else {
            return;
        };
        self.db = Database::in_memory();
        fs::remove_dir_all(&dir.path).unwrap();
        fs::rename(&dir.backup, &dir.path).unwrap();
        self.db = open(&dir.path);
    }
}

fn rows(db: &mut Database, sql: &str) -> Vec<Vec<Value>> {
    let rows = db.execute_query(sql).unwrap().rows;
    rows.into_iter().map(|row| row.values).collect()
}

fn exists(db: &mut Database, id: &str) -> bool {
    !rows(db, &format!("SELECT id FROM notes WHERE id = '{id}'")).is_empty()
}

/// One statement that has to succeed, picked from the whole write surface.
fn write(db: &mut Database, rng: &mut Rng) {
    let id = format!("k{}", rng.below(5));
    let sql = match rng.below(11) {
        0..3 if !exists(db, &id) => {
            if rng.percent(30) {
                format!(
                    "INSERT INTO notes (id, body) VALUES ('{id}', 'b{}')",
                    rng.below(4)
                )
            } else {
                format!(
                    "INSERT INTO notes VALUES ('{id}', 'b{}', '{}')",
                    rng.below(4),
                    rng.set()
                )
            }
        }
        0..4 => format!(
            "UPDATE notes SET body = 'b{}' WHERE id = '{id}'",
            rng.below(4)
        ),
        4 => format!(
            "UPDATE notes SET tags = tags + '{}' WHERE id = '{id}'",
            rng.tag()
        ),
        5 => format!(
            "UPDATE notes SET tags = tags - '{}' WHERE id = '{id}'",
            rng.tag()
        ),
        6 => format!("UPDATE notes SET tags = '{}' WHERE id = '{id}'", rng.set()),
        7 | 8 => format!(
            "UPDATE notes SET body = 'b{}', tags = tags - '{}' + '{}' WHERE id = '{id}'",
            rng.below(4),
            rng.tag(),
            rng.tag()
        ),
        9 => format!("UPDATE notes SET tags = tags + '{}'", rng.tag()),
        _ => format!("DELETE FROM notes WHERE id = '{id}'"),
    };
    db.execute_query(&sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// Autocommit statements and transactions, some of them rolled back.
fn burst(db: &mut Database, rng: &mut Rng) {
    match rng.below(10) {
        0..5 => write(db, rng),
        5 => {
            // A statement that fails halfway leaves nothing behind
            let existing = format!("k{}", rng.below(5));
            if exists(db, &existing) {
                let sql = format!(
                    "INSERT INTO notes VALUES ('fresh', 'x', '{{}}'), ('{existing}', 'y', '{{}}')"
                );
                assert!(db.execute_query(&sql).is_err());
                assert!(!exists(db, "fresh"));
            }
        }
        _ => {
            db.begin().unwrap();
            for _ in 0..=rng.below(4) {
                write(db, rng);
            }
            if rng.percent(70) {
                db.commit().unwrap();
            } else {
                db.rollback().unwrap();
            }
        }
    }
}

/// The ops `db` holds of `origin`, or `None` once it trimmed some of them away.
fn ops_of(db: &Database, origin: ReplicaId) -> Option<Vec<Op<Change>>> {
    let others: VersionVector = db.vector().iter().filter(|(o, _)| *o != origin).collect();
    match db.ops_since(&others, usize::MAX) {
        Pull::Ops { ops, .. } => Some(ops),
        Pull::Snapshot => None,
    }
}

/// `db` found it was restored: it takes a fresh ID, and cuts the ops of its old one that
/// `peer` disagrees with.
fn recover(db: &mut Database, peer: &Database) {
    RESTORES.fetch_add(1, Relaxed);
    let old = db.replica_id().unwrap();
    db.rebirth().unwrap();
    db.cut_fork(old, ops_of(peer, old).as_deref()).unwrap();
}

/// `db` holds a history of `origin` that forked from `peer`'s, and takes the peer's.
fn cut(db: &mut Database, peer: &Database, origin: ReplicaId) {
    FORKS.fetch_add(1, Relaxed);
    db.cut_fork(origin, ops_of(peer, origin).as_deref())
        .unwrap();
}

/// Copies `from`'s whole state into `into` a page at a time, while `from` may keep
/// writing, then adopts it as of before the first page.
fn snapshot(into: &mut Database, from: &mut Database, rng: &mut Rng) -> Result<(), SyncError> {
    SNAPSHOTS.fetch_add(1, Relaxed);
    let vector = from.vector();
    let mut after = None;
    loop {
        let page = from.snapshot_page(after.as_ref(), 1 + rng.index(4))?;
        into.merge_snapshot_page(&page)?;
        after = page.next;
        if after.is_none() {
            break;
        }
        if rng.percent(30) {
            burst(from, rng);
        }
    }
    into.adopt_snapshot(&vector)?;
    Ok(())
}

/// Moves everything `from` has that `into` doesn't, a page of ops at a time, or by a
/// snapshot when the ops are gone.
fn transfer(into: &mut Database, from: &mut Database, rng: &mut Rng) -> Result<(), SyncError> {
    loop {
        match from.ops_since(&into.vector(), 1 + rng.index(6)) {
            Pull::Snapshot => snapshot(into, from, rng)?,
            Pull::Ops { ops, complete } => {
                into.receive_ops(ops)?;
                if complete {
                    return Ok(());
                }
            }
        }
    }
}

/// `into` pulls from `from`, the way a real sync does: compare vectors both ways, mend
/// any restore or fork they show, then transfer. Returns whether `into` took anything.
fn pull(into: &mut Database, from: &mut Database, rng: &mut Rng) -> bool {
    let before = into.vector();
    for _ in 0..8 {
        let outcome = into
            .check_peer(&from.vector())
            .and_then(|()| match from.check_pull(&into.vector()) {
                // `from` was restored: it learns of it by pulling from `into`
                Err(SyncError::Log(LogError::Restored { .. })) => {
                    pull(from, into, rng);
                    Ok(())
                }
                other => other,
            })
            .and_then(|()| transfer(into, from, rng));
        match outcome {
            Ok(()) => return into.vector() != before,
            Err(SyncError::Log(LogError::Restored { .. })) => recover(into, from),
            Err(SyncError::Log(LogError::Forked { origin, .. })) => cut(into, from, origin),
            Err(error) => panic!("{error}"),
        }
    }
    panic!("still failing after eight repairs");
}

/// Two different databases of `nodes`.
fn pair(nodes: &mut [Node], a: usize, b: usize) -> (&mut Database, &mut Database) {
    assert_ne!(a, b);
    let (low, high) = (a.min(b), a.max(b));
    let (head, tail) = nodes.split_at_mut(high);
    let (low, high) = (&mut head[low].db, &mut tail[0].db);
    if a < b { (low, high) } else { (high, low) }
}

/// Trims `r`'s log by what the other replicas hold. A careful trim goes by every other
/// replica. A hasty one goes by some of them, or by none (the age cap), and so can drop
/// ops a replica that never held them needs, which then takes a snapshot.
fn trim(nodes: &mut [Node], r: usize, hasty: bool, rng: &mut Rng) {
    let mut peers: Vec<VersionVector> = (0..nodes.len())
        .filter(|&p| p != r && (!hasty || rng.percent(70)))
        .map(|p| nodes[p].db.vector())
        .collect();
    if peers.is_empty() {
        peers.push(nodes[r].db.vector());
    }
    nodes[r].db.trim_acked(&peers, rng.index(3)).unwrap();
}

struct SeedGuard(u64);

impl Drop for SeedGuard {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("failed with SEED={}", self.0);
        }
    }
}

fn run(seed: u64) {
    let _guard = SeedGuard(seed);
    let mut rng = Rng(seed);
    let count = 3 + rng.index(3);
    // A replica restored from a copy may write before anyone notices, and the ops it
    // wrote can only be written again from what the log still holds. So a hasty trim,
    // which can drop them everywhere, and restores don't mix: a seed has one or the other.
    let hasty = rng.percent(50);
    let mut nodes: Vec<Node> = (0..count)
        .map(|i| Node::new((i == 0 || rng.percent(40)).then(|| Dir::new(seed, i))))
        .collect();

    for _ in 0..250 {
        let r = rng.index(count);
        match rng.below(100) {
            0..40 => burst(&mut nodes[r].db, &mut rng),
            40..80 => {
                let other = rng.index(count);
                if other != r {
                    let (into, from) = pair(&mut nodes, r, other);
                    pull(into, from, &mut rng);
                }
            }
            80..86 => trim(&mut nodes, r, hasty, &mut rng),
            86..88 => nodes[r].reopen(),
            88..92 if !hasty => nodes[r].back_up(&mut rng),
            92.. if !hasty => {
                // The machine carries on writing before anyone has told it
                nodes[r].restore();
                burst(&mut nodes[r].db, &mut rng);
            }
            _ => {}
        }
    }

    for round in 0.. {
        assert!(round < 12, "still changing after 12 rounds");
        let mut moved = false;
        for a in 0..count {
            for b in (0..count).filter(|&b| b != a) {
                let (into, from) = pair(&mut nodes, a, b);
                moved |= pull(into, from, &mut rng);
            }
        }
        if !moved {
            break;
        }
    }

    let expected = rows(&mut nodes[0].db, "SELECT * FROM notes ORDER BY id");
    let vector = nodes[0].db.vector();
    for (i, node) in nodes.iter_mut().enumerate().skip(1) {
        assert_eq!(
            rows(&mut node.db, "SELECT * FROM notes ORDER BY id"),
            expected,
            "replica {i} differs from replica 0"
        );
        assert_eq!(
            node.db.vector(),
            vector,
            "replica {i} holds other ops than replica 0"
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
        .unwrap_or(24);
    // Each seed is its own history in its own directories, and most of the time goes to
    // the disk, so they run side by side
    let threads = std::thread::available_parallelism()
        .map_or(1, usize::from)
        .min(8);
    std::thread::scope(|scope| {
        for first in 0..threads as u64 {
            scope.spawn(move || (first..seeds).step_by(threads).for_each(run));
        }
    });
    eprintln!(
        "{} {} {}",
        SNAPSHOTS.load(Relaxed),
        RESTORES.load(Relaxed),
        FORKS.load(Relaxed)
    );
    // Enough seeds to make the claim: the histories did hit snapshots, restores and forks
    if seeds >= 20 {
        for (name, count) in [
            ("snapshots", &SNAPSHOTS),
            ("restores", &RESTORES),
            ("forks", &FORKS),
        ] {
            assert!(count.load(Relaxed) > 0, "no seed reached {name}");
        }
    }
}
