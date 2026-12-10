//! Crash recovery: a child process commits transactions to an on-disk database and is
//! killed with SIGKILL while it keeps going. What the next open finds must be exactly a
//! prefix of the transactions the child committed, with nothing lost that it was told
//! had committed, and with the indexes and the op log agreeing with the tables.
//!
//! The test binary runs itself as the child: `child_workload` below does the writing when
//! the parent test starts it with `CRASH_DIR` set, and does nothing otherwise. The child
//! prints `ack <n>` after the commit of transaction `n` returns, so the parent can read a
//! random number of acks and then kill, with no timing involved.
//!
//! Each seed picks how many acks the parent reads before every kill. Rerun one with
//! `SEED=<n> cargo test --test crash`. A kill stops the process, not the machine, so
//! turning `synchronous` off or on only changes how fast the child goes, never what
//! survives; both are run.

use std::{
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
};

use scuttle_db::{Change, Database, Op, Pull, ReplicaId, Value, VersionVector};

const DIR_VAR: &str = "CRASH_DIR";
const SYNC_VAR: &str = "CRASH_SYNC";

/// Small enough that the transactions below spill dirty pages to the log before commit.
const CACHE_PAGES: usize = 16;

/// Rows a big transaction inserts. About 160 KB of table, plus two indexes.
const BIG_ROWS: u64 = 500;

/// Transactions the child commits at most. It's killed long before.
const LIMIT: u64 = 100_000;

const SCHEMA: [&str; 4] = [
    "CREATE TABLE ledger (id TEXT PRIMARY KEY, note LWW TEXT)",
    "CREATE TABLE extra (id TEXT PRIMARY KEY, tags LWW SET<TEXT>)",
    "CREATE TABLE big (id INT PRIMARY KEY, tx INT NOT NULL, payload TEXT)",
    "CREATE INDEX big_tx ON big (tx)",
];

/// What transaction `n` is, which tells what it must have left behind.
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    /// One autocommit insert into `ledger`.
    Autocommit,
    /// A ledger row and `BIG_ROWS` rows of `big`, rewritten in the same transaction.
    Big,
    /// A ledger row, `BIG_ROWS` rows of `big` and an `extra` row, all rolled back, then a
    /// ledger row on its own.
    RolledBack,
    /// A ledger row and three `extra` rows in one transaction.
    Replicated,
}

impl Kind {
    fn of(n: u64) -> Self {
        [
            Self::Autocommit,
            Self::Big,
            Self::RolledBack,
            Self::Replicated,
        ][(n % 4) as usize]
    }

    /// Ops of replicated rows a committed transaction of this kind logged.
    fn ops(self) -> u64 {
        if self == Self::Replicated { 4 } else { 1 }
    }
}

fn ledger_id(n: u64) -> String {
    format!("{n:06}")
}

fn run(db: &mut Database, sql: &str) {
    db.execute_query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn rows(db: &mut Database, sql: &str) -> Vec<Vec<Value>> {
    let rows = db
        .execute_query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .rows;
    rows.into_iter().map(|row| row.values).collect()
}

fn count(db: &mut Database, sql: &str) -> u64 {
    let rows = rows(db, sql);
    let [row] = &rows[..] else {
        panic!("{sql}: {rows:?}")
    };
    let [Value::Int64(n)] = row[..] else {
        panic!("{sql}: {rows:?}")
    };
    u64::try_from(n).unwrap()
}

/// `BIG_ROWS` rows for transaction `n`, a statement of a hundred at a time.
fn insert_big(db: &mut Database, n: u64) {
    let payload = "x".repeat(300);
    for start in (0..BIG_ROWS).step_by(100) {
        let values: Vec<String> = (start..start + 100)
            .map(|i| format!("({}, {n}, '{payload}')", n * 1000 + i))
            .collect();
        run(db, &format!("INSERT INTO big VALUES {}", values.join(", ")));
    }
}

/// Transaction `n`, as its kind says.
fn transaction(db: &mut Database, n: u64) {
    let id = ledger_id(n);
    let ledger = format!("INSERT INTO ledger VALUES ('{id}', 'transaction {n}')");
    match Kind::of(n) {
        Kind::Autocommit => run(db, &ledger),
        Kind::Big => {
            db.begin().unwrap();
            run(db, &ledger);
            insert_big(db, n);
            run(
                db,
                &format!("UPDATE big SET payload = 'done' WHERE tx = {n}"),
            );
            db.commit().unwrap();
        }
        Kind::RolledBack => {
            db.begin().unwrap();
            run(db, &ledger);
            insert_big(db, n);
            run(db, &format!("INSERT INTO extra VALUES ('{id}x', '{{a}}')"));
            db.rollback().unwrap();
            run(db, &ledger);
        }
        Kind::Replicated => {
            db.begin().unwrap();
            run(db, &ledger);
            run(
                db,
                &format!(
                    "INSERT INTO extra VALUES ('{id}a', '{{}}'), ('{id}b', '{{b}}'), ('{id}c', '{{}}')"
                ),
            );
            run(
                db,
                &format!("UPDATE extra SET tags = tags + 'u' WHERE id = '{id}a'"),
            );
            db.commit().unwrap();
        }
    }
}

/// The child: commits transaction after transaction until it's killed, acknowledging
/// each. Does nothing unless the crash test started it.
#[test]
#[ignore = "runs only as the child of the crash test"]
fn child_workload() {
    let Ok(dir) = std::env::var(DIR_VAR) else {
        return;
    };
    let mut db = Database::open_with_cache_pages(dir, CACHE_PAGES).unwrap();
    db.set_synchronous(std::env::var(SYNC_VAR).is_ok_and(|v| v == "1"));
    let done = count(&mut db, "SELECT COUNT(*) FROM ledger");
    for n in done + 1..=LIMIT {
        transaction(&mut db, n);
        println!("ack {n}");
    }
}

/// A database directory that is removed again.
struct Dir(PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The child process, killed and reaped if the test fails with it still running.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Runs the child on `dir`, reads acks until `read` of them came, kills it, and returns
/// the highest transaction acknowledged: all of them, including those that got through
/// between the last one read and the kill.
fn kill_child_after(dir: &Path, synchronous: bool, read: u64) -> u64 {
    let mut child = Running(
        Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "child_workload", "--nocapture"])
            .env(DIR_VAR, dir)
            .env(SYNC_VAR, if synchronous { "1" } else { "0" })
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stdout = child.0.stdout.take().unwrap();
    let mut acks = BufReader::new(stdout)
        .lines()
        .map(Result::unwrap)
        .filter_map(|line| line.strip_prefix("ack ")?.parse::<u64>().ok());

    let mut acked = 0;
    for _ in 0..read {
        acked = acks.next().expect("the child stopped by itself");
    }
    child.0.kill().unwrap();
    let status = child.0.wait().unwrap();
    assert!(!status.success(), "the child finished by itself");
    acks.last().unwrap_or(acked)
}

/// Every op `db` holds.
fn ops(db: &Database) -> Vec<Op<Change>> {
    match db.ops_since(&VersionVector::new(), usize::MAX) {
        Pull::Ops { ops, .. } => ops,
        Pull::Snapshot => panic!("nothing was trimmed"),
    }
}

/// Runs `sql` and checks it finds `expected` ids. A planner that finds the query selective
/// enough reads the index, which is checked too: it has to agree with the table.
fn finds(db: &mut Database, sql: &str, expected: &[Value], table_rows: u64) {
    let found: Vec<Value> = rows(db, sql).into_iter().flatten().collect();
    assert_eq!(found, expected, "{sql}");
    if expected.len() as u64 * 10 < table_rows {
        let plan = db.explain(sql).unwrap();
        assert!(plan.contains("IndexScan"), "{sql}\n{plan}");
    }
}

/// Checks what a reopened database holds after `acked` transactions were acknowledged,
/// and returns how many it holds.
fn verify(db: &mut Database, acked: u64) -> u64 {
    // A prefix of the transactions: the acknowledged ones, and at most one that had
    // committed when the kill came but not yet been acknowledged
    let committed = count(db, "SELECT COUNT(*) FROM ledger");
    assert!(
        (acked..=acked + 1).contains(&committed),
        "{acked} acknowledged, {committed} committed"
    );
    let ids: Vec<Value> = (1..=committed).map(|n| Value::Text(ledger_id(n))).collect();
    let all =
        |db: &mut Database, sql| -> Vec<Value> { rows(db, sql).into_iter().flatten().collect() };
    assert_eq!(all(db, "SELECT id FROM ledger ORDER BY id"), ids);
    for n in (1..=committed).step_by(7) {
        let (from, to) = (ledger_id(n), ledger_id(n + 3));
        let range =
            format!("SELECT id FROM ledger WHERE id >= '{from}' AND id < '{to}' ORDER BY id");
        finds(
            db,
            &range,
            &ids[n as usize - 1..(n as usize + 2).min(ids.len())],
            committed,
        );
    }
    for n in 1..=committed {
        let key = format!("SELECT id FROM ledger WHERE id = '{}'", ledger_id(n));
        finds(db, &key, &ids[n as usize - 1..n as usize], committed);
    }

    // Each transaction's rows are all there or none of them are, and the indexes find
    // the same rows the table holds
    let big: Vec<u64> = (1..=committed)
        .filter(|&n| Kind::of(n) == Kind::Big)
        .collect();
    let big_ids = |n: u64| (0..BIG_ROWS).map(move |i| Value::Int64((n * 1000 + i) as i64));
    let every: Vec<Value> = big.iter().flat_map(|&n| big_ids(n)).collect();
    let total = every.len() as u64;
    assert_eq!(all(db, "SELECT id FROM big ORDER BY id"), every);
    assert_eq!(
        count(db, "SELECT COUNT(*) FROM big WHERE payload != 'done'"),
        0
    );
    for &n in &big {
        let by_tx = format!("SELECT id FROM big WHERE tx = {n} ORDER BY id");
        finds(db, &by_tx, &big_ids(n).collect::<Vec<_>>(), total);
        let by_id = format!(
            "SELECT id FROM big WHERE id >= {} AND id < {} ORDER BY id",
            n * 1000 + 100,
            n * 1000 + 110
        );
        finds(
            db,
            &by_id,
            &big_ids(n).skip(100).take(10).collect::<Vec<_>>(),
            total,
        );
    }

    // The replicated rows and the op log tell the same story
    let replicated = (1..=committed).filter(|&n| Kind::of(n) == Kind::Replicated);
    assert_eq!(
        count(db, "SELECT COUNT(*) FROM extra"),
        replicated.count() as u64 * 3
    );
    let log = ops(db);
    let expected: u64 = (1..=committed).map(|n| Kind::of(n).ops()).sum();
    assert_eq!(log.len() as u64, expected);
    let me: ReplicaId = db.replica_id().unwrap();
    for (i, op) in log.iter().enumerate() {
        assert_eq!((op.origin, op.seq), (me, i as u64 + 1));
    }
    // One stamp per transaction, so the ops of one share it
    assert!(log.windows(2).all(|pair| pair[0].stamp <= pair[1].stamp));
    assert_eq!(db.vector().seq(me), expected);

    let mut copy = Database::in_memory();
    for sql in &SCHEMA[..2] {
        run(&mut copy, sql);
    }
    copy.receive_ops(log).unwrap();
    for table in ["ledger", "extra"] {
        let sql = format!("SELECT * FROM {table} ORDER BY id");
        assert_eq!(rows(&mut copy, &sql), rows(db, &sql), "{table}");
    }
    committed
}

fn run_seed(seed: u64) {
    let dir =
        Dir(std::env::temp_dir().join(format!("scuttle-crash-{}-{seed}", std::process::id())));
    let _ = std::fs::remove_dir_all(&dir.0);
    let mut db = Database::open(&dir.0).unwrap();
    for sql in SCHEMA {
        run(&mut db, sql);
    }
    db.close().unwrap();

    let mut state = seed;
    let mut next = move |n: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % n
    };

    let mut committed = 0;
    for round in 0..8 {
        let synchronous = round % 2 == 0;
        // Sometimes no ack at all: the kill lands while the child opens and recovers
        let read = if next(8) == 0 {
            0
        } else {
            1 + next(if synchronous { 6 } else { 20 })
        };
        let acked = kill_child_after(&dir.0, synchronous, read).max(committed);
        let mut db = Database::open_with_cache_pages(&dir.0, CACHE_PAGES)
            .unwrap_or_else(|e| panic!("seed {seed} round {round}: {e}"));
        committed = verify(&mut db, acked);

        // The log and the clock come back as they were, from the data files or the
        // write-ahead log alike
        let (vector, log) = (db.vector(), ops(&db));
        if round % 3 == 0 {
            db.close().unwrap();
        } else {
            drop(db);
        }
        let db = Database::open(&dir.0).unwrap();
        assert_eq!((db.vector(), ops(&db)), (vector, log), "seed {seed}");
    }

    // A recovered database takes writes again, and its clock goes on from where it was
    let mut db = Database::open(&dir.0).unwrap();
    let last = ops(&db).last().unwrap().stamp;
    run(&mut db, "INSERT INTO extra VALUES ('after', '{}')");
    assert!(ops(&db).last().unwrap().stamp > last);
}

#[test]
fn a_killed_process_leaves_a_prefix_of_its_transactions() {
    if let Some(seed) = std::env::var("SEED").ok().and_then(|s| s.parse().ok()) {
        run_seed(seed);
        return;
    }
    for seed in 0..2 {
        run_seed(seed);
    }
}
