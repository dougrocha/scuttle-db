//! Replicated tables: deletes as tombstones, the ops each commit logs, and two or more
//! databases syncing through the sync API.

use super::*;
use scuttle_sync::{Digest, Lww, Stamp};

use crate::{
    Change, LogError, Op, Pull, ReplicaId, SyncError, VersionVector,
    db::table::stamped::{CellDelta, CellValue, RowDelta},
};

const NOTES: &str = "CREATE TABLE notes (id TEXT PRIMARY KEY, body LWW TEXT, tags LWW SET<TEXT>)";

fn replica() -> Database {
    let mut db = Database::in_memory();
    db.execute_query(NOTES).unwrap();
    db
}

fn run(db: &mut Database, sql: &str) {
    db.execute_query(sql).unwrap();
}

fn rows(db: &mut Database, sql: &str) -> Vec<Vec<Value>> {
    let rows = db.execute_query(sql).unwrap().rows;
    rows.into_iter().map(|row| row.values).collect()
}

fn notes(db: &mut Database) -> Vec<Vec<Value>> {
    rows(db, "SELECT * FROM notes ORDER BY id")
}

fn set(elements: &[&str]) -> Value {
    Value::TextSet(elements.iter().map(|e| e.to_string()).collect())
}

/// Every op `db` holds.
fn ops(db: &Database) -> Vec<Op<Change>> {
    match db.ops_since(&VersionVector::new(), usize::MAX) {
        Pull::Ops { ops, .. } => ops,
        Pull::Snapshot => panic!("the log was trimmed"),
    }
}

/// Pulls into `into` what `from` has, two ops at a time, or by a snapshot when `from`
/// no longer has the ops.
fn pull(from: &mut Database, into: &mut Database) {
    loop {
        into.check_peer(&from.vector()).unwrap();
        from.check_pull(&into.vector()).unwrap();
        match from.ops_since(&into.vector(), 2) {
            Pull::Ops { ops, complete } => {
                into.receive_ops(ops).unwrap();
                if complete {
                    return;
                }
            }
            Pull::Snapshot => snapshot(from, into),
        }
    }
}

/// Copies `from`'s whole state into `into`, a row a page.
fn snapshot(from: &mut Database, into: &mut Database) {
    let vector = from.vector();
    let mut after = None;
    loop {
        let page = from.snapshot_page(after.as_ref(), 1).unwrap();
        into.merge_snapshot_page(&page).unwrap();
        after = page.next;
        if after.is_none() {
            break;
        }
    }
    into.adopt_snapshot(&vector).unwrap();
}

#[test]
fn test_a_deleted_row_is_gone_from_every_read() {
    let mut db = replica();
    run(
        &mut db,
        "INSERT INTO notes VALUES ('a', 'one', '{x}'), ('b', 'two', '{}')",
    );
    run(&mut db, "DELETE FROM notes WHERE id = 'a'");

    assert_eq!(notes(&mut db), [vec![text("b"), text("two"), set(&[])]]);
    assert_eq!(
        rows(&mut db, "SELECT COUNT(*) FROM notes"),
        [[Value::Int64(1)]]
    );
    assert!(rows(&mut db, "SELECT * FROM notes WHERE id = 'a'").is_empty());
    let response = db
        .execute_query("UPDATE notes SET body = 'new' WHERE id = 'a'")
        .unwrap();
    assert_eq!(response.rows_affected, Some(0));
    let response = db
        .execute_query("DELETE FROM notes WHERE id = 'a'")
        .unwrap();
    assert_eq!(response.rows_affected, Some(0));
}

#[test]
fn test_inserting_a_deleted_key_again_starts_a_fresh_row() {
    let mut db = replica();
    run(&mut db, "INSERT INTO notes VALUES ('a', 'one', '{x,y}')");
    run(&mut db, "DELETE FROM notes WHERE id = 'a'");
    run(&mut db, "INSERT INTO notes (id, body) VALUES ('a', 'two')");
    assert_eq!(notes(&mut db), [vec![text("a"), text("two"), set(&[])]]);

    // A key that is present is still taken
    assert!(
        db.execute_query("INSERT INTO notes VALUES ('a', 'three', '{}')")
            .is_err()
    );
}

#[test]
fn test_the_key_of_a_replicated_table_cant_be_updated() {
    let mut db = replica();
    run(&mut db, "INSERT INTO notes VALUES ('a', 'one', '{}')");
    let error = error_message(&mut db, "UPDATE notes SET id = 'b'");
    assert!(error.contains("can't be updated"), "{error}");
}

#[test]
fn test_each_commit_logs_one_op_per_row_under_one_stamp() {
    let mut db = replica();
    run(&mut db, "INSERT INTO notes VALUES ('a', 'one', '{}')");
    assert_eq!(ops(&db).len(), 1);

    run(&mut db, "BEGIN");
    run(
        &mut db,
        "INSERT INTO notes VALUES ('b', 'two', '{}'), ('c', 'three', '{}')",
    );
    run(&mut db, "UPDATE notes SET body = 'uno' WHERE id = 'a'");
    run(&mut db, "UPDATE notes SET body = 'dos' WHERE id = 'b'");
    run(&mut db, "COMMIT");
    let all = ops(&db);
    assert_eq!(all.len(), 4);
    assert_eq!(
        all.iter().map(|op| op.seq).collect::<Vec<_>>(),
        [1, 2, 3, 4]
    );
    assert!(all[1..].iter().all(|op| op.stamp == all[1].stamp));
    assert!(all[1].stamp > all[0].stamp);
    let keys: Vec<Value> = all[1..]
        .iter()
        .map(|op| op.body.decode().unwrap().key)
        .collect();
    assert_eq!(keys, [text("a"), text("b"), text("c")]);

    run(&mut db, "BEGIN");
    run(&mut db, "INSERT INTO notes VALUES ('d', 'four', '{}')");
    run(&mut db, "ROLLBACK");
    assert_eq!(ops(&db).len(), 4);

    // A failed statement logs nothing either
    assert!(
        db.execute_query("INSERT INTO notes VALUES ('e', 'five', '{}'), ('a', 'dup', '{}')")
            .is_err()
    );
    assert_eq!(ops(&db).len(), 4);
}

#[test]
fn test_an_op_holds_only_what_its_statement_wrote() {
    let mut db = replica();
    run(&mut db, "INSERT INTO notes VALUES ('a', 'one', '{x}')");
    run(&mut db, "UPDATE notes SET tags = tags + 'y'");

    let delta = ops(&db)[1].body.decode().unwrap();
    assert_eq!(delta.present, None);
    let [(column, CellDelta::Set(elements))] = &delta.cells[..] else {
        panic!("expected one set cell: {delta:?}");
    };
    assert_eq!(column, "tags");
    assert_eq!(elements.len(), 1);
    assert_eq!(elements[0].0, "y");
    assert!(*elements[0].1.value());

    // Writing what is already there writes nothing
    run(&mut db, "UPDATE notes SET body = 'one', tags = tags + 'x'");
    assert_eq!(ops(&db).len(), 2);
}

#[test]
fn test_the_log_and_clock_survive_reopening() {
    let mut db = TestDb::new("replication-reopen");
    db.execute(NOTES);
    db.execute("INSERT INTO notes VALUES ('a', 'one', '{}')");
    db.execute("BEGIN");
    db.execute("INSERT INTO notes VALUES ('b', 'two', '{}')");
    let me = db.db.replica_id().unwrap();
    let vector = db.db.vector();
    let last = ops(&db.db).last().unwrap().stamp;

    // The uncommitted insert goes with the crash, its op too
    db.reopen();
    assert_eq!(db.db.replica_id(), Some(me));
    assert_eq!(db.db.vector(), vector);
    assert_eq!(db.query("SELECT id FROM notes"), [[text("a")]]);

    db.execute("UPDATE notes SET body = 'uno'");
    let all = ops(&db.db);
    assert_eq!(all.len(), 2);
    assert!(all[1].stamp > last);
    assert_eq!(all[1].prev, all[0].hash());

    db.reopen();
    assert_eq!(ops(&db.db), all);
}

#[test]
fn test_two_replicas_converge() {
    let (mut a, mut b) = (replica(), replica());
    run(
        &mut a,
        "INSERT INTO notes VALUES ('1', 'from a', '{x}'), ('2', 'two', '{}')",
    );
    run(&mut b, "INSERT INTO notes VALUES ('3', 'from b', '{y}')");
    pull(&mut a, &mut b);
    pull(&mut b, &mut a);
    assert_eq!(notes(&mut a), notes(&mut b));
    assert_eq!(notes(&mut a).len(), 3);

    // Concurrent edits of one row merge register by register, and a write made after
    // seeing another wins over it
    run(
        &mut a,
        "UPDATE notes SET body = 'a loses', tags = tags + 'p' WHERE id = '1'",
    );
    run(
        &mut b,
        "UPDATE notes SET tags = tags - 'x' + 'q' WHERE id = '1'",
    );
    pull(&mut a, &mut b);
    run(&mut b, "UPDATE notes SET body = 'b wins' WHERE id = '1'");
    run(&mut b, "DELETE FROM notes WHERE id = '2'");
    pull(&mut b, &mut a);
    assert_eq!(notes(&mut a), notes(&mut b));
    assert_eq!(
        notes(&mut a),
        [
            vec![text("1"), text("b wins"), set(&["p", "q"])],
            vec![text("3"), text("from b"), set(&["y"])],
        ]
    );

    // Syncing again changes nothing
    let applied = b.receive_ops(ops(&a)).unwrap();
    assert_eq!(applied.new, 0);
    assert!(applied.changed.is_empty());
}

#[test]
fn test_replicas_converge_whatever_order_ops_arrive_in() {
    let mut writers = [replica(), replica(), replica()];
    for (n, db) in writers.iter_mut().enumerate() {
        run(
            db,
            &format!("INSERT INTO notes VALUES ('k', 'by {n}', '{{t{n}}}')"),
        );
        run(
            db,
            &format!("UPDATE notes SET tags = tags + 'all', body = 'again {n}'"),
        );
        if n == 1 {
            run(db, "DELETE FROM notes WHERE id = 'k'");
        }
        run(
            db,
            &format!("INSERT INTO notes VALUES ('only {n}', '', '{{}}')"),
        );
    }

    let runs: Vec<Vec<Op<Change>>> = writers.iter().map(ops).collect();
    let mut results = Vec::new();
    for order in [[0, 1, 2], [2, 1, 0], [1, 0, 2], [2, 0, 1]] {
        let mut db = replica();
        for origin in order {
            db.receive_ops(runs[origin].clone()).unwrap();
        }
        // An op held already changes nothing
        assert_eq!(db.receive_ops(runs[order[0]].clone()).unwrap().new, 0);
        results.push(notes(&mut db));
    }
    for writer in &mut writers {
        for run in &runs {
            writer.receive_ops(run.clone()).unwrap();
        }
        results.push(notes(writer));
    }
    assert!(
        results.iter().all(|result| *result == results[0]),
        "{results:#?}"
    );
}

#[test]
fn test_a_value_can_arrive_before_its_row() {
    let (mut a, mut b, mut c) = (replica(), replica(), replica());
    run(&mut a, "INSERT INTO notes VALUES ('k', 'by a', '{}')");
    pull(&mut a, &mut b);
    run(&mut b, "UPDATE notes SET body = 'by b'");

    // `c` gets b's update, but not yet a's insert
    let b_id = b.replica_id().unwrap();
    let from_b: Vec<_> = ops(&b).into_iter().filter(|op| op.origin == b_id).collect();
    c.receive_ops(from_b).unwrap();
    assert!(notes(&mut c).is_empty());

    pull(&mut a, &mut c);
    assert_eq!(notes(&mut c), [vec![text("k"), text("by b"), set(&[])]]);
}

#[test]
fn test_a_write_after_receiving_a_value_is_stamped_after_it() {
    let mut db = replica();
    let origin = ReplicaId::random();
    let now = stamp_now();
    let ahead = Stamp::new(now.wall_ms() + 60 * 60 * 1000, 7, origin);
    let delta = RowDelta {
        table: "notes".to_string(),
        key: text("k"),
        present: Some(Lww::new(true, ahead)),
        cells: vec![(
            "body".to_string(),
            CellDelta::Scalar(Lww::new(CellValue(text("from the future")), ahead)),
        )],
    };
    let op = Op {
        origin,
        seq: 1,
        stamp: ahead,
        prev: Digest::ZERO,
        body: Change::encode(&delta),
    };
    db.receive_ops(vec![op]).unwrap();

    run(&mut db, "UPDATE notes SET body = 'mine'");
    assert_eq!(notes(&mut db), [vec![text("k"), text("mine"), set(&[])]]);
    let me = db.replica_id().unwrap();
    let mine = ops(&db).into_iter().find(|op| op.origin == me).unwrap();
    assert!(mine.stamp > ahead);
}

/// A stamp of the clock as it is now.
fn stamp_now() -> Stamp {
    let mut db = replica();
    run(&mut db, "INSERT INTO notes VALUES ('now', '', '{}')");
    ops(&db)[0].stamp
}

#[test]
fn test_bad_ops_are_refused_whole() {
    let (mut a, mut b) = (replica(), replica());
    run(&mut a, "INSERT INTO notes VALUES ('1', 'one', '{}')");
    run(&mut a, "INSERT INTO notes VALUES ('2', 'two', '{}')");
    run(&mut a, "INSERT INTO notes VALUES ('3', 'three', '{}')");
    let all = ops(&a);

    let refused = |b: &mut Database, ops: Vec<Op<Change>>| {
        let vector = b.vector();
        let error = b.receive_ops(ops).unwrap_err();
        assert_eq!(b.vector(), vector);
        error
    };

    // A gap: op 1 is missing
    let error = refused(&mut b, all[1..].to_vec());
    assert!(
        matches!(error, SyncError::Log(LogError::Gap { .. })),
        "{error}"
    );

    // The first op is fine, the third doesn't follow it
    let error = refused(&mut b, vec![all[0].clone(), all[2].clone()]);
    assert!(
        matches!(error, SyncError::Log(LogError::Gap { .. })),
        "{error}"
    );
    assert!(notes(&mut b).is_empty());

    // A value stamped other than its op
    let mut forged = all[0].clone();
    forged.stamp = all[1].stamp;
    let error = refused(&mut b, vec![forged]);
    assert!(matches!(error, SyncError::InvalidChange(_)), "{error}");

    // Another op under a seq held already
    b.receive_ops(all[..1].to_vec()).unwrap();
    let mut other = all[1].clone();
    other.seq = 1;
    other.prev = all[0].prev;
    let error = refused(&mut b, vec![other]);
    assert!(
        matches!(error, SyncError::Log(LogError::Conflict { .. })),
        "{error}"
    );

    // A table this replica doesn't have
    let mut c = Database::in_memory();
    c.execute_query("CREATE TABLE other (id TEXT PRIMARY KEY, body LWW TEXT)")
        .unwrap();
    let error = c.receive_ops(all.clone()).unwrap_err();
    assert!(matches!(error, SyncError::SchemaMismatch(_)), "{error}");
    assert_eq!(c.vector(), VersionVector::new());

    b.receive_ops(all[1..].to_vec()).unwrap();
    assert_eq!(notes(&mut a), notes(&mut b));
}

#[test]
fn test_a_restored_replica_is_caught_and_recovers() {
    let mut a = TestDb::new("replication-restored");
    a.execute(NOTES);
    a.execute("INSERT INTO notes VALUES ('1', 'one', '{}')");
    let backup = a.dir.with_extension("backup");
    let _ = std::fs::remove_dir_all(&backup);
    a.db.checkpoint().unwrap();
    copy_dir(&a.dir, &backup);

    a.execute("INSERT INTO notes VALUES ('2', 'two', '{}')");
    let mut peer = replica();
    pull(&mut a.db, &mut peer);
    let old_id = a.db.replica_id().unwrap();

    // The machine is restored from the backup, and writes before it syncs again
    a.db = Database::in_memory();
    std::fs::remove_dir_all(&a.dir).unwrap();
    std::fs::rename(&backup, &a.dir).unwrap();
    a.reopen();
    a.execute("UPDATE notes SET body = 'after the restore' WHERE id = '1'");

    let error = a.db.check_peer(&peer.vector()).unwrap_err();
    assert!(
        matches!(error, SyncError::Log(LogError::Restored { .. })),
        "{error}"
    );
    assert!(a.fails("UPDATE notes SET body = 'refused'"));
    a.reopen();
    assert!(a.fails("UPDATE notes SET body = 'still refused'"));

    let new_id = a.db.rebirth().unwrap();
    assert_ne!(new_id, old_id);
    let theirs: Vec<_> = ops(&peer)
        .into_iter()
        .filter(|op| op.origin == old_id)
        .collect();
    assert_eq!(a.db.cut_fork(old_id, Some(&theirs)).unwrap(), 1);
    pull(&mut peer, &mut a.db);
    pull(&mut a.db, &mut peer);

    let expected = [
        vec![text("1"), text("after the restore"), set(&[])],
        vec![text("2"), text("two"), set(&[])],
    ];
    assert_eq!(notes(&mut a.db), expected);
    assert_eq!(notes(&mut peer), expected);
    assert!(ops(&a.db).iter().any(|op| op.origin == new_id));
    a.execute("UPDATE notes SET body = 'writes again' WHERE id = '2'");
}

fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let path = entry.unwrap().path();
        std::fs::copy(&path, to.join(path.file_name().unwrap())).unwrap();
    }
}

#[test]
fn test_a_peer_behind_the_trimmed_log_gets_a_snapshot() {
    let (mut a, mut b, mut c) = (replica(), replica(), replica());
    run(
        &mut a,
        "INSERT INTO notes VALUES ('1', 'one', '{x}'), ('2', 'two', '{}')",
    );
    run(&mut a, "INSERT INTO notes VALUES ('3', 'three', '{}')");
    run(&mut a, "DELETE FROM notes WHERE id = '2'");
    run(&mut b, "INSERT INTO notes VALUES ('4', 'from b', '{}')");
    pull(&mut b, &mut a);
    pull(&mut a, &mut b);

    a.trim_acked(&[b.vector()], 0).unwrap();
    assert!(matches!(
        a.ops_since(&VersionVector::new(), 10),
        Pull::Snapshot
    ));

    // The snapshot holds the deleted row too
    assert_eq!(a.snapshot_page(None, 10).unwrap().rows.len(), 4);
    pull(&mut a, &mut c);
    assert_eq!(notes(&mut c), notes(&mut a));
    assert_eq!(c.vector(), a.vector());

    let b_id = b.replica_id().unwrap();
    run(&mut b, "UPDATE notes SET body = 'later' WHERE id = '4'");
    pull(&mut b, &mut c);
    pull(&mut c, &mut a);
    assert_eq!(notes(&mut c), notes(&mut b));
    assert_eq!(notes(&mut a), notes(&mut b));
    assert_eq!(c.vector().seq(b_id), 2);
}

#[test]
fn test_trimming_keeps_the_newest_ops_and_survives_reopening() {
    let mut a = TestDb::new("replication-trim");
    a.execute(NOTES);
    for n in 1..=5 {
        a.execute(&format!("INSERT INTO notes VALUES ('{n}', '', '{{}}')"));
    }
    let mut b = replica();
    pull(&mut a.db, &mut b);
    let mut halfway = Database::in_memory();
    halfway.execute_query(NOTES).unwrap();
    halfway.receive_ops(ops(&a.db)[..3].to_vec()).unwrap();

    // Only peers that hold an op count, and the newest two stay anyway
    a.db.trim_acked(&[b.vector()], 2).unwrap();
    a.reopen();
    assert!(matches!(
        a.db.ops_since(&VersionVector::new(), 10),
        Pull::Snapshot
    ));
    let Pull::Ops { ops: rest, .. } = a.db.ops_since(&halfway.vector(), 10) else {
        panic!("ops 4 and 5 are kept");
    };
    assert_eq!(rest.iter().map(|op| op.seq).collect::<Vec<_>>(), [4, 5]);
    halfway.receive_ops(rest).unwrap();
    assert_eq!(notes(&mut halfway), notes(&mut a.db));

    // A peer that holds nothing keeps the log whole
    a.execute("INSERT INTO notes VALUES ('6', '', '{}')");
    a.db.trim_acked(&[b.vector(), VersionVector::new()], 0)
        .unwrap();
    assert!(matches!(
        a.db.ops_since(&halfway.vector(), 10),
        Pull::Ops { .. }
    ));
}

#[test]
fn test_sync_calls_refuse_an_open_transaction() {
    let (mut a, mut b) = (replica(), replica());
    run(&mut a, "INSERT INTO notes VALUES ('1', 'one', '{}')");
    run(&mut b, "BEGIN");
    assert!(b.receive_ops(ops(&a)).is_err());
    run(&mut b, "ROLLBACK");
    b.receive_ops(ops(&a)).unwrap();
}

#[test]
fn test_a_database_without_replicated_tables_has_no_replica() {
    let mut db = Database::in_memory();
    db.execute_query("CREATE TABLE plain (id INT PRIMARY KEY)")
        .unwrap();
    assert_eq!(db.replica_id(), None);
    assert!(db.receive_ops(Vec::new()).is_ok());

    db.execute_query("BEGIN").unwrap();
    db.execute_query(NOTES).unwrap();
    db.execute_query("ROLLBACK").unwrap();
    assert_eq!(db.replica_id(), None);

    db.execute_query(NOTES).unwrap();
    let id: ReplicaId = db.replica_id().unwrap();
    assert_eq!(db.vector(), VersionVector::new());
    assert_ne!(Some(id), replica().replica_id());
}
