//! BEGIN, COMMIT and ROLLBACK, and the transaction every other statement runs in. Each
//! test runs on an in-memory database and on one in a directory.

use super::*;

/// Runs `test` on a fresh in-memory database, then on a fresh one on disk, each holding
/// an empty table `t (id INT PRIMARY KEY, note TEXT)`.
fn on_both(name: &str, test: impl Fn(&mut Database)) {
    let dir = std::env::temp_dir().join(format!("scuttle-txn-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    for mut db in [Database::in_memory(), Database::open(&dir).unwrap()] {
        db.execute_query("CREATE TABLE t (id INT PRIMARY KEY, note TEXT)")
            .unwrap();
        test(&mut db);
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

fn ids(db: &mut Database, sql: &str) -> Vec<i64> {
    let rows = db.execute_query(sql).unwrap().rows;
    rows.iter()
        .map(|row| match row.values[0] {
            Value::Int64(id) => id,
            ref other => panic!("not an id: {other:?}"),
        })
        .collect()
}

fn all(db: &mut Database) -> Vec<i64> {
    ids(db, "SELECT id FROM t ORDER BY id")
}

fn run(db: &mut Database, sql: &str) {
    db.execute_query(sql).unwrap();
}

#[test]
fn test_rollback_undoes_and_commit_keeps() {
    on_both("rollback-commit", |db| {
        run(db, "BEGIN");
        assert!(db.in_transaction());
        run(db, "INSERT INTO t VALUES (1, 'a'), (2, 'b')");
        // A transaction reads its own writes, through the index too
        assert_eq!(all(db), [1, 2]);
        assert_eq!(ids(db, "SELECT id FROM t WHERE id = 2"), [2]);
        run(db, "ROLLBACK");
        assert!(!db.in_transaction());
        assert!(all(db).is_empty());
        assert!(ids(db, "SELECT id FROM t WHERE id = 2").is_empty());

        run(db, "BEGIN TRANSACTION");
        run(db, "INSERT INTO t VALUES (1, 'a')");
        run(db, "UPDATE t SET note = 'z' WHERE id = 1");
        run(db, "INSERT INTO t VALUES (2, 'b')");
        run(db, "DELETE FROM t WHERE id = 2");
        run(db, "COMMIT");
        assert_eq!(all(db), [1]);

        run(db, "BEGIN");
        run(db, "DELETE FROM t");
        run(db, "ROLLBACK");
        assert_eq!(ids(db, "SELECT id FROM t WHERE note = 'z'"), [1]);
    });
}

#[test]
fn test_a_statement_that_fails_partway_in_autocommit_changes_nothing() {
    on_both("autocommit-atomic", |db| {
        run(db, "INSERT INTO t VALUES (1, 'a')");
        // The third row doesn't fit in a page, so the statement fails after writing two
        let long = "x".repeat(9000);
        let insert = format!("INSERT INTO t VALUES (2, 'b'), (3, 'c'), (4, '{long}')");
        assert!(db.execute_query(&insert).is_err());
        assert_eq!(all(db), [1]);
        assert_eq!(ids(db, "SELECT id FROM t WHERE id = 2"), Vec::<i64>::new());

        let update = format!("UPDATE t SET note = '{long}'");
        run(db, "INSERT INTO t VALUES (2, 'b')");
        assert!(db.execute_query(&update).is_err());
        assert!(ids(db, "SELECT id FROM t WHERE note = 'x'").is_empty());
        assert_eq!(all(db), [1, 2]);
        run(db, "INSERT INTO t VALUES (3, 'c')");
        assert_eq!(all(db), [1, 2, 3]);
    });
}

#[test]
fn test_an_error_before_any_write_leaves_the_transaction_usable() {
    on_both("error-keeps-txn", |db| {
        run(db, "BEGIN");
        run(db, "INSERT INTO t VALUES (1, 'a')");
        assert!(db.execute_query("INSERT INTO t VALUES (1, 'dup')").is_err());
        assert!(db.execute_query("SELECT nope FROM t").is_err());
        assert!(db.execute_query("SELEKT").is_err());
        run(db, "INSERT INTO t VALUES (2, 'b')");
        run(db, "COMMIT");
        assert_eq!(all(db), [1, 2]);
    });
}

#[test]
fn test_an_error_after_a_write_fails_the_transaction() {
    on_both("error-fails-txn", |db| {
        run(db, "INSERT INTO t VALUES (1, 'a')");
        run(db, "BEGIN");
        run(db, "INSERT INTO t VALUES (2, 'b')");
        let long = "x".repeat(9000);
        assert!(
            db.execute_query(&format!("INSERT INTO t VALUES (3, 'c'), (4, '{long}')"))
                .is_err()
        );

        let refused = db.execute_query("SELECT id FROM t").unwrap_err();
        assert!(refused.to_string().contains("until ROLLBACK"), "{refused}");
        assert!(db.in_transaction());

        let commit = db.execute_query("COMMIT").unwrap_err();
        assert!(commit.to_string().contains("rolled it back"), "{commit}");
        assert!(!db.in_transaction());
        assert_eq!(all(db), [1]);

        // ROLLBACK ends a failed transaction quietly
        run(db, "BEGIN");
        run(db, "INSERT INTO t VALUES (2, 'b')");
        assert!(
            db.execute_query(&format!("UPDATE t SET note = '{long}'"))
                .is_err()
        );
        run(db, "ROLLBACK");
        assert_eq!(all(db), [1]);
    });
}

#[test]
fn test_transaction_control_out_of_place_is_an_error() {
    on_both("control-errors", |db| {
        assert!(db.execute_query("COMMIT").is_err());
        assert!(db.execute_query("ROLLBACK").is_err());
        run(db, "BEGIN");
        assert!(db.execute_query("BEGIN").is_err());
        assert!(db.in_transaction());
        run(db, "COMMIT");
        assert!(db.commit().is_err());
        assert!(db.rollback().is_err());
    });
}

#[test]
fn test_ddl_rolls_back_with_the_transaction() {
    on_both("ddl-rollback", |db| {
        run(db, "INSERT INTO t VALUES (1, 'a')");
        let tables = |db: &mut Database| db.table_names().len();
        let before = tables(db);

        run(db, "BEGIN");
        run(db, "CREATE TABLE u (id INT PRIMARY KEY, tag TEXT UNIQUE)");
        run(db, "INSERT INTO u VALUES (1, 'x')");
        run(db, "CREATE INDEX t_note ON t (note)");
        run(db, "DROP TABLE t");
        assert!(db.execute_query("SELECT * FROM t").is_err());
        run(db, "ROLLBACK");

        assert_eq!(tables(db), before);
        assert!(db.execute_query("SELECT * FROM u").is_err());
        assert_eq!(all(db), [1]);
        assert!(db.get_table("t").unwrap().indexes.len() == 1);
        // The names are free again
        run(db, "CREATE TABLE u (id INT)");
        run(db, "CREATE INDEX t_note ON t (note)");
    });
}

#[test]
fn test_a_name_dropped_in_a_transaction_is_taken_until_commit() {
    on_both("drop-then-create", |db| {
        run(db, "INSERT INTO t VALUES (1, 'a')");
        run(db, "BEGIN");
        run(db, "DROP TABLE t");
        let error = db
            .execute_query("CREATE TABLE t (id INT PRIMARY KEY)")
            .unwrap_err();
        assert!(error.to_string().contains("COMMIT first"), "{error}");
        run(db, "COMMIT");

        run(db, "CREATE TABLE t (id INT PRIMARY KEY)");
        assert!(all(db).is_empty());
    });
}

#[test]
fn test_ddl_files_appear_and_go_with_the_commit() {
    let mut db = TestDb::new("ddl-files");
    let file = |db: &TestDb, name: &str| db.dir.join(name).exists();

    db.execute("BEGIN");
    db.execute("CREATE TABLE item (id INT PRIMARY KEY)");
    db.execute("INSERT INTO item VALUES (1)");
    db.execute("COMMIT");
    db.db.checkpoint().unwrap();
    assert!(file(&db, "item.table") && file(&db, "item_pkey.index"));

    db.execute("BEGIN");
    db.execute("DROP TABLE item");
    db.execute("ROLLBACK");
    assert!(file(&db, "item.table"));
    assert_eq!(db.query("SELECT id FROM item"), [[Value::Int64(1)]]);

    db.execute("BEGIN");
    db.execute("DROP TABLE item");
    assert!(file(&db, "item.table"));
    db.execute("COMMIT");
    assert!(!file(&db, "item.table") && !file(&db, "item_pkey.index"));

    db.reopen();
    assert!(db.fails("SELECT * FROM item"));
}

#[test]
fn test_an_uncommitted_transaction_is_gone_after_a_crash() {
    let mut db = TestDb::new("txn-crash");
    db.execute("INSERT INTO users VALUES (5, 'Eve', 'ops', 50)");
    db.execute("BEGIN");
    db.execute("INSERT INTO users VALUES (6, 'Fay', 'ops', 60)");
    db.execute("CREATE TABLE later (id INT)");

    // Dropping the database without a commit is a crash: nothing was written for it
    db.reopen();
    assert_eq!(db.query("SELECT count(*) FROM users"), [[Value::Int64(5)]]);
    assert!(db.fails("SELECT * FROM later"));
}

#[test]
fn test_close_rolls_back_and_checkpoints() {
    let mut db = TestDb::new("close");
    db.execute("BEGIN");
    db.execute("INSERT INTO users VALUES (5, 'Eve', 'ops', 50)");
    let closed = std::mem::replace(&mut db.db, Database::in_memory());
    closed.close().unwrap();
    assert_eq!(std::fs::metadata(db.dir.join("wal")).unwrap().len(), 32);

    db.reopen();
    assert_eq!(db.query("SELECT count(*) FROM users"), [[Value::Int64(4)]]);
    db.execute("BEGIN");
    assert!(db.db.checkpoint().is_err());
}
