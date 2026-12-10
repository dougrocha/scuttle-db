//! LWW columns and `SET<TEXT>`: the rules for replicated tables, and how sets are typed.

use super::*;
use crate::core::types::DataType;

const IMAGES: &str = "CREATE TABLE images (hash TEXT PRIMARY KEY, name LWW TEXT NOT NULL, \
                      tags LWW SET<TEXT>, caption LWW TEXT, created_at LWW TIMESTAMP)";

/// The error text of `sql`, which must fail.
fn error_of(db: &mut Database, sql: &str) -> String {
    db.execute_query(sql).unwrap_err().to_string()
}

fn rejected(sql: &str, reason: &str) {
    let mut db = Database::in_memory();
    let error = error_of(&mut db, sql);
    assert!(error.contains(reason), "{sql}: {error}");
}

fn set(elements: &[&str]) -> Value {
    Value::TextSet(elements.iter().map(|e| e.to_string()).collect())
}

#[test]
fn test_a_replicated_table_is_created() {
    let mut db = Database::in_memory();
    db.execute_query(IMAGES).unwrap();
    db.execute_query("CREATE INDEX images_name ON images (name)")
        .unwrap();
    db.execute_query("CREATE TABLE tag_count (id INT PRIMARY KEY, n LWW INT)")
        .unwrap();
}

#[test]
fn test_a_replicated_table_needs_one_primary_key() {
    rejected(
        "CREATE TABLE t (id TEXT, name LWW TEXT)",
        "exactly one PRIMARY KEY",
    );
    rejected(
        "CREATE TABLE t (a INT PRIMARY KEY, b INT PRIMARY KEY, name LWW TEXT)",
        "exactly one PRIMARY KEY",
    );
}

#[test]
fn test_the_primary_key_of_a_replicated_table_is_a_plain_column() {
    rejected(
        "CREATE TABLE t (id LWW INT PRIMARY KEY, name LWW TEXT)",
        "can't be LWW",
    );
    rejected(
        "CREATE TABLE t (id FLOAT PRIMARY KEY, name LWW TEXT)",
        "can't be FLOAT",
    );
}

#[test]
fn test_every_other_column_of_a_replicated_table_is_lww() {
    rejected(
        "CREATE TABLE t (id INT PRIMARY KEY, name LWW TEXT, age INT)",
        "column age must be LWW",
    );
}

#[test]
fn test_a_replicated_table_has_no_unique_constraint() {
    rejected(
        "CREATE TABLE t (id INT PRIMARY KEY, name LWW TEXT UNIQUE)",
        "can't be UNIQUE",
    );
    rejected(
        "CREATE TABLE t (id INT PRIMARY KEY UNIQUE, name LWW TEXT)",
        "can't be UNIQUE",
    );
    // An ordinary table keeps its UNIQUE
    Database::in_memory()
        .execute_query("CREATE TABLE t (id INT PRIMARY KEY, name TEXT UNIQUE)")
        .unwrap();
}

#[test]
fn test_a_set_must_be_lww() {
    rejected(
        "CREATE TABLE t (id INT, tags SET<TEXT>)",
        "must be declared LWW",
    );
}

#[test]
fn test_a_set_can_not_be_null() {
    rejected(
        "CREATE TABLE t (id INT PRIMARY KEY, tags LWW SET<TEXT> NULL)",
        "can't be NULL",
    );
    rejected(
        "CREATE TABLE t (id INT PRIMARY KEY, tags LWW SET<TEXT> DEFAULT NULL)",
        "can't be NULL",
    );
}

#[test]
fn test_a_default_for_a_set_must_be_a_set() {
    rejected(
        "CREATE TABLE t (id INT PRIMARY KEY, tags LWW SET<TEXT> DEFAULT '{a')",
        "invalid DEFAULT",
    );
    rejected(
        "CREATE TABLE t (id INT PRIMARY KEY, tags LWW SET<TEXT> DEFAULT 1)",
        "invalid DEFAULT",
    );
}

#[test]
fn test_bytes_is_not_a_user_column() {
    use crate::{ColumnDef, core::types::DataType, db::table::schema::Schema};

    let mut db = Database::in_memory();
    let schema = Schema::new(vec![ColumnDef::new("data", DataType::Bytes)]);
    assert!(db.create_table("t", schema).is_err());
}

#[test]
fn test_indexes_on_replicated_tables() {
    let mut db = Database::in_memory();
    db.execute_query(IMAGES).unwrap();
    for sql in [
        "CREATE UNIQUE INDEX images_name_unique ON images (name)",
        "CREATE UNIQUE INDEX images_created ON images (created_at)",
    ] {
        assert!(error_of(&mut db, sql).contains("unique index"), "{sql}");
    }
    assert!(error_of(&mut db, "CREATE INDEX images_tags ON images (tags)").contains("set column"));

    db.execute_query("CREATE INDEX images_created ON images (created_at)")
        .unwrap();
    db.execute_query("CREATE UNIQUE INDEX images_hash ON images (hash)")
        .unwrap_err();
}

#[test]
fn test_a_set_gets_not_null_and_an_empty_default() {
    let mut db = Database::in_memory();
    db.execute_query(IMAGES).unwrap();
    let tags = &db.get_table("images").unwrap().schema.columns[2];
    assert!(tags.lww && !tags.is_nullable());
    assert_eq!(tags.default_value(), Some(&set(&[])));
    let caption = &db.get_table("images").unwrap().schema.columns[3];
    assert!(caption.is_nullable() && !caption.has_default());

    db.execute_query(
        "CREATE TABLE tagged (id INT PRIMARY KEY, tags LWW SET<TEXT> DEFAULT '{ b, a ,a}')",
    )
    .unwrap();
    let tags = &db.get_table("tagged").unwrap().schema.columns[1];
    assert_eq!(tags.default_value(), Some(&set(&["a", "b"])));
    assert!(!tags.is_nullable());
}

#[test]
fn test_lww_and_sets_survive_a_reopen() {
    let mut db = TestDb::new("lww-catalog");
    db.execute(IMAGES);
    db.execute(
        "CREATE TABLE tagged (id INT PRIMARY KEY, tags LWW SET<TEXT> DEFAULT '{\"a b\",\"\",c}')",
    );
    let columns = |db: &TestDb| {
        ["images", "tagged"].map(|name| db.db.get_table(name).unwrap().schema.columns.clone())
    };
    let before = columns(&db);
    assert!(before[0][2].lww && before[0][2].data_type == DataType::TextSet);

    db.reopen();
    let after = columns(&db);
    for (old, new) in before.iter().flatten().zip(after.iter().flatten()) {
        assert_eq!(new.name, old.name);
        assert_eq!(new.data_type, old.data_type, "{}", old.name);
        assert_eq!(new.lww, old.lww, "{}", old.name);
        assert_eq!(new.is_nullable(), old.is_nullable(), "{}", old.name);
        assert_eq!(new.default_value(), old.default_value(), "{}", old.name);
    }
    assert_eq!(after.concat().len(), before.concat().len());
}

#[test]
fn test_a_text_literal_is_read_as_a_set_beside_contains() {
    let mut db = TestDb::new("set-literal");
    assert_eq!(
        db.query("SELECT '{a,b}' CONTAINS 'a', '{a,b}' CONTAINS 'c', '{}' CONTAINS 'a' FROM users WHERE id = 1"),
        [[Value::Bool(true), Value::Bool(false), Value::Bool(false)]]
    );
    assert_eq!(
        db.query("SELECT '{\"x,y\", z}' CONTAINS 'x,y' FROM users WHERE id = 1"),
        [[Value::Bool(true)]]
    );
    assert_eq!(
        db.query("SELECT '{a}' CONTAINS name FROM users WHERE id = 1"),
        [[Value::Bool(false)]]
    );
    assert!(db.fails("SELECT '{a' CONTAINS 'a' FROM users"));
    assert!(db.fails("SELECT 'a' CONTAINS 'a' FROM users"));
    assert!(db.fails("SELECT '{a}' CONTAINS 1 FROM users"));
    assert!(db.fails("SELECT name CONTAINS 'a' FROM users"));
}

#[test]
fn test_contains_with_a_null_element_is_null() {
    let mut db = TestDb::new("set-null");
    db.execute("INSERT INTO users (id, name) VALUES (9, NULL)");
    assert_eq!(
        db.query("SELECT '{a}' CONTAINS dept FROM users WHERE id = 9"),
        [[Value::Null]]
    );
}

#[test]
fn test_sets_take_only_set_operators() {
    let mut db = Database::in_memory();
    db.execute_query(IMAGES).unwrap();
    let columns = |db: &mut Database, sql: &str| db.execute_query(sql).unwrap().columns.len();
    assert_eq!(
        columns(
            &mut db,
            "SELECT tags + 'a', tags - 'a', tags CONTAINS 'a' FROM images WHERE tags CONTAINS name"
        ),
        3
    );
    db.execute_query("UPDATE images SET tags = tags + 'a' WHERE tags CONTAINS 'b'")
        .unwrap();

    for sql in [
        "SELECT * FROM images WHERE tags = '{a}'",
        "SELECT * FROM images WHERE tags != tags",
        "SELECT * FROM images WHERE tags > '{a}'",
        "SELECT * FROM images WHERE tags IN ('{a}')",
        "SELECT tags + 1 FROM images",
        "SELECT tags + tags FROM images",
        "SELECT tags * 'a' FROM images",
        "SELECT 'a' + tags FROM images",
        "SELECT tags AND TRUE FROM images",
        "SELECT * FROM images ORDER BY tags",
        "SELECT COUNT(*) FROM images GROUP BY tags",
        "SELECT MIN(tags) FROM images",
        "SELECT * FROM images WHERE tags CONTAINS 1",
        "UPDATE images SET tags = '{a'",
        "UPDATE images SET tags = 'a,b'",
        "UPDATE images SET tags = 1",
    ] {
        db.execute_query(sql).unwrap_err();
    }
}
