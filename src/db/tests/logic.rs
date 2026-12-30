use super::*;

type Truth = Option<bool>;

const T: Truth = Some(true);
const F: Truth = Some(false);
const N: Truth = None;
const TABLE: [(Truth, Truth, Truth, Truth); 9] = [
    (T, T, T, T),
    (T, F, F, T),
    (T, N, N, T),
    (F, T, F, T),
    (F, F, F, F),
    (F, N, F, N),
    (N, T, N, T),
    (N, F, F, N),
    (N, N, N, N),
];
const AROUND: [(&str, [Truth; 3]); 9] = [
    ("", [T, F, N]),
    (" = false", [F, T, N]),
    (" != true", [F, T, N]),
    (" IS NULL", [F, F, T]),
    (" IS NOT NULL", [T, T, F]),
    (" IS TRUE", [T, F, F]),
    (" IS NOT TRUE", [F, T, T]),
    (" IS FALSE", [F, T, F]),
    (" IS NOT FALSE", [T, F, T]),
];

fn around(outcomes: [Truth; 3], inner: Truth) -> Truth {
    outcomes[match inner {
        Some(true) => 0,
        Some(false) => 1,
        None => 2,
    }]
}

fn literal(truth: Truth) -> &'static str {
    match truth {
        Some(true) => "true",
        Some(false) => "false",
        None => "NULL",
    }
}

fn value(truth: Truth) -> Value {
    truth.map_or(Value::Null, Value::Bool)
}
fn operators() -> [(&'static str, [Truth; 9]); 2] {
    [
        ("AND", TABLE.map(|(_, _, and, _)| and)),
        ("OR", TABLE.map(|(_, _, _, or)| or)),
    ]
}
fn pairs(name: &str) -> TestDb {
    let mut db = TestDb::new(name);
    db.execute("CREATE TABLE pairs (id INT, a BOOL, b BOOL)");
    for (id, (a, b, ..)) in TABLE.into_iter().enumerate() {
        let (a, b) = (literal(a), literal(b));
        db.execute(&format!("INSERT INTO pairs VALUES ({id}, {a}, {b})"));
    }
    db
}
fn passing(results: [Truth; 9], outcomes: [Truth; 3]) -> Vec<Vec<Value>> {
    (0..9)
        .filter(|&id| around(outcomes, results[id]) == T)
        .map(|id| vec![Value::Int64(id as i64)])
        .collect()
}

#[test]
fn test_logic_in_a_select_list() {
    let mut db = pairs("logic-select");
    for (op, results) in operators() {
        for (suffix, outcomes) in AROUND {
            let sql = format!("SELECT (a {op} b){suffix} FROM pairs ORDER BY id");
            let expected: Vec<_> = results
                .map(|result| vec![value(around(outcomes, result))])
                .into();
            assert_eq!(db.query(&sql), expected, "{sql}");
        }
    }
}

#[test]
fn test_logic_in_where() {
    let mut db = pairs("logic-where");
    for (op, results) in operators() {
        for (suffix, outcomes) in AROUND {
            let sql = format!("SELECT id FROM pairs WHERE (a {op} b){suffix} ORDER BY id");
            assert_eq!(db.query(&sql), passing(results, outcomes), "{sql}");
        }
    }
}

#[test]
fn test_logic_with_a_literal_operand() {
    let mut db = pairs("logic-literal");
    for (a, b, and, or) in TABLE {
        for (op, result) in [("AND", and), ("OR", or)] {
            let (column, other) = if b == N { ("b", a) } else { ("a", b) };
            if other == N {
                continue;
            }
            let known = if b == N { b } else { a };
            let filter = match known {
                None => format!("{column} IS NULL"),
                Some(known) => format!("{column} = {known}"),
            };
            for condition in [
                format!("{column} {op} {}", literal(other)),
                format!("{} {op} {column}", literal(other)),
            ] {
                let sql = format!("SELECT {condition} FROM pairs WHERE {filter} LIMIT 1");
                assert_eq!(db.query(&sql), vec![vec![value(result)]], "{sql}");
            }
        }
    }
}

#[test]
fn test_logic_in_a_join_condition() {
    let mut db = TestDb::new("logic-join");
    for table in ["l", "r"] {
        db.execute(&format!("CREATE TABLE {table} (id INT, v BOOL)"));
        db.execute(&format!(
            "INSERT INTO {table} VALUES (0, true), (1, false), (2, NULL)"
        ));
    }
    for (op, results) in operators() {
        for (suffix, outcomes) in AROUND {
            let on = format!("(l.v {op} r.v){suffix}");
            let sql = format!("SELECT l.id * 3 + r.id FROM l JOIN r ON {on} ORDER BY l.id, r.id");
            assert_eq!(db.query(&sql), passing(results, outcomes), "{sql}");

            let sql = format!("SELECT l.id, r.id FROM l LEFT JOIN r ON {on} ORDER BY l.id, r.id");
            let mut expected = Vec::new();
            for left in 0..3 {
                let matches: Vec<usize> = (0..3)
                    .filter(|right| around(outcomes, results[left * 3 + right]) == T)
                    .collect();
                let left = Value::Int64(left as i64);
                if matches.is_empty() {
                    expected.push(vec![left.clone(), Value::Null]);
                }
                for right in matches {
                    expected.push(vec![left.clone(), Value::Int64(right as i64)]);
                }
            }
            assert_eq!(db.query(&sql), expected, "{sql}");
        }
    }
}

#[test]
fn test_logic_over_the_nulls_of_a_left_join() {
    let mut db = TestDb::new("logic-pad");
    db.execute("CREATE TABLE orders (user_id INT, total INT)");
    db.execute("INSERT INTO orders VALUES (1, 100), (2, 5)");
    assert_eq!(
        db.query(
            "SELECT u.id, o.total > 50 AND u.age > 20, o.total > 50 OR u.age > 40 \
             FROM users u LEFT JOIN orders o ON u.id = o.user_id ORDER BY u.id"
        ),
        vec![
            vec![Value::Int64(1), value(T), value(T)],
            vec![Value::Int64(2), value(F), value(F)],
            vec![Value::Int64(3), value(N), value(T)],
            vec![Value::Int64(4), value(N), value(N)],
        ]
    );
}
#[test]
fn test_logic_through_an_index() {
    let mut db = TestDb::new("logic-index");
    for table in ["plain", "item"] {
        db.execute(&format!("CREATE TABLE {table} (id INT, n INT, m INT)"));
        let rows: Vec<String> = (0..1000)
            .map(|id| {
                let n = if id % 100 == 0 {
                    "NULL".into()
                } else {
                    (id % 100).to_string()
                };
                let m = if id % 7 == 0 {
                    "NULL".into()
                } else {
                    (id % 50).to_string()
                };
                format!("({id}, {n}, {m})")
            })
            .collect();
        db.execute(&format!("INSERT INTO {table} VALUES {}", rows.join(", ")));
    }
    db.execute("CREATE INDEX item_n ON item (n)");
    db.execute("CREATE INDEX item_m ON item (m)");

    let n = |id: i64| (id % 100 != 0).then_some(id % 100);
    let m = |id: i64| (id % 7 != 0).then_some(id % 50);
    let is = |value: Option<i64>, key| value.map(|value| value == key);
    let combine = |op: &str, a: Truth, b: Truth| {
        let row = TABLE.iter().find(|row| (row.0, row.1) == (a, b)).unwrap();
        if op == "AND" { row.2 } else { row.3 }
    };

    type Condition<'a> = (&'a str, &'a str, Box<dyn Fn(i64) -> Truth + 'a>);
    let conditions: [Condition; 6] = [
        (
            "n = 1 OR n = 2",
            "IndexScan",
            Box::new(|id| combine("OR", is(n(id), 1), is(n(id), 2))),
        ),
        (
            "n = 1 OR m = 2",
            "BitmapOr Scan",
            Box::new(|id| combine("OR", is(n(id), 1), is(m(id), 2))),
        ),
        (
            "n = 1 AND m = 1",
            "IndexScan",
            Box::new(|id| combine("AND", is(n(id), 1), is(m(id), 1))),
        ),
        (
            "n = 14 AND (n = 14 AND m = 14) IS NULL",
            "IndexScan",
            Box::new(|id| Some(n(id) == Some(14) && m(id).is_none())),
        ),
        (
            "n = 14 AND (n = 15 OR m = 14) IS NULL",
            "IndexScan",
            Box::new(|id| Some(n(id) == Some(14) && m(id).is_none())),
        ),
        (
            "(n = 1 OR n = 2) IS NULL",
            "Scan",
            Box::new(|id| Some(n(id).is_none())),
        ),
    ];
    for (condition, scan, truth) in conditions {
        let expected: Vec<_> = (0..1000)
            .filter(|&id| truth(id) == T)
            .map(|id| vec![Value::Int64(id)])
            .collect();
        assert!(!expected.is_empty(), "{condition}");
        for table in ["plain", "item"] {
            let sql = format!("SELECT id FROM {table} WHERE {condition} ORDER BY id");
            assert_eq!(db.query(&sql), expected, "{sql}");
        }
        let sql = format!("SELECT id FROM item WHERE {condition} ORDER BY id");
        let plan = db.db.explain(&sql).unwrap();
        let reads = |line: &str| line.trim_start().starts_with(&format!("{scan}: item"));
        assert!(plan.lines().any(reads), "{sql}\n{plan}");
    }
}

#[test]
fn test_logic_in_update_and_delete() {
    let mut db = pairs("logic-write");
    db.execute("CREATE TABLE strict (a BOOL, b BOOL NOT NULL)");
    db.execute("INSERT INTO strict VALUES (NULL, true)");
    assert!(db.fails("UPDATE strict SET b = a AND b"));

    for (op, results) in operators() {
        let nulls = results.iter().filter(|result| result.is_none()).count();
        let sql = format!("UPDATE pairs SET id = id WHERE (a {op} b) IS NULL");
        assert_eq!(db.affected(&sql), Some(nulls), "{sql}");
    }

    let [(_, and), (_, or)] = operators();
    db.execute("UPDATE pairs SET a = a AND b, b = a OR b");
    let stored: Vec<_> = (0..9)
        .map(|id| vec![value(and[id]), value(or[id])])
        .collect();
    assert_eq!(db.query("SELECT a, b FROM pairs ORDER BY id"), stored);

    db.execute("DELETE FROM pairs WHERE (a AND b) IS NULL");
    let left = (0..9).filter(|&id| and[id] != N);
    let left: Vec<_> = left.map(|id| vec![Value::Int64(id as i64)]).collect();
    assert_eq!(db.query("SELECT id FROM pairs ORDER BY id"), left);
}

#[test]
fn test_logic_in_aggregates() {
    let mut db = pairs("logic-aggregate");
    assert_eq!(
        db.query("SELECT count(a AND b), count(a OR b) FROM pairs"),
        vec![vec![Value::Int64(6), Value::Int64(6)]]
    );
    assert_eq!(
        db.query("SELECT a AND b, count(*) FROM pairs GROUP BY a AND b ORDER BY 1"),
        vec![
            vec![value(F), Value::Int64(5)],
            vec![value(T), Value::Int64(1)],
            vec![value(N), Value::Int64(3)],
        ]
    );
}
#[test]
fn test_logic_stops_at_a_deciding_left_side() {
    let mut db = pairs("logic-short");
    assert_eq!(
        db.query("SELECT a AND 1 / 0 = 1 FROM pairs WHERE a = false LIMIT 1"),
        vec![vec![value(F)]]
    );
    assert_eq!(
        db.query("SELECT a OR 1 / 0 = 1 FROM pairs WHERE a = true LIMIT 1"),
        vec![vec![value(T)]]
    );
}

#[test]
fn test_an_overflow_after_a_null_is_an_error() {
    let mut db = pairs("logic-overflow");
    let min = "(0 - 9223372036854775807 - 1)";
    for sum in [
        "9223372036854775807 + 1".to_string(),
        format!("{min} - 1"),
        format!("{min} * 2"),
        format!("{min} / (0 - 1)"),
    ] {
        for op in ["AND", "OR"] {
            let sql = format!("SELECT a {op} {sum} = 0 FROM pairs WHERE a IS NULL");
            let error = error_message(&mut db.db, &sql);
            assert!(error.contains("out of range"), "{sql}: {error}");
        }
    }
    assert_eq!(
        db.query("SELECT count(*) FROM pairs")[0][0],
        Value::Int64(9)
    );
}
