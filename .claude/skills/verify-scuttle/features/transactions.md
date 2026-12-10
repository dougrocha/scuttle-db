# Transactions

`BEGIN`, `COMMIT` and `ROLLBACK` group statements. Every statement outside them is its own transaction, so it is all or nothing. The prompt is `DB*: ` while a transaction is open.

## Sub-features

- `txn-rollback` `BEGIN`, INSERT, `ROLLBACK` leaves nothing. A transaction reads its own writes.
- `txn-commit` `BEGIN`, INSERT, `COMMIT` keeps the rows.
- `txn-prompt` the prompt is `DB*: ` between `BEGIN` and `COMMIT` or `ROLLBACK`, and `DB: ` otherwise.
- `txn-misuse` `BEGIN` inside a transaction and `COMMIT` or `ROLLBACK` outside one are errors.
- `txn-usable` an error that wrote nothing leaves the transaction usable.
- `txn-failed` an error after a write fails the transaction. Later statements are refused, and `COMMIT` rolls back.
- `txn-atomic` a multi-row INSERT that fails on its last row leaves no rows.
- `txn-ddl` `CREATE TABLE` and `DROP TABLE` roll back with the transaction. A name dropped in a transaction can't be created again before `COMMIT`.

## How to get to it (user POV)

- Type `BEGIN`, some statements, then `COMMIT` or `ROLLBACK`, in the REPL or a piped script. `BEGIN TRANSACTION` works too.
- Type any statement alone. It commits by itself, or rolls back if it fails.

## Driving it with scv

Preconditions:

- Baseline from `README.md`.

- **Roll back and commit.** Run:

    ```sh
    export PATH="$(git rev-parse --show-toplevel)/.claude/skills/verify-scuttle/bin:$PATH"
    scv drive txn-1 <<'SQL'
    CREATE TABLE t (id INT PRIMARY KEY, name TEXT);
    INSERT INTO t VALUES (1, 'ann');
    BEGIN;
    INSERT INTO t VALUES (2, 'bob'), (3, 'cy');
    SELECT * FROM t;
    ROLLBACK;
    SELECT * FROM t;
    BEGIN;
    INSERT INTO t VALUES (4, 'dee');
    COMMIT;
    SELECT * FROM t;
    SQL
    ```

    Expect the prompt before the INSERT inside the first transaction to be `DB*: `. The first SELECT returns `1 | ann`, `2 | bob`, `3 | cy` and `(3 rows)`. After `ROLLBACK` the prompt is `DB: ` again and the SELECT returns only `1 | ann`. After the second `COMMIT` it returns `1 | ann` and `4 | dee`.
- **Misuse.** Run:

    ```sh
    export PATH="$(git rev-parse --show-toplevel)/.claude/skills/verify-scuttle/bin:$PATH"
    scv drive txn-2 <<'SQL'
    CREATE TABLE t (id INT PRIMARY KEY, name TEXT);
    INSERT INTO t VALUES (4, 'dee');
    BEGIN;
    BEGIN;
    INSERT INTO t VALUES (4, 'dup');
    INSERT INTO t VALUES (5, 'eve');
    COMMIT;
    COMMIT;
    SELECT * FROM t;
    SQL
    ```

    `errors.txt` has `x Invalid query: a transaction is already open` for the second `BEGIN`, then `x Constraint violation: duplicate key 4 in unique column id`, then `x Invalid query: no transaction is open` for the second `COMMIT`. The duplicate wrote nothing, so the transaction stayed usable: the final SELECT returns `4 | dee` and `5 | eve`.
- **A failed transaction.** A row over 8 KB fails after earlier rows of the same statement were written. Run:

    ```sh
    export PATH="$(git rev-parse --show-toplevel)/.claude/skills/verify-scuttle/bin:$PATH"
    long=$(printf 'x%.0s' $(seq 1 9000))
    scv drive txn-3 <<SQL
    CREATE TABLE t (id INT PRIMARY KEY, note TEXT);
    INSERT INTO t VALUES (1, 'a');
    INSERT INTO t VALUES (2, 'b'), (3, 'c'), (4, '$long');
    SELECT id FROM t;
    BEGIN;
    INSERT INTO t VALUES (2, 'b');
    INSERT INTO t VALUES (3, 'c'), (4, '$long');
    SELECT id FROM t;
    COMMIT;
    SELECT id FROM t;
    BEGIN;
    INSERT INTO t VALUES (2, 'b');
    INSERT INTO t VALUES (3, 'c'), (4, '$long');
    ROLLBACK;
    SELECT id FROM t;
    SQL
    ```

    `errors.txt` has `x A tuple of 9013 bytes does not fit in a page.` for each failed INSERT. The first SELECT (autocommit) returns only `1`, so rows 2 and 3 were not kept. Inside the first transaction the SELECT is refused with `x Invalid query: the transaction failed, so statements are refused until ROLLBACK`, and `COMMIT` fails with `x Invalid query: the transaction failed, so COMMIT rolled it back instead`. The prompt after that `COMMIT` is `DB: `, and the SELECT returns only `1`. In the last transaction `ROLLBACK` prints `OK` with no error, and the SELECT returns only `1`.
- **DDL in a transaction.** Run:

    ```sh
    export PATH="$(git rev-parse --show-toplevel)/.claude/skills/verify-scuttle/bin:$PATH"
    scv drive txn-4 <<'SQL'
    CREATE TABLE keep (id INT);
    BEGIN;
    CREATE TABLE gone (id INT);
    INSERT INTO gone VALUES (1);
    ROLLBACK;
    SELECT * FROM gone;
    BEGIN;
    DROP TABLE keep;
    CREATE TABLE keep (id INT);
    ROLLBACK;
    SELECT * FROM keep;
    SQL
    ```

    Expect `x Table not found: gone` for the first SELECT, and `x Invalid query: keep was dropped in this transaction; COMMIT first` for the second `CREATE TABLE`. After the second `ROLLBACK`, `keep` is back, and its SELECT returns headers and `(0 rows)`.

## Gotchas

- `BEGIN`, `COMMIT` and `ROLLBACK` print `OK`. A failed `COMMIT` still ends the transaction.
- A statement that fails after changing a page fails the whole transaction. One that fails before writing (a duplicate key, a parse error, an unknown table or column) doesn't. If a run shows `statements are refused until ROLLBACK`, find the earlier statement that changed a page.
- `scv drive` appends `exit` and the REPL ends with a transaction still open: it is dropped, not committed. A recipe that wants its rows must `COMMIT`.
- The `DB*: ` prompt breaks nothing in `errors.txt`: `scv` reads a report after either prompt.
- A transaction that fails inside a multi-row INSERT is a page-size trick (9,000 characters). The row size limit is 8 KB, and the error text shows the tuple's size.
