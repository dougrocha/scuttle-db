# LWW columns

A table with `LWW` columns is a replicated table. Each LWW value carries a stamp, so two copies of the database that edit the same row merge to one result. `SET<TEXT>` columns hold a set that changes one element at a time. This file covers one database in the REPL. Moving ops between databases is the Rust sync API, which the REPL doesn't reach.

## Sub-features

- `lww-create` `CREATE TABLE` with `LWW` columns, a `SET<TEXT>` column, and a PRIMARY KEY.
- `lww-insert` INSERT writes every column. A set column defaults to `{}`.
- `lww-set-ops` `tags + 'x'` adds an element, `tags - 'x'` removes one, `tags = '{a,b}'` replaces the set, and `tags CONTAINS 'x'` filters.
- `lww-delete` DELETE hides the row. INSERT of the same key brings it back with only the new values.
- `lww-rules` the schema rules: one PRIMARY KEY that isn't LWW, every other column LWW, no UNIQUE, no index on a set.
- `lww-key` UPDATE of the PRIMARY KEY is refused.
- `lww-ops` each committed write is one op in `__ops__`, and the replica's ID and clock are in `__replica__`.

## How to get to it (user POV)

- Type `CREATE TABLE t (id TEXT PRIMARY KEY, name LWW TEXT, tags LWW SET<TEXT>)`, then INSERT, UPDATE, DELETE and SELECT as with any table.
- `SELECT * FROM __ops__`, `__replica__` and `__op_bases__` show the replication state. They are read only.

## Driving it with scv

Preconditions:

- Baseline from `README.md`.

- **Create, edit, delete, revive.** Run:

    ```sh
    export PATH="$(git rev-parse --show-toplevel)/.claude/skills/verify-scuttle/bin:$PATH"
    scv drive lww-1 <<'SQL'
    CREATE TABLE images (hash TEXT PRIMARY KEY, name LWW TEXT NOT NULL, tags LWW SET<TEXT>, caption LWW TEXT);
    INSERT INTO images VALUES ('a1', 'cat', '{funny,cats}', NULL);
    INSERT INTO images (hash, name) VALUES ('b2', 'dog');
    SELECT * FROM images ORDER BY hash;
    UPDATE images SET tags = tags + 'dogs' WHERE hash = 'a1';
    UPDATE images SET tags = tags - 'funny' WHERE hash = 'a1';
    SELECT name, tags FROM images WHERE tags CONTAINS 'dogs';
    UPDATE images SET tags = '{x,y}' WHERE hash = 'b2';
    SELECT hash, tags FROM images ORDER BY hash;
    DELETE FROM images WHERE hash = 'a1';
    SELECT * FROM images;
    SELECT COUNT(*) FROM images;
    INSERT INTO images VALUES ('a1', 'cat2', '{new}', NULL);
    SELECT hash, name, tags FROM images ORDER BY hash;
    SQL
    ```

    Expect `OK`, then `1 row(s) affected` twice. The first SELECT returns `a1 | cat | {cats,funny} | NULL` and `b2 | dog | {} | NULL`: a set prints sorted, and a set column left out of the INSERT is `{}`. Two `1 row(s) affected` follow. The `CONTAINS` SELECT returns `cat | {cats,dogs}`, since `funny` was removed. After the assignment `b2` has `{x,y}`. After the DELETE the SELECT returns only `b2 | dog | {x,y} | NULL` and the count is `1`. After the INSERT of `'a1'` the last SELECT returns `a1 | cat2 | {new}` and `b2 | dog | {x,y}`: the old `cats` and `dogs` did not come back.
- **The rules.** Run:

    ```sh
    export PATH="$(git rev-parse --show-toplevel)/.claude/skills/verify-scuttle/bin:$PATH"
    scv drive lww-2 <<'SQL'
    CREATE TABLE images (hash TEXT PRIMARY KEY, name LWW TEXT, tags LWW SET<TEXT>);
    INSERT INTO images VALUES ('a1', 'cat', '{}');
    UPDATE images SET hash = 'zz' WHERE hash = 'a1';
    CREATE TABLE bad1 (id INT PRIMARY KEY, a LWW TEXT, b TEXT);
    CREATE TABLE bad2 (id INT PRIMARY KEY, a LWW TEXT UNIQUE);
    CREATE TABLE bad3 (id INT PRIMARY KEY, tags SET<TEXT>);
    CREATE UNIQUE INDEX u ON images (name);
    CREATE INDEX j ON images (tags);
    CREATE INDEX i ON images (name);
    DELETE FROM __ops__;
    SELECT hash, name FROM images;
    SQL
    ```

    `errors.txt` has, in order: `x Invalid query: the PRIMARY KEY hash of a replicated table identifies the row on every replica, so it can't be updated`, `x Invalid query: column b must be LWW: in a table with LWW columns, every column but the PRIMARY KEY is`, `x Invalid query: column a can't be UNIQUE in a table with LWW columns: merges can't keep it unique`, `x Invalid query: column tags is a SET<TEXT>, which must be declared LWW`, `x Invalid query: can't create a unique index on images: merges can't keep it unique`, `x Invalid query: can't index set column tags`, and `x Invalid query: __ops__ is a catalog table, which only the database changes`. `CREATE INDEX i ON images (name)` prints `OK`. The last SELECT returns `a1 | cat`.
- **The op log.** After the writes of `lww-1`, run:

    ```sh
    export PATH="$(git rev-parse --show-toplevel)/.claude/skills/verify-scuttle/bin:$PATH"
    scv drive lww-3 <<'SQL'
    CREATE TABLE images (hash TEXT PRIMARY KEY, name LWW TEXT);
    SELECT COUNT(*) FROM __replica__;
    INSERT INTO images VALUES ('a', 'x'), ('b', 'y');
    SELECT seq FROM __ops__ ORDER BY seq;
    BEGIN;
    INSERT INTO images VALUES ('c', 'z'), ('d', 'w');
    UPDATE images SET name = 'zz' WHERE hash = 'c';
    ROLLBACK;
    SELECT seq FROM __ops__ ORDER BY seq;
    BEGIN;
    INSERT INTO images VALUES ('c', 'z'), ('d', 'w');
    COMMIT;
    SELECT seq FROM __ops__ ORDER BY seq;
    SQL
    ```

    Expect `__replica__` to hold `1` row once the table exists, and `__ops__` to list `1` and `2` after the first INSERT: one op per row. The rolled-back transaction adds no op. The committed one adds `3` and `4`.

## Gotchas

- `lww` is a keyword, so a column can't be called `lww`.
- A replicated table needs exactly one PRIMARY KEY, and every other column must be LWW. A plain `TEXT` next to an `LWW TEXT` is an error.
- A set literal is text: `'{a,b}'`. An element with a comma, brace, quote, backslash or space needs `"…"` inside the braces.
- `__ops__` and `__replica__` print their bytes as `\x…` hex, and an op's body is wide. Select a column or `COUNT(*)`, not `*`.
- A deleted row isn't gone: it stays as a tombstone, hidden from SELECT, COUNT and UPDATE. Inserting its key again revives it. `__ops__` shows the DELETE as an op.
- The sync API (`ops_since`, `receive_ops`, snapshots, `rebirth`) isn't in the REPL. `src/db/tests/replication.rs` drives it.
- Each LWW column adds 44 bytes to a row, and a row has to fit in one 8 KB page.
