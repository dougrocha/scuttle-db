# Data survives a restart

Every commit is appended to a write-ahead log, `db/wal`. The table and index files (`db/<table>.table`, `db/<index>.index`) and the catalog tables (`db/__tables__.table`, `__columns__.table`, `__indexes__.table`) are written when a checkpoint copies the log into them, which happens when the REPL next opens the directory, after 1,000 frames, or on `Database::checkpoint()`. A user who quits and relaunches the REPL from the same directory sees the same data, including tables that span many pages.

## Sub-features

- `persist-rows` rows written in one session are readable in the next.
- `persist-catalog` table schemas reload from the catalog tables. Column names and types survive, including a table with no rows.
- `persist-mutations` UPDATE and DELETE results survive.
- `persist-multipage` a table larger than one 8 KB page is written and read back in full.
- `persist-kill` every finished statement survives, even when the process is killed before `exit`. [crash-recovery](./crash-recovery.md) covers it in full, with transactions.

## How to get to it (user POV)

- Run the REPL, write data, type `exit` or press Ctrl-D, then run the REPL again from the same directory.
- Kill the REPL after a statement finishes, then run it again from the same directory.

## Driving it with scv

Preconditions:

- Baseline from `README.md`.

- **Write, quit, relaunch, read.** Run:

    ```sh
    export PATH="$(git rev-parse --show-toplevel)/.claude/skills/verify-scuttle/bin:$PATH"
    out=$(scv drive persist-1 <<'SQL'
    CREATE TABLE users (id INT, name TEXT);
    INSERT INTO users VALUES (1, 'ann'), (2, 'bob');
    UPDATE users SET name = 'amy' WHERE id = 1;
    DELETE FROM users WHERE id = 2;
    CREATE TABLE empty_t (id INT);
    SQL
    )
    echo "$out"
    data=$(echo "$out" | rg -o 'data=(.*)' -r '$1')
    scv drive --data "$data" persist-2 <<'SQL'
    SELECT * FROM users;
    SELECT * FROM empty_t;
    SQL
    ```

    Expect the first run's `db_files.txt` to list only `LOCK` and `wal` (about 57 KB): `exit` doesn't checkpoint, so the table files aren't there yet. The second run's `db_files.txt` lists `__tables__.table`, `__columns__.table`, `users.table` (8 KB each), `LOCK` and a 32 byte `wal`, because opening replayed the log and checkpointed. Its first SELECT returns only `1 | amy`. The second returns headers and `(0 rows)`, with no error.
- **Fill several pages.** Run:

    ```sh
    export PATH="$(git rev-parse --show-toplevel)/.claude/skills/verify-scuttle/bin:$PATH"
    out=$( { echo "CREATE TABLE big (id INT, pad TEXT);"
      for i in $(seq 1 600); do echo "INSERT INTO big VALUES ($i, '$(printf 'x%.0s' {1..50})');"; done
      echo "SELECT COUNT(*), MIN(id), MAX(id) FROM big;"; } | scv drive big-1 )
    echo "$out" | tail -8
    data=$(echo "$out" | rg -o 'data=(.*)' -r '$1')
    scv drive --data "$data" big-2 <<'SQL'
    SELECT COUNT(*), MIN(id), MAX(id) FROM big;
    DELETE FROM big WHERE id > 10;
    SELECT COUNT(*) FROM big;
    SQL
    ```

    Expect `600 | 1 | 600` in both runs. `big-1/db_files.txt` lists `LOCK` and a `wal` of about 4.9 MB (the 600 autocommit INSERTs are 600 frames, under the 1,000 that force a checkpoint). `big-2/db_files.txt` lists `big.table` at 49152 bytes (six pages). Then `590 row(s) affected` and a count of `10`.
- **Kill before exit.** Run:

    ```sh
    export PATH="$(git rev-parse --show-toplevel)/.claude/skills/verify-scuttle/bin:$PATH"
    out=$(scv drive --kill-after 2 kill-1 <<'SQL'
    CREATE TABLE k (id INT);
    INSERT INTO k VALUES (7);
    SQL
    )
    echo "$out"
    data=$(echo "$out" | rg -o 'data=(.*)' -r '$1')
    echo 'SELECT * FROM k;' | scv drive --data "$data" kill-2
    ```

    Expect the first drive to print `--- exit=124` after about 2 seconds, with no `Exiting Scuttle`. The second run returns `7`.

## Gotchas

- The data dir is the process's working directory. A second run in another dir sees an empty database. That looks like data loss but is not.
- Right after a run, `db/` can hold only `LOCK` and `wal`. The table files appear at the next open or checkpoint, then grow in whole 8 KB pages. Don't read a missing `.table` file as lost data.
- A statement is durable once it returns, because the commit fsyncs the log. Only `--no-sync` lets a power cut lose finished statements.
- A failed statement is rolled back, so it leaves nothing, even a multi-row INSERT that failed on its last row.
- Tables are append-only. DELETE never frees space, so the file does not shrink.
- A row larger than one page fails with `A tuple of N bytes does not fit in a page.` and is not written.
