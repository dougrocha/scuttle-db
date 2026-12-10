# Crash recovery

A commit is in the write-ahead log, `db/wal`, before the statement returns. When the REPL is killed, the next open replays every committed transaction in the log and drops what wasn't committed. A transaction left open when the process dies is gone. A committed one is not.

## Sub-features

- `crash-uncommitted` an open `BEGIN` is gone after the process is killed.
- `crash-committed` a `COMMIT`, and a statement outside `BEGIN`, survive a kill.
- `crash-files` after a kill `db/` can hold only `LOCK` and `wal`. The table files appear at the next open.
- `crash-lock` a second process on a directory that is open fails to start.
- `crash-no-sync` `--no-sync` keeps a commit atomic and survives a kill, but skips the fsync.

## How to get to it (user POV)

- Run the REPL, type statements, kill the process (Ctrl-C, `kill`, a closed terminal), then run it again from the same directory.
- `exit` and Ctrl-D are not crashes, but they don't checkpoint either: the log stays, and the next open replays it.

## Driving it with scv

Preconditions:

- Baseline from `README.md`.
- `scv drive --kill-after <secs>` sends no `exit`, and kills the REPL after `<secs>` with `timeout`. It exits 124. That is a `SIGTERM`, which doesn't run the REPL's cleanup: it is a crash as far as the database goes.

- **Uncommitted is gone, committed stays.** Run:

    ```sh
    export PATH="$(git rev-parse --show-toplevel)/.claude/skills/verify-scuttle/bin:$PATH"
    out=$(scv drive --kill-after 2 crash-1 <<'SQL'
    CREATE TABLE k (id INT PRIMARY KEY, note TEXT);
    INSERT INTO k VALUES (1, 'autocommit');
    BEGIN;
    INSERT INTO k VALUES (2, 'committed');
    COMMIT;
    BEGIN;
    INSERT INTO k VALUES (3, 'uncommitted');
    UPDATE k SET note = 'changed' WHERE id = 1;
    SELECT * FROM k;
    SQL
    )
    echo "$out"
    data=$(echo "$out" | rg -o 'data=(.*)' -r '$1')
    ls -la "$data/db"
    scv drive --data "$data" crash-2 <<'SQL'
    SELECT * FROM k ORDER BY id;
    BEGIN;
    INSERT INTO k VALUES (3, 'again');
    COMMIT;
    SELECT COUNT(*) FROM k;
    SQL
    ```

    Expect the first drive to end with `--- exit=124`, no `Exiting Scuttle`, and its last prompt `DB*: `. Its SELECT, still inside the transaction, shows `2 | committed`, `3 | uncommitted` and `1 | changed`. The `ls` shows `LOCK` and `wal` and nothing else: the data files are written at a checkpoint. The second drive's SELECT returns `1 | autocommit` and `2 | committed` and `(2 rows)`: the update and row 3 are gone. Then `OK`, `1 row(s) affected` (no duplicate-key error, because row 3 never existed) and `OK`, and a count of `3`.
- **A lock.** A second REPL on the same directory fails while the first is running:

    ```sh
    dir=$(mktemp -d)
    ( sleep 4 | "$(git rev-parse --show-toplevel)/target/debug/scuttle-db" --data "$dir" >/dev/null 2>&1 & )
    sleep 1
    echo 'SELECT 1' | "$(git rev-parse --show-toplevel)/target/debug/scuttle-db" --data "$dir"
    ```

    Expect `Error:   x database is open in another process` from the second one. `scv` can't drive this: it starts one REPL at a time. Run it by hand, and never in the repo root.
- **No sync.** `scv drive` doesn't pass flags to the binary. Run the REPL by hand, `scuttle-db --data <dir> --no-sync`, type a `BEGIN`, an INSERT and a `COMMIT`, kill it with `kill <pid>`, and relaunch. The row is there. `--no-sync` loses data only when the whole machine loses power.

## Gotchas

- The timing in `--kill-after` is the whole run. A statement that hasn't finished when the kill lands isn't committed, so keep `<secs>` well above what the SQL needs.
- The kill must come while the transaction is open. `scv drive` without `--kill-after` appends `exit`, and that ends the session cleanly: an open transaction is then dropped, which looks the same in the result but isn't a crash test.
- After a kill, `db_files.txt` lists `LOCK` and `wal`. Look for the data in the second run, not in the listing.
- Never kill by name. The user may have their own REPL open. `timeout` kills the one `scv` started.
- A directory that was copied while a REPL was running can hold a partly written log. Recovery cuts it at the last commit, so it opens, but that is not a backup procedure.
