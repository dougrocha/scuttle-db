> **Status:** implemented (commits d000208..461e32b). This is the design as built. Where the first design said something else, this document follows the code.

# Write-ahead log, transactions and LWW column types

## Problem

Three things were missing, and each needed the one before it:

- **Crash safety.** Pages were written to their files after every statement, with no fsync. A crash between two page writes left a half-finished statement, and a marker file (`unflushed`) made the next open rebuild every index. A multi-row INSERT that failed on its third row kept the first two.
- **Transactions.** Nothing could group statements, or undo them.
- **Columns that merge themselves.** Kura's sync (`scuttle-sync`) kept stamps and an op log in the application. The goal is `name LWW TEXT` and `tags LWW SET<TEXT>`, with the engine keeping the stamps and writing the op log as part of its commit.

## Usage (caller's view)

```sql
BEGIN;
INSERT INTO t VALUES (1, 'a');
ROLLBACK;                          -- nothing was written

CREATE TABLE images (
    hash    TEXT PRIMARY KEY,      -- the row's identity on every replica
    name    LWW TEXT NOT NULL,
    tags    LWW SET<TEXT>,         -- never NULL; '{}' by default
    caption LWW TEXT
);
INSERT INTO images VALUES ('a1', 'cat', '{funny,cats}', NULL);
UPDATE images SET tags = tags + 'dogs' WHERE hash = 'a1';    -- add one element
UPDATE images SET tags = tags - 'funny' WHERE hash = 'a1';   -- remove one
UPDATE images SET tags = '{a,b}' WHERE hash = 'a1';          -- adds a and b, removes the rest
SELECT name FROM images WHERE tags CONTAINS 'cats';
DELETE FROM images WHERE hash = 'a1';                         -- hides the row
```

```rust
let mut db = Database::open("data")?;      // takes the LOCK, replays the log
db.begin()?;
db.execute_query("INSERT INTO t VALUES (1, 'a')")?;
db.commit()?;                              // durable when this returns
db.set_synchronous(false);                 // trade a power cut's worth of commits for speed
db.close()?;                               // rolls back, checkpoints
```

`Database::open(dir)` and `open_with_cache_pages(dir, pages)` replace `new`, `with_cache_pages` and `initialize`. Opening can fail: another process holds `LOCK`, or the log can't be read. `Database::in_memory()` stays.

## Shape

### The log

The WAL logs whole 8 KB page images, nothing logical. A frame says "page `P` of file `F` now looks like this". It is redo only, and **data files are written only by a checkpoint**. Commits append to the log.

- Replay is idempotent and needs no page LSN, and it doesn't care what the page holds: heap, B+tree, metapage or catalog.
- A torn page in a data file is repaired by the full image in the log.
- Nothing that belongs to an open transaction is ever in a data file. A page evicted from the cache is spilled to the log as an uncommitted frame and read back from there.
- Rollback needs no undo log. It cuts the log back to where the transaction started, drops the changed pages from the cache, and restores the page counts.

The file, `<data>/wal`, is little-endian:

```
Header (32 bytes)
  magic      [u8; 8]  b"SCTLWAL1"
  page_size  u32      8192 (open fails on a mismatch)
  version    u32      1
  salt       u64      random at creation, plus one at every reset
  crc        u32      CRC-32 of the 24 bytes above
  reserved   u32

Frame (24 + name_len + 8192 bytes)
  salt       u64      must equal the header's
  page_id    u32
  flags      u8       bit 0: COMMIT, the last frame of a committed transaction
  name_len   u8
  reserved   u16
  crc        u32      CRC-32 of the previous frame's crc (the header's for the first),
                      the 16 bytes above, the name and the page
  reserved   u32
  name       [u8; name_len]   the file as the pool names it: "users", "users_pkey.index"
  page       [u8; 8192]
```

The checksum is chained, so a frame only passes when every frame before it does. A leftover frame from before a reset has the wrong salt. CRC-32 comes from `crc32fast`, the one new dependency. A frame name over 255 bytes is refused, and table, column and index names are capped at 63 bytes, as in Postgres.

### Commit

`BufferPool::commit(sync)`:

1. If nothing is dirty and nothing was spilled, do nothing. A read-only statement writes nothing.
2. Append every dirty page as a frame, in file and page order. The last one carries `COMMIT`. If the only changes were spilled, the last spilled page is appended again with `COMMIT`.
3. If `sync`, call `sync_data` on the log. On macOS Rust's std already issues `F_FULLFSYNC` for it.
4. Move the frames into the in-memory index of committed frames, and mark the pages clean.
5. If the log holds 1,000 frames (about 8 MB), checkpoint.

If a write or the fsync fails, the pool is poisoned: every later call fails until the database is reopened, and recovery then decides what committed. This is Postgres's "fsyncgate" lesson, that after a failed fsync you can't know what reached the disk.

`Database::set_synchronous(false)` skips step 3. A commit is still atomic and survives the process dying, but the last commits before a power cut may be lost. The default is `true`. There is no group commit, because there is one writer. A caller batches with `BEGIN … COMMIT`.

### Reads

`load(file, page)` looks in this order: the cached page, this transaction's spilled frames, the committed frames in the log, the data file. Page counts come from memory, seeded from the file size, because pages are only ever added through the pool.

### Checkpoint

A checkpoint runs between transactions:

1. Copy the latest frame of each committed page into its data file, creating the file if needed.
2. `sync_all` every file written, and the directory if one was created.
3. Truncate the log to its header, under a new salt, and `sync_all` it.
4. Forget the committed frames.

A crash anywhere in this leaves the log whole, so replay writes the same images again.

It runs after a commit that crosses 1,000 frames, after a commit that dropped a file, at open after recovery, and on `Database::checkpoint()` and `Database::close(self)`. There is no checkpoint on drop and none when the REPL exits: recovery covers it, and the next open checkpoints. So a data directory with a non-empty `wal` after a clean exit is normal.

### Recovery

`BufferPool::open`:

1. Lock `<data>/LOCK` with `File::try_lock`. If another process has it, fail with "database is open in another process". The lock goes when the process does, a crash included.
2. Read the log header. If it is missing or its checksum fails, start a new log and sync the file and the directory. If the page size or version differs, fail.
3. Read frames until one is short, has the wrong salt or fails its checksum. Frames join the committed set at each `COMMIT` frame.
4. Cut the log after the last `COMMIT`: torn frames, and frames of a transaction that never committed.
5. Checkpoint.

`Database::open` then loads the catalog and the replica's op log, and deletes orphan files. A crash after a DROP committed but before its files were deleted leaves some. Replay may recreate them, and the cleanup removes them. The `unflushed` marker, the index rebuild after a crash and the catalog's half-made-table cleanup are gone: DDL is atomic now, so those cases can't happen.

### In memory

`BufferPool::in_memory()` (the browser build) keeps committed pages in a `HashMap` in place of the log and the files. Commit copies the dirty pages in, and rollback drops them from the cache so the next read clones the committed copy. Nothing is evicted or spilled. Committed pages are held twice, once in the store and once in the cache. Transactions, rollback and LWW behave as on disk. Only durability differs.

## Transactions

A `Database` is one session with one writer, so every transaction is serializable. There are no locks and no snapshots. Callers that share one across threads wrap it in a `Mutex`.

- **SQL:** `BEGIN [TRANSACTION]`, `COMMIT`, `ROLLBACK`. `BEGIN` inside a transaction is an error, and so is `COMMIT` or `ROLLBACK` outside one. Postgres only warns.
- **Rust:** `begin()`, `commit()`, `rollback()`, `in_transaction()`. `in_transaction()` is true after `BEGIN`, not during a statement's own implicit transaction. The REPL prompt is `DB*: ` while it is.
- **Autocommit:** a statement outside `BEGIN` runs in its own transaction, committed on success and rolled back on error. Every statement is atomic. `create_table`, `drop_table`, `create_index` and `drop_index` go through the same wrapper.
- **Reading your own writes** works inside a transaction.

### A statement that fails inside BEGIN

The pool counts page changes (`changes()`). After a failed statement in an explicit transaction:

- If the count didn't move, the transaction carries on. A unique violation is checked before any write, so it lands here. So do parse errors, unknown tables and a failed SELECT.
- If it moved, the transaction is **failed**, as in Postgres's "current transaction is aborted". Every later statement is refused until `ROLLBACK`, and `COMMIT` rolls back and returns an error that says so.

This avoids statement-level savepoints, which would need the pages as they were before each statement.

```
BEGIN;
INSERT INTO t VALUES (2, 'b');
INSERT INTO t VALUES (3, 'c'), (4, '<9,000 characters>');   -- error: the tuple doesn't fit a page
SELECT id FROM t;      -- error: the transaction failed, so statements are refused until ROLLBACK
COMMIT;                -- error: the transaction failed, so COMMIT rolled it back instead
```

### Commit and rollback

`commit()`:

1. `sync_before_commit()` writes the ops for the replicated rows touched and the clock. These are ordinary page writes in the same transaction.
2. `pool.commit(synchronous)`.
3. If the transaction dropped files: checkpoint, then delete them.

If step 1 or 2 fails, the transaction is rolled back and the error returned. A commit that fails after the log write started leaves the pool poisoned.

`rollback()`: `pool.rollback()`, then `catalog.reload()` (the catalog's definitions are in memory), then reload the op log from `__ops__` if the transaction changed it. The clock is not rewound: a skipped stamp is harmless, a reused one isn't.

### DDL

CREATE TABLE and CREATE INDEX are ordinary page writes, and their files appear at the next checkpoint. DROP TABLE and DROP INDEX remove the catalog rows at once and queue the files. The files are deleted only after the commit is durable and a checkpoint has run, so no frame for them survives. A name dropped in a transaction can't be created again before `COMMIT`: it fails with "X was dropped in this transaction; COMMIT first", because the new table could otherwise read the committed frames of the old one.

## LWW columns

### Replicated tables

A table with any `LWW` column is a *replicated table*. The rules are checked at CREATE TABLE and CREATE INDEX:

1. Exactly one PRIMARY KEY column. It isn't LWW, and it isn't FLOAT. Its value is the row's identity on every replica, and UPDATE of it is refused.
2. Every other column is LWW. Local-only data goes in a plain table.
3. No UNIQUE constraint and no `CREATE UNIQUE INDEX`, because a merge can't keep uniqueness. Only the PRIMARY KEY is unique.
4. A set column (`SET<TEXT>`) must be LWW. It is NOT NULL, with `'{}'` as its default, and can't be indexed, compared, sorted or grouped.

A set literal is Postgres array-literal text, coerced to the column type the way text is coerced to TIMESTAMP: `'{a,b}'`, with `"…"` around elements that hold `,`, `{`, `}`, `"`, `\` or spaces. `set + text` adds an element, `set - text` removes one, and `set CONTAINS text` is a BOOL. A non-unique index on an LWW scalar is fine.

### Stored form

A replicated row keeps the stamp of every write next to the value. After the usual null bitmap:

```
present   u8 (0/1) + stamp              whether the row exists, an Lww<bool>
then each column, in schema order:
  PRIMARY KEY     the value, as in any table
  LWW scalar      the value (nothing when NULL, as the bitmap says) + stamp
  LWW SET<TEXT>   u32 count, then each element in byte order, removed ones too:
                  u32 length, UTF-8 bytes, u8 present, stamp
stamp = wall_ms u64 ‖ counter u32 ‖ replica [u8; 32]    (44 bytes)
```

- The zero stamp means "never written". A clock never issues it, so any real write beats it.
- A set is stored per element, each a stamped register: add and remove are writes to one element, and the element stays as a tombstone. This is scuttle-sync's `LwwSet` semantics, kept in the row's own encoding.
- Two writes under one stamp go to the value that encodes larger, which every replica computes the same way.
- The state is a product of registers keyed by table, key, column and element. Merging is the same CRDT that `scuttle-sync/tests/converge.rs` tests, so the result doesn't depend on arrival order or duplicates.
- **Visibility:** reading a tuple gives `None` when `present` isn't true. Every scan, index fetch, UPDATE or DELETE target and COUNT goes through the cursor, so a deleted row is invisible everywhere. Indexes keep an entry for every live tuple, deleted rows included. A lookup of the key that must see them (insert, merge) uses the key index and a raw fetch.
- **Size:** each LWW column costs 44 bytes, and a row 45 more. A row must fit in one page, or the write fails with "A tuple of N bytes does not fit in a page." A set with many removed elements can reach that.

### Local writes

All the replicated writes of a transaction carry one stamp, taken from the clock at the first (see `__replica__` below). The clock uses `web_time`, so it works in the browser.

- **INSERT** finds the key, deleted rows included. A live row is a duplicate key. A deleted row is revived: its tuple is replaced. Present and every scalar are written at the stamp, NULLs and defaults included. For each set the listed elements are added and the others removed, so a re-add starts fresh.
- **UPDATE** compares the new row with the old, column by column. A changed scalar is written at the stamp, and a set writes one element per difference. An unchanged column keeps its stamp, so an UPDATE that changes nothing writes nothing and logs no op.
- **DELETE** writes a new version with `present = false` and the cells unchanged. A remote edit that arrives later still merges, hidden, and a re-INSERT brings the row back.

Each of these stores the row as a new tuple version, as UPDATE always has.

### Replica identity and clock: `__replica__`

A one-row table: `me BYTEA` (32 bytes), `clock BYTEA` (the last stamp issued or seen) and `restored BOOL`. It is created in the transaction that creates the first replicated table, with a random replica ID. A database with no LWW column never has one. The clock row is written in the same commit as the stamps it covers, so a restart never reissues a stamp.

## The op log

One op per row a transaction wrote, with that transaction's stamp. The ops of one transaction take consecutive seqs, in table and key order. One op per row keeps each small, because an op is a row of `__ops__` and has to fit in a page.

The body, a `Change`, is an encoded `RowDelta`: the registers the transaction wrote, each with its stamp, and the table and key by name:

```
version u8 (1) · table · key (a value with its type tag)
present: u8 0, or 1 + u8 value + stamp
cells: u32 count, then per column: its name, and
         u8 0 + a value with its type tag + stamp          (scalar)
         u8 1 + u32 count + (element, u8 present, stamp)*  (set)
```

Columns are named, so replicas need the same columns but not the same column order. An op is valid only if every stamp in its body equals the op's stamp, which `receive_ops` checks. Snapshot rows use the same encoding, with the real stamps.

**Where the ops come from.** The WAL is physical and a checkpoint truncates it, but the op log must outlive checkpoints until peers acknowledge it. So the log can't be the file. Instead the engine derives the ops at commit and writes them to `__ops__` in the same WAL commit as the data. An op is durable exactly when its change is. `sync_before_commit` reads each touched row back and takes the registers stamped exactly at the transaction's stamp, so a cell written twice in one transaction logs only its final value.

Three system tables, made by code like the catalog. They can be read with SELECT and refuse writes:

| Table | Columns | Holds |
|---|---|---|
| `__replica__` | `me`, `clock`, `restored` | this replica's ID, clock and restore flag |
| `__ops__` | `origin`, `seq`, `stamp`, `prev`, `body` | the ops held, from every origin |
| `__op_bases__` | `origin`, `seq`, `stamp`, `content` | the newest op below a trimmed or snapshotted run, kept as a head |

An `OpLog<Change>` (scuttle-sync) is loaded from them once at open and kept in memory, and every change to it writes the same change to the tables in the same transaction. A rollback reloads it. It is only trimmed by `trim_acked`, so it lives in memory until then. `OpLog::base` was added to scuttle-sync to read a run's base.

## The sync API

All on `Database`, re-exported from the crate root with `Change`, `Op`, `Pull`, `Head`, `ReplicaId`, `Stamp`, `VersionVector`, `LogError`, `Applied`, `SnapshotPage`, `SnapshotCursor` and `SyncError`.

| Call | Does |
|---|---|
| `replica_id()` | this replica's ID, or `None` before the first replicated table |
| `vector()` | the newest op held from each origin |
| `ops_since(&theirs, limit)` | the ops the peer is missing, or `Pull::Snapshot` if the log was trimmed past them |
| `check_pull(&theirs)` | before answering a pull: the peer's heads are ops this replica holds. Read only |
| `check_peer(&theirs)` | before pulling: the same check from the other side. Stores a detected restore |
| `receive_ops(ops)` | checks each op against the log, stores it, merges it into its row |
| `snapshot_page(after, limit)` | up to `limit` rows of every replicated table, deleted ones too, in table and key order |
| `merge_snapshot_page(&page)` | merges one page of a peer's snapshot |
| `adopt_snapshot(&vector)` | records that this replica holds everything in the peer's vector |
| `trim_acked(&peers, keep_ops)` | drops ops every peer holds |
| `rebirth()` | a fresh replica ID, after a restore |
| `cut_fork(origin, theirs)` | cuts a forked run, and writes again what only it wrote |

**Each of these that writes (`receive_ops`, `merge_snapshot_page`, `adopt_snapshot`, `trim_acked`, `rebirth`, `cut_fork`, and `check_peer` when it stores a restore) runs as one transaction, and fails if one is open.** On error nothing it would have changed is kept, with one exception: a detected restore is saved, because refusing local writes from then on is the point of detecting it.

`receive_ops` fails with `SyncError::Log` for a gap, a conflict or a fork, `InvalidChange` for an op that can't be decoded or holds another stamp than its own, and `SchemaMismatch` for a table or column this database doesn't have, or a value of another type. DDL isn't replicated, so every replica runs the same migrations. `Applied` reports the rows changed, for a change feed.

### How a transport uses it

Pulling from a peer:

```rust
loop {
    me.check_peer(&peer.vector())?;               // a restore of mine shows here
    peer.check_pull(&me.vector())?;               // a fork of theirs shows here
    match peer.ops_since(&me.vector(), 500) {
        Pull::Ops { ops, complete } => {
            me.receive_ops(ops)?;
            if complete { break; }
        }
        Pull::Snapshot => {
            let vector = peer.vector();           // BEFORE the first page
            let mut after = None;
            loop {
                let page = peer.snapshot_page(after.as_ref(), 500)?;
                me.merge_snapshot_page(&page)?;
                after = page.next;
                if after.is_none() { break; }
            }
            me.adopt_snapshot(&vector)?;
        }
    }
}
```

The snapshot pages carry the peer's rows with their real stamps, so merging them is the same CRDT merge. The vector is taken before the first page because the peer may write between pages, and then holds more than the vector says. That is safe: those ops arrive by the next ordinary pull, and merging twice changes nothing.

**Trimming.** Now and then call `trim_acked(&[vector of every peer], keep_ops)`. Per origin it drops the ops up to the smaller of what every peer holds and the head minus `keep_ops`. A peer that later needs a dropped op gets `Pull::Snapshot`. A peer missing an origin entirely holds none of it, so nothing from that origin goes.

**A restored replica.** If a machine is restored from a backup and writes before syncing, another copy of its replica ID has issued ops it doesn't have. `check_peer` sees the peer hold ops of its own origin that it doesn't, or a different op at a seq both hold, and returns `LogError::Restored`. It saves that, and local writes to replicated tables fail from then on, across reopens. Recovery:

1. `rebirth()` gives this replica a new ID and accepts writes again. The old ID stays as an origin that no longer writes.
2. `cut_fork(old_id, Some(&their_ops_of_old_id))` drops this replica's ops of the old origin from the first one that disagrees with the peer's. What only those ops wrote stays in the rows. `cut_fork` writes it again under a fresh stamp (from the new ID, so call `rebirth` first), which returns the count. Peers get it as a new op.
3. Pull from the peer, then let it pull from this replica.

Another origin forked (`LogError::Forked`, two replicas share an ID) is cut the same way, without `rebirth`. If the peer no longer holds the ops (`theirs` is `None`), the whole run is dropped and the peer's history follows from its snapshot.

## Tradeoffs accepted

- **No UNIQUE besides the PRIMARY KEY on a replicated table.** A merge can't keep a unique value. Kura's unique image names, with their `name-<hash>` clash rule, stay in the application. This is the biggest gap before Kura could move onto it.
- **DDL isn't replicated.** An op for an unknown table or column fails the whole pull with `SchemaMismatch`, and nothing is stored. A tolerant mode (store and relay, apply later) can come later.
- **A commit syncs by default.** One `F_FULLFSYNC` per autocommit statement on macOS and iOS costs milliseconds. Batch in `BEGIN … COMMIT`, or call `set_synchronous(false)`. Measurements are in [the roadmap](../roadmap.md).
- **Dead tuples and tombstones are never reclaimed.** There is no VACUUM, which was already so. A deleted row stays, and so does every removed set element: collecting them needs causal stability, which this doesn't have.
- **44-byte stamps and an 8 KB row.** No TOAST. A row with many LWW columns or a heavily edited set fails with "does not fit in a page". Interning replica IDs (4 bytes in place of 32) would bring a stamp to 16 bytes.
- **The op log lives in memory** between trims, and an in-memory database holds committed pages twice.
- **One process per data directory** (`LOCK`), and one session per `Database`. There are no concurrent readers.
- **No migration.** The on-disk format changed (the WAL, `__columns__.lww`, the system tables). Delete old data directories, as the roadmap says.
- **A wandering clock isn't simulated in the tests.** The clock reads the system time directly, with no injection point.

## Alternatives considered

- **ARIES** (undo and redo, LSNs, compensation records). It is only needed to let dirty pages reach the data files before commit. Spilling to the log gets the same without an undo log.
- **A logical WAL.** Replaying B+tree splits deterministically is hard, and physical images are idempotent.
- **Shadow paging or copy-on-write.** It needs a page table.
- **Using scuttle-sync's `LwwSet` in the row.** A set stored per element in the row's encoding does the same thing and lets one tuple hold the whole row.
- **Ops as the WAL.** A checkpoint truncates the WAL, and ops must outlive it.

## Open questions and risks

- A row with a large set will meet the 8 KB limit before any other limit. An overflow page type would fix it.
- Stamps are 44 bytes of which 32 are the same replica ID almost every time.
- `trim_acked` needs the transport to know every peer's vector. A peer that never reports blocks trimming.
- A trim that leaves a peer out can lose writes for good. If a restored replica wrote, and its forked ops are trimmed everywhere before the restore is caught, `cut_fork` has nothing to write again, and the replicas that took the fork keep values the others never get. The convergence test found this when it trimmed by only some peers.
