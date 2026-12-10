//! The op log: held in memory as an [`OpLog`], stored in `__ops__` and `__op_bases__`.
//!
//! The log in memory is loaded once when the database opens. Every change to it writes
//! the same change to the tables in the same transaction, and a rollback loads it again.

use std::collections::BTreeMap;

use miette::{Result, miette};
use scuttle_sync::{Clock, Digest, Head, LogParts, Op, OpLog, ReplicaId, RunParts, Stamp};

use crate::{
    Value,
    db::{
        database::Database,
        table::{
            cursor::TableCursor,
            index::Ctid,
            row::Row,
            stamped::{decode_stamp, encode_stamp},
        },
        transaction::Txn,
    },
    sync::{BASES, OPS, REPLICA, change::Change},
};

impl Database {
    /// Loads the replica's ID, clock and op log from their tables.
    pub(crate) fn load_sync(&mut self) -> Result<()> {
        let Some(replica) = self.system_rows(REPLICA)?.into_iter().next() else {
            self.sync = Default::default();
            return Ok(());
        };
        let [Value::Bytes(me), Value::Bytes(clock), Value::Bool(restored)] = &replica.1.values[..]
        else {
            return Err(corrupt(REPLICA));
        };
        let me = ReplicaId::from_bytes(me.as_slice().try_into().map_err(|_| corrupt(REPLICA))?);
        let clock = decode_stamp(&mut clock.as_slice())?;

        let mut runs = BTreeMap::<ReplicaId, RunParts<Change>>::new();
        for (_, row) in self.system_rows(BASES)? {
            let [origin, Value::Int64(seq), stamp, content] = &row.values[..] else {
                return Err(corrupt(BASES));
            };
            let origin = replica_id(origin, BASES)?;
            let head = Head {
                seq: *seq as u64,
                stamp: stamp_of(stamp, BASES)?,
                content: Digest::from_bytes(bytes32(content, BASES)?),
            };
            run_of(&mut runs, origin).base = Some(head);
        }
        for (_, row) in self.system_rows(OPS)? {
            let [origin, Value::Int64(seq), stamp, prev, Value::Bytes(body)] = &row.values[..]
            else {
                return Err(corrupt(OPS));
            };
            let origin = replica_id(origin, OPS)?;
            run_of(&mut runs, origin).ops.push(Op {
                origin,
                seq: *seq as u64,
                stamp: stamp_of(stamp, OPS)?,
                prev: Digest::from_bytes(bytes32(prev, OPS)?),
                body: Change(body.clone()),
            });
        }
        for run in runs.values_mut() {
            run.ops.sort_by_key(|op| op.seq);
        }

        let log = OpLog::from_parts(LogParts {
            me,
            restored: *restored,
            runs: runs.into_values().collect(),
        })
        .map_err(|error| miette!("{error}"))?;
        self.sync.log = Some(log);
        self.sync.clock = Some(Clock::resume(clock));
        self.sync.clock_dirty = false;
        Ok(())
    }

    /// Writes an op for every replicated row the transaction touched, and the clock if
    /// it moved. Runs just before the commit, in the same transaction.
    pub(crate) fn sync_before_commit(&mut self) -> Result<()> {
        let txn = self.txn.as_mut().expect("a transaction is committing");
        if let Some(stamp) = txn.stamp {
            let touched = std::mem::take(&mut txn.touched);
            for ((table, _), key) in touched {
                // A table dropped since is gone from every replica's point of view
                let Ok(table_def) = self.catalog.table(&table) else {
                    continue;
                };
                let schema = table_def.schema.clone();
                let Some((_, row)) = self.find_stamped(&table, &key)? else {
                    continue;
                };
                let delta = row.delta_at(&schema, &table, stamp);
                if !delta.is_empty() {
                    self.append_op(stamp, Change::encode(&delta))?;
                }
            }
        }
        if self.sync.clock_dirty {
            self.write_replica()?;
        }
        Ok(())
    }

    /// Loads again what a rolled back transaction changed in memory. The clock never
    /// goes back: a stamp skipped is harmless, a stamp issued twice is not.
    pub(crate) fn sync_after_rollback(&mut self, txn: &Txn) -> Result<()> {
        if !txn.sync_dirty {
            return Ok(());
        }
        let clock = self.sync.clock.take();
        self.load_sync()?;
        if let (Some(kept), Some(loaded)) = (clock, &mut self.sync.clock)
            && kept.replica() == loaded.replica()
            && kept.last() > loaded.last()
        {
            *loaded = kept;
            self.sync.clock_dirty = true;
        }
        Ok(())
    }

    /// Notes that the open transaction changes the op log, so a rollback reloads it.
    pub(crate) fn mark_sync_dirty(&mut self) {
        self.txn.as_mut().expect("runs in a transaction").sync_dirty = true;
    }

    /// Appends a local op to the log and to `__ops__`.
    fn append_op(&mut self, stamp: Stamp, body: Change) -> Result<()> {
        self.mark_sync_dirty();
        let log = self
            .sync
            .log
            .as_mut()
            .expect("a replicated table has a replica");
        let op = log
            .append(stamp, body)
            .map_err(crate::sync::SyncError::from)?
            .clone();
        self.store_op(&op)
    }

    /// Adds `op` to `__ops__`.
    pub(crate) fn store_op(&mut self, op: &Op<Change>) -> Result<()> {
        let row = vec![
            Value::Bytes(op.origin.as_bytes().to_vec()),
            Value::Int64(op.seq as i64),
            stamp_value(op.stamp),
            Value::Bytes(op.prev.as_bytes().to_vec()),
            Value::Bytes(op.body.0.clone()),
        ];
        self.append_system_row(OPS, row)
    }

    /// Deletes the stored ops of `origin` that `remove` picks by seq.
    pub(crate) fn delete_ops(
        &mut self,
        origin: ReplicaId,
        remove: impl Fn(u64) -> bool,
    ) -> Result<()> {
        let origin = Value::Bytes(origin.as_bytes().to_vec());
        self.delete_system_rows(OPS, |row| {
            row.values[0] == origin
                && matches!(row.values[1], Value::Int64(seq) if remove(seq as u64))
        })
    }

    /// Stores `base` as the newest op of `origin` below its floor, or none.
    pub(crate) fn store_base(&mut self, origin: ReplicaId, base: Option<Head>) -> Result<()> {
        let id = Value::Bytes(origin.as_bytes().to_vec());
        self.delete_system_rows(BASES, |row| row.values[0] == id)?;
        let Some(head) = base else {
            return Ok(());
        };
        let row = vec![
            id,
            Value::Int64(head.seq as i64),
            stamp_value(head.stamp),
            Value::Bytes(head.content.as_bytes().to_vec()),
        ];
        self.append_system_row(BASES, row)
    }

    /// Every row of one of the database's own tables, with where it is stored.
    pub(crate) fn system_rows(&mut self, table: &str) -> Result<Vec<(Ctid, Row)>> {
        let schema = self.catalog.table(table)?.schema.clone();
        let mut rows = Vec::new();
        let mut cursor = TableCursor::open(&mut self.pool, table.to_string(), schema);
        while cursor.read_next_page(&mut self.pool, |page_id, item_id, row| {
            rows.push(((page_id, item_id), row));
            Ok(())
        })? {}
        Ok(rows)
    }

    pub(crate) fn append_system_row(&mut self, table: &str, values: Vec<Value>) -> Result<()> {
        self.append_row(table, Row::new(values)).map(|_| ())
    }

    pub(crate) fn delete_system_rows(
        &mut self,
        table: &str,
        matches: impl Fn(&Row) -> bool,
    ) -> Result<()> {
        for (ctid, row) in self.system_rows(table)? {
            if matches(&row) {
                self.delete_row(table, ctid, &row)?;
            }
        }
        Ok(())
    }
}

fn run_of(
    runs: &mut BTreeMap<ReplicaId, RunParts<Change>>,
    origin: ReplicaId,
) -> &mut RunParts<Change> {
    runs.entry(origin).or_insert_with(|| RunParts {
        origin,
        base: None,
        ops: Vec::new(),
    })
}

fn stamp_value(stamp: Stamp) -> Value {
    let mut bytes = Vec::new();
    encode_stamp(stamp, &mut bytes);
    Value::Bytes(bytes)
}

fn stamp_of(value: &Value, table: &str) -> Result<Stamp> {
    match value {
        Value::Bytes(bytes) => decode_stamp(&mut bytes.as_slice()),
        _ => Err(corrupt(table)),
    }
}

fn bytes32(value: &Value, table: &str) -> Result<[u8; 32]> {
    match value {
        Value::Bytes(bytes) => bytes.as_slice().try_into().map_err(|_| corrupt(table)),
        _ => Err(corrupt(table)),
    }
}

fn replica_id(value: &Value, table: &str) -> Result<ReplicaId> {
    bytes32(value, table).map(ReplicaId::from_bytes)
}

fn corrupt(table: &str) -> miette::Report {
    miette!("Corrupt replication state: a row of {table} doesn't make sense")
}
