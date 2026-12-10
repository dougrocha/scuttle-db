//! `__replica__`: this replica's ID, its clock, and whether a restore was detected.

use miette::Result;
use scuttle_sync::{Clock, OpLog, ReplicaId, Stamp};

use crate::{
    DatabaseError, Value,
    db::{database::Database, table::index::IndexKey},
    sync::{REPLICA, SyncError},
};

impl Database {
    /// Gives the database a replica ID and a clock, if it has none yet. Runs in the
    /// transaction that creates the first replicated table.
    pub(crate) fn ensure_replica(&mut self) -> Result<()> {
        if self.sync.log.is_some() {
            return Ok(());
        }
        let me = ReplicaId::random();
        self.sync.clock = Some(Clock::new(me));
        self.sync.log = Some(OpLog::new(me));
        self.mark_sync_dirty();
        self.write_replica()
    }

    /// The stamp of the open transaction's replicated writes, taken from the clock at
    /// the first.
    ///
    /// # Errors
    ///
    /// Fails once a restore was detected, until [`Database::rebirth`]: a stamp or op
    /// issued now could repeat one the other copy of this replica already issued.
    pub(crate) fn txn_stamp(&mut self) -> Result<Stamp> {
        let txn = self.txn.as_ref().expect("writes run in a transaction");
        if let Some(stamp) = txn.stamp {
            return Ok(stamp);
        }
        let log = self
            .sync
            .log
            .as_ref()
            .expect("a replicated table has a replica");
        if log.is_restored() {
            let error = scuttle_sync::next_local_seq(0, true).expect_err("restored");
            return Err(SyncError::from(error).into());
        }
        let clock = self.sync.clock.as_mut().expect("loaded with the log");
        let stamp = clock.tick(now_ms());
        self.sync.clock_dirty = true;
        self.txn.as_mut().expect("checked above").stamp = Some(stamp);
        Ok(stamp)
    }

    /// Notes that the open transaction wrote the row of `table` keyed `key`, so the
    /// commit logs an op for it.
    pub(crate) fn note_touched(&mut self, table: &str, key: &Value) -> Result<()> {
        let schema = &self.catalog.table(table)?.schema;
        let key_column = schema.key_column().expect("a replicated table has a key");
        let data_type = schema.columns[key_column].data_type;
        let index_key = IndexKey::for_column(&data_type, key)
            .ok_or_else(|| DatabaseError::TypeMismatch(format!("{key} is not a key of {table}")))?;
        let mut encoded = Vec::new();
        index_key.encode(&mut encoded);

        let txn = self.txn.as_mut().expect("writes run in a transaction");
        txn.touched
            .insert((table.to_string(), encoded), key.clone());
        Ok(())
    }

    /// Notes the clock passed `stamp`, so the next local stamp comes after it.
    pub(crate) fn observe(&mut self, stamp: &Stamp) {
        if let Some(clock) = &mut self.sync.clock {
            clock.observe_at(stamp, now_ms());
            self.sync.clock_dirty = true;
        }
    }

    /// Writes the `__replica__` row as memory holds it.
    pub(crate) fn write_replica(&mut self) -> Result<()> {
        let (Some(log), Some(clock)) = (&self.sync.log, &self.sync.clock) else {
            return Ok(());
        };
        let mut stamp = Vec::new();
        crate::db::table::stamped::encode_stamp(clock.last(), &mut stamp);
        let row = vec![
            Value::Bytes(log.me().as_bytes().to_vec()),
            Value::Bytes(stamp),
            Value::Bool(log.is_restored()),
        ];
        self.delete_system_rows(REPLICA, |_| true)?;
        self.append_system_row(REPLICA, row)?;
        self.sync.clock_dirty = false;
        Ok(())
    }
}

/// Milliseconds since 1970 by the system clock, which `web_time` reads in a browser too.
fn now_ms() -> u64 {
    web_time::SystemTime::now()
        .duration_since(web_time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}
