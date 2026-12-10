//! Writes to replicated tables, the ones with `LWW` columns.
//!
//! A row is never removed or overwritten in place. Each write merges into the row's
//! stamped state (see [`StampedRow`]) and stores the result as a new tuple version,
//! as UPDATE does for any table. A DELETE only clears the row's `present` register, so
//! the row stays as a tombstone: hidden from queries, still found by its key, so a later
//! INSERT revives it and a remote edit still merges into it.
//!
//! Every local write of one transaction carries the transaction's stamp and notes the
//! row, so the commit logs one op per row written.

use std::collections::BTreeSet;

use miette::Result;

use crate::{
    DatabaseError, Value,
    db::{
        database::Database,
        table::{
            cursor::fetch_stamped,
            index::{Ctid, KeyRange},
            row::Row,
            stamped::{RowDelta, StampedRow},
        },
    },
    sync::SyncError,
};

impl Database {
    /// Inserts `rows`. A key held by a deleted row brings that row back with the new
    /// values, and a set starts over with only the elements listed.
    pub(crate) fn insert_replicated(&mut self, table_name: &str, rows: Vec<Row>) -> Result<()> {
        let key_column = self.key_column(table_name)?;
        let mut replacing = BTreeSet::new();
        let mut writes = Vec::with_capacity(rows.len());
        for row in &rows {
            let key = &row.values[key_column];
            let found = self.find_stamped(table_name, key)?;
            match &found {
                Some((ctid, stored)) if !stored.visible() => {
                    replacing.insert(*ctid);
                }
                _ => {}
            }
            writes.push(found);
        }
        // A live row with the key is a duplicate. Its tombstone isn't
        self.check_unique(table_name, &rows, &replacing)?;

        let stamp = self.txn_stamp()?;
        let schema = self.catalog.table(table_name)?.schema.clone();
        for (row, found) in rows.into_iter().zip(writes) {
            let key = row.values[key_column].clone();
            let (old, mut stored) = match found {
                Some((ctid, stored)) => (Some((ctid, stored.clone())), stored),
                None => (None, StampedRow::unwritten(&schema, key.clone())),
            };
            stored.insert(&row.values, stamp);
            self.write_stamped(table_name, old, &stored)?;
            self.note_touched(table_name, &key)?;
        }
        Ok(())
    }

    /// Updates each row at its ctid to its new values. Only the columns that change are
    /// written, and a row that doesn't change isn't written at all.
    pub(crate) fn update_replicated(
        &mut self,
        table_name: &str,
        updates: Vec<(Ctid, Row)>,
    ) -> Result<()> {
        self.rewrite(table_name, updates, |stored, values, stamp| {
            stored.update(values, stamp);
        })
    }

    /// Deletes the rows at `ctids`, leaving tombstones.
    pub(crate) fn delete_replicated(&mut self, table_name: &str, ctids: Vec<Ctid>) -> Result<()> {
        let updates = ctids.into_iter().map(|ctid| (ctid, Row::new(Vec::new())));
        self.rewrite(table_name, updates.collect(), |stored, _, stamp| {
            stored.delete(stamp);
        })
    }

    fn rewrite(
        &mut self,
        table_name: &str,
        updates: Vec<(Ctid, Row)>,
        write: impl Fn(&mut StampedRow, &[Value], scuttle_sync::Stamp),
    ) -> Result<()> {
        let schema = self.catalog.table(table_name)?.schema.clone();
        let stamp = self.txn_stamp()?;
        for (ctid, row) in updates {
            let old = fetch_stamped(&mut self.pool, table_name, &schema, ctid)?
                .ok_or_else(|| miette::miette!("row {ctid:?} of {table_name} is gone"))?;
            let mut stored = old.clone();
            write(&mut stored, &row.values, stamp);
            if stored != old {
                let key = stored.key().clone();
                self.write_stamped(table_name, Some((ctid, old)), &stored)?;
                self.note_touched(table_name, &key)?;
            }
        }
        Ok(())
    }

    /// Merges a change from another replica, or a snapshot row, into the row it names.
    /// Returns whether the row changed.
    ///
    /// # Errors
    ///
    /// [`SyncError::SchemaMismatch`] if this database has no such replicated table, or
    /// the change names a column it doesn't have or holds a value of another type.
    pub(crate) fn apply_delta(&mut self, delta: &RowDelta) -> Result<bool, SyncError> {
        let mismatch =
            |reason: &str| SyncError::SchemaMismatch(format!("table {}: {reason}", delta.table));
        let table = self
            .catalog
            .table(&delta.table)
            .map_err(|_| mismatch("no such table"))?;
        if !table.schema.is_replicated() {
            return Err(mismatch("not a replicated table"));
        }
        let schema = table.schema.clone();
        let key_column = schema.key_column().expect("a replicated table has a key");
        if delta.key == Value::Null {
            return Err(mismatch("a NULL key"));
        }
        delta
            .key
            .is_compatible_with(&schema.columns[key_column].data_type)
            .map_err(|reason| mismatch(&reason))?;

        let (old, mut stored) = match self.find_stamped(&delta.table, &delta.key)? {
            Some((ctid, stored)) => (Some((ctid, stored.clone())), stored),
            None => (None, StampedRow::unwritten(&schema, delta.key.clone())),
        };
        let changed = stored.merge_from(&schema, delta)?;
        if changed {
            self.write_stamped(&delta.table, old, &stored)?;
        }
        Ok(changed)
    }

    /// The row of `table_name` keyed `key`, deleted or not, and where it is stored.
    pub(crate) fn find_stamped(
        &mut self,
        table_name: &str,
        key: &Value,
    ) -> Result<Option<(Ctid, StampedRow)>> {
        let table = self.catalog.table(table_name)?;
        let key_column = self.key_column(table_name)?;
        let index = table
            .indexes
            .iter()
            .find(|index| index.column == key_column && index.unique)
            .expect("a replicated table's key has its index");
        let Some(key) = index.key_for(key) else {
            return Ok(None);
        };

        let mut ctids = index.scan(&index.range(vec![KeyRange::point(key)]), false);
        let Some(ctid) = ctids.next(&mut self.pool)? else {
            return Ok(None);
        };
        let row = fetch_stamped(&mut self.pool, table_name, &table.schema, ctid)?
            .ok_or_else(|| miette::miette!("the key index of {table_name} points at a gap"))?;
        Ok(Some((ctid, row)))
    }

    /// Stores `row` as a new tuple version, replacing `old`.
    pub(crate) fn write_stamped(
        &mut self,
        table_name: &str,
        old: Option<(Ctid, StampedRow)>,
        row: &StampedRow,
    ) -> Result<()> {
        if let Some((ctid, old)) = old {
            self.delete_row(table_name, ctid, &old.values())?;
        }
        let encoded = row.encode(&self.catalog.table(table_name)?.schema);
        self.append_encoded(table_name, &encoded, &row.values())
            .map(|_| ())
    }

    fn key_column(&self, table_name: &str) -> Result<usize, DatabaseError> {
        let schema = &self.catalog.table(table_name)?.schema;
        schema
            .key_column()
            .ok_or_else(|| DatabaseError::InvalidQuery(format!("{table_name} has no key")))
    }
}
