//! Rows of replicated tables, with the stamp of the write behind every value.
//!
//! A replicated table's tuple, after the usual null bitmap:
//!
//! ```text
//! present   u8 (0/1) + stamp              whether the row exists, an Lww<bool>
//! then each column, in schema order:
//!   PRIMARY KEY     the value, as in any table
//!   LWW scalar      the value (nothing when NULL, as the bitmap says) + stamp
//!   LWW SET<TEXT>   u32 count, then each element in byte order, removed ones too:
//!                   u32 length, UTF-8 bytes, u8 present, stamp
//! stamp = wall_ms u64 ‖ counter u32 ‖ replica [u8; 32]
//! ```
//!
//! Every register is a [`Lww`], so merging a [`RowDelta`] from any replica, in any
//! order and any number of times, leaves every replica with the same row.

use std::collections::{BTreeMap, BTreeSet};

use miette::{Result, miette};
use scuttle_sync::{Lww, Merge, ReplicaId, Stamp};

use crate::{
    DataType, Value,
    db::{
        null_bitmap::NullBitmap,
        table::{
            row::Row,
            schema::{Schema, decode_bytes, decode_value, encode_bytes, encode_value, take},
        },
    },
    storage::spill::encode_values,
    sync::SyncError,
};

/// The stamp of a value never written. No clock issues it, so any real write beats it.
pub(crate) const ZERO: Stamp = Stamp::new(0, 0, ReplicaId::from_bytes([0; 32]));

/// A replicated row as stored: whether it exists, and each column with its stamps.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct StampedRow {
    pub present: Lww<bool>,
    pub cells: Vec<Cell>,
}

/// One column of a [`StampedRow`], in schema order.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Cell {
    /// The PRIMARY KEY, the row's identity on every replica. It is never written again.
    Key(Value),
    Scalar(Lww<CellValue>),

    /// A set as scuttle-sync's `LwwSet` holds it: each element ever written, present
    /// or removed, with the stamp of its last write.
    Set(BTreeMap<String, Lww<bool>>),
}

/// A value [`Lww`] can order. Two writes under one stamp go to the larger value, so
/// values are compared by their encoding, which every replica computes the same way.
#[derive(Debug, Clone)]
pub(crate) struct CellValue(pub Value);

impl CellValue {
    fn encoded(&self) -> Vec<u8> {
        let mut out = Vec::new();
        encode_values(std::slice::from_ref(&self.0), &mut out);
        out
    }
}

impl PartialEq for CellValue {
    fn eq(&self, other: &Self) -> bool {
        self.encoded() == other.encoded()
    }
}

impl Eq for CellValue {}

impl PartialOrd for CellValue {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CellValue {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.encoded().cmp(&other.encoded())
    }
}

/// What one transaction or one snapshot row changes in a row: the key, and only the
/// registers it writes, each with its stamp.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RowDelta {
    pub table: String,
    pub key: Value,
    pub present: Option<Lww<bool>>,
    pub cells: Vec<(String, CellDelta)>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum CellDelta {
    Scalar(Lww<CellValue>),
    Set(Vec<(String, Lww<bool>)>),
}

impl RowDelta {
    pub(crate) fn is_empty(&self) -> bool {
        self.present.is_none() && self.cells.is_empty()
    }

    /// Every stamp the delta holds.
    pub(crate) fn stamps(&self) -> impl Iterator<Item = Stamp> + '_ {
        let cells = self.cells.iter().flat_map(|(_, cell)| match cell {
            CellDelta::Scalar(lww) => vec![lww.stamp()],
            CellDelta::Set(elements) => elements.iter().map(|(_, lww)| lww.stamp()).collect(),
        });
        self.present.iter().map(Lww::stamp).chain(cells)
    }
}

impl StampedRow {
    /// The row keyed `key` before anything was written to it: absent, with every column
    /// NULL or empty and stamped [`ZERO`].
    pub(crate) fn unwritten(schema: &Schema, key: Value) -> Self {
        let key_column = schema.key_column();
        let cells = schema
            .columns
            .iter()
            .enumerate()
            .map(|(position, column)| {
                if Some(position) == key_column {
                    Cell::Key(key.clone())
                } else if column.data_type == DataType::TextSet {
                    Cell::Set(BTreeMap::new())
                } else {
                    Cell::Scalar(Lww::new(CellValue(Value::Null), ZERO))
                }
            })
            .collect();
        Self {
            present: Lww::new(false, ZERO),
            cells,
        }
    }

    /// Whether the row exists, so queries see it.
    pub(crate) fn visible(&self) -> bool {
        *self.present.value()
    }

    pub(crate) fn key(&self) -> &Value {
        self.cells
            .iter()
            .find_map(|cell| match cell {
                Cell::Key(key) => Some(key),
                _ => None,
            })
            .expect("a replicated row has a key")
    }

    /// The row's plain values, as queries see them. A set holds its present elements.
    pub(crate) fn values(&self) -> Row {
        Row::new(
            self.cells
                .iter()
                .map(|cell| match cell {
                    Cell::Key(key) => key.clone(),
                    Cell::Scalar(lww) => lww.value().0.clone(),
                    Cell::Set(elements) => Value::TextSet(
                        elements
                            .iter()
                            .filter(|(_, lww)| *lww.value())
                            .map(|(element, _)| element.clone())
                            .collect(),
                    ),
                })
                .collect(),
        )
    }

    /// An INSERT of `values` at `stamp`: the row exists and every column holds its
    /// value in `values`, written at `stamp` even when it already did. A set gains the
    /// elements listed and loses the others.
    pub(crate) fn insert(&mut self, values: &[Value], stamp: Stamp) {
        overwrite(&mut self.present, true, stamp);
        for (cell, value) in self.cells.iter_mut().zip(values) {
            cell.write(value, stamp, true);
        }
    }

    /// An UPDATE to `values` at `stamp`. Only the columns that change are written, so
    /// the others keep their stamps, and a set writes only the elements that differ.
    pub(crate) fn update(&mut self, values: &[Value], stamp: Stamp) {
        for (cell, value) in self.cells.iter_mut().zip(values) {
            cell.write(value, stamp, false);
        }
    }

    /// A DELETE at `stamp`. The values stay, hidden, so a later write can bring the row
    /// back and a remote edit to it still merges.
    pub(crate) fn delete(&mut self, stamp: Stamp) {
        overwrite(&mut self.present, false, stamp);
    }

    /// The registers written exactly at `stamp`: what the transaction that took it
    /// changed, for its op.
    pub(crate) fn delta_at(&self, schema: &Schema, table: &str, stamp: Stamp) -> RowDelta {
        self.delta(schema, table, |at| at == stamp)
    }

    /// Every register ever written, for a snapshot.
    pub(crate) fn full_delta(&self, schema: &Schema, table: &str) -> RowDelta {
        self.delta(schema, table, |at| at != ZERO)
    }

    fn delta(&self, schema: &Schema, table: &str, keep: impl Fn(Stamp) -> bool) -> RowDelta {
        let mut cells = Vec::new();
        for (cell, column) in self.cells.iter().zip(&schema.columns) {
            let delta = match cell {
                Cell::Key(_) => continue,
                Cell::Scalar(lww) if keep(lww.stamp()) => CellDelta::Scalar(lww.clone()),
                Cell::Scalar(_) => continue,
                Cell::Set(elements) => {
                    let written: Vec<(String, Lww<bool>)> = elements
                        .iter()
                        .filter(|(_, lww)| keep(lww.stamp()))
                        .map(|(element, lww)| (element.clone(), lww.clone()))
                        .collect();
                    if written.is_empty() {
                        continue;
                    }
                    CellDelta::Set(written)
                }
            };
            cells.push((column.name.clone(), delta));
        }
        RowDelta {
            table: table.to_string(),
            key: self.key().clone(),
            present: keep(self.present.stamp()).then(|| self.present.clone()),
            cells,
        }
    }

    /// Merges `delta`, from this replica or another. Returns whether the row changed.
    ///
    /// # Errors
    ///
    /// [`SyncError::SchemaMismatch`] if the delta names a column this table doesn't
    /// have, writes the key, or holds a value of another type. Nothing is merged then.
    pub(crate) fn merge_from(
        &mut self,
        schema: &Schema,
        delta: &RowDelta,
    ) -> Result<bool, SyncError> {
        let mut positions = Vec::with_capacity(delta.cells.len());
        for (name, cell) in &delta.cells {
            let mismatch = |reason: &str| {
                SyncError::SchemaMismatch(format!("column {name} of {}: {reason}", delta.table))
            };
            let position = schema
                .get_column_index(name)
                .ok_or_else(|| mismatch("no such column"))?;
            match (&self.cells[position], cell) {
                (Cell::Scalar(_), CellDelta::Scalar(lww)) => lww
                    .value()
                    .0
                    .is_compatible_with(&schema.columns[position].data_type)
                    .map_err(|reason| mismatch(&reason))?,
                (Cell::Set(_), CellDelta::Set(_)) => {}
                (Cell::Key(_), _) => return Err(mismatch("the key is never written")),
                _ => return Err(mismatch("a set written as a value, or a value as a set")),
            }
            positions.push(position);
        }

        let mut changed = delta
            .present
            .as_ref()
            .is_some_and(|present| self.present.merge_from(present));
        for (position, (_, cell)) in positions.into_iter().zip(&delta.cells) {
            changed |= match (&mut self.cells[position], cell) {
                (Cell::Scalar(mine), CellDelta::Scalar(theirs)) => mine.merge_from(theirs),
                (Cell::Set(mine), CellDelta::Set(theirs)) => {
                    theirs.iter().fold(false, |changed, (element, lww)| {
                        let merged = match mine.get_mut(element) {
                            Some(held) => held.merge_from(lww),
                            None => mine.insert(element.clone(), lww.clone()).is_none(),
                        };
                        changed | merged
                    })
                }
                _ => unreachable!("checked above"),
            };
        }
        Ok(changed)
    }

    /// Writes again, at `stamp`, every register `delta` names that still holds the write
    /// stamped `cut`, keeping its value. Returns how many it wrote.
    ///
    /// For an op cut from the log: its values stay in the row, and writing them again
    /// as a new local write sends them to peers as a new op.
    pub(crate) fn reassert(
        &mut self,
        schema: &Schema,
        delta: &RowDelta,
        cut: Stamp,
        stamp: Stamp,
    ) -> usize {
        let again = |lww: &mut Lww<bool>| {
            let hit = lww.stamp() == cut;
            if hit {
                overwrite(lww, *lww.value(), stamp);
            }
            usize::from(hit)
        };
        let mut written = 0;
        if delta.present.is_some() {
            written += again(&mut self.present);
        }
        for (name, cell) in &delta.cells {
            let Some(position) = schema.get_column_index(name) else {
                continue;
            };
            match (&mut self.cells[position], cell) {
                (Cell::Scalar(lww), CellDelta::Scalar(_)) if lww.stamp() == cut => {
                    let value = lww.value().clone();
                    overwrite(lww, value, stamp);
                    written += 1;
                }
                (Cell::Set(elements), CellDelta::Set(cut_elements)) => {
                    for (element, _) in cut_elements {
                        if let Some(lww) = elements.get_mut(element) {
                            written += again(lww);
                        }
                    }
                }
                _ => {}
            }
        }
        written
    }

    /// The tuple stored for this row. See the module docs for the layout.
    pub(crate) fn encode(&self, schema: &Schema) -> Vec<u8> {
        let mut bitmap = NullBitmap::new(self.cells.len());
        for (i, cell) in self.cells.iter().enumerate() {
            if matches!(cell, Cell::Scalar(lww) if lww.value().0 == Value::Null) {
                bitmap.set_null(i);
            }
        }

        let mut bytes = bitmap.bytes;
        bytes.push(u8::from(*self.present.value()));
        encode_stamp(self.present.stamp(), &mut bytes);
        for (cell, column) in self.cells.iter().zip(&schema.columns) {
            match cell {
                Cell::Key(key) => encode_value(column.data_type, key, &mut bytes),
                Cell::Scalar(lww) => {
                    encode_value(column.data_type, &lww.value().0, &mut bytes);
                    encode_stamp(lww.stamp(), &mut bytes);
                }
                Cell::Set(elements) => {
                    bytes.extend_from_slice(&(elements.len() as u32).to_le_bytes());
                    for (element, lww) in elements {
                        encode_bytes(element.as_bytes(), &mut bytes);
                        bytes.push(u8::from(*lww.value()));
                        encode_stamp(lww.stamp(), &mut bytes);
                    }
                }
            }
        }
        bytes
    }

    /// Reads a tuple [`StampedRow::encode`] wrote.
    pub(crate) fn decode(schema: &Schema, bytes: &[u8]) -> Result<Self> {
        let bitmap = NullBitmap::from_bytes(bytes, schema.columns.len())?;
        let mut rest = &bytes[bitmap.bytes.len()..];
        let present = Lww::new(decode_flag(&mut rest)?, decode_stamp(&mut rest)?);

        let key_column = schema.key_column();
        let mut cells = Vec::with_capacity(schema.columns.len());
        for (position, column) in schema.columns.iter().enumerate() {
            cells.push(if Some(position) == key_column {
                Cell::Key(decode_value(column.data_type, &mut rest)?)
            } else if column.data_type == DataType::TextSet {
                let count = u32::from_le_bytes(take(&mut rest, "set length")?);
                let mut elements = BTreeMap::new();
                for _ in 0..count {
                    let element = String::from_utf8(decode_bytes(&mut rest, "set element")?)
                        .map_err(|_| miette!("Invalid UTF-8 sequence"))?;
                    let lww = Lww::new(decode_flag(&mut rest)?, decode_stamp(&mut rest)?);
                    elements.insert(element, lww);
                }
                Cell::Set(elements)
            } else {
                let value = if bitmap.is_null(position) {
                    Value::Null
                } else {
                    decode_value(column.data_type, &mut rest)?
                };
                Cell::Scalar(Lww::new(CellValue(value), decode_stamp(&mut rest)?))
            });
        }
        if !rest.is_empty() {
            return Err(miette!("{} bytes left over after a row", rest.len()));
        }
        Ok(Self { present, cells })
    }
}

impl Cell {
    /// Writes `value` at `stamp`. Unless `all`, a column that doesn't change keeps its
    /// stamp, and a set writes only the elements that differ.
    fn write(&mut self, value: &Value, stamp: Stamp, all: bool) {
        match self {
            Cell::Key(_) => {}
            Cell::Scalar(lww) => {
                if all || lww.value().0 != *value {
                    overwrite(lww, CellValue(value.clone()), stamp);
                }
            }
            Cell::Set(elements) => {
                let wanted = match value {
                    Value::TextSet(wanted) => wanted.clone(),
                    _ => BTreeSet::new(),
                };
                for (element, lww) in elements.iter_mut() {
                    if *lww.value() && !wanted.contains(element) {
                        overwrite(lww, false, stamp);
                    }
                }
                for element in wanted {
                    let lww = elements
                        .entry(element)
                        .or_insert_with(|| Lww::new(false, ZERO));
                    if all || !*lww.value() {
                        overwrite(lww, true, stamp);
                    }
                }
            }
        }
    }
}

/// Writes `value` at `stamp` unless the register holds a newer write. A later write
/// in the same transaction, under the same stamp, replaces the earlier one.
fn overwrite<T>(lww: &mut Lww<T>, value: T, stamp: Stamp) {
    if stamp >= lww.stamp() {
        *lww = Lww::new(value, stamp);
    }
}

pub(crate) fn encode_stamp(stamp: Stamp, out: &mut Vec<u8>) {
    out.extend_from_slice(&stamp.wall_ms().to_le_bytes());
    out.extend_from_slice(&stamp.counter().to_le_bytes());
    out.extend_from_slice(stamp.replica().as_bytes());
}

pub(crate) fn decode_stamp(bytes: &mut &[u8]) -> Result<Stamp> {
    let wall_ms = u64::from_le_bytes(take(bytes, "stamp")?);
    let counter = u32::from_le_bytes(take(bytes, "stamp")?);
    let replica = ReplicaId::from_bytes(take(bytes, "stamp")?);
    Ok(Stamp::new(wall_ms, counter, replica))
}

pub(crate) fn decode_flag(bytes: &mut &[u8]) -> Result<bool> {
    match take(bytes, "flag")? {
        [0] => Ok(false),
        [1] => Ok(true),
        [other] => Err(miette!("Invalid flag byte {other}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ColumnConstraint, ColumnDef};

    fn schema() -> Schema {
        let lww = |name: &str, data_type| {
            let mut column = ColumnDef::no_constraints(name, data_type);
            column.lww = true;
            column
        };
        Schema::new(vec![
            ColumnDef::with_constraints("hash", DataType::Text, vec![ColumnConstraint::PrimaryKey]),
            lww("name", DataType::Text),
            lww("tags", DataType::TextSet),
            lww("size", DataType::Int64),
        ])
    }

    fn at(ms: u64, replica: u8) -> Stamp {
        Stamp::new(ms, 0, ReplicaId::from_bytes([replica; 32]))
    }

    fn set(elements: &[&str]) -> Value {
        Value::TextSet(elements.iter().map(|e| e.to_string()).collect())
    }

    fn row() -> StampedRow {
        StampedRow::unwritten(&schema(), Value::from("ab12"))
    }

    #[test]
    fn test_rows_round_trip_through_their_tuples() {
        let schema = schema();
        let mut written = row();
        written.insert(
            &[
                Value::from("ab12"),
                Value::Null,
                set(&["a", "b"]),
                Value::Int64(7),
            ],
            at(100, 1),
        );
        written.update(
            &[
                Value::from("ab12"),
                Value::from("cat"),
                set(&["b"]),
                Value::Int64(7),
            ],
            at(200, 2),
        );

        for row in [row(), written] {
            let bytes = row.encode(&schema);
            assert_eq!(StampedRow::decode(&schema, &bytes).unwrap(), row);
            for len in 0..bytes.len() {
                assert!(StampedRow::decode(&schema, &bytes[..len]).is_err());
            }
        }
    }

    #[test]
    fn test_an_unwritten_row_is_hidden_until_inserted() {
        let mut row = row();
        assert!(!row.visible());
        assert_eq!(row.present.stamp(), ZERO);

        row.insert(
            &[
                Value::from("ab12"),
                Value::from("cat"),
                set(&[]),
                Value::Null,
            ],
            at(1, 1),
        );
        assert!(row.visible());
        row.delete(at(2, 1));
        assert!(!row.visible());
        assert_eq!(row.values().values[1], Value::from("cat"));
    }

    #[test]
    fn test_an_update_writes_only_what_changed() {
        let schema = schema();
        let mut row = row();
        let first = at(100, 1);
        row.insert(
            &[
                Value::from("ab12"),
                Value::from("cat"),
                set(&["a"]),
                Value::Int64(1),
            ],
            first,
        );

        let second = at(200, 1);
        row.update(
            &[
                Value::from("ab12"),
                Value::from("cat"),
                set(&["a", "x"]),
                Value::Int64(1),
            ],
            second,
        );
        let delta = row.delta_at(&schema, "images", second);
        assert_eq!(delta.present, None);
        assert_eq!(
            delta.cells,
            [(
                "tags".to_string(),
                CellDelta::Set(vec![("x".to_string(), Lww::new(true, second))])
            )]
        );

        // Assigning a set adds what is new and removes what is gone
        let third = at(300, 1);
        row.update(
            &[
                Value::from("ab12"),
                Value::from("cat"),
                set(&["b"]),
                Value::Int64(1),
            ],
            third,
        );
        let delta = row.delta_at(&schema, "images", third);
        assert_eq!(
            delta.cells,
            [(
                "tags".to_string(),
                CellDelta::Set(vec![
                    ("a".to_string(), Lww::new(false, third)),
                    ("b".to_string(), Lww::new(true, third)),
                    ("x".to_string(), Lww::new(false, third)),
                ])
            )]
        );

        // Nothing changes, so nothing is written
        let fourth = at(400, 1);
        row.update(&row.values().values, fourth);
        assert!(row.delta_at(&schema, "images", fourth).is_empty());
    }

    #[test]
    fn test_a_later_write_in_the_same_transaction_wins() {
        let schema = schema();
        let mut row = row();
        let stamp = at(100, 1);
        row.insert(
            &[
                Value::from("ab12"),
                Value::from("b"),
                set(&["x"]),
                Value::Null,
            ],
            stamp,
        );
        row.update(
            &[Value::from("ab12"), Value::from("a"), set(&[]), Value::Null],
            stamp,
        );
        assert_eq!(row.values().values[1], Value::from("a"));
        assert_eq!(row.values().values[2], set(&[]));
        let delta = row.delta_at(&schema, "images", stamp);
        assert_eq!(delta.present, Some(Lww::new(true, stamp)));
        assert_eq!(delta.cells.len(), 3);
    }

    #[test]
    fn test_a_reinsert_clears_the_old_elements() {
        let mut row = row();
        row.insert(
            &[
                Value::from("ab12"),
                Value::from("cat"),
                set(&["a", "b"]),
                Value::Null,
            ],
            at(1, 1),
        );
        row.delete(at(2, 1));
        row.insert(
            &[
                Value::from("ab12"),
                Value::from("cat"),
                set(&["c"]),
                Value::Null,
            ],
            at(3, 1),
        );
        assert_eq!(row.values().values[2], set(&["c"]));
    }

    #[test]
    fn test_a_delta_with_a_value_of_another_type_is_refused() {
        let schema = schema();
        let mut row = row();
        let before = row.clone();
        let delta = |name: &str, cell| RowDelta {
            table: "images".to_string(),
            key: Value::from("ab12"),
            present: Some(Lww::new(true, at(1, 1))),
            cells: vec![(name.to_string(), cell)],
        };
        let scalar = |value| CellDelta::Scalar(Lww::new(CellValue(value), at(1, 1)));

        for bad in [
            delta("size", scalar(Value::from("big"))),
            delta("nope", scalar(Value::Int64(1))),
            delta("hash", scalar(Value::from("other"))),
            delta("tags", scalar(Value::from("x"))),
            delta("name", CellDelta::Set(Vec::new())),
        ] {
            assert!(matches!(
                row.merge_from(&schema, &bad),
                Err(SyncError::SchemaMismatch(_))
            ));
            assert_eq!(row, before);
        }
    }

    /// A small deterministic generator, so a failure repeats.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }

        /// Few distinct stamps, so ties and repeats happen.
        fn stamp(&mut self) -> Stamp {
            at(self.below(4), self.below(2) as u8 + 1)
        }
    }

    fn random_delta(rng: &mut Rng) -> RowDelta {
        let present = (rng.below(2) == 0).then(|| Lww::new(rng.below(2) == 0, rng.stamp()));
        let mut cells = Vec::new();
        if rng.below(2) == 0 {
            let value = match rng.below(3) {
                0 => Value::Null,
                n => Value::from(["cat", "dog"][n as usize - 1]),
            };
            cells.push((
                "name".to_string(),
                CellDelta::Scalar(Lww::new(CellValue(value), rng.stamp())),
            ));
        }
        if rng.below(2) == 0 {
            let elements = (0..rng.below(3))
                .map(|_| {
                    let element = ["a", "b", "c"][rng.below(3) as usize].to_string();
                    (element, Lww::new(rng.below(2) == 0, rng.stamp()))
                })
                .collect();
            cells.push(("tags".to_string(), CellDelta::Set(elements)));
        }
        RowDelta {
            table: "images".to_string(),
            key: Value::from("ab12"),
            present,
            cells,
        }
    }

    #[test]
    fn test_merging_deltas_gives_one_row_in_any_order_any_number_of_times() {
        let schema = schema();
        let mut rng = Rng(0x5eed);
        for _ in 0..2000 {
            let (a, b) = (random_delta(&mut rng), random_delta(&mut rng));

            let mut ab = row();
            ab.merge_from(&schema, &a).unwrap();
            ab.merge_from(&schema, &b).unwrap();
            let mut ba = row();
            ba.merge_from(&schema, &b).unwrap();
            ba.merge_from(&schema, &a).unwrap();
            assert_eq!(ab, ba, "{a:?} then {b:?}");

            assert!(!ab.merge_from(&schema, &a).unwrap());
            assert!(!ab.merge_from(&schema, &b).unwrap());
            assert_eq!(ab, ba);
        }
    }

    #[test]
    fn test_a_row_merged_from_its_full_delta_is_the_same_row() {
        let schema = schema();
        let mut rng = Rng(42);
        for _ in 0..500 {
            let mut row = row();
            for _ in 0..3 {
                row.merge_from(&schema, &random_delta(&mut rng)).unwrap();
            }
            let mut copy = StampedRow::unwritten(&schema, Value::from("ab12"));
            copy.merge_from(&schema, &row.full_delta(&schema, "images"))
                .unwrap();
            assert_eq!(copy, row);
        }
    }

    #[test]
    fn test_values_written_before_the_row_exists_stay_hidden() {
        let schema = schema();
        let mut row = row();
        let update = RowDelta {
            table: "images".to_string(),
            key: Value::from("ab12"),
            present: None,
            cells: vec![(
                "name".to_string(),
                CellDelta::Scalar(Lww::new(CellValue(Value::from("dog")), at(2, 2))),
            )],
        };
        row.merge_from(&schema, &update).unwrap();
        assert!(!row.visible());

        let insert = RowDelta {
            present: Some(Lww::new(true, at(1, 1))),
            cells: vec![(
                "name".to_string(),
                CellDelta::Scalar(Lww::new(CellValue(Value::from("cat")), at(1, 1))),
            )],
            ..update
        };
        row.merge_from(&schema, &insert).unwrap();
        assert!(row.visible());
        assert_eq!(row.values().values[1], Value::from("dog"));
    }
}
