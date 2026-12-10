use miette::{Result, miette};
use serde::{Deserialize, Serialize};

use super::{
    column_def::{ColumnConstraint, ColumnDef},
    row::Row,
};
use crate::{Value, core::types::DataType, db::null_bitmap::NullBitmap};

/// A table schema defining the structure of rows.
///
/// A schema is an ordered list of column definitions. All rows in a table
/// must conform to the table's schema.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct Schema {
    /// The ordered list of column definitions.
    pub columns: Vec<ColumnDef>,
}

impl Schema {
    /// Creates a new schema from a vector of column definitions.
    pub fn new(columns: Vec<ColumnDef>) -> Self {
        Self { columns }
    }

    /// Finds the index of a column by name.
    pub fn get_column_index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|col| col.name == name)
    }

    /// Whether any column is `LWW`, which makes the table replicated.
    pub fn is_replicated(&self) -> bool {
        self.columns.iter().any(|column| column.lww)
    }

    /// The position of the PRIMARY KEY column, if there is one.
    pub fn key_column(&self) -> Option<usize> {
        self.columns
            .iter()
            .position(|column| column.constraints.contains(&ColumnConstraint::PrimaryKey))
    }

    /// Encodes a row to bytes for storage: the null bitmap, then each value that isn't
    /// NULL (see [`encode_value`]).
    pub(crate) fn encode_row(&self, row: &Row) -> Vec<u8> {
        let mut bitmap = NullBitmap::new(self.columns.len());
        for (i, value) in row.values.iter().enumerate() {
            if matches!(value, Value::Null) {
                bitmap.set_null(i);
            }
        }

        let mut bytes = bitmap.bytes;
        for (value, column) in row.values.iter().zip(self.columns.iter()) {
            encode_value(column.data_type, value, &mut bytes);
        }
        bytes
    }

    /// Decodes a row that [`Schema::encode_row`] encoded.
    pub(crate) fn decode_row(&self, bytes: &[u8]) -> Result<Row> {
        let bitmap = NullBitmap::from_bytes(bytes, self.columns.len())?;
        let mut rest = &bytes[bitmap.bytes.len()..];

        let mut values = Vec::with_capacity(self.columns.len());
        for (idx, column) in self.columns.iter().enumerate() {
            values.push(if bitmap.is_null(idx) {
                Value::Null
            } else {
                decode_value(column.data_type, &mut rest)?
            });
        }
        Ok(Row::new(values))
    }
}

/// Appends `value`, from a column of type `data_type`, as a tuple stores it. NULL adds
/// nothing, because the null bitmap records it.
///
/// - Integer, float and timestamp: 8 bytes, little-endian.
/// - Text, VARCHAR and bytes: a 4-byte length, then the bytes.
/// - Boolean: 1 byte.
pub(crate) fn encode_value(data_type: DataType, value: &Value, bytes: &mut Vec<u8>) {
    match (data_type, value) {
        (_, Value::Null) => {}
        (DataType::Int64, Value::Int64(number))
        | (DataType::Timestamp, Value::Timestamp(number)) => {
            bytes.extend_from_slice(&number.to_le_bytes());
        }
        (DataType::Float64, Value::Float64(number)) => {
            bytes.extend_from_slice(&number.to_le_bytes());
        }
        (DataType::Text, Value::Text(text)) => encode_bytes(text.as_bytes(), bytes),
        (DataType::VarChar(max_length), Value::Text(text)) => {
            assert!(
                text.len() <= max_length,
                "Text exceeds VARCHAR({max_length}) limit"
            );
            encode_bytes(text.as_bytes(), bytes);
        }
        (DataType::Bool, Value::Bool(b)) => bytes.push(u8::from(*b)),
        (DataType::Bytes, Value::Bytes(data)) => encode_bytes(data, bytes),
        _ => {
            panic!("Column type ({data_type:?}) and value ({value:?}) combination not implemented")
        }
    }
}

/// Reads a value [`encode_value`] wrote from the start of `bytes`, leaving `bytes` at
/// whatever follows it.
pub(crate) fn decode_value(data_type: DataType, bytes: &mut &[u8]) -> Result<Value> {
    Ok(match data_type {
        DataType::Int64 => Value::Int64(i64::from_le_bytes(take(bytes, "integer value")?)),
        DataType::Float64 => Value::Float64(f64::from_le_bytes(take(bytes, "float value")?)),
        DataType::Timestamp => {
            Value::Timestamp(i64::from_le_bytes(take(bytes, "timestamp value")?))
        }
        DataType::Bool => {
            let [b] = take(bytes, "boolean value")?;
            Value::Bool(b != 0)
        }
        DataType::Text | DataType::VarChar(_) => {
            let text = decode_bytes(bytes, "string")?;
            Value::Text(String::from_utf8(text).map_err(|_| miette!("Invalid UTF-8 sequence"))?)
        }
        DataType::Bytes => Value::Bytes(decode_bytes(bytes, "bytes")?),
        DataType::TextSet => {
            return Err(miette!("SET<TEXT> is only stored in replicated tables"));
        }
    })
}

pub(crate) fn encode_bytes(data: &[u8], bytes: &mut Vec<u8>) {
    bytes.extend_from_slice(&(data.len() as u32).to_le_bytes());
    bytes.extend_from_slice(data);
}

pub(crate) fn decode_bytes(bytes: &mut &[u8], what: &str) -> Result<Vec<u8>> {
    let length = u32::from_le_bytes(take(bytes, what)?) as usize;
    let Some((data, rest)) = bytes.split_at_checked(length) else {
        return Err(miette!("Not enough bytes for {what} content"));
    };
    *bytes = rest;
    Ok(data.to_vec())
}

/// The next `N` bytes, or an error naming `what` was cut short.
pub(crate) fn take<const N: usize>(bytes: &mut &[u8], what: &str) -> Result<[u8; N]> {
    let Some((head, rest)) = bytes.split_first_chunk::<N>() else {
        return Err(miette!("Not enough bytes for {what}"));
    };
    *bytes = rest;
    Ok(*head)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::timestamp::parse_timestamp;

    fn timestamp_schema() -> Schema {
        Schema::new(vec![
            ColumnDef::no_constraints("id", DataType::Int64),
            ColumnDef::no_constraints("at", DataType::Timestamp),
        ])
    }

    #[test]
    fn test_encode_row_round_trips_timestamp() {
        let schema = timestamp_schema();
        let at = parse_timestamp("2026-03-01 12:00:00").unwrap();
        let row = Row::new(vec![Value::Int64(1), Value::Timestamp(at)]);

        let bytes = schema.encode_row(&row);
        assert_eq!(schema.decode_row(&bytes).unwrap().values, row.values);
    }

    #[test]
    fn test_encode_row_round_trips_negative_timestamp() {
        let schema = timestamp_schema();
        let row = Row::new(vec![Value::Int64(1), Value::Timestamp(-1)]);

        let bytes = schema.encode_row(&row);
        assert_eq!(schema.decode_row(&bytes).unwrap().values, row.values);
    }

    #[test]
    fn test_encode_row_null_timestamp_stores_no_payload() {
        let schema = timestamp_schema();
        let row = Row::new(vec![Value::Int64(1), Value::Null]);

        let bytes = schema.encode_row(&row);
        // One bitmap byte plus the 8-byte integer; the NULL timestamp adds nothing.
        assert_eq!(bytes.len(), 1 + 8);
        assert_eq!(schema.decode_row(&bytes).unwrap().values, row.values);
    }

    #[test]
    fn test_decode_row_truncated_timestamp_fails() {
        let schema = timestamp_schema();
        let row = Row::new(vec![Value::Int64(1), Value::Timestamp(0)]);
        let bytes = schema.encode_row(&row);

        let truncated = &bytes[..bytes.len() - 1];
        let error = schema.decode_row(truncated).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Not enough bytes for timestamp value")
        );
    }
}
