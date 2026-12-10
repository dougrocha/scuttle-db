//! The body of an op: one row's change, encoded.
//!
//! ```text
//! version   u8 = 1
//! table     u32 length + UTF-8
//! key       a value with its type tag
//! present   u8 0 (not written), or 1 then u8 value + stamp
//! cells     u32 count, then each: u32 length + UTF-8 column name, and
//!             u8 0: a value with its type tag + stamp
//!             u8 1: u32 count, then each element: u32 length + UTF-8, u8 present, stamp
//! ```
//!
//! Columns are named rather than numbered, so replicas only need the same columns, not
//! the same column order.

#![allow(dead_code, reason = "the op log writes and reads these")]

use std::borrow::Cow;

use miette::{Result, miette};
use scuttle_sync::{Body, Lww};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

use crate::{
    db::table::{
        schema::{decode_bytes, encode_bytes, take},
        stamped::{CellDelta, CellValue, RowDelta, decode_flag, decode_stamp, encode_stamp},
    },
    storage::spill::{decode_value, encode_value},
    sync::SyncError,
};

const VERSION: u8 = 1;
const SCALAR: u8 = 0;
const SET: u8 = 1;

/// An encoded [`RowDelta`]: what one transaction or one snapshot row changes in one
/// row, with the stamp of every value. Stored and relayed byte for byte. Serialized as
/// lowercase hex.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Change(pub(crate) Vec<u8>);

impl Body for Change {
    fn bytes(&self) -> Cow<'_, [u8]> {
        Cow::Borrowed(&self.0)
    }
}

impl Change {
    pub(crate) fn encode(delta: &RowDelta) -> Self {
        let mut out = vec![VERSION];
        encode_bytes(delta.table.as_bytes(), &mut out);
        encode_value(&delta.key, &mut out);
        match &delta.present {
            None => out.push(0),
            Some(present) => {
                out.push(1);
                out.push(u8::from(*present.value()));
                encode_stamp(present.stamp(), &mut out);
            }
        }
        out.extend_from_slice(&(delta.cells.len() as u32).to_le_bytes());
        for (name, cell) in &delta.cells {
            encode_bytes(name.as_bytes(), &mut out);
            match cell {
                CellDelta::Scalar(lww) => {
                    out.push(SCALAR);
                    encode_value(&lww.value().0, &mut out);
                    encode_stamp(lww.stamp(), &mut out);
                }
                CellDelta::Set(elements) => {
                    out.push(SET);
                    out.extend_from_slice(&(elements.len() as u32).to_le_bytes());
                    for (element, lww) in elements {
                        encode_bytes(element.as_bytes(), &mut out);
                        out.push(u8::from(*lww.value()));
                        encode_stamp(lww.stamp(), &mut out);
                    }
                }
            }
        }
        Self(out)
    }

    /// The row change this holds.
    ///
    /// # Errors
    ///
    /// [`SyncError::InvalidChange`] for an unknown version, or bytes that are cut short,
    /// left over or otherwise not a change.
    pub(crate) fn decode(&self) -> Result<RowDelta, SyncError> {
        decode(&self.0).map_err(|error| SyncError::InvalidChange(error.to_string()))
    }
}

fn decode(mut bytes: &[u8]) -> Result<RowDelta> {
    let bytes = &mut bytes;
    let [version] = take(bytes, "version")?;
    if version != VERSION {
        return Err(miette!("unknown change version {version}"));
    }
    let table = text(bytes)?;
    let key = decode_value(bytes)?;
    let present = match decode_flag(bytes)? {
        false => None,
        true => Some(Lww::new(decode_flag(bytes)?, decode_stamp(bytes)?)),
    };

    let count = u32::from_le_bytes(take(bytes, "cell count")?);
    let mut cells = Vec::new();
    for _ in 0..count {
        let name = text(bytes)?;
        let cell = match take(bytes, "cell kind")? {
            [SCALAR] => CellDelta::Scalar(Lww::new(
                CellValue(decode_value(bytes)?),
                decode_stamp(bytes)?,
            )),
            [SET] => {
                let count = u32::from_le_bytes(take(bytes, "set length")?);
                let mut elements = Vec::new();
                for _ in 0..count {
                    let element = text(bytes)?;
                    elements.push((element, Lww::new(decode_flag(bytes)?, decode_stamp(bytes)?)));
                }
                CellDelta::Set(elements)
            }
            [kind] => return Err(miette!("unknown cell kind {kind}")),
        };
        cells.push((name, cell));
    }
    if !bytes.is_empty() {
        return Err(miette!("{} bytes left over after a change", bytes.len()));
    }
    Ok(RowDelta {
        table,
        key,
        present,
        cells,
    })
}

fn text(bytes: &mut &[u8]) -> Result<String> {
    String::from_utf8(decode_bytes(bytes, "text")?).map_err(|_| miette!("invalid UTF-8"))
}

impl Serialize for Change {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let hex: String = self.0.iter().map(|b| format!("{b:02x}")).collect();
        serializer.serialize_str(&hex)
    }
}

impl<'de> Deserialize<'de> for Change {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let hex = String::deserialize(deserializer)?;
        let digit = |b: u8| match b {
            b'0'..=b'9' => Some(b - b'0'),
            b'a'..=b'f' => Some(b - b'a' + 10),
            _ => None,
        };
        if hex.len() % 2 != 0 {
            return Err(de::Error::custom(
                "a change is an even number of hex digits",
            ));
        }
        hex.as_bytes()
            .chunks(2)
            .map(|pair| Some(digit(pair[0])? << 4 | digit(pair[1])?))
            .collect::<Option<Vec<u8>>>()
            .map(Self)
            .ok_or_else(|| de::Error::custom("a change is lowercase hex"))
    }
}

#[cfg(test)]
mod tests {
    use scuttle_sync::{ReplicaId, Stamp};

    use super::*;
    use crate::Value;

    fn delta() -> RowDelta {
        let stamp = Stamp::new(1_700_000_000_000, 3, ReplicaId::from_bytes([7; 32]));
        RowDelta {
            table: "images".to_string(),
            key: Value::from("ab12"),
            present: Some(Lww::new(true, stamp)),
            cells: vec![
                (
                    "name".to_string(),
                    CellDelta::Scalar(Lww::new(CellValue(Value::Null), stamp)),
                ),
                (
                    "size".to_string(),
                    CellDelta::Scalar(Lww::new(CellValue(Value::Float64(-2.5)), stamp)),
                ),
                (
                    "tags".to_string(),
                    CellDelta::Set(vec![
                        ("a,b".to_string(), Lww::new(true, stamp)),
                        (String::new(), Lww::new(false, stamp)),
                    ]),
                ),
            ],
        }
    }

    #[test]
    fn test_changes_round_trip() {
        for delta in [
            delta(),
            RowDelta {
                present: None,
                cells: Vec::new(),
                ..delta()
            },
        ] {
            assert_eq!(Change::encode(&delta).decode().unwrap(), delta);
        }
    }

    #[test]
    fn test_bad_bytes_are_refused_not_panicked_on() {
        let bytes = Change::encode(&delta()).0;
        for len in 0..bytes.len() {
            let cut = Change(bytes[..len].to_vec());
            assert!(matches!(cut.decode(), Err(SyncError::InvalidChange(_))));
        }

        let mut longer = bytes.clone();
        longer.push(0);
        assert!(Change(longer).decode().is_err());

        let mut future = bytes;
        future[0] = 2;
        let error = Change(future).decode().unwrap_err().to_string();
        assert!(error.contains("unknown change version 2"), "{error}");
    }

    #[test]
    fn test_changes_serialize_as_lowercase_hex() {
        let change = Change(vec![0x01, 0xab, 0x00]);
        let json = serde_json::to_string(&change).unwrap();
        assert_eq!(json, r#""01ab00""#);
        assert_eq!(serde_json::from_str::<Change>(&json).unwrap(), change);
        assert!(serde_json::from_str::<Change>(r#""01AB""#).is_err());
        assert!(serde_json::from_str::<Change>(r#""abc""#).is_err());
    }
}
