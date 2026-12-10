//! The body of an op: one row's change, encoded.

use std::borrow::Cow;

use scuttle_sync::Body;
use serde::{Deserialize, Serialize};

/// An encoded [`crate::db::table::stamped::RowDelta`]: what one transaction or one
/// snapshot row changes in one row, with the stamp of every value. Stored and relayed
/// byte for byte. Serialized as lowercase hex.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Change(pub(crate) Vec<u8>);

impl Body for Change {
    fn bytes(&self) -> Cow<'_, [u8]> {
        Cow::Borrowed(&self.0)
    }
}
