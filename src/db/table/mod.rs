pub mod column_def;
pub(crate) mod cursor;
pub(crate) mod index;
pub(crate) mod replicated_schema;
pub mod row;
pub mod schema;
pub(crate) mod stamped;
pub mod table_def;

/// Trait for table-like structures.
pub trait Table {
    /// Returns the table's schema.
    fn schema(&self) -> &schema::Schema;
}
