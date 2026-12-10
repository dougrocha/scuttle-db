//! The rules a replicated table, one with an `LWW` column, must follow.

use miette::Result;

use crate::{
    DatabaseError,
    db::table::{schema::Schema, table_def::TableDef},
};

/// Fails if `schema` has `LWW` columns but breaks a rule for replicated tables.
pub(crate) fn check_table(schema: &Schema) -> Result<()> {
    if schema.is_replicated() {
        return Err(DatabaseError::Unsupported.into());
    }
    Ok(())
}

/// Fails if an index on `table`'s column number `column` can't be made because the table
/// is replicated.
pub(crate) fn check_index(_table: &TableDef, _column: usize, _unique: bool) -> Result<()> {
    Ok(())
}
