//! The rules a replicated table, one with an `LWW` column, must follow.

use std::collections::BTreeSet;

use miette::Result;

use crate::{
    ColumnConstraint, ColumnDef, DatabaseError, Value,
    core::types::DataType,
    db::table::{schema::Schema, table_def::TableDef},
};

/// Fails if `schema` has `LWW` columns but breaks a rule for replicated tables, or has a
/// column type that only replicated tables can have. Gives every set column the NOT NULL
/// and DEFAULT `'{}'` it implies.
pub(crate) fn check_table(schema: &mut Schema) -> Result<(), DatabaseError> {
    for column in &schema.columns {
        match column.data_type {
            DataType::Bytes => {
                return Err(invalid(format!(
                    "column {} can't be BYTEA: SQL has no such type",
                    column.name
                )));
            }
            DataType::TextSet if !column.lww => {
                return Err(invalid(format!(
                    "column {} is a SET<TEXT>, which must be declared LWW",
                    column.name
                )));
            }
            _ => {}
        }
    }
    if !schema.is_replicated() {
        return Ok(());
    }

    let keys = schema
        .columns
        .iter()
        .filter(|column| column.constraints.contains(&ColumnConstraint::PrimaryKey))
        .count();
    if keys != 1 {
        return Err(invalid(
            "a table with LWW columns needs exactly one PRIMARY KEY column".to_string(),
        ));
    }
    for column in &schema.columns {
        let is_key = column.constraints.contains(&ColumnConstraint::PrimaryKey);
        if is_key && column.lww {
            return Err(invalid(format!(
                "PRIMARY KEY column {} can't be LWW: it identifies the row on every replica",
                column.name
            )));
        }
        if is_key && column.data_type == DataType::Float64 {
            return Err(invalid(format!(
                "PRIMARY KEY column {} can't be FLOAT in a table with LWW columns",
                column.name
            )));
        }
        if !is_key && !column.lww {
            return Err(invalid(format!(
                "column {} must be LWW: in a table with LWW columns, every column but the \
                 PRIMARY KEY is",
                column.name
            )));
        }
        if column.constraints.contains(&ColumnConstraint::Unique) {
            return Err(invalid(format!(
                "column {} can't be UNIQUE in a table with LWW columns: merges can't keep it \
                 unique",
                column.name
            )));
        }
    }

    schema
        .columns
        .iter_mut()
        .filter(|column| column.data_type == DataType::TextSet)
        .try_for_each(empty_by_default)
}

/// Makes a set column NOT NULL, with an empty set as its DEFAULT unless it has one.
fn empty_by_default(column: &mut ColumnDef) -> Result<(), DatabaseError> {
    let null_default = column.default_value() == Some(&Value::Null);
    if null_default || column.constraints.contains(&ColumnConstraint::Nullable) {
        return Err(invalid(format!("set column {} can't be NULL", column.name)));
    }
    if !column.constraints.contains(&ColumnConstraint::NotNull) {
        column.constraints.push(ColumnConstraint::NotNull);
    }
    if !column.has_default() {
        let empty = Value::TextSet(BTreeSet::new());
        column.constraints.push(ColumnConstraint::Default(empty));
    }
    Ok(())
}

/// Fails if an index on `table`'s column number `column` can't be made: a set can't be
/// indexed, and a replicated table can't have a unique index.
pub(crate) fn check_index(table: &TableDef, column: usize, unique: bool) -> Result<()> {
    let column = &table.schema.columns[column];
    if column.data_type == DataType::TextSet {
        return Err(invalid(format!("can't index set column {}", column.name)).into());
    }
    if unique && table.schema.is_replicated() {
        return Err(invalid(format!(
            "can't create a unique index on {}: merges can't keep it unique",
            table.name
        ))
        .into());
    }
    Ok(())
}

fn invalid(message: String) -> DatabaseError {
    DatabaseError::InvalidQuery(message)
}
