use serde::{Deserialize, Serialize};

use crate::core::types::{DataType, Value};

/// Definition of a single column in a table schema.
///
/// Specifies the column name, data type, and whether NULL values are allowed.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct ColumnDef {
    pub name: String,
    pub data_type: DataType,
    pub constraints: Vec<ColumnConstraint>,

    /// Declared `LWW`: the column merges across replicas by last writer wins, and its
    /// table is replicated.
    pub lww: bool,
}

impl ColumnDef {
    /// Creates a new column definition.
    pub fn new(name: &str, data_type: DataType) -> Self {
        Self {
            name: name.to_owned(),
            data_type,
            constraints: vec![ColumnConstraint::NotNull],
            lww: false,
        }
    }

    pub fn no_constraints(name: &str, data_type: DataType) -> Self {
        Self {
            name: name.to_owned(),
            data_type,
            constraints: vec![],
            lww: false,
        }
    }

    pub fn with_constraints(
        name: &str,
        data_type: DataType,
        constraints: Vec<ColumnConstraint>,
    ) -> Self {
        Self {
            name: name.to_owned(),
            data_type,
            constraints,
            lww: false,
        }
    }

    /// Whether the column accepts NULL.
    ///
    /// As in SQL, columns are nullable unless declared `NOT NULL` or `PRIMARY KEY`.
    pub(crate) fn is_nullable(&self) -> bool {
        !self
            .constraints
            .iter()
            .any(|c| matches!(c, ColumnConstraint::NotNull | ColumnConstraint::PrimaryKey))
    }

    /// Whether an INSERT may leave this column out (it gets its default or NULL).
    pub(crate) fn can_be_omitted(&self) -> bool {
        self.has_default() || self.is_nullable()
    }

    pub(crate) fn has_default(&self) -> bool {
        self.constraints
            .iter()
            .any(|c| matches!(c, ColumnConstraint::Default(_)))
    }

    /// The `DEFAULT` value of this column, if it has one.
    pub(crate) fn default_value(&self) -> Option<&Value> {
        self.constraints.iter().find_map(|c| match c {
            ColumnConstraint::Default(value) => Some(value),
            _ => None,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub enum ColumnConstraint {
    NotNull,
    Nullable,
    PrimaryKey,
    Unique,
    /// `DEFAULT <literal>`: the value used when an INSERT leaves the column out.
    Default(Value),
}
