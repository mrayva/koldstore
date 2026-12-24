//! Column names a managed table cannot use.
//!
//! Every cold Parquet file carries koldstore's own per-row fields next to the table's columns, and
//! the change-log mirror keeps `seq` and `op` next to the key columns. A table column with one of
//! these names would sit beside a system field of the same name, which the readers cannot tell
//! apart, so such names are refused when a table is managed and in any `ALTER TABLE` of a managed
//! table. The underscore forms are the field names of an older file layout the reader still
//! recognises. Names are matched exactly, as Parquet field names are: `Seq` is not reserved.

/// Names reserved for koldstore's cold-file and mirror fields.
pub const RESERVED_COLUMN_NAMES: [&str; 8] = [
    "seq",
    "op",
    "deleted",
    "schema_version",
    "_seq",
    "_op",
    "_deleted",
    "_schema_version",
];

/// Whether `name` is reserved for a koldstore system field.
#[must_use]
pub fn is_reserved_column_name(name: &str) -> bool {
    RESERVED_COLUMN_NAMES.contains(&name)
}

/// The error text for a reserved column `name`. It contains `reserved by koldstore`, which the
/// `ALTER TABLE` hook looks for.
#[must_use]
pub fn reserved_column_message(name: &str) -> String {
    format!(
        "column name \"{name}\" is reserved by koldstore for its own cold-file fields ({}); \
         rename the column",
        RESERVED_COLUMN_NAMES.join(", ")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reserved_names_match_exactly() {
        for name in RESERVED_COLUMN_NAMES {
            assert!(is_reserved_column_name(name));
        }
        for name in ["Seq", "OP", "seq ", "sequence", "ops", "deleted_at", "__seq"] {
            assert!(!is_reserved_column_name(name), "{name}");
        }
        assert!(reserved_column_message("op").contains("reserved by koldstore"));
    }
}
