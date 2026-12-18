//! Values of columns a cold segment predates.
//!
//! A segment written before `ALTER TABLE ... ADD COLUMN` has no field for the new column.
//! PostgreSQL gives a heap row of that age the column's "missing value" -- the constant default
//! it was added with (`pg_attribute.attmissingval`, `atthasmissing`), or NULL when it was added
//! without one -- and a cold row of that age must read the same. Compaction rewrites segments
//! from these reads, so it then stores the value explicitly.

use std::collections::HashMap;

use koldstore_common::CellValue;
use koldstore_migrate::order::CatalogColumn;
use pgrx::datum::DatumWithOid;
use pgrx::pg_sys;

/// `column name -> missing value` for the columns of `table_oid` that have one. Each value is read
/// back through the column's own type exactly as a flush reads a heap value
/// (`sql::flush::mirror_fetch::read_column`), so it matches what a flushed row would hold.
pub(crate) fn column_missing_values(
    table_oid: pg_sys::Oid,
    columns: &[CatalogColumn],
) -> Result<HashMap<String, CellValue>, String> {
    let error = |error: pgrx::spi::Error| {
        format!("could not read the default of a column cold rows predate: {error}")
    };
    // One expression per column: the stored one-element array's text form, element 1 as text, cast
    // back to the column's type (the type's input function undoes its output function).
    let expressions: Vec<(String, String)> =
        pgrx::Spi::connect(|client| -> pgrx::spi::Result<Vec<(String, String)>> {
            let rows = client.select(
                "SELECT a.attname::text, \
                    pg_catalog.format('(%L::pg_catalog.text[])[1]::%s', a.attmissingval::text, \
                                      pg_catalog.format_type(a.atttypid, a.atttypmod)) \
             FROM pg_catalog.pg_attribute a \
             WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped AND a.atthasmissing",
                None,
                &[DatumWithOid::from(table_oid)],
            )?;
            let mut out = Vec::new();
            for row in rows {
                if let (Some(name), Some(expression)) =
                    (row.get::<String>(1)?, row.get::<String>(2)?)
                {
                    out.push((name, expression));
                }
            }
            Ok(out)
        })
        .map_err(error)?;
    let wanted: Vec<(&CatalogColumn, &String)> = expressions
        .iter()
        .filter_map(|(name, expression)| {
            columns
                .iter()
                .find(|column| &column.name == name)
                .map(|column| (column, expression))
        })
        .collect();
    if wanted.is_empty() {
        return Ok(HashMap::new());
    }
    let sql = format!(
        "SELECT {}",
        wanted
            .iter()
            .map(|(_, expression)| expression.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    );
    pgrx::Spi::connect(|client| -> pgrx::spi::Result<HashMap<String, CellValue>> {
        let mut values = HashMap::with_capacity(wanted.len());
        if let Some(row) = client.select(&sql, Some(1), &[])?.into_iter().next() {
            for (index, (column, _)) in wanted.iter().enumerate() {
                let value = crate::sql::flush::mirror_fetch::read_column(&row, column, index + 1)?;
                values.insert(column.name.clone(), value);
            }
        }
        Ok(values)
    })
    .map_err(error)
}
