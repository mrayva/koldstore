//! Global enforcement of non-primary-key UNIQUE constraints across hot and cold
//! storage (limitations: "Unique and Foreign Key Constraints").
//!
//! The table's own unique index only sees hot rows, so a value that already lives in a cold
//! segment could be inserted again. The per-table guard trigger (see
//! `guard::plan_insert_guard`) therefore also calls [`cold_unique_guard_check_pg`] for every
//! INSERT, and for every UPDATE that changes a constrained column. The check reads the merged
//! hot+cold view, so the cold side is pruned by the segment min/max statistics the merge scan
//! already applies to an equality predicate.
//!
//! Plain unique indexes/constraints over simple columns compare the columns directly, so the cold
//! side is pruned by segment statistics. Partial and expression unique indexes carry their key
//! expressions and predicate (as `pg_get_indexdef` / `pg_get_expr` render them) and are checked
//! by evaluating both on the merged view and on the new row; expression keys cannot be pushed
//! into the cold read, so each check scans the cold segments the predicate does not rule out.
//! Only the key columns count: `INCLUDE` columns are not part of uniqueness.

use pgrx::datum::DatumWithOid;

/// One enforced unique constraint, as embedded in the generated trigger function.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct UniqueSpec {
    pub cols: Vec<String>,
    /// `NULLS NOT DISTINCT`: NULL values conflict with each other.
    #[serde(default)]
    pub nnd: bool,
    /// Index name; set for a partial or expression index.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index: Option<String>,
    /// Key expressions over the table's columns (a column name for a plain key); set for a
    /// partial or expression index, which is then compared on these instead of `cols`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keys: Option<Vec<String>>,
    /// Partial-index predicate over the table's columns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pred: Option<String>,
}

impl UniqueSpec {
    fn is_plain(&self) -> bool {
        self.keys.is_none() && self.pred.is_none()
    }
}

/// The non-PK unique constraints of `table_oid`, as the guard enforces them.
pub(crate) fn unique_specs(table_oid: pgrx::pg_sys::Oid) -> Result<Vec<UniqueSpec>, String> {
    // `cols` lists every column the index reads (keys, expressions and predicate, from the
    // index's column dependencies), so an UPDATE that leaves them all unchanged is not
    // re-checked; for a plain index those are exactly its key columns.
    let sql = "SELECT c.relname::text, i.indpred IS NULL AND i.indexprs IS NULL AS plain, \
                      i.indnullsnotdistinct, \
                      coalesce((SELECT jsonb_agg(a.attname::text ORDER BY k.ord) \
                                FROM unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) \
                                JOIN pg_catalog.pg_attribute a \
                                  ON a.attrelid = i.indrelid AND a.attnum = k.attnum \
                                WHERE k.ord <= i.indnkeyatts), '[]'::jsonb), \
                      (SELECT jsonb_agg(pg_catalog.pg_get_indexdef(i.indexrelid, n, true) ORDER BY n) \
                         FROM generate_series(1, i.indnkeyatts) n), \
                      pg_catalog.pg_get_expr(i.indpred, i.indrelid, true), \
                      coalesce((SELECT jsonb_agg(DISTINCT a.attname::text) FROM pg_catalog.pg_attribute a \
                                WHERE a.attrelid = i.indrelid AND a.attnum > 0 AND NOT a.attisdropped \
                                  AND (a.attnum = ANY (i.indkey::int2[]) \
                                       OR EXISTS (SELECT 1 FROM pg_catalog.pg_depend d \
                                                  WHERE d.classid = 'pg_catalog.pg_class'::regclass \
                                                    AND d.objid = i.indexrelid \
                                                    AND d.refclassid = 'pg_catalog.pg_class'::regclass \
                                                    AND d.refobjid = i.indrelid AND d.refobjsubid = a.attnum))), \
                               '[]'::jsonb) \
               FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid \
               WHERE i.indrelid = $1 AND i.indisunique AND NOT i.indisprimary AND i.indisvalid \
               ORDER BY c.relname";
    let args = [DatumWithOid::from(table_oid)];
    let mut specs = Vec::new();
    pgrx::Spi::connect(|client| -> Result<(), String> {
        for row in client.select(sql, None, &args).map_err(|error| error.to_string())? {
            let name: String = row.get(1).map_err(|e| e.to_string())?.unwrap_or_default();
            let plain: bool = row.get(2).map_err(|e| e.to_string())?.unwrap_or(false);
            let nnd: bool = row.get(3).map_err(|e| e.to_string())?.unwrap_or(false);
            let key_cols: pgrx::JsonB = row.get(4).map_err(|e| e.to_string())?.ok_or("columns were NULL")?;
            if plain {
                let cols: Vec<String> = serde_json::from_value(key_cols.0).map_err(|e| e.to_string())?;
                specs.push(UniqueSpec { cols, nnd, index: None, keys: None, pred: None });
                continue;
            }
            let keys: pgrx::JsonB = row.get(5).map_err(|e| e.to_string())?.ok_or("index keys were NULL")?;
            let pred: Option<String> = row.get(6).map_err(|e| e.to_string())?;
            let refs: pgrx::JsonB = row.get(7).map_err(|e| e.to_string())?.ok_or("index columns were NULL")?;
            specs.push(UniqueSpec {
                cols: serde_json::from_value(refs.0).map_err(|e| e.to_string())?,
                nnd,
                index: Some(name),
                keys: Some(serde_json::from_value(keys.0).map_err(|e| e.to_string())?),
                pred,
            });
        }
        Ok(())
    })?;
    Ok(specs)
}

/// Value of `column` in the row object, `None` for SQL NULL / absent. A `json` / `jsonb` column
/// holding the JSON `null` literal is a JSON null in the object too; the exact text the trigger
/// passes alongside tells the two apart (see `super::record_json_sql`).
fn column_value<'a>(row: &'a serde_json::Value, column: &str) -> Option<&'a serde_json::Value> {
    if super::row_column_is_null(row, column) {
        return None;
    }
    super::row_json_text(row, column).or_else(|| row.get(column))
}

/// True when the new row could conflict on `spec`: it has all-non-NULL values (or the
/// constraint is NULLS NOT DISTINCT) and, for an UPDATE, at least one of them changed.
fn needs_check(spec: &UniqueSpec, new: &serde_json::Value, old: Option<&serde_json::Value>) -> bool {
    // An expression can be non-NULL over NULL columns, so only a plain key skips on NULLs.
    if spec.is_plain() && !spec.nnd && spec.cols.iter().any(|col| column_value(new, col).is_none()) {
        return false;
    }
    match old {
        Some(old) => spec.cols.iter().any(|col| {
            new.get(col) != old.get(col)
                || super::row_json_text(new, col) != super::row_json_text(old, col)
        }),
        None => true,
    }
}

/// The primary keys (objects naming each key column) of the rows other than the new row's own
/// that already hold its values for `spec`, in the merged hot+cold view; empty when none does.
fn conflict_exists(
    table_oid: pgrx::pg_sys::Oid,
    spec: &UniqueSpec,
    new: &serde_json::Value,
    pk_columns: &[String],
) -> Result<Vec<serde_json::Value>, String> {
    let relation = super::qualified_relation(table_oid)?.quoted();
    let quote = koldstore_common::sql::ident::quote_ident;
    let same = spec
        .cols
        .iter()
        .map(|col| {
            let col = quote(col);
            if spec.nnd {
                format!("t.{col} IS NOT DISTINCT FROM n.{col}")
            } else {
                format!("t.{col} = n.{col}")
            }
        })
        .collect::<Vec<_>>()
        .join(" AND ");
    let other_row = pk_columns
        .iter()
        .map(|col| format!("t.{0} IS NOT DISTINCT FROM n.{0}", quote(col)))
        .collect::<Vec<_>>()
        .join(" AND ");
    let pk_object = pk_object(pk_columns, |col| format!("t.{}", quote(col)));
    let new_row = super::populated_row_sql(table_oid, "$1")?;
    let sql = format!(
        "SELECT coalesce(jsonb_agg({pk_object}), '[]') FROM {relation} AS t, \
         {new_row} AS n WHERE ({same}) AND NOT ({other_row})"
    );
    let args = [DatumWithOid::from(pgrx::JsonB(new.clone()))];
    conflicting_keys(&sql, &args)
}

/// `jsonb_build_object('<pk col>', <expr>, ...)` over the primary-key columns.
fn pk_object(pk_columns: &[String], expr: impl Fn(&str) -> String) -> String {
    let pairs = pk_columns
        .iter()
        .map(|col| format!("{}, {}", super::guard::quote_sql_literal(col), expr(col)))
        .collect::<Vec<_>>()
        .join(", ");
    format!("jsonb_build_object({pairs})")
}

/// Runs a conflict query returning a jsonb array of primary-key objects.
fn conflicting_keys(
    sql: &str,
    args: &[DatumWithOid<'_>],
) -> Result<Vec<serde_json::Value>, String> {
    let found = crate::txn_writes::with_check_suppressed(|| pgrx::Spi::get_one_with_args::<pgrx::JsonB>(sql, args))
        .map_err(|error| error.to_string())?;
    match found.map(|keys| keys.0) {
        Some(serde_json::Value::Array(keys)) => Ok(keys),
        _ => Ok(Vec::new()),
    }
}

/// A partial or expression index: evaluates its key expressions (and predicate) over the merged
/// hot+cold view and over the new row, and returns the primary keys of the other rows with the same keys.
/// Also takes the advisory lock that serialises writers of the same key values. A new row the
/// predicate excludes, or (without `NULLS NOT DISTINCT`) with a NULL key, cannot conflict.
fn expression_conflict_exists(
    table_oid: pgrx::pg_sys::Oid,
    spec: &UniqueSpec,
    new: &serde_json::Value,
    pk_columns: &[String],
    lock: bool,
) -> Result<Vec<serde_json::Value>, String> {
    let relation = super::qualified_relation(table_oid)?.quoted();
    let quote = koldstore_common::sql::ident::quote_ident;
    let keys = spec.keys.as_deref().unwrap_or_default();
    let select = keys
        .iter()
        .enumerate()
        .map(|(i, key)| format!("({key}) AS k{i}"))
        .chain(pk_columns.iter().enumerate().map(|(i, col)| format!("{} AS p{i}", quote(col))))
        .collect::<Vec<_>>()
        .join(", ");
    let pred = spec.pred.as_deref().map_or_else(|| "true".to_string(), |pred| format!("({pred})"));
    let same = (0..keys.len())
        .map(|i| if spec.nnd { format!("t.k{i} IS NOT DISTINCT FROM n.k{i}") } else { format!("t.k{i} = n.k{i}") })
        .collect::<Vec<_>>()
        .join(" AND ");
    let other_row = (0..pk_columns.len())
        .map(|i| format!("t.p{i} IS NOT DISTINCT FROM n.p{i}"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let new_row = super::populated_row_sql(table_oid, "$1")?;
    let new_side = format!("SELECT {select} FROM {new_row} AS r WHERE {pred}");
    let args = [DatumWithOid::from(pgrx::JsonB(new.clone()))];
    if lock {
        let key_row = (0..keys.len()).map(|i| format!("n.k{i}")).collect::<Vec<_>>().join(", ");
        let lock_sql = format!(
            "SELECT pg_advisory_xact_lock(hashtextextended({prefix} || ROW({key_row}, NULL)::text, 0)) \
             FROM ({new_side}) AS n",
            prefix = super::guard::quote_sql_literal(&format!(
                "koldstore.uniq:{}:{}:",
                table_oid.to_u32(),
                spec.index.as_deref().unwrap_or_default()
            )),
        );
        pgrx::Spi::run_with_args(&lock_sql, &args).map_err(|error| error.to_string())?;
    }
    let pk_object = {
        let pairs = pk_columns
            .iter()
            .enumerate()
            .map(|(i, col)| format!("{}, t.p{i}", super::guard::quote_sql_literal(col)))
            .collect::<Vec<_>>()
            .join(", ");
        format!("jsonb_build_object({pairs})")
    };
    let sql = format!(
        "SELECT coalesce(jsonb_agg({pk_object}), '[]') FROM (SELECT {select} FROM {relation} WHERE {pred}) AS t, \
         ({new_side}) AS n WHERE ({same}) AND NOT ({other_row})"
    );
    conflicting_keys(&sql, &args)
}

/// For an `INSERT ... ON CONFLICT` (with `koldstore.hydrate_on_write`): hydrates every row in
/// `keys` and lets native conflict handling decide. `false` when the statement is not such an
/// upsert and the guard must refuse as before.
fn hydrate_for_upsert(table_oid: pgrx::pg_sys::Oid, keys: &[serde_json::Value]) -> bool {
    if !crate::hooks::upsert_hydrate::is_upsert(table_oid) {
        return false;
    }
    for key in keys {
        crate::hooks::upsert_hydrate::hydrate_pk(table_oid, key)
            .unwrap_or_else(|error| pgrx::error!("cold-DML upsert hydration failed: {error}"));
    }
    true
}

/// Backing function for the unique half of the per-table guard trigger. `old_row` is NULL for
/// an INSERT. Raises a unique-violation error when a conflicting row exists in hot or cold.
#[pgrx::pg_extern(name = "_cold_unique_guard_check", schema = "koldstore")]
pub fn cold_unique_guard_check_pg(
    table_oid: pgrx::pg_sys::Oid,
    new_row: pgrx::JsonB,
    old_row: Option<pgrx::JsonB>,
    specs: pgrx::JsonB,
    table_name: &str,
) {
    if super::guard::suspended() {
        return;
    }
    let specs: Vec<UniqueSpec> = serde_json::from_value(specs.0)
        .unwrap_or_else(|error| pgrx::error!("cold-DML unique guard failed: bad spec: {error}"));
    let pk_columns = super::primary_key_columns(table_oid)
        .unwrap_or_else(|error| pgrx::error!("cold-DML unique guard failed: {error}"));
    let written_earlier = crate::txn_writes::was_written(table_oid);
    let old = old_row.as_ref().map(|row| &row.0);
    for spec in &specs {
        if !needs_check(spec, &new_row.0, old) {
            continue;
        }
        if !spec.is_plain() {
            let fail_keys =
                |error: String| -> Vec<serde_json::Value> { pgrx::error!("cold-DML unique guard failed: {error}") };
            let mut keys = expression_conflict_exists(table_oid, spec, &new_row.0, &pk_columns, true)
                .unwrap_or_else(fail_keys);
            if !keys.is_empty() && !written_earlier && crate::guc::insert_guard_fence() && crate::guc::hydrate_fence_mirror() {
                keys = super::key_lock::with_current_view(|| {
                    expression_conflict_exists(table_oid, spec, &new_row.0, &pk_columns, false)
                })
                .unwrap_or_else(fail_keys);
            }
            if !keys.is_empty() && old.is_none() && hydrate_for_upsert(table_oid, &keys) {
                continue;
            }
            if !keys.is_empty() {
                pgrx::ereport!(
                    ERROR,
                    pgrx::PgSqlErrorCode::ERRCODE_UNIQUE_VIOLATION,
                    format!(
                        "duplicate key value violates unique index {} on managed table {table_name}; a row with \
                         the same key already exists (hot or cold)",
                        spec.index.as_deref().unwrap_or_default()
                    )
                );
            }
            continue;
        }
        // Serialise concurrent writers of the same value: the hot unique index cannot see a
        // value a concurrent transaction is about to write alongside a cold duplicate.
        let key = format!(
            "koldstore.uniq:{}:{}:{}",
            table_oid.to_u32(),
            spec.cols.join(","),
            spec.cols
                .iter()
                .map(|col| {
                    column_value(&new_row.0, col).map_or_else(String::new, ToString::to_string)
                })
                .collect::<Vec<_>>()
                .join("\u{1f}")
        );
        let lock_args = [DatumWithOid::from(key)];
        pgrx::Spi::run_with_args("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", &lock_args)
            .unwrap_or_else(|error| pgrx::error!("cold-DML unique guard failed: {error}"));

        let mut keys = conflict_exists(table_oid, spec, &new_row.0, &pk_columns)
            .unwrap_or_else(|error| pgrx::error!("cold-DML unique guard failed: {error}"));
        // Same mirror-lag fence as the primary-key guard: a delete committed moments ago may not be
        // masked from cold reads yet.
        if !keys.is_empty() && !written_earlier && crate::guc::insert_guard_fence() && crate::guc::hydrate_fence_mirror() {
            keys = super::key_lock::with_current_view(|| conflict_exists(table_oid, spec, &new_row.0, &pk_columns))
                .unwrap_or_else(|error| pgrx::error!("cold-DML unique guard failed: {error}"));
        }
        // INSERT ... ON CONFLICT: the holder becomes hot and native conflict handling decides.
        if !keys.is_empty() && old.is_none() && hydrate_for_upsert(table_oid, &keys) {
            continue;
        }
        if !keys.is_empty() {
            pgrx::ereport!(
                ERROR,
                pgrx::PgSqlErrorCode::ERRCODE_UNIQUE_VIOLATION,
                format!(
                    "duplicate key value violates unique constraint on managed table {table_name} \
                     (columns: {}); a row with these values already exists (hot or cold)",
                    spec.cols.join(", ")
                )
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{needs_check, UniqueSpec};

    fn spec(nnd: bool) -> UniqueSpec {
        UniqueSpec { cols: vec!["email".to_string()], nnd, index: None, keys: None, pred: None }
    }

    #[test]
    fn null_values_do_not_conflict_unless_nulls_not_distinct() {
        let row = json!({"id": 1, "email": null});
        assert!(!needs_check(&spec(false), &row, None));
        assert!(needs_check(&spec(true), &row, None));
    }

    #[test]
    fn expression_keys_are_checked_even_over_null_columns() {
        let expr = UniqueSpec {
            cols: vec!["email".to_string()],
            nnd: false,
            index: Some("u_lower".to_string()),
            keys: Some(vec!["coalesce(email, 'none')".to_string()]),
            pred: None,
        };
        assert!(needs_check(&expr, &json!({"id": 1, "email": null}), None));
        // an UPDATE that leaves every column the index reads unchanged is still skipped
        let old = json!({"id": 1, "email": "a", "n": 1});
        assert!(!needs_check(&expr, &json!({"id": 1, "email": "a", "n": 2}), Some(&old)));
    }

    #[test]
    fn unchanged_columns_skip_the_check_on_update() {
        let old = json!({"id": 1, "email": "a"});
        assert!(!needs_check(&spec(false), &json!({"id": 1, "email": "a", "n": 2}), Some(&old)));
        assert!(needs_check(&spec(false), &json!({"id": 1, "email": "b"}), Some(&old)));
    }
}
