//! Checks schema changes against rows that are only in cold storage.
//!
//! PostgreSQL fills new columns and validates constraints for heap rows alone. The DDL hook
//! takes a [`snapshot`] before the statement and calls [`verify`] after it: whatever the
//! statement added is checked through the merged hot+cold view, and an error rolls it back.

use pgrx::datum::DatumWithOid;
use pgrx::pg_sys;

const REBUILD: &str = "apply it with koldstore.rebuild_table(table, 'ALTER TABLE ...')";

/// Everything about `$1`, or any partition under it, that existing rows must satisfy.
/// One row per fact: `key` identifies it, `probe` selects one violating row, `refusal`
/// explains why it cannot be applied to cold rows at all.
const FACTS: &str = r#"
WITH rels AS (
  SELECT r.oid, r.oid::regclass::text AS name
  FROM (SELECT $1::oid AS oid
        UNION SELECT t.relid::oid FROM pg_catalog.pg_partition_tree($1::oid) t) x
  JOIN pg_catalog.pg_class r ON r.oid = x.oid
  JOIN koldstore.schemas s ON s.table_oid::oid = r.oid AND s.active
)
-- Columns: cold rows read a column they predate as its missing value -- the constant default
-- PostgreSQL stored when it was added (atthasmissing, attmissingval), else NULL -- exactly like heap
-- rows of that age. A column whose existing rows each need their own value (identity, generated, a
-- volatile default: PostgreSQL rewrites the heap for those) cannot be given to cold rows.
SELECT r.oid AS relid, 'column ' || a.attnum AS key, NULL::text AS probe,
       CASE WHEN a.attidentity <> '' OR a.attgenerated <> ''
                 OR (NOT a.atthasmissing
                     AND (a.atthasdef OR a.attnotnull OR t.typnotnull OR t.typdefault IS NOT NULL))
            THEN pg_catalog.format(
              'new column %I of %s needs a value computed for each existing row (identity, generated, a '
              'volatile default, or a domain with constraints), which cold rows cannot get (add it with '
              'a constant default, or without a default and use ALTER COLUMN ... SET DEFAULT for new '
              'rows only, or %s)',
              a.attname, r.name, $2) END AS refusal
FROM rels r
JOIN pg_catalog.pg_attribute a ON a.attrelid = r.oid AND a.attnum > 0 AND NOT a.attisdropped
JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
UNION ALL
-- Generated expressions: cold rows keep the values already computed.
SELECT r.oid, 'generated ' || a.attnum || ' ' || pg_catalog.pg_get_expr(d.adbin, d.adrelid), NULL,
       pg_catalog.format('cold rows of %s would keep the old values of generated column %I (%s)',
                         r.name, a.attname, $2)
FROM rels r
JOIN pg_catalog.pg_attribute a ON a.attrelid = r.oid AND a.attgenerated <> '' AND NOT a.attisdropped
JOIN pg_catalog.pg_attrdef d ON d.adrelid = r.oid AND d.adnum = a.attnum
UNION ALL
-- NOT NULL. num_nulls, because the planner folds `IS NULL` on a NOT NULL column to false.
SELECT r.oid, 'not null ' || a.attnum,
       pg_catalog.format('SELECT 1 FROM %s WHERE pg_catalog.num_nulls(%I) > 0 LIMIT 1', r.name, a.attname),
       NULL
FROM rels r
JOIN pg_catalog.pg_attribute a ON a.attrelid = r.oid AND a.attnum > 0 AND a.attnotnull AND NOT a.attisdropped
WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint c
                  WHERE c.conrelid = r.oid AND c.contype = 'n' AND NOT c.convalidated
                    AND c.conkey[1] = a.attnum)
UNION ALL
SELECT r.oid, 'check ' || c.oid,
       pg_catalog.format('SELECT 1 FROM %s WHERE (%s) IS FALSE LIMIT 1', r.name,
                         pg_catalog.pg_get_expr(c.conbin, c.conrelid)),
       NULL
FROM rels r
JOIN pg_catalog.pg_constraint c ON c.conrelid = r.oid AND c.contype = 'c' AND c.convalidated
UNION ALL
SELECT r.oid, 'foreign key ' || c.oid,
       pg_catalog.format(
         'SELECT 1 FROM %s c WHERE %s AND NOT EXISTS (SELECT 1 FROM %s p WHERE %s) LIMIT 1',
         r.name,
         CASE c.confmatchtype
           WHEN 'f' THEN pg_catalog.format('pg_catalog.num_nonnulls(%s) > 0', k.child)
           ELSE pg_catalog.format('pg_catalog.num_nulls(%s) = 0', k.child) END,
         c.confrelid::regclass::text, k.matches),
       NULL
FROM rels r
JOIN pg_catalog.pg_constraint c ON c.conrelid = r.oid AND c.contype = 'f' AND c.convalidated
CROSS JOIN LATERAL (
  SELECT pg_catalog.string_agg(pg_catalog.format('c.%I', ca.attname), ', ' ORDER BY u.n) AS child,
         pg_catalog.string_agg(pg_catalog.format('p.%I OPERATOR(%I.%s) c.%I', pa.attname,
                               ns.nspname, op.oprname, ca.attname), ' AND ' ORDER BY u.n) AS matches
  FROM ROWS FROM (pg_catalog.unnest(c.conkey), pg_catalog.unnest(c.confkey), pg_catalog.unnest(c.conpfeqop))
       WITH ORDINALITY AS u(ck, pk, opr, n)
  JOIN pg_catalog.pg_attribute ca ON ca.attrelid = c.conrelid AND ca.attnum = u.ck
  JOIN pg_catalog.pg_attribute pa ON pa.attrelid = c.confrelid AND pa.attnum = u.pk
  JOIN pg_catalog.pg_operator op ON op.oid = u.opr
  JOIN pg_catalog.pg_namespace ns ON ns.oid = op.oprnamespace
) k
UNION ALL
SELECT r.oid, 'unique index ' || i.indexrelid,
       pg_catalog.format('SELECT 1 FROM %s WHERE (%s)%s GROUP BY %s HAVING pg_catalog.count(*) > 1 LIMIT 1',
         r.name,
         COALESCE(pg_catalog.pg_get_expr(i.indpred, i.indrelid), 'true'),
         CASE WHEN i.indnullsnotdistinct THEN ''
              ELSE pg_catalog.format(' AND pg_catalog.num_nulls(%s) = 0', k.cols) END,
         k.cols),
       NULL
FROM rels r
JOIN pg_catalog.pg_index i ON i.indrelid = r.oid AND i.indisunique AND NOT i.indisexclusion
CROSS JOIN LATERAL (
  SELECT pg_catalog.string_agg('(' || pg_catalog.pg_get_indexdef(i.indexrelid, n, true) || ')', ', ' ORDER BY n) AS cols
  FROM pg_catalog.generate_series(1, i.indnkeyatts) n
) k
UNION ALL
SELECT r.oid, 'exclusion ' || c.oid, NULL,
       pg_catalog.format('exclusion constraint %I cannot be checked against cold rows of %s (%s)',
                         c.conname, r.name, $2)
FROM rels r
JOIN pg_catalog.pg_constraint c ON c.conrelid = r.oid AND c.contype = 'x'
"#;

fn spi_error(error: impl std::fmt::Display) -> String {
    format!("could not check the schema change against cold data: {error}")
}

/// `(relation, key, probe, refusal)` for the current catalog state of `table_oid`.
type Fact = (pg_sys::Oid, String, Option<String>, Option<String>);

fn facts(table_oid: pg_sys::Oid) -> Result<Vec<Fact>, String> {
    crate::catalog::owner::with_extension_owner(|| {
        pgrx::Spi::connect(|client| -> Result<Vec<Fact>, pgrx::spi::Error> {
            let rows = client.select(
                FACTS,
                None,
                &[DatumWithOid::from(table_oid), DatumWithOid::from(REBUILD)],
            )?;
            let mut facts = Vec::new();
            for row in rows {
                if let (Some(relid), Some(key)) = (row.get::<pg_sys::Oid>(1)?, row.get::<String>(2)?) {
                    facts.push((relid, key, row.get::<String>(3)?, row.get::<String>(4)?));
                }
            }
            Ok(facts)
        })
        .map_err(spi_error)
    })?
}

fn has_cold_data(table_oid: pg_sys::Oid) -> Result<bool, String> {
    crate::catalog::owner::with_extension_owner(|| {
        crate::spi::select_one_sql::<bool>(
            "SELECT EXISTS (SELECT 1 FROM koldstore.cold_segments WHERE table_oid::oid = $1)",
            &[DatumWithOid::from(table_oid)],
        )
        .map_err(spi_error)
    })?
    .map(|found| found.unwrap_or(false))
}

/// What `table_oid` (and its managed partitions) already had before a statement.
pub(crate) struct Snapshot {
    table_oid: pg_sys::Oid,
    keys: Vec<(pg_sys::Oid, String)>,
}

pub(crate) fn snapshot(table_oid: pg_sys::Oid) -> Result<Snapshot, String> {
    let keys = facts(table_oid)?.into_iter().map(|(relid, key, ..)| (relid, key)).collect();
    Ok(Snapshot { table_oid, keys })
}

/// Errors when the statement added something cold rows do not, or cannot be shown to, satisfy.
/// The caller must have made the statement's catalog changes visible.
pub(crate) fn verify(before: &Snapshot) -> Result<(), String> {
    // Tables managed by this very statement have no earlier facts and no cold data yet.
    for (relid, key, probe, refusal) in facts(before.table_oid)? {
        if before.keys.iter().any(|(r, k)| *r == relid && *k == key) || !has_cold_data(relid)? {
            continue;
        }
        if let Some(refusal) = refusal {
            return Err(refusal);
        }
        if let Some(probe) = probe {
            // A transaction's own uncommitted deletes can leave their cold versions visible.
            // Extra rows can only cause a refusal, so earlier writes need not block the check,
            // except for a foreign key, where an extra parent row would hide a violation.
            let violated = if key.starts_with("foreign key") {
                violates(&probe)?
            } else {
                crate::txn_writes::with_check_suppressed(|| violates(&probe))?
            };
            if violated {
                let name = crate::txn_writes::relation_display_name(relid);
                return Err(format!(
                    "rows of {name}, including cold storage, violate the new {} (checked: {probe})",
                    key.trim_end_matches(|c: char| c.is_ascii_digit() || c == ' ')
                ));
            }
        }
    }
    Ok(())
}

/// Managed-table columns whose type is `$1` or a domain over it, as
/// `(relation oid, column name, column type)`. Composite fields are not listed: PostgreSQL
/// itself refuses ALTER DOMAIN while a composite column uses the domain.
const DOMAIN_COLUMNS: &str = r#"
WITH RECURSIVE doms(oid) AS (
  SELECT $1::oid
  UNION SELECT t.oid FROM pg_catalog.pg_type t JOIN doms d ON t.typbasetype = d.oid WHERE t.typtype = 'd'
)
SELECT a.attrelid, a.attname::text, pg_catalog.format_type(a.atttypid, a.atttypmod)
FROM pg_catalog.pg_attribute a
JOIN doms ON a.atttypid = doms.oid
JOIN koldstore.schemas s ON s.table_oid::oid = a.attrelid AND s.active
WHERE a.attnum > 0 AND NOT a.attisdropped
ORDER BY a.attrelid, a.attnum
"#;

/// ALTER DOMAIN ... ADD CONSTRAINT / VALIDATE CONSTRAINT / SET NOT NULL validates heap rows
/// only. After the statement, checks every managed column of the domain (or of a domain over it)
/// through the merged hot+cold view; an error rolls the ALTER DOMAIN back. `not_null` checks for
/// NULLs, otherwise the column's values are re-read through the domain's input function, which
/// applies all of its CHECK constraints. The caller must have made the change visible.
pub(crate) fn verify_domain_change(domain: pg_sys::Oid, not_null: bool) -> Result<(), String> {
    let columns: Vec<(pg_sys::Oid, String, String)> = crate::catalog::owner::with_extension_owner(|| {
        pgrx::Spi::connect(|client| -> Result<Vec<_>, pgrx::spi::Error> {
            let mut columns = Vec::new();
            for row in client.select(DOMAIN_COLUMNS, None, &[DatumWithOid::from(domain)])? {
                if let (Some(relid), Some(name), Some(ty)) =
                    (row.get::<pg_sys::Oid>(1)?, row.get::<String>(2)?, row.get::<String>(3)?)
                {
                    columns.push((relid, name, ty));
                }
            }
            Ok(columns)
        })
        .map_err(spi_error)
    })??;
    let quote = koldstore_common::sql::ident::quote_ident;
    for (relid, column, ty) in columns {
        if !has_cold_data(relid)? {
            continue;
        }
        let relation = crate::spi::select_one_sql::<String>(
            "SELECT $1::regclass::text",
            &[DatumWithOid::from(relid)],
        )
        .map_err(spi_error)?
        .unwrap_or_default();
        let col = quote(&column);
        let probe = if not_null {
            format!("SELECT 1 FROM {relation} WHERE pg_catalog.num_nulls({col}) > 0 LIMIT 1")
        } else {
            format!(
                "SELECT 1 FROM {relation} WHERE NOT pg_catalog.pg_input_is_valid({col}::text, {}) LIMIT 1",
                crate::sql::cold_dml::guard::quote_sql_literal_pub(&ty)
            )
        };
        if crate::txn_writes::with_check_suppressed(|| violates(&probe))? {
            let what = if not_null { "NOT NULL" } else { "domain constraint" };
            return Err(format!(
                "rows of {relation}, including cold storage, violate the new {what} on column {column} \
                 (checked: {probe})"
            ));
        }
    }
    Ok(())
}

/// Runs a probe with cold reads on and row security off, so no row can hide from it.
fn violates(probe: &str) -> Result<bool, String> {
    let nest = unsafe { pg_sys::NewGUCNestLevel() };
    let found = (|| {
        pgrx::Spi::run(
            "SELECT pg_catalog.set_config('koldstore.enable_merge_scan', 'on', true), \
                    pg_catalog.set_config('koldstore.cold_reads', 'on', true), \
                    pg_catalog.set_config('row_security', 'off', true)",
        )
        .map_err(spi_error)?;
        pgrx::Spi::connect(|client| client.select(probe, Some(1), &[]).map(|rows| !rows.is_empty()))
            .map_err(spi_error)
    })();
    // On error the transaction aborts, which restores the settings anyway.
    unsafe { pg_sys::AtEOXact_GUC(true, nest) };
    found
}
