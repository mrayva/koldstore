//! Planner statistics that cover cold rows: `koldstore.analyze_table` and
//! `koldstore.clear_table_statistics`.
//!
//! `ANALYZE` on a managed table samples only its hot heap, so on a mostly-cold table every
//! column statistic -- null fraction, distinct count, most common values, histogram -- describes
//! the few recent rows, and the planner sizes `GROUP BY`, `DISTINCT`, joins and filters from them.
//!
//! [`analyze_table_pg`] instead samples the whole table through its ordinary merged read (hot and
//! cold rows, each key resolved to its live version, so updated and deleted cold rows are not
//! counted), loads the sample into a statistics table `koldstore_stats.s<table oid>` with the same
//! column names and types, and runs PostgreSQL's own `ANALYZE` on it. Distinct counts are then
//! rescaled from the sample to the whole table (Haas and Stokes' Duj1 estimator, the one
//! `ANALYZE` uses), and the sample rows are truncated away: only the `pg_statistic` rows remain.
//! The statistics table has autovacuum off and stays empty, so a database-wide `ANALYZE` leaves
//! its statistics alone.
//!
//! At plan time `merge_scan::pg::cold_selectivity`'s statistics hook hands these rows to the
//! planner in place of the managed table's own hot-only `pg_statistic` rows, matching columns by
//! name and type, and the merge scan sizes the table as hot plus cold rows (see
//! [`statistics_relation`]).
//!
//! The sample is drawn with a full merged read of the table, so its cost is that of a
//! `SELECT count(*)`: run it after large flushes or on a schedule, not per statement.

use std::ffi::CString;

use pgrx::datum::DatumWithOid;
use pgrx::pg_sys;
use serde_json::{Value, json};

use super::backup::{authorize, json_query, managed_table_oids};

/// Schema holding one statistics table per analyzed managed table.
pub(crate) const STATISTICS_SCHEMA: &str = "koldstore_stats";

/// Name of the statistics table of `table_oid` inside [`STATISTICS_SCHEMA`].
fn statistics_table_name(table_oid: pg_sys::Oid) -> String {
    format!("s{}", table_oid.to_u32())
}

fn qualified_statistics_table(table_oid: pg_sys::Oid) -> String {
    format!("{STATISTICS_SCHEMA}.{}", statistics_table_name(table_oid))
}

/// The statistics table of `table_oid`, if one exists. Catalog-cache lookups only, so it is
/// cheap enough for the planner's statistics hook.
#[must_use]
pub(crate) fn statistics_relation(table_oid: pg_sys::Oid) -> Option<pg_sys::Oid> {
    let schema = CString::new(STATISTICS_SCHEMA).ok()?;
    let name = CString::new(statistics_table_name(table_oid)).ok()?;
    unsafe {
        let namespace = pg_sys::get_namespace_oid(schema.as_ptr(), true);
        if namespace == pg_sys::InvalidOid {
            return None;
        }
        let relation = pg_sys::get_relname_relid(name.as_ptr(), namespace);
        (relation != pg_sys::InvalidOid).then_some(relation)
    }
}

/// Samples the whole of a managed table and installs planner statistics that cover its cold
/// rows. `sample_rows` defaults to what `ANALYZE` would sample (300 x the statistics target).
#[pgrx::pg_extern(name = "analyze_table", schema = "koldstore", security_definer)]
pub fn analyze_table_pg(
    table_name: pgrx::PgRelation,
    sample_rows: pgrx::default!(Option<i32>, "NULL"),
) -> pgrx::JsonB {
    let table = table_name.oid();
    authorize(Some(table), "analyze table");
    analyze_value(table, sample_rows)
        .map(pgrx::JsonB)
        .unwrap_or_else(|error| pgrx::error!("analyze table failed: {error}"))
}

/// Removes the cold-covering statistics of a managed table; its own hot-only `pg_statistic`
/// rows are used again.
#[pgrx::pg_extern(name = "clear_table_statistics", schema = "koldstore", security_definer)]
pub fn clear_table_statistics_pg(table_name: pgrx::PgRelation) -> bool {
    let table = table_name.oid();
    authorize(Some(table), "clear table statistics");
    let existed = statistics_relation(table).is_some();
    drop_statistics_table(table)
        .unwrap_or_else(|error| pgrx::error!("clear table statistics failed: {error}"));
    existed
}

/// Drops the statistics table of `table_oid` if it has one. Called when the table is dropped or
/// unmanaged.
///
/// # Errors
///
/// Returns an error when the `DROP TABLE` fails.
pub(crate) fn drop_statistics_table(table_oid: pg_sys::Oid) -> Result<(), String> {
    if statistics_relation(table_oid).is_none() {
        return Ok(());
    }
    let statement = format!("DROP TABLE IF EXISTS {}", qualified_statistics_table(table_oid));
    crate::catalog::owner::with_extension_owner(|| {
        pgrx::Spi::run(&statement).map_err(|error| error.to_string())
    })??;
    crate::catalog::cache::invalidate_table_globally(table_oid);
    Ok(())
}

fn run(statement: &str) -> Result<(), String> {
    pgrx::Spi::run(statement).map_err(|error| format!("{error} ({statement})"))
}

fn analyze_value(table: pg_sys::Oid, sample_rows: Option<i32>) -> Result<Value, String> {
    managed_table_oids(Some(table))?;
    let table_type = crate::spi::select_one_sql::<String>(
        "SELECT table_type FROM koldstore.schemas WHERE table_oid = $1 AND active",
        &[DatumWithOid::from(table)],
    )
    .map_err(|error| error.to_string())?
    .unwrap_or_default();
    if table_type != "shared" {
        return Err(format!(
            "only shared tables can be analyzed; this table is {table_type}-scoped, and its \
             merged read covers one scope at a time"
        ));
    }

    // The relation, its columns and an estimate of its live rows.
    let shape = json_query(
        "SELECT jsonb_build_object(
             'relation', format('%I.%I', n.nspname, c.relname),
             'hot_rows', GREATEST(COALESCE(s.n_live_tup, 0), 0),
             'statistics_target', current_setting('default_statistics_target')::int,
             'columns', COALESCE((
                 SELECT jsonb_agg(jsonb_build_object(
                     'name', a.attname,
                     'quoted', quote_ident(a.attname),
                     'statistics_target', a.attstattarget)
                     ORDER BY a.attnum)
                 FROM pg_attribute a
                 WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped), '[]'::jsonb)
         )::text
         FROM pg_class c
         JOIN pg_namespace n ON n.oid = c.relnamespace
         LEFT JOIN pg_stat_all_tables s ON s.relid = c.oid
         WHERE c.oid = $1",
        &[DatumWithOid::from(table)],
    )?;
    let relation = shape["relation"].as_str().ok_or("relation not found")?.to_string();
    let columns = shape["columns"].as_array().cloned().unwrap_or_default();
    if columns.is_empty() {
        return Err("table has no columns".to_string());
    }
    let hot_rows = shape["hot_rows"].as_f64().unwrap_or(0.0);
    let cold_rows = crate::catalog::cache::cached_cold_row_count_hint(table).unwrap_or(0) as f64;
    let estimated_rows = (hot_rows + cold_rows).max(1.0);
    let target = shape["statistics_target"].as_i64().unwrap_or(100).max(1);
    let sample_target = match sample_rows {
        Some(rows) if rows > 0 => f64::from(rows),
        _ => (300 * target) as f64,
    };
    let fraction = (sample_target / estimated_rows).min(1.0);

    let statistics_table = qualified_statistics_table(table);
    let column_list = columns
        .iter()
        .filter_map(|column| column["quoted"].as_str())
        .collect::<Vec<_>>()
        .join(", ");

    // The sample: an ordinary merged read, so cold rows superseded by newer versions or deleted
    // are not counted, run as the extension owner, so row-level security hides nothing (ANALYZE
    // samples every row too) and ordinary roles cannot read the statistics table (pg_stats only
    // shows tables the viewer may select from). CREATE TABLE AS rather than INSERT ... SELECT:
    // the merge scan only plans managed tables read by SELECT statements, so an INSERT's source
    // would be read hot-only. Column types, typmods and collations follow the columns read.
    let sample_filter = if fraction >= 1.0 {
        String::new()
    } else {
        format!(" WHERE random() < {fraction}")
    };
    let sampled = crate::catalog::owner::with_extension_owner(|| -> Result<i64, String> {
        run(&format!("CREATE SCHEMA IF NOT EXISTS {STATISTICS_SCHEMA}"))?;
        drop_orphaned_statistics_tables()?;
        run(&format!("DROP TABLE IF EXISTS {statistics_table}"))?;
        run(&format!(
            "CREATE TABLE {statistics_table} \
             WITH (autovacuum_enabled = false, toast.autovacuum_enabled = false) \
             AS SELECT {column_list} FROM {relation}{sample_filter}"
        ))?;
        run(&format!("COMMENT ON TABLE {statistics_table} IS {}", quote_literal(&format!(
            "koldstore planner statistics of {relation} (oid {}); see koldstore.analyze_table",
            table.to_u32()
        ))))?;
        for column in &columns {
            let per_column = column["statistics_target"].as_i64().unwrap_or(-1);
            if per_column >= 0 {
                run(&format!(
                    "ALTER TABLE {statistics_table} ALTER COLUMN {} SET STATISTICS {per_column}",
                    column["quoted"].as_str().unwrap_or_default()
                ))?;
            }
        }
        Ok(crate::spi::select_one_sql::<i64>(&format!("SELECT count(*) FROM {statistics_table}"), &[])
            .map_err(|error| error.to_string())?
            .unwrap_or(0))
    })??;
    let total_rows = if fraction >= 1.0 { sampled as f64 } else { estimated_rows };

    crate::catalog::owner::with_extension_owner(|| run(&format!("ANALYZE {statistics_table}")))??;
    let corrected = if fraction < 1.0 && sampled > 0 {
        rescale_distinct_counts(table, &statistics_table, &columns, total_rows)?
    } else {
        Vec::new()
    };
    crate::catalog::owner::with_extension_owner(|| run(&format!("TRUNCATE {statistics_table}")))??;
    crate::catalog::cache::invalidate_table_globally(table);

    Ok(json!({
        "table": relation,
        "statistics_table": statistics_table,
        "sampled_rows": sampled,
        "sample_fraction": fraction,
        "estimated_rows": total_rows.round(),
        "hot_rows_estimate": hot_rows.round(),
        "cold_rows": cold_rows.round(),
        "rescaled_distinct": corrected,
    }))
}

fn quote_literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// Drops statistics tables whose managed table is gone or no longer managed (for example after
/// a dump and restore gave the table a new OID).
fn drop_orphaned_statistics_tables() -> Result<(), String> {
    let orphans = json_query(
        "SELECT COALESCE(jsonb_agg(format('%I.%I', n.nspname, c.relname)), '[]'::jsonb)::text
         FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = $1 AND c.relkind = 'r' AND c.relname ~ '^s[0-9]+$'
           AND NOT EXISTS (SELECT 1 FROM koldstore.schemas s
                           WHERE s.active AND s.table_oid::text = substr(c.relname, 2))",
        &[DatumWithOid::from(STATISTICS_SCHEMA)],
    )?;
    for orphan in orphans.as_array().into_iter().flatten() {
        if let Some(name) = orphan.as_str() {
            run(&format!("DROP TABLE IF EXISTS {name}"))?;
        }
    }
    Ok(())
}

/// Rescales the distinct counts `ANALYZE` derived from the sample to the whole table.
///
/// `ANALYZE` estimates distinct values with Duj1, `n*d / (n - f1 + f1*n/N)`, where `n` is the
/// sample size, `d` the distinct values in it, `f1` the values seen exactly once and `N` the
/// table's row count -- here the statistics table's, which is the sample itself, so a column
/// whose distinct count grows with the table is underestimated. This recomputes it with the
/// managed table's estimated row count, for every column `ANALYZE` could count. A proportional
/// value is recomputed too: a sample of a column with a fixed set of values can show most of
/// them once, which `ANALYZE` stores as a fraction that would grow with the table. PostgreSQL's
/// own rules follow: no
/// singletons means every value was seen, all singletons means unique, and more than a tenth of
/// the rows is stored as a fraction.
fn rescale_distinct_counts(
    table: pg_sys::Oid,
    statistics_table: &str,
    columns: &[Value],
    total_rows: f64,
) -> Result<Vec<Value>, String> {
    let statistics_oid = statistics_relation(table).ok_or("statistics table vanished")?;
    let mut corrected = Vec::new();
    for column in columns {
        let Some(name) = column["name"].as_str() else { continue };
        let quoted = column["quoted"].as_str().unwrap_or_default();
        let current = crate::spi::select_one_sql::<f32>(
            "SELECT s.stadistinct FROM pg_statistic s
             JOIN pg_attribute a ON a.attrelid = s.starelid AND a.attnum = s.staattnum
             WHERE s.starelid = $1 AND a.attname = $2 AND NOT s.stainherit",
            &[DatumWithOid::from(statistics_oid), DatumWithOid::from(name)],
        )
        .map_err(|error| error.to_string())?;
        // No row, or 0 (unknown), means ANALYZE could not count distinct values for the column.
        if !current.is_some_and(|value| value != 0.0) {
            continue;
        }
        let counts = json_query(
            &format!(
                "SELECT jsonb_build_object('n', COALESCE(sum(c), 0), 'd', count(*),
                     'f1', count(*) FILTER (WHERE c = 1),
                     'null_frac', (SELECT stanullfrac FROM pg_statistic s
                                   JOIN pg_attribute a ON a.attrelid = s.starelid
                                                      AND a.attnum = s.staattnum
                                   WHERE s.starelid = {} AND a.attname = {} AND NOT s.stainherit))::text
                 FROM (SELECT count(*) AS c FROM {statistics_table}
                       WHERE {quoted} IS NOT NULL GROUP BY {quoted}) g",
                statistics_oid.to_u32(),
                quote_literal(name)
            ),
            &[],
        )?;
        let n = counts["n"].as_f64().unwrap_or(0.0);
        let d = counts["d"].as_f64().unwrap_or(0.0);
        let f1 = counts["f1"].as_f64().unwrap_or(0.0);
        let null_frac = counts["null_frac"].as_f64().unwrap_or(0.0).clamp(0.0, 1.0);
        if n <= 0.0 || d <= 0.0 {
            continue;
        }
        let nonnull_total = (total_rows * (1.0 - null_frac)).max(n);
        let estimate = if f1 == 0.0 {
            d
        } else if f1 >= n {
            nonnull_total
        } else {
            let duj1 = n * d / ((n - f1) + f1 * n / nonnull_total);
            duj1.clamp(d, nonnull_total)
        };
        let stored = if f1 >= n {
            -(1.0 - null_frac)
        } else if estimate > 0.1 * total_rows {
            -(estimate / total_rows).min(1.0)
        } else {
            estimate.round()
        };
        crate::catalog::owner::with_extension_owner(|| {
            pgrx::Spi::run_with_args(
                "UPDATE pg_catalog.pg_statistic s SET stadistinct = $1
                 FROM pg_catalog.pg_attribute a
                 WHERE s.starelid = $2 AND NOT s.stainherit
                   AND a.attrelid = s.starelid AND a.attnum = s.staattnum AND a.attname = $3",
                &[
                    DatumWithOid::from(stored as f32),
                    DatumWithOid::from(statistics_oid),
                    DatumWithOid::from(name),
                ],
            )
            .map_err(|error| error.to_string())
        })??;
        corrected.push(json!({
            "column": name,
            "sample_distinct": d,
            "analyze_distinct": current,
            "stored": stored,
        }));
    }
    Ok(corrected)
}
