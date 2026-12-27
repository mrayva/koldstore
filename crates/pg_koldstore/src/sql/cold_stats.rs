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
//! **Partitioned tables.** `analyze_table(parent)` analyzes every managed partition as above and
//! then the parent itself: a sample drawn from every leaf partition (managed or not), whose
//! statistics the hook hands the planner for a read of the parent with its partitions -- what
//! `ANALYZE` keeps as the parent's inherited statistics, from hot rows only.
//!
//! **Sampling.** With enough cold row groups, the cold rows are not all read: the merge scan opens
//! a random share of the table's Parquet row groups (`merge_scan::pg::ColdSample`), enough for
//! about five times the cold rows the sample needs and at most about five sampled rows per group,
//! and passes hot rows on at the same rate, so every live row has the same chance to be sampled.
//! Rows are kept by a hash of their primary key under a per-call seed, which decides the same way
//! wherever the filter is checked (the merge scan checks a hot row's deterministic quals in its
//! native child and again on its own output).
//! Hot rows are still all read, since they decide which cold rows are live. A cold row whose newer
//! version or delete marker is in a row group that was not read can be counted; compaction keeps
//! such rows few. `koldstore.cold_statistics_sample_row_groups = off` reads every row instead.
//!
//! The maintenance worker repeats the analysis for a table (a partitioned parent: its own
//! statistics only) once enough of it has changed since ([`refresh_tick`], what it compares
//! against kept in `koldstore.table_statistics`).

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
/// rows. `sample_rows` defaults to what `ANALYZE` would sample (300 x the statistics target). For
/// a partitioned table, every managed partition is analyzed, then the parent as a whole.
#[pgrx::pg_extern(name = "analyze_table", schema = "koldstore", security_definer)]
pub fn analyze_table_pg(
    table_name: pgrx::PgRelation,
    sample_rows: pgrx::default!(Option<i32>, "NULL"),
) -> pgrx::JsonB {
    let table = table_name.oid();
    authorize(Some(table), "analyze table");
    let result = if is_partitioned(table) {
        analyze_partitioned(table, sample_rows)
    } else {
        analyze_value(table, sample_rows)
    };
    result
        .map(pgrx::JsonB)
        .unwrap_or_else(|error| pgrx::error!("analyze table failed: {error}"))
}

/// `analyze_table` on a partitioned table: every managed partition, then the parent.
fn analyze_partitioned(parent: pg_sys::Oid, sample_rows: Option<i32>) -> Result<Value, String> {
    let partitions = managed_partitions(parent)?;
    for partition in &partitions {
        authorize(Some(*partition), "analyze table");
        require_full_sample(*partition)?;
    }
    let mut reports = Vec::with_capacity(partitions.len());
    for partition in partitions {
        reports.push(analyze_value(partition, sample_rows)?);
    }
    let mut report = analyze_value(parent, sample_rows)?;
    report["partitions"] = Value::Array(reports);
    Ok(report)
}

/// Removes the cold-covering statistics of a managed table (for a partitioned table, its own and
/// every managed partition's); its own hot-only `pg_statistic` rows are used again.
#[pgrx::pg_extern(name = "clear_table_statistics", schema = "koldstore", security_definer)]
pub fn clear_table_statistics_pg(table_name: pgrx::PgRelation) -> bool {
    let table = table_name.oid();
    authorize(Some(table), "clear table statistics");
    let mut tables = vec![table];
    if is_partitioned(table) {
        let partitions = managed_partitions(table)
            .unwrap_or_else(|error| pgrx::error!("clear table statistics failed: {error}"));
        for partition in &partitions {
            authorize(Some(*partition), "clear table statistics");
        }
        tables.extend(partitions);
    }
    let mut existed = false;
    for table in tables {
        existed |= statistics_relation(table).is_some();
        drop_statistics_table(table)
            .unwrap_or_else(|error| pgrx::error!("clear table statistics failed: {error}"));
    }
    existed
}

fn is_partitioned(table: pg_sys::Oid) -> bool {
    crate::sql::migrate::partition::is_partitioned_parent(table)
}

/// The managed leaf partitions of a partitioned table.
fn managed_partitions(parent: pg_sys::Oid) -> Result<Vec<pg_sys::Oid>, String> {
    Ok(crate::sql::migrate::partition::leaf_oids(parent)?
        .into_iter()
        .filter(|leaf| crate::catalog::cache::is_managed_relation(*leaf))
        .collect())
}

/// The tables whose rows make up `table`: its leaf partitions (managed or not) when it is
/// partitioned, else the table itself.
fn member_tables(table: pg_sys::Oid) -> Result<Vec<pg_sys::Oid>, String> {
    if is_partitioned(table) {
        crate::sql::migrate::partition::leaf_oids(table)
    } else {
        Ok(vec![table])
    }
}

/// Checks that the sample can see every row of a user-scoped managed table.
///
/// Like `ANALYZE` on a table with row-level security, the statistics cover every user's rows: the
/// sample runs as the extension owner, and a read that bypasses row-level security is not narrowed
/// to `koldstore.user_id`'s scope, hot or cold. An extension owner without that right would see
/// only the rows the scope policy allows (none while `koldstore.user_id` is unset), so a scoped
/// table is refused then. Before 2026-12-26 every user-scoped table was refused.
fn require_full_sample(table: pg_sys::Oid) -> Result<(), String> {
    let table_type = crate::spi::select_one_sql::<String>(
        "SELECT table_type FROM koldstore.schemas WHERE table_oid = $1 AND active",
        &[DatumWithOid::from(table)],
    )
    .map_err(|error| error.to_string())?
    .unwrap_or_default();
    if table_type == "shared" {
        return Ok(());
    }
    let bypasses = crate::spi::select_one_sql::<bool>(
        "SELECT r.rolsuper OR r.rolbypassrls FROM pg_extension e JOIN pg_roles r ON r.oid = e.extowner \
         WHERE e.extname = 'koldstore'",
        &[],
    )
    .map_err(|error| error.to_string())?
    .unwrap_or(false);
    if bypasses {
        return Ok(());
    }
    let name = crate::spi::select_one_sql::<String>(
        "SELECT $1::regclass::text",
        &[DatumWithOid::from(table)],
    )
    .map_err(|error| error.to_string())?
    .unwrap_or_default();
    Err(format!(
        "{name} is {table_type}-scoped and the koldstore extension owner does not bypass row-level \
         security, so a sample would see only the rows the scope policy shows it"
    ))
}

/// Drops the statistics table of `table_oid` if it has one. Called when the table is dropped or
/// unmanaged.
///
/// # Errors
///
/// Returns an error when the `DROP TABLE` fails.
pub(crate) fn drop_statistics_table(table_oid: pg_sys::Oid) -> Result<(), String> {
    if state_table_exists()? {
        crate::catalog::owner::with_extension_owner(|| {
            pgrx::Spi::run_with_args(
                "DELETE FROM koldstore.table_statistics WHERE table_oid = $1",
                &[DatumWithOid::from(table_oid)],
            )
            .map_err(|error| error.to_string())
        })??;
    }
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
    let partitioned = is_partitioned(table);
    let members = member_tables(table)?;
    if partitioned {
        let managed = managed_partitions(table)?;
        if managed.is_empty() {
            return Err("no partition of this table is managed by koldstore".to_string());
        }
        for partition in managed {
            require_full_sample(partition)?;
        }
    } else {
        managed_table_oids(Some(table))?;
        require_full_sample(table)?;
    }

    // The relation, its columns and an estimate of its live rows.
    let shape = json_query(
        "SELECT jsonb_build_object(
             'relation', format('%I.%I', n.nspname, c.relname),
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
         WHERE c.oid = $1",
        &[DatumWithOid::from(table)],
    )?;
    let relation = shape["relation"].as_str().ok_or("relation not found")?.to_string();
    let columns = shape["columns"].as_array().cloned().unwrap_or_default();
    if columns.is_empty() {
        return Err("table has no columns".to_string());
    }
    let mut hot_rows = 0.0;
    let mut cold_rows = 0.0;
    for member in &members {
        hot_rows += hot_row_estimate(*member)?;
        cold_rows += crate::catalog::cache::cached_cold_row_count_hint(*member).unwrap_or(0).max(0) as f64;
    }
    let estimated_rows = estimated_total_rows(table)?;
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

    // What each member contributes: a read of its rows that keeps each with probability
    // `fraction`, through a row-group sample of its cold rows when that is much cheaper.
    let mut reads = Vec::with_capacity(members.len());
    let mut samples = Vec::new();
    let (mut groups_read, mut groups_total) = (0_usize, 0_usize);
    let seed = unsafe { pg_sys::pg_prng_int64(&raw mut pg_sys::pg_global_prng_state) };
    for member in &members {
        let source = if partitioned {
            format!("ONLY {}", qualified_name(*member)?)
        } else {
            relation.clone()
        };
        let managed = crate::catalog::cache::is_managed_relation(*member);
        let mut keep = fraction;
        if fraction < 1.0 && crate::guc::cold_statistics_sample_row_groups() && managed {
            let segments = cold_row_groups(*member)?;
            groups_total += segments.iter().map(|(_, groups, _)| *groups).sum::<usize>();
            if let Some((chosen, share)) = choose_row_groups(&segments, fraction) {
                groups_read += chosen.values().map(Vec::len).sum::<usize>();
                keep = fraction / share;
                samples.push((
                    *member,
                    crate::merge_scan::pg::ColdSample { row_groups: chosen, hot_keep: share },
                ));
            } else {
                groups_read += segments.iter().map(|(_, groups, _)| *groups).sum::<usize>();
            }
        }
        reads.push(if keep >= 1.0 {
            format!("SELECT {column_list} FROM {source}")
        } else if managed {
            // A hash of the primary key under a per-analysis seed: it decides the same way
            // wherever the filter is checked. (Before 2026-12-26 the merge scan also applied a
            // volatile filter twice to hot rows, so `random()` kept them at `keep` squared.)
            let key = primary_key_columns(*member)?;
            format!(
                "SELECT {column_list} FROM {source} \
                 WHERE (hashtextextended(ROW({key})::text, {seed}) & {KEEP_MASK})::float8 < {}",
                keep * KEEP_SCALE
            )
        } else {
            format!("SELECT {column_list} FROM {source} WHERE random() < {keep}")
        });
    }
    let sample_query = reads.join(" UNION ALL ");
    let row_group_sampled = !samples.is_empty();

    // The sample: an ordinary merged read, so cold rows superseded by newer versions or deleted
    // are not counted, run as the extension owner, so row-level security hides nothing (ANALYZE
    // samples every row too) and ordinary roles cannot read the statistics table (pg_stats only
    // shows tables the viewer may select from). CREATE TABLE AS takes the column types, typmods
    // and collations from the columns read.
    let sampled = crate::catalog::owner::with_extension_owner(|| -> Result<i64, String> {
        run(&format!("CREATE SCHEMA IF NOT EXISTS {STATISTICS_SCHEMA}"))?;
        drop_orphaned_statistics_tables()?;
        run(&format!("DROP TABLE IF EXISTS {statistics_table}"))?;
        {
            let _sampled: Vec<crate::merge_scan::pg::SampledRelation> = samples
                .into_iter()
                .map(|(member, sample)| crate::merge_scan::pg::SampledRelation::new(member, sample))
                .collect();
            run(&format!(
                "CREATE TABLE {statistics_table} \
                 WITH (autovacuum_enabled = false, toast.autovacuum_enabled = false) \
                 AS {sample_query}"
            ))?;
        }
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
    // The sample keeps every live row with probability `fraction` (a superseded or deleted cold
    // version is not a live row: the merged read drops it), so it also measures how many rows
    // are live. The stored cold versions overstate them by every version since superseded;
    // `cold_live_share` is the part of them still live, which the planner applies to the cold
    // row count (`koldstore.table_statistics.cold_live_share`). Hot rows are always live.
    // A shortfall within the sample's own noise (four standard deviations of the live-row
    // estimate, binomial; a row-group sample varies more, which the margin absorbs) counts as
    // none, so a table without superseded versions keeps its stored count exactly.
    let live_rows = if fraction >= 1.0 { sampled as f64 } else { sampled as f64 / fraction };
    let cold_live_share = (cold_rows > 0.0 && sampled > 0).then(|| {
        let measured = ((live_rows - hot_rows) / cold_rows).clamp(0.0, 1.0);
        let noise = if fraction >= 1.0 {
            0.0
        } else {
            live_rows * ((1.0 - fraction) / sampled as f64).sqrt()
        };
        if (1.0 - measured) * cold_rows <= 4.0 * noise { 1.0 } else { measured }
    });
    let total_rows = match cold_live_share {
        Some(share) => (hot_rows + cold_rows * share).max(1.0),
        None => estimated_rows,
    };

    crate::catalog::owner::with_extension_owner(|| run(&format!("ANALYZE {statistics_table}")))??;
    let corrected = if fraction < 1.0 && sampled > 0 {
        rescale_distinct_counts(table, &statistics_table, &columns, total_rows)?
    } else {
        Vec::new()
    };
    crate::catalog::owner::with_extension_owner(|| run(&format!("TRUNCATE {statistics_table}")))??;
    crate::catalog::cache::invalidate_table_globally(table);
    record_state(table, sample_rows, estimated_rows, cold_live_share)?;

    let mut report = json!({
        "table": relation,
        "statistics_table": statistics_table,
        "sampled_rows": sampled,
        "sample_fraction": fraction,
        "estimated_rows": total_rows.round(),
        "hot_rows_estimate": hot_rows.round(),
        "cold_rows": cold_rows.round(),
        "cold_live_share": cold_live_share,
        "rescaled_distinct": corrected,
    });
    if groups_total > 0 {
        report["cold_row_groups"] = json!(groups_total);
        report["cold_row_groups_read"] = json!(groups_read);
        report["row_group_sample"] = json!(row_group_sampled);
    }
    if partitioned {
        report["leaf_partitions"] = json!(members.len());
    }
    Ok(report)
}

/// A sample filter keeps a row when the low 52 bits of its key's hash, scaled to [0, 1), fall
/// below the keep rate.
const KEEP_MASK: i64 = (1 << 52) - 1;
const KEEP_SCALE: f64 = (1_i64 << 52) as f64;

/// The primary-key columns of a managed table, quoted and comma-separated.
fn primary_key_columns(table: pg_sys::Oid) -> Result<String, String> {
    crate::spi::select_one_sql::<String>(
        "SELECT string_agg(quote_ident(a.attname), ', ' ORDER BY k.ord)
         FROM pg_index i
         CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
         JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
         WHERE i.indrelid = $1 AND i.indisprimary",
        &[DatumWithOid::from(table)],
    )
    .map_err(|error| error.to_string())?
    .ok_or_else(|| "managed table has no primary key".to_string())
}

/// `schema.name` of a relation, quoted.
fn qualified_name(table: pg_sys::Oid) -> Result<String, String> {
    crate::spi::select_one_sql::<String>(
        "SELECT format('%I.%I', n.nspname, c.relname) FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = $1",
        &[DatumWithOid::from(table)],
    )
    .map_err(|error| error.to_string())?
    .ok_or_else(|| format!("relation {} not found", table.to_u32()))
}

/// Path, row-group count and row count of every active cold segment of a managed table, as its
/// merged read sees them (every scope's: `scope_key` is empty for all of them).
fn cold_row_groups(table: pg_sys::Oid) -> Result<Vec<(String, usize, u64)>, String> {
    let rows = json_query(
        "SELECT COALESCE(jsonb_agg(jsonb_build_array(path, row_group_count, row_count) ORDER BY path), '[]'::jsonb)::text
         FROM koldstore.cold_segments
         WHERE table_oid = $1 AND status = 'active' AND scope_key = ''",
        &[DatumWithOid::from(table)],
    )?;
    Ok(rows
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| {
            let path = row.get(0)?.as_str()?.to_string();
            let groups = usize::try_from(row.get(1)?.as_u64()?).ok()?;
            let rows = row.get(2)?.as_u64()?;
            Some((path, groups, rows))
        })
        .collect())
}

/// Picks the row groups a sample at rate `fraction` reads, uniformly at random: enough for five
/// times the cold rows the sample needs, and at least a fifth as many groups as sampled cold rows
/// (row groups hold related rows, flushed together, so a sample drawn from few of them is
/// clustered; about five rows from each reads roughly as many rows as `ANALYZE`'s block sample
/// of a heap does). Returns the chosen groups by segment path and the share of all groups they are,
/// or `None` when that share would be half or more (reading every row costs little more).
fn choose_row_groups(
    segments: &[(String, usize, u64)],
    fraction: f64,
) -> Option<(std::collections::HashMap<String, Vec<usize>>, f64)> {
    let total: usize = segments.iter().map(|(_, groups, _)| *groups).sum();
    if total == 0 {
        return None;
    }
    let cold_sample = fraction * segments.iter().map(|(_, _, rows)| *rows as f64).sum::<f64>();
    let wanted = (5.0 * fraction * total as f64).max(cold_sample / 5.0).ceil();
    if wanted * 2.0 >= total as f64 {
        return None;
    }
    let wanted = wanted.max(1.0) as usize;
    // A partial Fisher-Yates shuffle over (segment, group) pairs.
    let mut all: Vec<(u32, u32)> = Vec::with_capacity(total);
    for (segment, (_, groups, _)) in segments.iter().enumerate() {
        for group in 0..*groups {
            all.push((segment as u32, group as u32));
        }
    }
    for index in 0..wanted {
        let pick = unsafe {
            pg_sys::pg_prng_uint64_range(&raw mut pg_sys::pg_global_prng_state, index as u64, (total - 1) as u64)
        } as usize;
        all.swap(index, pick);
    }
    let mut chosen: std::collections::HashMap<String, Vec<usize>> = std::collections::HashMap::new();
    for (segment, group) in &all[..wanted] {
        chosen
            .entry(segments[*segment as usize].0.clone())
            .or_default()
            .push(*group as usize);
    }
    for groups in chosen.values_mut() {
        groups.sort_unstable();
    }
    Some((chosen, wanted as f64 / total as f64))
}

/// True when `koldstore.table_statistics` exists (a database whose extension predates it gets it
/// from `koldstore.sync_sql_objects`; without it statistics are never refreshed automatically).
fn state_table_exists() -> Result<bool, String> {
    Ok(crate::spi::select_one_sql::<bool>("SELECT to_regclass('koldstore.table_statistics') IS NOT NULL", &[])
        .map_err(|error| error.to_string())?
        .unwrap_or(false))
}

/// The hot heap's cumulative inserted plus updated row count (PostgreSQL's activity statistics);
/// for a partitioned table, its leaf partitions' together.
fn hot_change_count(table: pg_sys::Oid) -> Result<i64, String> {
    let mut total = 0_i64;
    for member in member_tables(table)? {
        total += crate::spi::select_one_sql::<i64>(
            "SELECT COALESCE(n_tup_ins + n_tup_upd, 0)::bigint FROM pg_stat_all_tables WHERE relid = $1",
            &[DatumWithOid::from(member)],
        )
        .map_err(|error| error.to_string())?
        .unwrap_or(0);
    }
    Ok(total)
}

/// The hot heap's row count as koldstore keeps it (`koldstore.manifest`, updated at commit and by
/// each flush); PostgreSQL's `n_live_tup` when there is none. `n_live_tup` lags: a backend
/// publishes its counts only a second or so after it goes idle, so right after a flush it still
/// counts the rows the flush moved out.
fn hot_row_estimate(table: pg_sys::Oid) -> Result<f64, String> {
    let rows = crate::spi::select_one_sql::<i64>(
        "SELECT COALESCE( \
           (SELECT GREATEST(hot_row_count, 0) FROM koldstore.manifest WHERE table_oid = $1), \
           (SELECT GREATEST(n_live_tup, 0) FROM pg_stat_all_tables WHERE relid = $1), 0)::bigint",
        &[DatumWithOid::from(table)],
    )
    .map_err(|error| error.to_string())?
    .unwrap_or(0);
    Ok(rows.max(0) as f64)
}

/// The table's live row estimate: the hot heap's plus the cold rows' (for a partitioned table,
/// its leaf partitions' together). Recorded at analyze time and compared with the same estimate
/// later, so the two never differ for want of changes.
fn estimated_total_rows(table: pg_sys::Oid) -> Result<f64, String> {
    let mut total = 0.0;
    for member in member_tables(table)? {
        let cold = crate::catalog::cache::cached_cold_row_count_hint(member).unwrap_or(0).max(0);
        total += hot_row_estimate(member)? + cold as f64;
    }
    Ok(total.max(1.0))
}

/// Records what the statistics of `table` were computed from, for [`refresh_tick`].
///
/// `total_rows` is the stored-version estimate ([`estimated_total_rows`]), which the refresh
/// compares with the same estimate later. `cold_live_share` is written only once the column exists
/// (`sync_sql_objects` adds it to a catalog created before it).
fn record_state(
    table: pg_sys::Oid,
    sample_rows: Option<i32>,
    total_rows: f64,
    cold_live_share: Option<f64>,
) -> Result<(), String> {
    if !state_table_exists()? {
        return Ok(());
    }
    let change_count = hot_change_count(table)?;
    if cold_live_share_column_exists()? {
        return crate::catalog::owner::with_extension_owner(|| {
            pgrx::Spi::run_with_args(
                "INSERT INTO koldstore.table_statistics                    (table_oid, analyzed_at, sample_rows, total_rows, change_count, cold_live_share)                  VALUES ($1, now(), $2, $3, $4, $5)                  ON CONFLICT (table_oid) DO UPDATE SET analyzed_at = EXCLUDED.analyzed_at,                    sample_rows = EXCLUDED.sample_rows, total_rows = EXCLUDED.total_rows,                    change_count = EXCLUDED.change_count, cold_live_share = EXCLUDED.cold_live_share",
                &[
                    DatumWithOid::from(table),
                    DatumWithOid::from(sample_rows.filter(|rows| *rows > 0)),
                    DatumWithOid::from(total_rows),
                    DatumWithOid::from(change_count),
                    DatumWithOid::from(cold_live_share),
                ],
            )
            .map_err(|error| error.to_string())
        })?;
    }
    crate::catalog::owner::with_extension_owner(|| {
        pgrx::Spi::run_with_args(
            "INSERT INTO koldstore.table_statistics (table_oid, analyzed_at, sample_rows, total_rows, change_count) \
             VALUES ($1, now(), $2, $3, $4) \
             ON CONFLICT (table_oid) DO UPDATE SET analyzed_at = EXCLUDED.analyzed_at, \
               sample_rows = EXCLUDED.sample_rows, total_rows = EXCLUDED.total_rows, \
               change_count = EXCLUDED.change_count",
            &[
                DatumWithOid::from(table),
                DatumWithOid::from(sample_rows.filter(|rows| *rows > 0)),
                DatumWithOid::from(total_rows),
                DatumWithOid::from(change_count),
            ],
        )
        .map_err(|error| error.to_string())
    })?
}

/// Whether `koldstore.table_statistics` has the `cold_live_share` column.
pub(crate) fn cold_live_share_column_exists() -> Result<bool, String> {
    Ok(crate::spi::select_one_sql::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_attribute \
           WHERE attrelid = to_regclass('koldstore.table_statistics') \
             AND attname = 'cold_live_share' AND NOT attisdropped)",
        &[],
    )
    .map_err(|error| error.to_string())?
    .unwrap_or(false))
}

/// The share of `table`'s stored cold row versions that were live when it was last analyzed
/// (`koldstore.table_statistics.cold_live_share`); `None` when unknown.
pub(crate) fn load_cold_live_share(table: pg_sys::Oid) -> Result<Option<f64>, String> {
    if !cold_live_share_column_exists()? {
        return Ok(None);
    }
    crate::catalog::owner::with_extension_owner(|| {
        crate::spi::select_one_sql::<f64>(
            "SELECT cold_live_share FROM koldstore.table_statistics WHERE table_oid = $1",
            &[DatumWithOid::from(table)],
        )
        .map_err(|error| error.to_string())
    })?
}

/// Rows changed since `table` was last analyzed: inserted or updated rows of the hot heap (a
/// flush moves rows without adding any), or the change in the table's row count (deletes,
/// imports), whichever is larger. Activity statistics that were reset count in full.
fn changes_since_analyze(table: pg_sys::Oid, total_then: f64, changes_then: i64) -> Result<f64, String> {
    let changes_now = hot_change_count(table)?;
    let written = if changes_now >= changes_then { changes_now - changes_then } else { changes_now };
    let total_now = estimated_total_rows(table)?;
    Ok((written as f64).max((total_now - total_then).abs()))
}

/// One pass of the maintenance worker: refreshes the statistics of the analyzed table that is
/// most out of date, if any has changed by more than `koldstore.cold_statistics_refresh_threshold`
/// plus `koldstore.cold_statistics_refresh_scale_factor` times its rows. One table per pass, since
/// each refresh reads much of the table. A partitioned table is refreshed on its own: its
/// partitions have their own rows here. Also drops statistics left without their table.
///
/// # Errors
///
/// Returns an error when the catalog cannot be read or the refresh fails.
pub(crate) fn refresh_tick() -> Result<Option<Value>, String> {
    if !crate::guc::cold_statistics_auto_refresh() || !state_table_exists()? {
        return Ok(None);
    }
    let has_statistics_schema = crate::spi::select_one_sql::<bool>(
        "SELECT to_regnamespace($1) IS NOT NULL",
        &[DatumWithOid::from(STATISTICS_SCHEMA)],
    )
    .map_err(|error| error.to_string())?
    .unwrap_or(false);
    if !has_statistics_schema {
        return Ok(None);
    }
    crate::catalog::owner::with_extension_owner(drop_orphaned_statistics_tables)??;

    let rows = json_query(
        "SELECT COALESCE(jsonb_agg(jsonb_build_object(
                 'table_oid', table_oid::bigint, 'sample_rows', sample_rows,
                 'total_rows', total_rows, 'change_count', change_count)
                 ORDER BY analyzed_at), '[]'::jsonb)::text
         FROM koldstore.table_statistics",
        &[],
    )?;
    let (threshold, scale_factor) = crate::guc::cold_statistics_refresh_limits();
    let mut stalest: Option<(f64, pg_sys::Oid, Option<i32>, f64)> = None;
    for row in rows.as_array().into_iter().flatten() {
        let Some(oid) = row["table_oid"].as_u64().and_then(|value| u32::try_from(value).ok()) else {
            continue;
        };
        let table = pg_sys::Oid::from(oid);
        let total_then = row["total_rows"].as_f64().unwrap_or(0.0).max(0.0);
        let changes_then = row["change_count"].as_i64().unwrap_or(0);
        let changed = changes_since_analyze(table, total_then, changes_then)?;
        let limit = threshold + scale_factor * total_then;
        if changed <= limit {
            continue;
        }
        let over = changed / limit.max(1.0);
        if stalest.as_ref().is_none_or(|(best, ..)| over > *best) {
            let sample_rows = row["sample_rows"].as_i64().and_then(|value| i32::try_from(value).ok());
            stalest = Some((over, table, sample_rows, changed));
        }
    }
    let Some((_, table, sample_rows, changed)) = stalest else {
        return Ok(None);
    };
    let mut report = analyze_value(table, sample_rows)?;
    report["changed_rows"] = json!(changed.round());
    Ok(Some(report))
}

fn quote_literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// Drops statistics tables whose managed table is gone or no longer managed (for example after
/// a dump and restore gave the table a new OID); a partitioned table's stay while it exists.
fn drop_orphaned_statistics_tables() -> Result<(), String> {
    // With `koldstore.table_statistics` present a statistics table also needs its row there:
    // that table is not dumped, so after a restore (new table oids, a statistics table possibly
    // named after an unrelated table's oid) none has one.
    let with_state = state_table_exists()?;
    let state_condition = if with_state {
        " OR NOT EXISTS (SELECT 1 FROM koldstore.table_statistics t \
                         WHERE t.table_oid::text = substr(c.relname, 2))"
    } else {
        ""
    };
    let orphans = json_query(
        &format!(
            "SELECT COALESCE(jsonb_agg(format('%I.%I', n.nspname, c.relname)), '[]'::jsonb)::text
             FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = $1 AND c.relkind = 'r' AND c.relname ~ '^s[0-9]+$'
               AND ((NOT EXISTS (SELECT 1 FROM koldstore.schemas s
                                 WHERE s.active AND s.table_oid::text = substr(c.relname, 2))
                     AND NOT EXISTS (SELECT 1 FROM pg_class p
                                     WHERE p.relkind = 'p' AND p.oid::text = substr(c.relname, 2))){state_condition})"
        ),
        &[DatumWithOid::from(STATISTICS_SCHEMA)],
    )?;
    if with_state {
        run(&format!(
            "DELETE FROM koldstore.table_statistics t WHERE NOT EXISTS ( \
               SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
               WHERE n.nspname = {} AND c.relname = 's' || t.table_oid::text) \
             OR (NOT EXISTS (SELECT 1 FROM koldstore.schemas s WHERE s.active AND s.table_oid = t.table_oid) \
                 AND NOT EXISTS (SELECT 1 FROM pg_class p WHERE p.relkind = 'p' AND p.oid = t.table_oid))",
            quote_literal(STATISTICS_SCHEMA)
        ))?;
    }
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
