//! Mirror overlay for KoldMergeScan merge reads.
//!
//! Unflushed mirror tombstones (`op = 3`) mask cold Parquet rows so committed
//! deletes are invisible before flush. Live mirror rows (`op` 1/2) do not need
//! an overlay load: the hot heap already holds the current row and wins merge.

use std::collections::HashSet;

use koldstore_common::{quote_ident, ColumnRef, LogicalPk, PkColumn, TableName};
use koldstore_merge::MirrorOverlay;
use pgrx::pg_sys;

use super::hot::HotEqualityFilter;
use super::spi_query::with_read_query;
use super::with_hook_disabled;

/// Loads mirror tombstones that can mask cold rows for this scan.
///
/// When `pk_filters` contains primary-key equality predicates, only those keys
/// are probed (point-lookup path). Otherwise all `op = 3` rows are loaded.
///
/// Live `op` 1/2 rows are intentionally omitted: hot heap state already wins.
pub(super) fn load_mirror_tombstone_overlay(
    mirror_relation: &TableName,
    primary_key_columns: &[ColumnRef],
    pk_filters: &[HotEqualityFilter],
) -> Result<MirrorOverlay, String> {
    if primary_key_columns.is_empty() {
        return Err("mirror overlay requires primary key columns".to_string());
    }
    let pk_columns = primary_key_columns
        .iter()
        .map(|column| PkColumn::new(&column.name).map_err(|error| error.to_string()))
        .collect::<Result<Vec<_>, _>>()?;
    let pk_json = super::spi_query::jsonb_pk_object_pairs(
        "mirror",
        primary_key_columns
            .iter()
            .map(|column| column.name.as_str()),
    );

    let mut where_clauses = vec!["mirror.\"op\" = 3".to_string()];
    let pk_filter_names: HashSet<&str> = primary_key_columns
        .iter()
        .map(|column| column.name.as_str())
        .collect();
    let applicable: Vec<&HotEqualityFilter> = pk_filters
        .iter()
        .filter(|filter| pk_filter_names.contains(filter.column.as_str()))
        .collect();
    // Point lookup: only probe the requested PK columns when we have a full PK.
    if !applicable.is_empty() && applicable.len() == primary_key_columns.len() {
        for filter in applicable {
            where_clauses.push(format!(
                "mirror.{} = {}",
                quote_ident(&filter.column),
                filter.sql_literal
            ));
        }
    }

    let sql = format!(
        r#"
SELECT jsonb_build_object({pk_json})::text AS pk_json
FROM {mirror} AS mirror
WHERE {where_clause}
"#,
        pk_json = pk_json,
        mirror = mirror_relation.quoted(),
        where_clause = where_clauses.join(" AND "),
    );

    let zone_sensitive = zone_sensitive_named(mirror_relation);
    crate::catalog::owner::with_extension_owner(|| {
        with_hook_disabled(|| unsafe { execute_mirror_overlay_query(&sql, &pk_columns, zone_sensitive) })
    })?
}

/// Loads the mirror keys that mask older cold versions, for a batch of cold candidate PKs only (no
/// full-table scan).
///
/// Always the tombstones (`op = 3`). With `include_live_keys` also the keys inserted or updated since
/// the last flush (`op` 1 / 2): the mirror keeps one row per key, so any key listed there has its
/// current state in the hot heap (or is deleted) and an older cold version must never be returned.
/// That matters when the hot scan can drop the newer version -- a native hot child scan carries the
/// query's own filter, so a row whose updated value no longer matches is never read, and without this
/// the stale cold copy (which does match) would reappear. Flush prunes the hot row and its mirror row
/// in one statement, so a mirror key never outlives its hot row.
pub(super) fn load_mirror_tombstones_for_pks(
    mirror_relation: &TableName,
    primary_key_columns: &[ColumnRef],
    candidate_pks: &[LogicalPk],
    include_live_keys: bool,
) -> Result<MirrorOverlay, String> {
    if candidate_pks.is_empty() {
        return Ok(MirrorOverlay::default());
    }
    if primary_key_columns.is_empty() {
        return Err("mirror overlay requires primary key columns".to_string());
    }
    let pk_columns = primary_key_columns
        .iter()
        .map(|column| PkColumn::new(&column.name).map_err(|error| error.to_string()))
        .collect::<Result<Vec<_>, _>>()?;
    let pk_json = super::spi_query::jsonb_pk_object_pairs(
        "mirror",
        primary_key_columns
            .iter()
            .map(|column| column.name.as_str()),
    );
    let candidates = serde_json::Value::Array(
        candidate_pks
            .iter()
            .map(LogicalPk::to_canonical_json)
            .collect(),
    );
    let sql = format!(
        r#"
SELECT jsonb_build_object({pk_json})::text AS pk_json
FROM {mirror} AS mirror
WHERE mirror."op" {ops}
  AND jsonb_build_object({pk_json}) IN (
        SELECT value FROM jsonb_array_elements($1::jsonb) AS t(value)
      )
"#,
        pk_json = pk_json,
        mirror = mirror_relation.quoted(),
        ops = if include_live_keys { "IN (1, 2, 3)" } else { "= 3" },
    );
    let candidates_text = candidates.to_string();
    let zone_sensitive = zone_sensitive_named(mirror_relation);
    crate::catalog::owner::with_extension_owner(|| {
        with_hook_disabled(|| unsafe {
            execute_batched_mirror_probe(&sql, &pk_columns, &candidates_text, zone_sensitive)
        })
    })?
}

/// Most mirror keys [`load_whole_mirror_overlay`] loads into memory at once.
pub(super) const WHOLE_MIRROR_OVERLAY_MAX_KEYS: usize = 100_000;

/// Every mirror key that masks older cold versions (the same set
/// [`load_mirror_tombstones_for_pks`] answers per batch), loaded once, or `None` when the mirror holds
/// more than `max_keys` such keys.
///
/// The mirror only holds changes since the last flush, so it is usually small; reading it once
/// replaces one SPI probe per cold batch (each a scan of the mirror) for a scan that reads many cold
/// batches. A larger mirror keeps the per-batch probes, which bound memory by the batch.
pub(super) fn load_whole_mirror_overlay(
    mirror_relation: &TableName,
    primary_key_columns: &[ColumnRef],
    include_live_keys: bool,
    max_keys: usize,
) -> Result<Option<MirrorOverlay>, String> {
    if primary_key_columns.is_empty() {
        return Err("mirror overlay requires primary key columns".to_string());
    }
    let pk_columns = primary_key_columns
        .iter()
        .map(|column| PkColumn::new(&column.name).map_err(|error| error.to_string()))
        .collect::<Result<Vec<_>, _>>()?;
    let pk_json = super::spi_query::jsonb_pk_object_pairs(
        "mirror",
        primary_key_columns.iter().map(|column| column.name.as_str()),
    );
    let sql = format!(
        r#"
SELECT jsonb_build_object({pk_json})::text AS pk_json
FROM {mirror} AS mirror
WHERE mirror."op" {ops}
LIMIT {limit}
"#,
        mirror = mirror_relation.quoted(),
        ops = if include_live_keys { "IN (1, 2, 3)" } else { "= 3" },
        limit = max_keys.saturating_add(1),
    );
    let zone_sensitive = zone_sensitive_named(mirror_relation);
    let overlay = crate::catalog::owner::with_extension_owner(|| {
        with_hook_disabled(|| unsafe { execute_mirror_overlay_query(&sql, &pk_columns, zone_sensitive) })
    })??;
    Ok((overlay.len() <= max_keys).then_some(overlay))
}

unsafe fn execute_batched_mirror_probe(
    query: &str,
    pk_columns: &[PkColumn],
    pk_array_json: &str,
    zone_sensitive: bool,
) -> Result<MirrorOverlay, String> {
    // Bind candidate PK JSON via format into a stable literal for SPI (read-only).
    let escaped = pk_array_json.replace('\'', "''");
    let bound_query = query.replace("$1::jsonb", &format!("'{escaped}'::jsonb"));
    execute_mirror_overlay_query(&bound_query, pk_columns, zone_sensitive)
}

/// Whether a value of `typid` renders into JSON differently depending on the session `TimeZone`.
/// Types that cannot be ruled out cheaply (composites, ranges, pseudo-types) count as sensitive.
unsafe fn zone_sensitive_type(typid: pg_sys::Oid) -> bool {
    unsafe {
        if typid == pg_sys::TIMESTAMPTZOID {
            return true;
        }
        match pg_sys::get_typtype(typid) as u8 {
            b'b' => {
                let element = pg_sys::get_element_type(typid);
                element != pg_sys::InvalidOid && zone_sensitive_type(element)
            }
            b'd' => zone_sensitive_type(pg_sys::getBaseType(typid)),
            b'e' => false,
            _ => true,
        }
    }
}

/// Whether any column of relation `oid` renders differently depending on the session `TimeZone`.
/// A relation that cannot be opened counts as sensitive.
pub(crate) fn zone_sensitive_relation(oid: pg_sys::Oid) -> bool {
    unsafe {
        let relation = pg_sys::try_relation_open(oid, pg_sys::AccessShareLock as pg_sys::LOCKMODE);
        if relation.is_null() {
            return true;
        }
        let tupdesc = pgrx::PgTupleDesc::from_pg_unchecked((*relation).rd_att);
        let sensitive = tupdesc
            .iter()
            .any(|attribute| !attribute.is_dropped() && zone_sensitive_type(attribute.atttypid));
        pg_sys::relation_close(relation, pg_sys::AccessShareLock as pg_sys::LOCKMODE);
        sensitive
    }
}

/// [`zone_sensitive_relation`] for a relation known by name.
fn zone_sensitive_named(table: &TableName) -> bool {
    unsafe {
        let schema = table.schema().and_then(|s| std::ffi::CString::new(s).ok());
        let Ok(name) = std::ffi::CString::new(table.relation()) else {
            return true;
        };
        let range_var = pg_sys::makeRangeVar(
            schema.as_ref().map_or(std::ptr::null_mut(), |s| pg_sys::pstrdup(s.as_ptr())),
            pg_sys::pstrdup(name.as_ptr()),
            -1,
        );
        let oid = pg_sys::RangeVarGetRelidExtended(
            range_var,
            pg_sys::NoLock as pg_sys::LOCKMODE,
            pg_sys::RVROption::RVR_MISSING_OK as u32,
            None,
            std::ptr::null_mut(),
        );
        oid == pg_sys::InvalidOid || zone_sensitive_relation(oid)
    }
}

/// Whether the session `TimeZone` already is UTC, so setting it would change nothing.
fn session_zone_is_utc() -> bool {
    unsafe {
        let zone = pg_sys::GetConfigOption(c"TimeZone".as_ptr(), true, false);
        !zone.is_null() && std::ffi::CStr::from_ptr(zone).to_bytes() == b"UTC"
    }
}

/// Runs `f` with the session `TimeZone` set to UTC, restoring it afterwards (an error aborts the
/// (sub)transaction, which restores it too). A `timestamptz` key renders into `jsonb` in the session
/// zone, while the cold side's keys are always rendered in UTC, so the overlay must be read in UTC.
///
/// Only when `needed`: changing the setting runs extension assign hooks, and pg_duckdb's starts a
/// DuckDB query, which fails while a `COPY ... (FORMAT parquet)` it is running holds its connection.
pub(crate) fn in_utc<T>(needed: bool, f: impl FnOnce() -> T) -> T {
    if !needed || session_zone_is_utc() {
        return f();
    }
    // SAFETY: plain GUC bookkeeping; the nest level is closed on every non-error path.
    let nest = unsafe { pg_sys::NewGUCNestLevel() };
    unsafe {
        pg_sys::set_config_option(
            c"timezone".as_ptr(),
            c"UTC".as_ptr(),
            pg_sys::GucContext::PGC_USERSET,
            pg_sys::GucSource::PGC_S_SESSION,
            pg_sys::GucAction::GUC_ACTION_SAVE,
            true,
            0,
            false,
        );
    }
    let result = f();
    unsafe { pg_sys::AtEOXact_GUC(true, nest) };
    result
}

unsafe fn execute_mirror_overlay_query(
    query: &str,
    pk_columns: &[PkColumn],
    zone_sensitive: bool,
) -> Result<MirrorOverlay, String> {
    in_utc(zone_sensitive, || unsafe { run_mirror_overlay_query(query, pk_columns) })
}

unsafe fn run_mirror_overlay_query(
    query: &str,
    pk_columns: &[PkColumn],
) -> Result<MirrorOverlay, String> {
    with_read_query(query, |processed, tuptable| {
        let mut overlay = MirrorOverlay::default();
        if !tuptable.is_null() {
            let tupdesc = (*tuptable).tupdesc;
            for index in 0..processed {
                let tuple = *(*tuptable).vals.add(index);
                let pk_json_text = spi_text(tuple, tupdesc, 1)?;
                let pk_value: serde_json::Value = serde_json::from_str(&pk_json_text)
                    .map_err(|error| format!("mirror overlay pk JSON: {error}"))?;
                let pk = LogicalPk::from_json_object(&pk_value, pk_columns)
                    .map_err(|error| error.to_string())?;
                overlay.insert(pk);
            }
        }
        Ok(overlay)
    })
}

unsafe fn spi_text(
    tuple: pg_sys::HeapTuple,
    tupdesc: pg_sys::TupleDesc,
    attno: i32,
) -> Result<String, String> {
    let mut isnull = false;
    let datum = pg_sys::SPI_getbinval(tuple, tupdesc, attno, &mut isnull);
    if isnull {
        return Err(format!("mirror overlay column {attno} is null"));
    }
    let cstr = pg_sys::SPI_getvalue(tuple, tupdesc, attno);
    if cstr.is_null() {
        let _ = datum;
        return Err(format!("mirror overlay column {attno} text is null"));
    }
    Ok(std::ffi::CStr::from_ptr(cstr)
        .to_string_lossy()
        .into_owned())
}
