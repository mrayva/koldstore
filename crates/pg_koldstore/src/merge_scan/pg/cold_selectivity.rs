//! Cold-side row estimate for a filtered scan (upstream #124).
//!
//! `KoldMergeScan` adds the cold rows that may match to the hot child's row estimate.
//! koldstore has no per-column statistics for cold segments, only row totals, so the
//! `WHERE` selectivity applied to the cold total is PostgreSQL's own estimate for the
//! clauses with column statistics switched off for this relation: the defaults
//! PostgreSQL uses for a table that was never analyzed (an equality matches 0.5%, an
//! open range a third, a closed range 0.5%, and so on).
//!
//! Open ranges on numeric-like columns are estimated against the cold minimum and
//! maximum instead, which koldstore does keep (see [`estimated_cold_matches`]).
//!
//! The hot heap's `pg_statistic` rows are deliberately not used for the cold side. Hot
//! rows are usually the recent ones, so their histogram says little about the cold
//! rows: a filter on an old range would estimate to almost nothing cold, the
//! underestimate that steers PostgreSQL into nested loops over large inputs.
//!
//! Statistics are switched off through `get_relation_stats_hook` and
//! `get_index_stats_hook`, only while [`estimated_cold_matches`] runs and only for the
//! relation being estimated; every other call goes to the previously installed hooks.

use std::cell::Cell;

use pgrx::pg_sys;

static mut PREVIOUS_RELATION_STATS_HOOK: pg_sys::get_relation_stats_hook_type = None;
static mut PREVIOUS_INDEX_STATS_HOOK: pg_sys::get_index_stats_hook_type = None;

thread_local! {
    /// Relation whose statistics are hidden while its cold selectivity is computed.
    static STATLESS_RELATION: Cell<Option<pg_sys::Oid>> = const { Cell::new(None) };
}

/// Installs the statistics hooks. Called once from `_PG_init`.
pub(super) fn install_stats_hooks() {
    unsafe {
        PREVIOUS_RELATION_STATS_HOOK = pg_sys::get_relation_stats_hook;
        pg_sys::get_relation_stats_hook = Some(relation_stats_hook);
        PREVIOUS_INDEX_STATS_HOOK = pg_sys::get_index_stats_hook;
        pg_sys::get_index_stats_hook = Some(index_stats_hook);
    }
}

/// Resets the hidden relation when dropped, including when an ERROR unwinds through.
struct StatlessGuard {
    previous: Option<pg_sys::Oid>,
}

impl StatlessGuard {
    fn hide(relation: pg_sys::Oid) -> Self {
        Self {
            previous: STATLESS_RELATION.with(|cell| cell.replace(Some(relation))),
        }
    }
}

impl Drop for StatlessGuard {
    fn drop(&mut self) {
        STATLESS_RELATION.with(|cell| cell.set(self.previous));
    }
}

/// Reports "no statistics" for the hidden relation's columns.
#[pgrx::pg_guard]
unsafe extern "C-unwind" fn relation_stats_hook(
    root: *mut pg_sys::PlannerInfo,
    rte: *mut pg_sys::RangeTblEntry,
    attnum: pg_sys::AttrNumber,
    vardata: *mut pg_sys::VariableStatData,
) -> bool {
    let hidden = STATLESS_RELATION.with(Cell::get);
    if hidden.is_some() && !rte.is_null() && Some((*rte).relid) == hidden {
        (*vardata).statsTuple = std::ptr::null_mut();
        (*vardata).freefunc = None;
        return true;
    }
    match PREVIOUS_RELATION_STATS_HOOK {
        Some(previous) => previous(root, rte, attnum, vardata),
        None => false,
    }
}

/// Reports "no statistics" for expression indexes while a relation is hidden. Only the
/// hidden relation's own clauses are being estimated then, so every index looked up
/// belongs to it.
#[pgrx::pg_guard]
unsafe extern "C-unwind" fn index_stats_hook(
    root: *mut pg_sys::PlannerInfo,
    index_oid: pg_sys::Oid,
    indexattnum: pg_sys::AttrNumber,
    vardata: *mut pg_sys::VariableStatData,
) -> bool {
    if STATLESS_RELATION.with(Cell::get).is_some() {
        (*vardata).statsTuple = std::ptr::null_mut();
        (*vardata).freefunc = None;
        return true;
    }
    match PREVIOUS_INDEX_STATS_HOOK {
        Some(previous) => previous(root, index_oid, indexattnum, vardata),
        None => false,
    }
}

/// Cold rows the scan's `WHERE` clauses may match: `cold_row_count` scaled by the
/// clauses' selectivity (see the module docs).
///
/// An open range (`<`, `<=`, `>`, `>=` against a constant) on an integer, date,
/// timestamp or numeric column is estimated against the column's cold minimum and
/// maximum, as if the cold values were spread evenly between them. Every other clause
/// is estimated by PostgreSQL without column statistics. The bare clauses are
/// estimated, not the `RestrictInfo`s: those cache the statistics-based selectivity
/// PostgreSQL already computed for the hot heap.
pub(super) unsafe fn estimated_cold_matches(
    root: *mut pg_sys::PlannerInfo,
    rel: *mut pg_sys::RelOptInfo,
    table_oid: pg_sys::Oid,
    manifest_generation: Option<u64>,
    cold_row_count: f64,
) -> f64 {
    if cold_row_count <= 0.0 {
        return 0.0;
    }
    let clauses = pg_sys::extract_actual_clauses((*rel).baserestrictinfo, false);
    if clauses.is_null() {
        return cold_row_count;
    }
    let (range_selectivity, rest) = match manifest_generation {
        Some(generation) => cold_range_selectivity((*rel).relid, table_oid, generation, clauses),
        None => (1.0, clauses),
    };
    let rest_selectivity = if rest.is_null() {
        1.0
    } else {
        let _hidden = StatlessGuard::hide(table_oid);
        pg_sys::clauselist_selectivity(
            root,
            rest,
            0,
            pg_sys::JoinType::JOIN_INNER,
            std::ptr::null_mut(),
        )
    };
    cold_row_count * (range_selectivity * rest_selectivity).clamp(0.0, 1.0)
}

/// One column's open-range clauses, intersected.
#[derive(Default)]
struct ColumnRange {
    lower: Option<f64>,
    upper: Option<f64>,
}

/// Estimates the open-range clauses it can against the cold bounds. Returns their
/// combined selectivity and a list of the clauses left for PostgreSQL to estimate.
unsafe fn cold_range_selectivity(
    scanrelid: pg_sys::Index,
    table_oid: pg_sys::Oid,
    manifest_generation: u64,
    clauses: *mut pg_sys::List,
) -> (f64, *mut pg_sys::List) {
    let Ok(catalog) =
        super::with_hook_disabled(|| crate::catalog::cache::cached_migration_catalog(table_oid))
    else {
        return (1.0, clauses);
    };
    let mut ranges = std::collections::BTreeMap::<i16, ColumnRange>::new();
    let mut rest: *mut pg_sys::List = std::ptr::null_mut();
    for clause in super::literals::list_node_pointers(clauses) {
        let single = pg_sys::lappend(std::ptr::null_mut(), clause);
        let predicates = super::qual::segment_prune_predicates(
            scanrelid,
            single,
            &catalog,
            std::ptr::null_mut(),
        );
        let bound = match predicates.as_slice() {
            [predicate] if predicate.any_of.is_empty() => {
                match (predicate.min.as_ref(), predicate.max.as_ref()) {
                    (Some(min), None) => {
                        numeric_value(min).map(|value| (predicate.column_id, Some(value), None))
                    }
                    (None, Some(max)) => {
                        numeric_value(max).map(|value| (predicate.column_id, None, Some(value)))
                    }
                    _ => None,
                }
            }
            _ => None,
        };
        match bound {
            Some((column_id, lower, upper)) => {
                let range = ranges.entry(column_id).or_default();
                if let Some(lower) = lower {
                    range.lower =
                        Some(range.lower.map_or(lower, |current: f64| current.max(lower)));
                }
                if let Some(upper) = upper {
                    range.upper =
                        Some(range.upper.map_or(upper, |current: f64| current.min(upper)));
                }
            }
            None => rest = pg_sys::lappend(rest, clause),
        }
    }

    let mut selectivity = 1.0;
    for (column_id, range) in ranges {
        let fraction = column_cold_bounds(table_oid, manifest_generation, &catalog, column_id)
            .map(|(min, max)| range_fraction(min, max, range.lower, range.upper));
        match fraction {
            Some(fraction) => selectivity *= fraction,
            // No usable cold bounds: PostgreSQL's default for the clauses, which were
            // set aside above. One open side is a third, both sides 0.5%.
            None => {
                selectivity *= match (range.lower, range.upper) {
                    (Some(_), Some(_)) => pg_sys::DEFAULT_RANGE_INEQ_SEL,
                    _ => pg_sys::DEFAULT_INEQ_SEL,
                }
            }
        }
    }
    (selectivity, rest)
}

/// The column's lowest and highest cold value, as numbers.
fn column_cold_bounds(
    table_oid: pg_sys::Oid,
    manifest_generation: u64,
    catalog: &koldstore_migrate::ExistingTableCatalog,
    column_id: i16,
) -> Option<(f64, f64)> {
    let column = catalog.column_by_attnum(column_id)?;
    let type_oid = column.pg_type.type_oid();
    let sort_type = koldstore_sortkey::SortKeyType::from_type_oid_for_bounds(type_oid)?;
    let key = crate::catalog::cache::ColdColumnBoundsCacheKey::new(
        table_oid.to_u32(),
        manifest_generation,
        column_id,
        type_oid,
    );
    let bounds =
        super::with_hook_disabled(|| crate::catalog::cache::cached_cold_column_bounds(key))
            .ok()??;
    let min = koldstore_sortkey::decode_sort_key(sort_type, &bounds.min_value).ok()?;
    let max = koldstore_sortkey::decode_sort_key(sort_type, &bounds.max_value).ok()?;
    Some((numeric_value(&min)?, numeric_value(&max)?))
}

/// A sort-key value on a numeric scale, for the types a range can be interpolated over.
fn numeric_value(value: &koldstore_sortkey::SortKeyValue) -> Option<f64> {
    use koldstore_sortkey::SortKeyValue;
    #[allow(clippy::cast_precision_loss)]
    match value {
        SortKeyValue::Int2(v) => Some(f64::from(*v)),
        SortKeyValue::Int4(v) | SortKeyValue::Date(v) => Some(f64::from(*v)),
        SortKeyValue::Int8(v) | SortKeyValue::Timestamp(v) | SortKeyValue::Timestamptz(v) => {
            Some(*v as f64)
        }
        SortKeyValue::Numeric(text) => text.parse::<f64>().ok().filter(|v| v.is_finite()),
        _ => None,
    }
}

/// Fraction of `[min, max]` that `[lower, upper]` covers, assuming evenly spread values.
fn range_fraction(min: f64, max: f64, lower: Option<f64>, upper: Option<f64>) -> f64 {
    let low = lower.map_or(min, |lower| lower.max(min));
    let high = upper.map_or(max, |upper| upper.min(max));
    if high < low {
        return 0.0;
    }
    if max <= min {
        // Every cold value is the same, and it lies inside the range.
        return 1.0;
    }
    ((high - low) / (max - min)).clamp(0.0, 1.0)
}

#[cfg(test)]
mod tests {
    use super::range_fraction;

    #[test]
    fn range_fraction_interpolates_and_clamps() {
        assert!((range_fraction(0.0, 100.0, None, Some(25.0)) - 0.25).abs() < 1e-9);
        assert!((range_fraction(0.0, 100.0, Some(90.0), None) - 0.1).abs() < 1e-9);
        assert!((range_fraction(0.0, 100.0, Some(10.0), Some(20.0)) - 0.1).abs() < 1e-9);
        assert_eq!(range_fraction(0.0, 100.0, Some(200.0), None), 0.0);
        assert_eq!(range_fraction(0.0, 100.0, None, Some(-5.0)), 0.0);
        assert_eq!(range_fraction(0.0, 100.0, Some(-5.0), Some(500.0)), 1.0);
        assert_eq!(range_fraction(7.0, 7.0, Some(7.0), None), 1.0);
        assert_eq!(range_fraction(7.0, 7.0, Some(8.0), None), 0.0);
    }
}
