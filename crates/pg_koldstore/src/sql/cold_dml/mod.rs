//! Explicit cold-tier DML SQL entrypoints (`hydrate_pk`, `update_row`, `delete_row`).
//!
//! Standard SQL `INSERT`/`UPDATE`/`DELETE` only ever consults the hot heap
//! index -- a row pruned to cold Parquet storage has no heap presence for
//! PostgreSQL's own constraint machinery to see (upstream issue #122). These
//! functions give callers an explicit, opt-in way to materialize ("hydrate")
//! a specific cold-only row back into the heap, after which ordinary SQL on
//! that key works correctly again -- rather than pretending plain
//! `INSERT`/`UPDATE`/`DELETE` are safe once a table's data may have gone
//! cold (tracked: <https://github.com/kalamdb/koldstore/issues/55>, itself
//! one option for <https://github.com/kalamdb/koldstore/issues/122>).
//!
//! Deliberately reuses two already-correct primitives instead of adding new
//! low-level cold-storage code:
//! - the read side is the same `KoldMergeScan` every ordinary `SELECT`
//!   already goes through, so "does this PK exist, hot or cold" needs no new
//!   lookup machinery;
//! - the write side is ordinary heap `INSERT`/`UPDATE`/`DELETE`, so mirror /
//!   WAL-apply / change-log capture for a hydrated row is identical to any
//!   other managed-table DML -- no hand-written tombstone format to get
//!   subtly wrong.
//!
//! Concretely, hydration is two statements, reusing PostgreSQL's own JSON-to-
//! row type coercion instead of hand-tracking each PK column's type:
//!
//! ```sql
//! -- 1. locate the row (hot or cold) as jsonb
//! WITH pk AS (SELECT * FROM jsonb_populate_record(NULL::"schema"."table", $1))
//! SELECT to_jsonb(t.*) FROM "schema"."table" AS t, pk
//! WHERE t."id" = pk."id" -- one clause per primary-key column
//!
//! -- 2. materialize it into the heap
//! INSERT INTO "schema"."table"
//! SELECT * FROM jsonb_populate_record(NULL::"schema"."table", $1)
//! ON CONFLICT DO NOTHING
//! ```
//!
//! This MUST be two separate statements, not one `INSERT INTO t SELECT ...
//! FROM t`: confirmed live (`EXPLAIN ANALYZE`) that when a relation is
//! simultaneously the `INSERT` target and appears in the source `SELECT`'s
//! `FROM` clause, this crate's custom-scan planner hook does not replace the
//! source-side scan with `KoldMergeScan` -- it silently falls back to a
//! plain heap `Index Scan`, which only ever sees the hot tier. A single
//! combined statement's source-side read therefore finds nothing for a
//! cold-only key and the `INSERT` inserts zero rows, even though the
//! identical scan shape as a *standalone* `SELECT` (not also touching that
//! table as an `INSERT` target) correctly hits `KoldMergeScan` and returns
//! the row. Splitting into "locate the row" (step 1, a real standalone
//! `SELECT`, so `KoldMergeScan` fires) then "insert it" (step 2, whose sole
//! `FROM` source is `jsonb_populate_record`, so it never re-scans the
//! target table at all) sidesteps the hook's blind spot entirely. `ON
//! CONFLICT DO NOTHING` on step 2 absorbs the case where the row went hot
//! between steps 1 and 2 -- no duplicate, no error, matching this crate's
//! `manage_table` composite/typed primary key handling.

#[cfg(feature = "pg")]
use koldstore_common::QualifiedTableName;
#[cfg(feature = "pg")]
use pgrx::datum::DatumWithOid;

pub(crate) mod guard;
pub(crate) mod key_lock;
pub(crate) mod purge;
pub(crate) mod fk_guard;
pub(crate) mod inbound_fk;
pub(crate) mod unique_guard;

/// Resolves `table_oid` to a safely quotable schema-qualified name.
#[cfg(feature = "pg")]
pub(crate) fn qualified_relation(table_oid: pgrx::pg_sys::Oid) -> Result<QualifiedTableName, String> {
    let relation = crate::catalog::resolve::relation_context(table_oid)?;
    QualifiedTableName::new(Some(&relation.namespace), &relation.name)
        .map_err(|error| error.to_string())
}

/// Returns the current-schema primary-key column names for a managed table.
#[cfg(feature = "pg")]
pub(crate) fn primary_key_columns(table_oid: pgrx::pg_sys::Oid) -> Result<Vec<String>, String> {
    let snapshot = crate::catalog::cache::managed_table_snapshot(table_oid)
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "relation is not managed by KoldStore".to_string())?;
    let columns: Vec<String> = snapshot.primary_key_names().map(str::to_string).collect();
    if columns.is_empty() {
        return Err("managed table has no primary-key columns".to_string());
    }
    Ok(columns)
}

/// Returns every live (non-dropped) column name for a relation, in
/// `attnum` order. Used to build the `SET (col_list) = (...)` target list
/// for [`update_row_impl`]'s generic jsonb-merge `UPDATE`.
#[cfg(feature = "pg")]
fn all_column_names(table_oid: pgrx::pg_sys::Oid) -> Result<Vec<String>, String> {
    let sql = "SELECT array_agg(attname::text ORDER BY attnum) FROM pg_catalog.pg_attribute \
               WHERE attrelid = $1 AND attnum > 0 AND NOT attisdropped";
    let args = [DatumWithOid::from(table_oid)];
    let columns = pgrx::Spi::get_one_with_args::<Vec<String>>(sql, &args)
        .map_err(|error| error.to_string())?
        .unwrap_or_default();
    if columns.is_empty() {
        return Err("relation has no columns".to_string());
    }
    Ok(columns)
}

/// Builds `t."col1" = pk."col1" AND t."col2" = pk."col2" ...` from PK names.
#[cfg(feature = "pg")]
fn pk_join_predicate(pk_columns: &[String]) -> String {
    pk_columns
        .iter()
        .map(|column| {
            let quoted = koldstore_common::sql::ident::quote_ident(column);
            format!("t.{quoted} = pk.{quoted}")
        })
        .collect::<Vec<_>>()
        .join(" AND ")
}

/// One primary-key value of a type whose text input is session-dependent (`STABLE`), evaluated by
/// PostgreSQL itself and then bound as a typed parameter.
#[cfg(feature = "pg")]
enum TemporalKeyBind {
    Date(pgrx::datum::Date),
    Timestamp(pgrx::datum::Timestamp),
    Timestamptz(pgrx::datum::TimestampWithTimeZone),
}

#[cfg(feature = "pg")]
impl TemporalKeyBind {
    fn datum(&self) -> DatumWithOid<'_> {
        match self {
            Self::Date(value) => DatumWithOid::from(*value),
            Self::Timestamp(value) => DatumWithOid::from(*value),
            Self::Timestamptz(value) => DatumWithOid::from(*value),
        }
    }
}

/// The primary-key lookup predicate of [`locate_row_json`] plus the typed parameters it binds.
#[cfg(feature = "pg")]
struct PkLookup {
    predicate: String,
    temporal: Vec<TemporalKeyBind>,
    /// `false` when a key column was missing from (or null in) the key object: nothing can match.
    complete: bool,
}

/// Builds `t."col" = ($1 ->> 'col')::<type> AND ...` for the table's primary key.
///
/// `$1` is the key as the jsonb object `to_jsonb` produces; every column's text form parses back
/// with the column's own input function (numbers and booleans as text, uuid as canonical text,
/// `bytea` as `\x` hex, floats including `"NaN"` / `"Infinity"`). Because `$1` is bound, the cast
/// folds to a constant at plan time -- but only for `IMMUTABLE` input functions. `date`, `timestamp`
/// and `timestamptz` parse text through the session's DateStyle / TimeZone (`STABLE`), which the
/// planner will not fold, so those keys are evaluated by PostgreSQL in a first query and bound as
/// typed parameters (`$2`, `$3`, ...) of the second, where bound values do become constants.
#[cfg(feature = "pg")]
fn pk_lookup(
    columns: &[(String, String, pgrx::pg_sys::Oid)],
    pk_json: &serde_json::Value,
) -> Result<PkLookup, String> {
    let is_temporal = |oid: pgrx::pg_sys::Oid| {
        oid == pgrx::pg_sys::DATEOID || oid == pgrx::pg_sys::TIMESTAMPOID || oid == pgrx::pg_sys::TIMESTAMPTZOID
    };
    // First query: the temporal keys, parsed by PostgreSQL.
    let temporal_columns: Vec<&(String, String, pgrx::pg_sys::Oid)> =
        columns.iter().filter(|column| is_temporal(column.2)).collect();
    let mut temporal = Vec::with_capacity(temporal_columns.len());
    let mut complete = true;
    if !temporal_columns.is_empty() {
        let select_list = temporal_columns
            .iter()
            .map(|(name, type_name, _)| format!("($1 ->> '{}')::{type_name}", name.replace('\'', "''")))
            .collect::<Vec<_>>()
            .join(", ");
        let key = pgrx::JsonB(pk_json.clone());
        let parsed = pgrx::Spi::connect(
            |client| -> Result<Vec<Option<TemporalKeyBind>>, pgrx::spi::Error> {
                let table = client.select(&format!("SELECT {select_list}"), Some(1), &[DatumWithOid::from(key)])?;
                let Some(row) = table.into_iter().next() else {
                    return Ok(Vec::new());
                };
                let mut out = Vec::with_capacity(temporal_columns.len());
                for (index, (_, _, oid)) in temporal_columns.iter().enumerate() {
                    let ordinal = index + 1;
                    out.push(if *oid == pgrx::pg_sys::DATEOID {
                        row.get::<pgrx::datum::Date>(ordinal)?.map(TemporalKeyBind::Date)
                    } else if *oid == pgrx::pg_sys::TIMESTAMPOID {
                        row.get::<pgrx::datum::Timestamp>(ordinal)?.map(TemporalKeyBind::Timestamp)
                    } else {
                        row.get::<pgrx::datum::TimestampWithTimeZone>(ordinal)?
                            .map(TemporalKeyBind::Timestamptz)
                    });
                }
                Ok(out)
            },
        )
        .map_err(|error| error.to_string())?;
        for value in parsed {
            match value {
                Some(bind) => temporal.push(bind),
                None => complete = false,
            }
        }
        complete = complete && temporal.len() == temporal_columns.len();
    }

    let mut next_temporal = 2; // $1 is the key object
    let predicate = columns
        .iter()
        .map(|(name, type_name, oid)| {
            let quoted = koldstore_common::sql::ident::quote_ident(name);
            if is_temporal(*oid) {
                let clause = format!("t.{quoted} = ${next_temporal}");
                next_temporal += 1;
                clause
            } else {
                let key = name.replace('\'', "''");
                format!("t.{quoted} = ($1 ->> '{key}')::{type_name}")
            }
        })
        .collect::<Vec<_>>()
        .join(" AND ");
    Ok(PkLookup {
        predicate,
        temporal,
        complete,
    })
}

/// Per-table text of [`locate_row_json`]'s lookup: the relation, its primary-key columns (name, SQL
/// type, type OID) and the row-to-jsonb expression. Each piece costs a catalog query, and the INSERT
/// guard locates once per inserted row, so they are kept until a relcache invalidation of the table
/// (any DDL on it, see [`invalidate_locate_meta`]) instead of being read again for every row.
#[cfg(feature = "pg")]
struct LocateMeta {
    quoted: String,
    pk_columns: Vec<(String, String, pgrx::pg_sys::Oid)>,
    row_json: String,
}

#[cfg(feature = "pg")]
thread_local! {
    static LOCATE_META: std::cell::RefCell<std::collections::HashMap<u32, std::rc::Rc<LocateMeta>>> =
        std::cell::RefCell::new(std::collections::HashMap::new());
}

/// Drops cached [`LocateMeta`] for one table (`Some`) or every table (`None`); called from the
/// backend's relcache invalidation callback.
#[cfg(feature = "pg")]
pub(crate) fn invalidate_locate_meta(table_oid: Option<pgrx::pg_sys::Oid>) {
    LOCATE_META.with(|cache| match table_oid {
        Some(oid) => {
            cache.borrow_mut().remove(&oid.to_u32());
        }
        None => cache.borrow_mut().clear(),
    });
}

#[cfg(feature = "pg")]
fn locate_meta(table_oid: pgrx::pg_sys::Oid) -> Result<std::rc::Rc<LocateMeta>, String> {
    if let Some(meta) = LOCATE_META.with(|cache| cache.borrow().get(&table_oid.to_u32()).cloned()) {
        return Ok(meta);
    }
    let sql = "SELECT a.attname::text, pg_catalog.format_type(a.atttypid, a.atttypmod), a.atttypid::oid \
               FROM pg_catalog.pg_index i \
               JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey::int2[]) \
               WHERE i.indrelid = $1 AND i.indisprimary \
               ORDER BY array_position(i.indkey::int2[], a.attnum)";
    let pk_columns = pgrx::Spi::connect(
        |client| -> Result<Vec<(String, String, pgrx::pg_sys::Oid)>, pgrx::spi::Error> {
            let mut out = Vec::new();
            for row in client.select(sql, None, &[DatumWithOid::from(table_oid)])? {
                let name = row.get::<String>(1)?.unwrap_or_default();
                let type_name = row.get::<String>(2)?.unwrap_or_default();
                let type_oid = row.get::<pgrx::pg_sys::Oid>(3)?.unwrap_or(pgrx::pg_sys::InvalidOid);
                out.push((name, type_name, type_oid));
            }
            Ok(out)
        },
    )
    .map_err(|error| error.to_string())?;
    if pk_columns.is_empty() {
        return Err("managed table has no primary-key columns".to_string());
    }
    let meta = std::rc::Rc::new(LocateMeta {
        quoted: qualified_relation(table_oid)?.quoted(),
        pk_columns,
        row_json: row_json_sql(table_oid, "t")?,
    });
    LOCATE_META.with(|cache| {
        cache
            .borrow_mut()
            .insert(table_oid.to_u32(), std::rc::Rc::clone(&meta))
    });
    Ok(meta)
}

/// Locates `pk` (hot or cold) as a full-row jsonb value via a *standalone*
/// `SELECT`, so `KoldMergeScan` actually fires on the source scan -- see the
/// module doc comment for why this must never be combined with a write
/// statement against the same table in one statement.
///
/// Shared by [`hydrate_pk_impl`] (its materialization source) and
/// [`guard::cold_pk_exists`] (the write-guard's existence probe) -- both
/// need exactly this "does this key exist, and if so what's the full row"
/// lookup.
#[cfg(feature = "pg")]
fn locate_row_json(
    table_oid: pgrx::pg_sys::Oid,
    pk_json: &serde_json::Value,
) -> Result<Option<pgrx::JsonB>, String> {
    let meta = locate_meta(table_oid)?;
    // The key must reach the scan as a constant equality (`t.id = <const>`), which is what lets the
    // merge scan prune cold segments by min/max, bloom filter and value summary. A join against a
    // `jsonb_populate_record` CTE hides the value from the planner, so every probe -- including the
    // INSERT guard's, which runs once per inserted row -- read the whole cold tier (seconds per row
    // at 3M cold rows). Extracting each key with a typed cast of `$1 ->> 'col'` folds to a constant at
    // plan time because the value is bound.
    let lookup = pk_lookup(&meta.pk_columns, pk_json)?;
    if !lookup.complete {
        return Ok(None);
    }

    let locate_sql = format!(
        "SELECT {} FROM {} AS t WHERE {}",
        meta.row_json, meta.quoted, lookup.predicate
    );
    let mut locate_args = vec![DatumWithOid::from(pgrx::JsonB(pk_json.clone()))];
    locate_args.extend(lookup.temporal.iter().map(TemporalKeyBind::datum));
    // `get_one_with_args` positions its cursor at row 0 unconditionally
    // (pgrx's `SpiTupleTable::first()` does this even when the result set
    // is empty), so a genuinely zero-row result -- the key does not exist
    // hot or cold -- surfaces as `Err(SpiError::InvalidPosition)` rather
    // than `Ok(None)`. Confirmed live: hydrate_pk on a nonexistent key
    // raised exactly this error before this match was added. Map it to
    // "not found" explicitly instead of propagating it as a real failure.
    // Internal probe: must keep working in a transaction that already wrote the
    // table (the write guard runs after native DML), so it is exempt from the
    // same-transaction cold-read check.
    let located = crate::txn_writes::with_check_suppressed(|| {
        pgrx::Spi::get_one_with_args::<pgrx::JsonB>(&locate_sql, &locate_args)
    });
    match located {
        Ok(row_json) => Ok(row_json),
        Err(pgrx::spi::Error::InvalidPosition) => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

/// Quoted, comma-separated list of the columns a hydration `INSERT` may supply: every live column
/// except generated ones, which PostgreSQL recomputes from the (already restored) base columns.
#[cfg(feature = "pg")]
fn insertable_columns(table_oid: pgrx::pg_sys::Oid) -> Result<String, String> {
    let args = [DatumWithOid::from(table_oid)];
    let columns = crate::txn_writes::with_check_suppressed(|| {
        pgrx::Spi::get_one_with_args::<String>(
            "SELECT string_agg(quote_ident(attname), ', ' ORDER BY attnum) FROM pg_attribute \
             WHERE attrelid = $1 AND attnum > 0 AND NOT attisdropped AND attgenerated = ''",
            &args,
        )
    })
    .map_err(|error| error.to_string())?;
    columns.ok_or_else(|| "hydrate: table has no insertable columns".to_string())
}

/// Key of the side object in a hydration row's jsonb that holds each `json` / `jsonb` column's exact
/// text (see [`row_json_sql`]). It starts with a control character, so it cannot collide with a real
/// column name in practice, and `jsonb_populate_record` ignores it as an unknown key.
const JSON_TEXT_KEY_SQL: &str = "chr(1) || 'koldstore_json_text'";

/// The `json` / `jsonb` test for `pg_type t`: the type itself or a domain directly over it.
const JSON_TYPE_SQL: &str = "(t.oid IN ('pg_catalog.json'::regtype, 'pg_catalog.jsonb'::regtype) \
     OR t.typbasetype IN ('pg_catalog.json'::regtype, 'pg_catalog.jsonb'::regtype))";

/// SQL for "the row aliased `alias` as a jsonb object", for hydration to rebuild exactly.
///
/// `to_jsonb` alone loses detail, so some columns travel differently:
/// - array and composite columns (and domains over them) as their text literal, which
///   `jsonb_populate_record` parses back: a JSON array loses a custom lower bound (`[0:2]={..}`),
///   and a JSON object turns a `jsonb` field holding the JSON `null` literal into SQL NULL;
/// - `xml` columns as their stored text: `to_jsonb` uses `xml`'s output function, which drops a
///   leading `<?xml version="1.0"?>` declaration;
/// - `json` and `jsonb` columns additionally as their exact text under [`JSON_TEXT_KEY_SQL`]: in the
///   object itself both SQL NULL and the JSON `null` literal are a JSON null, and a `json` value
///   loses its whitespace and key order. [`hydration_select_list`] reads them from there.
#[cfg(feature = "pg")]
pub(crate) fn row_json_sql(table_oid: pgrx::pg_sys::Oid, alias: &str) -> Result<String, String> {
    let args = [DatumWithOid::from(table_oid), DatumWithOid::from(alias.to_string())];
    let sql = format!(
        "SELECT string_agg(format('%L, %I.%I::text', a.attname, $2, a.attname), ', ' ORDER BY a.attnum) \
                  FILTER (WHERE t.typcategory IN ('A', 'C') OR 'pg_catalog.xml'::regtype IN (t.oid, t.typbasetype)), \
                string_agg(format('%L, %I.%I::text', a.attname, $2, a.attname), ', ' ORDER BY a.attnum) \
                  FILTER (WHERE {JSON_TYPE_SQL}) \
         FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid \
         WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped"
    );
    let (overrides, json_texts) = crate::txn_writes::with_check_suppressed(|| {
        pgrx::Spi::get_two_with_args::<String, String>(&sql, &args)
    })
    .map_err(|error| error.to_string())?;
    let mut pairs: Vec<String> = overrides.into_iter().collect();
    if let Some(json_texts) = json_texts {
        pairs.push(format!(
            "{JSON_TEXT_KEY_SQL}, jsonb_build_object({json_texts})"
        ));
    }
    Ok(if pairs.is_empty() {
        format!("to_jsonb({alias}.*)")
    } else {
        format!(
            "(to_jsonb({alias}.*) || jsonb_build_object({}))",
            pairs.join(", ")
        )
    })
}

/// SQL for "the record variable `var` (`NEW`, `OLD`) as a jsonb object", `to_jsonb(var)` plus the
/// exact text of each `json` / `jsonb` column under [`JSON_TEXT_KEY_SQL`], as [`row_json_sql`] adds
/// it: in `to_jsonb` alone, SQL NULL and the JSON `null` literal are both a JSON null. Used by the
/// write-guard trigger, whose checks then rebuild the row with [`populated_row_sql`].
#[cfg(feature = "pg")]
pub(crate) fn record_json_sql(table_oid: pgrx::pg_sys::Oid, var: &str) -> Result<String, String> {
    let args = [
        DatumWithOid::from(table_oid),
        DatumWithOid::from(var.to_string()),
    ];
    let sql = format!(
        "SELECT string_agg(format('%L, %s.%I::text', a.attname, $2, a.attname), ', ' ORDER BY a.attnum) \
         FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid \
         WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped AND {JSON_TYPE_SQL}"
    );
    let json_texts = crate::txn_writes::with_check_suppressed(|| {
        pgrx::Spi::get_one_with_args::<String>(&sql, &args)
    })
    .map_err(|error| error.to_string())?;
    Ok(match json_texts {
        Some(json_texts) => format!(
            "(to_jsonb({var}) || jsonb_build_object({JSON_TEXT_KEY_SQL}, jsonb_build_object({json_texts})))"
        ),
        None => format!("to_jsonb({var})"),
    })
}

/// The row whose jsonb is the parameter `param`, as a sub-query with one column per table column
/// (generated ones included): `jsonb_populate_record`, with each `json` / `jsonb` column taken from
/// its exact text when the jsonb carries it (see [`record_json_sql`]).
#[cfg(feature = "pg")]
pub(crate) fn populated_row_sql(
    table_oid: pgrx::pg_sys::Oid,
    param: &str,
) -> Result<String, String> {
    let relation = qualified_relation(table_oid)?.quoted();
    let select_list = hydration_select_list(table_oid, param, None, true)?;
    Ok(format!(
        "(SELECT {select_list} FROM jsonb_populate_record(NULL::{relation}, {param}) AS r)"
    ))
}

/// Whether `column` is SQL NULL in `row` (built by [`record_json_sql`] or [`row_json_sql`]):
/// decided by the exact text when the row carries it, otherwise by the plain value.
pub(crate) fn row_column_is_null(row: &serde_json::Value, column: &str) -> bool {
    match row.get(JSON_TEXT_KEY).and_then(|texts| texts.get(column)) {
        Some(text) => text.is_null(),
        None => row.get(column).map_or(true, serde_json::Value::is_null),
    }
}

/// The exact text of a `json` / `jsonb` `column` in `row`, when the row carries it.
pub(crate) fn row_json_text<'a>(
    row: &'a serde_json::Value,
    column: &str,
) -> Option<&'a serde_json::Value> {
    row.get(JSON_TEXT_KEY).and_then(|texts| texts.get(column))
}

/// [`JSON_TEXT_KEY_SQL`] as the key itself.
pub(crate) const JSON_TEXT_KEY: &str = "\u{1}koldstore_json_text";

/// Select list over `jsonb_populate_record(...) AS r`, whose source row jsonb is `row` (built by
/// [`row_json_sql`]): each column as `r.col`, except that a `json` / `jsonb` column is read from its
/// exact text when the row carries it. With `patch` (a jsonb expression merged into `row`), a
/// column the patch names takes the patch's value instead. Generated columns are left out
/// unless `with_generated`; the order is the columns' own, each item named after its column.
#[cfg(feature = "pg")]
pub(crate) fn hydration_select_list(
    table_oid: pgrx::pg_sys::Oid,
    row: &str,
    patch: Option<&str>,
    with_generated: bool,
) -> Result<String, String> {
    let args = [
        DatumWithOid::from(table_oid),
        DatumWithOid::from(row.to_string()),
        DatumWithOid::from(patch.map(str::to_string)),
        DatumWithOid::from(with_generated),
    ];
    let sql = format!(
        "SELECT string_agg(CASE WHEN {JSON_TYPE_SQL} \
                  THEN format('CASE WHEN %1$s ? (%2$s)%6$s THEN (%1$s -> (%2$s) ->> %3$L)::%4$s ELSE r.%5$I END AS %5$I', \
                              $2, $${JSON_TEXT_KEY_SQL}$$, a.attname, format_type(a.atttypid, a.atttypmod), a.attname, \
                              CASE WHEN $3 IS NULL THEN '' ELSE format(' AND NOT %s ? %L', $3, a.attname) END) \
                  ELSE format('r.%1$I AS %1$I', a.attname) END, ', ' ORDER BY a.attnum) \
         FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid \
         WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped AND ($4 OR a.attgenerated = '')"
    );
    let list = crate::txn_writes::with_check_suppressed(|| {
        pgrx::Spi::get_one_with_args::<String>(&sql, &args)
    })
    .map_err(|error| error.to_string())?;
    list.ok_or_else(|| "hydrate: table has no insertable columns".to_string())
}

/// Materializes `pk` into the heap from cold storage if it is not already a
/// live heap row. Returns the number of rows inserted (0 or 1).
///
/// Two SPI round trips -- see the module doc comment for why a single
/// combined `INSERT INTO t SELECT ... FROM t` statement does not work here.
///
/// Reused by [`update_row_pg`]/[`delete_row_pg`] before falling through to an
/// ordinary `UPDATE`/`DELETE` once the row is guaranteed to have real heap
/// presence. Callers must hold the table job lock (see
/// `crate::sql::job_lock::TableJobLockGuard`) before calling this so a
/// concurrent flush cannot race the same key.
#[cfg(feature = "pg")]
fn hydrate_pk_impl(
    table_oid: pgrx::pg_sys::Oid,
    pk_json: &serde_json::Value,
) -> Result<u64, String> {
    let relation = qualified_relation(table_oid)?;
    let quoted = relation.quoted();

    // Step 1: locate the row (hot or cold).
    let Some(row_json) = locate_row_json(table_oid, pk_json)? else {
        return Ok(0);
    };

    // Step 2: insert it. The sole FROM source here is
    // jsonb_populate_record, never a scan on the target table, so this
    // step cannot hit the same planner blind spot as step 1 would if
    // combined. ON CONFLICT DO NOTHING absorbs a hot-race between steps.
    let columns = insertable_columns(table_oid)?;
    let select_list = hydration_select_list(table_oid, "$1", None, false)?;
    let insert_sql = format!(
        "INSERT INTO {quoted} ({columns}) OVERRIDING SYSTEM VALUE \
         SELECT {select_list} FROM jsonb_populate_record(NULL::{quoted}, $1) AS r \
         ON CONFLICT DO NOTHING"
    );
    let statement = koldstore_common::SqlStatement::write("koldstore hydrate_pk", &insert_sql)
        .map_err(|error| error.to_string())?;
    let record_row = row_json.0.clone();
    let insert_args = [DatumWithOid::from(row_json)];
    let rows = as_hydration(|| crate::spi::update(&statement, &insert_args)).map_err(|error| error.to_string())?;
    record_hydrated_rows(table_oid, std::slice::from_ref(&record_row))?;
    Ok(rows.rows_affected)
}

/// Runs `f` -- a hydration `INSERT` -- with ordinary user triggers off and
/// `koldstore.hydrating = on`.
///
/// Hydration only moves a row that already exists logically from cold storage to the
/// heap; it is not a new row, so `AFTER INSERT` triggers (audit logs, counters, queues)
/// must not see it. The same reasoning as Spock's apply workers, which write with
/// `session_replication_role = replica`: the setting changes trigger firing only, so the
/// insert is still logged, decoded and replicated. Constraints other than triggers
/// (including referential-integrity triggers, which `replica` also skips) are unchanged
/// for `CHECK`/unique. The settings are scoped to a GUC nest level and restored when `f`
/// returns; an error aborts the (sub)transaction, which restores them as well. Superuser
/// context is used for the setting itself, so callers need no privilege for it.
pub(crate) fn as_hydration<T>(f: impl FnOnce() -> T) -> T {
    use std::ffi::CString;

    use pgrx::pg_sys;

    fn set(name: &str, value: &str) {
        let name = CString::new(name).expect("static GUC name");
        let value = CString::new(value).expect("static GUC value");
        // SAFETY: valid NUL-terminated strings; PGC_SUSET/PGC_S_SESSION with SAVE scoping
        // to the caller's nest level, which `AtEOXact_GUC` below restores.
        unsafe {
            pg_sys::set_config_option(
                name.as_ptr(),
                value.as_ptr(),
                pg_sys::GucContext::PGC_SUSET,
                pg_sys::GucSource::PGC_S_SESSION,
                pg_sys::GucAction::GUC_ACTION_SAVE,
                true,
                0,
                false,
            );
        }
    }

    // SAFETY: plain GUC bookkeeping; the nest level is closed on every non-error path.
    let nest = unsafe { pg_sys::NewGUCNestLevel() };
    set("session_replication_role", "replica");
    set(crate::guc::HYDRATING_GUC, "on");
    let result = f();
    unsafe { pg_sys::AtEOXact_GUC(true, nest) };
    result
}

/// Inserts already-located full `rows` (jsonb objects) into the heap, skipping
/// keys that are already present. Set-based counterpart of [`hydrate_pk_impl`]'s
/// second step, used by hydrate-on-write. Returns the number inserted.
#[cfg(feature = "pg")]
pub(crate) fn hydrate_rows(table_oid: pgrx::pg_sys::Oid, rows: &[serde_json::Value]) -> Result<u64, String> {
    if rows.is_empty() {
        return Ok(0);
    }
    let quoted = qualified_relation(table_oid)?.quoted();
    let columns = insertable_columns(table_oid)?;
    let select_list = hydration_select_list(table_oid, "e.value", None, false)?;
    let insert_sql = format!(
        "INSERT INTO {quoted} ({columns}) OVERRIDING SYSTEM VALUE \
         SELECT {select_list} FROM jsonb_array_elements($1) AS e, \
              LATERAL jsonb_populate_record(NULL::{quoted}, e.value) AS r \
         ON CONFLICT DO NOTHING"
    );
    let statement =
        koldstore_common::SqlStatement::write("koldstore hydrate rows", &insert_sql).map_err(|error| error.to_string())?;
    let args = [DatumWithOid::from(pgrx::JsonB(serde_json::Value::Array(rows.to_vec())))];
    let done = as_hydration(|| guard::with_guard_suspended(|| crate::spi::update(&statement, &args)))
        .map_err(|error| error.to_string())?;
    record_hydrated_rows(table_oid, rows)?;
    Ok(done.rows_affected)
}

/// Remembers the primary keys of `rows` (just hydrated) for the rest of the transaction
/// (`txn_writes::hydrated_keys`), and masks their cold copies for other sessions from this
/// transaction's commit until the async mirror applies it (`crate::cold_masks`).
#[cfg(feature = "pg")]
fn record_hydrated_rows(table_oid: pgrx::pg_sys::Oid, rows: &[serde_json::Value]) -> Result<(), String> {
    crate::cold_masks::record(table_oid, rows)?;
    let quoted = qualified_relation(table_oid)?.quoted();
    let pk_columns = primary_key_columns(table_oid)?;
    let sql = format!(
        "SELECT coalesce(jsonb_agg({}), '[]'::jsonb) FROM jsonb_populate_recordset(NULL::{quoted}, $1) AS r",
        key_lock::key_sql(&pk_columns, "r")
    );
    let args = [DatumWithOid::from(pgrx::JsonB(serde_json::Value::Array(rows.to_vec())))];
    let keys = pgrx::Spi::get_one_with_args::<pgrx::JsonB>(&sql, &args).map_err(|error| error.to_string())?;
    let keys = match keys {
        Some(pgrx::JsonB(serde_json::Value::Array(keys))) => keys,
        _ => Vec::new(),
    };
    crate::txn_writes::record_hydrated_keys(
        table_oid,
        keys.into_iter().filter_map(|key| key.as_str().map(str::to_string)),
    );
    Ok(())
}

/// Hydrates one cold-only primary key under the table job lock and the per-key lock, with this
/// table's own write guard suspended. Shared by `hydrate_pk` and the inbound-FK child guard.
#[cfg(feature = "pg")]
pub(crate) fn hydrate_pk_locked(table_oid: pgrx::pg_sys::Oid, pk: &serde_json::Value) -> Result<u64, String> {
    let _lock = crate::sql::job_lock::TableJobLockGuard::lock_bounded(table_oid, crate::sql::job_lock::WRITE_LOCK_TIMEOUT)
        .map_err(|error| format!("hydrate_pk failed to acquire table lock: {error}"))?;
    // Serialize with any other session hydrating this key, so a delete another transaction just
    // committed is not undone by re-hydrating its stale cold copy.
    key_lock::lock_keys_bounded(table_oid, &[key_lock::key_of_pk_json(table_oid, pk).map_err(|error| format!("hydrate_pk: {error}"))?])
        .map_err(|error| format!("hydrate_pk: {error}"))?;
    // The materializing INSERT would otherwise trip this table's own BEFORE INSERT write guard,
    // which exists to catch callers duplicating a cold PK, not this deliberate materialization.
    guard::with_guard_suspended(|| hydrate_pk_impl(table_oid, pk).map_err(|error| format!("hydrate_pk failed: {error}")))
}

/// Hydrates a cold-only primary key back into the heap.
///
/// SQL contract: `koldstore.hydrate_pk(table_name regclass, pk jsonb) → jsonb`.
/// `pk` names each primary-key column, e.g. `'{"id": 42}'` for a simple key
/// or `'{"tenant_id": 5, "id": 42}'` for a composite one.
///
/// Once hydrated, ordinary `UPDATE`/`DELETE`/`INSERT ... ON CONFLICT` on this
/// key work correctly again -- see `koldstore.update_row`/`koldstore.delete_row`
/// for a one-call version that hydrates only when needed.
///
/// Returns `{ affected_rows, hydrated }`. `hydrated = true` means the row was
/// cold-only and is now a live heap row; `hydrated = false` means it was
/// already hot (no-op) or the key does not exist anywhere.
#[cfg(feature = "pg")]
#[pgrx::pg_extern(name = "hydrate_pk", schema = "koldstore", security_definer)]
pub fn hydrate_pk_pg(table_name: pgrx::PgRelation, pk: pgrx::JsonB) -> pgrx::JsonB {
    let table_oid = table_name.oid();
    crate::security::require_relation_owner_or_superuser(table_oid, "hydrate a row for this table");
    drop(table_name);
    let affected = hydrate_pk_locked(table_oid, &pk.0).unwrap_or_else(|error| pgrx::error!("{error}"));
    pgrx::JsonB(serde_json::json!({
        "affected_rows": affected,
        "hydrated": affected > 0,
    }))
}

/// Updates one row by primary key, hydrating it from cold storage first if
/// needed. Returns `(affected_rows, hydrated)`.
///
/// Fast path: an ordinary `UPDATE` against the heap. This is safe to try
/// unconditionally -- a hot row is a plain heap `Index Scan` match (no
/// `KoldMergeScan` involved), and a cold-only or nonexistent key just
/// affects 0 rows, which is exactly the signal needed to decide whether to
/// hydrate. When `lookup_cold` is true and the fast path affected 0 rows,
/// hydrates the key (see [`hydrate_pk_impl`]) and retries the identical
/// `UPDATE` once, now against a guaranteed-hot row.
///
/// The `UPDATE`'s `SET (col_list) = (...)` target list is built from every
/// live column, not just the ones named in `patch`: the correlated subquery
/// merges `to_jsonb(t.*) || patch` so unmentioned columns keep their
/// current value and only `patch`'s keys actually change -- a partial
/// patch, not a full-row replace.
#[cfg(feature = "pg")]
fn update_row_impl(
    table_oid: pgrx::pg_sys::Oid,
    pk_json: &serde_json::Value,
    patch_json: &serde_json::Value,
    lookup_cold: bool,
) -> Result<(u64, bool), String> {
    let relation = qualified_relation(table_oid)?;
    let pk_columns = primary_key_columns(table_oid)?;
    let all_columns = all_column_names(table_oid)?;
    let quoted = relation.quoted();
    let predicate = pk_join_predicate(&pk_columns);
    let col_list = all_columns
        .iter()
        .map(|column| koldstore_common::sql::ident::quote_ident(column))
        .collect::<Vec<_>>()
        .join(", ");

    let row_json = row_json_sql(table_oid, "t")?;
    // The row's own json / jsonb text survives unless the patch names the column (see
    // `hydration_select_list`); `src.value` is the row merged with the patch.
    let select_list = hydration_select_list(table_oid, "src.value", Some("$2::jsonb"), true)?;
    let update_sql = format!(
        "WITH pk AS (SELECT * FROM jsonb_populate_record(NULL::{quoted}, $1)) \
         UPDATE {quoted} AS t \
         SET ({col_list}) = ( \
           SELECT {select_list} FROM (SELECT {row_json} || $2::jsonb AS value) AS src, \
                LATERAL jsonb_populate_record(NULL::{quoted}, src.value) AS r \
         ) \
         FROM pk \
         WHERE {predicate}"
    );
    let statement = koldstore_common::SqlStatement::write("koldstore update_row", &update_sql)
        .map_err(|error| error.to_string())?;

    let try_update = |pk_json: &serde_json::Value, patch_json: &serde_json::Value| -> Result<u64, String> {
        let args = [
            DatumWithOid::from(pgrx::JsonB(pk_json.clone())),
            DatumWithOid::from(pgrx::JsonB(patch_json.clone())),
        ];
        let rows = crate::spi::update(&statement, &args).map_err(|error| error.to_string())?;
        Ok(rows.rows_affected)
    };

    let affected = try_update(pk_json, patch_json)?;
    if affected > 0 {
        return Ok((affected, false));
    }
    if !lookup_cold {
        return Ok((0, false));
    }
    let hydrated_rows = hydrate_pk_impl(table_oid, pk_json)?;
    if hydrated_rows == 0 {
        return Ok((0, false));
    }
    let affected_retry = try_update(pk_json, patch_json)?;
    Ok((affected_retry, true))
}

/// Updates a row by primary key, hydrating it from cold storage first if
/// its key currently only exists there.
///
/// SQL contract:
/// `koldstore.update_row(table_name regclass, pk jsonb, patch jsonb, lookup_cold default true) → jsonb`.
/// `patch` is a partial patch -- only the keys present in it are changed;
/// every other column keeps its current value. Pass `lookup_cold => false`
/// to restrict the update to hot rows only (no implicit hydration).
///
/// Returns `{ affected_rows, updated, hydrated }`. `updated = false` means
/// the key does not exist anywhere (hot, cold, or -- with
/// `lookup_cold => false` -- hot only).
#[cfg(feature = "pg")]
#[pgrx::pg_extern(name = "update_row", schema = "koldstore", security_definer)]
pub fn update_row_pg(
    table_name: pgrx::PgRelation,
    pk: pgrx::JsonB,
    patch: pgrx::JsonB,
    lookup_cold: pgrx::default!(bool, true),
) -> pgrx::JsonB {
    let table_oid = table_name.oid();
    crate::security::require_relation_owner_or_superuser(table_oid, "update a row for this table");
    drop(table_name);
    let _lock = crate::sql::job_lock::TableJobLockGuard::lock_bounded(table_oid, crate::sql::job_lock::WRITE_LOCK_TIMEOUT)
        .unwrap_or_else(|error| pgrx::error!("update_row failed to acquire table lock: {error}"));
    // Serialize with any other session hydrating this key, so a delete another transaction just
    // committed is not undone by re-hydrating its stale cold copy.
    key_lock::lock_keys_bounded(
        table_oid,
        &[key_lock::key_of_pk_json(table_oid, &pk.0).unwrap_or_else(|error| pgrx::error!("update_row: {error}"))],
    )
    .unwrap_or_else(|error| pgrx::error!("update_row: {error}"));
    // Suspend the write guard for this call's own native statements --
    // see the identical comment on `hydrate_pk_pg`.
    let (affected, hydrated) = guard::with_guard_suspended(|| {
        key_lock::with_current_view(|| update_row_impl(table_oid, &pk.0, &patch.0, lookup_cold))
            .unwrap_or_else(|error| pgrx::error!("update_row failed: {error}"))
    });
    pgrx::JsonB(serde_json::json!({
        "affected_rows": affected,
        "updated": affected > 0,
        "hydrated": hydrated,
    }))
}

/// Deletes one row by primary key, hydrating it from cold storage first if
/// needed. Returns `(affected_rows, hydrated)`.
///
/// Same fast-path/hydrate-and-retry shape as [`update_row_impl`]: an
/// ordinary `DELETE ... USING pk WHERE ...` is a plain heap `Index Scan`
/// match on the target, so trying it first is always safe, and a cold-only
/// or nonexistent key just affects 0 rows -- the signal to hydrate (if
/// `lookup_cold`) and retry once.
#[cfg(feature = "pg")]
fn delete_row_impl(
    table_oid: pgrx::pg_sys::Oid,
    pk_json: &serde_json::Value,
    lookup_cold: bool,
) -> Result<(u64, bool), String> {
    let relation = qualified_relation(table_oid)?;
    let pk_columns = primary_key_columns(table_oid)?;
    let quoted = relation.quoted();
    let predicate = pk_join_predicate(&pk_columns);

    let delete_sql = format!(
        "WITH pk AS (SELECT * FROM jsonb_populate_record(NULL::{quoted}, $1)) \
         DELETE FROM {quoted} AS t \
         USING pk \
         WHERE {predicate}"
    );
    let statement = koldstore_common::SqlStatement::write("koldstore delete_row", &delete_sql)
        .map_err(|error| error.to_string())?;

    let try_delete = |pk_json: &serde_json::Value| -> Result<u64, String> {
        let args = [DatumWithOid::from(pgrx::JsonB(pk_json.clone()))];
        let rows = crate::spi::update(&statement, &args).map_err(|error| error.to_string())?;
        Ok(rows.rows_affected)
    };

    let affected = try_delete(pk_json)?;
    if affected > 0 {
        return Ok((affected, false));
    }
    if !lookup_cold {
        return Ok((0, false));
    }
    let hydrated_rows = hydrate_pk_impl(table_oid, pk_json)?;
    if hydrated_rows == 0 {
        return Ok((0, false));
    }
    let affected_retry = try_delete(pk_json)?;
    Ok((affected_retry, true))
}

/// Deletes a row by primary key, hydrating it from cold storage first if
/// its key currently only exists there.
///
/// SQL contract:
/// `koldstore.delete_row(table_name regclass, pk jsonb, lookup_cold default true) → jsonb`.
/// Pass `lookup_cold => false` to restrict the delete to hot rows only (no
/// implicit hydration) -- a plain `DELETE ... WHERE <pk>` on a managed
/// table already does this; `lookup_cold => false` here mainly exists for
/// symmetry with [`update_row_pg`].
///
/// Returns `{ affected_rows, deleted, hydrated }`. `deleted = false` means
/// the key does not exist anywhere (hot, cold, or -- with
/// `lookup_cold => false` -- hot only).
#[cfg(feature = "pg")]
#[pgrx::pg_extern(name = "delete_row", schema = "koldstore", security_definer)]
pub fn delete_row_pg(
    table_name: pgrx::PgRelation,
    pk: pgrx::JsonB,
    lookup_cold: pgrx::default!(bool, true),
) -> pgrx::JsonB {
    let table_oid = table_name.oid();
    crate::security::require_relation_owner_or_superuser(table_oid, "delete a row for this table");
    drop(table_name);
    let _lock = crate::sql::job_lock::TableJobLockGuard::lock_bounded(table_oid, crate::sql::job_lock::WRITE_LOCK_TIMEOUT)
        .unwrap_or_else(|error| pgrx::error!("delete_row failed to acquire table lock: {error}"));
    // Serialize with any other session hydrating this key, so a delete another transaction just
    // committed is not undone by re-hydrating its stale cold copy.
    key_lock::lock_keys_bounded(
        table_oid,
        &[key_lock::key_of_pk_json(table_oid, &pk.0).unwrap_or_else(|error| pgrx::error!("delete_row: {error}"))],
    )
    .unwrap_or_else(|error| pgrx::error!("delete_row: {error}"));
    // Suspend the write guard for this call's own native statements --
    // see the identical comment on `hydrate_pk_pg`.
    let (affected, hydrated) = guard::with_guard_suspended(|| {
        key_lock::with_current_view(|| delete_row_impl(table_oid, &pk.0, lookup_cold))
            .unwrap_or_else(|error| pgrx::error!("delete_row failed: {error}"))
    });
    pgrx::JsonB(serde_json::json!({
        "affected_rows": affected,
        "deleted": affected > 0,
        "hydrated": hydrated,
    }))
}
