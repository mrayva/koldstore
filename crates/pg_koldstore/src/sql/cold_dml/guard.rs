//! Write-time guard against silent hot/cold correctness gaps (upstream #122,
//! Option B: reject SQL forms whose semantics can't be preserved instead of
//! silently doing the wrong thing).
//!
//! Two independent pieces, attached automatically by `manage_table`:
//!
//! - **INSERT**: a `BEFORE INSERT FOR EACH ROW` trigger, attached per
//!   managed table. Fires for every row of every INSERT shape (single-row,
//!   multi-row `VALUES`, `INSERT ... SELECT`) -- no statement-shape parsing
//!   needed, since a row trigger always sees the fully-resolved `NEW` row
//!   regardless of how the statement produced it. Rejects when the row's
//!   primary key already exists (hot or cold -- a hot match would also be
//!   caught by the table's own unique index, so checking both is harmless,
//!   just occasionally redundant with that constraint).
//!
//! - **UPDATE/DELETE**: no per-row trigger can catch this -- a row-level
//!   trigger only fires for rows the statement actually matched in the
//!   heap, and the whole failure mode is "the statement matched nothing in
//!   the heap because the target is cold-only." See
//!   `hooks::executor::guard_cold_only_update_delete` for the
//!   statement-level check this requires instead, restricted to the
//!   precise "WHERE is exactly an equality match on every primary-key
//!   column, nothing else" shape (upstream #122's Option B scoping
//!   deliberately deferred anything broader).
//!
//! Both pieces must not trip on `koldstore.hydrate_pk`/`update_row`/
//! `delete_row`'s own internal SPI statements -- [`suspended`] is a
//! session-local flag those functions hold for the duration of their own
//! native SQL calls.

use std::cell::Cell;

#[cfg(feature = "pg")]
use pgrx::datum::DatumWithOid;

thread_local! {
    static SUSPENDED: Cell<bool> = const { Cell::new(false) };
}

/// True while inside a `koldstore.hydrate_pk`/`update_row`/`delete_row`
/// call's own native SQL execution -- the cold-DML write guard must not
/// reject *those* statements, or the functions built to work around #122
/// would themselves become unusable the moment a table has cold data.
#[must_use]
pub(crate) fn suspended() -> bool {
    SUSPENDED.with(|flag| flag.get())
}

/// Runs `f` with the write guard suspended for this session, restoring the
/// previous state afterward (safe to nest), also when an ERROR unwinds through `f`.
///
/// Before 2026-12-25 the restore was a plain statement after `f`, so an error inside
/// (a failing `update_row`, say) left the guards suspended for the rest of the session:
/// an `INSERT` of an existing cold key then went through and silently replaced the row.
/// [`reset_after_abort`] also clears it at transaction abort, for an error that skips
/// Rust frames entirely.
pub(crate) fn with_guard_suspended<T>(f: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            SUSPENDED.with(|flag| flag.set(self.0));
        }
    }
    let _restore = Restore(SUSPENDED.with(|flag| flag.replace(true)));
    f()
}

/// Clears the suspension at transaction abort.
pub(crate) fn reset_after_abort() {
    SUSPENDED.with(|flag| flag.set(false));
}

/// True when `pk_json` (a full row or a PK-only object -- extra keys are
/// ignored, see [`super::pk_join_predicate`]) currently exists anywhere
/// (hot or cold) for `table_oid`.
#[cfg(feature = "pg")]
pub(crate) fn cold_pk_exists(
    table_oid: pgrx::pg_sys::Oid,
    pk_json: &serde_json::Value,
) -> Result<bool, String> {
    Ok(super::locate_row_json(table_oid, pk_json)?.is_some())
}

/// Locates `pk_json` (hot or cold) and returns its full row as jsonb, for
/// [`residual_conditions_match`] to re-check extra WHERE conditions
/// against.
#[cfg(feature = "pg")]
pub(crate) fn locate_row(
    table_oid: pgrx::pg_sys::Oid,
    pk_json: &serde_json::Value,
) -> Result<Option<serde_json::Value>, String> {
    Ok(super::locate_row_json(table_oid, pk_json)?.map(|row| row.0))
}

/// Re-checks `residual` (every non-primary-key condition from the
/// original WHERE clause, see `hooks::pk_predicate::ResidualLeaf`) against
/// `row_json` (the row [`locate_row`] found for one PK candidate),
/// returning `true` only if *all* of them would also have matched.
///
/// Reuses `jsonb_populate_record`'s own type coercion instead of tracking
/// each residual column's real type: `row_json` is coerced through the
/// table's row type once (`loc`), and for each leaf, its own literal
/// value(s) are coerced the same way, one candidate row per value (via
/// `jsonb_array_elements` over that leaf's own bind parameter, even for a
/// plain single-value leaf -- uniform handling, one shape covers both
/// `col OP value` and `col IN (...)`). Comparing `loc.col` against those
/// coerced candidates with the real SQL operator lets PostgreSQL's own
/// type-correct comparison (numeric, text collation, ...) decide, never a
/// lossy textual one. `operator`'s SQL text is safe to interpolate
/// directly: it only ever comes from `ComparisonOp::sql_symbol`'s fixed
/// six-entry allowlist, never from arbitrary input; each column name is
/// still identifier-quoted, and each key/value crosses as a bind
/// parameter, not interpolated text.
#[cfg(feature = "pg")]
pub(crate) fn residual_conditions_match(
    table_oid: pgrx::pg_sys::Oid,
    row_json: &serde_json::Value,
    residual: &[crate::hooks::pk_predicate::ResidualLeaf],
) -> Result<bool, String> {
    if residual.is_empty() {
        return Ok(true);
    }
    let relation = super::qualified_relation(table_oid)?;
    let quoted = relation.quoted();

    let mut ctes = Vec::with_capacity(residual.len());
    let mut clauses = Vec::with_capacity(residual.len());
    let mut args: Vec<DatumWithOid> = vec![DatumWithOid::from(pgrx::JsonB(row_json.clone()))];
    for (index, leaf) in residual.iter().enumerate() {
        let column = koldstore_common::sql::ident::quote_ident(&leaf.column);
        let column_key = quote_sql_literal(&leaf.column);
        let cte_name = format!("leaf{index}");
        let param_index = args.len() + 1;
        ctes.push(format!(
            "{cte_name} AS (SELECT (jsonb_populate_record(NULL::{quoted}, jsonb_build_object({column_key}, v))).{column} \
             AS val FROM jsonb_array_elements(${param_index}) AS v)"
        ));
        clauses.push(match leaf.operator {
            crate::hooks::pk_predicate::ComparisonOp::Eq => {
                format!("(loc.{column} IN (SELECT val FROM {cte_name}))")
            }
            other => format!("(loc.{column} {} (SELECT val FROM {cte_name}))", other.sql_symbol()),
        });
        args.push(DatumWithOid::from(pgrx::JsonB(serde_json::Value::Array(leaf.values.clone()))));
    }
    let sql = format!(
        "WITH loc AS (SELECT * FROM jsonb_populate_record(NULL::{quoted}, $1)), {} \
         SELECT ({}) FROM loc",
        ctes.join(", "),
        clauses.join(" AND ")
    );
    match pgrx::Spi::get_one_with_args::<bool>(&sql, &args) {
        Ok(result) => Ok(result.unwrap_or(false)),
        Err(pgrx::spi::Error::InvalidPosition) => Ok(false),
        Err(error) => Err(error.to_string()),
    }
}

/// Counts the cold-only rows `where_sql` (a condition over the table aliased
/// `t`, see `hooks::where_deparse`) matches: rows of the merged hot+cold view
/// minus rows of the heap alone. The heap-only count plans natively with the
/// merge-scan planner hook disabled; what remains are cold rows no hot row
/// shadows, which a plain UPDATE/DELETE cannot reach.
///
/// Both counts run in the same snapshot. The same-transaction cold-read check
/// is suppressed: this is an internal probe, and the caller has already ruled
/// out a transaction that wrote the table.
#[cfg(feature = "pg")]
pub(crate) fn count_cold_only_matches(table_oid: pgrx::pg_sys::Oid, where_sql: &str) -> Result<i64, String> {
    let relation = super::qualified_relation(table_oid)?;
    let sql = format!("SELECT count(*) FROM {} AS t WHERE {where_sql}", relation.quoted());
    let merged = crate::txn_writes::with_check_suppressed(|| pgrx::Spi::get_one::<i64>(&sql))
        .map_err(|error| error.to_string())?
        .unwrap_or(0);
    let hot = crate::merge_scan::pg::with_hook_disabled(|| pgrx::Spi::get_one::<i64>(&sql))
        .map_err(|error| error.to_string())?
        .unwrap_or(0);
    Ok(merged - hot)
}

/// [`count_cold_only_matches`] without the keys this transaction hydrated: their heap copy is
/// authoritative (even when deleted since), and their stale cold copy stays unmasked until the
/// async mirror applies the commit (`txn_writes::hydrated_keys`).
pub(crate) fn count_unhydrated_cold_only_matches(table_oid: pgrx::pg_sys::Oid, where_sql: &str) -> Result<i64, String> {
    let hydrated = crate::txn_writes::hydrated_keys(table_oid);
    if hydrated.is_empty() {
        return count_cold_only_matches(table_oid, where_sql);
    }
    let rows = cold_only_matching_rows_with_params(table_oid, where_sql, &[])?;
    Ok(i64::try_from(rows.iter().filter(|(key, _)| !hydrated.contains(key)).count()).unwrap_or(i64::MAX))
}

/// The cold-only matches of `where_sql` (a condition over the table aliased `t`) as
/// `(lock key, full row as a jsonb object)`: rows of the merged hot+cold view whose primary
/// key the heap-only view does not have. Used by hydrate-on-write. The key text is rendered
/// by PostgreSQL (see [`super::key_lock::key_sql`]). The caller decides which snapshot and
/// mirror state to look through. `where_sql` may refer to the statement's own parameters
/// (`$1`, ...), as a join/sub-query probe does.
#[cfg(feature = "pg")]
pub(crate) fn cold_only_matching_rows_with_params(
    table_oid: pgrx::pg_sys::Oid,
    where_sql: &str,
    params: &[crate::hooks::dml_planner::ProbeParam],
) -> Result<Vec<(String, serde_json::Value)>, String> {
    let relation = super::qualified_relation(table_oid)?;
    let pk_columns = super::primary_key_columns(table_oid)?;
    let sql = format!(
        "SELECT coalesce(jsonb_agg(jsonb_build_object('r', {}, 'k', {})), '[]'::jsonb) \
         FROM {} AS t WHERE {where_sql}",
        super::row_json_sql(table_oid, "t")?,
        super::key_lock::key_sql(&pk_columns, "t"),
        relation.quoted()
    );
    let fetch = |sql: &str| -> Result<Vec<(String, serde_json::Value)>, String> {
        let rows = spi_first_value_text(sql, params)?
            .map(|text| serde_json::from_str::<serde_json::Value>(&text).map_err(|error| error.to_string()))
            .transpose()?;
        Ok(match rows {
            Some(serde_json::Value::Array(items)) => items
                .into_iter()
                .filter_map(|item| {
                    let key = item.get("k")?.as_str()?.to_string();
                    Some((key, item.get("r")?.clone()))
                })
                .collect(),
            _ => Vec::new(),
        })
    };
    let merged = crate::txn_writes::with_check_suppressed(|| fetch(&sql))?;
    let hot = {
        let _hot_only = crate::merge_scan::pg::HotOnlyRelation::new(table_oid);
        crate::txn_writes::with_check_suppressed(|| fetch(&sql))?
    };
    let hot_keys: std::collections::HashSet<String> = hot.into_iter().map(|(key, _)| key).collect();
    Ok(merged.into_iter().filter(|(key, _)| !hot_keys.contains(key)).collect())
}

/// Runs `sql` (a `SELECT count(*)` over the statement's join, see
/// `hooks::dml_planner`) twice with the statement's own parameters -- once over
/// the merged hot+cold view, once with `table_oid` forced to plain heap scans
/// while every other managed table is still read hot+cold -- and returns the
/// difference: target rows the join matches that only cold storage holds.
#[cfg(feature = "pg")]
pub(crate) fn count_join_cold_only_matches(
    table_oid: pgrx::pg_sys::Oid,
    sql: &str,
    params: &[crate::hooks::dml_planner::ProbeParam],
) -> Result<i64, String> {
    let merged = crate::txn_writes::with_check_suppressed(|| run_count_with_params(sql, params))?;
    let hot = {
        let _hot_only = crate::merge_scan::pg::HotOnlyRelation::new(table_oid);
        crate::txn_writes::with_check_suppressed(|| run_count_with_params(sql, params))?
    };
    Ok(merged - hot)
}

#[cfg(feature = "pg")]
fn run_count_with_params(sql: &str, params: &[crate::hooks::dml_planner::ProbeParam]) -> Result<i64, String> {
    let wrapped = format!("SELECT count(*) FROM (SELECT DISTINCT * FROM ({sql}) AS koldstore_probe_rows) AS koldstore_probe");
    Ok(spi_first_value_text(&wrapped, params)?.and_then(|text| text.parse().ok()).unwrap_or(0))
}

/// Runs a read-only `sql` with the statement's own parameters and returns the first column of
/// its single row rendered as text (`None` for NULL).
#[cfg(feature = "pg")]
fn spi_first_value_text(sql: &str, params: &[crate::hooks::dml_planner::ProbeParam]) -> Result<Option<String>, String> {
    use std::ffi::{c_char, CStr, CString};

    use pgrx::pg_sys;

    let c_sql = CString::new(sql).map_err(|error| error.to_string())?;
    let mut types: Vec<pg_sys::Oid> = params.iter().map(|param| param.type_oid).collect();
    let mut values: Vec<pg_sys::Datum> = params.iter().map(|param| param.value).collect();
    let nulls: Vec<c_char> = params.iter().map(|param| if param.is_null { b'n' } else { b' ' } as c_char).collect();
    let count = i32::try_from(params.len()).map_err(|error| error.to_string())?;
    pgrx::Spi::connect(|_client| {
        // SAFETY: SPI is connected for the closure; the arrays outlive the call and
        // hold `count` entries each; the result tuple table is read before SPI
        // finishes.
        unsafe {
            let code = pg_sys::SPI_execute_with_args(
                c_sql.as_ptr(),
                count,
                types.as_mut_ptr(),
                values.as_mut_ptr(),
                nulls.as_ptr(),
                true,
                0,
            );
            if code != pg_sys::SPI_OK_SELECT as i32 || pg_sys::SPI_processed != 1 || pg_sys::SPI_tuptable.is_null() {
                return Err(format!("cold-match probe failed (SPI code {code})"));
            }
            let tuptable = &*pg_sys::SPI_tuptable;
            let text = pg_sys::SPI_getvalue(*tuptable.vals, tuptable.tupdesc, 1);
            if text.is_null() {
                return Ok(None);
            }
            Ok(Some(CStr::from_ptr(text).to_string_lossy().into_owned()))
        }
    })
}

/// Maps every live column's `attnum` to its name, for
/// `hooks::pk_predicate::extract_pk_equality`'s `Var.varattno` lookups.
#[cfg(feature = "pg")]
pub(crate) fn column_attnum_map(
    table_oid: pgrx::pg_sys::Oid,
) -> Result<std::collections::HashMap<i16, String>, String> {
    let sql = "SELECT attnum, attname::text FROM pg_catalog.pg_attribute \
               WHERE attrelid = $1 AND attnum > 0 AND NOT attisdropped";
    let args = [DatumWithOid::from(table_oid)];
    let mut map = std::collections::HashMap::new();
    pgrx::Spi::connect(|client| -> Result<(), String> {
        let mut cursor = client
            .select(sql, None, &args)
            .map_err(|error| error.to_string())?;
        while let Some(row) = cursor.next() {
            let attnum: i16 = row
                .get(1)
                .map_err(|error| error.to_string())?
                .ok_or("attnum column was unexpectedly NULL")?;
            let attname: String = row
                .get(2)
                .map_err(|error| error.to_string())?
                .ok_or("attname column was unexpectedly NULL")?;
            map.insert(attnum, attname);
        }
        Ok(())
    })?;
    Ok(map)
}

/// Backing function for the per-table `BEFORE INSERT` guard trigger (see
/// [`plan_insert_guard`]). Raises a SQL error when `row_json`'s primary key
/// already exists anywhere for `table_oid`; otherwise a harmless no-op.
///
/// Not itself `SECURITY DEFINER`-sensitive: purely a read-only existence
/// check, no different in sensitivity from an ordinary `SELECT` against the
/// table the caller must already have INSERT privilege on to reach this
/// trigger at all.
#[cfg(feature = "pg")]
#[pgrx::pg_extern(name = "_cold_insert_guard_check", schema = "koldstore")]
pub fn cold_insert_guard_check_pg(table_oid: pgrx::pg_sys::Oid, row: pgrx::JsonB, table_name: &str) {
    // Every INSERT path fires this row trigger, COPY included (which never
    // reaches ExecutorEnd), so record the write for the same-transaction
    // cold-read check (upstream #121) before anything can return early.
    let written_earlier = crate::txn_writes::was_written(table_oid);
    crate::txn_writes::record_managed_write(table_oid);
    if suspended() {
        return;
    }
    let mut exists = cold_pk_exists(table_oid, &row.0)
        .unwrap_or_else(|error| pgrx::error!("cold-DML insert guard failed: {error}"));
    // A delete another session committed moments ago is not masked from cold reads until the background
    // applier has put its tombstone into the mirror, so re-inserting the key straight after deleting it
    // was refused for those few milliseconds. When the key still looks present, apply committed WAL to the
    // mirror (the fence hydrate-on-write uses) and look again through a fresh snapshot. It only runs on this
    // path -- a key that looks present, which ends in a refusal and an aborted transaction unless the fence
    // shows the key gone -- and is pointless when this transaction already wrote the table (its own delete
    // is not committed yet).
    if exists && !written_earlier && crate::guc::insert_guard_fence() && crate::guc::hydrate_fence_mirror() {
        exists = super::key_lock::with_current_view(|| cold_pk_exists(table_oid, &row.0))
            .unwrap_or_else(|error| pgrx::error!("cold-DML insert guard failed: {error}"));
    }
    if exists
        && crate::hooks::upsert_hydrate::hydrate_conflicting(table_oid, &row.0)
            .unwrap_or_else(|error| pgrx::error!("cold-DML upsert hydration failed: {error}"))
    {
        // INSERT ... ON CONFLICT on the primary key: the row is hot now, native conflict handling takes over.
        return;
    }
    if !exists {
        // Re-inserting a deleted key: remember it so the leader keeps masking the old cold row for
        // followers that never see this hot row. Best effort; the INSERT itself must not fail on it.
        if let Err(error) = crate::sql::flush::peer_prune::record_reinsert(table_oid, &row.0) {
            pgrx::warning!("koldstore: could not record a re-inserted key for followers: {error}");
        }
    }
    if exists {
        // unique_violation, like the duplicate-key error PostgreSQL raises for a hot key, so callers
        // that handle duplicates (`EXCEPTION WHEN unique_violation`, drivers mapping 23505) work the
        // same whether the existing row is hot or cold.
        pgrx::ereport!(
            ERROR,
            pgrx::PgSqlErrorCode::ERRCODE_UNIQUE_VIOLATION,
            format!(
                "koldstore: refusing INSERT on managed table {table_name} -- this primary key already \
                 exists (hot or cold); use koldstore.update_row() to change it, or koldstore.hydrate_pk() \
                 to materialize it before an ON CONFLICT upsert (upstream issue #122)"
            )
        );
    }
}

/// Builds a `<= 63`-byte identifier from `prefix`+`suffix`. A combination that
/// does not fit keeps the start of `prefix` plus a hash of the whole prefix, so
/// two long names that share their first characters never collapse onto the
/// same helper object.
pub(super) fn bounded_identifier(prefix: &str, suffix: &str) -> String {
    const MAX_LEN: usize = 63;
    let combined = format!("{prefix}{suffix}");
    if combined.len() <= MAX_LEN {
        return combined;
    }
    let hash = format!("_{:016x}", koldstore_common::stable_name_hash(prefix));
    let keep = MAX_LEN.saturating_sub(suffix.len() + hash.len());
    format!("{}{hash}{suffix}", koldstore_common::floor_str(prefix, keep))
}

/// The pre-hash derivation (plain truncation of `prefix`), kept only to find
/// and remove objects an older release created.
fn truncated_identifier(prefix: &str, suffix: &str) -> String {
    const MAX_LEN: usize = 63;
    let combined = format!("{prefix}{suffix}");
    if combined.len() <= MAX_LEN {
        return combined;
    }
    let keep = MAX_LEN.saturating_sub(suffix.len());
    format!("{}{suffix}", koldstore_common::floor_str(prefix, keep))
}

/// The guard function/trigger names for one managed table.
#[cfg(feature = "pg")]
pub(crate) struct InsertGuardNames {
    pub function: koldstore_common::QualifiedTableName,
    pub trigger: String,
    /// Names an older release derived by plain truncation when the table name
    /// is long (`None` when they are the same as the current ones). Teardown and
    /// re-creation still remove them.
    pub legacy: Option<(koldstore_common::QualifiedTableName, String)>,
}

#[cfg(feature = "pg")]
pub(crate) fn insert_guard_names(source: &koldstore_common::QualifiedTableName) -> InsertGuardNames {
    let base = koldstore_common::derived_base_name(source.schema.as_deref(), &source.name);
    let named = |name: String| koldstore_common::QualifiedTableName {
        schema: Some("koldstore".to_string()),
        name,
    };
    let function = named(bounded_identifier(&base, "__cold_ins_guard"));
    let trigger = bounded_identifier(&base, "__cold_ins_guard_trg");
    let legacy_function = named(truncated_identifier(&base, "__cold_ins_guard"));
    let legacy_trigger = truncated_identifier(&base, "__cold_ins_guard_trg");
    let legacy = (legacy_function != function || legacy_trigger != trigger).then_some((legacy_function, legacy_trigger));
    InsertGuardNames { function, trigger, legacy }
}

/// Plans (as raw SQL text, executed the same way the mirror PK-mutation
/// guard's statements already are -- see `sql/migrate/manage.rs`) the
/// `BEFORE INSERT FOR EACH ROW` guard trigger for one managed table.
///
/// The trigger body is deliberately plain PL/pgSQL calling
/// [`cold_insert_guard_check_pg`] rather than a Rust `#[pg_trigger]`: this
/// reuses `to_jsonb(NEW)`'s already-correct, generic typed-row-to-jsonb
/// conversion instead of hand-walking `NEW`'s columns from Rust, mirroring
/// how `koldstore-wal-mirror`'s own PK-mutation guard trigger
/// (`plan_mirror_pk_guard`) is written.
#[cfg(feature = "pg")]
#[must_use]
pub(crate) fn plan_insert_guard(source: &koldstore_common::QualifiedTableName) -> Vec<String> {
    plan_insert_guard_with_scope(source, scope_column_of(source).as_deref())
}

/// The active scope column of an already-registered managed table, if it has one.
#[cfg(feature = "pg")]
fn scope_column_of(source: &koldstore_common::QualifiedTableName) -> Option<String> {
    pgrx::Spi::get_one::<String>(&format!(
        "SELECT scope_column::text FROM koldstore.schemas \
         WHERE table_oid = {}::regclass::oid AND active",
        quote_sql_literal(&source.quoted())
    ))
    .ok()
    .flatten()
}

/// [`plan_insert_guard`] for a table whose scope column is already known (`manage_table` plans
/// the guard before the catalog row exists). A scoped table also refuses any `UPDATE` that
/// changes the scope column: a key has exactly one scope, so its cold segments, delete markers
/// and scope-pruned reads all assume the value never moves.
#[cfg(feature = "pg")]
#[must_use]
pub(crate) fn plan_insert_guard_with_scope(
    source: &koldstore_common::QualifiedTableName,
    scope_column: Option<&str>,
) -> Vec<String> {
    let names = insert_guard_names(source);
    let function_name = names.function.quoted();
    let trigger_name = koldstore_common::sql::ident::quote_ident(&names.trigger);
    let source_quoted = source.quoted();
    let table_display = source.quoted();

    // Non-primary-key UNIQUE constraints are enforced globally (hot + cold) by the same trigger,
    // which then also fires on UPDATE. The constraint list is baked into the function body, so
    // the plan is regenerated whenever constraints change (see `refresh_unique_guard`).
    let specs = unique_specs_for(source);
    let insert_check = format!(
        "PERFORM koldstore._cold_insert_guard_check(TG_RELID, to_jsonb(NEW), {});",
        quote_sql_literal(&table_display)
    );
    let on_update = !specs.is_empty() || scope_column.is_some();
    let (body, events) = if !on_update {
        (format!("    {insert_check}"), "INSERT")
    } else {
        let mut body = format!("    IF TG_OP = 'INSERT' THEN\n        {insert_check}\n    END IF;");
        if let Some(column) = scope_column {
            let quoted = koldstore_common::sql::ident::quote_ident(column);
            body.push_str(&format!(
                "\n    IF TG_OP = 'UPDATE' AND NEW.{quoted} IS DISTINCT FROM OLD.{quoted} THEN\n        \
                 RAISE EXCEPTION 'koldstore: the scope column {} of % cannot be changed once the row exists', {}\n            \
                 USING ERRCODE = 'feature_not_supported';\n    END IF;",
                column.replace('\'', "''").replace('%', "%%"),
                quote_sql_literal(&table_display),
            ));
        }
        if !specs.is_empty() {
            // NEW / OLD carry each json / jsonb column's exact text too, so a JSON null literal is
            // not taken for SQL NULL (which never conflicts).
            let (new_row, old_row) = table_oid_of(source)
                .and_then(|oid| {
                    Some((
                        super::record_json_sql(oid, "NEW").ok()?,
                        super::record_json_sql(oid, "OLD").ok()?,
                    ))
                })
                .unwrap_or_else(|| ("to_jsonb(NEW)".to_string(), "to_jsonb(OLD)".to_string()));
            body.push_str(&format!(
                "\n    PERFORM koldstore._cold_unique_guard_check(TG_RELID, {new_row}, \
                 CASE WHEN TG_OP = 'UPDATE' THEN {old_row} END, {specs}::jsonb, {table});",
                table = quote_sql_literal(&table_display),
                specs = quote_sql_literal(&serde_json::to_string(&specs).unwrap_or_else(|_| "[]".to_string())),
            ));
        }
        (body, "INSERT OR UPDATE")
    };
    let function_sql = format!(
        r#"
CREATE OR REPLACE FUNCTION {function_name}()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, koldstore
AS $$
BEGIN
{body}
    RETURN NEW;
END;
$$
"#
    );
    let trigger_sql = format!(
        "CREATE TRIGGER {trigger_name} BEFORE {events} ON {source_quoted} \
         FOR EACH ROW EXECUTE FUNCTION {function_name}()"
    );
    let mut statements = legacy_teardown_sql(&names, &source_quoted);
    statements.push(drop_trigger_if_present_sql(&names.trigger, &source_quoted));
    statements.push(format!("DROP FUNCTION IF EXISTS {function_name}()"));
    statements.push(function_sql);
    statements.push(trigger_sql);
    statements.extend(super::fk_guard::plan_fk_parent_guards(source, true));
    statements.extend(super::inbound_fk::plan_fk_child_guards(source, true));
    statements
}

/// The non-PK unique constraints of `source` the guard enforces (empty when it cannot be resolved).
#[cfg(feature = "pg")]
fn table_oid_of(source: &koldstore_common::QualifiedTableName) -> Option<pgrx::pg_sys::Oid> {
    pgrx::Spi::get_one::<pgrx::pg_sys::Oid>(&format!("SELECT {}::regclass::oid", quote_sql_literal(&source.quoted())))
        .ok()
        .flatten()
}

#[cfg(feature = "pg")]
fn unique_specs_for(source: &koldstore_common::QualifiedTableName) -> Vec<super::unique_guard::UniqueSpec> {
    let Some(oid) = table_oid_of(source) else {
        return Vec::new();
    };
    super::unique_guard::unique_specs(oid)
        .unwrap_or_else(|error| pgrx::error!("koldstore: could not read unique constraints of {}: {error}", source.quoted()))
}

/// Re-plans one managed table's guard after DDL changed its unique constraints. A failure
/// is a warning: the user's DDL already succeeded.
#[cfg(feature = "pg")]
pub(crate) fn refresh_insert_guard(table_oid: pgrx::pg_sys::Oid) {
    // Reads koldstore.schemas and replaces a function in the koldstore schema, neither of which an
    // ordinary table owner may do, yet the DDL hook calls this after their ALTER TABLE.
    let result = crate::catalog::owner::with_extension_owner(|| {
        super::qualified_relation(table_oid).and_then(|source| {
            plan_insert_guard(&source)
                .iter()
                .try_for_each(|statement| pgrx::Spi::run(statement).map_err(|error| error.to_string()))
        })
    })
    .and_then(|result| result);
    if let Err(error) = result {
        pgrx::warning!("koldstore: could not refresh the unique-constraint guard: {error}");
    }
}

/// Active managed tables that `child_oid` references through a foreign key.
pub(crate) fn referenced_managed_parents(child_oid: pgrx::pg_sys::Oid) -> Vec<pgrx::pg_sys::Oid> {
    let sql = "SELECT DISTINCT c.confrelid FROM pg_catalog.pg_constraint c \
               WHERE c.conrelid = $1 AND c.contype = 'f' \
                 AND EXISTS (SELECT 1 FROM koldstore.schemas ks WHERE ks.table_oid = c.confrelid AND ks.active)";
    let args = [pgrx::datum::DatumWithOid::from(child_oid)];
    // Runs inside the DDL hook for any role, and koldstore.schemas is not readable by ordinary
    // roles: without the owner switch every CREATE/ALTER TABLE by one failed.
    crate::catalog::owner::with_extension_owner(|| {
        pgrx::Spi::connect(|client| {
            client
                .select(sql, None, &args)?
                .map(|row| Ok(row.get::<pgrx::pg_sys::Oid>(1)?.unwrap_or(pgrx::pg_sys::InvalidOid)))
                .collect::<Result<Vec<_>, pgrx::spi::Error>>()
        })
        .unwrap_or_default()
    })
    .unwrap_or_default()
}

/// Re-plans the write guard of every table in `parents` that is still managed, so a foreign key
/// added to, dropped from, or lost with an unmanaged child is reflected on the parent.
pub(crate) fn refresh_guards_of(parents: impl IntoIterator<Item = pgrx::pg_sys::Oid>) {
    let mut seen = std::collections::HashSet::new();
    for parent in parents {
        if seen.insert(parent.to_u32()) && crate::catalog::cache::is_managed_relation(parent) {
            refresh_insert_guard(parent);
        }
    }
}

/// Installs (or refreshes) the insert guard on every active managed table.
///
/// Tables managed by a release older than the cold-DML guard have no trigger;
/// the `ALTER EXTENSION ... UPDATE` scripts call this once so they get it
/// too. Idempotent: `plan_insert_guard` drops before it creates. Runs with the
/// caller's privileges, so it needs the same rights as `manage_table` (table
/// owner, CREATE on `koldstore`); an update script runs as a superuser.
///
/// Returns the number of tables processed.
#[cfg(feature = "pg")]
#[pgrx::pg_extern(name = "internal_attach_insert_guards", schema = "koldstore")]
fn internal_attach_insert_guards() -> i64 {
    // Schema and relation names come straight from pg_class rather than through
    // `QualifiedTableName::parse`, which rejects some legal quoted identifiers.
    let relations: Vec<(String, String)> = pgrx::Spi::connect(|client| {
        client
            .select(
                "SELECT n.nspname::text, c.relname::text FROM koldstore.schemas s \
                 JOIN pg_catalog.pg_class c ON c.oid = s.table_oid \
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                 WHERE s.active ORDER BY s.table_oid",
                None,
                &[],
            )?
            .map(|row| Ok((row.get::<String>(1)?, row.get::<String>(2)?)))
            .collect::<Result<Vec<_>, pgrx::spi::Error>>()
    })
    .unwrap_or_else(|error| pgrx::error!("attach insert guards failed: {error}"))
    .into_iter()
    .filter_map(|(schema, name)| Some((schema?, name?)))
    .collect();
    for (schema, name) in &relations {
        let source = koldstore_common::QualifiedTableName {
            schema: Some(schema.clone()),
            name: name.clone(),
        };
        for statement in plan_insert_guard(&source) {
            pgrx::Spi::run(&statement).unwrap_or_else(|error| {
                pgrx::error!("attach insert guards failed for {}: {error}", source.quoted());
            });
        }
    }
    i64::try_from(relations.len()).unwrap_or(i64::MAX)
}

/// Idempotently tears down the insert guard trigger/function for one
/// managed table (mirrors `plan_mirror_source_teardown`'s style).
#[cfg(feature = "pg")]
#[must_use]
pub(crate) fn plan_insert_guard_teardown(source: &koldstore_common::QualifiedTableName) -> Vec<String> {
    let names = insert_guard_names(source);
    let source_quoted = source.quoted();
    let mut statements = legacy_teardown_sql(&names, &source_quoted);
    statements.push(drop_trigger_if_present_sql(&names.trigger, &source_quoted));
    statements.push(format!("DROP FUNCTION IF EXISTS {}()", names.function.quoted()));
    statements.extend(super::fk_guard::plan_fk_parent_guards(source, false));
    statements.extend(super::inbound_fk::plan_fk_child_guards(source, false));
    statements
}

/// Statements removing the guard objects an older release named by plain
/// truncation (see [`InsertGuardNames::legacy`]); empty for short names.
fn legacy_teardown_sql(names: &InsertGuardNames, source_quoted: &str) -> Vec<String> {
    names.legacy.as_ref().map_or_else(Vec::new, |(function, trigger)| {
        // Two long names could have been truncated onto the same function; leave it
        // alone while another table's trigger still uses it.
        vec![
            drop_trigger_if_present_sql(trigger, source_quoted),
            format!(
                "DO $koldstore_drop_legacy$ BEGIN DROP FUNCTION IF EXISTS {}(); \
                 EXCEPTION WHEN dependent_objects_still_exist THEN NULL; END $koldstore_drop_legacy$",
                function.quoted()
            ),
        ]
    })
}

fn drop_trigger_if_present_sql(trigger_name: &str, source_table: &str) -> String {
    let quoted_trigger = koldstore_common::sql::ident::quote_ident(trigger_name);
    format!(
        r#"DO $koldstore_drop_trigger$
BEGIN
  BEGIN
    EXECUTE 'DROP TRIGGER {quoted_trigger} ON {source_table}';
  EXCEPTION WHEN undefined_object THEN
    NULL;
  END;
END
$koldstore_drop_trigger$;"#
    )
}

/// Single-quotes and escapes a value for embedding as a SQL string literal
/// inside generated DDL text (not a bind parameter -- this is building the
/// trigger function's *source code*, evaluated once at `CREATE FUNCTION`
/// time, not per-row).
pub(super) fn quote_sql_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// [`quote_sql_literal`] for callers outside this module.
pub(crate) fn quote_sql_literal_pub(value: &str) -> String {
    quote_sql_literal(value)
}
