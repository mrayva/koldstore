//! Planner hook that prepares the cold-match probe for `UPDATE`/`DELETE`
//! statements a plain plan-qual deparse cannot reproduce: joins (`FROM`,
//! `USING`) and sub-queries (`IN (SELECT ...)`, `EXISTS`, ...), upstream #122.
//! `MERGE` always needs this probe (it is inherently a join of target and
//! source; there is no single-table shape for it to fall back to).
//!
//! A plain UPDATE/DELETE only sees the hot heap, so a cold-only row that the
//! statement's join would have matched is silently skipped. Detecting that needs
//! the statement's own conditions, which only the parse tree still has intact,
//! so this hook -- before planning consumes the tree -- turns the statement into
//! the equivalent `SELECT <target primary key> ...` over the same
//! `FROM`/`WHERE`, deparses it to SQL, and carries the text on the plan (a
//! marker constant in the `ModifyTable` node's `qual` list, which the executor
//! never evaluates) so it survives plan caching and reaches `ExecutorEnd`, where
//! `hooks::executor` counts the cold-only rows it matches.
//!
//! `MERGE`'s own parse tree is a special case worth spelling out, confirmed against
//! the PostgreSQL 18 source (`parse_merge.c`/`prepjointree.c`): `Query.mergeJoinCondition`
//! holds the `ON` clause as a *separate* field, not folded into `Query.jointree`'s quals
//! (which stay `NULL`), and `Query.jointree.fromlist` at this point holds only the
//! *source* relation -- the target is deliberately left out of the join at parse time
//! ("the join will be constructed fully by `transform_MERGE_to_join`", per that file's own
//! comment), and that transform runs later, inside `standard_planner` itself, which this
//! hook calls *after* building the probe. So the probe must add the target relation to a
//! cloned `jointree.fromlist` itself and use `mergeJoinCondition` as the new `WHERE`,
//! rather than just reusing the existing jointree the way the `UPDATE`/`DELETE` probe does.
//! A plain comma-join (`FROM target, source WHERE <mergeJoinCondition>`) is sufficient for
//! the probe's purpose -- finding target rows an action could touch -- even though the real
//! executed `MERGE` may need PostgreSQL's own more elaborate outer join to additionally
//! process `WHEN NOT MATCHED` cases, which the probe does not care about: hydrating a target
//! row the `ON` condition matches is correct regardless of which `WHEN` clause (if any) ends
//! up acting on it, and an insert-only `MERGE` (no `WHEN MATCHED`/`NOT MATCHED BY SOURCE`
//! action that changes an existing row) gets no probe at all, since it never touches one.
//!
//! Anything that cannot be re-run faithfully (a data-modifying or recursive CTE, a
//! volatile function outside the `WHERE` clause's top-level `AND` list, `CURRENT OF`, no
//! primary key) simply gets no probe: never a false rejection. A plain CTE rides along
//! (the deparsed `SELECT` keeps its `WITH`). An `AND`ed condition with a volatile function
//! is left out of the probe, which then selects a superset of the rows the statement can
//! reach -- harmless, since the probe only finds candidates to hydrate or to refuse on --
//! unless nothing else is left (see `without_volatile_conjuncts`).

use std::ffi::{c_int, CStr, CString};

use pgrx::{pg_sys, PgBox};

/// First bytes of the marker constant carrying the probe SQL.
pub(crate) const PROBE_MARKER: &str = "/*koldstore:cold-match*/";

static mut PREVIOUS_PLANNER_HOOK: pg_sys::planner_hook_type = None;

pub(crate) fn register() {
    // SAFETY: called once from `_PG_init` while single-threaded.
    unsafe {
        PREVIOUS_PLANNER_HOOK = pg_sys::planner_hook;
        pg_sys::planner_hook = Some(planner);
    }
}

/// PostgreSQL 19 passes the planner an `ExplainState` (null outside `EXPLAIN`); earlier
/// versions pass nothing in its place.
#[cfg(feature = "pg19")]
type PlannerExtra = *mut pg_sys::ExplainState;
#[cfg(not(feature = "pg19"))]
type PlannerExtra = ();

/// Hands planning on to the previous hook or the standard planner. `unguarded` picks the
/// `standard_planner` declared without pgrx's thread check, for calls from a helper thread.
unsafe fn plan_next(
    unguarded: bool,
    parse: *mut pg_sys::Query,
    query_string: *const std::ffi::c_char,
    cursor_options: c_int,
    bound_params: pg_sys::ParamListInfo,
    extra: PlannerExtra,
) -> *mut pg_sys::PlannedStmt {
    unsafe {
        #[cfg(feature = "pg19")]
        return match PREVIOUS_PLANNER_HOOK {
            Some(previous) => previous(parse, query_string, cursor_options, bound_params, extra),
            None if unguarded => crate::thread_guard::standard::standard_planner(
                parse,
                query_string,
                cursor_options,
                bound_params,
                extra,
            ),
            None => pg_sys::standard_planner(parse, query_string, cursor_options, bound_params, extra),
        };
        #[cfg(not(feature = "pg19"))]
        {
            let () = extra;
            match PREVIOUS_PLANNER_HOOK {
                Some(previous) => previous(parse, query_string, cursor_options, bound_params),
                None if unguarded => {
                    crate::thread_guard::standard::standard_planner(parse, query_string, cursor_options, bound_params)
                }
                None => pg_sys::standard_planner(parse, query_string, cursor_options, bound_params),
            }
        }
    }
}

// `#[pg_guard]` forwards every parameter as written, ignoring `#[cfg]` on one, so each version
// has its own entry point.
#[cfg(not(feature = "pg19"))]
#[pgrx::pg_guard]
unsafe extern "C-unwind" fn planner(
    parse: *mut pg_sys::Query,
    query_string: *const std::ffi::c_char,
    cursor_options: c_int,
    bound_params: pg_sys::ParamListInfo,
) -> *mut pg_sys::PlannedStmt {
    unsafe { plan(parse, query_string, cursor_options, bound_params, ()) }
}

#[cfg(feature = "pg19")]
#[pgrx::pg_guard]
unsafe extern "C-unwind" fn planner(
    parse: *mut pg_sys::Query,
    query_string: *const std::ffi::c_char,
    cursor_options: c_int,
    bound_params: pg_sys::ParamListInfo,
    explain_state: *mut pg_sys::ExplainState,
) -> *mut pg_sys::PlannedStmt {
    unsafe { plan(parse, query_string, cursor_options, bound_params, explain_state) }
}

unsafe fn plan(
    parse: *mut pg_sys::Query,
    query_string: *const std::ffi::c_char,
    cursor_options: c_int,
    bound_params: pg_sys::ParamListInfo,
    extra: PlannerExtra,
) -> *mut pg_sys::PlannedStmt {
    unsafe {
        if crate::thread_guard::is_foreign() {
            return plan_next(true, parse, query_string, cursor_options, bound_params, extra);
        }
        crate::thread_guard::apply_deferred_invalidations();
        // Must run before planning: the planner rewrites the tree in place.
        let probe = if crate::guc::guard_scan_writes() || crate::guc::hydrate_on_write() {
            build_probe_sql(parse)
        } else {
            None
        };
        let lock_probes = if crate::guc::hydrate_on_write() { build_lock_probes(parse) } else { Vec::new() };
        // After the probes, which deparse the statement as written: managed tables a data-modifying
        // statement only reads become sub-queries planned through the merge scan, so their cold
        // rows are read too (`merge_scan::pg::write_sources`).
        crate::merge_scan::pg::wrap_cold_read_sources(parse);
        let planned = plan_next(false, parse, query_string, cursor_options, bound_params, extra);
        if let Some(sql) = probe {
            attach_probe(planned, &sql);
        }
        if !lock_probes.is_empty() {
            attach_lock_probes(planned, &lock_probes);
        }
        planned
    }
}

/// The probe SQL for `parse`, when it is a join/sub-query `UPDATE`/`DELETE`, or any
/// row-changing `MERGE`, on a managed table -- or on a partitioned/inheritance parent, whose
/// managed leaves share the parent's probe (see `probe_pk_attnums`) -- whose statement can be
/// re-run as a `SELECT`.
unsafe fn build_probe_sql(parse: *mut pg_sys::Query) -> Option<String> {
    unsafe {
        if parse.is_null() || !crate::catalog::cache::managed_catalog_ready() {
            return None;
        }
        match (*parse).commandType {
            pg_sys::CmdType::CMD_UPDATE | pg_sys::CmdType::CMD_DELETE => build_update_delete_probe_sql(parse),
            pg_sys::CmdType::CMD_MERGE => build_merge_probe_sql(parse),
            _ => None,
        }
    }
}

/// The primary-key attnums the probe selects for the DML target `table_oid`.
///
/// A managed table's own. A partitioned/inheritance parent can never be managed itself (ADR-008)
/// but its managed leaves can, and a probe built against the *parent* serves every one of them:
/// the write guard's recount runs it once with a leaf read through the merged view and once with
/// that leaf forced hot-only, and the difference isolates the leaf's cold-only matches; hydration
/// matches probe rows to a leaf's rows by primary-key column name. The parent's primary key is the
/// leaf's (a partition's index must match the parent's), so the same columns select the same rows.
unsafe fn probe_pk_attnums(table_oid: pg_sys::Oid) -> Option<Vec<i16>> {
    unsafe {
        let managed = crate::merge_scan::pg::with_hook_disabled(|| {
            (crate::catalog::cache::is_managed_relation(table_oid))
                .then(|| crate::catalog::cache::managed_table_snapshot(table_oid).ok().flatten())
                .flatten()
        });
        let attnums: Vec<i16> = match managed {
            Some(snapshot) => snapshot.primary_key_columns.iter().map(|column| column.column_id.get()).collect(),
            None => hierarchy_parent_primary_key_attnums(table_oid)?,
        };
        (!attnums.is_empty()).then_some(attnums)
    }
}

/// The primary-key attnums of a partitioned table or an inheritance parent, `None` for anything
/// else (an ordinary unmanaged table has nothing for the guard or hydration to look at).
unsafe fn hierarchy_parent_primary_key_attnums(table_oid: pg_sys::Oid) -> Option<Vec<i16>> {
    unsafe {
        let relation = pgrx::PgRelation::with_lock(table_oid, pg_sys::AccessShareLock as pg_sys::LOCKMODE);
        let class = (*relation.as_ptr()).rd_rel;
        if class.is_null() {
            return None;
        }
        let partitioned = (*class).relkind == pg_sys::RELKIND_PARTITIONED_TABLE as std::ffi::c_char;
        if !partitioned && !(*class).relhassubclass {
            return None;
        }
        let bitmap = pg_sys::RelationGetIndexAttrBitmap(
            relation.as_ptr(),
            pg_sys::IndexAttrBitmapKind::INDEX_ATTR_BITMAP_PRIMARY_KEY,
        );
        let mut attnums = Vec::new();
        let mut member = -1;
        loop {
            member = pg_sys::bms_next_member(bitmap, member);
            if member < 0 {
                break;
            }
            attnums.push(i16::try_from(member + pg_sys::FirstLowInvalidHeapAttributeNumber).ok()?);
        }
        pg_sys::bms_free(bitmap);
        Some(attnums)
    }
}

/// The `SELECT <primary key>` target list over range-table entry `varno` of `table_oid`.
unsafe fn pk_target_list(table_oid: pg_sys::Oid, varno: i32, pk_attnums: &[i16]) -> Option<*mut pg_sys::List> {
    unsafe {
        let mut target_list: *mut pg_sys::List = std::ptr::null_mut();
        for (index, attnum) in pk_attnums.iter().enumerate() {
            let mut type_oid = pg_sys::InvalidOid;
            let mut typmod: i32 = -1;
            let mut collation = pg_sys::InvalidOid;
            pg_sys::get_atttypetypmodcoll(table_oid, *attnum, &mut type_oid, &mut typmod, &mut collation);
            if type_oid == pg_sys::InvalidOid {
                return None;
            }
            let var = pg_sys::makeVar(varno, *attnum, type_oid, typmod, collation, 0);
            let resno = i16::try_from(index + 1).ok()?;
            target_list = pg_sys::lappend(
                target_list,
                pg_sys::makeTargetEntry(var.cast(), resno, std::ptr::null_mut(), false).cast(),
            );
        }
        Some(target_list)
    }
}

unsafe fn list_length(list: *mut pg_sys::List) -> i32 {
    if list.is_null() { 0 } else { unsafe { (*list).length } }
}

/// The key `Var`s of a primary-key target list (`pk_target_list`), copied.
unsafe fn literals_target_vars(target_list: *mut pg_sys::List) -> Vec<*mut pg_sys::Node> {
    unsafe {
        crate::merge_scan::pg::literals::list_node_pointers(target_list)
            .into_iter()
            .map(|entry| pg_sys::copyObjectImpl((*entry.cast::<pg_sys::TargetEntry>()).expr.cast()).cast())
            .collect()
    }
}

/// One probe per managed table a multi-table / sub-query `SELECT ... FOR UPDATE/SHARE` locks:
/// `(range-table index, SELECT <that table's primary key> over the statement's FROM/WHERE)`.
/// The executor hydrates the cold-only rows these select before the locking scan (upstream #125).
/// Single-table statements need none (the plan's own `WHERE` is deparsed instead).
unsafe fn build_lock_probes(parse: *mut pg_sys::Query) -> Vec<(i32, String)> {
    unsafe {
        let mut probes = Vec::new();
        if parse.is_null()
            || (*parse).commandType != pg_sys::CmdType::CMD_SELECT
            || (*parse).rowMarks.is_null()
            || (*parse).jointree.is_null()
            || !crate::catalog::cache::managed_catalog_ready()
        {
            return probes;
        }
        let query = &*parse;
        let rtable = crate::merge_scan::pg::literals::list_node_pointers(query.rtable);
        // A LIMIT / OFFSET bounds how many rows the lock reaches (`Limit -> LockRows`), so the probe
        // keeps the ORDER BY and limit and hydrates only those rows. Not under NOWAIT / SKIP LOCKED
        // (a skipped row shifts the window), which keep the unbounded form.
        let bounded = (!query.limitCount.is_null() || !query.limitOffset.is_null())
            && query.distinctClause.is_null()
            && crate::merge_scan::pg::literals::list_node_pointers(query.rowMarks).iter().all(|clause| {
                (*clause.cast::<pg_sys::RowMarkClause>()).waitPolicy == pg_sys::LockWaitPolicy::LockWaitBlock
            });
        if (rtable.len() <= 1 && !query.hasSubLinks && !bounded && query.cteList.is_null())
            || query.hasModifyingCTE
            || query.hasRecursive
            || !query.setOperations.is_null()
            || !query.groupClause.is_null()
            || query.hasAggs
            || query.hasWindowFuncs
            || query.hasTargetSRFs
            || pg_sys::contain_volatile_functions(query.jointree.cast())
            || (!query.cteList.is_null() && pg_sys::contain_volatile_functions(query.cteList.cast()))
        {
            return probes;
        }
        for clause in crate::merge_scan::pg::literals::list_node_pointers(query.rowMarks) {
            let clause = clause.cast::<pg_sys::RowMarkClause>();
            let rti = (*clause).rti as i32;
            let Some(rte) = usize::try_from(rti).ok().and_then(|index| rtable.get(index.wrapping_sub(1))) else {
                continue;
            };
            let rte = rte.cast::<pg_sys::RangeTblEntry>();
            if rte.is_null() || (*rte).rtekind != pg_sys::RTEKind::RTE_RELATION {
                continue;
            }
            let table_oid = (*rte).relid;
            let Some(pk_attnums) = probe_pk_attnums(table_oid) else { continue };
            let Some(target_list) = pk_target_list(table_oid, rti, &pk_attnums) else { continue };
            let select = pg_sys::copyObjectImpl(parse.cast()).cast::<pg_sys::Query>();
            (*select).rowMarks = std::ptr::null_mut();
            (*select).hasForUpdate = false;
            (*select).distinctClause = std::ptr::null_mut();
            (*select).hasTargetSRFs = false;
            if bounded {
                // Keep the select list (the ORDER BY refers into it) and append the key columns.
                let mut list = (*select).targetList;
                let first = list_length(list) + 1;
                let keys = literals_target_vars(target_list);
                for (offset, var) in keys.iter().enumerate() {
                    let Ok(name) = std::ffi::CString::new(format!("koldstore_pk_{offset}")) else { continue };
                    list = pg_sys::lappend(
                        list,
                        pg_sys::makeTargetEntry(
                            var.cast(),
                            (first + offset as i32) as pg_sys::AttrNumber,
                            pg_sys::pstrdup(name.as_ptr()),
                            false,
                        )
                        .cast(),
                    );
                }
                (*select).targetList = list;
                // The statement's hot-only plan ranks rows among hot + hydrated ones only, so every
                // row ahead of the window must be hydrated too: bound by `LIMIT + OFFSET`, no offset.
                if !(*select).limitOffset.is_null() {
                    (*select).limitCount = if (*select).limitCount.is_null() {
                        std::ptr::null_mut()
                    } else {
                        // int8 + int8 (operator 684): both operands are already bigint after parse analysis.
                        pg_sys::make_opclause(
                            pg_sys::Oid::from(684u32),
                            pg_sys::INT8OID,
                            false,
                            (*select).limitCount.cast(),
                            (*select).limitOffset.cast(),
                            pg_sys::InvalidOid,
                            pg_sys::InvalidOid,
                        )
                        .cast()
                    };
                    (*select).limitOffset = std::ptr::null_mut();
                }
                let text = pg_sys::pg_get_querydef(select, false);
                if !text.is_null() {
                    let columns = (0..keys.len()).map(|i| format!("koldstore_lp.koldstore_pk_{i}")).collect::<Vec<_>>().join(", ");
                    let inner = CStr::from_ptr(text).to_string_lossy();
                    probes.push((rti, format!("SELECT {columns} FROM ({inner}) AS koldstore_lp")));
                }
                continue;
            }
            (*select).targetList = target_list;
            (*select).sortClause = std::ptr::null_mut();
            (*select).limitOffset = std::ptr::null_mut();
            (*select).limitCount = std::ptr::null_mut();
            let text = pg_sys::pg_get_querydef(select, false);
            if !text.is_null() {
                probes.push((rti, CStr::from_ptr(text).to_string_lossy().into_owned()));
            }
        }
        probes
    }
}

/// The probe SQL for a join/sub-query `UPDATE`/`DELETE` (see `build_probe_sql`).
unsafe fn build_update_delete_probe_sql(parse: *mut pg_sys::Query) -> Option<String> {
    unsafe {
        let query = &*parse;
        if query.resultRelation <= 0 || query.jointree.is_null() {
            return None;
        }
        // Only shapes the single-table deparse could not handle.
        let rtable_len = crate::merge_scan::pg::literals::list_node_pointers(query.rtable).len();
        let from_len = crate::merge_scan::pg::literals::list_node_pointers((*query.jointree).fromlist).len();
        if !query.hasSubLinks && from_len <= 1 && rtable_len <= 1 {
            return None;
        }
        if query.hasModifyingCTE
            || query.hasRecursive
            || (!query.cteList.is_null()
                && pg_sys::contain_volatile_functions(query.cteList.cast()))
            || query.hasAggs
            || query.hasWindowFuncs
            || query.hasTargetSRFs
            || !query.onConflict.is_null()
        {
            return None;
        }
        let rte_index = usize::try_from(query.resultRelation).ok()?;
        let rte = crate::merge_scan::pg::literals::list_node_pointers(query.rtable)
            .get(rte_index - 1)
            .copied()?
            .cast::<pg_sys::RangeTblEntry>();
        if rte.is_null() || (*rte).rtekind != pg_sys::RTEKind::RTE_RELATION {
            return None;
        }
        let table_oid = (*rte).relid;
        let pk_attnums = probe_pk_attnums(table_oid)?;
        // WHERE CURRENT OF cannot be re-evaluated.
        if query_mentions_current_of(query.jointree) {
            return None;
        }

        let select = pg_sys::copyObjectImpl(parse.cast()).cast::<pg_sys::Query>();
        // Nor can a volatile function: leave out the top-level conditions that call one (a
        // superset), and give up if any remains elsewhere (a join's ON clause, a FROM sub-query).
        let select_jointree = (*select).jointree;
        (*select_jointree).quals = without_volatile_conjuncts((*select_jointree).quals)?;
        if pg_sys::contain_volatile_functions(select_jointree.cast()) {
            return None;
        }
        let target_list = pk_target_list(table_oid, query.resultRelation, &pk_attnums)?;
        // The DML target's range-table entry is not "in the FROM clause" for a
        // DML statement; the deparser skips such entries, so mark it.
        let select_rte = crate::merge_scan::pg::literals::list_node_pointers((*select).rtable)
            .get(rte_index - 1)
            .copied()?
            .cast::<pg_sys::RangeTblEntry>();
        (*select_rte).inFromCl = true;
        (*select).commandType = pg_sys::CmdType::CMD_SELECT;
        (*select).resultRelation = 0;
        (*select).targetList = target_list;
        (*select).returningList = std::ptr::null_mut();
        (*select).mergeActionList = std::ptr::null_mut();
        (*select).withCheckOptions = std::ptr::null_mut();
        (*select).rowMarks = std::ptr::null_mut();
        (*select).canSetTag = true;
        (*select).hasTargetSRFs = false;

        let text = pg_sys::pg_get_querydef(select, false);
        if text.is_null() {
            return None;
        }
        let inner = CStr::from_ptr(text).to_string_lossy().into_owned();
        Some(inner)
    }
}

/// The probe SQL for a `MERGE` whose target is a managed table or a partitioned/inheritance parent (see
/// `build_probe_sql` and the module doc comment for why this needs its own construction,
/// distinct from the `UPDATE`/`DELETE` path above).
unsafe fn build_merge_probe_sql(parse: *mut pg_sys::Query) -> Option<String> {
    unsafe {
        let query = &*parse;
        if query.resultRelation <= 0 || query.jointree.is_null() || query.mergeJoinCondition.is_null() {
            return None;
        }
        if query.hasModifyingCTE
            || query.hasRecursive
            || (!query.cteList.is_null()
                && pg_sys::contain_volatile_functions(query.cteList.cast()))
        {
            return None;
        }
        // An insert-only MERGE (every action is WHEN NOT MATCHED THEN INSERT, or DO NOTHING)
        // never touches an existing target row, so there is nothing to hydrate -- and nothing
        // for this probe to usefully find either.
        let changes_rows = crate::merge_scan::pg::literals::list_node_pointers(query.mergeActionList)
            .into_iter()
            .any(|action| {
                let action = action.cast::<pg_sys::MergeAction>();
                !action.is_null()
                    && matches!((*action).commandType, pg_sys::CmdType::CMD_UPDATE | pg_sys::CmdType::CMD_DELETE)
            });
        if !changes_rows {
            return None;
        }
        let rte_index = usize::try_from(query.resultRelation).ok()?;
        let rte = crate::merge_scan::pg::literals::list_node_pointers(query.rtable)
            .get(rte_index - 1)
            .copied()?
            .cast::<pg_sys::RangeTblEntry>();
        if rte.is_null() || (*rte).rtekind != pg_sys::RTEKind::RTE_RELATION {
            return None;
        }
        let table_oid = (*rte).relid;
        let pk_attnums = probe_pk_attnums(table_oid)?;
        // Volatile functions cannot be re-evaluated; MERGE has no WHERE CURRENT OF to worry about.
        if pg_sys::contain_volatile_functions(query.mergeJoinCondition)
            || pg_sys::contain_volatile_functions(query.jointree.cast())
        {
            return None;
        }

        let select = pg_sys::copyObjectImpl(parse.cast()).cast::<pg_sys::Query>();
        let target_list = pk_target_list(table_oid, query.resultRelation, &pk_attnums)?;

        // The target relation is deliberately absent from `jointree.fromlist` at this point
        // (see the module doc comment); add it, and reuse the `ON` clause as the new `WHERE` --
        // a plain comma-join is enough for the probe's purpose.
        let select_jointree = (*select).jointree;
        let mut target_ref = PgBox::<pg_sys::RangeTblRef>::alloc_node(pg_sys::NodeTag::T_RangeTblRef);
        target_ref.rtindex = query.resultRelation;
        (*select_jointree).fromlist = pg_sys::lappend((*select_jointree).fromlist, target_ref.into_pg().cast());
        (*select_jointree).quals = (*select).mergeJoinCondition;

        // The target's range-table entry is not "in the FROM clause" for a MERGE either; mark
        // it the same way the UPDATE/DELETE path does.
        let select_rte = crate::merge_scan::pg::literals::list_node_pointers((*select).rtable)
            .get(rte_index - 1)
            .copied()?
            .cast::<pg_sys::RangeTblEntry>();
        (*select_rte).inFromCl = true;
        (*select).commandType = pg_sys::CmdType::CMD_SELECT;
        (*select).resultRelation = 0;
        (*select).mergeTargetRelation = 0;
        (*select).mergeJoinCondition = std::ptr::null_mut();
        (*select).mergeActionList = std::ptr::null_mut();
        (*select).targetList = target_list;
        (*select).returningList = std::ptr::null_mut();
        (*select).withCheckOptions = std::ptr::null_mut();
        (*select).rowMarks = std::ptr::null_mut();
        (*select).canSetTag = true;
        (*select).hasTargetSRFs = false;

        let text = pg_sys::pg_get_querydef(select, false);
        if text.is_null() {
            return None;
        }
        let inner = CStr::from_ptr(text).to_string_lossy().into_owned();
        Some(inner)
    }
}

/// `quals` (a parse-tree `WHERE` expression) without the top-level `AND`ed conditions that call a
/// volatile function. `None` when such a condition is all there is (or nothing else remains):
/// dropping it would make every row of the table a candidate.
unsafe fn without_volatile_conjuncts(quals: *mut pg_sys::Node) -> Option<*mut pg_sys::Node> {
    unsafe {
        if quals.is_null() || !pg_sys::contain_volatile_functions(quals) {
            return Some(quals);
        }
        let mut conjuncts = Vec::new();
        collect_conjuncts(quals, &mut conjuncts);
        let kept: Vec<_> = conjuncts
            .into_iter()
            .filter(|node| !pg_sys::contain_volatile_functions(*node))
            .collect();
        match kept.len() {
            0 => None,
            1 => Some(kept[0]),
            _ => {
                let mut args: *mut pg_sys::List = std::ptr::null_mut();
                for node in kept {
                    args = pg_sys::lappend(args, node.cast());
                }
                Some(pg_sys::makeBoolExpr(pg_sys::BoolExprType::AND_EXPR, args, -1).cast())
            }
        }
    }
}

/// The operands of a (possibly nested) `AND`, or the expression itself.
unsafe fn collect_conjuncts(node: *mut pg_sys::Node, out: &mut Vec<*mut pg_sys::Node>) {
    unsafe {
        if !node.is_null() && (*node).type_ == pg_sys::NodeTag::T_BoolExpr {
            let bool_expr = node.cast::<pg_sys::BoolExpr>();
            if (*bool_expr).boolop == pg_sys::BoolExprType::AND_EXPR {
                for arg in crate::merge_scan::pg::literals::list_node_pointers((*bool_expr).args) {
                    collect_conjuncts(arg.cast(), out);
                }
                return;
            }
        }
        out.push(node);
    }
}

/// True when the tree contains a `WHERE CURRENT OF` (a cursor position, not a
/// condition that can be evaluated again).
unsafe fn query_mentions_current_of(node: *mut pg_sys::FromExpr) -> bool {
    unsafe extern "C-unwind" fn walker(node: *mut pg_sys::Node, found: *mut std::ffi::c_void) -> bool {
        unsafe {
            if node.is_null() {
                return false;
            }
            if (*node).type_ == pg_sys::NodeTag::T_CurrentOfExpr {
                *found.cast::<bool>() = true;
                return true;
            }
            pg_sys::expression_tree_walker_impl(node, Some(walker), found)
        }
    }
    let mut found = false;
    unsafe {
        walker(node.cast(), std::ptr::from_mut(&mut found).cast());
    }
    found
}

/// Appends the marker constant carrying `sql` to the `ModifyTable` node's
/// `qual` list (ignored by the executor, copied with the plan).
unsafe fn attach_probe(planned: *mut pg_sys::PlannedStmt, sql: &str) {
    unsafe {
        if planned.is_null() || (*planned).planTree.is_null() {
            return;
        }
        let plan = (*planned).planTree;
        if (*plan).type_ != pg_sys::NodeTag::T_ModifyTable {
            return;
        }
        let Ok(text) = CString::new(format!("{PROBE_MARKER}{sql}")) else {
            return;
        };
        let datum = pg_sys::Datum::from(pg_sys::cstring_to_text(text.as_ptr()));
        let constant = pg_sys::makeConst(
            pg_sys::TEXTOID,
            -1,
            pg_sys::DEFAULT_COLLATION_OID,
            -1,
            datum,
            false,
            false,
        );
        (*plan).qual = pg_sys::lappend((*plan).qual, constant.cast());
    }
}

/// The probe SQL carried by a planned `ModifyTable`, if any.
pub(crate) unsafe fn probe_sql_of(plan: *mut pg_sys::Plan) -> Option<String> {
    unsafe {
        if plan.is_null() || (*plan).type_ != pg_sys::NodeTag::T_ModifyTable {
            return None;
        }
        for node in crate::merge_scan::pg::literals::list_node_pointers((*plan).qual) {
            let node = node.cast::<pg_sys::Node>();
            if node.is_null() || (*node).type_ != pg_sys::NodeTag::T_Const {
                continue;
            }
            let constant = node.cast::<pg_sys::Const>();
            if (*constant).consttype != pg_sys::TEXTOID || (*constant).constisnull {
                continue;
            }
            let text = pg_sys::text_to_cstring((*constant).constvalue.cast_mut_ptr());
            let value = CStr::from_ptr(text).to_string_lossy().into_owned();
            if let Some(sql) = value.strip_prefix(PROBE_MARKER) {
                return Some(sql.to_string());
            }
        }
        None
    }
}

/// One bound parameter of the statement, copied so it outlives the executor.
pub(crate) struct ProbeParam {
    pub type_oid: pg_sys::Oid,
    pub value: pg_sys::Datum,
    pub is_null: bool,
}

/// Copies every external parameter of the statement, or `None` when one cannot
/// be resolved (the probe would then not run with the right values).
pub(crate) unsafe fn collect_params(params: pg_sys::ParamListInfo) -> Option<Vec<ProbeParam>> {
    unsafe {
        if params.is_null() {
            return Some(Vec::new());
        }
        let count = (*params).numParams;
        let mut collected = Vec::with_capacity(usize::try_from(count).unwrap_or(0));
        for id in 1..=count {
            let mut workspace: pg_sys::ParamExternData = std::mem::zeroed();
            let prm = if let Some(fetch) = (*params).paramFetch {
                fetch(params, id, true, &mut workspace)
            } else {
                (*params).params.as_mut_ptr().add((id - 1) as usize)
            };
            if prm.is_null() || (*prm).ptype == pg_sys::InvalidOid {
                return None;
            }
            let mut len: i16 = 0;
            let mut by_value = false;
            pg_sys::get_typlenbyval((*prm).ptype, &mut len, &mut by_value);
            let value = if (*prm).isnull { pg_sys::Datum::from(0usize) } else { pg_sys::datumCopy((*prm).value, by_value, i32::from(len)) };
            collected.push(ProbeParam { type_oid: (*prm).ptype, value, is_null: (*prm).isnull });
        }
        Some(collected)
    }
}

/// First bytes of a lock-probe marker constant: `/*koldstore:lock-probe:<rti>*/<sql>`.
const LOCK_PROBE_MARKER: &str = "/*koldstore:lock-probe:";

/// The `LockRows` node of a planned `SELECT ... FOR UPDATE/SHARE` (below any `Limit`).
pub(crate) unsafe fn lock_rows_node(plan: *mut pg_sys::Plan) -> *mut pg_sys::Plan {
    unsafe {
        let mut node = plan;
        while !node.is_null() && (*node).type_ == pg_sys::NodeTag::T_Limit {
            node = (*node).lefttree;
        }
        if !node.is_null() && (*node).type_ == pg_sys::NodeTag::T_LockRows { node } else { std::ptr::null_mut() }
    }
}

/// Carries the lock probes on the `LockRows` node's `qual` list (never evaluated by the
/// executor, copied with the plan).
unsafe fn attach_lock_probes(planned: *mut pg_sys::PlannedStmt, probes: &[(i32, String)]) {
    unsafe {
        if planned.is_null() {
            return;
        }
        let node = lock_rows_node((*planned).planTree);
        if node.is_null() {
            return;
        }
        for (rti, sql) in probes {
            let Ok(text) = CString::new(format!("{LOCK_PROBE_MARKER}{rti}*/{sql}")) else { continue };
            let datum = pg_sys::Datum::from(pg_sys::cstring_to_text(text.as_ptr()));
            let constant =
                pg_sys::makeConst(pg_sys::TEXTOID, -1, pg_sys::DEFAULT_COLLATION_OID, -1, datum, false, false);
            (*node).qual = pg_sys::lappend((*node).qual, constant.cast());
        }
    }
}

/// The lock probe for range-table index `rti` carried by a planned `LockRows` node.
pub(crate) unsafe fn lock_probe_sql_of(lock_rows: *mut pg_sys::Plan, rti: i32) -> Option<String> {
    unsafe {
        let prefix = format!("{LOCK_PROBE_MARKER}{rti}*/");
        for node in crate::merge_scan::pg::literals::list_node_pointers((*lock_rows).qual) {
            let node = node.cast::<pg_sys::Node>();
            if node.is_null() || (*node).type_ != pg_sys::NodeTag::T_Const {
                continue;
            }
            let constant = node.cast::<pg_sys::Const>();
            if (*constant).consttype != pg_sys::TEXTOID || (*constant).constisnull {
                continue;
            }
            let text = pg_sys::text_to_cstring((*constant).constvalue.cast_mut_ptr());
            let value = CStr::from_ptr(text).to_string_lossy().into_owned();
            if let Some(sql) = value.strip_prefix(&prefix) {
                return Some(sql.to_string());
            }
        }
        None
    }
}
