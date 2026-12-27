//! EXPERIMENTAL hydrate-on-write (ADR-007, option B): lets a plain single-table
//! `UPDATE`/`DELETE`, or a row-changing `MERGE`, change cold-only rows.
//!
//! An `ExecutorStart` hook, before the statement's scan begins, finds the cold-only
//! rows its `WHERE` clause matches (merged hot+cold view minus heap-only view),
//! inserts them into the heap with an ordinary `INSERT` (so capture, seq
//! assignment and flush behave as for any insert -- no second mirror writer), and
//! advances the statement snapshot's command id so the scan that follows sees them.
//! The native statement then runs unchanged, including triggers, foreign keys,
//! row-level security and `RETURNING`.
//!
//! Isolation levels: own-transaction visibility (`cmin`/`curcid`) is independent of
//! isolation level in PostgreSQL -- only the *other-transactions* snapshot (xmin/xmax)
//! is frozen for `REPEATABLE READ`/`SERIALIZABLE`, so forcing `curcid` forward on the
//! statement's own snapshot to reveal a just-hydrated row works the same way under all
//! three levels (confirmed live: same-statement visibility, cross-statement consistency
//! within one transaction, an already-declared cursor's own portal snapshot unaffected,
//! and normal first-committer-wins conflict detection on a concurrently hydrated row).
//! `SERIALIZABLE` has one additional wrinkle: the probe that decides which rows to
//! hydrate reads cold data without taking SSI predicate locks (same reason
//! `koldstore.reject_serializable_cold_reads` exists for ordinary reads, upstream #125).
//! So `SERIALIZABLE` only hydrates when that GUC is off -- the same accepted-weaker-
//! guarantee the GUC already grants ordinary reads, not a new risk; left on (the
//! default), a `SERIALIZABLE` statement here just falls through to the write guards,
//! same as before.
//!
//! Other limits of the prototype: single-table statements whose `WHERE` clause
//! `hooks::where_deparse` can reproduce (joins and sub-queries go through the planner
//! hook's probe, see `hooks::dml_planner`), and a transaction that has not already
//! written the table. Everything else keeps falling through to the write guards, which
//! reject it. The table job lock is not held by default (the hydrated row is
//! uncommitted, so a concurrent flush cannot see or prune it); `koldstore.hydrate_take_job_lock`
//! turns that on, with a bounded wait.
//!
//! A data-modifying CTE's own `UPDATE`/`DELETE` (`WITH d AS (DELETE ... RETURNING ...)
//! SELECT ...`) is hydrated too: the top-level statement's own `CmdType` is irrelevant --
//! `set_rel_pathlist` et al. already treat the CTE's `ModifyTable` node as its own
//! statement, buried in `PlannedStmt.subplans` rather than `planTree` -- and the SAME
//! statement-wide snapshot/command-id mechanics apply regardless of which node in the plan
//! tree does the hydrating insert, since there is exactly one snapshot for the whole
//! statement. Single-table only, same as the top level: a CTE whose own `WHERE` joins or
//! sub-queries never gets the planner hook's probe either (that hook only sees the
//! outermost statement, and declines outright on `hasModifyingCTE`/`cteList`), so it falls
//! through to the write guards unchanged, exactly like an unreproducible top-level clause
//! does.
//!
//! `MERGE` is hydrated too, through the SAME planner-hook probe mechanism (`hooks::dml_planner`
//! builds a MERGE-specific probe: a `SELECT` of the target's primary keys joined to the
//! `USING` source on the `ON` clause, since MERGE is inherently a join -- there is no
//! single-table shape for it to fall back to). Only when some `WHEN MATCHED`/`WHEN NOT
//! MATCHED BY SOURCE` action actually changes an existing row (`UPDATE`/`DELETE`, not
//! `INSERT`/`DO NOTHING`): an insert-only MERGE never touches an existing row, so there is
//! nothing to hydrate. A MERGE inside a CTE is not attempted -- the planner hook that builds
//! the probe only runs on the outermost statement, same limit the CTE case above already has
//! for a join/sub-query. The cold-DML write guard's own MERGE check
//! (`enforce_unverifiable_merge_guard`) now also uses this probe for a precise recount instead
//! of a blanket "the table has cold data somewhere" rejection, which is what makes hydration
//! compose correctly here: without it, a MERGE hydration already made safe to run would still
//! be wrongly rejected afterward.

//! A partitioned/inherited target (ADR-008) is hydrated per managed leaf. The `ModifyTable`
//! child plan is an `Append` of one filtered scan per surviving leaf, so each leaf's own scan
//! filter (`hooks::where_deparse::deparse_where_for_leaf`) is the clause a plain statement on
//! that leaf would carry, and the hydrating `INSERT` goes straight into the leaf (never back
//! through the parent). Leaves the plan never scans are skipped. A shape that cannot be
//! attributed to a leaf -- `MERGE`, a join across partitions, a sub-query -- hydrates through the
//! planner hook's probe, built against the parent (`probe_target`); only a shape with no probe
//! either (a volatile qual) falls through to the write guard, which refuses it. A partition-key-changing
//! `UPDATE` never reaches hydration: a partitioned table's primary key must include the partition
//! key, so moving a row across leaves is a primary-key update, which koldstore refuses on a
//! managed table anyway.

use std::cell::RefCell;

use pgrx::pg_sys;

use crate::sql::job_lock::TableJobLockGuard;

thread_local! {
    /// Job locks taken by hydration, each with the statement (`QueryDesc` address) and
    /// subtransaction that took it. Released at that statement's `ExecutorEnd`, when its
    /// subtransaction aborts, or at transaction end -- never by another statement's end, so a
    /// query a trigger or function runs inside the statement does not release its lock.
    static HELD_LOCKS: RefCell<Vec<HeldLock>> = const { RefCell::new(Vec::new()) };
    /// `(QueryDesc address, table oid, covered)` for each `UPDATE`/`DELETE`/`MERGE` target
    /// hydration examined. `covered`: every cold-only row the statement's own condition matches
    /// was put into the heap before the scan (or there was none), so the post-statement write
    /// guards have nothing left to find for that table (`take_covered_tables`). Taken by
    /// `ExecutorEnd`, purged for a reused address at `ExecutorStart`, cleared at transaction end.
    static COVERED: RefCell<Vec<(usize, pg_sys::Oid, bool)>> = const { RefCell::new(Vec::new()) };
}

/// Forgets what hydration covered (transaction end).
pub(crate) fn clear_covered() {
    COVERED.with(|covered| {
        if let Ok(mut covered) = covered.try_borrow_mut() {
            covered.clear();
        }
    });
}

/// Removes and returns the tables whose matching cold rows hydration fully put into the heap
/// for this statement (every target of the table covered, none left to the guards).
pub(crate) fn take_covered_tables(query_desc: *mut pg_sys::QueryDesc) -> Vec<pg_sys::Oid> {
    let address = query_desc as usize;
    COVERED.with(|covered| {
        let Ok(mut covered) = covered.try_borrow_mut() else {
            return Vec::new();
        };
        let mine: Vec<(usize, pg_sys::Oid, bool)> =
            covered.iter().copied().filter(|(entry, _, _)| *entry == address).collect();
        covered.retain(|(entry, _, _)| *entry != address);
        let mut tables: Vec<pg_sys::Oid> = mine.iter().filter(|(_, _, ok)| *ok).map(|(_, oid, _)| *oid).collect();
        tables.retain(|oid| !mine.iter().any(|(_, other, ok)| other == oid && !ok));
        tables.sort_unstable_by_key(|oid| oid.to_u32());
        tables.dedup();
        tables
    })
}

fn record_covered(query_desc: *mut pg_sys::QueryDesc, table_oid: pg_sys::Oid, ok: bool) {
    COVERED.with(|covered| {
        if let Ok(mut covered) = covered.try_borrow_mut() {
            covered.push((query_desc as usize, table_oid, ok));
        }
    });
}

fn forget_covered(query_desc: *mut pg_sys::QueryDesc) {
    let address = query_desc as usize;
    COVERED.with(|covered| {
        if let Ok(mut covered) = covered.try_borrow_mut() {
            covered.retain(|(entry, _, _)| *entry != address);
        }
    });
}

struct HeldLock {
    query_desc: usize,
    subxact: pg_sys::SubTransactionId,
    _lock: TableJobLockGuard,
}

static mut PREVIOUS: pg_sys::ExecutorStart_hook_type = None;

pub(crate) fn register() {
    // SAFETY: called once from `_PG_init` while single-threaded.
    unsafe {
        PREVIOUS = pg_sys::ExecutorStart_hook;
        pg_sys::ExecutorStart_hook = Some(executor_start);
    }
}

/// Releases every job lock hydration took (commit or abort).
pub(crate) fn release_locks() {
    HELD_LOCKS.with(|locks| {
        if let Ok(mut locks) = locks.try_borrow_mut() {
            locks.clear();
        }
    });
}

/// Releases the job locks hydration took for one statement (its `ExecutorEnd`, or the start of a
/// new statement at an address an earlier, failed one left behind).
pub(crate) fn release_statement_locks(query_desc: *mut pg_sys::QueryDesc) {
    let address = query_desc as usize;
    HELD_LOCKS.with(|locks| {
        if let Ok(mut locks) = locks.try_borrow_mut() {
            locks.retain(|held| held.query_desc != address);
        }
    });
}

/// Releases the job locks taken in an aborted subtransaction or its children (which started
/// after it, so have larger ids): their statements failed and never reach `ExecutorEnd`.
pub(crate) fn release_subxact_locks(subxact: pg_sys::SubTransactionId) {
    HELD_LOCKS.with(|locks| {
        if let Ok(mut locks) = locks.try_borrow_mut() {
            locks.retain(|held| held.subxact < subxact);
        }
    });
}

#[pgrx::pg_guard]
unsafe extern "C-unwind" fn executor_start(query_desc: *mut pg_sys::QueryDesc, eflags: std::ffi::c_int) {
    unsafe {
        if crate::thread_guard::is_foreign() {
            match PREVIOUS {
                Some(previous) => previous(query_desc, eflags),
                None => crate::thread_guard::standard::standard_ExecutorStart(query_desc, eflags),
            }
            return;
        }
        // A QueryDesc address can be reused after a statement that failed before ExecutorEnd.
        forget_covered(query_desc);
        release_statement_locks(query_desc);
        if crate::guc::hydrate_on_write() {
            hydrate_before_scan(query_desc, eflags);
            hydrate_row_lock_target(query_desc, eflags);
            if eflags & (pg_sys::EXEC_FLAG_EXPLAIN_ONLY as std::ffi::c_int) == 0 {
                crate::hooks::upsert_hydrate::register(query_desc);
            }
        }
        match PREVIOUS {
            Some(previous) => previous(query_desc, eflags),
            None => pg_sys::standard_ExecutorStart(query_desc, eflags),
        }
    }
}

/// A single `UPDATE`/`DELETE` target hydrate-on-write found worth examining: the table and the
/// `WHERE` clause (as SQL text over `t`) its rows must match, plus any bound parameters the
/// clause's join/sub-query probe references (always empty for a data-modifying CTE's own
/// target, which never gets the probe attached -- see `hooks::dml_planner`).
struct HydrateTarget {
    table_oid: pg_sys::Oid,
    where_sql: String,
    params: Vec<crate::hooks::dml_planner::ProbeParam>,
}

unsafe fn hydrate_before_scan(query_desc: *mut pg_sys::QueryDesc, eflags: std::ffi::c_int) {
    unsafe {
        if query_desc.is_null() || (*query_desc).plannedstmt.is_null() || (*query_desc).snapshot.is_null() {
            return;
        }
        if eflags & (pg_sys::EXEC_FLAG_EXPLAIN_ONLY as std::ffi::c_int) != 0
            || crate::sql::cold_dml::guard::suspended()
            || isolation_blocks_hydration()
            || pg_sys::ParallelWorkerNumber >= 0
        {
            return;
        }
        let planned = (*query_desc).plannedstmt;
        let mut hydrated_any = false;
        let mut rechecked_any = false;

        if matches!(
            (*query_desc).operation,
            pg_sys::CmdType::CMD_UPDATE | pg_sys::CmdType::CMD_DELETE | pg_sys::CmdType::CMD_MERGE
        ) {
            for target in top_level_targets(query_desc, planned) {
                let outcome = hydrate_target(query_desc, &target);
                hydrated_any |= outcome.inserted;
                rechecked_any |= outcome.rechecked;
                record_covered(query_desc, target.table_oid, outcome.covered);
            }
        }

        // A data-modifying CTE's own `UPDATE`/`DELETE` lives in the plan's sub-plans, not
        // `planTree` -- the top-level statement here is a `SELECT` (or an `INSERT`/`UPDATE`
        // referencing the CTE's output) -- same place the cold-DML write guard already looks
        // (`hooks::executor::cold_only_cte_candidates`). A statement can have both a top-level
        // target and one or more CTE targets at once (`WITH d AS (DELETE FROM a ...) UPDATE b
        // ... FROM d`), so this runs independently of the check above, not instead of it.
        if (*planned).hasModifyingCTE {
            for target in cte_targets(query_desc, planned) {
                let outcome = hydrate_target(query_desc, &target);
                hydrated_any |= outcome.inserted;
                rechecked_any |= outcome.rechecked;
                record_covered(query_desc, target.table_oid, outcome.covered);
            }
        }

        if hydrated_any {
            // Make every hydrated row visible to whichever scan(s) are about to run: they carry
            // the current command id, which the statement's snapshot (taken earlier) does not
            // see. One bump covers every target examined above -- all part of the same statement,
            // hence the same snapshot.
            pg_sys::CommandCounterIncrement();
            (*(*query_desc).snapshot).curcid = pg_sys::GetCurrentCommandId(false);
        }
        if rechecked_any {
            refresh_statement_snapshot(query_desc);
        }
    }
}

/// `SELECT ... FOR UPDATE/SHARE` by primary key (planned hot-only, see
/// `merge_scan::pg::row_lock_hydratable`): hydrates the cold row so the lock lands
/// on a heap tuple. Fails closed when the row cannot be hydrated here (isolation level, a `WHERE`
/// that cannot be reproduced), because the hot-only plan would otherwise skip the cold row.
unsafe fn hydrate_row_lock_target(query_desc: *mut pg_sys::QueryDesc, eflags: std::ffi::c_int) {
    unsafe {
        if query_desc.is_null()
            || (*query_desc).operation != pg_sys::CmdType::CMD_SELECT
            || (*query_desc).plannedstmt.is_null()
            || (*query_desc).snapshot.is_null()
            || eflags & (pg_sys::EXEC_FLAG_EXPLAIN_ONLY as std::ffi::c_int) != 0
            || crate::sql::cold_dml::guard::suspended()
            || pg_sys::ParallelWorkerNumber >= 0
        {
            return;
        }
        let planned = (*query_desc).plannedstmt;
        // `Limit -> LockRows -> [Sort ->] scan`, for the statement itself and for every sub-plan
        // (a CTE body or sub-select that locks rows).
        let mut nodes = Vec::new();
        let top = crate::hooks::dml_planner::lock_rows_node((*planned).planTree);
        if !top.is_null() {
            nodes.push(top);
        }
        for subplan in crate::merge_scan::pg::literals::list_node_pointers((*planned).subplans) {
            let node = crate::hooks::dml_planner::lock_rows_node(subplan.cast());
            if !node.is_null() {
                nodes.push(node);
            }
        }
        let rtable = (*planned).rtable;
        if nodes.is_empty() || rtable.is_null() {
            return;
        }
        let mut hydrated = false;
        let mut rechecked = false;
        for node in nodes {
            let lock_rows = node.cast::<pg_sys::LockRows>();
            let marks = crate::merge_scan::pg::literals::list_node_pointers((*lock_rows).rowMarks);
            for mark in &marks {
                let mark = mark.cast::<pg_sys::PlanRowMark>();
                // Child (inheritance) marks carry `isParent = false` and a parent rti; only the
                // statement's own relations are handled here.
                let rti = (*mark).rti as i32;
                if rti <= 0 || rti > (*rtable).length {
                    continue;
                }
                let rte = (*(*rtable).elements.add((rti - 1) as usize)).ptr_value.cast::<pg_sys::RangeTblEntry>();
                if rte.is_null() || (*rte).rtekind != pg_sys::RTEKind::RTE_RELATION {
                    continue;
                }
                let table_oid = (*rte).relid;
                if !crate::catalog::cache::is_managed_relation(table_oid)
                    || !matches!(
                        crate::catalog::cache::cached_manifest_planner_hint(table_oid),
                        Ok(Some((segments, _))) if segments > 0
                    )
                {
                    continue;
                }
                let is_leaf = (*mark).prti != (*mark).rti;
                let target = if isolation_blocks_hydration() {
                    None
                } else if is_leaf {
                    match leaf_lock_target(query_desc, node, rtable, table_oid) {
                        // A leaf the plan never scans (pruned) has nothing to lock.
                        Ok(None) => continue,
                        Ok(Some(target)) => Some(target),
                        Err(()) => None,
                    }
                } else {
                    lock_target(query_desc, node, marks.len(), rti, table_oid)
                };
                let Some(target) = target else {
                    pgrx::ereport!(
                        pgrx::PgLogLevel::ERROR,
                        pgrx::PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
                        format!(
                            "koldstore: SELECT ... FOR UPDATE/SHARE on managed table {} cannot hydrate its cold rows \
                             here (SERIALIZABLE isolation, or a WHERE clause / join that cannot be reproduced) (upstream issue #125)",
                            crate::txn_writes::relation_display_name(table_oid)
                        ),
                        "lock the rows by primary key in a READ COMMITTED or REPEATABLE READ transaction, or use koldstore.hydrate_pk() first"
                    );
                    return;
                };
                let outcome = hydrate_target(query_desc, &target);
                hydrated |= outcome.inserted;
                rechecked |= outcome.rechecked;
            }
        }
        if hydrated {
            pg_sys::CommandCounterIncrement();
            (*(*query_desc).snapshot).curcid = pg_sys::GetCurrentCommandId(false);
        }
        if rechecked {
            refresh_statement_snapshot(query_desc);
        }
    }
}

/// After hydration waited on candidate keys and re-read them through a current view
/// (`key_lock::with_current_view`), a `READ COMMITTED` statement's own snapshot is older than
/// that view. A key another transaction hydrated and committed while this one waited is then hot
/// in the view, so it is not hydrated again, yet its heap row is invisible to the statement's
/// older snapshot: the scan would silently skip it (a lost update, unlike native PostgreSQL,
/// which would follow the row's update chain). So the statement gets a fresh snapshot, taken
/// after the re-read: the same as if it had started a moment later, which `READ COMMITTED`
/// permits, and the locked keys cannot change in between. `REPEATABLE READ`/`SERIALIZABLE`
/// keep their transaction snapshot; there the view does not move (`GetTransactionSnapshot`
/// returns the transaction snapshot), so the re-read still sees the key as cold-only and the
/// hydrating insert fails with a serialization error, as PostgreSQL would.
unsafe fn refresh_statement_snapshot(query_desc: *mut pg_sys::QueryDesc) {
    unsafe {
        if pg_sys::XactIsoLevel != pg_sys::XACT_READ_COMMITTED as std::ffi::c_int
            || (*query_desc).snapshot.is_null()
        {
            return;
        }
        // `CreateQueryDesc` registered the old snapshot and `FreeQueryDesc` unregisters whatever
        // the descriptor holds, so swap one registration for the other. The copy taken here
        // carries the current command id, so rows hydrated above stay visible.
        let fresh = pg_sys::RegisterSnapshot(pg_sys::GetTransactionSnapshot());
        pg_sys::UnregisterSnapshot((*query_desc).snapshot);
        (*query_desc).snapshot = fresh;
    }
}

/// The hydration target for the locked relation `rti`: the join / sub-query probe the planner hook
/// attached to the `LockRows` node (`(pk) IN (probe)`), or, for a single-table statement, the scan's
/// own `WHERE` deparsed back to SQL. `None` when neither can be reproduced.
unsafe fn lock_target(
    query_desc: *mut pg_sys::QueryDesc,
    lock_rows: *mut pg_sys::Plan,
    mark_count: usize,
    rti: i32,
    table_oid: pg_sys::Oid,
) -> Option<HydrateTarget> {
    unsafe {
        if let Some(probe) = crate::hooks::dml_planner::lock_probe_sql_of(lock_rows, rti) {
            let params = crate::hooks::dml_planner::collect_params((*query_desc).params)?;
            let pk_columns = crate::sql::cold_dml::primary_key_columns(table_oid).ok()?;
            let columns = pk_columns
                .iter()
                .map(|column| format!("t.{}", koldstore_common::sql::ident::quote_ident(column)))
                .collect::<Vec<_>>()
                .join(", ");
            return Some(HydrateTarget { table_oid, where_sql: format!("({columns}) IN ({probe})"), params });
        }
        if mark_count != 1 {
            return None;
        }
        let mut scan_parent = lock_rows;
        while !(*scan_parent).lefttree.is_null() && (*(*scan_parent).lefttree).type_ == pg_sys::NodeTag::T_Sort {
            scan_parent = (*scan_parent).lefttree;
        }
        let where_sql = crate::hooks::where_deparse::deparse_where(scan_parent, (*query_desc).params, table_oid)?;
        Some(HydrateTarget { table_oid, where_sql, params: Vec::new() })
    }
}

/// The hydration target for a managed leaf of a partitioned/inherited `SELECT ... FOR UPDATE/SHARE`:
/// the leaf's own scan filter, as `UPDATE`/`DELETE` use. `Ok(None)` for a leaf the plan does not
/// scan; `Err` when the filter cannot be reproduced.
unsafe fn leaf_lock_target(
    query_desc: *mut pg_sys::QueryDesc,
    lock_rows: *mut pg_sys::Plan,
    rtable: *mut pg_sys::List,
    table_oid: pg_sys::Oid,
) -> Result<Option<HydrateTarget>, ()> {
    unsafe {
        // `deparse_where_for_leaf` reads the scans under the node's `lefttree`; step over any Sort.
        let mut node = lock_rows;
        while !(*node).lefttree.is_null() && (*(*node).lefttree).type_ == pg_sys::NodeTag::T_Sort {
            node = (*node).lefttree;
        }
        match crate::hooks::where_deparse::deparse_where_for_leaf(node, rtable, (*query_desc).params, table_oid) {
            crate::hooks::where_deparse::LeafWhere::Sql(where_sql) => {
                Ok(Some(HydrateTarget { table_oid, where_sql, params: Vec::new() }))
            }
            crate::hooks::where_deparse::LeafWhere::Absent => Ok(None),
            crate::hooks::where_deparse::LeafWhere::Unknown => Err(()),
        }
    }
}

/// True when `hydrate_before_scan` ran for this statement with the same `WHERE` clause the cold-DML
/// guard recounts, so every cold-only match was already hydrated (or the statement was refused).
/// The post-statement recount is then redundant and can be wrong: a hydrated row the statement
/// itself deleted un-masks its stale cold copy until the async mirror applies the tombstone.
pub(crate) fn covers_statement() -> bool {
    unsafe { crate::guc::hydrate_on_write() && !isolation_blocks_hydration() && pg_sys::ParallelWorkerNumber < 0 }
}

/// True when the session's isolation level (and, for `SERIALIZABLE`, the cold-read policy)
/// rules hydration out for this statement entirely. See the module doc comment.
unsafe fn isolation_blocks_hydration() -> bool {
    unsafe {
        match pg_sys::XactIsoLevel {
            // SERIALIZABLE only when the probe's cold read is allowed to run without SSI
            // predicate locks, i.e. the same condition that already permits an ordinary
            // SERIALIZABLE cold read.
            level if level == pg_sys::XACT_SERIALIZABLE as std::ffi::c_int => {
                crate::guc::reject_serializable_cold_reads()
            }
            // READ COMMITTED and REPEATABLE READ always qualify (own-transaction visibility is
            // isolation-level independent).
            level if level == pg_sys::XACT_READ_COMMITTED as std::ffi::c_int
                || level == pg_sys::XACT_REPEATABLE_READ as std::ffi::c_int =>
            {
                false
            }
            _ => true,
        }
    }
}

/// The top-level statement's own hydration targets: for a plain `UPDATE`/`DELETE`/`MERGE` on a
/// single managed table, that table (single-table `WHERE` for `UPDATE`/`DELETE`, or a join/sub-query
/// -- always the case for `MERGE` -- via the planner hook's probe); for a partitioned/inherited
/// `UPDATE`/`DELETE` (ADR-008), one target per managed leaf, from that leaf's own scan filter.
unsafe fn top_level_targets(
    query_desc: *mut pg_sys::QueryDesc,
    planned: *mut pg_sys::PlannedStmt,
) -> Vec<HydrateTarget> {
    unsafe {
        let result_relations = crate::hooks::where_deparse::statement_result_relations(planned);
        let rtable = (*planned).rtable;
        if rtable.is_null() || result_relations.is_null() {
            return Vec::new();
        }
        // A partitioned/inherited target lists every potential leaf here (including ones plan-time
        // pruning removed), not just one; each managed leaf is hydrated separately.
        if (*result_relations).length > 1 {
            return leaf_targets(query_desc, planned, rtable, result_relations);
        }
        top_level_target(query_desc, planned).into_iter().collect()
    }
}

/// One target per managed leaf of a partitioned/inherited `UPDATE`/`DELETE`/`MERGE`.
///
/// Where the leaf's own scan filter can be recovered (`hooks::where_deparse::deparse_where_for_leaf`;
/// `UPDATE`/`DELETE` only) it is exactly the clause a plain single-table statement on that leaf
/// would carry. A leaf the plan never scans (pruned at plan time) cannot be touched and is skipped.
/// Everything else -- all of `MERGE`, and a join or sub-query across partitions -- uses the planner
/// hook's probe (`hooks::dml_planner`), which is built against the partitioned parent and selects
/// the primary keys of every row the statement matches, in whichever leaf: a leaf then hydrates the
/// cold-only rows whose key appears in it. With neither a filter nor a probe the leaf is left to the
/// write guard, which refuses it -- the same fall-through an unreproducible single-table clause gets.
unsafe fn leaf_targets(
    query_desc: *mut pg_sys::QueryDesc,
    planned: *mut pg_sys::PlannedStmt,
    rtable: *mut pg_sys::List,
    result_relations: *mut pg_sys::List,
) -> Vec<HydrateTarget> {
    unsafe {
        let is_merge = (*query_desc).operation == pg_sys::CmdType::CMD_MERGE;
        let mut targets = Vec::new();
        for index in 0..(*result_relations).length as usize {
            let range_table_index = (*(*result_relations).elements.add(index)).int_value;
            if range_table_index <= 0 || range_table_index > (*rtable).length {
                continue;
            }
            let rte = (*(*rtable).elements.add((range_table_index - 1) as usize))
                .ptr_value
                .cast::<pg_sys::RangeTblEntry>();
            if rte.is_null() || (*rte).rtekind != pg_sys::RTEKind::RTE_RELATION {
                continue;
            }
            let table_oid = (*rte).relid;
            if !crate::catalog::cache::is_managed_relation(table_oid) {
                continue;
            }
            if !is_merge {
                match crate::hooks::where_deparse::deparse_where_for_leaf(
                    (*planned).planTree,
                    rtable,
                    (*query_desc).params,
                    table_oid,
                ) {
                    crate::hooks::where_deparse::LeafWhere::Sql(where_sql) => {
                        targets.push(HydrateTarget { table_oid, where_sql, params: Vec::new() });
                        continue;
                    }
                    crate::hooks::where_deparse::LeafWhere::Absent => continue,
                    crate::hooks::where_deparse::LeafWhere::Unknown => {}
                }
            }
            if let Some(target) = probe_target(query_desc, planned, table_oid) {
                targets.push(target);
            }
        }
        targets
    }
}

/// A leaf's target built from the planner hook's probe over the partitioned parent: the leaf's
/// cold-only rows whose primary key the probe returns. The probe's output columns are the parent's
/// primary-key columns, which a leaf shares, so both sides of the `IN` are listed *by name* in one
/// order and the result does not depend on how either side lists its key. It stays an uncorrelated
/// `IN`, like the single-table probe form: a correlated `EXISTS` would re-run the probe -- a scan of
/// the managed leaf through the custom scan -- once per candidate row.
unsafe fn probe_target(
    query_desc: *mut pg_sys::QueryDesc,
    planned: *mut pg_sys::PlannedStmt,
    table_oid: pg_sys::Oid,
) -> Option<HydrateTarget> {
    unsafe {
        let probe = crate::hooks::dml_planner::probe_sql_of((*planned).planTree)?;
        let params = crate::hooks::dml_planner::collect_params((*query_desc).params)?;
        let pk_columns = crate::sql::cold_dml::primary_key_columns(table_oid).ok()?;
        let quoted: Vec<String> =
            pk_columns.iter().map(|column| koldstore_common::sql::ident::quote_ident(column)).collect();
        let outer = quoted.iter().map(|column| format!("t.{column}")).collect::<Vec<_>>().join(", ");
        let inner = quoted.iter().map(|column| format!("koldstore_probe_rows.{column}")).collect::<Vec<_>>().join(", ");
        let where_sql = format!("({outer}) IN (SELECT {inner} FROM ({probe}) AS koldstore_probe_rows)");
        Some(HydrateTarget { table_oid, where_sql, params })
    }
}

/// The single managed table behind a one-entry `resultRelations` list.
unsafe fn top_level_target(
    query_desc: *mut pg_sys::QueryDesc,
    planned: *mut pg_sys::PlannedStmt,
) -> Option<HydrateTarget> {
    unsafe {
        let result_relations = crate::hooks::where_deparse::statement_result_relations(planned);
        let rtable = (*planned).rtable;
        if rtable.is_null() || result_relations.is_null() || (*result_relations).length != 1 {
            return None;
        }
        let range_table_index = (*(*result_relations).elements.add(0)).int_value;
        if range_table_index <= 0 || range_table_index > (*rtable).length {
            return None;
        }
        let rte = (*(*rtable).elements.add((range_table_index - 1) as usize))
            .ptr_value
            .cast::<pg_sys::RangeTblEntry>();
        if rte.is_null() || (*rte).rtekind != pg_sys::RTEKind::RTE_RELATION {
            return None;
        }
        let table_oid = (*rte).relid;
        if !crate::catalog::cache::is_managed_relation(table_oid) {
            return None;
        }
        // Single-table statements: the plan's own WHERE. Joins, sub-queries, and MERGE (always
        // a join of target and source, never single-table): the planner hook's probe, a SELECT
        // of the target's primary keys over the statement's whole FROM/WHERE (or, for MERGE,
        // target/source/ON -- see `hooks::dml_planner`'s module doc comment), used as
        // `(pk) IN (probe)` so the same cold-only comparison applies.
        if let Some(probe) = crate::hooks::dml_planner::probe_sql_of((*planned).planTree) {
            let params = crate::hooks::dml_planner::collect_params((*query_desc).params)?;
            let pk_columns = crate::sql::cold_dml::primary_key_columns(table_oid).ok()?;
            let columns = pk_columns
                .iter()
                .map(|column| format!("t.{}", koldstore_common::sql::ident::quote_ident(column)))
                .collect::<Vec<_>>()
                .join(", ");
            Some(HydrateTarget { table_oid, where_sql: format!("({columns}) IN ({probe})"), params })
        } else if (*query_desc).operation == pg_sys::CmdType::CMD_MERGE {
            // No single-table fallback for MERGE: an insert-only MERGE (no probe, because
            // nothing it does ever touches an existing row) and a MERGE whose ON/source the
            // probe could not reproduce both fall through to the write guards unchanged.
            None
        } else {
            let where_sql =
                crate::hooks::where_deparse::deparse_where((*planned).planTree, (*query_desc).params, table_oid)?;
            Some(HydrateTarget { table_oid, where_sql, params: Vec::new() })
        }
    }
}

/// Every data-modifying CTE's own `UPDATE`/`DELETE` target on a managed table, single-table
/// only. A CTE whose own `WHERE` joins or sub-queries never gets the planner hook's probe
/// either -- that hook only runs on the outermost statement, and declines outright on
/// `hasModifyingCTE`/`cteList` (see `hooks::dml_planner::build_probe_sql`) -- so it is skipped
/// here too; the write guard still catches it unchanged, same fallback as an unreproducible
/// top-level clause already gets.
unsafe fn cte_targets(query_desc: *mut pg_sys::QueryDesc, planned: *mut pg_sys::PlannedStmt) -> Vec<HydrateTarget> {
    unsafe {
        let mut targets = Vec::new();
        let rtable = (*planned).rtable;
        if rtable.is_null() {
            return targets;
        }
        for subplan in crate::merge_scan::pg::literals::list_node_pointers((*planned).subplans) {
            let plan = subplan.cast::<pg_sys::Plan>();
            if plan.is_null() || (*plan).type_ != pg_sys::NodeTag::T_ModifyTable {
                continue;
            }
            let modify = plan.cast::<pg_sys::ModifyTable>();
            if !matches!((*modify).operation, pg_sys::CmdType::CMD_UPDATE | pg_sys::CmdType::CMD_DELETE) {
                continue;
            }
            if (*modify).resultRelations.is_null() || (*(*modify).resultRelations).length != 1 {
                continue;
            }
            let range_table_index = (*(*(*modify).resultRelations).elements.add(0)).int_value;
            if range_table_index <= 0 || range_table_index > (*rtable).length {
                continue;
            }
            let rte = (*(*rtable).elements.add((range_table_index - 1) as usize))
                .ptr_value
                .cast::<pg_sys::RangeTblEntry>();
            if rte.is_null() || (*rte).rtekind != pg_sys::RTEKind::RTE_RELATION {
                continue;
            }
            let table_oid = (*rte).relid;
            if !crate::catalog::cache::is_managed_relation(table_oid) {
                continue;
            }
            let Some(where_sql) = crate::hooks::where_deparse::deparse_where(plan, (*query_desc).params, table_oid)
            else {
                continue;
            };
            targets.push(HydrateTarget { table_oid, where_sql, params: Vec::new() });
        }
        targets
    }
}

/// What `hydrate_target` did: `inserted` -- rows went into the heap (the caller advances the
/// statement's command id once, after every target -- top-level and every data-modifying CTE --
/// has been examined, not once per target); `rechecked` -- candidates were locked and re-read
/// through a current view, so a `READ COMMITTED` statement needs a snapshot at least that new
/// (`refresh_statement_snapshot`).
/// `covered` -- every cold-only row the target's condition matches is now in the heap (or there
/// was none), so the statement's own scan sees them all and the post-statement write guards can
/// skip the table (`take_covered_tables`).
#[derive(Default)]
struct HydrateOutcome {
    inserted: bool,
    rechecked: bool,
    covered: bool,
}

fn serialization_failure(table_oid: pg_sys::Oid, key: &str) -> ! {
    pgrx::ereport!(
        pgrx::PgLogLevel::ERROR,
        pgrx::PgSqlErrorCode::ERRCODE_T_R_SERIALIZATION_FAILURE,
        "could not serialize access due to concurrent update",
        format!(
            "koldstore: cold row {key} of {} was changed or deleted by a transaction that committed after \
             this transaction's snapshot",
            crate::txn_writes::relation_display_name(table_oid)
        )
    );
    unreachable!("ereport(ERROR) does not return")
}

/// Of `keys`, the first one with a mirror row that a read fence applied in this transaction for a
/// source transaction the transaction snapshot does not see (it was running, or had not started,
/// when the snapshot was taken).
fn changed_after_snapshot(
    table_oid: pg_sys::Oid,
    keys: &[String],
) -> Result<Option<String>, String> {
    let sources = crate::mirror::apply::fence_applied_sources();
    if sources.is_empty() {
        return Ok(None);
    }
    let Some(mirror) = crate::catalog::resolve::mirror_relation_by_table_oid(table_oid)? else {
        return Ok(None);
    };
    let pk_columns = crate::sql::cold_dml::primary_key_columns(table_oid)?;
    let key = crate::sql::cold_dml::key_lock::key_sql(&pk_columns, "m");
    let seqs: Vec<i64> = sources.iter().map(|(seq, _)| *seq).collect();
    let sql = format!(
        "SELECT {key}, m.seq FROM {mirror} AS m WHERE m.seq = ANY($1) AND {key} = ANY($2)",
        mirror = mirror.quoted()
    );
    let keys = keys.to_vec();
    let rows: Vec<(String, i64)> = crate::sql::cold_dml::key_lock::with_latest_view(|| {
        pgrx::Spi::connect(|client| -> pgrx::spi::Result<Vec<(String, i64)>> {
            let mut out = Vec::new();
            for row in client.select(
                &sql,
                None,
                &[
                    pgrx::datum::DatumWithOid::from(seqs),
                    pgrx::datum::DatumWithOid::from(keys),
                ],
            )? {
                if let (Some(key), Some(seq)) = (row.get::<String>(1)?, row.get::<i64>(2)?) {
                    out.push((key, seq));
                }
            }
            Ok(out)
        })
    })
    .map_err(|error| error.to_string())?;
    // SAFETY: the transaction snapshot of a running transaction; read only.
    let snapshot = unsafe { pg_sys::GetTransactionSnapshot() };
    for (key, seq) in rows {
        let invisible = sources
            .iter()
            .filter(|(source_seq, _)| *source_seq == seq)
            .any(|(_, xid)| {
                // SAFETY: plain snapshot membership test.
                unsafe { pg_sys::XidInMVCCSnapshot(pg_sys::TransactionId::from(*xid), snapshot) }
            });
        if invisible {
            return Ok(Some(key));
        }
    }
    Ok(None)
}

fn hydrate_target(query_desc: *mut pg_sys::QueryDesc, target: &HydrateTarget) -> HydrateOutcome {
    let table_oid = target.table_oid;
    let where_sql = &target.where_sql;
    let params = &target.params;
    let has_cold = matches!(
        crate::catalog::cache::cached_manifest_planner_hint(table_oid),
        Ok(Some((segments, _))) if segments > 0
    );
    if !has_cold {
        return HydrateOutcome { covered: true, ..HydrateOutcome::default() };
    }
    // After an earlier write in this transaction the merged view cannot be trusted (upstream
    // #121): a cold row whose key this transaction deleted or edited still looks live, and
    // hydrating it would resurrect it. Hydrating is therefore off, but skipping silently would
    // make the statement miss every cold row it should change, so a statement that matches
    // cold-only rows is refused instead. Rows the heap holds (already hydrated or inserted here)
    // are not cold-only, so repeated edits of the same rows stay fine.
    // With the hydration masks (`crate::cold_masks`) the merged view is exact here too, and the
    // statement hydrates like any other.
    if crate::txn_writes::was_written(table_oid) && !crate::cold_masks::available() {
        if crate::guc::allow_same_txn_cold_reads() {
            return HydrateOutcome::default();
        }
        let hydrated = crate::txn_writes::hydrated_keys(table_oid);
        let probe: Vec<_> = crate::sql::cold_dml::guard::cold_only_matching_rows_with_params(
            table_oid, where_sql, params,
        )
        .unwrap_or_else(|error| pgrx::error!("koldstore: hydrate-on-write failed: {error}"))
        .into_iter()
        // Keys hydrated earlier in this transaction are settled in the heap; their cold copy is stale.
        .filter(|(key, _)| !hydrated.contains(key))
        .collect();
        if !probe.is_empty() {
            pgrx::ereport!(
                pgrx::PgLogLevel::ERROR,
                pgrx::PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
                format!(
                    "koldstore: refusing this UPDATE/DELETE on managed table {} -- it matches cold row(s), \
                     and this transaction has already modified the table, so those rows cannot be \
                     hydrated safely (a key changed here could be resurrected; upstream issue #121). Run \
                     it in its own transaction (COMMIT first, then koldstore.wait_for_async_mirror() if \
                     the earlier change must be visible to it), or set \
                     koldstore.allow_same_txn_cold_reads = on to skip the cold rows silently",
                    crate::txn_writes::relation_display_name(table_oid)
                )
            );
        }
        return HydrateOutcome::default();
    }

    // Keep flush away from the hydrated rows until the statement has scanned them.
    // Optional: the hydrated row is uncommitted and therefore invisible to (and safe from) a
    // concurrent flush, so the default is not to serialize behind flushes (see the GUC).
    if crate::guc::hydrate_take_job_lock() {
        let lock = TableJobLockGuard::lock_bounded(table_oid, crate::sql::job_lock::WRITE_LOCK_TIMEOUT)
            .unwrap_or_else(|error| pgrx::error!("koldstore: hydrate-on-write: {error}"));
        // SAFETY: plain read of the backend's current subtransaction id.
        let subxact = unsafe { pg_sys::GetCurrentSubTransactionId() };
        HELD_LOCKS.with(|locks| {
            locks.borrow_mut().push(HeldLock { query_desc: query_desc as usize, subxact, _lock: lock });
        });
    }

    // Serialize per key, then look. A delete another transaction committed moments ago is not
    // masked from cold reads until the async mirror applies its tombstone, and two sessions
    // hydrating one key interleave badly (the second inserts its own copy once the first
    // commits a delete). So: fetch candidates, lock their keys (waiting out any other
    // transaction working on them), fence on the mirror, fetch again through a fresh
    // snapshot, and repeat until every candidate key is locked. What remains is exactly the
    // cold rows still alive after everyone who held those keys has finished.
    //
    // First a plain look, with no fence and no locks: a stale mirror can only make a row look
    // cold that is really deleted (an extra candidate), never hide a real one, so no candidates
    // here means nothing to hydrate, which is the common case (updating rows that are hot).
    let probe = crate::sql::cold_dml::guard::cold_only_matching_rows_with_params(table_oid, where_sql, params)
        .unwrap_or_else(|error| pgrx::error!("koldstore: hydrate-on-write failed: {error}"));
    if probe.is_empty() {
        return HydrateOutcome { covered: true, ..HydrateOutcome::default() };
    }
    let mut locked = std::collections::HashSet::<String>::new();
    // The fence below takes the slot lock, which this transaction then holds to its end, so
    // lock the candidate keys *first*: the same order `update_row`/`delete_row` use, and one that
    // lets the common case settle after a single fence and cold read instead of two. A stale
    // probe can only over-report (an extra, harmless lock), and a row it missed is picked up by
    // the loop. Over the row cap, leave it to the loop's own accounting and error.
    let fence_first = crate::guc::hydrate_fence_mirror();
    if fence_first && probe.len() <= crate::guc::max_hydrate_rows() {
        let probe_keys: Vec<String> = probe.iter().map(|(key, _)| key.clone()).collect();
        crate::sql::cold_dml::key_lock::lock_keys_bounded(table_oid, &probe_keys)
            .unwrap_or_else(|error| pgrx::error!("koldstore: hydrate-on-write: {error}"));
        locked.extend(probe_keys);
    }
    let mut rows: Vec<(String, serde_json::Value)> = Vec::new();
    let mut settled = false;
    for _ in 0..6 {
        rows = crate::sql::cold_dml::key_lock::with_current_view(|| {
            crate::sql::cold_dml::guard::cold_only_matching_rows_with_params(table_oid, where_sql, params)
        })
        .unwrap_or_else(|error| pgrx::error!("koldstore: hydrate-on-write failed: {error}"));
        let new_keys: Vec<String> =
            rows.iter().map(|(key, _)| key.clone()).filter(|key| !locked.contains(key)).collect();
        if new_keys.is_empty() {
            settled = true;
            break;
        }
        if locked.len() + new_keys.len() > crate::guc::max_hydrate_rows() {
            break; // over the cap: reported below
        }
        // With the fence on this transaction usually holds the slot lock already, so anyone else
        // holding one of these keys is queued behind us for that lock and waiting out the full key
        // timeout would only stall both of us: wait briefly (a free-skipped fence took no lock, so
        // a holder may still be making progress), then fail and let the statement be retried.
        let wait = if fence_first {
            std::time::Duration::from_millis(250)
        } else {
            crate::sql::cold_dml::key_lock::KEY_LOCK_TIMEOUT
        };
        crate::sql::cold_dml::key_lock::lock_keys_within(table_oid, &new_keys, wait)
            .unwrap_or_else(|error| pgrx::error!("koldstore: hydrate-on-write: {error}"));
        locked.extend(new_keys);
    }
    // REPEATABLE READ / SERIALIZABLE: a key the first look found but the re-read no longer does was
    // masked by a mirror change the fence above applied. The fence applies inside this transaction,
    // so that change is visible here even when its source transaction committed after this
    // transaction's snapshot -- and then skipping the key would silently miss a row the snapshot
    // still sees, where PostgreSQL raises a serialization failure.
    if unsafe { pg_sys::XactIsoLevel } >= pg_sys::XACT_REPEATABLE_READ as std::ffi::c_int {
        let reread: std::collections::HashSet<&str> =
            rows.iter().map(|(key, _)| key.as_str()).collect();
        let dropped: Vec<String> = probe
            .iter()
            .map(|(key, _)| key.clone())
            .filter(|key| !reread.contains(key.as_str()))
            .collect();
        if !dropped.is_empty() {
            let changed = changed_after_snapshot(table_oid, &dropped).unwrap_or_else(|error| {
                pgrx::error!("koldstore: hydrate-on-write failed: {error}")
            });
            if let Some(key) = changed {
                serialization_failure(table_oid, &key);
            }
        }
    }
    if rows.is_empty() {
        return HydrateOutcome { inserted: false, rechecked: true, covered: true };
    }
    if !settled && rows.len() <= crate::guc::max_hydrate_rows() {
        pgrx::error!(
            "koldstore: hydrate-on-write could not settle on a stable set of cold rows for {} (heavy \
             concurrent changes to the same keys); retry",
            crate::txn_writes::relation_display_name(table_oid)
        );
    }
    let cap = crate::guc::max_hydrate_rows();
    if rows.len() > cap {
        let name = crate::txn_writes::relation_display_name(table_oid);
        pgrx::error!(
            "koldstore: refusing this UPDATE/DELETE on managed table {name} -- it matches {} cold row(s), more \
             than koldstore.max_hydrate_rows ({cap}); narrow the statement or change the rows in batches with \
             koldstore.update_row()/delete_row() (upstream issue #122)",
            rows.len()
        );
    }
    // REPEATABLE READ / SERIALIZABLE: the re-read above went through the transaction snapshot, so
    // a key another transaction hydrated and then deleted (or changed) and committed after that
    // snapshot still looks cold-only here. Hydrating it would resurrect a deleted row (its heap
    // copy is dead, so the hydrating INSERT does not even conflict). PostgreSQL refuses to update
    // or delete a row changed by a transaction that committed after the snapshot, so do the same:
    // every key about to be hydrated must still be cold-only in the latest committed state (the
    // mirror is fenced and the keys are locked, so that state cannot move under us).
    if unsafe { pg_sys::XactIsoLevel } >= pg_sys::XACT_REPEATABLE_READ as std::ffi::c_int {
        let latest: std::collections::HashSet<String> = crate::sql::cold_dml::key_lock::with_latest_view(|| {
            crate::sql::cold_dml::guard::cold_only_matching_rows_with_params(table_oid, where_sql, params)
        })
        .unwrap_or_else(|error| pgrx::error!("koldstore: hydrate-on-write failed: {error}"))
        .into_iter()
        .map(|(key, _)| key)
        .collect();
        if let Some((key, _)) = rows.iter().find(|(key, _)| !latest.contains(key)) {
            serialization_failure(table_oid, key);
        }
    }
    let rows: Vec<serde_json::Value> = rows.into_iter().map(|(_, row)| row).collect();
    crate::sql::cold_dml::hydrate_rows(table_oid, &rows)
        .unwrap_or_else(|error| pgrx::error!("koldstore: hydrate-on-write failed: {error}"));
    crate::txn_writes::record_managed_write(table_oid);
    HydrateOutcome { inserted: true, rechecked: true, covered: true }
}
