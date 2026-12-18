//! `INSERT ... ON CONFLICT` onto a key that lives in cold storage (ADR-007, option B).
//!
//! Native `ON CONFLICT` only inspects the hot indexes, and the per-table `BEFORE INSERT` guards
//! refuse a primary key or unique value that exists anywhere. With `koldstore.hydrate_on_write`
//! on, an `ExecutorStart` hook records every `INSERT ... ON CONFLICT DO NOTHING/UPDATE` of the
//! statement onto a managed table -- the top-level one and those in data-modifying CTEs, and for a
//! partitioned target each managed partition. The guards then hydrate the cold row that holds the
//! conflicting primary key or unique value (an ordinary heap insert, like `koldstore.hydrate_pk`)
//! instead of refusing, and advance the statement snapshot's command id so native conflict
//! handling sees the hot row.
//!
//! Hydration does not change what the table holds, only where a row lives, so PostgreSQL's own
//! arbiter logic then decides exactly as for an all-hot table: `DO NOTHING` / `DO UPDATE` for a
//! conflict on an arbiter, a unique violation for a conflict on any other key (which rolls the
//! hydration back with the statement). `BEFORE UPDATE` triggers and `RETURNING` run unchanged.

use std::cell::RefCell;

use pgrx::pg_sys;

struct Upsert {
    table_oid: pg_sys::Oid,
    snapshot: usize,
    query_desc: usize,
    subxact: pg_sys::SubTransactionId,
}

thread_local! {
    static UPSERTS: RefCell<Vec<Upsert>> = const { RefCell::new(Vec::new()) };
}

/// Records the `INSERT ... ON CONFLICT DO NOTHING/UPDATE` nodes of `query_desc` that write a
/// managed table (directly, or through a partitioned parent).
///
/// # Safety
///
/// `query_desc` must be the live `QueryDesc` `ExecutorStart` was called with.
pub(crate) unsafe fn register(query_desc: *mut pg_sys::QueryDesc) {
    unsafe {
        if query_desc.is_null()
            || (*query_desc).plannedstmt.is_null()
            || (*query_desc).snapshot.is_null()
        {
            return;
        }
        let planned = (*query_desc).plannedstmt;
        if !(*planned).hasModifyingCTE && (*query_desc).operation != pg_sys::CmdType::CMD_INSERT {
            return;
        }
        // The top-level plan, and the plans of CTEs (a data-modifying CTE's ModifyTable heads its subplan).
        let mut plans = vec![(*planned).planTree];
        let subplans = (*planned).subplans;
        if !subplans.is_null() {
            for i in 0..(*subplans).length as usize {
                plans.push(
                    (*(*subplans).elements.add(i))
                        .ptr_value
                        .cast::<pg_sys::Plan>(),
                );
            }
        }
        let mut targets = Vec::new();
        for plan in plans {
            if let Some(table_oid) = upsert_target(planned, plan) {
                for oid in managed_targets(table_oid) {
                    if !targets.contains(&oid) {
                        targets.push(oid);
                    }
                }
            }
        }
        if targets.is_empty() {
            return;
        }
        UPSERTS.with(|upserts| {
            if let Ok(mut upserts) = upserts.try_borrow_mut() {
                for table_oid in targets {
                    upserts.push(Upsert {
                        table_oid,
                        snapshot: (*query_desc).snapshot as usize,
                        query_desc: query_desc as usize,
                        subxact: pg_sys::GetCurrentSubTransactionId(),
                    });
                }
            }
        });
    }
}

/// The target relation of `plan` when it is an `INSERT ... ON CONFLICT DO NOTHING/UPDATE`.
unsafe fn upsert_target(
    planned: *mut pg_sys::PlannedStmt,
    plan: *mut pg_sys::Plan,
) -> Option<pg_sys::Oid> {
    unsafe {
        if plan.is_null() || (*plan).type_ != pg_sys::NodeTag::T_ModifyTable {
            return None;
        }
        let modify = plan.cast::<pg_sys::ModifyTable>();
        if (*modify).operation != pg_sys::CmdType::CMD_INSERT
            || !matches!(
                (*modify).onConflictAction,
                pg_sys::OnConflictAction::ONCONFLICT_NOTHING
                    | pg_sys::OnConflictAction::ONCONFLICT_UPDATE
            )
        {
            return None;
        }
        let rtable = (*planned).rtable;
        let index = (*modify).nominalRelation as i32;
        if rtable.is_null() || index <= 0 || index > (*rtable).length {
            return None;
        }
        let rte = (*(*rtable).elements.add((index - 1) as usize))
            .ptr_value
            .cast::<pg_sys::RangeTblEntry>();
        if rte.is_null() || (*rte).rtekind != pg_sys::RTEKind::RTE_RELATION {
            return None;
        }
        Some((*rte).relid)
    }
}

/// `table_oid` when it is managed; for a partitioned table, its managed partitions at any depth.
unsafe fn managed_targets(table_oid: pg_sys::Oid) -> Vec<pg_sys::Oid> {
    unsafe {
        if crate::catalog::cache::is_managed_relation(table_oid) {
            return vec![table_oid];
        }
        if !pg_sys::has_subclass(table_oid) {
            return Vec::new();
        }
        let list = pg_sys::find_all_inheritors(
            table_oid,
            pg_sys::NoLock as pg_sys::LOCKMODE,
            std::ptr::null_mut(),
        );
        let mut out = Vec::new();
        if !list.is_null() {
            for index in 0..(*list).length {
                let oid = pg_sys::list_nth_oid(list, index);
                if oid != table_oid && crate::catalog::cache::is_managed_relation(oid) {
                    out.push(oid);
                }
            }
            pg_sys::list_free(list);
        }
        out
    }
}

/// Forgets the statement `query_desc` (called from `ExecutorEnd`).
///
/// # Safety
///
/// `query_desc` must be valid or null.
pub(crate) unsafe fn release(query_desc: *mut pg_sys::QueryDesc) {
    unsafe {
        if query_desc.is_null() {
            return;
        }
        let snapshot = (*query_desc).snapshot as usize;
        UPSERTS.with(|upserts| {
            if let Ok(mut upserts) = upserts.try_borrow_mut() {
                upserts.retain(|entry| entry.snapshot != snapshot);
            }
        });
    }
}

/// Drops everything (transaction end).
pub(crate) fn clear() {
    UPSERTS.with(|upserts| {
        if let Ok(mut upserts) = upserts.try_borrow_mut() {
            upserts.clear();
        }
    });
}

/// A subtransaction aborted: statements started inside it are gone.
pub(crate) fn on_subxact_abort(my: pg_sys::SubTransactionId) {
    UPSERTS.with(|upserts| {
        if let Ok(mut upserts) = upserts.try_borrow_mut() {
            upserts.retain(|entry| entry.subxact != my);
        }
    });
}

/// If the running statement is a registered upsert on `table_oid`, hydrates the conflicting key
/// of `row` (a no-op when it is already hot) and makes it visible to the statement. Returns
/// whether the guard should let the row through to native conflict handling.
pub(crate) fn hydrate_conflicting(
    table_oid: pg_sys::Oid,
    row: &serde_json::Value,
) -> Result<bool, String> {
    if !is_upsert(table_oid) {
        return Ok(false);
    }
    let mut pk = serde_json::Map::new();
    for column in crate::sql::cold_dml::primary_key_columns(table_oid)? {
        let value = row.get(&column).cloned().unwrap_or(serde_json::Value::Null);
        pk.insert(column, value);
    }
    hydrate_pk(table_oid, &serde_json::Value::Object(pk))
}

/// Whether the running statement is a registered upsert onto `table_oid`.
pub(crate) fn is_upsert(table_oid: pg_sys::Oid) -> bool {
    current(table_oid).is_some()
}

fn current(table_oid: pg_sys::Oid) -> Option<(usize, usize)> {
    UPSERTS.with(|upserts| {
        upserts.try_borrow().ok().and_then(|upserts| {
            upserts
                .iter()
                .rev()
                .find(|entry| entry.table_oid == table_oid)
                .map(|entry| (entry.snapshot, entry.query_desc))
        })
    })
}

/// Hydrates the row with primary key `pk` (an object naming each key column) for the registered
/// upsert onto `table_oid` and makes it visible to the statement. `Ok(false)` when the running
/// statement is not such an upsert.
pub(crate) fn hydrate_pk(table_oid: pg_sys::Oid, pk: &serde_json::Value) -> Result<bool, String> {
    let Some((snapshot, query_desc)) = current(table_oid) else {
        return Ok(false);
    };
    let hydrated = crate::sql::cold_dml::hydrate_pk_locked(table_oid, pk)?;
    if hydrated > 0 {
        // SAFETY: `snapshot` belongs to the statement still executing (entries are removed at
        // ExecutorEnd and on abort); advancing curcid reveals the row inserted just now.
        unsafe {
            pg_sys::CommandCounterIncrement();
            (*(snapshot as *mut pg_sys::SnapshotData)).curcid = pg_sys::GetCurrentCommandId(false);
            // The hydrated tuple carries the statement's old output cid; native ON CONFLICT DO UPDATE
            // rejects tuples whose cmin >= es_output_cid as "affected a second time".
            (*(*(query_desc as *mut pg_sys::QueryDesc)).estate).es_output_cid =
                pg_sys::GetCurrentCommandId(true);
        }
    }
    Ok(true)
}
