//! Managed tables read by a data-modifying statement.
//!
//! `KoldMergeScan` is only planned for a managed table read by a `SELECT` (`set_rel_pathlist`
//! checks the planning root's command): the table a statement writes must stay a heap scan, since
//! `UPDATE`/`DELETE`/`MERGE` act on heap tuples by `ctid`. But the planner folds the tables such a
//! statement only *reads* into the same planning root -- an `INSERT ... SELECT`'s source, the
//! `FROM` of an `UPDATE`, the `USING` of a `DELETE` or `MERGE`, an `IN (SELECT ...)` / `EXISTS`
//! sub-select (pulled up into a semi-join), an inlined CTE -- so until 2026-12-25 those were read
//! hot-only: `INSERT INTO archive SELECT * FROM managed` copied no cold rows, `UPDATE ... FROM
//! managed` skipped the rows whose match was cold, all without an error. A source with
//! `TABLESAMPLE` was read hot-only until 2026-12-27.
//!
//! [`wrap_cold_read_sources`] runs in the planner hook before planning and turns each such table,
//! when it has cold data, into a sub-query over the same table: `FROM managed m` becomes `FROM
//! (SELECT <every column> FROM managed) m`. The sub-query is marked `security_barrier`, so the
//! planner keeps it as a sub-query of its own (it never pulls a security-barrier sub-query up),
//! plans it as a `SELECT` -- through `KoldMergeScan` -- and still pushes leakproof conditions
//! (integer, text and date comparisons, for example) into it, so cold pruning keeps working.
//! A sub-query source also gets PostgreSQL's whole-row row mark instead of a `ctid` one, which is
//! what an `UPDATE`/`DELETE`/`MERGE` re-check after a concurrent update (EvalPlanQual) needs:
//! cold rows have no `ctid`, and the merge scan does not implement that re-check itself.
//!
//! Columns keep their attribute numbers (a dropped column becomes a `NULL`), so the statement's
//! references to the table are unchanged. The table's permission entry, row-level security
//! conditions and lock mode move into the sub-query with it.

use std::ffi::c_void;

use pgrx::{pg_sys, PgBox};

use super::pg_list::{list_len, list_nth_ptr};

/// Rewrites `parse` in place: every managed table with cold data that a data-modifying statement
/// in it reads (and does not write) becomes a sub-query planned as a `SELECT`. See the module
/// documentation.
pub(crate) unsafe fn wrap_cold_read_sources(parse: *mut pg_sys::Query) {
    unsafe {
        if parse.is_null() || super::DISABLE_HOOK.with(|disabled| *disabled.borrow()) {
            return;
        }
        if !crate::catalog::cache::managed_catalog_ready() {
            return;
        }
        visit_query(parse, false);
    }
}

/// Visits `query`. `in_write` is true when the query's tables are (or may be pulled up into) the
/// planning root of an `INSERT`/`UPDATE`/`DELETE`/`MERGE`.
unsafe fn visit_query(query: *mut pg_sys::Query, in_write: bool) {
    unsafe {
        if query.is_null() {
            return;
        }
        let in_write = in_write || (*query).commandType != pg_sys::CmdType::CMD_SELECT;
        let count = list_len((*query).rtable);
        if in_write {
            for index in 0..count {
                let rte = list_nth_ptr((*query).rtable, index).cast::<pg_sys::RangeTblEntry>();
                let rti = index + 1;
                if !rte.is_null()
                    && (*rte).rtekind == pg_sys::RTEKind::RTE_RELATION
                    && (*rte).inFromCl
                    && rti != (*query).resultRelation
                    && rti != (*query).mergeTargetRelation
                    && reads_cold_data((*rte).relid, (*rte).inh, (*rte).rellockmode)
                {
                    wrap_relation(query, rti, rte);
                }
            }
        }
        for index in 0..count {
            let rte = list_nth_ptr((*query).rtable, index).cast::<pg_sys::RangeTblEntry>();
            if !rte.is_null() && (*rte).rtekind == pg_sys::RTEKind::RTE_SUBQUERY {
                // A security-barrier sub-query (ours, or a security-barrier view) is never pulled
                // up: it is planned as a `SELECT` of its own.
                visit_query((*rte).subquery, in_write && !(*rte).security_barrier);
            }
        }
        for index in 0..list_len((*query).cteList) {
            let cte = list_nth_ptr((*query).cteList, index).cast::<pg_sys::CommonTableExpr>();
            if !cte.is_null() && !(*cte).ctequery.is_null() && (*(*cte).ctequery).type_ == pg_sys::NodeTag::T_Query {
                // A CTE referenced once is inlined into the query that uses it.
                visit_query((*cte).ctequery.cast(), in_write);
            }
        }
        let mut context = in_write;
        pg_sys::query_tree_walker_impl(
            query,
            Some(sublink_walker),
            std::ptr::from_mut(&mut context).cast(),
            (pg_sys::QTW_IGNORE_RT_SUBQUERIES | pg_sys::QTW_IGNORE_CTE_SUBQUERIES) as i32,
        );
    }
}

/// Visits the sub-selects of an expression. `IN`/`= ANY` and `EXISTS` sub-selects in a `WHERE` or
/// `ON` clause can be pulled up into the enclosing query's join tree; the others (a scalar
/// sub-select, `ARRAY(...)`, ...) are always planned as a `SELECT` of their own.
#[pgrx::pg_guard]
unsafe extern "C-unwind" fn sublink_walker(node: *mut pg_sys::Node, context: *mut c_void) -> bool {
    unsafe {
        if node.is_null() {
            return false;
        }
        let in_write = *context.cast::<bool>();
        if (*node).type_ == pg_sys::NodeTag::T_SubLink {
            let sublink = node.cast::<pg_sys::SubLink>();
            let pulled_up = matches!(
                (*sublink).subLinkType,
                pg_sys::SubLinkType::EXISTS_SUBLINK | pg_sys::SubLinkType::ANY_SUBLINK
            );
            if sublink_walker((*sublink).testexpr, context) {
                return true;
            }
            if !(*sublink).subselect.is_null() && (*(*sublink).subselect).type_ == pg_sys::NodeTag::T_Query {
                visit_query((*sublink).subselect.cast(), in_write && pulled_up);
            }
            return false;
        }
        if (*node).type_ == pg_sys::NodeTag::T_Query {
            return false;
        }
        pg_sys::expression_tree_walker_impl(node, Some(sublink_walker), context)
    }
}

/// True when `relid` -- or, for an inheritance/partitioned reference, any table under it -- is a
/// managed table that has (or may have) cold segments and is not forced hot-only.
unsafe fn reads_cold_data(relid: pg_sys::Oid, inh: bool, lockmode: i32) -> bool {
    unsafe {
        let mut tables = vec![relid];
        if inh && pg_sys::has_subclass(relid) {
            let all = pg_sys::find_all_inheritors(relid, lockmode, std::ptr::null_mut());
            tables = (0..list_len(all))
                .map(|index| {
                    let cell = (*all).elements.add(index as usize);
                    (*cell).oid_value
                })
                .collect();
        }
        tables.into_iter().any(|table| {
            if super::HOT_ONLY_RELATIONS.with(|relations| relations.borrow().contains(&table)) {
                return false;
            }
            super::with_hook_disabled(|| {
                crate::catalog::cache::is_managed_relation(table)
                    && match crate::catalog::cache::cached_manifest_planner_hint(table) {
                        Ok(Some((segment_count, _))) => segment_count > 0,
                        Ok(None) => false,
                        // Unknown: read it through the merge scan, which fails closed.
                        Err(_) => true,
                    }
            })
        })
    }
}

/// Turns range-table entry `rti` (a plain table reference) of `query` into a security-barrier
/// sub-query selecting every column of the same table, in attribute order.
unsafe fn wrap_relation(query: *mut pg_sys::Query, rti: i32, rte: *mut pg_sys::RangeTblEntry) {
    unsafe {
        let inner_rte = pg_sys::copyObjectImpl(rte.cast()).cast::<pg_sys::RangeTblEntry>();
        (*inner_rte).lateral = false;
        (*inner_rte).inFromCl = true;
        // Row-level security conditions the rewriter attached refer to the entry by its index,
        // which is 1 inside the sub-query.
        if !(*inner_rte).securityQuals.is_null() {
            pg_sys::ChangeVarNodes((*inner_rte).securityQuals.cast(), rti, 1, 0);
        }

        let mut inner = PgBox::<pg_sys::Query>::alloc_node(pg_sys::NodeTag::T_Query);
        inner.commandType = pg_sys::CmdType::CMD_SELECT;
        inner.querySource = pg_sys::QuerySource::QSRC_ORIGINAL;
        inner.canSetTag = true;
        inner.hasRowSecurity = (*query).hasRowSecurity;
        inner.hasSubLinks = !(*inner_rte).securityQuals.is_null();
        inner.rtable = pg_sys::lappend(std::ptr::null_mut(), inner_rte.cast());

        // The permission entry moves into the sub-query; the outer entries after it shift down.
        let perminfo_index = (*rte).perminfoindex as i32;
        if perminfo_index > 0 {
            let perminfo = list_nth_ptr((*query).rteperminfos, perminfo_index - 1);
            (*query).rteperminfos = pg_sys::list_delete_nth_cell((*query).rteperminfos, perminfo_index - 1);
            for index in 0..list_len((*query).rtable) {
                let other = list_nth_ptr((*query).rtable, index).cast::<pg_sys::RangeTblEntry>();
                if !other.is_null() && (*other).perminfoindex as i32 > perminfo_index {
                    (*other).perminfoindex -= 1;
                }
            }
            inner.rteperminfos = pg_sys::lappend(std::ptr::null_mut(), perminfo);
            (*inner_rte).perminfoindex = 1;
        }

        let mut table_ref = PgBox::<pg_sys::RangeTblRef>::alloc_node(pg_sys::NodeTag::T_RangeTblRef);
        table_ref.rtindex = 1;
        inner.jointree = pg_sys::makeFromExpr(
            pg_sys::lappend(std::ptr::null_mut(), table_ref.into_pg().cast()),
            std::ptr::null_mut(),
        );

        let relation = pgrx::PgRelation::open((*rte).relid);
        let descriptor = relation.tuple_desc();
        let mut target_list: *mut pg_sys::List = std::ptr::null_mut();
        for (index, attribute) in descriptor.iter().enumerate() {
            let attno = (index + 1) as pg_sys::AttrNumber;
            let (expression, name) = if attribute.attisdropped {
                (
                    pg_sys::makeNullConst(pg_sys::INT4OID, -1, pg_sys::InvalidOid).cast::<pg_sys::Expr>(),
                    std::ptr::null_mut(),
                )
            } else {
                (
                    pg_sys::makeVar(1, attno, attribute.atttypid, attribute.atttypmod, attribute.attcollation, 0)
                        .cast::<pg_sys::Expr>(),
                    pg_sys::pstrdup(attribute.attname.data.as_ptr()),
                )
            };
            target_list = pg_sys::lappend(target_list, pg_sys::makeTargetEntry(expression, attno, name, false).cast());
        }
        drop(descriptor);
        drop(relation);
        inner.targetList = target_list;

        (*rte).rtekind = pg_sys::RTEKind::RTE_SUBQUERY;
        (*rte).subquery = inner.into_pg();
        (*rte).security_barrier = true;
        (*rte).relid = pg_sys::InvalidOid;
        (*rte).relkind = 0;
        (*rte).rellockmode = 0;
        (*rte).perminfoindex = 0;
        (*rte).inh = false;
        (*rte).securityQuals = std::ptr::null_mut();
        // A `TABLESAMPLE` clause moved into the sub-query with the table, where the merge scan
        // samples hot and cold rows alike.
        (*rte).tablesample = std::ptr::null_mut();
    }
}
