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
//! references to the table are unchanged; `tableoid` and whole-row references become hidden
//! columns after the table's own (see [`replace_table_oid`]), other system columns and row locks
//! of the table are refused. The table's permission entry, row-level security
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
        // `TABLESAMPLE SYSTEM_ROWS (n)`, in any statement: a sub-query returning n rows of the
        // merged table (see [`wrap_rows_sample`]).
        for index in 0..count {
            let rte = list_nth_ptr((*query).rtable, index).cast::<pg_sys::RangeTblEntry>();
            if !rte.is_null()
                && (*rte).rtekind == pg_sys::RTEKind::RTE_RELATION
                && super::tablesample::is_system_rows((*rte).tablesample)
                && !super::tablesample::is_rows_sample((*rte).tablesample)
                && reads_cold_data((*rte).relid, (*rte).inh, (*rte).rellockmode)
            {
                wrap_rows_sample(query, index + 1, rte);
            }
        }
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

/// Turns `rte`, a table sampled with `SYSTEM_ROWS (n)`, into a sub-query returning n of its rows
/// (all of them when there are fewer), taken at random from the current hot and cold rows through
/// the merge scan:
///
/// - a table: `(SELECT <every column> FROM table ORDER BY random() LIMIT n)`, the table scanned
///   with a marked clause, so that it reads a sample first (see `tablesample::rows_sample_clause`);
/// - a partitioned or inheritance parent, which PostgreSQL samples table by table (n rows from
///   each): `(SELECT <every column> FROM (SELECT <every column>, row_number() OVER (PARTITION BY
///   tableoid ORDER BY random()) FROM parent) s WHERE row_number <= n)`, each table scanned with
///   the marked clause too.
///
/// The `WHERE` clause and joins of the query apply to the sampled rows, as for a plain table (a
/// sub-query with `LIMIT` or a window function takes no conditions from outside).
/// `tsm_system_rows` takes no `REPEATABLE`, so the order needs no seed.
unsafe fn wrap_rows_sample(query: *mut pg_sys::Query, rti: i32, rte: *mut pg_sys::RangeTblEntry) {
    unsafe {
        let Ok(limit) = super::tablesample::rows_limit((*rte).tablesample) else {
            return;
        };
        let per_table = (*rte).inh && pg_sys::has_subclass((*rte).relid);
        // The table, or each table of the parent, keeps a marked clause, for its scan to read a
        // sample first.
        let rows_sample = super::tablesample::rows_sample_clause((*rte).tablesample, (*rte).relid, per_table);
        // n may use columns of outer queries (not of this one, which PostgreSQL refuses): the
        // limit moves one query level down (into the sub-query, or its outer level for a parent),
        // the table's clause one (two for a parent).
        pg_sys::IncrementVarSublevelsUp(limit.cast(), 1, 0);
        if let Some(clause) = rows_sample {
            pg_sys::IncrementVarSublevelsUp((*clause).args.cast(), if per_table { 2 } else { 1 }, 0);
        }
        let (rte, _) = wrap_relation(query, rti, rte);
        let inner = (*rte).subquery;
        let inner_rte = list_nth_ptr((*inner).rtable, 0).cast::<pg_sys::RangeTblEntry>();
        (*inner_rte).tablesample = rows_sample.unwrap_or(std::ptr::null_mut());
        let columns = list_len((*inner).targetList);

        let random_order = sort_clause(2, pg_sys::Float8LessOperator, FLOAT8_EQUAL_OPERATOR);
        let random = pg_sys::makeTargetEntry(
            super::tablesample::random_call(),
            (columns + if per_table { 3 } else { 1 }) as pg_sys::AttrNumber,
            std::ptr::null_mut(),
            true,
        );
        (*random).ressortgroupref = 2;
        if !per_table {
            (*inner).targetList = pg_sys::lappend((*inner).targetList, random.cast());
            (*inner).sortClause = pg_sys::lappend(std::ptr::null_mut(), random_order.cast());
            (*inner).limitCount = limit.cast();
            (*inner).limitOption = pg_sys::LimitOption::LIMIT_OPTION_COUNT;
            return;
        }

        // row_number() OVER (PARTITION BY tableoid ORDER BY random()), after the columns.
        let mut window = PgBox::<pg_sys::WindowClause>::alloc_node(pg_sys::NodeTag::T_WindowClause);
        window.partitionClause =
            pg_sys::lappend(std::ptr::null_mut(), sort_clause(1, OID_LESS_OPERATOR, OID_EQUAL_OPERATOR).cast());
        window.orderClause = pg_sys::lappend(std::ptr::null_mut(), random_order.cast());
        window.frameOptions = pg_sys::FRAMEOPTION_DEFAULTS as i32;
        window.winref = 1;
        let mut row_number = PgBox::<pg_sys::WindowFunc>::alloc_node(pg_sys::NodeTag::T_WindowFunc);
        row_number.winfnoid = pg_sys::Oid::from(pg_sys::F_ROW_NUMBER);
        row_number.wintype = pg_sys::INT8OID;
        row_number.winref = 1;
        row_number.location = -1;
        let row_number_name = c"koldstore_sample_row";
        let row_number_entry = pg_sys::makeTargetEntry(
            row_number.into_pg().cast(),
            (columns + 1) as pg_sys::AttrNumber,
            pg_sys::pstrdup(row_number_name.as_ptr()),
            false,
        );
        let table_oid = pg_sys::makeVar(1, pg_sys::TableOidAttributeNumber as i16, pg_sys::OIDOID, -1, pg_sys::InvalidOid, 0);
        let table_oid_entry = pg_sys::makeTargetEntry(
            table_oid.cast(),
            (columns + 2) as pg_sys::AttrNumber,
            std::ptr::null_mut(),
            true,
        );
        (*table_oid_entry).ressortgroupref = 1;
        let mut target_list = (*inner).targetList;
        target_list = pg_sys::lappend(target_list, row_number_entry.cast());
        target_list = pg_sys::lappend(target_list, table_oid_entry.cast());
        target_list = pg_sys::lappend(target_list, random.cast());
        (*inner).targetList = target_list;
        (*inner).windowClause = pg_sys::lappend(std::ptr::null_mut(), window.into_pg().cast());
        (*inner).hasWindowFuncs = true;

        // The outer level keeps rows numbered up to n and returns the columns alone.
        let mut column_names: *mut pg_sys::List = std::ptr::null_mut();
        let mut outer_targets: *mut pg_sys::List = std::ptr::null_mut();
        for index in 0..=columns {
            let entry = list_nth_ptr((*inner).targetList, index).cast::<pg_sys::TargetEntry>();
            let name = if (*entry).resname.is_null() { pg_sys::pstrdup(c"".as_ptr()) } else { (*entry).resname };
            column_names = pg_sys::lappend(column_names, pg_sys::makeString(name).cast());
            if index < columns {
                let expression = (*entry).expr;
                let var = pg_sys::makeVar(
                    1,
                    (index + 1) as pg_sys::AttrNumber,
                    pg_sys::exprType(expression.cast()),
                    pg_sys::exprTypmod(expression.cast()),
                    pg_sys::exprCollation(expression.cast()),
                    0,
                );
                outer_targets = pg_sys::lappend(
                    outer_targets,
                    pg_sys::makeTargetEntry(var.cast(), (index + 1) as pg_sys::AttrNumber, (*entry).resname, false).cast(),
                );
            }
        }
        let mut sampled = PgBox::<pg_sys::RangeTblEntry>::alloc_node(pg_sys::NodeTag::T_RangeTblEntry);
        sampled.rtekind = pg_sys::RTEKind::RTE_SUBQUERY;
        sampled.subquery = inner;
        sampled.inFromCl = true;
        // Named like the table, which `EXPLAIN` then shows.
        let alias_name = if (*rte).eref.is_null() { c"sample".as_ptr() } else { (*(*rte).eref).aliasname.cast_const() };
        sampled.alias = pg_sys::makeAlias(alias_name, std::ptr::null_mut());
        sampled.eref = pg_sys::makeAlias(alias_name, column_names);

        let row_number_var = pg_sys::makeVar(1, (columns + 1) as pg_sys::AttrNumber, pg_sys::INT8OID, -1, pg_sys::InvalidOid, 0);
        let condition = pg_sys::make_opclause(
            pg_sys::Oid::from(INT8_LESS_EQUAL_OPERATOR),
            pg_sys::BOOLOID,
            false,
            row_number_var.cast(),
            limit,
            pg_sys::InvalidOid,
            pg_sys::InvalidOid,
        );
        (*condition.cast::<pg_sys::OpExpr>()).opfuncid = pg_sys::Oid::from(pg_sys::F_INT8LE);

        let mut outer = PgBox::<pg_sys::Query>::alloc_node(pg_sys::NodeTag::T_Query);
        outer.commandType = pg_sys::CmdType::CMD_SELECT;
        outer.querySource = pg_sys::QuerySource::QSRC_ORIGINAL;
        outer.canSetTag = true;
        outer.rtable = pg_sys::lappend(std::ptr::null_mut(), sampled.into_pg().cast());
        let mut table_ref = PgBox::<pg_sys::RangeTblRef>::alloc_node(pg_sys::NodeTag::T_RangeTblRef);
        table_ref.rtindex = 1;
        outer.jointree = pg_sys::makeFromExpr(
            pg_sys::lappend(std::ptr::null_mut(), table_ref.into_pg().cast()),
            condition.cast(),
        );
        outer.targetList = outer_targets;
        (*rte).subquery = outer.into_pg();
    }
}

const FLOAT8_EQUAL_OPERATOR: u32 = 670;
const OID_EQUAL_OPERATOR: u32 = 607;
const OID_LESS_OPERATOR: u32 = 609;
const INT8_LESS_EQUAL_OPERATOR: u32 = 414;

/// An ascending sort on the target entry with `ressortgroupref` `reference`.
unsafe fn sort_clause(reference: u32, less: u32, equal: u32) -> *mut pg_sys::SortGroupClause {
    unsafe {
        let mut sort = PgBox::<pg_sys::SortGroupClause>::alloc_node(pg_sys::NodeTag::T_SortGroupClause);
        sort.tleSortGroupRef = reference;
        sort.sortop = pg_sys::Oid::from(less);
        sort.eqop = pg_sys::Oid::from(equal);
        sort.nulls_first = false;
        sort.hashable = true;
        sort.into_pg()
    }
}

/// Turns range-table entry `rti` (a plain table reference) of `query` into a security-barrier
/// sub-query selecting every column of the same table, in attribute order. Returns the entry,
/// which `query`'s range table may now hold a copy of (see [`replace_table_oid`]).
unsafe fn wrap_relation(
    query: *mut pg_sys::Query,
    rti: i32,
    rte: *mut pg_sys::RangeTblEntry,
) -> (*mut pg_sys::RangeTblEntry, bool) {
    unsafe {
        // `FOR UPDATE` / `FOR SHARE` of the table: a sub-query's rows cannot be locked, so the lock
        // would be dropped without a word (before 2026-12-27); refused as a merge scan refuses it.
        for index in 0..list_len((*query).rowMarks) {
            let mark = list_nth_ptr((*query).rowMarks, index).cast::<pg_sys::RowMarkClause>();
            if !mark.is_null() && (*mark).rti as i32 == rti {
                super::refuse_cold_read_feature(
                    (*rte).relid,
                    "row-level locking (FOR UPDATE / NO KEY UPDATE / SHARE / KEY SHARE) of a table a data-modifying statement or SYSTEM_ROWS sample reads",
                );
            }
        }
        let (rte, table_oid_column, whole_row_column) = replace_table_oid(query, rti, rte);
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
        // `tableoid`, where a constant cannot stand for it (see `replace_table_oid`): a column after
        // the table's own; the whole row after it.
        if table_oid_column || whole_row_column {
            let table_oid = pg_sys::makeVar(1, pg_sys::TableOidAttributeNumber as i16, pg_sys::OIDOID, -1, pg_sys::InvalidOid, 0);
            target_list = pg_sys::lappend(
                target_list,
                pg_sys::makeTargetEntry(
                    table_oid.cast(),
                    (list_len(target_list) + 1) as pg_sys::AttrNumber,
                    pg_sys::pstrdup(c"tableoid".as_ptr()),
                    false,
                )
                .cast(),
            );
            // The planner sizes a sub-query's columns by the entry's column names.
            if !(*rte).eref.is_null() {
                (*(*rte).eref).colnames =
                    pg_sys::lappend((*(*rte).eref).colnames, pg_sys::makeString(pg_sys::pstrdup(c"tableoid".as_ptr())).cast());
            }
        }
        if whole_row_column {
            let row_type = pg_sys::get_rel_type_id((*inner_rte).relid);
            let whole_row = pg_sys::makeVar(1, 0, row_type, -1, pg_sys::InvalidOid, 0);
            target_list = pg_sys::lappend(
                target_list,
                pg_sys::makeTargetEntry(
                    whole_row.cast(),
                    (list_len(target_list) + 1) as pg_sys::AttrNumber,
                    pg_sys::pstrdup(c"koldstore_row".as_ptr()),
                    false,
                )
                .cast(),
            );
            if !(*rte).eref.is_null() {
                (*(*rte).eref).colnames = pg_sys::lappend(
                    (*(*rte).eref).colnames,
                    pg_sys::makeString(pg_sys::pstrdup(c"koldstore_row".as_ptr())).cast(),
                );
            }
        }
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
        (rte, table_oid_column || whole_row_column)
    }
}

/// What a reference to the wrapped table's `tableoid` becomes (a sub-query has no system columns):
/// for a table, its OID; for a partitioned or inheritance parent, whose rows come from several
/// tables, a hidden column after the table's own (`attno`). A whole-row reference becomes a hidden
/// column after that one, holding the table's row: the sub-query's own row has another type, and
/// an `UPDATE`/`DELETE`/`MERGE` adds a `record` whole-row reference of the sub-query for its
/// re-check, which the planner would take for the table's (`RETURNING t` failed with `attribute N
/// of type record has wrong type` before 2026-12-27). Returns the range-table entry (a copy, when
/// the query was rewritten) and whether the `tableoid` and whole-row columns are needed (the
/// `tableoid` column is then always added, so that the whole row's column number is fixed).
unsafe fn replace_table_oid(
    query: *mut pg_sys::Query,
    rti: i32,
    rte: *mut pg_sys::RangeTblEntry,
) -> (*mut pg_sys::RangeTblEntry, bool, bool) {
    unsafe {
        let mut probe = TableOidSearch { rti, depth: 0, found: false, whole_row: false, other_system: None };
        pg_sys::query_tree_walker_impl(query, Some(table_oid_search), std::ptr::from_mut(&mut probe).cast(), 0);
        // `ctid`, `xmin` and the like: refused, as a merge scan refuses them (a cold row has none).
        // Left in place they would refer to the sub-query, which has no system columns, and crash
        // the planner (before 2026-12-27).
        if let Some(attno) = probe.other_system {
            let relation = pgrx::PgRelation::open((*rte).relid);
            let column = std::ffi::CStr::from_ptr(pg_sys::get_attname((*rte).relid, attno as pg_sys::AttrNumber, false))
                .to_string_lossy()
                .into_owned();
            let message = format!(
                "koldstore: system column {column} of managed table {}.{} is not available while it has cold data (a cold row has none)",
                relation.namespace(),
                relation.name()
            );
            drop(relation);
            pgrx::ereport!(
                pgrx::PgLogLevel::ERROR,
                pgrx::PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
                message,
                "Use the primary key to identify rows."
            );
        }
        if !probe.found && !probe.whole_row {
            return (rte, false, false);
        }
        let per_table = (*rte).inh && pg_sys::has_subclass((*rte).relid);
        let relation = pgrx::PgRelation::open((*rte).relid);
        let columns = relation.tuple_desc().len();
        drop(relation);
        let mut replacement = TableOidReplacement {
            relation: (*rte).relid,
            column: (columns + 1) as pg_sys::AttrNumber,
            whole_row_column: (columns + 2) as pg_sys::AttrNumber,
            per_table,
            column_used: false,
            whole_row_used: false,
        };
        let mut has_sub_links = (*query).hasSubLinks;
        let rewritten = pg_sys::replace_rte_variables(
            query.cast(),
            rti,
            0,
            Some(table_oid_replacement),
            std::ptr::from_mut(&mut replacement).cast(),
            &mut has_sub_links,
        )
        .cast::<pg_sys::Query>();
        if rewritten != query {
            *query = *rewritten;
        }
        (*query).hasSubLinks = has_sub_links;
        (list_nth_ptr((*query).rtable, rti - 1).cast(), replacement.column_used, replacement.whole_row_used)
    }
}

struct TableOidSearch {
    rti: i32,
    depth: u32,
    found: bool,
    whole_row: bool,
    /// A system column other than `tableoid` (its attribute number).
    other_system: Option<i32>,
}

#[pgrx::pg_guard]
unsafe extern "C-unwind" fn table_oid_search(node: *mut pg_sys::Node, context: *mut c_void) -> bool {
    unsafe {
        if node.is_null() {
            return false;
        }
        let search = &mut *context.cast::<TableOidSearch>();
        if (*node).type_ == pg_sys::NodeTag::T_Query {
            search.depth += 1;
            let found = pg_sys::query_tree_walker_impl(node.cast(), Some(table_oid_search), context, 0);
            search.depth -= 1;
            return found;
        }
        if (*node).type_ == pg_sys::NodeTag::T_Var {
            let var = node.cast::<pg_sys::Var>();
            if (*var).varno == search.rti && (*var).varlevelsup == search.depth {
                match i32::from((*var).varattno) {
                    pg_sys::TableOidAttributeNumber => search.found = true,
                    0 => search.whole_row = true,
                    attno if attno < 0 => search.other_system = Some(attno),
                    _ => {}
                }
            }
            return false;
        }
        pg_sys::expression_tree_walker_impl(node, Some(table_oid_search), context)
    }
}

struct TableOidReplacement {
    relation: pg_sys::Oid,
    column: pg_sys::AttrNumber,
    /// The column holding the whole row.
    whole_row_column: pg_sys::AttrNumber,
    /// The table is a parent: its rows come from several tables.
    per_table: bool,
    column_used: bool,
    whole_row_used: bool,
}

/// The `Var` a `replace_rte_variables` callback receives: `const` since PostgreSQL 19.
#[cfg(not(feature = "pg19"))]
type CallbackVar = *mut pg_sys::Var;
#[cfg(feature = "pg19")]
type CallbackVar = *const pg_sys::Var;

#[pgrx::pg_guard]
unsafe extern "C-unwind" fn table_oid_replacement(
    var: CallbackVar,
    context: *mut pg_sys::replace_rte_variables_context,
) -> *mut pg_sys::Node {
    unsafe {
        let copy = pg_sys::copyObjectImpl(var.cast()).cast::<pg_sys::Var>();
        let replacement = &mut *(*context).callback_arg.cast::<TableOidReplacement>();
        if (*var).varattno == 0 {
            replacement.whole_row_used = true;
            (*copy).varattno = replacement.whole_row_column;
            (*copy).varattnosyn = replacement.whole_row_column;
            return copy.cast();
        }
        if i32::from((*var).varattno) != pg_sys::TableOidAttributeNumber {
            return copy.cast();
        }
        // A reference from above an outer join that can null the table stays a column, which the
        // join sets to NULL with the rest of the row.
        match replacement.per_table || !(*var).varnullingrels.is_null() {
            true => {
                replacement.column_used = true;
                (*copy).varattno = replacement.column;
                (*copy).varattnosyn = replacement.column;
                copy.cast()
            }
            false => pg_sys::makeConst(
                pg_sys::OIDOID,
                -1,
                pg_sys::InvalidOid,
                4,
                pg_sys::Datum::from(replacement.relation.to_u32()),
                false,
                true,
            )
            .cast(),
        }
    }
}
